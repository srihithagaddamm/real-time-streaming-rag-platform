"""
Phase 6 FastAPI Backend Tests (pytest + HTTPX)

Uses isolated temporary storage and a mocked GeminiGenerator so no real
Gemini API calls are made and existing databases are never touched.
"""

import shutil
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pymupdf
import pytest

from api.dependencies import RAGServices, get_rag_services
from api.main import app


def _make_pdf_bytes(text: str) -> bytes:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), text)
    data = doc.tobytes()
    doc.close()
    return data


class MockGeminiGenerator:
    """Deterministic mock for GeminiGenerator that cites actual retrieved chunks."""

    def __init__(self) -> None:
        self.last_chat_history: list[dict[str, str]] | None = None
        self.last_assistant_mode: str | None = None

    def generate_answer(
        self,
        question: str,
        retrieved_chunks: list[dict[str, Any]],
        chat_history: list[dict[str, str]] | None = None,
        assistant_mode: str = "document",
    ) -> dict[str, Any]:
        self.last_chat_history = chat_history
        self.last_assistant_mode = assistant_mode
        top = retrieved_chunks[0]
        meta = top["metadata"]
        doc_name = meta.get("document_name", "Unknown")
        ver = meta.get("version_number")
        page = meta.get("page_number", 1)
        answer = f"Mocked answer for '{question}': {top['text']} (Source: {doc_name}, v{ver}, Page {page})"

        sources = [
            {
                "document_name": item["metadata"].get("document_name", "Unknown"),
                "version_number": item["metadata"].get("version_number"),
                "version_id": item["metadata"].get("version_id"),
                "valid_from": item["metadata"].get("valid_from"),
                "valid_to": item["metadata"].get("valid_to"),
                "page_number": item["metadata"].get("page_number", 1),
                "similarity_score": item.get("similarity_score"),
                "rerank_score": item.get("rerank_score"),
            }
            for item in retrieved_chunks
        ]
        return {"answer": answer, "sources": sources}


@pytest.fixture()
def isolated_services():
    tmp_dir = Path(tempfile.mkdtemp(prefix="rag_api_test_"))
    services = RAGServices(
        docs_dir=tmp_dir / "docs",
        chroma_dir=str(tmp_dir / "chroma"),
        temporal_db_path=str(tmp_dir / "temporal.db"),
        structured_db_path=str(tmp_dir / "structured.db"),
    )
    mock_gen = MockGeminiGenerator()
    services.get_generator = MagicMock(return_value=mock_gen)
    services.is_gemini_configured = MagicMock(return_value=True)
    services.is_kafka_connected = MagicMock(return_value=False)
    services.try_publish_kafka_event = MagicMock(return_value=False)

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        yield services
    finally:
        app.dependency_overrides.clear()
        shutil.rmtree(tmp_dir, ignore_errors=True)


@pytest.mark.anyio
async def test_health_endpoint(isolated_services: RAGServices) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["chroma_chunks"] == 0
    assert body["gemini_configured"] is True


@pytest.mark.anyio
async def test_upload_list_history_and_queries(isolated_services: RAGServices) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Upload invalid file type -> 400
        bad_resp = await client.post(
            "/documents/upload",
            files={"file": ("bad.exe", b"binary", "application/octet-stream")},
        )
        assert bad_resp.status_code == 400

        # 2. Upload empty file -> 400
        empty_resp = await client.post(
            "/documents/upload",
            files={"file": ("empty.txt", b"", "text/plain")},
        )
        assert empty_resp.status_code == 400

        # 3. Upload v1 PDF (valid_from=2026-01-01)
        pdf_v1 = _make_pdf_bytes("Remote work policy v1 allows 2 days per week.")
        up1 = await client.post(
            "/documents/upload",
            files={"file": ("policy.pdf", pdf_v1, "application/pdf")},
            data={"valid_from": "2026-01-01"},
        )
        assert up1.status_code == 200
        b1 = up1.json()
        assert b1["status"] == "created"
        assert b1["version_number"] == 1
        assert b1["chunks_added"] == 1

        # 4. Re-upload unchanged v1 -> status='unchanged'
        up1_dup = await client.post(
            "/documents/upload",
            files={"file": ("policy.pdf", pdf_v1, "application/pdf")},
        )
        assert up1_dup.status_code == 200
        assert up1_dup.json()["status"] == "unchanged"

        # 5. Upload modified v2 PDF (valid_from=2026-06-01)
        pdf_v2 = _make_pdf_bytes("Remote work policy v2 allows 4 days per week.")
        up2 = await client.post(
            "/documents/upload",
            files={"file": ("policy.pdf", pdf_v2, "application/pdf")},
            data={"valid_from": "2026-06-01"},
        )
        assert up2.status_code == 200
        b2 = up2.json()
        assert b2["status"] == "created"
        assert b2["version_number"] == 2

        # 6. GET /documents -> shows 1 active doc at v2
        docs_resp = await client.get("/documents")
        assert docs_resp.status_code == 200
        docs_body = docs_resp.json()
        assert docs_body["total_documents"] == 1
        assert docs_body["documents"][0]["current_version"] == 2

        # 7. GET /documents/history -> shows v1 and v2
        hist_resp = await client.get("/documents/history", params={"document_name": "policy.pdf"})
        assert hist_resp.status_code == 200
        hist_body = hist_resp.json()
        assert hist_body["total_versions"] == 2
        assert hist_body["history"][0]["is_current"] is False
        assert hist_body["history"][1]["is_current"] is True

        # 8. POST /query -> returns current v2
        q_curr = await client.post(
            "/query",
            json={"question": "How many remote work days are allowed?"},
        )
        assert q_curr.status_code == 200
        curr_body = q_curr.json()
        assert "4 days" in curr_body["answer"]
        assert curr_body["sources"][0]["version_number"] == 2

        # 9. POST /query/historical (historical) -> returns v1
        q_hist = await client.post(
            "/query/historical",
            json={
                "question": "How many remote work days are allowed?",
                "time_mode": "historical",
            },
        )
        assert q_hist.status_code == 200
        assert "2 days" in q_hist.json()["answer"]

        # 10. POST /query/historical (as_of 2026-03-15) -> returns v1
        q_asof = await client.post(
            "/query/historical",
            json={
                "question": "How many remote work days are allowed?",
                "time_mode": "as_of",
                "as_of_date": "2026-03-15",
            },
        )
        assert q_asof.status_code == 200
        assert "2 days" in q_asof.json()["answer"]

        # 11. Invalid as_of_date -> 400
        q_bad_date = await client.post(
            "/query/historical",
            json={
                "question": "Remote work?",
                "time_mode": "as_of",
                "as_of_date": "not-a-date",
            },
        )
        assert q_bad_date.status_code == 400

        # 12. Whitespace-only question -> 400
        q_blank = await client.post("/query", json={"question": "   "})
        assert q_blank.status_code == 400

        # 13. Unrelated question -> insufficient info (generator not called)
        q_unrel = await client.post(
            "/query",
            json={"question": "How do I bake sourdough bread?"},
        )
        assert q_unrel.status_code == 200
        assert "don't have enough information" in q_unrel.json()["answer"].lower()
        assert q_unrel.json()["sources"] == []

        # 14. Conversational follow-up forwards bounded chat_history & falls back to prior user turn
        q_followup = await client.post(
            "/query",
            json={
                "question": "Explain that simply",
                "chat_history": [
                    {"role": "user", "text": "How many remote work days are allowed?"},
                    {"role": "assistant", "text": "4 days per week."},
                ],
            },
        )
        assert q_followup.status_code == 200
        assert "4 days" in q_followup.json()["answer"]
        mock_gen = isolated_services.get_generator()
        assert mock_gen.last_chat_history is not None
        assert len(mock_gen.last_chat_history) == 2

        # 15. Learning & Compare modes forward assistant_mode
        q_learn = await client.post(
            "/query",
            json={"question": "Explain remote work simply", "assistant_mode": "learning"},
        )
        assert q_learn.status_code == 200
        assert q_learn.json()["assistant_mode"] == "learning"
        assert mock_gen.last_assistant_mode == "learning"

        # 16. Data Analysis mode returns honest no-datasets two-section response when no structured files exist
        q_data = await client.post(
            "/query",
            json={"question": "What is the average salary?", "assistant_mode": "data_analysis"},
        )
        assert q_data.status_code == 200
        assert q_data.json()["assistant_mode"] == "data_analysis"
        assert q_data.json()["sources"] == []
        assert "no matching structured datasets" in q_data.json()["answer"].lower()

