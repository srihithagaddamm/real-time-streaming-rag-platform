"""
Phase 7.6 End-to-End Tests: Data Analysis Mode + Multi-Source FastAPI + All 5 Modes
"""

import io
import json
import shutil
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pandas as pd
import pymupdf
import pytest

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.generation.gemini_generator import GeminiGenerator
from src.structured import StructuredAnalyzer


def _make_pdf_bytes(text: str) -> bytes:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), text)
    data = doc.tobytes()
    doc.close()
    return data


def _make_excel_bytes(sheets: dict[str, pd.DataFrame]) -> bytes:
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for name, df in sheets.items():
            df.to_excel(writer, sheet_name=name, index=False)
    return buf.getvalue()


class MockE2EGeminiGenerator(GeminiGenerator):
    """Deterministic generator preserving the global 2-section contract and citation rules."""

    def __init__(self) -> None:
        self.model_name = "mock-gemini"
        self.client = None

    def generate_answer(
        self,
        question: str,
        retrieved_chunks: list[dict[str, Any]],
        chat_history: list[dict[str, str]] | None = None,
        assistant_mode: str = "document",
    ) -> dict[str, Any]:
        top = retrieved_chunks[0]
        meta = top["metadata"]
        ans = (
            f"Source-Based Information\n"
            f"{top['text']} (Source: {meta['document_name']}, v{meta.get('version_number')}, Page {meta.get('page_number')}).\n\n"
            f"Additional AI Explanation (General AI-generated information)\n"
            f"General context for {assistant_mode} mode without file citations."
        )
        return {
            "answer": self._sanitize_citations(ans, retrieved_chunks),
            "sources": [
                {
                    "document_name": item["metadata"]["document_name"],
                    "version_number": item["metadata"].get("version_number"),
                    "version_id": item["metadata"].get("version_id"),
                    "valid_from": item["metadata"].get("valid_from"),
                    "valid_to": item["metadata"].get("valid_to"),
                    "page_number": item["metadata"].get("page_number", 1),
                    "similarity_score": item.get("similarity_score"),
                    "rerank_score": item.get("rerank_score"),
                }
                for item in retrieved_chunks
            ],
        }

    def generate_data_analysis_answer(
        self,
        question: str,
        analysis_result: dict[str, Any],
        chat_history: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        ds = analysis_result["datasets_used"][0]
        rows = analysis_result["rows"]
        sheet_part = f" (Sheet: {ds['sheet_name']})" if ds.get("sheet_name") else ""
        ans = (
            f"Source-Based Information\n"
            f"Calculated from {ds['file_name']}{sheet_part} v{ds['version_number']} "
            f"using columns {', '.join(analysis_result['columns_used'])}: {rows}.\n\n"
            f"Additional AI Explanation (General AI-generated information)\n"
            f"These aggregates are computed directly via read-only SQLite execution."
        )
        return {
            "answer": self._sanitize_citations(
                ans,
                [{"metadata": {"document_name": ds["file_name"]}}],
            ),
            "sources": [
                {
                    "document_name": d["file_name"],
                    "version_number": d.get("version_number"),
                    "version_id": d.get("version_id"),
                    "valid_from": d.get("valid_from"),
                    "valid_to": d.get("valid_to"),
                    "page_number": d.get("sheet_name") or "Dataset",
                }
                for d in analysis_result["datasets_used"]
            ],
        }


@pytest.fixture()
def e2e_services():
    tmp_dir = Path(tempfile.mkdtemp(prefix="phase7_e2e_"))
    services = RAGServices(
        docs_dir=tmp_dir / "docs",
        chroma_dir=str(tmp_dir / "chroma"),
        temporal_db_path=str(tmp_dir / "temporal.db"),
        structured_db_path=str(tmp_dir / "structured.db"),
    )

    def deterministic_sql(question: str, datasets: list[dict[str, Any]]) -> str:
        q = question.lower()
        tname = datasets[0]["table_name"]
        if "unsafe_drop" in q:
            return f'DROP TABLE "{tname}"'
        if "region" in q or "group" in q:
            return (
                f'SELECT region, COUNT(*) AS cnt, SUM(revenue) AS total_rev, AVG(revenue) AS avg_rev '
                f'FROM "{tname}" GROUP BY region ORDER BY total_rev DESC'
            )
        if "cost" in q or "expense" in q:
            return f'SELECT SUM(cost) AS total_cost FROM "{tname}"'
        return f'SELECT SUM(revenue) AS total_rev FROM "{tname}"'

    services._analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=deterministic_sql,
    )
    mock_gen = MockE2EGeminiGenerator()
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
async def test_phase7_e2e_data_analysis_and_all_modes(e2e_services: RAGServices) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Upload PDF + CSV v1 (2026-01-01) + CSV v2 (2026-06-01) + Multi-sheet XLSX
        await client.post(
            "/documents/upload",
            files={"file": ("handbook.pdf", _make_pdf_bytes("IPC pipes are unidirectional."), "application/pdf")},
        )
        await client.post(
            "/documents/upload",
            files={"file": ("sales.csv", b"region,revenue\nNorth,100\nSouth,200\n", "text/csv")},
            data={"valid_from": "2026-01-01"},
        )
        await client.post(
            "/documents/upload",
            files={"file": ("sales.csv", b"region,revenue\nNorth,150\nNorth,250\nSouth,300\n", "text/csv")},
            data={"valid_from": "2026-06-01"},
        )
        xlsx_bytes = _make_excel_bytes(
            {
                "Expenses": pd.DataFrame({"category": ["Cloud", "Ops"], "cost": [400, 150]}),
                "Headcount": pd.DataFrame({"dept": ["Eng"], "count": [12]}),
            }
        )
        await client.post(
            "/documents/upload",
            files={"file": ("finance.xlsx", xlsx_bytes, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")},
        )

        # 2. Data Analysis Mode: GROUP BY + SUM + AVG + COUNT on current sales.csv (v2)
        q_group = await client.post(
            "/query",
            json={
                "question": "Group revenue by region",
                "assistant_mode": "data_analysis",
                "document_name": "sales.csv",
            },
        )
        assert q_group.status_code == 200
        body = q_group.json()
        assert "Source-Based Information" in body["answer"]
        assert "Additional AI Explanation (General AI-generated information)" in body["answer"]
        assert "400" in body["answer"]  # North = 150+250 = 400
        assert body["sources"][0]["version_number"] == 2
        assert body["analysis_metadata"]["row_count"] == 2

        # 3. Conversational follow-up in Data Analysis Mode
        q_follow = await client.post(
            "/query",
            json={
                "question": "Break it down by region again",
                "assistant_mode": "data_analysis",
                "document_name": "sales.csv",
                "chat_history": [
                    {"role": "user", "text": "Group revenue by region"},
                    {"role": "assistant", "text": body["answer"]},
                ],
            },
        )
        assert q_follow.status_code == 200
        assert "400" in q_follow.json()["answer"]

        # 4. Historical as-of 2026-03-15 in Data Analysis Mode -> v1 (100+200 = 300)
        q_hist_data = await client.post(
            "/query/historical",
            json={
                "question": "Total revenue?",
                "assistant_mode": "data_analysis",
                "time_mode": "as_of",
                "as_of_date": "2026-03-15",
                "document_name": "sales.csv",
            },
        )
        assert q_hist_data.status_code == 200
        assert "300" in q_hist_data.json()["answer"]
        assert q_hist_data.json()["sources"][0]["version_number"] == 1

        # 5. Multi-sheet Excel query picks Expenses sheet (400+150 = 550)
        q_xlsx = await client.post(
            "/query",
            json={
                "question": "What is total expense cost?",
                "assistant_mode": "data_analysis",
                "document_name": "finance.xlsx",
            },
        )
        assert q_xlsx.status_code == 200
        assert "550" in q_xlsx.json()["answer"]
        assert q_xlsx.json()["sources"][0]["page_number"] == "Expenses"

        # 6. Unsafe SQL attempt is rejected with 400
        q_unsafe = await client.post(
            "/query",
            json={
                "question": "unsafe_drop",
                "assistant_mode": "data_analysis",
                "document_name": "sales.csv",
            },
        )
        assert q_unsafe.status_code == 400

        # 7. Regression check of existing Document, Learning, Compare, and Historical modes
        for mode in ("document", "learning", "compare"):
            r = await client.post(
                "/query",
                json={"question": "What are IPC pipes?", "assistant_mode": mode},
            )
            assert r.status_code == 200
            assert "Source-Based Information" in r.json()["answer"]

