"""
Phase 7.5 Integration Tests: FastAPI + Kafka Multi-Source Ingestion

Tests all 5 file formats (PDF, TXT, CSV, XLSX, JSON), dataset listing/schema
endpoints, duplicate API + Kafka ingestion idempotency, and Kafka add/modify/delete.
"""

import io
import json
import shutil
import tempfile
import uuid
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pandas as pd
import pymupdf
import pytest

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.streaming import (
    DocumentEvent,
    DocumentEventConsumer,
    DocumentEventProducer,
    EventType,
    KafkaConfig,
    StreamingStateStore,
    verify_kafka_connection,
)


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


@pytest.fixture()
def isolated_env():
    tmp_dir = Path(tempfile.mkdtemp(prefix="phase7_int_"))
    services = RAGServices(
        docs_dir=tmp_dir / "docs",
        chroma_dir=str(tmp_dir / "chroma"),
        temporal_db_path=str(tmp_dir / "temporal.db"),
        structured_db_path=str(tmp_dir / "structured.db"),
    )
    services.is_gemini_configured = MagicMock(return_value=True)
    services.is_kafka_connected = MagicMock(return_value=False)
    services.try_publish_kafka_event = MagicMock(return_value=False)

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        yield tmp_dir, services
    finally:
        app.dependency_overrides.clear()
        shutil.rmtree(tmp_dir, ignore_errors=True)


@pytest.mark.anyio
async def test_fastapi_upload_all_five_formats_and_dataset_endpoints(isolated_env) -> None:
    _, services = isolated_env
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. PDF
        r_pdf = await client.post(
            "/documents/upload",
            files={"file": ("doc.pdf", _make_pdf_bytes("PDF content."), "application/pdf")},
        )
        assert r_pdf.status_code == 200
        assert r_pdf.json()["source_category"] == "unstructured"

        # 2. TXT
        r_txt = await client.post(
            "/documents/upload",
            files={"file": ("notes.txt", b"Plain text notes.", "text/plain")},
        )
        assert r_txt.status_code == 200
        assert r_txt.json()["source_category"] == "unstructured"

        # 3. CSV
        r_csv = await client.post(
            "/documents/upload",
            files={"file": ("sales.csv", b"region,amount\nNorth,100\nSouth,200\n", "text/csv")},
            data={"valid_from": "2026-01-01"},
        )
        assert r_csv.status_code == 200
        csv_body = r_csv.json()
        assert csv_body["source_category"] == "structured"
        assert len(csv_body["datasets"]) == 1
        csv_dataset_id = csv_body["datasets"][0]["dataset_id"]

        # 4. Multi-sheet XLSX
        xlsx_bytes = _make_excel_bytes(
            {
                "Orders": pd.DataFrame({"id": [1, 2], "total": [50, 75]}),
                "Returns": pd.DataFrame({"id": [1], "reason": ["damaged"]}),
            }
        )
        r_xlsx = await client.post(
            "/documents/upload",
            files={
                "file": (
                    "ledger.xlsx",
                    xlsx_bytes,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                )
            },
        )
        assert r_xlsx.status_code == 200
        xlsx_body = r_xlsx.json()
        assert len(xlsx_body["datasets"]) == 2
        assert {d["sheet_name"] for d in xlsx_body["datasets"]} == {"Orders", "Returns"}

        # 5. JSON
        r_json = await client.post(
            "/documents/upload",
            files={"file": ("metrics.json", json.dumps([{"cpu": 45}]).encode("utf-8"), "application/json")},
        )
        assert r_json.status_code == 200
        assert len(r_json.json()["datasets"]) == 1

        # GET /datasets
        r_list = await client.get("/datasets")
        assert r_list.status_code == 200
        assert r_list.json()["total_datasets"] == 4  # 1 CSV + 2 XLSX sheets + 1 JSON

        # GET /datasets/{dataset_id}/schema
        r_schema = await client.get(f"/datasets/{csv_dataset_id}/schema")
        assert r_schema.status_code == 200
        detail = r_schema.json()["dataset"]
        assert detail["file_name"] == "sales.csv"
        assert detail["row_count"] == 2
        assert [c["name"] for c in detail["schema"]] == ["region", "amount"]

        # Unknown dataset_id -> 404
        r_404 = await client.get("/datasets/dset_missing/schema")
        assert r_404.status_code == 404


@pytest.mark.anyio
async def test_kafka_and_api_idempotency_modify_and_delete(isolated_env) -> None:
    tmp_dir, services = isolated_env
    run_id = uuid.uuid4().hex[:8]
    cfg = KafkaConfig(
        bootstrap_servers="localhost:9092",
        events_topic=f"test-p7-events-{run_id}",
        dlq_topic=f"test-p7-dlq-{run_id}",
        consumer_group_id=f"test-p7-group-{run_id}",
        docs_dir=services.docs_dir,
        chroma_dir=str(tmp_dir / "chroma"),
        temporal_db_path=str(tmp_dir / "temporal.db"),
        structured_db_path=str(tmp_dir / "structured.db"),
        streaming_state_db_path=str(tmp_dir / "streaming_state.db"),
    )

    try:
        verify_kafka_connection("localhost:9092", timeout=1.5)
        kafka_live = True
    except RuntimeError:
        kafka_live = False

    consumer = DocumentEventConsumer(
        config=cfg,
        embedder=services.embedder,
        vector_store=services.vector_store,
        version_store=services.version_store,
        dataset_store=services.dataset_store,
        state_store=StreamingStateStore(cfg.streaming_state_db_path),
        ensure_topics=kafka_live,
        subscribe=kafka_live,
    )
    producer = (
        DocumentEventProducer(
            config=cfg,
            ensure_topics=True,
            version_store=services.version_store,
        )
        if kafka_live
        else None
    )

    def _dispatch_and_consume(event: DocumentEvent) -> dict:
        if kafka_live and producer is not None:
            producer.publish_event(event)
            for _ in range(15):
                res = consumer.poll_once(timeout=1.0)
                if res is not None:
                    return res
            raise AssertionError("Timed out waiting for Kafka message")
        return consumer.handle_raw_payload(event.to_json())

    try:
        # 1. Upload CSV via FastAPI
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            up = await client.post(
                "/documents/upload",
                files={"file": ("stream.csv", b"k,v\na,1\n", "text/csv")},
                data={"valid_from": "2026-01-01"},
            )
            assert up.status_code == 200
            assert up.json()["version_number"] == 1

        # 2. Simulate Kafka watcher detecting the exact same file -> must NOT create v2!
        csv_path = services.docs_dir / "stream.csv"
        ev_add = DocumentEvent(
            event_type=EventType.DOCUMENT_ADDED,
            document_id=up.json()["document_id"],
            file_path=str(csv_path),
            file_name=csv_path.name,
            content_hash="h1",
        )
        res_dup = _dispatch_and_consume(ev_add)
        assert res_dup["status"] == "unchanged"
        assert len(services.version_store.list_history("stream.csv")) == 1
        assert len(services.dataset_store.list_datasets(current_only=True, file_name="stream.csv")) == 1

        # 3. Modify CSV on disk and dispatch DOCUMENT_MODIFIED -> creates v2, preserves v1
        csv_path.write_text("k,v\na,2\nb,3\n", encoding="utf-8")
        ev_mod = DocumentEvent(
            event_type=EventType.DOCUMENT_MODIFIED,
            document_id=up.json()["document_id"],
            file_path=str(csv_path),
            file_name=csv_path.name,
            content_hash="h2",
            metadata={"valid_from": "2026-06-01"},
        )
        res_mod = _dispatch_and_consume(ev_mod)
        assert res_mod["status"] == "created"
        assert len(services.version_store.list_history("stream.csv")) == 2
        assert len(services.dataset_store.list_datasets(current_only=True, file_name="stream.csv")) == 1
        assert len(services.dataset_store.list_datasets(current_only=False, file_name="stream.csv")) == 2

        # 4. Delete CSV and dispatch DOCUMENT_DELETED -> soft-deletes, preserves history
        csv_path.unlink()
        ev_del = DocumentEvent(
            event_type=EventType.DOCUMENT_DELETED,
            document_id=up.json()["document_id"],
            file_path=str(csv_path),
            file_name=csv_path.name,
        )
        res_del = _dispatch_and_consume(ev_del)
        assert res_del["status"] == "deleted"
        assert services.dataset_store.list_datasets(current_only=True, file_name="stream.csv") == []
        assert len(services.dataset_store.list_datasets(current_only=False, file_name="stream.csv")) == 2
    finally:
        if producer is not None:
            producer.close()
        consumer.close()

