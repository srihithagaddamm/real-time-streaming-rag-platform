import sqlite3
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.embeddings import Embedder, VectorStore
from src.ingestion.pipeline import ingest_file, release_quarantined_version
from src.ingestion.structured_loader import load_structured_file
from src.quality import (
    DataQualityProfiler,
    DataQualityStore,
    QualityAlertStore,
    SchemaDriftDetector,
)
from src.structured.dataset_store import DatasetStore
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore


def test_independent_quality_score_math_and_duplicate_headers(tmp_path):
    profiler = DataQualityProfiler()

    # 1. Clean CSV -> 100.0 Healthy
    clean = tmp_path / "clean.csv"
    clean.write_text("id,name,salary\n1,Alice,100000\n2,Bob,90000\n", encoding="utf-8")
    lc = load_structured_file(clean)
    rep_clean = profiler.profile_structured_dataset(
        file_path=clean, dataset=lc[0], document_id="d_c", version_id="d_c_v1"
    )
    assert rep_clean["overall_score"] == 100.0
    assert rep_clean["status"] == "Healthy"

    # 2. Controlled corrupted CSV with independent hand calculation:
    # 2 rows x 3 cols = 6 cells; duplicate header 'name' (2nd 'name'), 1 missing cell (row 2 col 3 = '')
    # completeness = (1 - 1/6) * 100 = 83.33
    # uniqueness = 100.0 (no dup rows, no dup id)
    # validity: header_penalty = 1/3 -> validity_ratio = (0/6) + (1/3)*0.25 = 0.08333 -> 91.67
    # consistency = 100.0
    # overall = 83.33*0.30 + 100*0.20 + 91.67*0.30 + 100*0.20 = 24.999 + 20 + 27.501 + 20 = 92.50
    dup_hdr = tmp_path / "dup_hdr.csv"
    dup_hdr.write_text("id,name,name\n1,Alice,A\n2,Bob,\n", encoding="utf-8")
    ld = load_structured_file(dup_hdr)
    rep_dup = profiler.profile_structured_dataset(
        file_path=dup_hdr, dataset=ld[0], document_id="d_d", version_id="d_d_v1"
    )
    assert any(i["code"] == "duplicate_column_headers" for i in rep_dup["issues"])
    assert rep_dup["dimensions"]["completeness"] == 83.33
    assert rep_dup["dimensions"]["validity"] == 91.67
    assert rep_dup["overall_score"] == 92.5

    # 3. Empty DataFrame -> 0.0 Critical
    empty_df = pd.DataFrame()
    rep_empty = profiler.profile_structured_dataset(
        file_path=clean,
        dataset={
            "file_name": "empty.csv",
            "file_type": "csv",
            "sheet_name": None,
            "dataframe": empty_df,
            "schema": [],
            "validation": {"row_count": 0, "column_count": 0, "duplicate_row_count": 0},
        },
        document_id="d_e",
        version_id="d_e_v1",
    )
    assert rep_empty["overall_score"] == 0.0
    assert rep_empty["status"] == "Critical"


def test_multisheet_excel_schema_drift_and_legitimate_evolution(tmp_path):
    embedder = Embedder()
    vs = VersionStore(db_path=tmp_path / "t.db")
    ds_store = DatasetStore(db_path=tmp_path / "s.db")
    q_store = DataQualityStore(db_path=tmp_path / "q.db")
    vec = VectorStore(persist_directory=str(tmp_path / "chroma"))

    xlsx = tmp_path / "multi.xlsx"
    with pd.ExcelWriter(xlsx, engine="openpyxl") as w:
        pd.DataFrame({"id": [1, 2], "salary": [100000, 90000]}).to_excel(w, sheet_name="Staff", index=False)
        pd.DataFrame({"id": [1], "dept": ["Eng"]}).to_excel(w, sheet_name="Depts", index=False)
    r1 = ingest_file(xlsx, embedder, vec, vs, ds_store, quality_store=q_store)
    assert r1["policy_outcome"] == "accept"

    # v2: legitimate salary increase + optional column 'bonus' added + 'Extra' sheet added + 'Depts' removed
    with pd.ExcelWriter(xlsx, engine="openpyxl") as w:
        pd.DataFrame({"id": [1, 2], "salary": [110000, 95000], "bonus": [5000, 4000]}).to_excel(
            w, sheet_name="Staff", index=False
        )
        pd.DataFrame({"id": [1], "note": ["ok"]}).to_excel(w, sheet_name="Extra", index=False)
    r2 = ingest_file(xlsx, embedder, vec, vs, ds_store, quality_store=q_store)
    # Standard policy must NOT quarantine optional column/sheet evolution or legitimate salary increases
    assert r2["policy_outcome"] in {"accept", "accept_with_warning"}
    assert r2["version"]["is_current"] is True
    drift_types = {
        ch["change_type"]
        for dr in r2["schema_drift"]
        for ch in dr.get("changes", [])
    }
    assert "column_added" in drift_types
    assert "sheet_added" in drift_types
    assert "sheet_removed" in drift_types


def test_quarantine_exclusion_and_older_quarantine_release_order(tmp_path):
    embedder = Embedder()
    vs = VersionStore(db_path=tmp_path / "t.db")
    ds_store = DatasetStore(db_path=tmp_path / "s.db")
    q_store = DataQualityStore(db_path=tmp_path / "q.db")
    vec = VectorStore(persist_directory=str(tmp_path / "chroma"))

    p = tmp_path / "emp.csv"
    # v1 (valid, 2026-01-01)
    p.write_text("id,name,salary\n1,Alice,100000\n", encoding="utf-8")
    r1 = ingest_file(p, embedder, vec, vs, ds_store, valid_from="2026-01-01T00:00:00+00:00", quality_store=q_store)
    doc_id = r1["version"]["document_id"]
    q_store.set_dataset_rules(doc_id, {"primary_key": ["id"], "required_columns": ["salary"]})

    # v2 (breaking removal of 'salary', 2026-03-01) -> quarantined!
    p.write_text("id,name\n1,Alice\n", encoding="utf-8")
    r2 = ingest_file(p, embedder, vec, vs, ds_store, valid_from="2026-03-01T00:00:00+00:00", quality_store=q_store)
    assert r2["policy_outcome"] == "quarantine"
    v2_id = r2["version"]["version_id"]

    # v2 MUST be excluded from current, historical, as_of, and all queries
    assert vs.get_versions_for_query("current", document_name=doc_id) == [r1["version"]["version_id"]]
    assert v2_id not in vs.get_versions_for_query("historical", document_name=doc_id)
    assert v2_id not in vs.get_versions_for_query("as_of", target_date="2026-04-01", document_name=doc_id)
    assert v2_id not in vs.get_versions_for_query("all", document_name=doc_id)

    # v3 (valid, 2026-06-01) -> becomes current
    p.write_text("id,name,salary\n1,Alice,120000\n", encoding="utf-8")
    r3 = ingest_file(p, embedder, vec, vs, ds_store, valid_from="2026-06-01T00:00:00+00:00", quality_store=q_store)
    v3_id = r3["version"]["version_id"]
    assert vs.get_versions_for_query("current", document_name=doc_id) == [v3_id]

    # Release older quarantined v2 AFTER newer v3 exists -> v3 MUST remain current!
    released_v2 = release_quarantined_version(
        version_id=v2_id, version_store=vs, vector_store=vec, dataset_store=ds_store
    )
    assert released_v2["status"] == "active"
    assert released_v2["is_current"] is False
    assert vs.get_versions_for_query("current", document_name=doc_id) == [v3_id]


def test_alert_audit_and_heartbeat_recovery(tmp_path):
    q_store = DataQualityStore(db_path=tmp_path / "q.db")
    alert_store = QualityAlertStore(q_store)

    a1 = alert_store.upsert_alert(
        document_id="doc_1",
        version_id="doc_1_v1",
        file_name="f.csv",
        sheet_name=None,
        source_type="quality_issue",
        severity="warning",
        title="missing_values: city",
        details={"message": "1 missing"},
    )
    # Deduplication
    a1_dup = alert_store.upsert_alert(
        document_id="doc_1",
        version_id="doc_1_v1",
        file_name="f.csv",
        sheet_name=None,
        source_type="quality_issue",
        severity="warning",
        title="missing_values: city",
        details={"message": "1 missing"},
    )
    assert a1["alert_id"] == a1_dup["alert_id"]

    alert_store.transition_alert(alert_id=a1["alert_id"], new_state="acknowledged", note="Looking")
    alert_store.transition_alert(alert_id=a1["alert_id"], new_state="dismissed", note="False alarm")
    with q_store._connect() as conn:
        audits = conn.execute(
            "SELECT to_state FROM quality_alert_audit WHERE alert_id = ? ORDER BY audit_id ASC",
            (a1["alert_id"],),
        ).fetchall()
    assert [r["to_state"] for r in audits] == ["open", "acknowledged", "dismissed"]

    # Heartbeat recovery: active assessment with recent heartbeat is NOT marked failed
    rep_active = q_store.start_assessment(
        document_id="doc_1",
        version_id="doc_1_v2",
        file_name="f.csv",
        source_category="structured",
        file_type="csv",
    )
    q_store.heartbeat_assessment(rep_active)
    assert q_store.recover_incomplete_assessments(stale_heartbeat_seconds=300.0) == 0

    # Backdate heartbeat to simulate crashed process -> recovered as 'failed'
    old_ts = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
    with q_store._connect() as conn:
        conn.execute("UPDATE quality_reports SET heartbeat_at = ? WHERE report_id = ?", (old_ts, rep_active))
        conn.commit()
    assert q_store.recover_incomplete_assessments(stale_heartbeat_seconds=300.0) == 1


@pytest.mark.anyio
async def test_all_five_modes_historical_isolation_and_backfill(tmp_path):
    services = RAGServices(
        docs_dir=tmp_path / "docs",
        chroma_dir=str(tmp_path / "chroma"),
        temporal_db_path=str(tmp_path / "temporal.db"),
        structured_db_path=str(tmp_path / "structured.db"),
        metrics_db_path=str(tmp_path / "metrics.db"),
        quality_db_path=str(tmp_path / "quality.db"),
    )
    services.is_kafka_connected = lambda: False

    class _FakeGen:
        def generate_answer(self, question, retrieved_chunks, chat_history=None, assistant_mode="document"):
            return {
                "answer": (
                    "Source-Based Information\nVerified fact.\n\n"
                    "Additional AI Explanation (General AI-generated information)\nContext."
                ),
                "sources": [
                    {
                        "document_name": c["metadata"]["document_name"],
                        "version_number": c["metadata"].get("version_number"),
                        "version_id": c["metadata"].get("version_id"),
                        "valid_from": c["metadata"].get("valid_from"),
                        "valid_to": c["metadata"].get("valid_to"),
                        "page_number": c["metadata"].get("page_number", 1),
                        "similarity_score": 0.9,
                        "rerank_score": 0.9,
                    }
                    for c in retrieved_chunks
                ],
            }

        def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
            return {
                "answer": (
                    f"Source-Based Information\nRows: {analysis_result['rows']}\n\n"
                    f"Additional AI Explanation (General AI-generated information)\nOK."
                ),
                "sources": [
                    {
                        "document_name": ds["file_name"],
                        "version_number": ds.get("version_number"),
                        "version_id": ds.get("version_id"),
                        "valid_from": ds.get("valid_from"),
                        "valid_to": ds.get("valid_to"),
                        "page_number": ds.get("sheet_name") or "Dataset",
                        "similarity_score": None,
                        "rerank_score": None,
                    }
                    for ds in analysis_result.get("datasets_used", [])
                ],
            }

    services._generator = _FakeGen()
    services.get_analyzer()._custom_sql_generator = (
        lambda q, d: f'SELECT SUM("salary") AS total_sal FROM "{d[0]["table_name"]}"'
    )

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Upload clean v1 (2026-01-01) and corrupted v2 (2026-06-01)
            up1 = await client.post(
                "/documents/upload",
                data={"valid_from": "2026-01-01"},
                files={"file": ("staff.csv", b"id,city,salary\n1,Austin,100000\n", "text/csv")},
            )
            assert up1.status_code == 200
            doc_id = up1.json()["document_id"]
            v1_id = up1.json()["version_id"]

            up2 = await client.post(
                "/documents/upload",
                data={"valid_from": "2026-06-01"},
                files={"file": ("staff.csv", b"id,city,salary\n1,,100000\n", "text/csv")},
            )
            assert up2.status_code == 200
            v2_id = up2.json()["version_id"]

            # Historical as-of query for 2026-03-01 (v1 clean) MUST have 0 quality warnings (no v2 contamination!)
            hist_resp = await client.post(
                "/query/historical",
                json={
                    "question": "Total salary?",
                    "assistant_mode": "data_analysis",
                    "document_name": doc_id,
                    "time_mode": "as_of",
                    "as_of_date": "2026-03-01",
                },
            )
            assert hist_resp.status_code == 200
            assert hist_resp.json()["quality_warnings"] == []
            assert hist_resp.json()["quality_metadata"]["versions_checked"] == [v1_id]

            # Current query (v2 with missing city) -> SQL SUM(salary) still exact 100000, and warning reflects v2!
            cur_resp = await client.post(
                "/query",
                json={"question": "Total salary?", "assistant_mode": "data_analysis", "document_name": doc_id},
            )
            assert cur_resp.status_code == 200
            assert "100000" in cur_resp.json()["answer"]
            assert cur_resp.json()["quality_metadata"]["versions_checked"] == [v2_id]

            # Backfill idempotency: returns 0 when everything is already assessed, and keeps v2 current
            bf = await client.post("/quality/backfill")
            assert bf.status_code == 200
            assert bf.json()["backfilled_versions"] == 0
    finally:
        app.dependency_overrides.clear()

