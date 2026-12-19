import pandas as pd
import pymupdf
import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.embeddings import Embedder, VectorStore
from src.ingestion.pipeline import ingest_file, release_quarantined_version
from src.ingestion.structured_loader import load_structured_file
from src.quality import (
    AnomalyDetector,
    DataQualityProfiler,
    DataQualityStore,
    QualityAlertStore,
    SchemaDriftDetector,
)
from src.structured.dataset_store import DatasetStore
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore


def test_phase9_structured_profiler_raw_coercion_and_scoring(tmp_path):
    q_store = DataQualityStore(db_path=tmp_path / "quality.db")
    profiler = DataQualityProfiler()

    # Corrupted employee CSV: malformed salary 'abc', invalid date, duplicate PK, exact dup row, whitespace-only city, inconsistent casing
    csv_path = tmp_path / "emp_bad.csv"
    csv_path.write_text(
        "id,name,city,salary,joined\n"
        "1,Alice,Austin,100000,2024-01-10\n"
        "1,Alice,Austin,100000,2024-01-10\n"
        "2,Bob,   ,abc,not-a-date\n"
        "3,Carol,austin ,95000,2024-03-01\n",
        encoding="utf-8",
    )
    loaded = load_structured_file(csv_path)
    rules = {
        "primary_key": ["id"],
        "expected_dtypes": {"salary": "integer", "joined": "datetime"},
        "domain_rules": {"salary": {"min": 0}},
    }
    rep = profiler.profile_structured_dataset(
        file_path=csv_path,
        dataset=loaded[0],
        document_id="doc_emp",
        version_id="doc_emp_v1",
        rules=rules,
    )
    codes = {i["code"] for i in rep["issues"]}
    assert "duplicate_rows" in codes
    assert "duplicate_primary_key" in codes
    assert "whitespace_only_values" in codes
    assert "invalid_numeric_values" in codes
    assert "invalid_date_values" in codes
    assert "inconsistent_categorical_values" in codes
    assert 0.0 <= rep["overall_score"] < 80.0
    assert rep["status"] in {"Warning", "Critical"}

    # Idempotent persistence
    saved1 = q_store.save_quality_report(rep)
    saved2 = q_store.save_quality_report(rep)
    assert saved1["report_id"] == saved2["report_id"]
    assert len(q_store.list_reports(document_id="doc_emp")) == 1


def test_phase9_unstructured_pdf_and_txt_profiling(tmp_path):
    profiler = DataQualityProfiler()

    # PDF with 1 normal page and 1 empty page
    pdf_path = tmp_path / "sample.pdf"
    doc = pymupdf.open()
    p1 = doc.new_page()
    p1.insert_text((72, 72), "Operating systems manage CPU scheduling, memory, and I/O devices cleanly.")
    doc.new_page()  # empty page
    doc.save(pdf_path)
    doc.close()

    rep_pdf = profiler.profile_unstructured_document(
        file_path=pdf_path,
        chunks=[{"text": "Operating systems manage CPU scheduling, memory, and I/O devices cleanly."}],
        document_id="doc_pdf",
        version_id="doc_pdf_v1",
    )
    pdf_codes = {i["code"] for i in rep_pdf["issues"]}
    assert "empty_pages" in pdf_codes
    assert rep_pdf["dimensions"]["completeness"] == 50.0


def test_phase9_schema_drift_and_anomalies_and_quarantine(tmp_path):
    embedder = Embedder()
    vs = VersionStore(db_path=tmp_path / "temporal.db")
    ds_store = DatasetStore(db_path=tmp_path / "structured.db")
    q_store = DataQualityStore(db_path=tmp_path / "quality.db")
    vec = VectorStore(persist_directory=str(tmp_path / "chroma"))

    p = tmp_path / "emp.csv"
    # v1: clean 6 rows
    p.write_text(
        "id,name,salary\n"
        "1,Alice,100000\n"
        "2,Bob,105000\n"
        "3,Carol,102000\n"
        "4,Dave,98000\n"
        "5,Eve,101000\n"
        "6,Frank,99000\n",
        encoding="utf-8",
    )
    r1 = ingest_file(p, embedder, vec, vs, ds_store, quality_store=q_store)
    doc_id = r1["version"]["document_id"]
    assert r1["policy_outcome"] == "accept"
    assert r1["quality_reports"][0]["status"] == "Healthy"

    # Configure required column contract so removing 'salary' is breaking
    q_store.set_dataset_rules(doc_id, {"primary_key": ["id"], "required_columns": ["salary"]})

    # v2: extreme outlier salary (9999999) -> should accept_with_warning, NEVER quarantine solely for outlier!
    p.write_text(
        "id,name,salary\n"
        "1,Alice,100000\n"
        "2,Bob,105000\n"
        "3,Carol,102000\n"
        "4,Dave,98000\n"
        "5,Eve,101000\n"
        "6,Frank,9999999\n",
        encoding="utf-8",
    )
    r2 = ingest_file(p, embedder, vec, vs, ds_store, quality_store=q_store)
    assert r2["policy_outcome"] == "accept_with_warning"
    assert r2["version"]["is_current"] is True
    assert any(a["anomaly_type"] == "statistical_outlier" for a in r2["anomalies"])

    # v3: remove required column 'salary' -> breaking schema drift -> quarantined; v2 MUST stay current!
    p.write_text(
        "id,name\n"
        "1,Alice\n"
        "2,Bob\n",
        encoding="utf-8",
    )
    r3 = ingest_file(p, embedder, vec, vs, ds_store, quality_store=q_store)
    assert r3["policy_outcome"] == "quarantine"
    assert r3["version"]["status"] == "quarantined"
    assert r3["version"]["is_current"] is False

    # Confirm v2 is still active current version in VersionStore & DatasetStore
    current_vids = vs.get_versions_for_query(time_mode="current", document_name=doc_id)
    assert current_vids == [r2["version"]["version_id"]]

    # Release quarantined v3 -> becomes current
    released = release_quarantined_version(
        version_id=r3["version"]["version_id"],
        version_store=vs,
        vector_store=vec,
        dataset_store=ds_store,
    )
    assert released["status"] == "active"
    assert released["is_current"] is True


def test_phase9_anomaly_zero_variance_and_distribution_shift(tmp_path):
    vs = VersionStore(db_path=tmp_path / "t.db")
    ds_store = DatasetStore(db_path=tmp_path / "s.db")
    q_store = DataQualityStore(db_path=tmp_path / "q.db")
    detector = AnomalyDetector(quality_store=q_store, dataset_store=ds_store, version_store=vs)

    # Constant column -> zero variance -> zero anomalies
    df_const = pd.DataFrame({"id": list(range(1, 11)), "val": [50] * 10})
    r1 = vs.register_document_version("const.csv", "hc1")
    ds1 = ds_store.register_datasets(
        [{"file_name": "const.csv", "file_type": "csv", "sheet_name": None, "dataframe": df_const, "schema": [{"name": "id", "dtype": "integer"}, {"name": "val", "dtype": "integer"}], "validation": {"row_count": 10, "column_count": 2}, "content_hash": "hc1"}],
        r1["version"]["document_id"],
        r1["version"]["version_id"],
    )[0]["dataset"]
    assert detector.detect_for_version(
        document_id=r1["version"]["document_id"],
        version_id=r1["version"]["version_id"],
        datasets=[{**ds1, "dataframe": df_const}],
    ) == []

    # Distribution shift with n=25
    df_a = pd.DataFrame({"id": list(range(1, 26)), "score": [10.0 + (i % 3) for i in range(25)]})
    df_b = pd.DataFrame({"id": list(range(1, 26)), "score": [100.0 + (i % 3) for i in range(25)]})
    ra = vs.register_document_version("dist.csv", "hda")
    ds_store.register_datasets(
        [{"file_name": "dist.csv", "file_type": "csv", "sheet_name": None, "dataframe": df_a, "schema": [{"name": "id", "dtype": "integer"}, {"name": "score", "dtype": "float"}], "validation": {"row_count": 25, "column_count": 2}, "content_hash": "hda"}],
        ra["version"]["document_id"],
        ra["version"]["version_id"],
    )
    rb = vs.register_document_version("dist.csv", "hdb")
    dsb = ds_store.register_datasets(
        [{"file_name": "dist.csv", "file_type": "csv", "sheet_name": None, "dataframe": df_b, "schema": [{"name": "id", "dtype": "integer"}, {"name": "score", "dtype": "float"}], "validation": {"row_count": 25, "column_count": 2}, "content_hash": "hdb"}],
        rb["version"]["document_id"],
        rb["version"]["version_id"],
    )[0]["dataset"]

    anoms = detector.detect_for_version(
        document_id=rb["version"]["document_id"],
        version_id=rb["version"]["version_id"],
        datasets=[{**dsb, "dataframe": df_b}],
    )
    assert any(a["anomaly_type"] == "distribution_shift" for a in anoms)


@pytest.mark.anyio
async def test_phase9_api_endpoints_and_trust_warnings(tmp_path):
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
        def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
            return {
                "answer": (
                    f"Source-Based Information\nRows: {analysis_result['rows']}\n\n"
                    f"Additional AI Explanation (General AI-generated information)\nDone."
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
        lambda q, d: f'SELECT COUNT(*) AS cnt FROM "{d[0]["table_name"]}"'
    )

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            up = await client.post(
                "/documents/upload",
                files={
                    "file": (
                        "emp_warn.csv",
                        b"id,city,salary\n1,Austin,100000\n2,,90000\n",
                        "text/csv",
                    )
                },
            )
            assert up.status_code == 200
            doc_id = up.json()["document_id"]

            q_sum = await client.get("/quality/summary")
            assert q_sum.status_code == 200
            assert q_sum.json()["assessed_count"] == 1

            al_resp = await client.get(f"/quality/alerts?document_id={doc_id}")
            assert al_resp.status_code == 200
            alerts = al_resp.json()["alerts"]
            assert len(alerts) >= 1

            ack = await client.post(
                f"/quality/alerts/{alerts[0]['alert_id']}/transition",
                json={"state": "acknowledged", "note": "Reviewed"},
            )
            assert ack.status_code == 200
            assert ack.json()["alert"]["state"] == "acknowledged"

            qr = await client.post(
                "/query",
                json={
                    "question": "How many rows?",
                    "assistant_mode": "data_analysis",
                    "document_name": doc_id,
                },
            )
            assert qr.status_code == 200
            qd = qr.json()
            assert len(qd["quality_warnings"]) >= 1
            assert qd["quality_metadata"]["warning_count"] >= 1
    finally:
        app.dependency_overrides.clear()
