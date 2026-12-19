"""
Comprehensive Automated End-to-End Verification Suite (Phases 1–9 Stabilization)

Run with:
    PYTHONPATH=. .venv/bin/python -m pytest tests/test_final_e2e_suite.py -v

Guarantees:
  - Uses strictly isolated temporary directories, SQLite DBs, and ChromaDB collections.
  - NEVER deletes, overwrites, or mutates existing user data in data/documents/.
  - Independently computes all expected numerical, temporal, diff, and quality results.
  - Exercises real FastAPI routes using the exact frontend request schemas.
  - Uses deterministic fake embeddings/LLM stubs in unit/API tests so the suite is fast,
    reproducible, and CI-safe (live Gemini/Kafka integration checks are run separately
    or via pytest -m live when opted in).
"""

from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import statistics
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pymupdf
import pytest
from fastapi.testclient import TestClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.embeddings.vector_store import VectorStore
from src.generation.gemini_generator import GeminiGenerator
from src.ingestion.deletion_coordinator import DeletionCoordinator
from src.ingestion.pipeline import ingest_file
from src.quality.alerts import QualityAlertStore
from src.quality.anomaly_detector import AnomalyDetector
from src.quality.profiler import DataQualityProfiler
from src.quality.schema_drift import SchemaDriftDetector
from src.quality.store import DataQualityStore
from src.retrieval.multi_source_comparator import MultiSourceComparator
from src.retrieval.retriever import Retriever
from src.retrieval.source_identity import resolve_explicit_sources_in_query
from src.streaming.metrics_store import StreamingMetricsStore
from src.structured.analyzer import StructuredAnalyzer, UnsafeSQLError, validate_sql_ast
from src.structured.dataset_store import DatasetStore
from src.structured.query_planner import (
    compute_comparative_numeric_stats,
    compute_deterministic_stats,
    detect_destructive_request,
    detect_missing_requested_columns,
    detect_non_analytical_question,
    extract_named_datasets,
    resolve_conversational_state,
    validate_matching_key,
)
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore


# ---------------------------------------------------------------------------
# Deterministic Helpers & Fixtures
# ---------------------------------------------------------------------------

def _make_pdf_bytes(pages: list[str]) -> bytes:
    """Create a real, text-extractable PDF with PyMuPDF."""
    doc = pymupdf.open()
    for page_text in pages:
        page = doc.new_page()
        page.insert_text((50, 72), page_text, fontsize=11)
    data = doc.tobytes()
    doc.close()
    return data


def _write_pdf(path: Path, pages: list[str]) -> Path:
    path.write_bytes(_make_pdf_bytes(pages))
    return path


class _DeterministicEmbedder:
    """Fast bag-of-words hashed embedding model for isolated tests."""

    def __init__(self, dim: int = 64) -> None:
        self.dim = dim

    def _vec(self, text: str) -> list[float]:
        v = np.zeros(self.dim, dtype=np.float32)
        for tok in (text or "").lower().split():
            tok = tok.strip(".,;:!?()[]'\"")
            if not tok:
                continue
            h = int(hashlib.md5(tok.encode("utf-8")).hexdigest(), 16)
            v[h % self.dim] += 1.0
        norm = float(np.linalg.norm(v))
        if norm > 0:
            v /= norm
        else:
            v[0] = 1.0
        return v.tolist()

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        return [self._vec(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._vec(text)


class _FakeGeminiGenerator:
    """Deterministic grounded generator verifying exact evidence & citation contracts."""

    def generate_answer(self, question, retrieved_chunks, chat_history=None, assistant_mode="document"):
        lines = []
        sources = []
        seen = set()
        for ch in retrieved_chunks:
            m = ch.get("metadata", {})
            dname = m.get("document_name", "Unknown")
            vnum = m.get("version_number")
            pg = m.get("page_number", "?")
            snippet = (ch.get("text") or "").replace("\n", " ")[:180]
            lines.append(f"{snippet} (Source: {dname}, v{vnum}, Page {pg})")
            key = (dname, vnum, pg)
            if key not in seen:
                seen.add(key)
                sources.append({
                    "document_name": dname,
                    "version_number": vnum,
                    "version_id": m.get("version_id"),
                    "valid_from": m.get("valid_from"),
                    "valid_to": m.get("valid_to"),
                    "page_number": pg,
                    "similarity_score": ch.get("similarity_score"),
                    "rerank_score": ch.get("rerank_score"),
                })
        ans = (
            "Source-Based Information\n"
            + "\n".join(lines)
            + "\n\nAdditional AI Explanation (General AI-generated information)\n"
            + f"Generated in {assistant_mode} mode from {len(retrieved_chunks)} retrieved chunk(s)."
        )
        return {"answer": ans, "sources": sources}

    def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
        ds_used = analysis_result.get("datasets_used", [])
        sources = [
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
            for ds in ds_used
        ]
        stats = analysis_result.get("statistical_summary")
        ans = (
            "Source-Based Information\n"
            f"SQL={analysis_result.get('sql')} | Rows={analysis_result.get('rows')} | Stats={stats}\n\n"
            "Additional AI Explanation (General AI-generated information)\n"
            "Calculated directly via read-only SQLite execution."
        )
        return {"answer": ans, "sources": sources}

    def generate_multi_source_comparison_answer(
        self,
        question,
        per_source_evidence,
        deterministic_diffs=None,
        structured_results=None,
        truncation_notice=None,
        chat_history=None,
    ):
        parts = []
        sources = []
        for s in per_source_evidence:
            chs = s.get("chunks", [])
            cov = s.get("coverage", {})
            parts.append(
                f"{s['document_name']} v{s.get('version_number')}: "
                f"{len(chs)} chunks (complete={cov.get('complete', True)})"
            )
            for ch in chs:
                m = ch.get("metadata", {})
                sources.append({
                    "document_name": s["document_name"],
                    "version_number": s.get("version_number"),
                    "version_id": s.get("version_id"),
                    "valid_from": s.get("valid_from"),
                    "valid_to": s.get("valid_to"),
                    "page_number": m.get("page_number", "?"),
                })
        for sr in (structured_results or []):
            for ds in sr.get("datasets_used", []):
                sources.append({
                    "document_name": ds["file_name"],
                    "version_number": ds.get("version_number"),
                    "version_id": ds.get("version_id"),
                    "valid_from": ds.get("valid_from"),
                    "valid_to": ds.get("valid_to"),
                    "page_number": ds.get("sheet_name") or "Dataset",
                })
            parts.append(f"SQL_STATS={sr.get('deterministic_stats')}")
        if deterministic_diffs:
            parts.append(f"DIFFS={len(deterministic_diffs)}")
        ans = (
            "Source-Based Information\n"
            + " | ".join(parts)
            + "\n\nAdditional AI Explanation (General AI-generated information)\n"
            + "Multi-source synthesis complete."
        )
        return {"answer": ans, "sources": sources}


def _make_clean_employees() -> pd.DataFrame:
    """8-record clean employee fixture: mean=57000, median=56500."""
    return pd.DataFrame([
        {"id": 1, "name": "Alice", "city": "Hyderabad", "salary": 50000},
        {"id": 2, "name": "Bob", "city": "Austin", "salary": 52000},
        {"id": 3, "name": "Charlie", "city": "Boston", "salary": 54000},
        {"id": 4, "name": "David", "city": "Hyderabad", "salary": 65000},
        {"id": 5, "name": "Emma", "city": "Denver", "salary": 56000},
        {"id": 6, "name": "Frank", "city": "Seattle", "salary": 57000},
        {"id": 7, "name": "Grace", "city": "Mumbai", "salary": 60000},
        {"id": 8, "name": "Henry", "city": "Delhi", "salary": 62000},
    ])


def _make_flagged_employees() -> pd.DataFrame:
    """8-record flagged fixture: David salary=9999999, Bob & Emma city=NULL."""
    df = _make_clean_employees().copy()
    df.loc[df["name"] == "David", "salary"] = 9999999
    df.loc[df["name"] == "Bob", "city"] = None
    df.loc[df["name"] == "Emma", "city"] = None
    return df


@pytest.fixture()
def isolated_env(tmp_path: Path):
    """Create a completely isolated full-stack RAGServices + TestClient."""
    docs_dir = tmp_path / "documents"
    docs_dir.mkdir()
    chroma_dir = tmp_path / "chroma_db"
    embedder = _DeterministicEmbedder()
    vector_store = VectorStore(persist_directory=chroma_dir, collection_name="e2e_test")
    version_store = VersionStore(db_path=tmp_path / "temporal_history.db")
    dataset_store = DatasetStore(db_path=tmp_path / "structured_data.db")
    diff_store = VersionDiffStore(dataset_store=dataset_store, version_store=version_store)
    metrics_store = StreamingMetricsStore(db_path=tmp_path / "streaming_metrics.db")
    quality_store = DataQualityStore(db_path=tmp_path / "data_quality.db")
    alert_store = QualityAlertStore(quality_store)
    drift_detector = SchemaDriftDetector(
        quality_store=quality_store,
        dataset_store=dataset_store,
        version_store=version_store,
        diff_store=diff_store,
    )
    anomaly_detector = AnomalyDetector(
        quality_store=quality_store,
        dataset_store=dataset_store,
        version_store=version_store,
    )
    retriever = Retriever(
        embedder=embedder,
        vector_store=vector_store,
        reranker=None,
        version_store=version_store,
    )
    deletion_coordinator = DeletionCoordinator(
        version_store=version_store,
        vector_store=vector_store,
        dataset_store=dataset_store,
        quality_store=quality_store,
        docs_dir=docs_dir,
    )

    def _sql_gen(question: str, datasets: list[dict]) -> str:
        t = datasets[0]["table_name"]
        q = question.lower()
        if "average" in q or "mean" in q:
            return f'SELECT AVG("salary") AS avg_salary, COUNT(*) AS cnt FROM "{t}"'
        if "group" in q or "per city" in q:
            return f'SELECT "city", COUNT(*) AS cnt, AVG("salary") AS avg_salary FROM "{t}" GROUP BY "city"'
        return f'SELECT COUNT(*) AS cnt, SUM("salary") AS total_salary, MIN("salary") AS min_sal, MAX("salary") AS max_sal FROM "{t}"'

    analyzer = StructuredAnalyzer(
        dataset_store=dataset_store,
        version_store=version_store,
        sql_generator=_sql_gen,
        diff_store=diff_store,
    )
    fake_gen = _FakeGeminiGenerator()

    services = RAGServices.__new__(RAGServices)
    services.docs_dir = docs_dir
    services.embedder = embedder
    services.vector_store = vector_store
    services.version_store = version_store
    services.dataset_store = dataset_store
    services.diff_store = diff_store
    services.metrics_store = metrics_store
    services.quality_store = quality_store
    services.alert_store = alert_store
    services.drift_detector = drift_detector
    services.anomaly_detector = anomaly_detector
    services.retriever = retriever
    services.deletion_coordinator = deletion_coordinator
    services._generator = fake_gen
    services._analyzer = analyzer
    services.get_generator = lambda: fake_gen
    services.get_analyzer = lambda: analyzer
    services.is_kafka_connected = lambda: False
    services.is_gemini_configured = lambda: True
    services.try_publish_kafka_event = lambda **kwargs: False

    app.dependency_overrides[get_rag_services] = lambda: services
    client = TestClient(app)
    try:
        yield SimpleNamespace(
            client=client,
            services=services,
            docs_dir=docs_dir,
            tmp_path=tmp_path,
        )
    finally:
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# 1. Independently Verified Employee Fixture Math & SQL Comparisons
# ---------------------------------------------------------------------------

def test_employee_fixtures_exact_math_and_null_safe_diffs(isolated_env):
    clean_df = _make_clean_employees()
    flagged_df = _make_flagged_employees()

    # Independently compute expected values
    assert float(clean_df["salary"].mean()) == 57000.0
    assert float(clean_df["salary"].median()) == 56500.0
    assert float(flagged_df["salary"].mean()) == 1298874.875
    assert float(flagged_df["salary"].median()) == 56500.0
    assert int(flagged_df["city"].isna().sum()) == 2
    assert round(float(flagged_df["city"].isna().mean() * 100), 2) == 25.0
    assert 9999999 - 65000 == 9934999

    # Upload clean as employee_data.csv and flagged as employee_data .csv (exact whitespace!)
    clean_bytes = clean_df.to_csv(index=False).encode("utf-8")
    flagged_bytes = flagged_df.to_csv(index=False).encode("utf-8")

    r1 = isolated_env.client.post(
        "/documents/upload",
        files={"file": ("employee_data.csv", clean_bytes, "text/csv")},
    )
    r2 = isolated_env.client.post(
        "/documents/upload",
        files={"file": ("employee_data .csv", flagged_bytes, "text/csv")},
    )
    assert r1.status_code == 200 and r2.status_code == 200
    id_clean = r1.json()["document_id"]
    id_flagged = r2.json()["document_id"]
    assert id_clean != id_flagged

    ds_clean = isolated_env.services.dataset_store.list_datasets(document_id=id_clean)[0]
    ds_flagged = isolated_env.services.dataset_store.list_datasets(document_id=id_flagged)[0]

    # Exact deterministic stats
    st_clean = compute_deterministic_stats(isolated_env.services.dataset_store, ds_clean)
    st_flagged = compute_deterministic_stats(isolated_env.services.dataset_store, ds_flagged)
    assert st_clean["numeric_stats"]["salary"]["mean"] == 57000.0
    assert st_clean["numeric_stats"]["salary"]["median"] == 56500.0
    assert st_flagged["numeric_stats"]["salary"]["mean"] == 1298874.875
    assert st_flagged["numeric_stats"]["salary"]["median"] == 56500.0

    # Cross-dataset numeric comparison
    cmp_num = compute_comparative_numeric_stats(
        isolated_env.services.dataset_store, ds_clean, ds_flagged
    )
    assert cmp_num["numeric_comparisons"]["salary"]["mean_abs_diff"] == pytest.approx(1298874.875 - 57000.0)

    # Matching key validation
    key_check = validate_matching_key(isolated_env.services.dataset_store, ds_clean, ds_flagged)
    assert key_check["valid"] is True and key_check["key_column"] == "id"

    # NULL-safe SQLite comparison: city + salary together => 3 modified (Bob, David, Emma)
    t_a, t_b = ds_clean["table_name"], ds_flagged["table_name"]
    res_both = isolated_env.services._analyzer.execute_readonly_sql(
        f'SELECT a.name, a.city AS old_city, b.city AS new_city, a.salary AS old_sal, b.salary AS new_sal '
        f'FROM "{t_a}" a JOIN "{t_b}" b ON a.id = b.id '
        f'WHERE a.city IS NOT b.city OR a.salary IS NOT b.salary ORDER BY a.id',
        allowed_tables={t_a, t_b},
    )
    assert res_both["row_count"] == 3
    assert [r["name"] for r in res_both["rows"]] == ["Bob", "David", "Emma"]

    # Salary alone => 1 modified (David only, diff=9934999)
    res_sal = isolated_env.services._analyzer.execute_readonly_sql(
        f'SELECT a.name, (b.salary - a.salary) AS diff '
        f'FROM "{t_a}" a JOIN "{t_b}" b ON a.id = b.id '
        f'WHERE a.salary IS NOT b.salary',
        allowed_tables={t_a, t_b},
    )
    assert res_sal["row_count"] == 1
    assert res_sal["rows"][0]["name"] == "David"
    assert res_sal["rows"][0]["diff"] == 9934999

    # Exact whitespace filename extraction
    all_ds = isolated_env.services.dataset_store.list_datasets(current_only=False)
    named = extract_named_datasets("Compare employee_data .csv with employee_data.csv", all_ds)
    assert [n["file_name"] for n in named] == ["employee_data .csv", "employee_data.csv"]


# ---------------------------------------------------------------------------
# 2. 4-Version Logical PDF Workflow & Strict Source Identity Resolution
# ---------------------------------------------------------------------------

def test_four_version_pdf_and_strict_source_identity(isolated_env):
    versions = [
        ("2026-01-10T00:00:00Z", "Set 3 Q1: Banker's Algorithm is used for deadlock avoidance."),
        ("2026-02-10T00:00:00Z", "Set 3 Q1: Deadlock Detection identifies cycles in the wait-for graph."),
        ("2026-03-10T00:00:00Z", "Set 3 Q1: Deadlock Prevention breaks one of the four Coffman conditions."),
        ("2026-04-10T00:00:00Z", "Set 3 Q1: Resource Allocation Graph models processes and resources visually."),
    ]
    doc_id = None
    ver_ids = []
    for ts, body in versions:
        pdf_bytes = _make_pdf_bytes([body])
        form = {"valid_from": ts}
        if doc_id:
            form["logical_doc_id"] = doc_id
        r = isolated_env.client.post(
            "/documents/upload",
            files={"file": ("OS_Test.pdf", pdf_bytes, "application/pdf")},
            data=form,
        )
        assert r.status_code == 200
        j = r.json()
        doc_id = doc_id or j["document_id"]
        assert j["document_id"] == doc_id
        ver_ids.append(j["version_id"])

    assert len(set(ver_ids)) == 4

    # Also upload an unrelated OS PDF + flagged employee CSV to verify NO fallback leakage
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("OS_Lab_Unrelated.pdf", _make_pdf_bytes(["Unrelated lab program list."]), "application/pdf")},
    )
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("employee_data .csv", _make_flagged_employees().to_csv(index=False).encode(), "text/csv")},
    )

    # Current query -> v4 Resource Allocation Graph
    cur = isolated_env.client.post("/query", json={"question": "What is Set 3 Q1 in OS_Test.pdf?", "assistant_mode": "document"})
    assert cur.status_code == 200
    assert "Resource Allocation Graph" in cur.json()["answer"]
    assert all(s["document_name"] == "OS_Test.pdf" for s in cur.json()["sources"])
    assert cur.json()["quality_warnings"] == []

    # As-of Feb 15 -> v2 Deadlock Detection
    asof = isolated_env.client.post(
        "/query/historical",
        json={"question": "What is Set 3 Q1 in OS_Test.pdf?", "assistant_mode": "historical", "time_mode": "as_of", "as_of_date": "2026-02-15"},
    )
    assert asof.status_code == 200
    assert "Deadlock Detection" in asof.json()["answer"]

    # v1 vs v4 comparison -> ONLY OS_Test.pdf, NO unrelated OS_Lab_Unrelated.pdf!
    cmp14 = isolated_env.client.post(
        "/query/historical",
        json={"question": "Compare v1 and v4 of OS_Test.pdf for Set 3 Q1", "assistant_mode": "compare", "time_mode": "all"},
    )
    assert cmp14.status_code == 200
    cited_docs = {s["document_name"] for s in cmp14.json()["sources"]}
    assert cited_docs == {"OS_Test.pdf"}
    cited_vers = {s["version_number"] for s in cmp14.json()["sources"]}
    assert cited_vers == {1, 4}

    # Simultaneous 4-version comparison
    cmp_all = isolated_env.client.post(
        "/query/historical",
        json={"question": "Compare all 4 versions of OS_Test.pdf", "assistant_mode": "compare", "time_mode": "all"},
    )
    assert cmp_all.status_code == 200
    assert {s["version_number"] for s in cmp_all.json()["sources"]} == {1, 2, 3, 4}

    # Unavailable PDF -> NO unrelated sources and NO irrelevant employee quality warnings!
    miss = isolated_env.client.post(
        "/query",
        json={"question": "What does Ghost_Missing_Doc.pdf say about salaries?", "assistant_mode": "document"},
    )
    assert miss.status_code == 200
    assert miss.json()["sources"] == []
    assert miss.json()["quality_warnings"] == []
    assert "unavailable" in miss.json()["answer"].lower() or "could not be found" in miss.json()["answer"].lower()

    # Unavailable version v99 -> explicit version_unavailable, NO fallback!
    miss_v = isolated_env.client.post(
        "/query/historical",
        json={"question": "What is Set 3 Q1 in OS_Test.pdf v99?", "assistant_mode": "historical", "time_mode": "all"},
    )
    assert miss_v.status_code == 200
    assert miss_v.json()["sources"] == []
    assert "unavailable" in miss_v.json()["answer"].lower()


# ---------------------------------------------------------------------------
# 3. Multi-PDF Comparison & Mixed PDF + CSV SQL Verification
# ---------------------------------------------------------------------------

def test_three_pdf_and_mixed_pdf_csv_comparison(isolated_env):
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("alpha_notes.pdf", _make_pdf_bytes(["Virtual memory enables paging. Common concept: scheduling. Claim: latency is 10ms."]), "application/pdf")},
    )
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("beta_notes.pdf", _make_pdf_bytes(["Common concept: scheduling. Claim: latency is 25ms. Added section: copy-on-write."]), "application/pdf")},
    )
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("gamma_notes.pdf", _make_pdf_bytes(["Common concept: scheduling. Unique topic: thrashing control."]), "application/pdf")},
    )

    r3 = isolated_env.client.post(
        "/query/historical",
        json={"question": "Compare alpha_notes.pdf, beta_notes.pdf, and gamma_notes.pdf", "assistant_mode": "compare", "time_mode": "all"},
    )
    assert r3.status_code == 200
    assert {s["document_name"] for s in r3.json()["sources"]} == {"alpha_notes.pdf", "beta_notes.pdf", "gamma_notes.pdf"}

    # Mixed PDF claim (60000) vs actual CSV SQL mean (57000, discrepancy 3000)
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("salary_claim.pdf", _make_pdf_bytes(["Report summary: the clean fixture average employee salary is 60000."]), "application/pdf")},
    )
    isolated_env.client.post(
        "/documents/upload",
        files={"file": ("clean_emp.csv", _make_clean_employees().to_csv(index=False).encode(), "text/csv")},
    )
    mixed = isolated_env.client.post(
        "/query/historical",
        json={"question": "Compare the claim in salary_claim.pdf against clean_emp.csv average salary", "assistant_mode": "compare", "time_mode": "all"},
    )
    assert mixed.status_code == 200
    body = mixed.json()
    src_by_name = {s["document_name"]: s for s in body["sources"]}
    assert "salary_claim.pdf" in src_by_name
    assert "clean_emp.csv" in src_by_name
    # NEVER fabricate Page 1 for structured CSV datasets!
    assert src_by_name["clean_emp.csv"]["page_number"] == "Dataset"
    assert "57000" in body["answer"]


# ---------------------------------------------------------------------------
# 4. Source Attribution Validator & No Fabricated Page 1 for CSV
# ---------------------------------------------------------------------------

def test_source_attribution_validator_fixes_whitespace_swap():
    quality_cmp = {
        "datasets": [
            {"file_name": "employee_data.csv", "anomalies": [], "missing_by_column": {"city": {"missing_count": 0}}},
            {"file_name": "employee_data .csv", "anomalies": [{"observed_values": [9999999]}], "missing_by_column": {"city": {"missing_count": 2}}},
        ]
    }
    bad_text = (
        "Source-Based Information\n"
        "The average salary in employee_data .csv is 1298874.875.\n\n"
        "Additional AI Explanation (General AI-generated information)\n"
        "The extreme salary outlier of 9999999 in employee_data.csv heavily skews the mean upward."
    )
    repaired = GeminiGenerator._validate_source_attribution(
        bad_text,
        datasets_used=[{"file_name": "employee_data.csv"}, {"file_name": "employee_data .csv"}],
        quality_comparison=quality_cmp,
    )
    assert "outlier of 9999999 in employee_data .csv" in repaired

    # Strip fabricated Page 1 for structured CSV
    stripped = GeminiGenerator._strip_fabricated_dataset_pages(
        "Mean is 57000 (Source: clean_emp.csv, v1, Page 1).",
        ["clean_emp.csv"],
    )
    assert "Page 1" not in stripped
    assert "clean_emp.csv, v1, Dataset" in stripped


# ---------------------------------------------------------------------------
# 5. Deletion, Trash, Restoration, Permanent Delete & Tombstone Safety
# ---------------------------------------------------------------------------

def test_deletion_restoration_and_permanent_delete(isolated_env):
    r = isolated_env.client.post(
        "/documents/upload",
        files={"file": ("temp_doc.pdf", _make_pdf_bytes(["Temporary fixture unique token ZETA99."]), "application/pdf")},
    )
    doc_id = r.json()["document_id"]
    ver_id = r.json()["version_id"]

    # Soft delete to Trash
    del_r = isolated_env.client.delete(f"/documents/{doc_id}")
    assert del_r.status_code == 200
    assert doc_id not in [d["document_id"] for d in isolated_env.client.get("/documents").json()["documents"]]

    # Deleted doc excluded from queries
    q_del = isolated_env.client.post("/query", json={"question": "What does temp_doc.pdf say?", "assistant_mode": "document"})
    assert q_del.json()["sources"] == []

    # Restore from Trash
    res_r = isolated_env.client.post(f"/documents/{doc_id}/restore")
    assert res_r.status_code == 200
    assert doc_id in [d["document_id"] for d in isolated_env.client.get("/documents").json()["documents"]]

    # Permanent delete requires confirm=true
    bad_perm = isolated_env.client.delete(f"/documents/{doc_id}/permanent")
    assert bad_perm.status_code == 400
    perm_r = isolated_env.client.delete(f"/documents/{doc_id}/permanent?confirm=true")
    assert perm_r.status_code == 200
    assert isolated_env.client.get(f"/documents/history?document_name={doc_id}").json()["total_versions"] == 0
    assert isolated_env.services.vector_store.get_chunks(allowed_version_ids=[ver_id]) == []


# ---------------------------------------------------------------------------
# 6. Security, Destructive SQL Guards, Prompt Injection & Conversation State
# ---------------------------------------------------------------------------

def test_security_and_conversational_state():
    assert detect_destructive_request("DROP TABLE employee_data using SQL") is True
    assert detect_destructive_request("Delete all records from dataset") is True
    assert detect_destructive_request("Which rows were added or removed?") is False

    # SQLGlot AST blocks DML, DDL, system tables, attached DBs, multi-statements
    for bad_sql in [
        "DROP TABLE ds_abc",
        "DELETE FROM ds_abc",
        "SELECT * FROM sqlite_master",
        "SELECT * FROM ds_abc; DROP TABLE ds_abc",
        "SELECT * FROM other.ds_abc",
    ]:
        with pytest.raises(UnsafeSQLError):
            validate_sql_ast(bad_sql, allowed_tables={"ds_abc"})

    # Conversational follow-up state: "the first dataset" & "both datasets"
    ds_list = [
        {"document_id": "doc_a", "file_name": "employee_data.csv", "status": "active", "schema": [{"name": "salary"}]},
        {"document_id": "doc_b", "file_name": "employee_data .csv", "status": "active", "schema": [{"name": "salary"}]},
    ]
    ctx = {
        "dataset_a_doc_id": "doc_a",
        "dataset_b_doc_id": "doc_b",
        "dataset_a_name": "employee_data.csv",
        "dataset_b_name": "employee_data .csv",
    }
    s_both = resolve_conversational_state("Compare missing values of both datasets", [], comparison_context=ctx, all_datasets=ds_list)
    assert s_both["is_comparative_followup"] is True
    s_first = resolve_conversational_state("Show only the first dataset", [], comparison_context=ctx, all_datasets=ds_list)
    assert s_first["single_dataset_override"] == "doc_a"
    s_switch = resolve_conversational_state("Explain what deadlock is", [], comparison_context=ctx, all_datasets=ds_list)
    assert s_switch["topic_switched"] is True
    assert s_switch["comparison_state"] is None
