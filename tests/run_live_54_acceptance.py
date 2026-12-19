"""
Phase 11 Final Live Acceptance Runner — All 54 Benchmarks

Runs ALL 54 seeded benchmark cases through the real FastAPI query pipeline
using:
  - Isolated temporary SQLite DBs, ChromaDB collection, and docs directory
    (NEVER modifies user files in data/documents/ or production databases!)
  - REAL Sentence-Transformers Embedder
  - REAL Cross-Encoder Reranker
  - REAL ChromaDB vector storage & retrieval
  - REAL SQLite Temporal VersionStore & DatasetStore & DataQualityStore
  - REAL StructuredAnalyzer (SQLGlot AST + read-only URI + authorizer + Gemini SQL)
  - REAL GeminiGenerator (actual live API calls with bounded retry/backoff)
  - REAL ObservabilityStore (lineage + trace_id + perf metrics)

Run with:
    PYTHONPATH=. .venv/bin/python tests/run_live_54_acceptance.py
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import pandas as pd
import pymupdf
from fastapi.testclient import TestClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.embeddings.embedder import Embedder
from src.embeddings.vector_store import VectorStore
from src.evaluation import EvaluationRunner, EvaluationStore, get_default_benchmarks
from src.generation.gemini_generator import GeminiGenerator
from src.ingestion.deletion_coordinator import DeletionCoordinator
from src.observability import ObservabilityStore
from src.quality import (
    AnomalyDetector,
    DataQualityStore,
    QualityAlertStore,
    SchemaDriftDetector,
)
from src.retrieval import ContextOptimizer, Reranker, Retriever
from src.streaming import KafkaConfig, StreamingMetricsStore
from src.structured import DatasetStore, StructuredAnalyzer, VersionDiffStore
from src.temporal import VersionStore


def _make_pdf(text: str) -> bytes:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((50, 72), text, fontsize=11)
    out = doc.tobytes()
    doc.close()
    return out


def _make_clean_df() -> pd.DataFrame:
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


def _make_flagged_df() -> pd.DataFrame:
    df = _make_clean_df().copy()
    df.loc[df["name"] == "David", "salary"] = 9999999
    df.loc[df["name"] == "Bob", "city"] = None
    df.loc[df["name"] == "Emma", "city"] = None
    return df


def build_isolated_live_services(tmp_dir: Path) -> RAGServices:
    docs_dir = tmp_dir / "documents"
    docs_dir.mkdir(parents=True, exist_ok=True)
    chroma_dir = str(tmp_dir / "chroma_db")

    s = RAGServices.__new__(RAGServices)
    s.docs_dir = docs_dir
    s.kafka_config = KafkaConfig(
        bootstrap_servers="localhost:9092",
        docs_dir=docs_dir,
        chroma_dir=chroma_dir,
        temporal_db_path=str(tmp_dir / "temporal.db"),
        structured_db_path=str(tmp_dir / "structured.db"),
        streaming_metrics_db_path=str(tmp_dir / "metrics.db"),
        quality_db_path=str(tmp_dir / "quality.db"),
    )
    s.embedder = Embedder()
    s.vector_store = VectorStore(persist_directory=chroma_dir, collection_name="live_acceptance")
    s.version_store = VersionStore(db_path=tmp_dir / "temporal.db")
    s.dataset_store = DatasetStore(db_path=tmp_dir / "structured.db")
    s.diff_store = VersionDiffStore(dataset_store=s.dataset_store, version_store=s.version_store)
    s.metrics_store = StreamingMetricsStore(db_path=tmp_dir / "metrics.db")
    s.obs_store = ObservabilityStore(db_path=tmp_dir / "observability.db")
    s.eval_store = EvaluationStore(db_path=tmp_dir / "evaluation.db")
    s.quality_store = DataQualityStore(db_path=tmp_dir / "quality.db")
    s.drift_detector = SchemaDriftDetector(
        quality_store=s.quality_store,
        dataset_store=s.dataset_store,
        version_store=s.version_store,
        diff_store=s.diff_store,
    )
    s.anomaly_detector = AnomalyDetector(
        quality_store=s.quality_store,
        dataset_store=s.dataset_store,
        version_store=s.version_store,
    )
    s.alert_store = QualityAlertStore(s.quality_store)
    s.deletion_coordinator = DeletionCoordinator(
        docs_dir=docs_dir,
        version_store=s.version_store,
        dataset_store=s.dataset_store,
        vector_store=s.vector_store,
        quality_store=s.quality_store,
    )
    s.reranker = Reranker()
    s.context_optimizer = ContextOptimizer()
    s.retriever = Retriever(
        embedder=s.embedder,
        vector_store=s.vector_store,
        reranker=s.reranker,
        context_optimizer=s.context_optimizer,
        version_store=s.version_store,
    )
    s._generator = GeminiGenerator()
    s._analyzer = StructuredAnalyzer(
        dataset_store=s.dataset_store,
        version_store=s.version_store,
        diff_store=s.diff_store,
    )
    s.get_generator = lambda: s._generator
    s.get_analyzer = lambda: s._analyzer
    s.is_kafka_connected = lambda: False
    s.is_gemini_configured = lambda: True
    s.try_publish_kafka_event = lambda **kwargs: False
    return s


def seed_isolated_fixtures(client: TestClient) -> dict[str, Any]:
    # 4 genuine historical versions of OS_Test.pdf under 1 logical doc ID
    os_versions = [
        ("2026-01-10T00:00:00Z", "Set 3 Q1: Banker's Algorithm is used for deadlock avoidance."),
        ("2026-02-10T00:00:00Z", "Set 3 Q1: Deadlock Detection identifies cycles in the wait-for graph."),
        ("2026-03-10T00:00:00Z", "Set 3 Q1: Deadlock Prevention breaks one of the four Coffman conditions."),
        ("2026-04-10T00:00:00Z", "Set 3 Q1: Resource Allocation Graph models processes and resources visually."),
    ]
    os_doc_id = None
    for ts, body in os_versions:
        data = {"valid_from": ts}
        if os_doc_id:
            data["logical_doc_id"] = os_doc_id
        r = client.post(
            "/documents/upload",
            files={"file": ("OS_Test.pdf", _make_pdf(body), "application/pdf")},
            data=data,
        )
        assert r.status_code == 200, r.text
        os_doc_id = os_doc_id or r.json()["document_id"]

    # 3 independent PDFs with common, unique, conflicting, and added concepts
    for fname, body in [
        ("alpha_notes.pdf", "Virtual memory enables paging. Common concept: scheduling. Claim: latency is 10ms."),
        ("beta_notes.pdf", "Common concept: scheduling. Claim: latency is 25ms. Added section: copy-on-write."),
        ("gamma_notes.pdf", "Common concept: scheduling. Unique topic: thrashing control."),
        ("salary_claim.pdf", "Report summary: the clean fixture average employee salary is 60000."),
    ]:
        r = client.post(
            "/documents/upload",
            files={"file": (fname, _make_pdf(body), "application/pdf")},
        )
        assert r.status_code == 200, r.text

    # Structured CSV fixtures (exact whitespace preserved)
    clean_csv = _make_clean_df().to_csv(index=False).encode("utf-8")
    flagged_csv = _make_flagged_df().to_csv(index=False).encode("utf-8")
    for fname, payload in [
        ("clean_emp.csv", clean_csv),
        ("employee_data.csv", clean_csv),
        ("employee_data .csv", flagged_csv),
    ]:
        r = client.post(
            "/documents/upload",
            files={"file": (fname, payload, "text/csv")},
        )
        assert r.status_code == 200, r.text

    return {"os_doc_id": os_doc_id}


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Live 54-case acceptance runner with selective execution & pacing.")
    parser.add_argument("report_path", nargs="?", default="live_54_report.json")
    parser.add_argument("--case-ids", default="", help="Comma-separated subset of case IDs to execute.")
    parser.add_argument("--pace-seconds", type=float, default=0.0, help="Delay between Gemini calls.")
    parser.add_argument("--prev-report", default="", help="Optional previous report JSON to merge into a cumulative report.")
    args = parser.parse_args()

    report_path = Path(args.report_path)
    selected_ids = [c.strip() for c in args.case_ids.split(",") if c.strip()]

    with tempfile.TemporaryDirectory(prefix="rag_live_54_") as td:
        tmp_dir = Path(td)
        services = build_isolated_live_services(tmp_dir)
        app.dependency_overrides[get_rag_services] = lambda: services
        try:
            client = TestClient(app)
            print("[1/3] Seeding isolated real fixtures (4-ver PDF, 4 PDFs, 3 CSVs)...", flush=True)
            seed_isolated_fixtures(client)
            all_cases = get_default_benchmarks()
            services.eval_store.import_cases(all_cases)
            cases = [c for c in all_cases if c["case_id"] in selected_ids] if selected_ids else all_cases
            print(f"[2/3] Executing {len(cases)} benchmark(s) LIVE (pace={args.pace_seconds}s)...", flush=True)

            quota_exhausted = False
            run_meta = services.eval_store.create_run(
                label="targeted-15-acceptance" if selected_ids else "final-live-54-acceptance",
                benchmark_set_version="v1",
                model_name=services._generator.model_name,
                total_cases=len(cases),
                config={"mode": "live_isolated_real_providers", "case_ids": selected_ids or "all", "pace_seconds": args.pace_seconds},
            )
            run_id = run_meta["run_id"]
            runner = EvaluationRunner(services.eval_store)
            t0 = time.monotonic()

            for idx, case in enumerate(cases):
                if quota_exhausted:
                    services.eval_store.record_case_result(
                        run_id=run_id,
                        case_id=case["case_id"],
                        category=case["category"],
                        status="blocked",
                        score=None,
                        evaluation_method="deterministic",
                        details={"question": case["question"], "reason": "Stopped after Gemini 429 quota exhaustion."},
                    )
                    continue

                if idx > 0 and args.pace_seconds > 0:
                    time.sleep(args.pace_seconds)

                tc0 = time.monotonic()
                try:
                    payload: dict[str, Any] = {
                        "question": case["question"],
                        "assistant_mode": case["assistant_mode"],
                        "top_k": 6 if case["assistant_mode"] == "compare" else 4,
                    }
                    if case.get("document_name"):
                        payload["document_name"] = case["document_name"]
                    if case["assistant_mode"] in {"historical", "compare"} or case.get("time_mode") in {"as_of", "all", "historical"}:
                        payload["time_mode"] = case.get("time_mode") or "all"
                        if case.get("as_of_date"):
                            payload["as_of_date"] = case["as_of_date"]
                        r = client.post("/query/historical", json=payload)
                    else:
                        r = client.post("/query", json=payload)
                    if r.status_code != 200:
                        txt = r.text[:300]
                        if r.status_code in (429, 502) and ("429" in txt or "RESOURCE_EXHAUSTED" in txt or "quota" in txt.lower() or "ClientError" in txt):
                            quota_exhausted = True
                            ev = {"status": "blocked", "score": None, "evaluation_method": "deterministic", "trace_id": None, "details": {"question": case["question"], "error": f"HTTP {r.status_code}: {txt}"}}
                        else:
                            ev = {"status": "error", "score": 0.0, "evaluation_method": "deterministic", "trace_id": None, "details": {"question": case["question"], "error": f"HTTP {r.status_code}: {txt}"}}
                    else:
                        ev = runner.evaluate_single_case(case, r.json())
                except Exception as exc:
                    msg = f"{type(exc).__name__}: {exc}"[:300]
                    if "429" in msg or "RESOURCE_EXHAUSTED" in msg or "quota" in msg.lower():
                        quota_exhausted = True
                        ev = {"status": "blocked", "score": None, "evaluation_method": "deterministic", "trace_id": None, "details": {"question": case["question"], "error": msg}}
                    else:
                        ev = {"status": "error", "score": 0.0, "evaluation_method": "deterministic", "trace_id": None, "details": {"question": case["question"], "error": msg}}

                dur_ms = (time.monotonic() - tc0) * 1000.0
                services.eval_store.record_case_result(
                    run_id=run_id,
                    case_id=case["case_id"],
                    category=case["category"],
                    status=ev["status"],
                    score=ev["score"],
                    evaluation_method=ev["evaluation_method"],
                    duration_ms=dur_ms,
                    trace_id=ev.get("trace_id"),
                    details=ev["details"],
                )
                print(f"  [{idx+1}/{len(cases)}] {case['case_id']} [{case['category']}] => {ev['status']} (score={ev['score']})", flush=True)

            elapsed = time.monotonic() - t0
            run_detail = services.eval_store.get_run_detail(run_id)
            services.eval_store.finish_run(run_id, status="completed", duration_ms=elapsed * 1000.0)
            run_detail = services.eval_store.get_run_detail(run_id)

            output: dict[str, Any] = {"targeted_run": run_detail}
            if args.prev_report and Path(args.prev_report).is_file():
                prev = json.loads(Path(args.prev_report).read_text(encoding="utf-8"))
                merged: dict[str, dict[str, Any]] = {r["case_id"]: r for r in prev.get("results", [])}
                for r in run_detail["results"]:
                    merged[r["case_id"]] = r
                merged_list = list(merged.values())
                output["cumulative_label"] = "cumulative verification across runs (not a single fresh run)"
                output["cumulative_counts"] = {
                    "total": len(merged_list),
                    "pass": sum(1 for r in merged_list if r["status"] == "pass"),
                    "fail": sum(1 for r in merged_list if r["status"] == "fail"),
                    "partial": sum(1 for r in merged_list if r["status"] == "partial"),
                    "blocked": sum(1 for r in merged_list if r["status"] == "blocked"),
                    "error": sum(1 for r in merged_list if r["status"] == "error"),
                }
                output["cumulative_results"] = sorted(merged_list, key=lambda x: x["case_id"])

            report_path.write_text(json.dumps(output, indent=2), encoding="utf-8")
            print(f"\n[3/3] DONE in {elapsed:.1f}s — saved {report_path}")
            if "cumulative_counts" in output:
                print(f"CUMULATIVE: {output['cumulative_counts']}")
            return 0
        finally:
            app.dependency_overrides.clear()


if __name__ == "__main__":
    raise SystemExit(main())
