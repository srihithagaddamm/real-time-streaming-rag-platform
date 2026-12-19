"""
Phase 7.4 Unit & Integration Tests for Unified Multi-Source Ingestion Pipeline
"""

import json
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pymupdf
import pytest

from src.embeddings import Embedder, VectorStore
from src.ingestion import ingest_file, soft_delete_file
from src.retrieval import ContextOptimizer, Reranker, Retriever
from src.structured import DatasetStore
from src.temporal import VersionStore


@pytest.fixture(scope="module")
def shared_models():
    return {
        "embedder": Embedder(),
        "reranker": Reranker(),
        "optimizer": ContextOptimizer(),
    }


@pytest.fixture()
def tmp_pipeline(shared_models):
    d = Path(tempfile.mkdtemp(prefix="phase7_pipeline_"))
    try:
        vs = VectorStore(persist_directory=str(d / "chroma"))
        ts = VersionStore(db_path=d / "temporal.db")
        ds = DatasetStore(db_path=d / "structured.db")
        yield {
            "dir": d,
            "embedder": shared_models["embedder"],
            "reranker": shared_models["reranker"],
            "optimizer": shared_models["optimizer"],
            "vector_store": vs,
            "version_store": ts,
            "dataset_store": ds,
        }
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_pdf_and_txt_regression_and_unchanged_detection(tmp_pipeline) -> None:
    d: Path = tmp_pipeline["dir"]
    emb = tmp_pipeline["embedder"]
    vs: VectorStore = tmp_pipeline["vector_store"]
    ts: VersionStore = tmp_pipeline["version_store"]
    ds: DatasetStore = tmp_pipeline["dataset_store"]

    pdf_path = d / "manual.pdf"
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), "CPU scheduling allocates processor time using FCFS or Round Robin.")
    doc.save(pdf_path)
    doc.close()

    res1 = ingest_file(pdf_path, emb, vs, ts, ds, valid_from="2026-01-01")
    assert res1["status"] == "created"
    assert res1["source_category"] == "unstructured"
    assert res1["chunks_added"] == 1

    # Unchanged re-ingest -> no duplicate version
    res2 = ingest_file(pdf_path, emb, vs, ts, ds)
    assert res2["status"] == "unchanged"
    assert res2["chunks_added"] == 0
    assert vs.count() == 1

    txt_path = d / "notes.txt"
    txt_path.write_text("Virtual memory uses paging.", encoding="utf-8")
    res_txt = ingest_file(txt_path, emb, vs, ts, ds)
    assert res_txt["status"] == "created"
    assert vs.count() == 2


def test_csv_multisheet_excel_and_json_versioning_and_soft_delete(tmp_pipeline) -> None:
    d: Path = tmp_pipeline["dir"]
    emb = tmp_pipeline["embedder"]
    vs: VectorStore = tmp_pipeline["vector_store"]
    ts: VersionStore = tmp_pipeline["version_store"]
    ds: DatasetStore = tmp_pipeline["dataset_store"]

    # 1. Multi-sheet Excel v1 (2026-01-01)
    xlsx_path = d / "finance.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({"dept": ["Eng", "HR"], "budget": [1000, 300]}).to_excel(
            writer, sheet_name="Budgets", index=False
        )
        pd.DataFrame({"vendor": ["AWS"], "spend": [450]}).to_excel(
            writer, sheet_name="Vendors", index=False
        )

    r1 = ingest_file(xlsx_path, emb, vs, ts, ds, valid_from="2026-01-01")
    assert r1["status"] == "created"
    assert r1["source_category"] == "structured"
    assert len(r1["datasets"]) == 2
    assert r1["chunks_added"] == 2  # 2 concise schema summary chunks in ChromaDB

    # Unchanged Excel re-ingest
    r1_dup = ingest_file(xlsx_path, emb, vs, ts, ds)
    assert r1_dup["status"] == "unchanged"

    # 2. Modify one sheet -> creates v2, preserves v1
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({"dept": ["Eng", "HR"], "budget": [1200, 350]}).to_excel(
            writer, sheet_name="Budgets", index=False
        )
        pd.DataFrame({"vendor": ["AWS"], "spend": [450]}).to_excel(
            writer, sheet_name="Vendors", index=False
        )

    r2 = ingest_file(xlsx_path, emb, vs, ts, ds, valid_from="2026-06-01")
    assert r2["status"] == "created"
    assert r2["version"]["version_number"] == 2
    assert len(ds.list_datasets(current_only=True, file_name="finance.xlsx")) == 2
    assert len(ds.list_datasets(current_only=False, file_name="finance.xlsx")) == 4

    # Semantic discovery of structured schema summary in ChromaDB
    retriever = Retriever(
        emb,
        vs,
        reranker=tmp_pipeline["reranker"],
        context_optimizer=tmp_pipeline["optimizer"],
        version_store=ts,
    )
    hits = retriever.retrieve("Which dataset has department budgets?", time_mode="current")
    assert len(hits) >= 1
    assert hits[0]["metadata"]["source_type"] == "structured"
    assert hits[0]["metadata"]["version_number"] == 2

    # 3. JSON ingestion
    json_path = d / "events.json"
    json_path.write_text(json.dumps([{"event": "login", "count": 42}]), encoding="utf-8")
    r_json = ingest_file(json_path, emb, vs, ts, ds)
    assert r_json["status"] == "created"
    assert len(r_json["datasets"]) == 1

    # 4. Soft deletion preserves history across all stores
    deactivated = soft_delete_file("finance.xlsx", ts, vs, ds)
    assert deactivated is not None
    assert ds.list_datasets(current_only=True, file_name="finance.xlsx") == []
    assert len(ds.list_datasets(current_only=False, file_name="finance.xlsx")) == 4
    assert retriever.retrieve("department budgets", document_name="finance.xlsx", time_mode="current") == []


def test_concurrent_duplicate_ingestion_and_failure_recovery(tmp_pipeline) -> None:
    d: Path = tmp_pipeline["dir"]
    emb = tmp_pipeline["embedder"]
    vs: VectorStore = tmp_pipeline["vector_store"]
    ts: VersionStore = tmp_pipeline["version_store"]
    ds: DatasetStore = tmp_pipeline["dataset_store"]

    # Concurrent duplicate protection
    csv_path = d / "concurrent_data.csv"
    csv_path.write_text("col_a,col_b\n1,2\n", encoding="utf-8")

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(lambda _: ingest_file(csv_path, emb, vs, ts, ds), range(5)))

    statuses = [r["status"] for r in results]
    assert statuses.count("created") == 1
    assert statuses.count("unchanged") == 4

    # Failure recovery: simulate VectorStore.add_chunks failing on a new file,
    # then verify VersionStore rolled back cleanly so retry succeeds!
    fail_csv = d / "recoverable.csv"
    fail_csv.write_text("metric,val\ncpu,75\n", encoding="utf-8")

    with patch.object(vs, "add_chunks", side_effect=RuntimeError("Transient Chroma failure")):
        with pytest.raises(RuntimeError, match="Transient Chroma failure"):
            ingest_file(fail_csv, emb, vs, ts, ds)

    # VersionStore must NOT have an orphaned version record
    assert ts.list_history("recoverable.csv") == []

    # Retry succeeds cleanly!
    retry_res = ingest_file(fail_csv, emb, vs, ts, ds)
    assert retry_res["status"] == "created"
    assert retry_res["version"]["version_number"] == 1
    assert len(ts.list_history("recoverable.csv")) == 1

