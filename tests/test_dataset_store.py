"""
Phase 7.2 Unit Tests for SQLite Structured Dataset Store
"""

import json
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.structured_loader import load_structured_file
from src.structured import DatasetStore
from src.temporal import VersionStore


@pytest.fixture()
def tmp_env():
    d = Path(tempfile.mkdtemp(prefix="phase7_store_"))
    try:
        yield {
            "dir": d,
            "dataset_store": DatasetStore(db_path=d / "structured_data.db"),
            "version_store": VersionStore(db_path=d / "temporal_history.db"),
        }
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_csv_store_retrieve_and_duplicate_registration(tmp_env) -> None:
    d: Path = tmp_env["dir"]
    ds_store: DatasetStore = tmp_env["dataset_store"]

    csv_path = d / "sales.csv"
    csv_path.write_text("item,qty,price\nApple,10,1.5\nBanana,5,0.8\n", encoding="utf-8")
    loaded = load_structured_file(csv_path)

    res1 = ds_store.register_dataset(loaded[0], document_id="doc_sales", version_id="doc_sales_v1")
    assert res1["action"] == "created"
    meta = ds_store.get_dataset_metadata(res1["dataset"]["dataset_id"])
    assert meta is not None
    assert meta["row_count"] == 2
    assert meta["column_count"] == 3

    # Duplicate registration returns 'exists' without overwriting
    res2 = ds_store.register_dataset(loaded[0], document_id="doc_sales", version_id="doc_sales_v1")
    assert res2["action"] == "exists"
    assert res2["dataset"]["table_name"] == res1["dataset"]["table_name"]

    df_back = ds_store.read_table_as_dataframe(meta["table_name"])
    assert len(df_back) == 2
    assert df_back["item"].tolist() == ["Apple", "Banana"]

    # Unregistered table name is rejected
    with pytest.raises(ValueError, match="Unregistered dataset table"):
        ds_store.read_table_as_dataframe("sqlite_master")


def test_multisheet_excel_and_safe_table_names(tmp_env) -> None:
    d: Path = tmp_env["dir"]
    ds_store: DatasetStore = tmp_env["dataset_store"]

    xlsx_path = d / "report;drop.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({"k": [1, 2]}).to_excel(writer, sheet_name="Sales;2026", index=False)
        pd.DataFrame({"m": ["a", "b"]}).to_excel(writer, sheet_name="Expenses", index=False)

    loaded = load_structured_file(xlsx_path)
    results = ds_store.register_datasets(loaded, document_id="doc_rep", version_id="doc_rep_v1")
    assert len(results) == 2
    for r in results:
        tname = r["dataset"]["table_name"]
        assert tname.startswith("ds_")
        assert ";" not in tname

    active = ds_store.list_datasets(current_only=True, document_id="doc_rep")
    assert len(active) == 2


def test_json_dataset_immutable_versions_and_historical_retrieval(tmp_env) -> None:
    d: Path = tmp_env["dir"]
    ds_store: DatasetStore = tmp_env["dataset_store"]
    vs: VersionStore = tmp_env["version_store"]

    json_path = d / "metrics.json"

    # Version 1 (2026-01-01)
    json_path.write_text(json.dumps([{"service": "api", "latency_ms": 120}]), encoding="utf-8")
    loaded_v1 = load_structured_file(json_path)
    reg_v1 = vs.register_document_version("metrics.json", loaded_v1[0]["content_hash"], valid_from="2026-01-01")
    v1 = reg_v1["version"]
    ds_v1 = ds_store.register_dataset(loaded_v1[0], document_id=v1["document_id"], version_id=v1["version_id"])

    # Version 2 (2026-06-01)
    json_path.write_text(json.dumps([{"service": "api", "latency_ms": 85}]), encoding="utf-8")
    loaded_v2 = load_structured_file(json_path)
    reg_v2 = vs.register_document_version("metrics.json", loaded_v2[0]["content_hash"], valid_from="2026-06-01")
    v2 = reg_v2["version"]
    for prev in reg_v2["synced_versions"]:
        ds_store.sync_version_status(prev["version_id"], is_current=prev["is_current"])
    ds_v2 = ds_store.register_dataset(loaded_v2[0], document_id=v2["document_id"], version_id=v2["version_id"])

    assert ds_v1["dataset"]["table_name"] != ds_v2["dataset"]["table_name"]

    # Current query -> v2
    curr_vids = vs.get_versions_for_query(time_mode="current", document_name="metrics.json")
    curr_datasets = ds_store.get_datasets_for_versions(curr_vids)
    assert len(curr_datasets) == 1
    assert curr_datasets[0]["version_id"] == v2["version_id"]
    assert ds_store.read_table_as_dataframe(curr_datasets[0]["table_name"])["latency_ms"].iloc[0] == 85

    # As-of 2026-03-15 -> v1 (immutable table still intact!)
    hist_vids = vs.get_versions_for_query(time_mode="as_of", target_date="2026-03-15", document_name="metrics.json")
    hist_datasets = ds_store.get_datasets_for_versions(hist_vids)
    assert len(hist_datasets) == 1
    assert hist_datasets[0]["version_id"] == v1["version_id"]
    assert ds_store.read_table_as_dataframe(hist_datasets[0]["table_name"])["latency_ms"].iloc[0] == 120

    # Soft deletion preserves historical tables while excluding from current
    deactivated = vs.soft_delete_document("metrics.json")
    assert deactivated is not None
    ds_store.sync_version_status(deactivated["version_id"], is_current=False, status="deleted")
    assert ds_store.list_datasets(current_only=True, document_id=v1["document_id"]) == []
    assert len(ds_store.list_datasets(current_only=False, document_id=v1["document_id"])) == 2


def test_concurrent_write_protection(tmp_env) -> None:
    d: Path = tmp_env["dir"]
    ds_store: DatasetStore = tmp_env["dataset_store"]

    csv_path = d / "concurrent.csv"
    csv_path.write_text("x,y\n1,2\n", encoding="utf-8")
    loaded = load_structured_file(csv_path)

    def _worker(_):
        return ds_store.register_dataset(loaded[0], document_id="doc_c", version_id="doc_c_v1")

    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = list(pool.map(_worker, range(6)))

    actions = [o["action"] for o in outcomes]
    assert actions.count("created") == 1
    assert actions.count("exists") == 5

