"""
Phase 7.3 Unit Tests for Structured Data Analysis Engine
"""

import shutil
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.structured_loader import load_structured_file
from src.structured import DatasetStore, StructuredAnalyzer, UnsafeSQLError, validate_sql_ast
from src.temporal import VersionStore


@pytest.fixture()
def tmp_env():
    d = Path(tempfile.mkdtemp(prefix="phase7_analyzer_"))
    try:
        ds_store = DatasetStore(db_path=d / "structured_data.db")
        vs = VersionStore(db_path=d / "temporal_history.db")

        # Ingest v1 (2026-01-01) and v2 (2026-06-01) of sales.csv
        csv_path = d / "sales.csv"
        csv_path.write_text(
            "region,amount\nNorth,100\nNorth,200\nSouth,300\n",
            encoding="utf-8",
        )
        l1 = load_structured_file(csv_path)
        r1 = vs.register_document_version("sales.csv", l1[0]["content_hash"], valid_from="2026-01-01")
        v1 = r1["version"]
        ds_store.register_dataset(l1[0], document_id=v1["document_id"], version_id=v1["version_id"])

        csv_path.write_text(
            "region,amount\nNorth,150\nNorth,250\nSouth,400\n",
            encoding="utf-8",
        )
        l2 = load_structured_file(csv_path)
        r2 = vs.register_document_version("sales.csv", l2[0]["content_hash"], valid_from="2026-06-01")
        v2 = r2["version"]
        for prev in r2["synced_versions"]:
            ds_store.sync_version_status(prev["version_id"], is_current=prev["is_current"])
        ds_store.register_dataset(l2[0], document_id=v2["document_id"], version_id=v2["version_id"])

        # Ingest a second unrelated dataset: inventory.xlsx
        xlsx_path = d / "inventory.xlsx"
        with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
            pd.DataFrame({"sku": ["A1", "B2"], "stock": [50, 20]}).to_excel(
                writer, sheet_name="Stock", index=False
            )
        l_inv = load_structured_file(xlsx_path)
        r_inv = vs.register_document_version("inventory.xlsx", l_inv[0]["content_hash"], valid_from="2026-06-01")
        v_inv = r_inv["version"]
        ds_store.register_datasets(l_inv, document_id=v_inv["document_id"], version_id=v_inv["version_id"])

        yield {"dir": d, "ds_store": ds_store, "vs": vs, "v1": v1, "v2": v2}
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_aggregations_sum_avg_count_group_by_and_multiple_datasets(tmp_env) -> None:
    ds_store: DatasetStore = tmp_env["ds_store"]
    vs: VersionStore = tmp_env["vs"]

    def fake_sql_gen(question: str, datasets: list[dict]) -> str:
        tname = datasets[0]["table_name"]
        if "stock" in question.lower():
            return f'SELECT COUNT(*) AS sku_count, SUM(stock) AS total_stock FROM "{tname}"'
        return (
            f'SELECT region, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt '
            f'FROM "{tname}" GROUP BY region ORDER BY region ASC'
        )

    analyzer = StructuredAnalyzer(ds_store, vs, sql_generator=fake_sql_gen)

    # Current sales.csv (v2): North = 150+250=400 (avg 200), South = 400
    res = analyzer.analyze("What is total and average amount by region?", document_name="sales.csv")
    assert res["status"] == "ok"
    assert res["rows"] == [
        {"region": "North", "cnt": 2, "total": 400, "avg_amt": 200.0},
        {"region": "South", "cnt": 1, "total": 400, "avg_amt": 400.0},
    ]
    assert res["datasets_used"][0]["version_number"] == 2
    assert set(res["columns_used"]) >= {"region", "amount"}

    # Multiple datasets: question about 'stock' picks inventory.xlsx
    inv_res = analyzer.analyze("What is total stock across SKUs?")
    assert inv_res["status"] == "ok"
    assert inv_res["rows"] == [{"sku_count": 2, "total_stock": 70}]
    assert inv_res["datasets_used"][0]["file_name"] == "inventory.xlsx"
    assert inv_res["datasets_used"][0]["sheet_name"] == "Stock"


def test_historical_and_as_of_dataset_analysis(tmp_env) -> None:
    ds_store: DatasetStore = tmp_env["ds_store"]
    vs: VersionStore = tmp_env["vs"]

    def fake_sql_gen(question: str, datasets: list[dict]) -> str:
        tname = datasets[0]["table_name"]
        return f'SELECT SUM(amount) AS grand_total FROM "{tname}"'

    analyzer = StructuredAnalyzer(ds_store, vs, sql_generator=fake_sql_gen)

    # As-of 2026-03-15 -> v1 (100+200+300 = 600)
    res_v1 = analyzer.analyze("Total amount?", as_of_date="2026-03-15", document_name="sales.csv")
    assert res_v1["rows"] == [{"grand_total": 600}]
    assert res_v1["datasets_used"][0]["version_number"] == 1

    # Current -> v2 (150+250+400 = 800)
    res_v2 = analyzer.analyze("Total amount?", time_mode="current", document_name="sales.csv")
    assert res_v2["rows"] == [{"grand_total": 800}]
    assert res_v2["datasets_used"][0]["version_number"] == 2


@pytest.mark.parametrize(
    "bad_sql",
    [
        "SELECT 1 FROM ds_allowed; DROP TABLE ds_allowed",
        "DROP TABLE ds_allowed",
        "DELETE FROM ds_allowed",
        "UPDATE ds_allowed SET amount = 0",
        "INSERT INTO ds_allowed VALUES ('X', 1)",
        "PRAGMA table_info(ds_allowed)",
        "ATTACH DATABASE '/tmp/evil.db' AS evil",
        "SELECT * FROM sqlite_master",
        "SELECT * FROM sqlite_schema",
        "SELECT * FROM dataset_catalog",
        "SELECT load_extension('/tmp/evil.so') FROM ds_allowed",
        "SELECT randomblob(1000000) FROM ds_allowed",
    ],
)
def test_unsafe_sql_attempts_are_blocked(bad_sql: str) -> None:
    with pytest.raises(UnsafeSQLError):
        validate_sql_ast(bad_sql, allowed_tables={"ds_allowed"})


def test_row_limit_complexity_and_execution_errors(tmp_env) -> None:
    d: Path = tmp_env["dir"]
    ds_store: DatasetStore = tmp_env["ds_store"]
    vs: VersionStore = tmp_env["vs"]

    # Create a 12-row dataset and enforce max_rows=5
    big_csv = d / "big.csv"
    lines = ["idx,val"] + [f"{i},{i * 10}" for i in range(12)]
    big_csv.write_text("\n".join(lines), encoding="utf-8")
    loaded = load_structured_file(big_csv)
    reg = vs.register_document_version("big.csv", loaded[0]["content_hash"])
    v = reg["version"]
    ds_store.register_dataset(loaded[0], document_id=v["document_id"], version_id=v["version_id"])

    analyzer = StructuredAnalyzer(
        ds_store,
        vs,
        sql_generator=lambda q, dsets: f'SELECT * FROM "{dsets[0]["table_name"]}"',
        max_rows=5,
    )
    res = analyzer.analyze("List rows", document_name="big.csv")
    assert res["row_count"] == 5
    assert res["truncated"] is True

    # Invalid column execution error
    bad_col_analyzer = StructuredAnalyzer(
        ds_store,
        vs,
        sql_generator=lambda q, dsets: f'SELECT nonexistent_col FROM "{dsets[0]["table_name"]}"',
    )
    with pytest.raises(RuntimeError, match="SQL execution failed"):
        bad_col_analyzer.analyze("Bad column", document_name="big.csv")

    # Complexity limit: too many subqueries
    tname = loaded[0]["file_name"]
    nested_sql = "SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM ds_x))))"
    with pytest.raises(UnsafeSQLError, match="subquery"):
        validate_sql_ast(nested_sql, allowed_tables={"ds_x"}, max_subqueries=3)

