import pytest

from src.ingestion.structured_loader import load_structured_file
from src.structured.analyzer import StructuredAnalyzer, UnsafeSQLError
from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore


def _setup_employee_versions(tmp_path):
    vs = VersionStore(db_path=tmp_path / "temporal.db")
    ds_store = DatasetStore(db_path=tmp_path / "structured.db")

    p = tmp_path / "employees.csv"
    # v1: valid 2026-01-01 to 2026-06-01
    p.write_text(
        "id,name,city,salary\n"
        "1,Alice,Austin,100000\n"
        "2,Bob,Boston,80000\n"
        "3,Carol,Austin,90000\n",
        encoding="utf-8",
    )
    l1 = load_structured_file(p)
    r1 = vs.register_document_version(
        "employees.csv", l1[0]["content_hash"], valid_from="2026-01-01T00:00:00+00:00"
    )
    ds1 = ds_store.register_datasets(
        l1, r1["version"]["document_id"], r1["version"]["version_id"]
    )[0]["dataset"]

    # v2: valid 2026-06-01 to 2026-09-01
    p.write_text(
        "id,name,city,salary\n"
        "1,Alice,Austin,115000\n"
        "3,Carol,Austin,95000\n"
        "4,Dave,Boston,85000\n",
        encoding="utf-8",
    )
    l2 = load_structured_file(p)
    r2 = vs.register_document_version(
        "employees.csv", l2[0]["content_hash"], valid_from="2026-06-01T00:00:00+00:00"
    )
    ds2 = ds_store.register_datasets(
        l2, r2["version"]["document_id"], r2["version"]["version_id"]
    )[0]["dataset"]

    # v3: valid 2026-09-01 to present
    p.write_text(
        "id,name,city,salary\n"
        "1,Alice,Austin,120000\n"
        "3,Carol,Austin,95000\n"
        "4,Dave,Boston,92000\n"
        "5,Eve,Denver,110000\n",
        encoding="utf-8",
    )
    l3 = load_structured_file(p)
    r3 = vs.register_document_version(
        "employees.csv", l3[0]["content_hash"], valid_from="2026-09-01T00:00:00+00:00"
    )
    ds3 = ds_store.register_datasets(
        l3, r3["version"]["document_id"], r3["version"]["version_id"]
    )[0]["dataset"]

    return vs, ds_store, r1["version"]["document_id"], [ds1, ds2, ds3]


def test_cross_version_salary_increases_and_trends(tmp_path):
    vs, ds_store, doc_id, datasets = _setup_employee_versions(tmp_path)
    t1, t2, t3 = (d["table_name"] for d in datasets)

    def _sql_gen(question: str, selected: list[dict]) -> str:
        if "salary increases" in question.lower():
            # Compare v1 and v2
            return (
                f'SELECT a.id, a.name, a.salary AS v1_salary, b.salary AS v2_salary, '
                f'(b.salary - a.salary) AS increase '
                f'FROM "{t1}" a JOIN "{t2}" b ON a.id = b.id '
                f'WHERE b.salary > a.salary ORDER BY increase DESC'
            )
        if "across all versions" in question.lower():
            return (
                f"SELECT 'v1' AS version, SUM(salary) AS total_salary, COUNT(*) AS emp_count FROM \"{t1}\" "
                f"UNION ALL "
                f"SELECT 'v2' AS version, SUM(salary) AS total_salary, COUNT(*) AS emp_count FROM \"{t2}\" "
                f"UNION ALL "
                f"SELECT 'v3' AS version, SUM(salary) AS total_salary, COUNT(*) AS emp_count FROM \"{t3}\""
            )
        if "between two historical dates" in question.lower():
            tables = [d["table_name"] for d in selected]
            return (
                f"SELECT 'date1' AS period, COUNT(*) AS emp_count FROM \"{tables[0]}\" "
                f"UNION ALL "
                f"SELECT 'date2' AS period, COUNT(*) AS emp_count FROM \"{tables[1]}\""
            )
        return f'SELECT COUNT(*) AS cnt FROM "{selected[0]["table_name"]}"'

    analyzer = StructuredAnalyzer(
        dataset_store=ds_store,
        version_store=vs,
        sql_generator=_sql_gen,
    )

    # 1. Salary increases v1 -> v2 (Alice +15000, Carol +5000)
    res_inc = analyzer.analyze(
        "Which employees received salary increases from v1 to v2?",
        document_name=doc_id,
        version_numbers=[1, 2],
    )
    assert res_inc["status"] == "ok"
    assert res_inc["comparison_methodology"] == "cross_version_sql"
    assert sorted(res_inc["versions_used"]) == [1, 2]
    assert res_inc["row_count"] == 2
    assert res_inc["rows"][0]["name"] == "Alice"
    assert res_inc["rows"][0]["increase"] == 15000

    # 2. Multi-version trend across all versions (v1=270000, v2=295000, v3=417000)
    res_trend = analyzer.analyze(
        "How has total salary changed across all versions?",
        document_name=doc_id,
    )
    assert res_trend["status"] == "ok"
    assert res_trend["versions_used"] == [1, 2, 3]
    totals = {r["version"]: r["total_salary"] for r in res_trend["rows"]}
    assert totals == {"v1": 270000, "v2": 295000, "v3": 417000}

    # 3. Compare employee counts between two historical dates (2026-03-15 -> v1=3, 2026-07-15 -> v2=3)
    res_dates = analyzer.analyze(
        "Compare employee counts between two historical dates.",
        document_name=doc_id,
        compare_dates=["2026-03-15", "2026-07-15"],
    )
    assert res_dates["status"] == "ok"
    assert sorted(res_dates["versions_used"]) == [1, 2]
    assert res_dates["rows"][0]["emp_count"] == 3


def test_cross_version_ambiguity_incompatible_schema_and_unsafe_sql(tmp_path):
    vs, ds_store, doc_id, datasets = _setup_employee_versions(tmp_path)

    # Add a second unrelated dataset to trigger ambiguity when document_name is omitted
    other = tmp_path / "orders.csv"
    other.write_text("order_id,amount\n10,50\n", encoding="utf-8")
    lo = load_structured_file(other)
    ro = vs.register_document_version("orders.csv", lo[0]["content_hash"])
    ds_store.register_datasets(lo, ro["version"]["document_id"], ro["version"]["version_id"])

    analyzer = StructuredAnalyzer(
        dataset_store=ds_store,
        version_store=vs,
        sql_generator=lambda q, d: f'SELECT COUNT(*) FROM "{d[0]["table_name"]}"',
    )
    amb = analyzer.analyze("Compare v1 and v2", document_name=None)
    assert amb["status"] == "ambiguous_datasets"
    assert len(amb["candidates"]) == 2

    # Incompatible schema version (v4 with completely disjoint columns)
    p = tmp_path / "employees.csv"
    p.write_text("sku,price\nA1,10\n", encoding="utf-8")
    l4 = load_structured_file(p)
    r4 = vs.register_document_version(
        "employees.csv", l4[0]["content_hash"], valid_from="2026-10-01T00:00:00+00:00"
    )
    ds_store.register_datasets(l4, r4["version"]["document_id"], r4["version"]["version_id"])

    incomp = analyzer.analyze(
        "Compare v3 and v4",
        document_name=doc_id,
        version_numbers=[3, 4],
    )
    assert incomp["status"] == "incompatible_schemas"

    # Unsafe cross-version SQL blocked
    unsafe_analyzer = StructuredAnalyzer(
        dataset_store=ds_store,
        version_store=vs,
        sql_generator=lambda q, d: f'SELECT * FROM "{d[0]["table_name"]}"; DROP TABLE "{d[0]["table_name"]}"',
    )
    with pytest.raises(UnsafeSQLError):
        unsafe_analyzer.analyze(
            "Compare v1 and v2",
            document_name=doc_id,
            version_numbers=[1, 2],
        )

