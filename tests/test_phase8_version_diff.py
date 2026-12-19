import pandas as pd

from src.ingestion.structured_loader import load_structured_file
from src.structured.dataset_store import DatasetStore
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore


def test_controlled_employee_diff_and_independent_calculations(tmp_path):
    vs = VersionStore(db_path=tmp_path / "temporal.db")
    ds_store = DatasetStore(db_path=tmp_path / "structured.db")
    diff_store = VersionDiffStore(dataset_store=ds_store, version_store=vs)

    v1_path = tmp_path / "employees.csv"
    v1_path.write_text(
        "id,name,city,salary,bonus\n"
        "1,Alice,Austin,100000,0\n"
        "2,Bob,Boston,80000,5000\n"
        "3,Carol,Austin,90000,\n",
        encoding="utf-8",
    )
    loaded_v1 = load_structured_file(v1_path)
    reg1 = vs.register_document_version("employees.csv", loaded_v1[0]["content_hash"])
    ds1 = ds_store.register_datasets(
        loaded_v1,
        document_id=reg1["version"]["document_id"],
        version_id=reg1["version"]["version_id"],
        is_current=True,
    )[0]["dataset"]

    # First version -> no diffs
    assert (
        diff_store.compute_diffs_for_new_version(
            document_id=reg1["version"]["document_id"],
            new_version_id=reg1["version"]["version_id"],
        )
        == []
    )

    # v2: Alice salary +10000, Bob removed, Carol reordered & unchanged, Dave added, bonus->zero->non-zero, new col 'dept', removed 'bonus'->added 'award'
    v2_path = tmp_path / "employees.csv"
    v2_path.write_text(
        "id,name,city,salary,dept\n"
        "3,Carol,Austin,90000,Eng\n"
        "1,Alice,Austin,110000,Eng\n"
        "4,Dave,Denver,120000,Sales\n",
        encoding="utf-8",
    )
    loaded_v2 = load_structured_file(v2_path)
    reg2 = vs.register_document_version("employees.csv", loaded_v2[0]["content_hash"])
    ds2 = ds_store.register_datasets(
        loaded_v2,
        document_id=reg2["version"]["document_id"],
        version_id=reg2["version"]["version_id"],
        is_current=True,
    )[0]["dataset"]

    diffs = diff_store.compute_diffs_for_new_version(
        document_id=reg2["version"]["document_id"],
        new_version_id=reg2["version"]["version_id"],
    )
    assert len(diffs) == 1
    diff = diffs[0]

    assert diff["comparison_methodology"] == "primary_key"
    assert diff["primary_key"] == ["id"]
    assert diff["row_changes"]["added_count"] == 1
    assert diff["row_changes"]["removed_count"] == 1
    assert diff["row_changes"]["modified_count"] == 1
    assert diff["row_changes"]["unchanged_count"] == 1
    assert diff["row_changes"]["modified_rows_status"] == "exact"

    assert diff["schema_changes"]["added_columns"] == ["dept"]
    assert diff["schema_changes"]["removed_columns"] == ["bonus"]

    # Independent calculation for salary:
    # v1: 100000, 80000, 90000 -> SUM=270000, AVG=90000, MIN=80000, MAX=100000, COUNT=3
    # v2: 90000, 110000, 120000 -> SUM=320000, AVG=106666.666667, MIN=90000, MAX=120000, COUNT=3
    sal_delta = next(d for d in diff["numeric_aggregate_changes"] if d["column"] == "salary")["metrics"]
    assert sal_delta["sum"]["from"] == 270000.0
    assert sal_delta["sum"]["to"] == 320000.0
    assert sal_delta["sum"]["abs_diff"] == 50000.0
    assert round(sal_delta["sum"]["pct_change"], 2) == 18.52
    assert sal_delta["min"]["from"] == 80000.0
    assert sal_delta["min"]["to"] == 90000.0
    assert sal_delta["max"]["to"] == 120000.0
    assert sal_delta["count"]["abs_diff"] == 0.0

    # Idempotency: calling again returns same diff_id without creating duplicate
    diffs_again = diff_store.compute_diffs_for_new_version(
        document_id=reg2["version"]["document_id"],
        new_version_id=reg2["version"]["version_id"],
    )
    assert len(diffs_again) == 1
    assert diffs_again[0]["diff_id"] == diff["diff_id"]
    assert len(diff_store.list_diffs(document_id=reg2["version"]["document_id"])) == 1


def test_row_hash_multiset_and_zero_denominator_and_multisheet_excel(tmp_path):
    vs = VersionStore(db_path=tmp_path / "temporal2.db")
    ds_store = DatasetStore(db_path=tmp_path / "structured2.db")
    diff_store = VersionDiffStore(dataset_store=ds_store, version_store=vs)

    # No primary key + duplicate rows + zero sum in v1
    p1 = tmp_path / "events.csv"
    p1.write_text("cat,val\nA,0\nA,0\nB,0\n", encoding="utf-8")
    l1 = load_structured_file(p1)
    r1 = vs.register_document_version("events.csv", l1[0]["content_hash"])
    ds_store.register_datasets(l1, r1["version"]["document_id"], r1["version"]["version_id"])

    p1.write_text("cat,val\nA,0\nB,0\nC,10\n", encoding="utf-8")
    l2 = load_structured_file(p1)
    r2 = vs.register_document_version("events.csv", l2[0]["content_hash"])
    ds_store.register_datasets(l2, r2["version"]["document_id"], r2["version"]["version_id"])

    diffs = diff_store.compute_diffs_for_new_version(
        document_id=r2["version"]["document_id"],
        new_version_id=r2["version"]["version_id"],
    )
    assert len(diffs) == 1
    d = diffs[0]
    assert d["comparison_methodology"] == "row_hash_multiset"
    assert d["row_changes"]["modified_rows_status"] == "unidentifiable_without_reliable_key"
    assert d["row_changes"]["modified_count"] is None
    assert d["row_changes"]["unchanged_count"] == 2
    assert d["row_changes"]["removed_count"] == 1
    assert d["row_changes"]["added_count"] == 1

    # Zero denominator pct_change must be None
    val_metrics = next(m for m in d["numeric_aggregate_changes"] if m["column"] == "val")["metrics"]
    assert val_metrics["sum"]["from"] == 0.0
    assert val_metrics["sum"]["to"] == 10.0
    assert val_metrics["sum"]["pct_change"] is None

    # Multi-sheet Excel diff
    xlsx_path = tmp_path / "book.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as w:
        pd.DataFrame({"id": [1, 2], "amt": [10, 20]}).to_excel(w, sheet_name="Sales", index=False)
        pd.DataFrame({"id": [1], "cost": [5]}).to_excel(w, sheet_name="Costs", index=False)
    lx1 = load_structured_file(xlsx_path)
    rx1 = vs.register_document_version("book.xlsx", "h_x1")
    ds_store.register_datasets(lx1, rx1["version"]["document_id"], rx1["version"]["version_id"])

    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as w:
        pd.DataFrame({"id": [1, 2], "amt": [15, 20]}).to_excel(w, sheet_name="Sales", index=False)
        pd.DataFrame({"id": [1, 2], "cost": [5, 8]}).to_excel(w, sheet_name="Costs", index=False)
    lx2 = load_structured_file(xlsx_path)
    rx2 = vs.register_document_version("book.xlsx", "h_x2")
    ds_store.register_datasets(lx2, rx2["version"]["document_id"], rx2["version"]["version_id"])

    x_diffs = diff_store.compute_diffs_for_new_version(
        document_id=rx2["version"]["document_id"],
        new_version_id=rx2["version"]["version_id"],
    )
    assert len(x_diffs) == 2
    by_sheet = {xd["sheet_name"]: xd for xd in x_diffs}
    assert by_sheet["Sales"]["row_changes"]["modified_count"] == 1
    assert by_sheet["Costs"]["row_changes"]["added_count"] == 1


def test_failed_diff_persistence_and_retry_recovery(tmp_path):
    vs = VersionStore(db_path=tmp_path / "temporal_rec.db")
    ds_store = DatasetStore(db_path=tmp_path / "structured_rec.db")
    diff_store = VersionDiffStore(dataset_store=ds_store, version_store=vs)

    p = tmp_path / "rec.csv"
    p.write_text("id,val\n1,10\n", encoding="utf-8")
    l1 = load_structured_file(p)
    r1 = vs.register_document_version("rec.csv", l1[0]["content_hash"])
    ds1 = ds_store.register_datasets(l1, r1["version"]["document_id"], r1["version"]["version_id"])[0]["dataset"]

    p.write_text("id,val\n1,20\n2,30\n", encoding="utf-8")
    l2 = load_structured_file(p)
    r2 = vs.register_document_version("rec.csv", l2[0]["content_hash"])
    ds2 = ds_store.register_datasets(l2, r2["version"]["document_id"], r2["version"]["version_id"])[0]["dataset"]

    failed = diff_store.record_failed_diff(
        from_dataset=ds1,
        to_dataset=ds2,
        error_message="Simulated transient diff failure",
    )
    assert failed["status"] == "failed"

    recovered = diff_store.retry_failed_diffs(document_id=r2["version"]["document_id"])
    assert len(recovered) == 1
    assert recovered[0]["status"] == "completed"
    assert recovered[0]["row_changes"]["added_count"] == 1
    assert recovered[0]["row_changes"]["modified_count"] == 1

