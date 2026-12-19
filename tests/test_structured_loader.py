"""
Phase 7.1 Unit Tests for Structured Data Loader
"""

import json
import shutil
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.structured_loader import (
    load_structured_file,
    summarize_structured_dataset,
)


@pytest.fixture()
def tmp_data_dir():
    d = Path(tempfile.mkdtemp(prefix="phase7_loader_"))
    try:
        yield d
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_csv_schema_stats_and_validation(tmp_data_dir: Path) -> None:
    csv_path = tmp_data_dir / "employees.csv"
    csv_path.write_text(
        "id,name,salary,joined_at,active\n"
        "1,Alice,90000.5,2025-01-15,true\n"
        "2,Bob,,2025-03-01,false\n"
        "1,Alice,90000.5,2025-01-15,true\n",
        encoding="utf-8",
    )

    datasets = load_structured_file(csv_path)
    assert len(datasets) == 1
    ds = datasets[0]
    assert ds["file_type"] == "csv"
    assert ds["sheet_name"] is None
    # Original rows (including duplicate and missing-value row) are preserved
    assert ds["validation"]["row_count"] == 3
    assert ds["validation"]["duplicate_row_count"] == 1
    assert ds["validation"]["total_missing_values"] == 1
    assert ds["validation"]["missing_values_by_column"] == {"salary": 1}

    schema_map = {c["name"]: c for c in ds["schema"]}
    assert schema_map["id"]["dtype"] == "integer"
    assert schema_map["salary"]["dtype"] == "float"
    assert schema_map["salary"]["min"] == 90000.5
    assert schema_map["joined_at"]["dtype"] == "datetime"
    assert schema_map["active"]["dtype"] == "boolean"
    assert "employees.csv" in summarize_structured_dataset(ds)


def test_multisheet_excel_loading(tmp_data_dir: Path) -> None:
    xlsx_path = tmp_data_dir / "company_metrics.xlsx"
    sales_df = pd.DataFrame({"region": ["North", "South"], "revenue": [1200, 1850]})
    expenses_df = pd.DataFrame({"category": ["Cloud", "Travel"], "cost": [400, 250]})
    empty_df = pd.DataFrame()

    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        sales_df.to_excel(writer, sheet_name="Sales", index=False)
        expenses_df.to_excel(writer, sheet_name="Expenses", index=False)
        empty_df.to_excel(writer, sheet_name="EmptySheet", index=False)

    datasets = load_structured_file(xlsx_path)
    assert len(datasets) == 2
    assert [d["sheet_name"] for d in datasets] == ["Sales", "Expenses"]
    assert datasets[0]["validation"]["row_count"] == 2
    assert datasets[1]["schema"][1]["name"] == "cost"
    assert datasets[1]["schema"][1]["max"] == 400


def test_nested_json_objects_and_arrays(tmp_data_dir: Path) -> None:
    json_path = tmp_data_dir / "team.json"
    payload = {
        "department": "Engineering",
        "employees": [
            {"id": 1, "profile": {"city": "NYC"}, "skills": ["Python", "SQL"]},
            {"id": 2, "profile": {"city": "SF"}, "skills": ["React"]},
        ],
    }
    json_path.write_text(json.dumps(payload), encoding="utf-8")

    datasets = load_structured_file(json_path)
    assert len(datasets) == 1
    ds = datasets[0]
    df = ds["dataframe"]
    assert "profile.city" in df.columns
    assert "department" in df.columns
    assert "skills" in df.columns
    assert "skills_count" in df.columns
    assert df["skills_count"].tolist() == [2, 1]
    assert json.loads(df["skills"].iloc[0]) == ["Python", "SQL"]


def test_empty_malformed_and_unsupported_files(tmp_data_dir: Path) -> None:
    empty_csv = tmp_data_dir / "empty.csv"
    empty_csv.write_text("", encoding="utf-8")
    with pytest.raises(RuntimeError, match="empty"):
        load_structured_file(empty_csv)

    bad_json = tmp_data_dir / "bad.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(RuntimeError, match="Invalid JSON"):
        load_structured_file(bad_json)

    empty_json = tmp_data_dir / "empty.json"
    empty_json.write_text("[]", encoding="utf-8")
    with pytest.raises(RuntimeError, match="empty"):
        load_structured_file(empty_json)

    bad_xlsx = tmp_data_dir / "corrupt.xlsx"
    bad_xlsx.write_bytes(b"not an excel zip")
    with pytest.raises(RuntimeError, match="Failed to read Excel"):
        load_structured_file(bad_xlsx)

    txt_file = tmp_data_dir / "notes.txt"
    txt_file.write_text("hello", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported structured file type"):
        load_structured_file(txt_file)

