"""Focused unit tests for bounded SQL complexity regeneration & security preservation."""

from pathlib import Path

import pandas as pd
import pytest

from src.ingestion.structured_loader import load_structured_file
from src.structured.analyzer import StructuredAnalyzer, UnsafeSQLError
from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore


def _setup_analyzer(tmp_path: Path, sql_responses: list[str]):
    vs = VersionStore(db_path=tmp_path / "temporal.db")
    ds = DatasetStore(db_path=tmp_path / "structured.db")
    csv_path = tmp_path / "emp.csv"
    pd.DataFrame([{"id": 1, "salary": 50000}, {"id": 2, "salary": 60000}]).to_csv(csv_path, index=False)
    loaded = load_structured_file(csv_path)[0]
    ver = vs.register_document_version("emp.csv", loaded["content_hash"])["version"]
    ds.register_dataset(
        dataset=loaded,
        document_id=ver["document_id"],
        version_id=ver["version_id"],
    )
    table = ds.list_datasets()[0]["table_name"]
    calls: list[str] = []

    def _gen(question: str, datasets: list[dict]) -> str:
        calls.append(question)
        raw = sql_responses[min(len(calls) - 1, len(sql_responses) - 1)]
        return raw.replace("{T}", table)

    analyzer = StructuredAnalyzer(dataset_store=ds, version_store=vs, sql_generator=_gen)
    return analyzer, calls, table


def test_complexity_error_triggers_bounded_regeneration_and_succeeds(tmp_path: Path):
    too_many_subs = (
        "SELECT "
        + ", ".join(f"(SELECT AVG(salary) FROM {{T}}) AS m{i}" for i in range(6))
        + " FROM {T} LIMIT 1"
    )
    simpler = "SELECT AVG(salary) AS avg_salary FROM {T}"
    analyzer, calls, _ = _setup_analyzer(tmp_path, [too_many_subs, simpler])
    res = analyzer.analyze("What is the average salary?", document_name="emp.csv")
    assert res["status"] == "ok"
    assert len(calls) == 2
    assert "PREVIOUS SQL REJECTED" in calls[1]
    assert res["rows"][0]["avg_salary"] == 55000.0


def test_repeated_complexity_error_fails_cleanly_after_one_retry(tmp_path: Path):
    too_many_subs = (
        "SELECT "
        + ", ".join(f"(SELECT AVG(salary) FROM {{T}}) AS m{i}" for i in range(6))
        + " FROM {T} LIMIT 1"
    )
    analyzer, calls, _ = _setup_analyzer(tmp_path, [too_many_subs, too_many_subs])
    with pytest.raises(UnsafeSQLError, match="maximum subquery depth"):
        analyzer.analyze("What is the average salary?", document_name="emp.csv")
    assert len(calls) == 2


def test_destructive_or_unauthorized_sql_is_never_retried(tmp_path: Path):
    for bad_sql in ["DROP TABLE {T}", "SELECT * FROM sqlite_master"]:
        analyzer, calls, _ = _setup_analyzer(tmp_path, [bad_sql, "SELECT AVG(salary) FROM {T}"])
        with pytest.raises(UnsafeSQLError):
            analyzer.analyze("What is the average salary?", document_name="emp.csv")
        assert len(calls) == 1
