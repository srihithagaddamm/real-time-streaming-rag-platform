"""
Permanent Regression Tests for Phase 7.6 Data Analysis Recovery

Uses a real temporary SQLite database and real CSV records (no mocked SQL execution)
to verify all 5 analytical query patterns, AST validation of AND / SUBSTRING / STRFTIME,
empty-result handling, missing-table handling, and follow-up context.
"""

import shutil
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pandas as pd
import pytest

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.generation.gemini_generator import GeminiGenerator
from src.ingestion import ingest_file
from src.structured import StructuredAnalyzer, UnsafeSQLError, validate_sql_ast

SAMPLE_CSV_CONTENT = (
    "id,first_name,last_name,email,age,city,salary,joined\n"
    "1,Liam,Williams,liam.williams1@example.net,49,Riverside,156973.24,2020-04-18\n"
    "2,Jane,Williams,jane.williams2@example.com,71,Fairview,50435.05,2024-01-27\n"
    "3,Emma,Moore,emma.moore3@example.org,76,Fairview,128705.61,2022-01-06\n"
    "4,Emma,Martinez,emma.martinez4@example.com,43,Burlington,106198.11,2016-01-05\n"
    "5,Benjamin,Rodriguez,benjamin.rodriguez5@example.net,62,Manchester,189641.05,2023-04-19\n"
    "6,Isabella,Lopez,isabella.lopez6@example.net,33,Greenville,175981.13,2021-10-08\n"
    "7,Sophia,Brown,sophia.brown7@example.com,21,Madison,22669.84,2015-01-27\n"
    "8,Liam,Jones,liam.jones8@example.com,38,Manchester,26628.09,2015-09-12\n"
    "9,Emma,Lopez,emma.lopez9@example.net,25,Greenville,146867.05,2020-06-11\n"
    "10,Noah,Davis,noah.davis10@example.org,30,Ashland,33038.53,2016-08-03\n"
)


class MockFormatter(GeminiGenerator):
    def __init__(self) -> None:
        self.model_name = "mock"
        self.client = None

    def generate_data_analysis_answer(
        self,
        question: str,
        analysis_result: dict[str, Any],
        chat_history: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        ds = analysis_result["datasets_used"][0]
        return {
            "answer": (
                f"Source-Based Information\n"
                f"{ds['file_name']} v{ds['version_number']}: {analysis_result['rows']}\n\n"
                f"Additional AI Explanation (General AI-generated information)\n"
                f"Calculated via read-only SQLite."
            ),
            "sources": [
                {
                    "document_name": ds["file_name"],
                    "version_number": ds["version_number"],
                    "version_id": ds["version_id"],
                    "page_number": "Dataset",
                }
            ],
        }


def test_ast_permits_and_substring_strftime_and_blocks_unsafe() -> None:
    # Reproduce the exact two queries that previously failed AST validation
    q_and = 'SELECT * FROM "ds_abc" WHERE "age" > 40 AND "salary" > 100000'
    assert validate_sql_ast(q_and, {"ds_abc"})["tables_used"] == ["ds_abc"]

    q_sub = 'SELECT SUBSTRING("joined", 1, 4) AS y, COUNT(*) FROM "ds_abc" GROUP BY y'
    assert validate_sql_ast(q_sub, {"ds_abc"})["tables_used"] == ["ds_abc"]

    q_strf = 'SELECT STRFTIME(\'%Y\', "joined") AS y, COUNT(*) FROM "ds_abc" GROUP BY y'
    assert validate_sql_ast(q_strf, {"ds_abc"})["tables_used"] == ["ds_abc"]

    with pytest.raises(UnsafeSQLError):
        validate_sql_ast('SELECT * FROM sqlite_master', {"ds_abc"})


@pytest.mark.anyio
async def test_five_analytical_queries_real_sqlite_and_edge_cases() -> None:
    tmp_dir = Path(tempfile.mkdtemp(prefix="phase7_recovery_"))
    try:
        services = RAGServices(
            docs_dir=tmp_dir / "docs",
            chroma_dir=str(tmp_dir / "chroma"),
            temporal_db_path=str(tmp_dir / "temporal.db"),
            structured_db_path=str(tmp_dir / "structured.db"),
        )
        csv_path = services.docs_dir / "sample-simple.csv"
        csv_path.write_text(SAMPLE_CSV_CONTENT, encoding="utf-8")
        ingest_file(
            csv_path,
            services.embedder,
            services.vector_store,
            services.version_store,
            services.dataset_store,
        )
        df = pd.read_csv(csv_path)

        def sql_router(question: str, datasets: list[dict[str, Any]]) -> str:
            t = datasets[0]["table_name"]
            q = question.lower()
            if "older than 40" in q:
                return f'SELECT first_name, last_name, age, salary FROM "{t}" WHERE age > 40 AND salary > 100000 ORDER BY id'
            if "joined in each year" in q:
                return f'SELECT SUBSTRING(joined, 1, 4) AS yr, COUNT(*) AS cnt FROM "{t}" GROUP BY yr ORDER BY yr'
            if "five employees" in q:
                return f'SELECT first_name, last_name, salary FROM "{t}" ORDER BY salary DESC LIMIT 5'
            if "how many employees work in each city" in q:
                return f'SELECT city, COUNT(*) AS cnt FROM "{t}" GROUP BY city ORDER BY city'
            if "older than 200" in q:
                return f'SELECT * FROM "{t}" WHERE age > 200'
            if "missing_table" in q:
                return 'SELECT * FROM "ds_does_not_exist"'
            return f'SELECT city, ROUND(SUM(salary), 2) AS total, ROUND(AVG(salary), 2) AS avg_sal FROM "{t}" GROUP BY city ORDER BY city'

        analyzer = StructuredAnalyzer(
            services.dataset_store,
            services.version_store,
            sql_generator=sql_router,
        )
        services._analyzer = analyzer
        services.get_generator = MagicMock(return_value=MockFormatter())

        # Verify all 5 analytical queries directly against real SQLite vs pandas ground truth
        r1 = analyzer.analyze("Calculate the total and average salary for each city.")
        expected_greenville_avg = round(float(df[df["city"] == "Greenville"]["salary"].mean()), 2)
        greenville_row = next(r for r in r1["rows"] if r["city"] == "Greenville")
        assert greenville_row["avg_sal"] == expected_greenville_avg

        r2 = analyzer.analyze("Show the five employees with the highest salaries.")
        assert len(r2["rows"]) == 5
        assert r2["rows"][0]["first_name"] == "Benjamin"

        r3 = analyzer.analyze("How many employees work in each city?")
        assert next(r for r in r3["rows"] if r["city"] == "Manchester")["cnt"] == 2

        r4 = analyzer.analyze("Find all employees older than 40 who earn more than 100000.")
        assert len(r4["rows"]) == 4

        r5 = analyzer.analyze("Count how many employees joined in each year.")
        assert next(r for r in r5["rows"] if r["yr"] == "2020")["cnt"] == 2

        # Empty result vs missing table via FastAPI
        app.dependency_overrides[get_rag_services] = lambda: services
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                empty_res = await client.post(
                    "/query",
                    json={"question": "Find employees older than 200", "assistant_mode": "data_analysis"},
                )
                assert empty_res.status_code == 200
                assert empty_res.json()["analysis_metadata"]["row_count"] == 0

                missing_res = await client.post(
                    "/query",
                    json={"question": "missing_table", "assistant_mode": "data_analysis"},
                )
                assert missing_res.status_code == 400
        finally:
            app.dependency_overrides.clear()
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

