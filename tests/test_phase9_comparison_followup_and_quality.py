import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.generation.gemini_generator import GeminiGenerator
from src.ingestion.pipeline import ingest_file
from src.quality.anomaly_detector import AnomalyDetector
from src.quality.profiler import DataQualityProfiler
from src.structured.analyzer import StructuredAnalyzer


def _setup_eight_record_fixtures(tmp_path, assess_quality: bool = True):
    docs_dir = tmp_path / "docs"
    docs_dir.mkdir(parents=True, exist_ok=True)
    services = RAGServices(
        docs_dir=docs_dir,
        chroma_dir=str(tmp_path / "chroma"),
        temporal_db_path=str(tmp_path / "temporal.db"),
        structured_db_path=str(tmp_path / "structured.db"),
        metrics_db_path=str(tmp_path / "metrics.db"),
        quality_db_path=str(tmp_path / "data_quality.db"),
    )
    services.is_kafka_connected = lambda: False

    p_clean = docs_dir / "employee_data.csv"
    p_clean.write_text(
        "id,name,age,city,salary\n"
        "1,Alice,28,Hyderabad,50000\n"
        "2,Bob,32,Mumbai,55000\n"
        "3,Carol,30,Delhi,60000\n"
        "4,David,35,Hyderabad,65000\n"
        "5,Emma,29,Mumbai,52000\n"
        "6,Frank,31,Delhi,58000\n"
        "7,Grace,33,Hyderabad,62000\n"
        "8,Henry,27,Mumbai,54000\n",
        encoding="utf-8",
    )
    p_flag = docs_dir / "employee_data .csv"
    p_flag.write_text(
        "id,name,age,city,salary\n"
        "1,Alice,28,Hyderabad,50000\n"
        "2,Bob,32,,55000\n"
        "3,Carol,30,Delhi,60000\n"
        "4,David,35,Hyderabad,9999999\n"
        "5,Emma,29,,52000\n"
        "6,Frank,31,Delhi,58000\n"
        "7,Grace,33,Hyderabad,62000\n"
        "8,Henry,27,Mumbai,54000\n",
        encoding="utf-8",
    )
    p_other = docs_dir / "sample-simple.csv"
    p_other.write_text("id,name,city,salary\n99,Other,NYC,1000\n", encoding="utf-8")

    q_store = services.quality_store if assess_quality else None
    r_clean = ingest_file(
        p_clean,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        quality_store=q_store,
    )
    r_flag = ingest_file(
        p_flag,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        quality_store=q_store,
    )
    ingest_file(
        p_other,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        quality_store=q_store,
    )
    return services, r_clean["version"], r_flag["version"]


def _deterministic_sql_gen(question: str, selected: list[dict]) -> str:
    q = question.lower()
    if len(selected) >= 2:
        ta, tb = selected[0]["table_name"], selected[1]["table_name"]
        if "average" in q or "mean" in q or "median" in q:
            return (
                f"SELECT '{selected[0]['file_name']}' AS dataset, AVG(salary) AS avg_salary FROM \"{ta}\" "
                f"UNION ALL "
                f"SELECT '{selected[1]['file_name']}' AS dataset, AVG(salary) AS avg_salary FROM \"{tb}\""
            )
        return (
            f'SELECT a."id", a."name", a."city" AS city_a, b."city" AS city_b, '
            f'a."salary" AS salary_a, b."salary" AS salary_b, '
            f'(b."salary" - a."salary") AS diff '
            f'FROM "{ta}" a JOIN "{tb}" b ON a."id" = b."id" '
            f'WHERE a."salary" != b."salary" OR COALESCE(a."city", \'\') != COALESCE(b."city", \'\')'
        )
    t = selected[0]["table_name"]
    return f'SELECT COUNT(*) AS row_count, AVG(salary) AS avg_salary FROM "{t}"'


class _StubGenerator:
    def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
        datasets_used = analysis_result.get("datasets_used", [])
        sources = [
            {
                "document_name": ds["file_name"],
                "version_number": ds.get("version_number"),
                "version_id": ds.get("version_id"),
                "valid_from": ds.get("valid_from"),
                "valid_to": ds.get("valid_to"),
                "page_number": ds.get("sheet_name") or "Dataset",
            }
            for ds in datasets_used
        ]
        # Intentionally simulate Gemini hallucinating v2 on second dataset to test guard
        fake_text = (
            f"Source-Based Information\n"
            f"Compared {datasets_used[0]['file_name']} (v{datasets_used[0]['version_number']}) "
            f"and {datasets_used[-1]['file_name']} (v2).\n\n"
            f"Additional AI Explanation (General AI-generated information)\n"
            f"Observed statistical differences only."
        )
        enforced = GeminiGenerator._enforce_authoritative_versions(fake_text, datasets_used)
        return {"answer": enforced, "sources": sources}


def test_authoritative_version_guard_prevents_v2_hallucination():
    datasets_used = [
        {"file_name": "employee_data.csv", "version_number": 1},
        {"file_name": "employee_data .csv", "version_number": 1},
    ]
    bad = (
        "Source-Based Information\n"
        "In employee_data.csv (v1), David's salary is 65000, whereas in employee_data .csv (v2) it is 9999999."
    )
    fixed = GeminiGenerator._enforce_authoritative_versions(bad, datasets_used)
    assert "employee_data .csv (v1)" in fixed
    assert "(v2)" not in fixed


@pytest.mark.anyio
async def test_multi_turn_comparison_followups_quality_and_compare_mode(tmp_path):
    services, vc, vf = _setup_eight_record_fixtures(tmp_path, assess_quality=True)
    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=_deterministic_sql_gen,
    )
    services.get_analyzer = lambda: analyzer
    services.get_generator = lambda: _StubGenerator()

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Turn 1: Explicit cross-dataset comparison
            q1 = "Compare the salaries of employees in 'employee_data.csv' and 'employee_data .csv' using the employee ID column. Identify employees whose salaries differ and show their salary in each dataset."
            r1 = await client.post("/query", json={"question": q1, "assistant_mode": "data_analysis", "chat_history": []})
            assert r1.status_code == 200
            d1 = r1.json()
            assert d1["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"
            assert d1["analysis_metadata"]["versions_used"] == [1]
            assert "employee_data .csv (v1)" in d1["answer"]
            assert "(v2)" not in d1["answer"]
            cmp_ctx = d1["comparison_context"]
            assert cmp_ctx["dataset_a_doc_id"] == vc["document_id"]
            assert cmp_ctx["dataset_b_doc_id"] == vf["document_id"]

            history = [
                {"role": "user", "text": q1},
                {"role": "assistant", "text": d1["answer"]},
            ]

            # Turn 2: Follow-up omitting filenames -> must retain BOTH datasets
            q2 = "Compare the average salary of both datasets"
            r2 = await client.post(
                "/query",
                json={"question": q2, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r2.status_code == 200
            d2 = r2.json()
            assert d2["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"
            assert len(d2["sources"]) == 2

            # Turn 2b: Same follow-up in Compare Mode without passing comparison_context (history reconstruction)
            r2_cmp = await client.post(
                "/query",
                json={"question": q2, "assistant_mode": "compare", "chat_history": history},
            )
            assert r2_cmp.status_code == 200
            assert r2_cmp.json()["assistant_mode"] == "compare"
            assert r2_cmp.json()["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"

            # Turn 3: Changed records including city and salary
            q3 = "Which employee records have changed between these two datasets, including city and salary?"
            r3 = await client.post(
                "/query",
                json={"question": q3, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r3.status_code == 200
            assert r3.json()["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"

            # Turn 4: Comparative quality & anomaly question (must NOT use salary < 0!)
            q4 = "Which dataset has more missing city values and salary anomalies?"
            r4 = await client.post(
                "/query",
                json={"question": q4, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r4.status_code == 200
            d4 = r4.json()
            assert d4["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"
            assert "salary < 0" not in d4["analysis_metadata"]["sql"].lower()
            assert "missing_city_count" in d4["analysis_metadata"]["sql"]

            # Turn 5: Higher median salary (verified exact 56500 in both)
            q5 = "Which dataset has the higher median salary?"
            r5 = await client.post(
                "/query",
                json={"question": q5, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r5.status_code == 200
            assert r5.json()["analysis_metadata"]["comparison_methodology"] == "cross_dataset_sql"

            # Turn 6: Single-dataset drill-down ("What about the first dataset only?")
            q6 = "What about the first dataset only?"
            r6 = await client.post(
                "/query",
                json={"question": q6, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r6.status_code == 200
            d6 = r6.json()
            assert d6["analysis_metadata"]["comparison_methodology"] == "single_version_sql"
            assert len(d6["sources"]) == 1
            assert d6["sources"][0]["document_name"] == "employee_data.csv"

            # Turn 7: Unrelated conceptual question clears comparison context cleanly
            q7 = "Explain how IPC pipes work"
            r7 = await client.post(
                "/query",
                json={"question": q7, "assistant_mode": "data_analysis", "chat_history": history, "comparison_context": cmp_ctx},
            )
            assert r7.status_code == 200
            d7 = r7.json()
            assert d7["analysis_metadata"] is None
            assert d7["comparison_context"] is None
    finally:
        app.dependency_overrides.clear()


def test_comparative_stats_and_unassessed_quality(tmp_path):
    services, vc, vf = _setup_eight_record_fixtures(tmp_path, assess_quality=False)
    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=_deterministic_sql_gen,
    )
    # Test exact deterministic comparative stats
    res_avg = analyzer.analyze(
        "Compare the average and median salary between 'employee_data.csv' and 'employee_data .csv'"
    )
    sal_stats = res_avg["statistical_summary"]["numeric_comparisons"]["salary"]
    assert sal_stats["employee_data.csv"]["mean"] == 57000.0
    assert sal_stats["employee_data .csv"]["mean"] == 1298874.875
    assert sal_stats["mean_abs_diff"] == 1241874.875
    assert round(sal_stats["mean_pct_diff"], 2) == 2178.73
    assert sal_stats["employee_data.csv"]["median"] == 56500.0
    assert sal_stats["employee_data .csv"]["median"] == 56500.0

    # Remove quality report for vf to simulate an unassessed dataset version
    with services.quality_store._connect() as qconn:
        qconn.execute("DELETE FROM quality_reports WHERE version_id = ?", (vf["version_id"],))
        qconn.execute("DELETE FROM anomaly_reports WHERE version_id = ?", (vf["version_id"],))

    # Test unassessed quality reports explicitly report Unassessed
    res_q = analyzer.analyze(
        "Which dataset has more missing city values and salary anomalies between 'employee_data .csv' and 'employee_data.csv'?"
    )
    qc = res_q["quality_comparison"]
    assert [d["file_name"] for d in qc["datasets"]] == ["employee_data .csv", "employee_data.csv"]
    assert qc["datasets"][0]["quality_status"] == "Unassessed"
    assert qc["datasets"][0]["missing_by_column"]["city"]["missing_count"] == 2
    assert qc["datasets"][0]["missing_by_column"]["city"]["missing_pct"] == 25.0
    assert qc["datasets"][1]["missing_by_column"]["city"]["missing_count"] == 0
    assert qc["datasets"][1]["missing_by_column"]["city"]["missing_pct"] == 0.0

    # Unavailable version check
    res_unavail = analyzer.analyze(
        "Compare 'employee_data.csv' and 'employee_data .csv'",
        dataset_a=vc["document_id"],
        dataset_b=vf["document_id"],
        version_b=99,
    )
    assert res_unavail["status"] == "version_unavailable"
