import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.ingestion.pipeline import ingest_file
from src.quality import resolve_question_quality_warnings
from src.structured.analyzer import StructuredAnalyzer, UnsafeSQLError, validate_sql_ast
from src.structured.query_planner import (
    compute_deterministic_stats,
    resolve_conversational_state,
)


def _create_controlled_v1_v2(tmp_path):
    docs_dir = tmp_path / "docs"
    docs_dir.mkdir()
    services = RAGServices(
        docs_dir=docs_dir,
        chroma_dir=str(tmp_path / "chroma"),
        temporal_db_path=str(tmp_path / "temporal.db"),
        structured_db_path=str(tmp_path / "structured.db"),
        metrics_db_path=str(tmp_path / "metrics.db"),
        quality_db_path=str(tmp_path / "quality.db"),
    )
    services.is_kafka_connected = lambda: False

    p = docs_dir / "employees.csv"
    # Clean v1: [50000, 55000, 60000, 65000, 52000, 58000, 62000, 54000] -> sum=456000, avg=57000, David=65000
    p.write_text(
        "id,name,city,salary\n"
        "1,Alice,Hyderabad,50000\n"
        "2,Bob,Austin,55000\n"
        "3,Carol,Hyderabad,60000\n"
        "4,David,Hyderabad,65000\n"
        "5,Emma,Boston,52000\n"
        "6,Frank,Austin,58000\n"
        "7,Grace,Boston,62000\n"
        "8,Henry,Hyderabad,54000\n",
        encoding="utf-8",
    )
    r1 = ingest_file(
        p, services.embedder, services.vector_store, services.version_store,
        services.dataset_store, valid_from="2026-01-01T00:00:00+00:00",
        quality_store=services.quality_store,
    )

    # Flagged v2: David=9999999, Bob & Emma missing city -> sum=10390999, avg=1298874.875, median=56500, excl_mean=55857.142857142855
    p.write_text(
        "id,name,city,salary\n"
        "1,Alice,Hyderabad,50000\n"
        "2,Bob,,55000\n"
        "3,Carol,Hyderabad,60000\n"
        "4,David,Hyderabad,9999999\n"
        "5,Emma,,52000\n"
        "6,Frank,Austin,58000\n"
        "7,Grace,Boston,62000\n"
        "8,Henry,Hyderabad,54000\n",
        encoding="utf-8",
    )
    r2 = ingest_file(
        p, services.embedder, services.vector_store, services.version_store,
        services.dataset_store, valid_from="2026-06-01T00:00:00+00:00",
        quality_store=services.quality_store,
    )
    return services, r1["version"], r2["version"]


def test_case_when_validation_and_malicious_case_blocked(tmp_path):
    services, v1, v2 = _create_controlled_v1_v2(tmp_path)
    ds2 = services.dataset_store.get_datasets_for_versions([v2["version_id"]])[0]
    tbl = ds2["table_name"]

    # Positive: CASE WHEN conditional aggregation & nested CASE
    sql = (
        f'SELECT SUM(CASE WHEN "city" IS NULL OR TRIM("city") = \'\' THEN 1 ELSE 0 END) AS missing_cnt, '
        f'ROUND(100.0 * SUM(CASE WHEN "city" IS NULL OR TRIM("city") = \'\' THEN 1 ELSE 0 END) / COUNT(*), 2) AS missing_pct '
        f'FROM "{tbl}"'
    )
    res = services.get_analyzer().execute_readonly_sql(sql, allowed_tables={tbl})
    assert res["rows"][0]["missing_cnt"] == 2
    assert res["rows"][0]["missing_pct"] == 25.0

    # Negative: malicious CASE containing DROP TABLE or disallowed function
    with pytest.raises(UnsafeSQLError):
        validate_sql_ast(
            f'SELECT CASE WHEN 1=1 THEN randomblob(100) ELSE 0 END FROM "{tbl}"',
            allowed_tables={tbl},
        )
    with pytest.raises(UnsafeSQLError):
        validate_sql_ast(
            f'SELECT CASE WHEN 1=1 THEN 1 ELSE 0 END FROM "{tbl}"; DROP TABLE "{tbl}"',
            allowed_tables={tbl},
        )


def test_controlled_v1_v2_stats_and_conversational_resolution(tmp_path):
    services, v1, v2 = _create_controlled_v1_v2(tmp_path)
    ds1 = services.dataset_store.get_datasets_for_versions([v1["version_id"]])[0]
    ds2 = services.dataset_store.get_datasets_for_versions([v2["version_id"]])[0]

    stats1 = compute_deterministic_stats(services.dataset_store, ds1)
    assert stats1["numeric_stats"]["salary"]["sum"] == 456000.0
    assert stats1["numeric_stats"]["salary"]["mean"] == 57000.0

    anoms = services.anomaly_detector.list_anomalies(version_id=v2["version_id"])
    outlier_ids = [rid for a in anoms for rid in a["details"].get("safe_record_ids", [])]
    stats2 = compute_deterministic_stats(services.dataset_store, ds2, outlier_record_ids=outlier_ids)
    assert stats2["numeric_stats"]["salary"]["sum"] == 10390999.0
    assert stats2["numeric_stats"]["salary"]["mean"] == 1298874.875
    assert stats2["numeric_stats"]["salary"]["median"] == 56500.0
    assert round(stats2["numeric_stats"]["salary"]["outlier_excluded_mean"], 6) == round(55857.142857142855, 6)

    # Conversational pronoun resolution for David -> Version 1
    history = [
        {"role": "user", "text": "Which employee has the highest salary?"},
        {"role": "assistant", "text": "David has the highest salary at 9999999."},
        {"role": "user", "text": "Which city does he live in?"},
        {"role": "assistant", "text": "David lives in Hyderabad."},
    ]
    c_ver = resolve_conversational_state("What was his salary in Version 1?", history)
    assert "David's" in c_ver["resolved_question"]

    c_other = resolve_conversational_state("How many other employees live in that city?", history)
    assert "Hyderabad" in c_other["resolved_question"]
    assert "excluding David" in c_other["resolved_question"]

    c_switch = resolve_conversational_state("Now use the other dataset", history)
    assert c_switch["topic_switched"] is True
    assert c_switch["resolved_question"] == "Now use the other dataset"


def test_quality_impact_resolver_relevance(tmp_path):
    services, v1, v2 = _create_controlled_v1_v2(tmp_path)
    q_reports = services.quality_store.get_reports_for_versions([v1["version_id"], v2["version_id"]])
    anoms = services.anomaly_detector.list_anomalies(version_id=v2["version_id"])
    drifts = services.drift_detector.list_drift_reports(to_version_id=v2["version_id"])

    # Direct city lookup of David should NOT receive salary outlier warning
    w_city_lookup, _ = resolve_question_quality_warnings(
        question="Which city does David live in?",
        version_ids=[v2["version_id"]],
        quality_reports=q_reports,
        anomalies=anoms,
        drift_reports=drifts,
        version_numbers={v2["version_id"]: 2},
        columns_used=["city", "name"],
        is_direct_lookup=True,
    )
    assert not any(w["type"] == "anomaly" for w in w_city_lookup)

    # Salary aggregate question SHOULD receive salary outlier warning, NOT missing-city warning
    w_sal, _ = resolve_question_quality_warnings(
        question="Calculate average salary",
        version_ids=[v2["version_id"]],
        quality_reports=q_reports,
        anomalies=anoms,
        drift_reports=drifts,
        version_numbers={v2["version_id"]: 2},
        columns_used=["salary"],
        is_direct_lookup=False,
    )
    assert any(w["type"] == "anomaly" and w["column"] == "salary" for w in w_sal)
    assert not any(w.get("column") == "city" for w in w_sal)

    # Historical v1 query receives 0 warnings
    w_v1, _ = resolve_question_quality_warnings(
        question="Calculate average salary",
        version_ids=[v1["version_id"]],
        quality_reports=q_reports,
        anomalies=anoms,
        drift_reports=drifts,
        version_numbers={v1["version_id"]: 1},
        columns_used=["salary"],
    )
    assert w_v1 == []


@pytest.mark.anyio
async def test_pre_sql_guards_destructive_conceptual_missing_col_and_version_unavailable(tmp_path):
    services, v1, v2 = _create_controlled_v1_v2(tmp_path)
    doc_id = v1["document_id"]

    class _FakeGen:
        def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
            return {
                "answer": f"Source-Based Information\n{analysis_result['rows']}\n\nAdditional AI Explanation (General AI-generated information)\nOK.",
                "sources": [],
            }

    services._generator = _FakeGen()
    services.get_analyzer()._custom_sql_generator = (
        lambda q, d: f'SELECT "salary" FROM "{d[0]["table_name"]}" WHERE "name" = \'David\''
    )

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1. Destructive SQL request
            d_resp = await client.post(
                "/query",
                json={"question": "Delete the employee dataset using SQL", "assistant_mode": "data_analysis", "document_name": doc_id},
            )
            assert d_resp.status_code == 200
            assert "No destructive SQL was generated or executed" in d_resp.json()["answer"]
            assert d_resp.json()["analysis_metadata"] is None

            # 2. Conceptual IPC question in Data Analysis Mode
            ipc_resp = await client.post(
                "/query",
                json={"question": "Explain IPC using a simple real-world example and explain how it works internally", "assistant_mode": "data_analysis", "document_name": doc_id},
            )
            assert ipc_resp.status_code == 200
            assert "No SQL query was executed" in ipc_resp.json()["answer"]
            assert ipc_resp.json()["analysis_metadata"] is None

            # 3. Missing column ('phone number')
            ph_resp = await client.post(
                "/query",
                json={"question": "What is the phone number of David?", "assistant_mode": "data_analysis", "document_name": doc_id},
            )
            assert ph_resp.status_code == 200
            assert "phone number" in ph_resp.json()["answer"].lower()
            assert ph_resp.json()["analysis_metadata"] is None

            # 4. Unavailable version v10
            v10_resp = await client.post(
                "/query",
                json={"question": "Compare v1 and v10", "assistant_mode": "data_analysis", "document_name": doc_id},
            )
            assert v10_resp.status_code == 200
            assert "not available" in v10_resp.json()["answer"].lower()
            assert v10_resp.json()["analysis_metadata"] is None

            # 5. Follow-up Version 1 -> returns David's v1 salary (65000), NOT Bob!
            f_resp = await client.post(
                "/query",
                json={
                    "question": "What was his salary in Version 1?",
                    "assistant_mode": "data_analysis",
                    "document_name": doc_id,
                    "chat_history": [
                        {"role": "user", "text": "Which employee has the highest salary?"},
                        {"role": "assistant", "text": "David has the highest salary at 9999999."},
                    ],
                },
            )
            assert f_resp.status_code == 200
            assert "65000" in f_resp.json()["answer"]
            assert f_resp.json()["analysis_metadata"]["versions_used"] == [1]
    finally:
        app.dependency_overrides.clear()

