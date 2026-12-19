import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app


@pytest.mark.anyio
async def test_phase8_streaming_analytics_diffs_trends_and_cross_version_api(tmp_path):
    services = RAGServices(
        docs_dir=tmp_path / "docs",
        chroma_dir=str(tmp_path / "chroma"),
        temporal_db_path=str(tmp_path / "temporal.db"),
        structured_db_path=str(tmp_path / "structured.db"),
        metrics_db_path=str(tmp_path / "metrics.db"),
    )
    # Stub Kafka offline check so test doesn't depend on broker
    services.is_kafka_connected = lambda: False

    # Override SQL generator and Gemini answer generator for deterministic offline API E2E test
    class _FakeGen:
        def generate_data_analysis_answer(self, question, analysis_result, chat_history=None):
            return {
                "answer": (
                    f"Source-Based Information\n"
                    f"Executed on versions {analysis_result.get('versions_used')}: {analysis_result.get('rows')}\n\n"
                    f"Additional AI Explanation (General AI-generated information)\n"
                    f"Cross-version comparison completed."
                ),
                "sources": [
                    {
                        "document_name": ds["file_name"],
                        "version_number": ds.get("version_number"),
                        "version_id": ds.get("version_id"),
                        "valid_from": ds.get("valid_from"),
                        "valid_to": ds.get("valid_to"),
                        "page_number": ds.get("sheet_name") or "Dataset",
                        "similarity_score": None,
                        "rerank_score": None,
                    }
                    for ds in analysis_result.get("datasets_used", [])
                ],
            }

    services._generator = _FakeGen()

    def _sql_gen(question, selected):
        tables = [d["table_name"] for d in selected]
        return (
            f'SELECT a.id, a.name, (b.salary - a.salary) AS salary_delta '
            f'FROM "{tables[0]}" a JOIN "{tables[1]}" b ON a.id = b.id '
            f'WHERE b.salary > a.salary'
        )

    services.get_analyzer()._custom_sql_generator = _sql_gen

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            # 1. Upload v1
            up1 = await client.post(
                "/documents/upload",
                files={
                    "file": (
                        "emp.csv",
                        b"id,name,salary\n1,Alice,100000\n2,Bob,80000\n",
                        "text/csv",
                    )
                },
            )
            assert up1.status_code == 200
            doc_id = up1.json()["document_id"]

            # 2. Upload v2 (Alice +20000, Bob removed, Carol added)
            up2 = await client.post(
                "/documents/upload",
                files={
                    "file": (
                        "emp.csv",
                        b"id,name,salary\n1,Alice,120000\n3,Carol,95000\n",
                        "text/csv",
                    )
                },
            )
            assert up2.status_code == 200

            # 3. Streaming analytics endpoints
            sum_resp = await client.get("/analytics/streaming/summary")
            assert sum_resp.status_code == 200
            assert sum_resp.json()["lifetime"]["successful_ingestions"] == 2

            ts_resp = await client.get("/analytics/streaming/timeseries?window_type=tumbling")
            assert ts_resp.status_code == 200
            assert len(ts_resp.json()["buckets"]) >= 1

            ev_resp = await client.get("/analytics/streaming/events")
            assert ev_resp.status_code == 200
            assert ev_resp.json()["total_events"] == 2

            # 4. Diffs & Trends endpoints
            diffs_resp = await client.get(f"/datasets/diffs?document_id={doc_id}")
            assert diffs_resp.status_code == 200
            diffs = diffs_resp.json()["diffs"]
            assert len(diffs) == 1
            diff_id = diffs[0]["diff_id"]
            assert diffs[0]["row_changes"]["added_count"] == 1
            assert diffs[0]["row_changes"]["removed_count"] == 1
            assert diffs[0]["row_changes"]["modified_count"] == 1

            diff_detail = await client.get(f"/datasets/diffs/{diff_id}")
            assert diff_detail.status_code == 200

            vers_resp = await client.get(f"/datasets/{doc_id}/versions")
            assert vers_resp.status_code == 200
            assert vers_resp.json()["total_datasets"] == 2

            trends_resp = await client.get(f"/datasets/{doc_id}/trends")
            assert trends_resp.status_code == 200
            t_vers = trends_resp.json()["versions"]
            assert len(t_vers) == 2
            assert t_vers[0]["numeric_metrics"]["salary"]["sum"] == 180000.0
            assert t_vers[1]["numeric_metrics"]["salary"]["sum"] == 215000.0

            # 5. Cross-version Data Analysis query
            q_resp = await client.post(
                "/query/historical",
                json={
                    "question": "Which employees received salary increases from v1 to v2?",
                    "assistant_mode": "data_analysis",
                    "document_name": doc_id,
                    "time_mode": "all",
                    "cross_version": True,
                    "version_numbers": [1, 2],
                },
            )
            assert q_resp.status_code == 200
            q_data = q_resp.json()
            assert q_data["analysis_metadata"]["comparison_methodology"] == "cross_version_sql"
            assert q_data["analysis_metadata"]["versions_used"] == [1, 2]
            assert "20000" in q_data["answer"]

            # 6. 404 checks
            assert (await client.get("/datasets/diffs/diff_nonexistent")).status_code == 404
            assert (await client.get("/datasets/doc_nonexistent/trends")).status_code == 404
    finally:
        app.dependency_overrides.clear()

