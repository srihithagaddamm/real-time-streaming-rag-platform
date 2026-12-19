import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.ingestion.pipeline import ingest_file
from src.structured.analyzer import StructuredAnalyzer


def _setup_two_datasets(tmp_path):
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

    p_clean = docs_dir / "employee_data.csv"
    p_clean.write_text(
        "id,name,city,salary\n"
        "1,Alice,Hyderabad,50000\n"
        "2,Bob,Mumbai,55000\n"
        "4,David,Hyderabad,65000\n",
        encoding="utf-8",
    )
    p_flag = docs_dir / "employee_data .csv"
    p_flag.write_text(
        "id,name,city,salary\n"
        "1,Alice,Hyderabad,50000\n"
        "2,Bob,,55000\n"
        "4,David,Hyderabad,9999999\n",
        encoding="utf-8",
    )
    p_other = docs_dir / "sample-simple.csv"
    p_other.write_text("id,name,city,salary\n99,Other,NYC,1000\n", encoding="utf-8")

    r_clean = ingest_file(p_clean, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    r_flag = ingest_file(p_flag, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    ingest_file(p_other, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    return services, r_clean["version"], r_flag["version"]


def test_cross_dataset_exact_whitespace_selection_and_reversed_order(tmp_path):
    services, vc, vf = _setup_two_datasets(tmp_path)

    def _sql_gen(question, selected):
        ta, tb = selected[0]["table_name"], selected[1]["table_name"]
        return (
            f'SELECT a."id", a."name", a."salary" AS salary_a, b."salary" AS salary_b, '
            f'(b."salary" - a."salary") AS diff '
            f'FROM "{ta}" a JOIN "{tb}" b ON a."id" = b."id" '
            f'WHERE a."salary" != b."salary"'
        )

    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=_sql_gen,
    )

    # Forward order
    res = analyzer.analyze(
        "Compare the salaries of employees in 'employee_data.csv' and 'employee_data .csv' using the employee ID column."
    )
    assert res["status"] == "ok"
    assert res["comparison_methodology"] == "cross_dataset_sql"
    assert res["matching_key"] == "id"
    assert [d["file_name"] for d in res["datasets_used"]] == ["employee_data.csv", "employee_data .csv"]
    assert res["rows"][0]["name"] == "David"
    assert res["rows"][0]["diff"] == 9934999

    # Reversed order
    res_rev = analyzer.analyze(
        "Compare the salaries of employees in 'employee_data .csv' and 'employee_data.csv' using id."
    )
    assert res_rev["status"] == "ok"
    assert [d["file_name"] for d in res_rev["datasets_used"]] == ["employee_data .csv", "employee_data.csv"]
    assert res_rev["rows"][0]["diff"] == -9934999


def test_cross_dataset_duplicate_keys_and_incompatible_key_types(tmp_path):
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

    p1 = docs_dir / "a.csv"
    p1.write_text("id,salary\n1,50000\n1,60000\n", encoding="utf-8")
    p2 = docs_dir / "b.csv"
    p2.write_text("id,salary\n1,55000\n", encoding="utf-8")
    ingest_file(p1, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    ingest_file(p2, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)

    analyzer = StructuredAnalyzer(dataset_store=services.dataset_store, version_store=services.version_store)
    dup_res = analyzer.analyze("Compare salaries in 'a.csv' and 'b.csv' using id")
    assert dup_res["status"] == "incompatible_schemas"
    assert "duplicate" in dup_res["reason"].lower()

    p3 = docs_dir / "c.csv"
    p3.write_text("id,salary\nEMP1,55000\n", encoding="utf-8")
    ingest_file(p3, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    type_res = analyzer.analyze("Compare salaries in 'b.csv' and 'c.csv' using id")
    assert type_res["status"] == "incompatible_schemas"
    assert "incompatible types" in type_res["reason"].lower()


@pytest.mark.anyio
async def test_trash_restore_and_permanent_delete_lifecycle(tmp_path):
    services, vc, vf = _setup_two_datasets(tmp_path)
    doc_id = vc["document_id"]

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Soft delete -> moves to Trash
            del_resp = await client.delete(f"/documents/{doc_id}")
            assert del_resp.status_code == 200
            assert del_resp.json()["status"] == "moved_to_trash"

            trash = await client.get("/documents/trash")
            assert trash.status_code == 200
            assert any(d["document_id"] == doc_id for d in trash.json()["documents"])

            # Restore -> active again
            rest = await client.post(f"/documents/{doc_id}/restore")
            assert rest.status_code == 200
            assert rest.json()["status"] == "restored"

            docs = await client.get("/documents")
            assert any(d["document_id"] == doc_id for d in docs.json()["documents"])

            # Permanent delete requires ?confirm=true
            perm_no = await client.delete(f"/documents/{doc_id}/permanent")
            assert perm_no.status_code == 400

            perm_yes = await client.delete(f"/documents/{doc_id}/permanent?confirm=true")
            assert perm_yes.status_code == 200
            assert perm_yes.json()["status"] == "permanently_deleted"
    finally:
        app.dependency_overrides.clear()

