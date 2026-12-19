import sqlite3
import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.ingestion.pipeline import ingest_file
from src.structured.analyzer import StructuredAnalyzer


def _build_isolated_services(tmp_path):
    docs_dir = tmp_path / "docs"
    docs_dir.mkdir(parents=True, exist_ok=True)
    services = RAGServices(
        docs_dir=docs_dir,
        chroma_dir=str(tmp_path / "chroma"),
        temporal_db_path=str(tmp_path / "temporal.db"),
        structured_db_path=str(tmp_path / "structured.db"),
        metrics_db_path=str(tmp_path / "metrics.db"),
        quality_db_path=str(tmp_path / "quality.db"),
    )
    services.is_kafka_connected = lambda: False
    return services, docs_dir


def test_single_version_soft_delete_and_explicit_promotion(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p1 = docs_dir / "rates.csv"
    p1.write_text("id,rate\n1,100\n", encoding="utf-8")
    r1 = ingest_file(
        p1,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        quality_store=services.quality_store,
    )
    doc_id = r1["version"]["document_id"]
    v1_id = r1["version"]["version_id"]

    p1.write_text("id,rate\n1,200\n", encoding="utf-8")
    r2 = ingest_file(
        p1,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        logical_doc_id=doc_id,
        quality_store=services.quality_store,
    )
    v2_id = r2["version"]["version_id"]

    # Soft-delete v2 without promotion: v1 must NOT be silently promoted.
    res = services.deletion_coordinator.soft_delete_version(v2_id, promote_previous=False)
    assert res["status"] == "version_moved_to_trash"
    assert res["promoted_active"] == []
    v1_after = next(r for r in services.version_store.list_history() if r["version_id"] == v1_id)
    assert not v1_after["is_current"]

    # Restore v2, then soft-delete v2 WITH explicit promote_previous=True.
    services.deletion_coordinator.restore_version(v2_id)
    res_promo = services.deletion_coordinator.soft_delete_version(v2_id, promote_previous=True)
    assert v1_id in res_promo["promoted_active"]
    v1_promoted = next(r for r in services.version_store.list_history() if r["version_id"] == v1_id)
    assert v1_promoted["is_current"] is True


def test_restore_older_version_does_not_replace_newer_active_version(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p = docs_dir / "policy.txt"
    p.write_text("Version 1 policy text.", encoding="utf-8")
    r1 = ingest_file(p, services.embedder, services.vector_store, services.version_store)
    doc_id = r1["version"]["document_id"]
    v1_id = r1["version"]["version_id"]

    p.write_text("Version 2 policy text.", encoding="utf-8")
    r2 = ingest_file(
        p,
        services.embedder,
        services.vector_store,
        services.version_store,
        logical_doc_id=doc_id,
    )
    v2_id = r2["version"]["version_id"]

    services.deletion_coordinator.soft_delete_version(v1_id, promote_previous=False)
    restored = services.deletion_coordinator.restore_version(v1_id)
    assert restored["version"]["is_current"] is False
    v2_after = next(r for r in services.version_store.list_history() if r["version_id"] == v2_id)
    assert v2_after["is_current"] is True


def test_similarly_named_datasets_deleted_independently(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p_clean = docs_dir / "employee_data.csv"
    p_clean.write_text("id,name,salary\n1,Alice,50000\n", encoding="utf-8")
    p_space = docs_dir / "employee_data .csv"
    p_space.write_text("id,name,salary\n1,Alice,9999999\n", encoding="utf-8")

    r_clean = ingest_file(
        p_clean,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
    )
    r_space = ingest_file(
        p_space,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
    )

    clean_id = r_clean["version"]["document_id"]
    space_id = r_space["version"]["document_id"]
    assert clean_id != space_id

    # Permanently delete employee_data .csv
    perm = services.deletion_coordinator.permanently_delete_document(space_id)
    assert perm["status"] == "permanently_deleted"
    assert not p_space.exists()

    # employee_data.csv must remain completely untouched and queryable
    assert p_clean.exists()
    active_vids = services.version_store.get_versions_for_query(time_mode="current")
    assert active_vids == [r_clean["version"]["version_id"]]
    active_ds = services.dataset_store.list_datasets(current_only=True)
    assert len(active_ds) == 1
    assert active_ds[0]["file_name"] == "employee_data.csv"


def test_quarantined_version_delete_restore_and_permanent_delete(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p = docs_dir / "bad_upload.csv"
    p.write_text("id,salary\n1,50000\n", encoding="utf-8")
    r = ingest_file(
        p,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
    )
    v_id = r["version"]["version_id"]
    services.version_store.set_version_status(v_id, "quarantined")

    # Soft delete quarantined version
    soft = services.deletion_coordinator.soft_delete_version(v_id)
    assert soft["previous_status"] == "quarantined"

    # Restore must restore it to 'quarantined', NOT 'active'
    restored = services.deletion_coordinator.restore_version(v_id)
    assert restored["version"]["status"] == "quarantined"
    assert restored["version"]["is_current"] is False

    # Permanent delete removes it completely
    perm = services.deletion_coordinator.permanently_delete_version(v_id)
    assert perm["status"] == "version_permanently_deleted"
    assert not any(rec["version_id"] == v_id for rec in services.version_store.list_history())


def test_tombstone_prevents_kafka_reingestion_but_allows_manual_reupload(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p = docs_dir / "streamed.csv"
    p.write_text("id,val\n1,42\n", encoding="utf-8")
    r = ingest_file(
        p,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
    )
    doc_id = r["version"]["document_id"]

    services.deletion_coordinator.soft_delete_document(doc_id)

    # Automatic Kafka / watcher ingestion must be blocked by tombstone
    auto_res = ingest_file(
        p,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        allow_reupload=False,
    )
    assert auto_res["status"] == "tombstone_skipped"
    assert services.version_store.get_versions_for_query(time_mode="current") == []

    # Explicit manual upload (allow_reupload=True) clears tombstone and ingests
    manual_res = ingest_file(
        p,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
        allow_reupload=True,
    )
    assert manual_res["status"] == "created"
    assert len(services.version_store.get_versions_for_query(time_mode="current")) == 1


def test_deleted_data_excluded_from_rag_and_sql_until_restored(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    txt_path = docs_dir / "notes.txt"
    txt_path.write_text("Quantum widgets cost 42 credits in Sector 9.", encoding="utf-8")
    r_txt = ingest_file(txt_path, services.embedder, services.vector_store, services.version_store)

    csv_path = docs_dir / "widgets.csv"
    csv_path.write_text("id,cost\n1,42\n2,58\n", encoding="utf-8")
    r_csv = ingest_file(
        csv_path,
        services.embedder,
        services.vector_store,
        services.version_store,
        services.dataset_store,
    )

    txt_doc_id = r_txt["version"]["document_id"]
    csv_doc_id = r_csv["version"]["document_id"]

    # Soft delete both
    services.deletion_coordinator.soft_delete_document(txt_doc_id)
    services.deletion_coordinator.soft_delete_document(csv_doc_id)

    # Excluded from temporal query versions (current & historical)
    assert services.version_store.get_versions_for_query(time_mode="current") == []
    assert services.version_store.get_versions_for_query(time_mode="historical") == []

    # Excluded from SQL analyzer
    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=lambda q, d: f'SELECT SUM("cost") AS total FROM "{d[0]["table_name"]}"',
    )
    sql_res = analyzer.analyze("What is the total cost?")
    assert sql_res["status"] != "ok"

    # Restore both and verify both are queryable again
    services.deletion_coordinator.restore_document(txt_doc_id)
    services.deletion_coordinator.restore_document(csv_doc_id)
    assert len(services.version_store.get_versions_for_query(time_mode="current")) == 2
    sql_res_after = analyzer.analyze("What is the total cost?")
    assert sql_res_after["status"] == "ok"
    assert sql_res_after["rows"][0]["total"] == 100


def test_permanent_delete_never_touches_files_outside_docs_dir(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    outside_file = tmp_path / "important_outside.txt"
    outside_file.write_text("Do not delete me!", encoding="utf-8")

    r = ingest_file(
        outside_file,
        services.embedder,
        services.vector_store,
        services.version_store,
    )
    doc_id = r["version"]["document_id"]

    perm = services.deletion_coordinator.permanently_delete_document(doc_id)
    assert perm["status"] == "permanently_deleted"
    assert outside_file.exists()


@pytest.mark.anyio
async def test_api_bulk_delete_and_confirm_guard(tmp_path):
    services, docs_dir = _build_isolated_services(tmp_path)
    p1 = docs_dir / "a.csv"
    p1.write_text("id,v\n1,10\n", encoding="utf-8")
    p2 = docs_dir / "b.csv"
    p2.write_text("id,v\n2,20\n", encoding="utf-8")

    r1 = ingest_file(p1, services.embedder, services.vector_store, services.version_store, services.dataset_store)
    r2 = ingest_file(p2, services.embedder, services.vector_store, services.version_store, services.dataset_store)
    id1 = r1["version"]["document_id"]
    id2 = r2["version"]["document_id"]
    table1 = r1["datasets"][0]["table_name"]

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # Permanent bulk delete without confirm=True must fail with 400
            bad = await client.post(
                "/documents/bulk-delete",
                json={"document_ids": [id1, id2], "permanent": True, "confirm": False},
            )
            assert bad.status_code == 400

            # Bulk soft delete
            soft = await client.post(
                "/documents/bulk-delete",
                json={"document_ids": [id1, id2], "permanent": False, "confirm": False},
            )
            assert soft.status_code == 200
            assert soft.json()["succeeded_count"] == 2

            trash = await client.get("/documents/trash")
            assert trash.status_code == 200
            assert len(trash.json()["documents"]) == 2

            # Bulk permanent delete with confirm=True
            perm = await client.post(
                "/documents/bulk-delete",
                json={"document_ids": [id1, id2], "permanent": True, "confirm": True},
            )
            assert perm.status_code == 200
            assert perm.json()["succeeded_count"] == 2

            # Verify physical SQLite table was dropped
            with sqlite3.connect(str(tmp_path / "structured.db")) as conn:
                tables = [
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                ]
            assert table1 not in tables
    finally:
        app.dependency_overrides.clear()
