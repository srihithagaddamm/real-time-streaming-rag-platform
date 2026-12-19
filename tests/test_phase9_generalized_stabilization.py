import fitz
import pytest
from httpx import ASGITransport, AsyncClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.ingestion.pipeline import ingest_file
from src.retrieval.multi_source_comparator import MultiSourceComparator
from src.structured.analyzer import StructuredAnalyzer


def _make_pdf(path, pages: list[str]) -> None:
    doc = fitz.open()
    for text in pages:
        page = doc.new_page()
        page.insert_text((72, 72), text)
    doc.save(str(path))
    doc.close()


def _build_services(tmp_path):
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
    return services, docs_dir


def test_null_safe_record_level_comparison_identifies_three_employees(tmp_path):
    services, docs_dir = _build_services(tmp_path)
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
    ingest_file(p_clean, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)
    ingest_file(p_flag, services.embedder, services.vector_store, services.version_store, services.dataset_store, quality_store=services.quality_store)

    def _null_safe_sql(q, selected):
        ta, tb = selected[0]["table_name"], selected[1]["table_name"]
        return (
            f'SELECT a."id", a."name", a."city" AS city_a, b."city" AS city_b, '
            f'a."salary" AS salary_a, b."salary" AS salary_b '
            f'FROM "{ta}" a JOIN "{tb}" b ON a."id" = b."id" '
            f'WHERE a."city" IS NOT b."city" OR a."salary" IS NOT b."salary" '
            f'ORDER BY a."id"'
        )

    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=_null_safe_sql,
    )
    res = analyzer.analyze(
        "Which employee records have changed between 'employee_data.csv' and 'employee_data .csv', including city and salary?"
    )
    assert res["status"] == "ok"
    assert [r["name"] for r in res["rows"]] == ["Bob", "David", "Emma"]

    # Topic switch with IPC / pipes must return non_analytical_in_data_mode BEFORE ambiguity
    ipc_res = analyzer.analyze("Compare pipes and message queues")
    assert ipc_res["status"] == "non_analytical_in_data_mode"


@pytest.mark.anyio
async def test_four_pdf_versions_and_three_independent_pdfs_and_mixed_source(tmp_path):
    services, docs_dir = _build_services(tmp_path)

    # 4 versions of one PDF
    p_ver = docs_dir / "syllabus.pdf"
    v_ids = []
    doc_id = None
    for idx, body in enumerate(
        [
            "Unit 1 covers process scheduling and FCFS.",
            "Unit 1 covers process scheduling, FCFS, and Round Robin.",
            "Unit 1 covers process scheduling, Round Robin, and Semaphores.",
            "Unit 1 covers process scheduling, Semaphores, and Deadlock avoidance.",
        ],
        start=1,
    ):
        _make_pdf(p_ver, [body])
        res = ingest_file(
            p_ver,
            services.embedder,
            services.vector_store,
            services.version_store,
            logical_doc_id=doc_id,
        )
        doc_id = res["version"]["document_id"]
        v_ids.append(res["version"]["version_id"])

    # 3 independent PDFs
    p_a = docs_dir / "guide_a.pdf"
    p_b = docs_dir / "guide_b.pdf"
    p_c = docs_dir / "guide_c.pdf"
    _make_pdf(p_a, ["IPC pipes are unidirectional byte streams."])
    _make_pdf(p_b, ["IPC pipes can be bidirectional on some BSD systems."])
    _make_pdf(p_c, ["Virtual memory uses page tables for address translation."])

    ra = ingest_file(p_a, services.embedder, services.vector_store, services.version_store)
    rb = ingest_file(p_b, services.embedder, services.vector_store, services.version_store)
    rc = ingest_file(p_c, services.embedder, services.vector_store, services.version_store)

    # CSV + PDF numerical claim
    p_csv = docs_dir / "employee_data.csv"
    p_csv.write_text("id,name,salary\n1,Alice,50000\n2,Bob,64000\n", encoding="utf-8")
    rcsv = ingest_file(p_csv, services.embedder, services.vector_store, services.version_store, services.dataset_store)
    p_claim = docs_dir / "report.pdf"
    _make_pdf(p_claim, ["The executive summary reports an average salary of 57000."])
    rclaim = ingest_file(p_claim, services.embedder, services.vector_store, services.version_store)

    analyzer = StructuredAnalyzer(
        dataset_store=services.dataset_store,
        version_store=services.version_store,
        sql_generator=lambda q, d: f'SELECT AVG("salary") AS avg_salary FROM "{d[0]["table_name"]}"',
    )
    comparator = MultiSourceComparator(
        retriever=services.retriever,
        version_store=services.version_store,
        dataset_store=services.dataset_store,
        analyzer=analyzer,
        max_sources=4,
    )

    # 1. Test 4 PDF versions comparison + deterministic diffs
    cmp_4 = comparator.compare(
        "What changed across all 4 versions of syllabus?",
        [{"document_id": doc_id, "version_id": vid} for vid in v_ids],
    )
    assert cmp_4["status"] == "ok"
    assert len(cmp_4["per_source_evidence"]) == 4
    assert len(cmp_4["deterministic_diffs"]) == 3
    assert any("Round Robin" in ln for ln in cmp_4["deterministic_diffs"][0]["added_lines"])

    # 2. Test truncation disclosure when > max_sources (5 passed, max=4)
    cmp_trunc = comparator.compare(
        "Compare all",
        [{"document_id": doc_id, "version_id": vid} for vid in v_ids]
        + [{"document_id": ra["version"]["document_id"], "version_id": ra["version"]["version_id"]}],
    )
    assert cmp_trunc["truncation_notice"] is not None
    assert "limited to 4" in cmp_trunc["truncation_notice"]

    # 3. Test 3 independent PDFs: guide_c has insufficient evidence for IPC pipes
    cmp_3 = comparator.compare(
        "Compare how IPC pipes work across the guides",
        [
            {"document_id": ra["version"]["document_id"]},
            {"document_id": rb["version"]["document_id"]},
            {"document_id": rc["version"]["document_id"]},
        ],
        max_distance=0.95,
    )
    assert len(cmp_3["per_source_evidence"]) == 3
    by_name = {s["document_name"]: s for s in cmp_3["per_source_evidence"]}
    assert by_name["guide_a.pdf"]["insufficient_evidence"] is False
    assert by_name["guide_b.pdf"]["insufficient_evidence"] is False

    # 4. Test mixed-source PDF + CSV verification
    cmp_mix = comparator.compare(
        "Verify the average salary claim in report.pdf against employee_data.csv",
        [
            {"document_id": rclaim["version"]["document_id"]},
            {"document_id": rcsv["version"]["document_id"]},
        ],
        max_distance=0.95,
    )
    assert len(cmp_mix["per_source_evidence"]) == 1
    assert len(cmp_mix["structured_results"]) == 1
    assert cmp_mix["structured_results"][0]["rows"][0]["avg_salary"] == 57000.0

    # 5. Exam-prep replacement lifecycle: delete guide_a.pdf, upload guide_better.pdf, verify exclusion
    services.deletion_coordinator.soft_delete_document(ra["version"]["document_id"])
    p_better = docs_dir / "guide_better.pdf"
    _make_pdf(p_better, ["IPC pipes connect stdout of one process to stdin of another."])
    r_better = ingest_file(p_better, services.embedder, services.vector_store, services.version_store, allow_reupload=True)
    retrieved_after = services.retriever.retrieve("IPC pipes", top_k=5, max_distance=1.5)
    assert all(ch["metadata"]["version_id"] != ra["version"]["version_id"] for ch in retrieved_after)
    assert any(ch["metadata"]["version_id"] == r_better["version"]["version_id"] for ch in retrieved_after)

