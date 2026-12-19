"""
Phase 11 Automated Verification Suite — RAG Evaluation & Reliability

Run with:
    PYTHONPATH=. .venv/bin/python -m pytest tests/test_phase11_evaluation.py -v
"""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.evaluation import (
    EvaluationRunner,
    EvaluationStore,
    compute_aggregate_metrics,
    evaluate_abstention,
    evaluate_citations,
    evaluate_expected_facts,
    evaluate_faithfulness_deterministic,
    evaluate_numerical_tolerance,
    evaluate_retrieval,
    get_default_benchmarks,
    hit_rate_at_k,
    mean_reciprocal_rank,
    ndcg_at_k,
    precision_at_k,
    recall_at_k,
)


def test_retrieval_metric_formulas_and_empty_handling():
    retrieved = ["d1", "d2", "d3", "d4"]
    relevant = {"d2", "d4"}

    assert precision_at_k(retrieved, relevant, k=4) == 0.5
    assert recall_at_k(retrieved, relevant, k=4) == 1.0
    assert hit_rate_at_k(retrieved, relevant, k=1) == 0.0
    assert hit_rate_at_k(retrieved, relevant, k=2) == 1.0
    assert mean_reciprocal_rank(retrieved, relevant) == 0.5
    assert ndcg_at_k(retrieved, {"d2": 2.0, "d4": 1.0}, k=4) is not None

    # Empty retrieved list returns 0.0; missing ground truth returns None / unassessed
    assert precision_at_k([], relevant, k=4) == 0.0
    assert recall_at_k([], relevant, k=4) == 0.0
    assert mean_reciprocal_rank([], relevant) == 0.0
    unassessed = evaluate_retrieval(retrieved, [])
    assert unassessed["status"] == "unassessed"
    assert unassessed["precision_at_k"] is None


def test_answer_numeric_citation_and_abstention_checks():
    num_ok = evaluate_numerical_tolerance("Mean is 57,000 and median is 56500.", [57000, 56500])
    assert num_ok["status"] == "pass" and num_ok["score"] == 1.0

    num_partial = evaluate_numerical_tolerance("Mean is 57000.", [57000, 56500])
    assert num_partial["status"] == "partial" and num_partial["missing"] == [56500.0]

    facts_bad = evaluate_expected_facts("It says deadlocks.", ["Banker's Algorithm"], forbidden_facts=["deadlocks"])
    assert facts_bad["status"] == "fail" and "deadlocks" in facts_bad["forbidden_found"]

    # Detect fabricated CSV Page 1 and citation inside Additional AI Explanation
    cit_bad = evaluate_citations(
        [{"document_name": "clean_emp.csv", "version_number": 1, "page_number": 1}],
        expected_document_names=["clean_emp.csv"],
        answer_text=(
            "Source-Based Information\nMean is 57000.\n\n"
            "Additional AI Explanation (General AI-generated information)\n"
            "Note (Source: clean_emp.csv, Page 1)."
        ),
    )
    assert cit_bad["status"] == "fail"
    assert len(cit_bad["issues"]) >= 2

    # Abstention classification
    assert evaluate_abstention("The requested source could not be found.", [], expect_abstention=True)["classification"] == "correct_abstention"
    assert evaluate_abstention("Here is your answer.", [{"document_name": "a.pdf"}], expect_abstention=True)["classification"] == "missed_abstention"
    assert evaluate_abstention("The requested source could not be found.", [], expect_abstention=False)["classification"] == "unnecessary_refusal"

    # Faithfulness flags unsupported numbers
    faith = evaluate_faithfulness_deterministic(
        "Source-Based Information\nAverage is 99999.",
        ["Average salary is 57000."],
    )
    assert faith["status"] == "partial"
    assert "99999" in faith["unsupported_numbers"]


def test_default_benchmark_suite_has_50_plus_diverse_cases():
    cases = get_default_benchmarks()
    assert len(cases) >= 50
    modes = {c["assistant_mode"] for c in cases}
    assert modes == {"document", "learning", "compare", "historical", "data_analysis"}
    cats = {c["category"] for c in cases}
    assert {"retrieval", "temporal", "multi_source", "mixed_source", "structured_sql", "abstention", "quality_warnings", "security"} <= cats
    ids = [c["case_id"] for c in cases]
    assert len(ids) == len(set(ids))


def test_evaluation_store_lifecycle_cancel_and_regression(tmp_path: Path):
    store = EvaluationStore(tmp_path / "eval.db")
    imported = store.import_cases([
        {"case_id": "c1", "category": "retrieval", "assistant_mode": "document", "question": "Q1?", "expected_facts": ["alpha"]},
        {"case_id": "c2", "category": "structured_sql", "assistant_mode": "data_analysis", "question": "Q2?", "expected_numbers": [57000]},
        {"case_id": "c3", "category": "abstention", "assistant_mode": "document", "question": "", "expect_abstention": True},  # invalid
    ])
    assert imported["imported"] == 2
    assert len(imported["errors"]) == 1

    # Baseline run: both pass
    runner = EvaluationRunner(store)
    base = runner.run_suite(
        store.list_cases(),
        lambda c: (
            {"answer": "alpha", "sources": [{"document_name": "a.pdf", "page_number": 1}]}
            if c["case_id"] == "c1"
            else {"answer": "Mean is 57000", "sources": [{"document_name": "e.csv", "page_number": "Dataset"}]}
        ),
        label="baseline",
        benchmark_set_version="v1",
        model_name="m1",
    )
    assert base["status"] == "completed"
    assert base["summary"]["micro_pass_rate"] == 1.0

    # Candidate run: c2 fails => regression detected!
    cand = runner.run_suite(
        store.list_cases(),
        lambda c: (
            {"answer": "alpha", "sources": [{"document_name": "a.pdf", "page_number": 1}]}
            if c["case_id"] == "c1"
            else {"answer": "Mean is 99999", "sources": [{"document_name": "e.csv", "page_number": "Dataset"}]}
        ),
        label="candidate",
        benchmark_set_version="v1",
        model_name="m1",
    )
    cmp_res = store.compare_runs(base["run_id"], cand["run_id"])
    assert cmp_res["directly_comparable"] is True
    assert cmp_res["regression_detected"] is True
    assert cmp_res["newly_failing"] == ["c2"]

    # Cancel lifecycle
    r_run = store.create_run(label="to-cancel", total_cases=2)
    assert store.cancel_run(r_run["run_id"]) is True
    assert store.get_run_detail(r_run["run_id"])["status"] == "cancelled"

    # Toggle & delete
    assert store.set_case_enabled("c1", False) is True
    assert store.get_case("c1")["enabled"] is False
    assert store.delete_case("c1") is True
    assert store.get_case("c1") is None


def test_evaluation_api_endpoints(tmp_path: Path):
    store = EvaluationStore(tmp_path / "eval_api.db")
    services = RAGServices.__new__(RAGServices)
    services.eval_store = store

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        client = TestClient(app)
        seed = client.post("/evaluation/benchmarks/seed")
        assert seed.status_code == 200
        assert seed.json()["seeded"] >= 50

        listed = client.get("/evaluation/benchmarks?category=structured_sql").json()
        assert listed["total_cases"] == 10

        exp = client.get("/evaluation/benchmarks/export").json()
        assert len(exp["cases"]) >= 50

        bad_import = client.post("/evaluation/benchmarks/import", json={"cases": "not-a-list"})
        assert bad_import.status_code == 400

        assert client.get("/evaluation/runs").status_code == 200
        assert client.get("/evaluation/runs/nonexistent").status_code == 404
    finally:
        app.dependency_overrides.clear()
