"""Phase 11 — RAG Evaluation, Regression Detection, and Reliability."""

from src.evaluation.benchmarks import get_default_benchmarks
from src.evaluation.metrics import (
    compute_aggregate_metrics,
    evaluate_abstention,
    evaluate_citations,
    evaluate_expected_facts,
    evaluate_faithfulness_deterministic,
    evaluate_numerical_tolerance,
    evaluate_retrieval,
    hit_rate_at_k,
    mean_reciprocal_rank,
    ndcg_at_k,
    precision_at_k,
    recall_at_k,
)
from src.evaluation.runner import EvaluationRunner
from src.evaluation.store import EvaluationStore, validate_benchmark_case

__all__ = [
    "EvaluationRunner",
    "EvaluationStore",
    "compute_aggregate_metrics",
    "evaluate_abstention",
    "evaluate_citations",
    "evaluate_expected_facts",
    "evaluate_faithfulness_deterministic",
    "evaluate_numerical_tolerance",
    "evaluate_retrieval",
    "get_default_benchmarks",
    "hit_rate_at_k",
    "mean_reciprocal_rank",
    "ndcg_at_k",
    "precision_at_k",
    "recall_at_k",
    "validate_benchmark_case",
]
