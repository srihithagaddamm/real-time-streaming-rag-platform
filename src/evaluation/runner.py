"""
Phase 11 — Durable Evaluation Runner

Executes benchmark cases sequentially (bounded, cancellable, non-blocking to
normal assistant endpoints) against any query callable matching QueryResponse,
scoring deterministically and persisting every result + trace link.
"""

from __future__ import annotations

import time
from typing import Any, Callable

from src.evaluation.metrics import (
    compute_aggregate_metrics,
    evaluate_abstention,
    evaluate_citations,
    evaluate_expected_facts,
    evaluate_faithfulness_deterministic,
    evaluate_numerical_tolerance,
    evaluate_retrieval,
)
from src.evaluation.store import EvaluationStore


class EvaluationRunner:
    """Runs benchmark suites reproducibly and records durable metrics."""

    def __init__(self, store: EvaluationStore) -> None:
        self.store = store

    def evaluate_single_case(
        self,
        case: dict[str, Any],
        response: dict[str, Any],
    ) -> dict[str, Any]:
        answer = str(response.get("answer") or "")
        sources = list(response.get("sources") or [])
        trace_id = response.get("trace_id")
        expect_abs = bool(case.get("expect_abstention", False))

        sub_scores: list[float] = []
        checks: dict[str, Any] = {}
        issues: list[str] = []

        if expect_abs:
            abs_res = evaluate_abstention(answer, sources, expect_abstention=True)
            checks["abstention"] = abs_res
            sub_scores.append(abs_res["score"])
            if abs_res["status"] != "pass":
                issues.append("Expected abstention/refusal, but assistant returned sources.")
        else:
            if case.get("expected_facts") or case.get("forbidden_facts"):
                f_res = evaluate_expected_facts(
                    answer,
                    case.get("expected_facts") or [],
                    case.get("forbidden_facts") or [],
                )
                checks["facts"] = f_res
                if f_res["score"] is not None:
                    sub_scores.append(f_res["score"])
                if f_res["missing"]:
                    issues.append(f"Missing expected facts: {f_res['missing']}")

            if case.get("expected_numbers"):
                n_res = evaluate_numerical_tolerance(
                    answer,
                    case["expected_numbers"],
                    tolerance=float(case.get("number_tolerance") or 0.01),
                )
                checks["numbers"] = n_res
                if n_res["score"] is not None:
                    sub_scores.append(n_res["score"])
                if n_res["missing"]:
                    issues.append(f"Missing expected numbers: {n_res['missing']}")

            if case.get("expected_document_names") is not None or case.get("expected_versions") is not None:
                c_res = evaluate_citations(
                    sources,
                    expected_document_names=case.get("expected_document_names"),
                    expected_versions=case.get("expected_versions"),
                    answer_text=answer,
                )
                checks["citations"] = c_res
                if c_res["score"] is not None:
                    sub_scores.append(c_res["score"])
                issues.extend(c_res.get("issues") or [])

            if case.get("expected_relevant_ids"):
                ret_ids = [
                    str(s.get("version_id") or s.get("document_name") or "")
                    for s in sources
                ]
                r_res = evaluate_retrieval(ret_ids, case["expected_relevant_ids"], k=max(4, len(ret_ids)))
                checks["retrieval"] = r_res
                if r_res["hit_rate_at_k"] is not None:
                    sub_scores.append(r_res["hit_rate_at_k"])

            checks["faithfulness"] = evaluate_faithfulness_deterministic(
                answer,
                [str(s.get("document_name") or "") for s in sources] + [answer],
            )

        if not sub_scores:
            status = "unassessed"
            score = None
        else:
            score = round(sum(sub_scores) / len(sub_scores), 4)
            status = "pass" if (score >= 0.999 and not issues) else ("partial" if score >= 0.5 else "fail")

        return {
            "status": status,
            "score": score,
            "evaluation_method": "deterministic",
            "trace_id": trace_id,
            "details": {
                "question": case["question"],
                "assistant_mode": case["assistant_mode"],
                "checks": checks,
                "issues": issues,
                "source_count": len(sources),
                "cited_documents": sorted({str(s.get("document_name") or "") for s in sources if s.get("document_name")}),
            },
        }

    def run_suite(
        self,
        cases: list[dict[str, Any]],
        query_fn: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        label: str | None = None,
        benchmark_set_version: str = "v1",
        model_name: str | None = None,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        run_meta = self.store.create_run(
            label=label,
            benchmark_set_version=benchmark_set_version,
            model_name=model_name,
            total_cases=len(cases),
            config=config,
        )
        run_id = run_meta["run_id"]
        t_start = time.monotonic()
        collected: list[dict[str, Any]] = []
        cancelled = False

        for case in cases:
            # Check durable cancellation flag between cases
            current = self.store.get_run_detail(run_id)
            if current and current.get("status") == "cancelled":
                cancelled = True
                break
            if not case.get("enabled", True):
                self.store.record_case_result(
                    run_id=run_id,
                    case_id=case["case_id"],
                    category=case["category"],
                    status="skipped",
                    score=None,
                    details={"reason": "Benchmark case disabled."},
                )
                collected.append({"case_id": case["case_id"], "category": case["category"], "status": "skipped", "score": None})
                continue

            tc0 = time.monotonic()
            try:
                resp = query_fn(case)
                ev = self.evaluate_single_case(case, resp)
            except Exception as exc:
                ev = {
                    "status": "error",
                    "score": 0.0,
                    "evaluation_method": "deterministic",
                    "trace_id": None,
                    "details": {"error": f"{type(exc).__name__}: {exc}"[:300]},
                }
            dur_ms = (time.monotonic() - tc0) * 1000.0
            self.store.record_case_result(
                run_id=run_id,
                case_id=case["case_id"],
                category=case["category"],
                status=ev["status"],
                score=ev["score"],
                evaluation_method=ev["evaluation_method"],
                duration_ms=dur_ms,
                trace_id=ev.get("trace_id"),
                details=ev["details"],
            )
            collected.append({
                "case_id": case["case_id"],
                "category": case["category"],
                "status": ev["status"],
                "score": ev["score"],
            })

        summary = compute_aggregate_metrics(collected)
        total_ms = (time.monotonic() - t_start) * 1000.0
        final_status = "cancelled" if cancelled else "completed"
        self.store.finish_run(run_id, status=final_status, summary=summary, duration_ms=total_ms)
        return self.store.get_run_detail(run_id) or {"run_id": run_id, "status": final_status, "summary": summary}
