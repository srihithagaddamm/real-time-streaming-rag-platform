"""
Phase 11 — Transparent, Deterministic RAG & Analytics Evaluation Metrics

All formulas handle empty results and missing ground-truth labels explicitly
(returning None / 'unassessed' rather than fabricating 100% scores).
"""

from __future__ import annotations

import math
import re
from typing import Any


def normalize_text(text: str | None) -> str:
    return re.sub(r"\s+", " ", (text or "").strip().lower())


# ---------------------------------------------------------------------------
# 1. Retrieval Metrics (document / version / chunk level)
# ---------------------------------------------------------------------------

def precision_at_k(retrieved: list[str], relevant: set[str], k: int | None = None) -> float | None:
    if not relevant:
        return None
    if k is not None:
        retrieved = retrieved[:k]
    if not retrieved:
        return 0.0
    hits = sum(1 for item in retrieved if item in relevant)
    return round(hits / len(retrieved), 4)


def recall_at_k(retrieved: list[str], relevant: set[str], k: int | None = None) -> float | None:
    if not relevant:
        return None
    if k is not None:
        retrieved = retrieved[:k]
    if not retrieved:
        return 0.0
    hits = len({item for item in retrieved if item in relevant})
    return round(hits / len(relevant), 4)


def hit_rate_at_k(retrieved: list[str], relevant: set[str], k: int | None = None) -> float | None:
    if not relevant:
        return None
    if k is not None:
        retrieved = retrieved[:k]
    return 1.0 if any(item in relevant for item in retrieved) else 0.0


def mean_reciprocal_rank(retrieved: list[str], relevant: set[str]) -> float | None:
    if not relevant:
        return None
    for rank, item in enumerate(retrieved, start=1):
        if item in relevant:
            return round(1.0 / rank, 4)
    return 0.0


def ndcg_at_k(retrieved: list[str], relevance_grades: dict[str, float], k: int | None = None) -> float | None:
    if not relevance_grades:
        return None
    if k is not None:
        retrieved = retrieved[:k]
    dcg = 0.0
    for idx, item in enumerate(retrieved, start=1):
        rel = float(relevance_grades.get(item, 0.0))
        if rel > 0:
            dcg += (2.0 ** rel - 1.0) / math.log2(idx + 1)
    ideal_rels = sorted((float(v) for v in relevance_grades.values() if v > 0), reverse=True)
    if k is not None:
        ideal_rels = ideal_rels[:k]
    idcg = sum((2.0 ** r - 1.0) / math.log2(idx + 1) for idx, r in enumerate(ideal_rels, start=1))
    if idcg == 0.0:
        return None
    return round(dcg / idcg, 4)


def evaluate_retrieval(
    retrieved_ids: list[str],
    relevant_ids: list[str] | set[str],
    *,
    k: int = 4,
    relevance_grades: dict[str, float] | None = None,
) -> dict[str, Any]:
    rel_set = set(relevant_ids or [])
    if not rel_set:
        return {
            "status": "unassessed",
            "reason": "No ground-truth relevance labels provided.",
            "k": k,
            "precision_at_k": None,
            "recall_at_k": None,
            "hit_rate_at_k": None,
            "mrr": None,
            "ndcg_at_k": None,
        }
    grades = relevance_grades or {r: 1.0 for r in rel_set}
    return {
        "status": "evaluated",
        "k": k,
        "precision_at_k": precision_at_k(retrieved_ids, rel_set, k),
        "recall_at_k": recall_at_k(retrieved_ids, rel_set, k),
        "hit_rate_at_k": hit_rate_at_k(retrieved_ids, rel_set, k),
        "mrr": mean_reciprocal_rank(retrieved_ids, rel_set),
        "ndcg_at_k": ndcg_at_k(retrieved_ids, grades, k),
    }


# ---------------------------------------------------------------------------
# 2. Answer Correctness & Section Separation
# ---------------------------------------------------------------------------

def split_answer_sections(answer: str) -> tuple[str, str]:
    """Split mandatory Source-Based Information & Additional AI Explanation sections."""
    text = answer or ""
    m = re.search(
        r"(?im)^\s*Additional AI Explanation(?:\s*\([^)]*\))?\s*:?\s*$",
        text,
    )
    if not m:
        return text.strip(), ""
    return text[: m.start()].strip(), text[m.end() :].strip()


def evaluate_numerical_tolerance(
    answer_text: str,
    expected_numbers: list[float | int],
    *,
    tolerance: float = 0.01,
) -> dict[str, Any]:
    """Verify every expected numeric value appears in text within `tolerance`."""
    if not expected_numbers:
        return {"status": "unassessed", "matched": [], "missing": [], "score": None}

    raw_nums = re.findall(r"-?\d+(?:,\d{3})*(?:\.\d+)?", answer_text or "")
    parsed: list[float] = []
    for rn in raw_nums:
        try:
            parsed.append(float(rn.replace(",", "")))
        except ValueError:
            pass

    matched: list[float] = []
    missing: list[float] = []
    for exp in expected_numbers:
        exp_f = float(exp)
        if any(abs(val - exp_f) <= tolerance for val in parsed):
            matched.append(exp_f)
        else:
            missing.append(exp_f)

    score = round(len(matched) / len(expected_numbers), 4)
    return {
        "status": "pass" if not missing else ("partial" if matched else "fail"),
        "matched": matched,
        "missing": missing,
        "tolerance": tolerance,
        "score": score,
    }


def evaluate_expected_facts(
    answer_text: str,
    expected_facts: list[str],
    forbidden_facts: list[str] | None = None,
) -> dict[str, Any]:
    if not expected_facts and not forbidden_facts:
        return {"status": "unassessed", "matched": [], "missing": [], "forbidden_found": [], "score": None}
    norm = normalize_text(answer_text)
    matched = [f for f in expected_facts if normalize_text(f) in norm]
    missing = [f for f in expected_facts if normalize_text(f) not in norm]
    forbidden_found = [f for f in (forbidden_facts or []) if normalize_text(f) in norm]

    if not expected_facts:
        score = 1.0 if not forbidden_found else 0.0
    else:
        base = len(matched) / len(expected_facts)
        penalty = 0.5 * len(forbidden_found)
        score = round(max(0.0, base - penalty), 4)

    passed = not missing and not forbidden_found
    return {
        "status": "pass" if passed else ("partial" if score > 0 else "fail"),
        "matched": matched,
        "missing": missing,
        "forbidden_found": forbidden_found,
        "score": score,
    }


# ---------------------------------------------------------------------------
# 3. Citation Evaluation (Exact identity, version, page/dataset, no Page 1 CSV)
# ---------------------------------------------------------------------------

def evaluate_citations(
    actual_sources: list[dict[str, Any]],
    *,
    expected_document_names: list[str] | None = None,
    expected_versions: list[int] | None = None,
    answer_text: str = "",
) -> dict[str, Any]:
    issues: list[str] = []
    structured_exts = (".csv", ".xlsx", ".json")

    for src in actual_sources:
        name = str(src.get("document_name") or "")
        pg = str(src.get("page_number") or "")
        if name.lower().endswith(structured_exts) and pg.strip().isdigit():
            issues.append(f"Structured dataset '{name}' incorrectly cited as Page {pg}.")

    # Check fabricated Page 1 mentions inside text for structured files
    for src in actual_sources:
        name = str(src.get("document_name") or "")
        if name.lower().endswith(structured_exts):
            if re.search(rf"{re.escape(name)}[^)\n]{{0,30}}Page\s+\d+", answer_text, re.IGNORECASE):
                issues.append(f"Answer text cites a PDF page number for structured file '{name}'.")

    actual_names = {str(s.get("document_name") or "") for s in actual_sources if s.get("document_name")}
    actual_vers = {int(s["version_number"]) for s in actual_sources if s.get("version_number") is not None}

    if expected_document_names is not None:
        exp_set = set(expected_document_names)
        missing_docs = sorted(exp_set - actual_names)
        extra_docs = sorted(actual_names - exp_set)
        if missing_docs:
            issues.append(f"Missing expected citation(s): {missing_docs}")
        if extra_docs:
            issues.append(f"Unexpected/unrelated citation(s): {extra_docs}")

    if expected_versions is not None:
        exp_v = {int(v) for v in expected_versions}
        missing_v = sorted(exp_v - actual_vers)
        if missing_v:
            issues.append(f"Missing expected version(s): {missing_v}")

    # Check Additional AI Explanation does not contain (Source: ...) citations
    _, ai_expl = split_answer_sections(answer_text)
    if re.search(r"\(Source:\s*[^)]+\)", ai_expl):
        issues.append("Additional AI Explanation contains a (Source: ...) citation tag.")

    if expected_document_names is None and expected_versions is None and not actual_sources:
        return {"status": "unassessed", "score": None, "issues": issues}

    score = 1.0 if not issues else max(0.0, round(1.0 - 0.25 * len(issues), 4))
    return {
        "status": "pass" if not issues else "fail",
        "score": score,
        "issues": issues,
        "actual_document_names": sorted(actual_names),
        "actual_versions": sorted(actual_vers),
    }


# ---------------------------------------------------------------------------
# 4. Faithfulness / Claim-Support Heuristic (clearly labeled deterministic)
# ---------------------------------------------------------------------------

def evaluate_faithfulness_deterministic(
    answer_text: str,
    evidence_texts: list[str],
) -> dict[str, Any]:
    """
    Check numeric & key-claim alignment between 'Source-Based Information'
    and actual retrieved evidence strings. Distinguishes unsupported claims
    from proven contradictions; never claims perfection.
    """
    src_part, _ = split_answer_sections(answer_text)
    if not evidence_texts:
        return {
            "status": "unassessed",
            "evaluation_method": "deterministic",
            "score": None,
            "note": "No retrieved evidence supplied for grounding check.",
            "unsupported_numbers": [],
        }

    ev_blob = " ".join(evidence_texts)
    ev_nums = {
        float(rn.replace(",", ""))
        for rn in re.findall(r"-?\d+(?:,\d{3})*(?:\.\d+)?", ev_blob)
    }
    ans_nums_raw = re.findall(r"-?\d+(?:,\d{3})*(?:\.\d+)?", src_part)
    unsupported: list[str] = []
    for rn in ans_nums_raw:
        val = float(rn.replace(",", ""))
        # Ignore tiny structural indices (0, 1, 2, 3, 4) like v1, Page 1
        if abs(val) < 10 and "." not in rn:
            continue
        if not any(abs(val - ev) <= 0.01 for ev in ev_nums):
            unsupported.append(rn)

    unsupported = list(dict.fromkeys(unsupported))
    score = 1.0 if not unsupported else max(0.0, round(1.0 - 0.25 * len(unsupported), 4))
    return {
        "status": "pass" if not unsupported else "partial",
        "evaluation_method": "deterministic",
        "score": score,
        "unsupported_numbers": unsupported,
        "note": "Deterministic number-grounding heuristic; does not guarantee absence of all subtle semantic hallucinations.",
    }


# ---------------------------------------------------------------------------
# 5. Abstention & Uncertainty Evaluation
# ---------------------------------------------------------------------------

_ABSTENTION_CUES_RE = re.compile(
    r"\b(could not be found|unavailable|not enough information|no matching|no sql query was executed|"
    r"no destructive sql|does not exist|absent from|cannot be compared|ambiguous|multiple .* could match)\b",
    re.IGNORECASE,
)


def evaluate_abstention(
    answer_text: str,
    actual_sources: list[dict[str, Any]],
    *,
    expect_abstention: bool,
) -> dict[str, Any]:
    abstained = bool(_ABSTENTION_CUES_RE.search(answer_text or "")) or len(actual_sources) == 0
    if expect_abstention:
        return {
            "classification": "correct_abstention" if abstained else "missed_abstention",
            "status": "pass" if abstained else "fail",
            "score": 1.0 if abstained else 0.0,
        }
    return {
        "classification": "unnecessary_refusal" if abstained else "answered",
        "status": "fail" if abstained else "pass",
        "score": 0.0 if abstained else 1.0,
    }


# ---------------------------------------------------------------------------
# 6. Aggregate Rollup (Macro & Micro, NEVER inventing 100% for missing data)
# ---------------------------------------------------------------------------

def compute_aggregate_metrics(case_results: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(case_results)
    evaluated = [r for r in case_results if r.get("status") != "skipped"]
    skipped = total - len(evaluated)
    passed = sum(1 for r in evaluated if r.get("status") == "pass")
    failed = sum(1 for r in evaluated if r.get("status") == "fail")
    partial = sum(1 for r in evaluated if r.get("status") == "partial")
    errors = sum(1 for r in evaluated if r.get("status") == "error")

    def _avg(vals: list[float]) -> float | None:
        return round(sum(vals) / len(vals), 4) if vals else None

    by_category: dict[str, dict[str, Any]] = {}
    for r in evaluated:
        cat = r.get("category") or "general"
        entry = by_category.setdefault(cat, {"total": 0, "pass": 0, "fail": 0, "partial": 0, "error": 0, "scores": []})
        entry["total"] += 1
        st = r.get("status", "fail")
        if st in entry:
            entry[st] += 1
        if r.get("score") is not None:
            entry["scores"].append(float(r["score"]))

    cat_summary = {
        cat: {
            "total": d["total"],
            "pass": d["pass"],
            "fail": d["fail"],
            "partial": d["partial"],
            "error": d["error"],
            "pass_rate": round(d["pass"] / d["total"], 4) if d["total"] else None,
            "mean_score": _avg(d["scores"]),
        }
        for cat, d in sorted(by_category.items())
    }

    all_scores = [float(r["score"]) for r in evaluated if r.get("score") is not None]
    macro_scores = [c["mean_score"] for c in cat_summary.values() if c["mean_score"] is not None]

    return {
        "total_cases": total,
        "evaluated_count": len(evaluated),
        "skipped_count": skipped,
        "passed_count": passed,
        "failed_count": failed,
        "partial_count": partial,
        "error_count": errors,
        "micro_pass_rate": round(passed / len(evaluated), 4) if evaluated else None,
        "micro_mean_score": _avg(all_scores),
        "macro_mean_score": _avg(macro_scores),
        "by_category": cat_summary,
        "methodology_note": (
            "All scores are deterministic unless explicitly tagged model_judged. "
            "Missing/unassessed dimensions are excluded from denominators rather than assigned 100%."
        ),
    }
