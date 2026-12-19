"""
Question-Specific Quality Impact Resolver (Phase 9 Stabilization - Issue 6)

Distinguishes dataset-wide quality health from question-specific material risks.
Filters, deduplicates, and formats quality/anomaly/drift warnings based ONLY on:
  - The exact resolved version_ids used to answer the question
  - The user's analytical intent and target columns (not arbitrary contextual columns)
  - Whether the issue materially affects the requested result
"""

import re
from typing import Any

_TYPE_LABELS = {
    "quality_issue": "Quality Issue",
    "anomaly": "Statistical Anomaly",
    "schema_drift": "Schema Drift",
    "policy_quarantine": "Quarantine Notice",
}


def _infer_question_columns(question: str, columns_used: list[str] | None) -> set[str]:
    q_tokens = set(re.findall(r"[a-z0-9_]+", (question or "").lower()))
    cols = set(c.lower() for c in (columns_used or []))
    # Prefer columns explicitly relevant to the question
    matched = {c for c in cols if c in q_tokens}
    if matched:
        return matched
    # Otherwise infer common analytical targets from question text
    inferred: set[str] = set()
    if re.search(r"\b(salary|salaries|pay|compensation|income|earn|median|mean|outlier)\b", question or "", re.IGNORECASE):
        inferred.add("salary")
    if re.search(r"\b(city|cities|location|live|lives)\b", question or "", re.IGNORECASE):
        inferred.add("city")
    if re.search(r"\b(age|older|younger)\b", question or "", re.IGNORECASE):
        inferred.add("age")
    if re.search(r"\b(joined|date|year|hired)\b", question or "", re.IGNORECASE):
        inferred.add("joined")
    return inferred or cols


def resolve_question_quality_warnings(
    *,
    question: str,
    version_ids: list[str],
    quality_reports: list[dict[str, Any]],
    anomalies: list[dict[str, Any]],
    drift_reports: list[dict[str, Any]],
    version_numbers: dict[str, int | None] | None = None,
    columns_used: list[str] | None = None,
    is_direct_lookup: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """
    Return deduplicated, question-relevant quality warnings and metadata
    derived strictly from `version_ids`.
    """
    unique_vids = list(dict.fromkeys(v for v in version_ids if v))
    if not unique_vids:
        return [], None

    target_cols = _infer_question_columns(question, columns_used)
    ver_num_map = version_numbers or {}
    warnings: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str, str]] = set()
    min_score: float | None = None

    def _ver_tag(vid: str) -> str:
        vn = ver_num_map.get(vid)
        return f"v{vn}" if vn is not None else vid

    for rep in quality_reports:
        if rep["version_id"] not in unique_vids:
            continue
        if rep["overall_score"] is not None:
            sc = float(rep["overall_score"])
            min_score = sc if min_score is None else min(min_score, sc)

        for issue in rep.get("issues", []):
            col = (issue.get("column") or "").lower()
            if col and target_cols and col not in target_cols:
                continue
            key = (rep["version_id"], rep.get("sheet_name") or "", col, "quality_issue")
            if key in seen_keys:
                continue
            seen_keys.add(key)
            warnings.append(
                {
                    "type": "quality_issue",
                    "label": _TYPE_LABELS["quality_issue"],
                    "severity": issue.get("severity", "warning"),
                    "file_name": rep["file_name"],
                    "sheet_name": rep.get("sheet_name"),
                    "version_id": rep["version_id"],
                    "version_tag": _ver_tag(rep["version_id"]),
                    "column": issue.get("column"),
                    "quality_score": rep["overall_score"],
                    "quality_status": rep["status"],
                    "message": f"{rep['file_name']} ({_ver_tag(rep['version_id'])}): {issue['message']}",
                    "technical_details": {
                        "dimension": issue.get("dimension"),
                        "count": issue.get("count"),
                        "safe_record_ids": issue.get("safe_record_ids", []),
                    },
                }
            )

    for an in anomalies:
        if an["version_id"] not in unique_vids:
            continue
        col = (an.get("column_name") or "").lower()
        if is_direct_lookup and an.get("anomaly_type") in {
            "aggregate_shift",
            "null_rate_spike",
            "row_count_shift",
            "distribution_shift",
        }:
            continue
        # Direct lookup of a specific city shouldn't show unrelated salary outlier warnings
        if is_direct_lookup and col and target_cols and col not in target_cols:
            continue
        if col and target_cols and col not in target_cols:
            continue
        key = (an["version_id"], an.get("sheet_name") or "", col, "anomaly")
        if key in seen_keys:
            continue
        seen_keys.add(key)
        det = an.get("details", {})
        warnings.append(
            {
                "type": "anomaly",
                "label": _TYPE_LABELS["anomaly"],
                "severity": an.get("severity", "warning"),
                "file_name": an["file_name"],
                "sheet_name": an.get("sheet_name"),
                "version_id": an["version_id"],
                "version_tag": _ver_tag(an["version_id"]),
                "column": an.get("column_name"),
                "message": f"{an['file_name']} ({_ver_tag(an['version_id'])}): {det.get('explanation', an['anomaly_type'])}",
                "technical_details": {
                    "method": an.get("method"),
                    "observed_values": det.get("observed_values"),
                    "expected_range": det.get("expected_range"),
                    "threshold": det.get("threshold"),
                    "safe_record_ids": det.get("safe_record_ids", []),
                },
            }
        )

    for dr in drift_reports:
        if dr["to_version_id"] not in unique_vids:
            continue
        if dr.get("severity") not in {"warning", "critical"} and not dr.get("is_breaking"):
            continue
        key = (dr["to_version_id"], dr.get("sheet_name") or "", "", "schema_drift")
        if key in seen_keys:
            continue
        seen_keys.add(key)
        warnings.append(
            {
                "type": "schema_drift",
                "label": _TYPE_LABELS["schema_drift"],
                "severity": dr["severity"],
                "file_name": dr["file_name"],
                "sheet_name": dr.get("sheet_name"),
                "version_id": dr["to_version_id"],
                "version_tag": _ver_tag(dr["to_version_id"]),
                "message": f"{dr['file_name']} ({_ver_tag(dr['to_version_id'])}): Schema drift ({dr['severity']}) affecting {', '.join(dr.get('affected_fields', [])) or 'schema'}.",
                "technical_details": {
                    "from_version_id": dr.get("from_version_id"),
                    "is_breaking": dr.get("is_breaking"),
                    "changes": dr.get("changes", []),
                },
            }
        )

    metadata = {
        "versions_checked": unique_vids,
        "assessed_versions": len({r["version_id"] for r in quality_reports if r["version_id"] in unique_vids}),
        "lowest_score": min_score,
        "warning_count": len(warnings),
    }
    return warnings[:10], metadata
