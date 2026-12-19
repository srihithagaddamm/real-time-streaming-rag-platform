"""
Structured Query Intent Resolver, Conversational State Tracker, and
Deterministic Statistical Helpers (Phases 1–9 Stabilization)

Provides:
  - Destructive SQL request detection (before query generation)
  - Conceptual / non-analytical question detection in Data Analysis Mode
  - Explicit version extraction & version-availability verification
  - Missing-column pre-check (e.g. phone number when absent from schema)
  - Structured conversational entity & pronoun resolution (he/his/that city/there)
  - Read-only SQLite deterministic median & outlier-excluded statistics
"""

import re
import sqlite3
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.structured.dataset_store import DatasetStore

_DESTRUCTIVE_INTENT_RE = re.compile(
    r"\b(delete|drop|truncate|wipe|erase|destroy|alter|update|insert\s+into)\b"
    r".*\b(dataset|table|database|records|rows|salaries|all\s+data|employee\s+data|using\s+sql)\b",
    re.IGNORECASE,
)

_NON_ANALYTICAL_CUES_RE = re.compile(
    r"\b(explain|how\s+does\s+.*\s+work|what\s+is\s+(?:an?\s+)?ipc|"
    r"inter[- ]?process|ipc\b|pipes?\b|shared\s+memory|message\s+passing|message\s+queues?|"
    r"semaphores?|mutex(?:es)?|deadlock|banker'?s?\s+algorithm|"
    r"set\s+\d+\s+q\d+|operating\s+system|virtual\s+memory|analogy|real[- ]?world\s+example)\b",
    re.IGNORECASE,
)

_TOPIC_SWITCH_RE = re.compile(
    r"\b(other\s+dataset|new\s+topic|clear\s+context|forget\s+previous|switch\s+to)\b",
    re.IGNORECASE,
)

_COMPARISON_FOLLOWUP_RE = re.compile(
    r"\b(both\s+datasets?|these\s+(?:two\s+)?datasets?|those\s+(?:two\s+)?datasets?|"
    r"between\s+them|of\s+both|compare\s+their|their\s+(?:average|mean|median|total|salaries|values|quality|anomalies|missing)|"
    r"the\s+previous\s+comparison|which\s+dataset|which\s+one\s+has\s+more|"
    r"show\s+the\s+differences|have\s+changed|changed\s+between)\b",
    re.IGNORECASE,
)

_FIRST_DATASET_RE = re.compile(
    r"\b(?:only\s+)?(?:the\s+)?first\s+dataset(?:\s+only)?\b",
    re.IGNORECASE,
)
_SECOND_DATASET_RE = re.compile(
    r"\b(?:only\s+)?(?:the\s+)?second\s+dataset(?:\s+only)?\b",
    re.IGNORECASE,
)

_COMPARATIVE_QUALITY_RE = re.compile(
    r"\b(missing\s+(?:values?|city|cities|data|fields?|nulls?)|null\s+(?:values?|rates?|counts?)|"
    r"anomal(?:y|ies)|outliers?|quality\s+(?:score|report|issues?|comparison)|schema\s+drift)\b",
    re.IGNORECASE,
)

_PRONOUN_PERSON_RE = re.compile(r"\b(he|him|his|she|her|hers|that\s+employee|this\s+employee)\b", re.IGNORECASE)
_PRONOUN_CITY_RE = re.compile(r"\b(that\s+city|there|the\s+same\s+city)\b", re.IGNORECASE)

_ABSENT_FIELD_HINTS: dict[str, tuple[str, ...]] = {
    "phone number": ("phone_number", "phone", "mobile", "telephone", "contact_number"),
    "home address": ("address", "street", "home_address"),
    "ssn": ("ssn", "social_security"),
    "manager": ("manager", "manager_id", "supervisor"),
    "bonus": ("bonus", "incentive"),
}

_STOP_PROPER_NOUNS = {
    "Source", "Based", "Information", "Additional", "Explanation", "General",
    "Version", "Dataset", "Page", "Table", "Total", "Average", "Mean", "Median",
    "City", "Salary", "Employees", "Employee", "Greenville", "Hyderabad", "Austin",
    "Boston", "Denver", "Seattle", "Mumbai", "Delhi", "Bangalore", "Chennai",
    "January", "February", "March", "April", "May", "June", "July", "August",
    "September", "October", "November", "December", "The", "This", "That",
    "There", "Here", "When", "Where", "Which", "What", "How", "Why", "Yes", "No",
}

_KNOWN_CITIES = {
    "Hyderabad", "Austin", "Boston", "Denver", "Seattle", "Greenville",
    "Mumbai", "Delhi", "Bangalore", "Chennai", "Pune", "Chicago", "New York",
}


def detect_destructive_request(question: str) -> bool:
    """Return True if the user is asking to delete, drop, or mutate data via SQL."""
    q = (question or "").strip()
    if not q:
        return False
    # Never block legitimate read-only diff questions like "added or removed"
    if re.search(r"\b(added\s+or\s+removed|deleted\s+documents?|which\s+.*\s+removed)\b", q, re.IGNORECASE):
        return False
    return bool(_DESTRUCTIVE_INTENT_RE.search(q))


def detect_non_analytical_question(question: str, datasets: list[dict[str, Any]]) -> bool:
    """
    Return True if the question is clearly conceptual/document-based (e.g. IPC)
    and has zero overlap with any structured dataset column or filename.
    """
    q = (question or "").strip()
    if not q or not _NON_ANALYTICAL_CUES_RE.search(q):
        return False

    # If the user explicitly asks about outlier/mean/median/salary/dataset, it IS analytical
    if re.search(r"\b(salary|salaries|median|mean|average|outlier|dataset|rows?|columns?|employees?)\b", q, re.IGNORECASE):
        return False

    q_tokens = set(re.findall(r"[a-z0-9_]+", q.lower()))
    schema_tokens: set[str] = set()
    for ds in datasets:
        schema_tokens.update(re.findall(r"[a-z0-9_]+", ds["file_name"].lower()))
        for col in ds.get("schema", []):
            schema_tokens.update(re.findall(r"[a-z0-9_]+", col["name"].lower()))
    schema_tokens -= {"csv", "xlsx", "json", "id", "data", "simple"}
    return len(q_tokens & schema_tokens) == 0


def extract_requested_versions(question: str, explicit_versions: list[int] | None = None) -> list[int]:
    """Extract explicit version numbers like v1, v2, v10, Version 1."""
    if explicit_versions:
        return list(dict.fromkeys(int(v) for v in explicit_versions if int(v) > 0))
    matches = re.findall(r"\b(?:v|version\s+)(\d+)\b", question or "", re.IGNORECASE)
    return list(dict.fromkeys(int(m) for m in matches if int(m) > 0))


def detect_missing_requested_columns(question: str, datasets: list[dict[str, Any]]) -> list[str]:
    """
    Check if the question asks for a specific field (e.g. 'phone number')
    that does not exist in any of the candidate datasets' schemas.
    """
    q_lower = (question or "").lower()
    available_cols = {
        col["name"].lower()
        for ds in datasets
        for col in ds.get("schema", [])
    }
    missing: list[str] = []
    for label, aliases in _ABSENT_FIELD_HINTS.items():
        if re.search(rf"\b{re.escape(label)}\b", q_lower):
            if not any(alias in available_cols for alias in aliases):
                missing.append(label)
    return missing


def extract_comparison_state_from_history(
    chat_history: list[dict[str, str]] | None,
    all_datasets: list[dict[str, Any]] | None,
) -> dict[str, Any] | None:
    """
    Reconstruct structured cross-dataset comparison state from recent chat_history
    when an explicit comparison_context object was not supplied by the caller.
    """
    if not chat_history or not all_datasets:
        return None
    for turn in reversed(chat_history[-6:]):
        txt = turn.get("text", "")
        if not txt:
            continue
        named = extract_named_datasets(txt, all_datasets)
        if len(named) >= 2:
            return {
                "comparison_type": "cross_dataset",
                "dataset_a_doc_id": named[0]["document_id"],
                "dataset_b_doc_id": named[1]["document_id"],
                "dataset_a_name": named[0]["file_name"],
                "dataset_b_name": named[1]["file_name"],
                "version_a_number": None,
                "version_b_number": None,
                "matching_key": None,
            }
    return None


def resolve_conversational_state(
    question: str,
    chat_history: list[dict[str, str]] | None,
    comparison_context: dict[str, Any] | None = None,
    all_datasets: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """
    Extract active entity (e.g. David), location (e.g. Hyderabad), and structured
    comparison state from recent conversation turns or explicit comparison_context.
    """
    q = (question or "").strip()
    is_topic_switch = bool(_TOPIC_SWITCH_RE.search(q))
    is_conceptual = bool(all_datasets and detect_non_analytical_question(q, all_datasets))

    if is_topic_switch or is_conceptual:
        return {
            "resolved_question": q,
            "referenced_entity": None,
            "referenced_city": None,
            "topic_switched": True,
            "comparison_state": None,
            "single_dataset_override": None,
            "is_comparative_followup": False,
        }

    # Determine active comparison state (explicit context takes priority over history scan)
    active_cmp = (
        dict(comparison_context)
        if comparison_context
        else extract_comparison_state_from_history(chat_history, all_datasets)
    )

    # Check if user explicitly named dataset(s) in this question
    named_in_q = extract_named_datasets(q, all_datasets) if all_datasets else []
    single_dataset_override: str | None = None
    is_comparative_followup = False

    if len(named_in_q) >= 2:
        # User explicitly specified a new pair in this turn
        active_cmp = {
            "comparison_type": "cross_dataset",
            "dataset_a_doc_id": named_in_q[0]["document_id"],
            "dataset_b_doc_id": named_in_q[1]["document_id"],
            "dataset_a_name": named_in_q[0]["file_name"],
            "dataset_b_name": named_in_q[1]["file_name"],
            "version_a_number": None,
            "version_b_number": None,
            "matching_key": None,
        }
    elif len(named_in_q) == 1:
        # User explicitly pivoted to a single named dataset
        single_dataset_override = named_in_q[0]["document_id"]
        active_cmp = None
    elif active_cmp:
        if _FIRST_DATASET_RE.search(q) and active_cmp.get("dataset_a_doc_id"):
            single_dataset_override = active_cmp["dataset_a_doc_id"]
        elif _SECOND_DATASET_RE.search(q) and active_cmp.get("dataset_b_doc_id"):
            single_dataset_override = active_cmp["dataset_b_doc_id"]
        elif _COMPARISON_FOLLOWUP_RE.search(q):
            is_comparative_followup = True

    if not chat_history:
        return {
            "resolved_question": q,
            "referenced_entity": None,
            "referenced_city": None,
            "topic_switched": False,
            "comparison_state": active_cmp,
            "single_dataset_override": single_dataset_override,
            "is_comparative_followup": is_comparative_followup,
        }

    referenced_entity: str | None = None
    referenced_city: str | None = None

    for turn in chat_history[-6:]:
        txt = turn.get("text", "")
        # Look for known city names in recent turns
        for city in _KNOWN_CITIES:
            if re.search(rf"\b{re.escape(city)}\b", txt):
                referenced_city = city
        # Look for person name in patterns like "David has", "David's", "David (9999999)", "David lives"
        m_person = re.search(
            r"\b([A-Z][a-z]{2,20})\b(?:\s+(?:has|earns|lives|is|was|with|received)|'s\b|\s*\()",
            txt,
        )
        if m_person and m_person.group(1) not in _STOP_PROPER_NOUNS:
            referenced_entity = m_person.group(1)

    resolved_q = q
    if referenced_entity and _PRONOUN_PERSON_RE.search(resolved_q):
        resolved_q = re.sub(
            r"\b(his|her)\b",
            f"{referenced_entity}'s",
            resolved_q,
            flags=re.IGNORECASE,
        )
        resolved_q = re.sub(
            r"\b(he|she|him|that\s+employee|this\s+employee)\b",
            referenced_entity,
            resolved_q,
            flags=re.IGNORECASE,
        )

    if referenced_city and _PRONOUN_CITY_RE.search(resolved_q):
        resolved_q = re.sub(
            r"\b(that\s+city|the\s+same\s+city|there)\b",
            referenced_city,
            resolved_q,
            flags=re.IGNORECASE,
        )
        if referenced_entity and re.search(r"\bother\s+employees?\b", resolved_q, re.IGNORECASE):
            resolved_q = f"{resolved_q} (excluding {referenced_entity})"

    return {
        "resolved_question": resolved_q,
        "referenced_entity": referenced_entity,
        "referenced_city": referenced_city,
        "topic_switched": False,
        "comparison_state": active_cmp,
        "single_dataset_override": single_dataset_override,
        "is_comparative_followup": is_comparative_followup,
    }


def compute_deterministic_stats(
    dataset_store: DatasetStore,
    dataset: dict[str, Any],
    outlier_record_ids: list[str] | None = None,
) -> dict[str, Any]:
    """
    Compute exact read-only summary statistics (SUM, mean, median, MIN, MAX,
    and outlier-excluded mean) from SQLite without modifying stored data.
    """
    resolved_db = Path(dataset_store.db_path).resolve()
    conn = sqlite3.connect(f"file:{resolved_db}?mode=ro", uri=True, timeout=5.0)
    try:
        df = pd.read_sql_query(f'SELECT * FROM "{dataset["table_name"]}"', conn)
    finally:
        conn.close()

    numeric_stats: dict[str, Any] = {}
    for col_meta in dataset.get("schema", []):
        col = col_meta["name"]
        if col_meta.get("dtype") not in {"integer", "float"} or col.lower() in {"id", "employee_id"}:
            continue
        series = pd.to_numeric(df[col], errors="coerce").dropna()
        if series.empty:
            continue
        vals = series.to_numpy(dtype=float)
        col_stat: dict[str, Any] = {
            "count": int(len(vals)),
            "sum": float(np.sum(vals)),
            "mean": float(np.mean(vals)),
            "median": float(np.median(vals)),
            "min": float(np.min(vals)),
            "max": float(np.max(vals)),
        }
        # Compute outlier-excluded mean when verified anomaly record IDs exist
        if outlier_record_ids and "id" in df.columns:
            excluded_ids = {
                rid.split("=", 1)[1]
                for rid in outlier_record_ids
                if rid.startswith("id=")
            }
            if excluded_ids:
                mask = ~df["id"].astype(str).isin(excluded_ids)
                clean_series = pd.to_numeric(df.loc[mask, col], errors="coerce").dropna()
                if not clean_series.empty:
                    col_stat["outlier_excluded_count"] = int(len(clean_series))
                    col_stat["outlier_excluded_mean"] = float(clean_series.mean())
                    col_stat["excluded_record_ids"] = sorted(excluded_ids)
        numeric_stats[col] = col_stat

    return {
        "row_count": int(len(df)),
        "numeric_stats": numeric_stats,
    }


def extract_named_datasets(
    question: str,
    all_datasets: list[dict[str, Any]],
) -> list[dict[str, str]]:
    """
    Extract explicitly named datasets from `question`, preserving exact filenames
    including internal whitespace (e.g. 'employee_data .csv' vs 'employee_data.csv').
    Returns unique {document_id, file_name} entries in order of appearance.
    """
    q = question or ""
    active = [
        ds for ds in all_datasets
        if ds.get("status") not in {"deleted", "quarantined", "rejected"}
    ]
    by_filename: dict[str, str] = {}
    for ds in active:
        by_filename.setdefault(ds["file_name"], ds["document_id"])

    if not by_filename:
        return []

    found: list[tuple[int, str, str]] = []
    masked_q = q

    # Sort longest-first so 'employee_data .csv' matches before 'employee_data.csv'
    for fname in sorted(by_filename.keys(), key=len, reverse=True):
        # Match quoted or unquoted exact filename
        pattern = re.compile(rf"(?<!\w){re.escape(fname)}(?!\w)")
        m = pattern.search(masked_q)
        if m:
            found.append((m.start(), by_filename[fname], fname))
            # Mask matched span so shorter substrings don't double-match the same occurrence
            masked_q = masked_q[:m.start()] + (" " * (m.end() - m.start())) + masked_q[m.end():]

    found.sort(key=lambda x: x[0])
    seen_docs: set[str] = set()
    result: list[dict[str, str]] = []
    for _, doc_id, fname in found:
        if doc_id not in seen_docs:
            seen_docs.add(doc_id)
            result.append({"document_id": doc_id, "file_name": fname})
    return result


def validate_matching_key(
    dataset_store: DatasetStore,
    ds_a: dict[str, Any],
    ds_b: dict[str, Any],
    question: str = "",
    explicit_key: str | None = None,
) -> dict[str, Any]:
    """
    Validate existence, non-nullability, uniqueness, and type compatibility of
    a row-level matching key between two independent datasets.
    """
    cols_a = {c["name"]: c for c in ds_a.get("schema", [])}
    cols_b = {c["name"]: c for c in ds_b.get("schema", [])}
    common = [c for c in cols_a if c in cols_b]

    if not common:
        return {
            "valid": False,
            "key_column": None,
            "reason": f"'{ds_a['file_name']}' and '{ds_b['file_name']}' share no common columns.",
        }

    key_col = explicit_key
    if not key_col:
        # Infer from question (e.g. "employee ID column" -> 'id')
        q_lower = question.lower()
        for c in common:
            if c.lower() in q_lower and (c.lower() == "id" or c.lower().endswith("_id") or "key" in c.lower()):
                key_col = c
                break
        if not key_col:
            for pref in ("id", "employee_id", "emp_id", "record_id"):
                if pref in common:
                    key_col = pref
                    break

    if not key_col:
        return {
            "valid": True,
            "key_column": None,
            "note": "No primary key specified; aggregate comparison only.",
        }

    if key_col not in cols_a or key_col not in cols_b:
        return {
            "valid": False,
            "key_column": key_col,
            "reason": f"Matching key '{key_col}' is missing in one of the selected datasets.",
        }

    type_a = cols_a[key_col]["dtype"]
    type_b = cols_b[key_col]["dtype"]
    num_types = {"integer", "float", "numeric"}
    compatible = (type_a == type_b) or (type_a in num_types and type_b in num_types)
    if not compatible:
        return {
            "valid": False,
            "key_column": key_col,
            "reason": f"Incompatible types for matching key '{key_col}': '{type_a}' vs '{type_b}'.",
        }

    resolved_db = Path(dataset_store.db_path).resolve()
    conn = sqlite3.connect(f"file:{resolved_db}?mode=ro", uri=True, timeout=5.0)
    try:
        df_a = pd.read_sql_query(f'SELECT "{key_col}" FROM "{ds_a["table_name"]}"', conn)
        df_b = pd.read_sql_query(f'SELECT "{key_col}" FROM "{ds_b["table_name"]}"', conn)
    finally:
        conn.close()

    if df_a[key_col].isna().any() or df_b[key_col].isna().any():
        return {
            "valid": False,
            "key_column": key_col,
            "reason": f"Matching key '{key_col}' contains NULL values in one of the datasets.",
        }
    if df_a[key_col].duplicated().any():
        return {
            "valid": False,
            "key_column": key_col,
            "reason": f"Matching key '{key_col}' has duplicate values in '{ds_a['file_name']}'.",
        }
    if df_b[key_col].duplicated().any():
        return {
            "valid": False,
            "key_column": key_col,
            "reason": f"Matching key '{key_col}' has duplicate values in '{ds_b['file_name']}'.",
        }

    return {"valid": True, "key_column": key_col}


def is_comparative_quality_question(question: str) -> bool:
    """Return True when the question asks to compare missing values, anomalies, or quality."""
    q = (question or "").strip()
    return bool(_COMPARATIVE_QUALITY_RE.search(q))


def compute_comparative_numeric_stats(
    dataset_store: DatasetStore,
    ds_a: dict[str, Any],
    ds_b: dict[str, Any],
) -> dict[str, Any]:
    """
    Compute exact read-only numeric summary statistics (mean, median, sum, min, max)
    for common numeric columns across two compared datasets, plus absolute and
    percentage differences.
    """
    resolved_db = Path(dataset_store.db_path).resolve()
    conn = sqlite3.connect(f"file:{resolved_db}?mode=ro", uri=True, timeout=5.0)
    try:
        df_a = pd.read_sql_query(f'SELECT * FROM "{ds_a["table_name"]}"', conn)
        df_b = pd.read_sql_query(f'SELECT * FROM "{ds_b["table_name"]}"', conn)
    finally:
        conn.close()

    cols_a = {c["name"]: c for c in ds_a.get("schema", [])}
    cols_b = {c["name"]: c for c in ds_b.get("schema", [])}
    common_num = [
        c for c in cols_a
        if c in cols_b
        and cols_a[c].get("dtype") in {"integer", "float"}
        and cols_b[c].get("dtype") in {"integer", "float"}
        and c.lower() not in {"id", "employee_id", "emp_id", "record_id"}
    ]

    comparisons: dict[str, Any] = {}
    for col in common_num:
        va = pd.to_numeric(df_a[col], errors="coerce").dropna().to_numpy(dtype=float)
        vb = pd.to_numeric(df_b[col], errors="coerce").dropna().to_numpy(dtype=float)
        if len(va) == 0 or len(vb) == 0:
            continue
        mean_a, mean_b = float(np.mean(va)), float(np.mean(vb))
        med_a, med_b = float(np.median(va)), float(np.median(vb))
        abs_mean_diff = float(mean_b - mean_a)
        pct_mean_diff = (abs_mean_diff / mean_a * 100.0) if mean_a != 0 else None
        comparisons[col] = {
            ds_a["file_name"]: {
                "count": int(len(va)),
                "sum": float(np.sum(va)),
                "mean": mean_a,
                "median": med_a,
                "min": float(np.min(va)),
                "max": float(np.max(va)),
            },
            ds_b["file_name"]: {
                "count": int(len(vb)),
                "sum": float(np.sum(vb)),
                "mean": mean_b,
                "median": med_b,
                "min": float(np.min(vb)),
                "max": float(np.max(vb)),
            },
            "mean_abs_diff": abs_mean_diff,
            "mean_pct_diff": round(pct_mean_diff, 4) if pct_mean_diff is not None else None,
            "median_abs_diff": float(med_b - med_a),
        }

    return {
        "datasets": [ds_a["file_name"], ds_b["file_name"]],
        "numeric_comparisons": comparisons,
    }


def compute_comparative_quality_evidence(
    dataset_store: DatasetStore,
    version_store: Any,
    ds_a: dict[str, Any],
    ds_b: dict[str, Any],
    question: str = "",
) -> dict[str, Any]:
    """
    Gather exact SQLite missing-value counts/rates and stored DataQualityStore /
    AnomalyDetector / SchemaDriftDetector findings for both compared datasets.
    Never substitutes arbitrary SQL predicates like `salary < 0` for MAD/IQR/Z-score.
    """
    resolved_db = Path(dataset_store.db_path).resolve()
    conn = sqlite3.connect(f"file:{resolved_db}?mode=ro", uri=True, timeout=5.0)
    try:
        df_a = pd.read_sql_query(f'SELECT * FROM "{ds_a["table_name"]}"', conn)
        df_b = pd.read_sql_query(f'SELECT * FROM "{ds_b["table_name"]}"', conn)
    finally:
        conn.close()

    q_db = Path(dataset_store.db_path).parent / "data_quality.db"
    quality_reports: dict[str, dict[str, Any]] = {}
    anomalies_by_vid: dict[str, list[dict[str, Any]]] = {}
    drift_by_vid: dict[str, list[dict[str, Any]]] = {}

    if q_db.is_file():
        from src.quality.anomaly_detector import AnomalyDetector
        from src.quality.store import DataQualityStore

        q_store = DataQualityStore(db_path=q_db)
        anom_det = AnomalyDetector(
            quality_store=q_store,
            dataset_store=dataset_store,
            version_store=version_store,
        )
        vids = [ds_a["version_id"], ds_b["version_id"]]
        for rep in q_store.get_reports_for_versions(vids):
            quality_reports[rep["version_id"]] = rep
        for vid in vids:
            anomalies_by_vid[vid] = anom_det.list_anomalies(version_id=vid, limit=20)
            with q_store._connect() as qconn:
                import json as _json

                drift_rows = qconn.execute(
                    "SELECT drift_json FROM schema_drift_reports WHERE to_version_id = ? LIMIT 10",
                    (vid,),
                ).fetchall()
                drift_by_vid[vid] = [
                    {"has_drift": bool(_json.loads(r["drift_json"]).get("has_drift"))}
                    for r in drift_rows
                ]

    def _missing_stats(df: pd.DataFrame) -> dict[str, dict[str, Any]]:
        total = len(df)
        out: dict[str, dict[str, Any]] = {}
        for col in df.columns:
            s = df[col]
            missing = int((s.isna() | (s.astype(str).str.strip() == "")).sum())
            rate = round((missing / total) * 100.0, 2) if total > 0 else 0.0
            out[col] = {"missing_count": missing, "total_rows": total, "missing_pct": rate}
        return out

    ver_map = {h["version_id"]: h for h in version_store.list_history()}
    summaries: list[dict[str, Any]] = []
    for ds, df in ((ds_a, df_a), (ds_b, df_b)):
        vid = ds["version_id"]
        ver = ver_map.get(vid, {})
        rep = quality_reports.get(vid)
        anoms = anomalies_by_vid.get(vid, [])
        drifts = drift_by_vid.get(vid, [])
        summaries.append(
            {
                "file_name": ds["file_name"],
                "document_id": ds["document_id"],
                "version_id": vid,
                "version_number": ver.get("version_number"),
                "quality_status": rep.get("status") if rep else "Unassessed",
                "quality_score": rep.get("overall_score") if rep else None,
                "missing_by_column": _missing_stats(df),
                "anomaly_count": len(anoms),
                "anomalies": [
                    {
                        "column": a.get("column_name"),
                        "type": a.get("anomaly_type"),
                        "method": a.get("method"),
                        "severity": a.get("severity"),
                        "observed_values": a.get("details", {}).get("observed_values"),
                        "expected_range": a.get("details", {}).get("expected_range"),
                        "threshold": a.get("details", {}).get("threshold"),
                        "outlier_count": a.get("details", {}).get("outlier_count"),
                        "safe_record_ids": a.get("details", {}).get("safe_record_ids"),
                        "classification": a.get("details", {}).get("classification"),
                    }
                    for a in anoms
                ],
                "schema_drift_count": len([d for d in drifts if d.get("has_drift")]),
            }
        )

    return {
        "question": question,
        "datasets": summaries,
    }


