"""
Automated Data Quality Profiler & Health Scoring Engine (Phase 9.1)

Profiles:
  - Structured files (.csv, .xlsx, .json) by inspecting RAW values before type
    coercion alongside normalized schemas/DataFrames.
  - Unstructured files (.pdf, .txt) for extractability, empty/scanned pages,
    garbled text, encoding issues, small chunks, and duplicate chunks.

Computes a transparent 0-100 quality score using normalized weights over
applicable dimensions only. Never calls Gemini for scoring.
"""

import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd
import pymupdf

from src.quality.config import QualityConfig, normalize_dataset_rules, score_to_status

_NULL_TOKENS = {"", "na", "n/a", "null", "none", "nan", "nil", "-"}
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?")


def _is_numeric_str(val: str) -> bool:
    try:
        float(val.replace(",", ""))
        return True
    except ValueError:
        return False


def _is_date_str(val: str) -> bool:
    if not val or _is_numeric_str(val):
        return False
    try:
        pd.to_datetime(val, format="mixed", errors="raise")
        return True
    except (ValueError, TypeError):
        return False


def _garbled_ratio(text: str) -> float:
    if not text:
        return 0.0
    bad = sum(
        1
        for ch in text
        if ch == "\ufffd" or (ord(ch) < 32 and ch not in "\n\r\t")
    )
    return bad / max(1, len(text))


def _load_raw_structured_tables(file_path: Path) -> dict[str, tuple[list[str], pd.DataFrame]]:
    """
    Read raw string values BEFORE type coercion or header renaming so malformed
    numbers, invalid dates, whitespace-only cells, and blank/duplicate headers
    are observed faithfully.
    """
    suffix = file_path.suffix.lower()
    tables: dict[str, tuple[list[str], pd.DataFrame]] = {}

    if suffix == ".csv":
        for enc in ("utf-8", "latin-1"):
            try:
                raw_df = pd.read_csv(
                    file_path,
                    encoding=enc,
                    dtype=str,
                    keep_default_na=False,
                    header=None,
                )
                if raw_df.empty:
                    return {}
                raw_headers = [str(v) for v in raw_df.iloc[0].tolist()]
                body = raw_df.iloc[1:].reset_index(drop=True)
                tables[""] = (raw_headers, body)
                return tables
            except Exception:
                continue
        return {}

    if suffix == ".xlsx":
        try:
            sheets = pd.read_excel(
                file_path,
                sheet_name=None,
                engine="openpyxl",
                dtype=str,
                keep_default_na=False,
                header=None,
            )
            for sname, raw_df in sheets.items():
                if raw_df.empty:
                    continue
                raw_headers = [str(v) for v in raw_df.iloc[0].tolist()]
                body = raw_df.iloc[1:].reset_index(drop=True)
                tables[str(sname)] = (raw_headers, body)
        except Exception:
            return {}
        return tables

    return {}


class DataQualityProfiler:
    """Deterministic profiler for structured datasets and PDF/TXT documents."""

    def __init__(self, config: QualityConfig | None = None) -> None:
        self.config = config or QualityConfig()

    def _compute_weighted_score(
        self,
        dimension_scores: dict[str, float | None],
        base_weights: dict[str, float],
    ) -> tuple[float | None, dict[str, float]]:
        """
        Normalize weights over applicable (non-None) dimensions only so missing
        dimensions never penalize or inflate the score.
        """
        applicable = {
            k: base_weights[k]
            for k, v in dimension_scores.items()
            if v is not None and k in base_weights
        }
        total_weight = sum(applicable.values())
        if total_weight <= 0:
            return None, {}

        normalized_weights = {
            k: round(w / total_weight, 4) for k, w in applicable.items()
        }
        score = sum(
            float(dimension_scores[k]) * (w / total_weight)
            for k, w in applicable.items()
        )
        return round(max(0.0, min(100.0, score)), 2), normalized_weights

    def profile_structured_dataset(
        self,
        *,
        file_path: str | Path,
        dataset: dict[str, Any],
        document_id: str,
        version_id: str,
        rules: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Profile one structured table/sheet and return an immutable report dict."""
        path = Path(file_path)
        norm_rules = normalize_dataset_rules(rules)
        df: pd.DataFrame = dataset["dataframe"]
        schema: list[dict[str, Any]] = dataset["schema"]
        validation: dict[str, Any] = dataset["validation"]
        sheet_name = dataset.get("sheet_name")
        sheet_key = sheet_name or ""

        row_count = int(df.shape[0])
        col_count = int(df.shape[1])

        raw_tables = _load_raw_structured_tables(path)
        raw_headers, raw_body = raw_tables.get(sheet_key, (list(df.columns), None))

        issues: list[dict[str, Any]] = []
        affected_columns: set[str] = set()

        def _add_issue(
            *,
            code: str,
            dimension: str,
            severity: str,
            message: str,
            column: str | None = None,
            count: int = 1,
            safe_records: list[Any] | None = None,
        ) -> None:
            if column:
                affected_columns.add(column)
            issues.append(
                {
                    "code": code,
                    "dimension": dimension,
                    "severity": severity,
                    "column": column,
                    "count": count,
                    "message": message,
                    "safe_record_ids": (safe_records or [])[:10],
                }
            )

        if row_count == 0 or col_count == 0:
            _add_issue(
                code="empty_table",
                dimension="completeness",
                severity="critical",
                message="Dataset table has zero rows or zero columns.",
            )
            return {
                "document_id": document_id,
                "version_id": version_id,
                "file_name": dataset["file_name"],
                "source_category": "structured",
                "file_type": dataset["file_type"],
                "sheet_name": sheet_name,
                "overall_score": 0.0,
                "status": "Critical",
                "dimensions": {
                    "completeness": 0.0,
                    "uniqueness": None,
                    "validity": 0.0,
                    "consistency": None,
                },
                "issues": issues,
                "issue_counts": {"critical": 1, "warning": 0, "info": 0},
                "affected_columns": [],
                "null_percentages": {},
                "methodology": {
                    "formula": "empty_table_zero_score",
                    "weights": {},
                    "row_count": 0,
                    "column_count": col_count,
                },
                "rule_config_version": self.config.rule_config_version,
            }

        # 1. Blank or duplicate column headers (inspected on raw headers)
        blank_headers = [
            idx + 1 for idx, h in enumerate(raw_headers) if not str(h).strip()
        ]
        if blank_headers:
            _add_issue(
                code="blank_column_headers",
                dimension="validity",
                severity="warning",
                message=f"Blank column header(s) at position(s): {blank_headers}.",
                count=len(blank_headers),
            )
        header_counts = Counter(str(h).strip() for h in raw_headers if str(h).strip())
        dup_headers = [h for h, cnt in header_counts.items() if cnt > 1]
        if dup_headers:
            _add_issue(
                code="duplicate_column_headers",
                dimension="validity",
                severity="warning",
                message=f"Duplicate column header(s): {dup_headers}.",
                count=len(dup_headers),
            )

        # 2. Missing values, whitespace-only cells, raw type coercion checks
        total_cells = row_count * col_count
        missing_cells = 0
        whitespace_only_cells = 0
        invalid_value_cells = 0
        null_percentages: dict[str, float] = {}
        inconsistent_cols = 0

        schema_by_col = {c["name"]: c for c in schema}
        id_col = None
        if norm_rules["primary_key"]:
            id_col = norm_rules["primary_key"][0] if norm_rules["primary_key"][0] in df.columns else None
        else:
            for c in df.columns:
                if str(c).lower() in {"id", "employee_id", "emp_id", "record_id"}:
                    id_col = str(c)
                    break

        def _row_ref(idx: int) -> Any:
            if id_col and idx < len(df):
                val = df.iloc[idx][id_col]
                if pd.notna(val) and str(val).strip():
                    return f"{id_col}={val}"
            return f"row={idx + 1}"

        for col_idx, col_name in enumerate(df.columns):
            col_str = str(col_name)
            series = df[col_name]
            na_count = int(series.isna().sum())

            ws_rows: list[Any] = []
            raw_non_null_vals: list[tuple[int, str]] = []
            if raw_body is not None and col_idx < raw_body.shape[1]:
                raw_col = raw_body.iloc[:, col_idx]
                for r_idx, raw_val in enumerate(raw_col.tolist()):
                    sval = str(raw_val)
                    stripped = sval.strip()
                    if sval != "" and stripped == "":
                        ws_rows.append(_row_ref(r_idx))
                    elif stripped and stripped.lower() not in _NULL_TOKENS:
                        raw_non_null_vals.append((r_idx, stripped))
            else:
                for r_idx, val in enumerate(series.tolist()):
                    if isinstance(val, str):
                        if val != "" and val.strip() == "":
                            ws_rows.append(_row_ref(r_idx))
                        elif val.strip() and val.strip().lower() not in _NULL_TOKENS:
                            raw_non_null_vals.append((r_idx, val.strip()))
                    elif pd.notna(val):
                        raw_non_null_vals.append((r_idx, str(val)))

            ws_count = len(ws_rows)
            whitespace_only_cells += ws_count
            effective_missing = max(na_count, row_count - len(raw_non_null_vals)) if raw_body is not None else (na_count + ws_count)
            effective_missing = min(row_count, max(na_count, effective_missing))
            missing_cells += effective_missing
            null_pct = round((effective_missing / row_count) * 100.0, 2)
            null_percentages[col_str] = null_pct

            if effective_missing > 0:
                _add_issue(
                    code="missing_values",
                    dimension="completeness",
                    severity="warning" if null_pct < 50.0 else "critical",
                    column=col_str,
                    count=effective_missing,
                    message=f"Column '{col_str}' has {effective_missing} missing/null value(s) ({null_pct}%).",
                )
            if ws_count > 0:
                _add_issue(
                    code="whitespace_only_values",
                    dimension="completeness",
                    severity="warning",
                    column=col_str,
                    count=ws_count,
                    message=f"Column '{col_str}' contains {ws_count} whitespace-only cell(s).",
                    safe_records=ws_rows,
                )

            # Check mixed/malformed raw values before coercion
            if raw_non_null_vals:
                expected_dtype = norm_rules["expected_dtypes"].get(col_str)
                num_ok = [r for r in raw_non_null_vals if _is_numeric_str(r[1])]
                date_ok = [r for r in raw_non_null_vals if _is_date_str(r[1])]
                total_nv = len(raw_non_null_vals)

                is_expected_num = expected_dtype in {"integer", "float", "numeric"} or (
                    expected_dtype is None
                    and len(num_ok) >= max(2, int(0.6 * total_nv))
                    and len(num_ok) < total_nv
                )
                if is_expected_num and len(num_ok) < total_nv:
                    bad_rows = [
                        _row_ref(r[0])
                        for r in raw_non_null_vals
                        if not _is_numeric_str(r[1])
                    ]
                    bad_cnt = len(bad_rows)
                    invalid_value_cells += bad_cnt
                    inconsistent_cols += 1
                    _add_issue(
                        code="invalid_numeric_values",
                        dimension="validity",
                        severity="warning",
                        column=col_str,
                        count=bad_cnt,
                        message=f"Column '{col_str}' has {bad_cnt} non-numeric value(s) in a numeric column.",
                        safe_records=bad_rows,
                    )

                looks_date_col = (
                    expected_dtype == "datetime"
                    or schema_by_col.get(col_str, {}).get("dtype") == "datetime"
                    or "date" in col_str.lower()
                    or "joined" in col_str.lower()
                    or len(date_ok) >= max(2, int(0.6 * total_nv))
                )
                if looks_date_col and len(date_ok) < total_nv and not is_expected_num:
                    bad_date_rows = [
                        _row_ref(r[0])
                        for r in raw_non_null_vals
                        if not _is_date_str(r[1])
                    ]
                    if bad_date_rows:
                        invalid_value_cells += len(bad_date_rows)
                        inconsistent_cols += 1
                        _add_issue(
                            code="invalid_date_values",
                            dimension="validity",
                            severity="warning",
                            column=col_str,
                            count=len(bad_date_rows),
                            message=f"Column '{col_str}' has {len(bad_date_rows)} invalid date value(s).",
                            safe_records=bad_date_rows,
                        )

                # Categorical casing/whitespace inconsistency check
                if schema_by_col.get(col_str, {}).get("dtype") == "string":
                    distinct_raw = {r[1] for r in raw_non_null_vals}
                    distinct_norm = {r[1].strip().lower() for r in raw_non_null_vals}
                    if 1 <= len(distinct_norm) <= 50 and len(distinct_raw) > len(distinct_norm):
                        inconsistent_cols += 1
                        _add_issue(
                            code="inconsistent_categorical_values",
                            dimension="consistency",
                            severity="warning",
                            column=col_str,
                            count=len(distinct_raw) - len(distinct_norm),
                            message=f"Column '{col_str}' has inconsistent casing/spacing across {len(distinct_raw)} variants for {len(distinct_norm)} canonical values.",
                        )

            # Configurable domain-specific rules (only when explicitly configured)
            col_rule = norm_rules["domain_rules"].get(col_str)
            if isinstance(col_rule, dict):
                viol_rows: list[Any] = []
                numeric_series = pd.to_numeric(series, errors="coerce")
                min_v = col_rule.get("min")
                max_v = col_rule.get("max")
                allowed_vals = col_rule.get("allowed_values")
                for r_idx in range(row_count):
                    val = series.iloc[r_idx]
                    if pd.isna(val):
                        continue
                    nval = numeric_series.iloc[r_idx]
                    if min_v is not None and pd.notna(nval) and float(nval) < float(min_v):
                        viol_rows.append(_row_ref(r_idx))
                    elif max_v is not None and pd.notna(nval) and float(nval) > float(max_v):
                        viol_rows.append(_row_ref(r_idx))
                    elif allowed_vals is not None and str(val).strip() not in {str(a) for a in allowed_vals}:
                        viol_rows.append(_row_ref(r_idx))
                if viol_rows:
                    invalid_value_cells += len(viol_rows)
                    _add_issue(
                        code="domain_constraint_violation",
                        dimension="validity",
                        severity=col_rule.get("severity", "warning"),
                        column=col_str,
                        count=len(viol_rows),
                        message=f"Column '{col_str}' has {len(viol_rows)} value(s) violating configured domain constraints.",
                        safe_records=viol_rows,
                    )

        # 3. Duplicate rows & Primary key uniqueness/completeness
        dup_row_count = int(validation.get("duplicate_row_count", df.duplicated().sum()))
        if dup_row_count > 0:
            dup_indices = [
                _row_ref(i) for i, is_dup in enumerate(df.duplicated().tolist()) if is_dup
            ]
            _add_issue(
                code="duplicate_rows",
                dimension="uniqueness",
                severity="warning",
                count=dup_row_count,
                message=f"Detected {dup_row_count} exact duplicate row(s).",
                safe_records=dup_indices,
            )

        pk_cols = [c for c in norm_rules["primary_key"] if c in df.columns]
        if not pk_cols and id_col:
            pk_cols = [id_col]

        pk_penalty_ratio = 0.0
        if pk_cols:
            pk_nulls = int(df[pk_cols].isna().any(axis=1).sum())
            pk_dups = int(df.duplicated(subset=pk_cols).sum())
            if pk_nulls > 0:
                _add_issue(
                    code="missing_primary_key",
                    dimension="uniqueness",
                    severity="critical",
                    column=",".join(pk_cols),
                    count=pk_nulls,
                    message=f"Primary key {pk_cols} has {pk_nulls} missing/null value(s).",
                )
            if pk_dups > 0:
                dup_pk_refs = [
                    _row_ref(i)
                    for i, is_d in enumerate(df.duplicated(subset=pk_cols).tolist())
                    if is_d
                ]
                _add_issue(
                    code="duplicate_primary_key",
                    dimension="uniqueness",
                    severity="critical",
                    column=",".join(pk_cols),
                    count=pk_dups,
                    message=f"Primary key {pk_cols} has {pk_dups} duplicate key(s).",
                    safe_records=dup_pk_refs,
                )
            pk_penalty_ratio = (pk_nulls + pk_dups) / row_count

        # 4. Dimension Scores (0-100)
        completeness_score = round(max(0.0, (1.0 - (missing_cells / total_cells)) * 100.0), 2)
        dup_row_ratio = dup_row_count / row_count
        uniqueness_ratio = max(dup_row_ratio, pk_penalty_ratio)
        uniqueness_score = round(max(0.0, (1.0 - uniqueness_ratio) * 100.0), 2)

        header_penalty = (len(blank_headers) + len(dup_headers)) / max(1, col_count)
        validity_ratio = min(1.0, (invalid_value_cells / total_cells) + (header_penalty * 0.25))
        validity_score = round(max(0.0, (1.0 - validity_ratio) * 100.0), 2)

        consistency_score = round(
            max(0.0, (1.0 - (inconsistent_cols / max(1, col_count))) * 100.0), 2
        )

        dimensions = {
            "completeness": completeness_score,
            "uniqueness": uniqueness_score,
            "validity": validity_score,
            "consistency": consistency_score,
        }
        overall_score, norm_weights = self._compute_weighted_score(
            dimensions, self.config.structured_weights
        )
        status = score_to_status(
            overall_score,
            healthy_min=norm_rules["healthy_min_score"],
            warning_min=norm_rules["warning_min_score"],
        )
        issue_counts = {
            "critical": sum(1 for i in issues if i["severity"] == "critical"),
            "warning": sum(1 for i in issues if i["severity"] == "warning"),
            "info": sum(1 for i in issues if i["severity"] == "info"),
        }

        return {
            "document_id": document_id,
            "version_id": version_id,
            "file_name": dataset["file_name"],
            "source_category": "structured",
            "file_type": dataset["file_type"],
            "sheet_name": sheet_name,
            "overall_score": overall_score,
            "status": status,
            "dimensions": dimensions,
            "issues": issues,
            "issue_counts": issue_counts,
            "affected_columns": sorted(affected_columns),
            "null_percentages": null_percentages,
            "methodology": {
                "formula": "weighted_sum(completeness, uniqueness, validity, consistency)",
                "weights": norm_weights,
                "thresholds": {
                    "healthy_min": norm_rules["healthy_min_score"],
                    "warning_min": norm_rules["warning_min_score"],
                },
                "denominators": {
                    "total_cells": total_cells,
                    "row_count": row_count,
                    "column_count": col_count,
                },
            },
            "rule_config_version": self.config.rule_config_version,
        }

    def profile_unstructured_document(
        self,
        *,
        file_path: str | Path,
        chunks: list[dict[str, Any]],
        document_id: str,
        version_id: str,
    ) -> dict[str, Any]:
        """Profile a PDF or TXT document for extractability, encoding, and chunk quality."""
        path = Path(file_path)
        suffix = path.suffix.lower()
        issues: list[dict[str, Any]] = []

        total_pages = 1
        empty_pages: list[int] = []
        low_text_pages: list[int] = []
        image_pages_without_text: list[int] = []
        encoding_errors = 0
        total_chars = 0
        garbled_chars_ratio = 0.0

        if suffix == ".pdf":
            try:
                with pymupdf.open(path) as doc:
                    total_pages = max(1, len(doc))
                    all_text_parts: list[str] = []
                    for idx, page in enumerate(doc):
                        pnum = idx + 1
                        txt = (page.get_text("text") or "").strip()
                        total_chars += len(txt)
                        all_text_parts.append(txt)
                        if not txt:
                            empty_pages.append(pnum)
                            if page.get_images(full=False):
                                image_pages_without_text.append(pnum)
                        elif len(txt) < self.config.min_chars_per_page:
                            low_text_pages.append(pnum)
                    garbled_chars_ratio = _garbled_ratio("\n".join(all_text_parts))
            except Exception as exc:
                issues.append(
                    {
                        "code": "pdf_read_error",
                        "dimension": "extractability",
                        "severity": "critical",
                        "column": None,
                        "count": 1,
                        "message": f"Failed to inspect PDF: {exc}",
                        "safe_record_ids": [],
                    }
                )
        else:
            raw_bytes = path.read_bytes()
            try:
                decoded = raw_bytes.decode("utf-8", errors="strict")
            except UnicodeDecodeError:
                encoding_errors += 1
                decoded = raw_bytes.decode("utf-8", errors="replace")
            total_chars = len(decoded.strip())
            garbled_chars_ratio = _garbled_ratio(decoded)
            if total_chars == 0:
                empty_pages = [1]
            elif total_chars < self.config.min_chars_per_page:
                low_text_pages = [1]

        if empty_pages:
            issues.append(
                {
                    "code": "empty_pages",
                    "dimension": "completeness",
                    "severity": "critical" if len(empty_pages) == total_pages else "warning",
                    "column": None,
                    "count": len(empty_pages),
                    "message": f"Detected {len(empty_pages)} empty page(s): {empty_pages[:10]}.",
                    "safe_record_ids": [f"page={p}" for p in empty_pages[:10]],
                }
            )
        if image_pages_without_text:
            issues.append(
                {
                    "code": "suspected_scanned_pdf",
                    "dimension": "extractability",
                    "severity": "warning",
                    "column": None,
                    "count": len(image_pages_without_text),
                    "message": f"Page(s) {image_pages_without_text[:10]} contain images with zero extractable text (OCR may be required).",
                    "safe_record_ids": [f"page={p}" for p in image_pages_without_text[:10]],
                }
            )
        if low_text_pages:
            issues.append(
                {
                    "code": "near_zero_extracted_text",
                    "dimension": "extractability",
                    "severity": "warning",
                    "column": None,
                    "count": len(low_text_pages),
                    "message": f"Page(s) {low_text_pages[:10]} have fewer than {self.config.min_chars_per_page} characters.",
                    "safe_record_ids": [f"page={p}" for p in low_text_pages[:10]],
                }
            )
        if encoding_errors > 0 or garbled_chars_ratio > self.config.max_garbled_ratio:
            issues.append(
                {
                    "code": "encoding_or_garbled_text",
                    "dimension": "validity",
                    "severity": "warning",
                    "column": None,
                    "count": encoding_errors + (1 if garbled_chars_ratio > self.config.max_garbled_ratio else 0),
                    "message": f"Encoding replacement or garbled characters detected (ratio={round(garbled_chars_ratio, 4)}).",
                    "safe_record_ids": [],
                }
            )

        chunk_texts = [c["text"].strip() for c in chunks if c.get("text")]
        small_chunks = [
            i for i, t in enumerate(chunk_texts) if len(t) < self.config.min_chunk_chars
        ]
        dup_chunks = len(chunk_texts) - len(set(chunk_texts))
        if small_chunks:
            issues.append(
                {
                    "code": "unusually_small_chunks",
                    "dimension": "extractability",
                    "severity": "info",
                    "column": None,
                    "count": len(small_chunks),
                    "message": f"{len(small_chunks)} chunk(s) are shorter than {self.config.min_chunk_chars} characters.",
                    "safe_record_ids": [f"chunk={i}" for i in small_chunks[:10]],
                }
            )
        if dup_chunks > 0:
            issues.append(
                {
                    "code": "duplicate_chunks",
                    "dimension": "uniqueness",
                    "severity": "warning",
                    "column": None,
                    "count": dup_chunks,
                    "message": f"Detected {dup_chunks} duplicate extracted chunk(s).",
                    "safe_record_ids": [],
                }
            )

        readable_pages = max(0, total_pages - len(empty_pages))
        extractability = round(
            max(0.0, ((readable_pages / total_pages) * 100.0) - (len(low_text_pages) / total_pages) * 30.0),
            2,
        )
        completeness = round((readable_pages / total_pages) * 100.0, 2)
        uniqueness = (
            round(max(0.0, (1.0 - (dup_chunks / len(chunk_texts))) * 100.0), 2)
            if chunk_texts
            else None
        )
        validity = round(
            max(0.0, (1.0 - min(1.0, garbled_chars_ratio * 10.0 + (0.25 if encoding_errors else 0.0))) * 100.0),
            2,
        )

        dimensions = {
            "extractability": extractability,
            "completeness": completeness,
            "uniqueness": uniqueness,
            "validity": validity,
        }
        overall_score, norm_weights = self._compute_weighted_score(
            dimensions, self.config.unstructured_weights
        )
        status = score_to_status(
            overall_score,
            healthy_min=self.config.healthy_min_score,
            warning_min=self.config.warning_min_score,
        )
        issue_counts = {
            "critical": sum(1 for i in issues if i["severity"] == "critical"),
            "warning": sum(1 for i in issues if i["severity"] == "warning"),
            "info": sum(1 for i in issues if i["severity"] == "info"),
        }

        return {
            "document_id": document_id,
            "version_id": version_id,
            "file_name": path.name,
            "source_category": "unstructured",
            "file_type": suffix.lstrip("."),
            "sheet_name": None,
            "overall_score": overall_score,
            "status": status,
            "dimensions": dimensions,
            "issues": issues,
            "issue_counts": issue_counts,
            "affected_columns": [],
            "null_percentages": {},
            "methodology": {
                "formula": "weighted_sum(extractability, completeness, uniqueness, validity)",
                "weights": norm_weights,
                "thresholds": {
                    "healthy_min": self.config.healthy_min_score,
                    "warning_min": self.config.warning_min_score,
                },
                "denominators": {
                    "total_pages": total_pages,
                    "total_chunks": len(chunk_texts),
                    "total_chars": total_chars,
                },
            },
            "rule_config_version": self.config.rule_config_version,
        }
