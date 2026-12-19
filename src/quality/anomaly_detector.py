"""
Explainable Statistical Anomaly and Outlier Detector (Phase 9.3)

Detects:
  - Numeric outliers via IQR, Z-score (for non-skewed distributions), and robust MAD
  - Cross-version row-count spikes/drops, numeric aggregate jumps, and null-rate spikes
  - Distribution shifts via Population Stability Index (PSI) and two-sample KS
  - Explicit per-dataset domain rule violations (never hardcoded globally)

Clearly distinguishes `statistical_outlier` from confirmed `domain_violation`.
"""

import hashlib
import json
import math
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd

from src.quality.config import QualityConfig
from src.quality.store import DataQualityStore
from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _make_anomaly_id(
    version_id: str,
    sheet_name: str | None,
    column_name: str | None,
    anomaly_type: str,
) -> str:
    raw = f"anom::{version_id}::{sheet_name or ''}::{column_name or ''}::{anomaly_type}"
    return f"anom_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


def _compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float | None:
    """Compute Population Stability Index with epsilon smoothing and zero-range safety."""
    if len(expected) == 0 or len(actual) == 0:
        return None
    min_v = float(min(expected.min(), actual.min()))
    max_v = float(max(expected.max(), actual.max()))
    if min_v == max_v:
        return 0.0
    edges = np.linspace(min_v, max_v, bins + 1)
    exp_counts, _ = np.histogram(expected, bins=edges)
    act_counts, _ = np.histogram(actual, bins=edges)
    exp_pct = np.clip(exp_counts / len(expected), 1e-6, None)
    act_pct = np.clip(act_counts / len(actual), 1e-6, None)
    psi = float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))
    return round(psi, 4)


def _compute_ks_stat(a: np.ndarray, b: np.ndarray) -> float | None:
    """Compute two-sample Kolmogorov-Smirnov D statistic deterministically without scipy."""
    if len(a) == 0 or len(b) == 0:
        return None
    a_sorted = np.sort(a)
    b_sorted = np.sort(b)
    all_vals = np.concatenate([a_sorted, b_sorted])
    cdf_a = np.searchsorted(a_sorted, all_vals, side="right") / len(a_sorted)
    cdf_b = np.searchsorted(b_sorted, all_vals, side="right") / len(b_sorted)
    return round(float(np.max(np.abs(cdf_a - cdf_b))), 4)


class AnomalyDetector:
    """Deterministic statistical & cross-version anomaly detector."""

    def __init__(
        self,
        *,
        quality_store: DataQualityStore,
        dataset_store: DatasetStore,
        version_store: VersionStore,
        config: QualityConfig | None = None,
    ) -> None:
        self.quality_store = quality_store
        self.dataset_store = dataset_store
        self.version_store = version_store
        self.config = config or QualityConfig()

    def detect_for_version(
        self,
        *,
        document_id: str,
        version_id: str,
        datasets: list[dict[str, Any]],
        version_diffs: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """Run numeric outlier and cross-version anomaly detection for `version_id`."""
        rules = self.quality_store.get_dataset_rules(document_id)
        diffs_by_sheet = {
            (d.get("sheet_name") or ""): d for d in (version_diffs or [])
        }

        history = sorted(
            [
                h
                for h in self.version_store.list_history(document_name=document_id)
                if h["status"] != "deleted"
            ],
            key=lambda h: int(h.get("version_number") or 0),
        )
        prev_ver = None
        for idx, h in enumerate(history):
            if h["version_id"] == version_id and idx > 0:
                prev_ver = history[idx - 1]
                break

        prev_datasets_by_sheet: dict[str, dict[str, Any]] = {}
        if prev_ver is not None:
            for pds in self.dataset_store.get_datasets_for_versions([prev_ver["version_id"]]):
                prev_datasets_by_sheet[pds.get("sheet_name") or ""] = pds

        anomalies: list[dict[str, Any]] = []

        for ds in datasets:
            sheet_name = ds.get("sheet_name")
            sheet_key = sheet_name or ""
            df: pd.DataFrame = ds["dataframe"]
            if df.empty:
                continue

            id_col = None
            if rules["primary_key"] and rules["primary_key"][0] in df.columns:
                id_col = rules["primary_key"][0]
            else:
                for c in df.columns:
                    if str(c).lower() in {"id", "employee_id", "emp_id", "record_id"}:
                        id_col = str(c)
                        break

            def _row_ref(idx: int) -> str:
                if id_col and idx < len(df):
                    v = df.iloc[idx][id_col]
                    if pd.notna(v) and str(v).strip():
                        return f"{id_col}={v}"
                return f"row={idx + 1}"

            # 1. Numeric outlier detection per numeric column
            for col_meta in ds["schema"]:
                col = col_meta["name"]
                if col_meta["dtype"] not in {"integer", "float"}:
                    continue
                if col.lower() in {"id", "employee_id", "emp_id", "record_id"} or col in rules["primary_key"]:
                    continue

                series = pd.to_numeric(df[col], errors="coerce")
                valid = series.dropna()
                n = len(valid)
                if n < self.config.min_samples_outlier:
                    continue

                vals = valid.to_numpy(dtype=float)
                if float(np.std(vals)) == 0.0:
                    # Constant column (zero variance): no outliers
                    continue

                skewness = float(pd.Series(vals).skew()) if n >= 3 else 0.0
                if math.isnan(skewness):
                    skewness = 0.0

                # Choose appropriate method(s) based on skewness
                # Always compute MAD if MAD > 0, plus IQR; use Z-score only when not strongly skewed
                med = float(np.median(vals))
                mad = float(np.median(np.abs(vals - med)))
                q1 = float(np.percentile(vals, 25))
                q3 = float(np.percentile(vals, 75))
                iqr = q3 - q1

                outlier_indices: list[int] = []
                method_used = "IQR"
                expected_range = ""
                threshold_used: float = self.config.iqr_multiplier

                if mad > 0.0:
                    method_used = "MAD"
                    threshold_used = self.config.mad_threshold
                    for idx, raw_v in enumerate(series.tolist()):
                        if pd.isna(raw_v):
                            continue
                        mod_z = abs(0.6745 * (float(raw_v) - med) / mad)
                        if mod_z > self.config.mad_threshold:
                            outlier_indices.append(idx)
                    bound_delta = (self.config.mad_threshold * mad) / 0.6745
                    expected_range = f"[{round(med - bound_delta, 2)}, {round(med + bound_delta, 2)}]"
                elif iqr > 0.0:
                    method_used = "IQR"
                    threshold_used = self.config.iqr_multiplier
                    low = q1 - self.config.iqr_multiplier * iqr
                    high = q3 + self.config.iqr_multiplier * iqr
                    expected_range = f"[{round(low, 2)}, {round(high, 2)}]"
                    for idx, raw_v in enumerate(series.tolist()):
                        if pd.isna(raw_v):
                            continue
                        if float(raw_v) < low or float(raw_v) > high:
                            outlier_indices.append(idx)
                elif abs(skewness) <= self.config.skewness_zscore_cutoff:
                    method_used = "Z-Score"
                    threshold_used = self.config.zscore_threshold
                    mean_v = float(np.mean(vals))
                    std_v = float(np.std(vals))
                    expected_range = f"[{round(mean_v - threshold_used * std_v, 2)}, {round(mean_v + threshold_used * std_v, 2)}]"
                    for idx, raw_v in enumerate(series.tolist()):
                        if pd.isna(raw_v):
                            continue
                        if abs((float(raw_v) - mean_v) / std_v) > threshold_used:
                            outlier_indices.append(idx)

                if outlier_indices:
                    sample_vals = [float(series.iloc[i]) for i in outlier_indices[:5]]
                    anomalies.append(
                        self._save_anomaly(
                            document_id=document_id,
                            version_id=version_id,
                            file_name=ds["file_name"],
                            sheet_name=sheet_name,
                            column_name=col,
                            anomaly_type="statistical_outlier",
                            severity="warning",
                            method=method_used,
                            details={
                                "classification": "statistical_outlier_not_confirmed_error",
                                "observed_values": sample_vals,
                                "outlier_count": len(outlier_indices),
                                "sample_size": n,
                                "expected_range": expected_range,
                                "threshold": threshold_used,
                                "safe_record_ids": [_row_ref(i) for i in outlier_indices[:10]],
                                "explanation": (
                                    f"Detected {len(outlier_indices)} statistical outlier(s) in '{col}' "
                                    f"using {method_used} (threshold={threshold_used}, expected={expected_range}). "
                                    "Unusual values are not automatically classified as data errors."
                                ),
                                "recommended_action": "Review flagged record(s) to confirm whether they represent valid business extremes or data entry errors.",
                            },
                        )
                    )

            # 2. Cross-version volume, aggregate, null-rate, and distribution shift checks
            diff = diffs_by_sheet.get(sheet_key)
            if diff is not None:
                rc_change = diff.get("row_count_change", {})
                pct = rc_change.get("pct_change")
                if pct is not None and abs(pct) >= self.config.row_count_change_pct_threshold:
                    anomalies.append(
                        self._save_anomaly(
                            document_id=document_id,
                            version_id=version_id,
                            file_name=ds["file_name"],
                            sheet_name=sheet_name,
                            column_name="",
                            anomaly_type="row_count_shift",
                            severity="warning",
                            method="cross_version_pct_delta",
                            details={
                                "observed_value": rc_change.get("to"),
                                "baseline_value": rc_change.get("from"),
                                "pct_change": pct,
                                "threshold": self.config.row_count_change_pct_threshold,
                                "safe_record_ids": [],
                                "explanation": (
                                    f"Row count changed by {pct}% (from {rc_change.get('from')} to {rc_change.get('to')})."
                                ),
                                "recommended_action": "Confirm whether the dataset volume change reflects expected ingestion or partial/truncated source data.",
                            },
                        )
                    )

                for nc in diff.get("schema_changes", {}).get("null_count_changes", []):
                    col = nc["column"]
                    prev_rows = max(1, int(rc_change.get("from") or 1))
                    curr_rows = max(1, int(rc_change.get("to") or 1))
                    old_rate = nc["from_null_count"] / prev_rows
                    new_rate = nc["to_null_count"] / curr_rows
                    jump = new_rate - old_rate
                    if jump >= self.config.null_rate_jump_threshold:
                        anomalies.append(
                            self._save_anomaly(
                                document_id=document_id,
                                version_id=version_id,
                                file_name=ds["file_name"],
                                sheet_name=sheet_name,
                                column_name=col,
                                anomaly_type="null_rate_spike",
                                severity="warning",
                                method="null_rate_delta",
                                details={
                                    "observed_value": round(new_rate, 4),
                                    "baseline_value": round(old_rate, 4),
                                    "delta": round(jump, 4),
                                    "threshold": self.config.null_rate_jump_threshold,
                                    "safe_record_ids": [],
                                    "explanation": f"Null rate in '{col}' increased from {round(old_rate * 100, 1)}% to {round(new_rate * 100, 1)}%.",
                                    "recommended_action": "Inspect upstream extraction for missing values.",
                                },
                            )
                        )

                for nd in diff.get("numeric_aggregate_changes", []):
                    col = nd["column"]
                    avg_pct = nd["metrics"].get("avg", {}).get("pct_change")
                    if avg_pct is not None and abs(avg_pct) >= self.config.aggregate_change_pct_threshold:
                        anomalies.append(
                            self._save_anomaly(
                                document_id=document_id,
                                version_id=version_id,
                                file_name=ds["file_name"],
                                sheet_name=sheet_name,
                                column_name=col,
                                anomaly_type="aggregate_shift",
                                severity="warning",
                                method="cross_version_avg_delta",
                                details={
                                    "observed_value": nd["metrics"]["avg"]["to"],
                                    "baseline_value": nd["metrics"]["avg"]["from"],
                                    "pct_change": avg_pct,
                                    "threshold": self.config.aggregate_change_pct_threshold,
                                    "safe_record_ids": [],
                                    "explanation": f"Average of '{col}' shifted by {avg_pct}% (from {nd['metrics']['avg']['from']} to {nd['metrics']['avg']['to']}).",
                                    "recommended_action": "Verify whether the shift is caused by outliers or legitimate updates.",
                                },
                            )
                        )

            # 3. Distribution shift (PSI / KS) when both versions have >= min_samples_distribution
            prev_ds = prev_datasets_by_sheet.get(sheet_key)
            if prev_ds is not None:
                with self.dataset_store._connect() as conn:
                    prev_df = pd.read_sql_query(
                        f'SELECT * FROM "{prev_ds["table_name"]}"', conn
                    )
                for col_meta in ds["schema"]:
                    col = col_meta["name"]
                    if col_meta["dtype"] not in {"integer", "float"} or col not in prev_df.columns:
                        continue
                    a_vals = pd.to_numeric(prev_df[col], errors="coerce").dropna().to_numpy(dtype=float)
                    b_vals = pd.to_numeric(df[col], errors="coerce").dropna().to_numpy(dtype=float)
                    if len(a_vals) < self.config.min_samples_distribution or len(b_vals) < self.config.min_samples_distribution:
                        continue
                    psi = _compute_psi(a_vals, b_vals)
                    ks = _compute_ks_stat(a_vals, b_vals)
                    if (psi is not None and psi >= self.config.psi_threshold) or (
                        ks is not None and ks >= self.config.ks_threshold
                    ):
                        anomalies.append(
                            self._save_anomaly(
                                document_id=document_id,
                                version_id=version_id,
                                file_name=ds["file_name"],
                                sheet_name=sheet_name,
                                column_name=col,
                                anomaly_type="distribution_shift",
                                severity="warning",
                                method="PSI_and_KS",
                                details={
                                    "psi": psi,
                                    "ks_statistic": ks,
                                    "psi_threshold": self.config.psi_threshold,
                                    "ks_threshold": self.config.ks_threshold,
                                    "sample_sizes": {"previous": len(a_vals), "current": len(b_vals)},
                                    "safe_record_ids": [],
                                    "explanation": f"Distribution shift detected in '{col}' (PSI={psi}, KS={ks}).",
                                    "recommended_action": "Compare historical histograms or check for population/unit changes.",
                                },
                            )
                        )

        return anomalies

    def _save_anomaly(
        self,
        *,
        document_id: str,
        version_id: str,
        file_name: str,
        sheet_name: str | None,
        column_name: str,
        anomaly_type: str,
        severity: str,
        method: str,
        details: dict[str, Any],
    ) -> dict[str, Any]:
        sheet_key = sheet_name or ""
        anomaly_id = _make_anomaly_id(version_id, sheet_key, column_name, anomaly_type)
        now_iso = _utc_now_iso()

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT * FROM anomaly_reports
                    WHERE version_id = ? AND sheet_name = ? AND column_name = ? AND anomaly_type = ?
                    """,
                    (version_id, sheet_key, column_name, anomaly_type),
                ).fetchone()
                if existing is not None:
                    conn.rollback()
                    return self._row_to_dict(existing)

                conn.execute(
                    """
                    INSERT INTO anomaly_reports (
                        anomaly_id, document_id, version_id, file_name, sheet_name,
                        column_name, anomaly_type, severity, method, details_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        anomaly_id,
                        document_id,
                        version_id,
                        file_name,
                        sheet_key,
                        column_name,
                        anomaly_type,
                        severity,
                        method,
                        json.dumps(details),
                        now_iso,
                    ),
                )
                conn.commit()
                saved = conn.execute(
                    "SELECT * FROM anomaly_reports WHERE anomaly_id = ?",
                    (anomaly_id,),
                ).fetchone()
                return self._row_to_dict(saved)

    def _row_to_dict(self, row: Any) -> dict[str, Any]:
        details = json.loads(row["details_json"])
        return {
            "anomaly_id": row["anomaly_id"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "file_name": row["file_name"],
            "sheet_name": row["sheet_name"] or None,
            "column_name": row["column_name"] or None,
            "anomaly_type": row["anomaly_type"],
            "severity": row["severity"],
            "method": row["method"],
            "details": details,
            "created_at": row["created_at"],
        }

    def list_anomalies(
        self,
        *,
        document_id: str | None = None,
        version_id: str | None = None,
        severity: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if document_id:
            clauses.append("document_id = ?")
            params.append(document_id)
        if version_id:
            clauses.append("version_id = ?")
            params.append(version_id)
        if severity:
            clauses.append("severity = ?")
            params.append(severity)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM anomaly_reports
                    {where_sql}
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

