"""
Automated Dataset Version Diff and Change Analytics (Phase 8.2)

Compares two versions of a structured dataset (CSV, XLSX sheet, JSON) using actual
SQLite records stored by `DatasetStore`, persists immutable diff reports in
`dataset_version_diffs`, and handles:
  - Configurable primary keys with uniqueness & completeness validation
  - Deterministic row-hash multiset fallback when no reliable key exists
  - Added / removed / modified / unchanged row counts & sample evidence
  - Added / removed columns, dtype changes, null-count changes
  - Numeric aggregate deltas (SUM, AVG, MIN, MAX, COUNT) with zero-denominator safety
  - Suspected column renames flagged as unconfirmed unless explicitly mapped
"""

import hashlib
import json
import sqlite3
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore

_DIFF_LOCKS_GUARD = threading.Lock()
_DIFF_LOCKS: dict[str, threading.RLock] = {}

NUMERIC_DTYPES = {"integer", "float", "numeric", "int64", "float64"}


def _get_diff_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _DIFF_LOCKS_GUARD:
        if resolved not in _DIFF_LOCKS:
            _DIFF_LOCKS[resolved] = threading.RLock()
        return _DIFF_LOCKS[resolved]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _make_diff_id(from_version_id: str, to_version_id: str, sheet_name: str | None) -> str:
    raw = f"{from_version_id}->{to_version_id}::{sheet_name or ''}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"diff_{digest}"


def _normalize_cell(val: Any) -> Any:
    if val is None or (isinstance(val, float) and pd.isna(val)) or pd.isna(val):
        return None
    if isinstance(val, (int, float, bool, str)):
        return val
    return str(val)


def _row_hash(row_dict: dict[str, Any], columns: list[str]) -> str:
    canonical = {col: _normalize_cell(row_dict.get(col)) for col in columns}
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _safe_pct_change(old_val: float | int | None, new_val: float | int | None) -> float | None:
    if old_val is None or new_val is None:
        return None
    if old_val == 0:
        return None
    return round(((float(new_val) - float(old_val)) / abs(float(old_val))) * 100.0, 4)


def _compute_numeric_stats(df: pd.DataFrame, col_name: str) -> dict[str, float | int | None]:
    if col_name not in df.columns or df.empty:
        return {"count": 0, "sum": None, "avg": None, "min": None, "max": None}
    series = pd.to_numeric(df[col_name], errors="coerce").dropna()
    if series.empty:
        return {"count": 0, "sum": None, "avg": None, "min": None, "max": None}
    return {
        "count": int(series.count()),
        "sum": round(float(series.sum()), 6),
        "avg": round(float(series.mean()), 6),
        "min": round(float(series.min()), 6),
        "max": round(float(series.max()), 6),
    }


def _validate_primary_key(
    df_from: pd.DataFrame,
    df_to: pd.DataFrame,
    key_cols: list[str],
) -> tuple[bool, str | None]:
    if not key_cols:
        return False, "No primary key columns specified."
    for col in key_cols:
        if col not in df_from.columns or col not in df_to.columns:
            return False, f"Key column '{col}' is missing in one of the versions."
        if df_from[col].isna().any() or df_to[col].isna().any():
            return False, f"Key column '{col}' contains null values."
    if df_from.duplicated(subset=key_cols).any():
        return False, f"Key {key_cols} has duplicate values in the previous version."
    if df_to.duplicated(subset=key_cols).any():
        return False, f"Key {key_cols} has duplicate values in the new version."
    return True, None


def _auto_detect_primary_key(df_from: pd.DataFrame, df_to: pd.DataFrame) -> list[str] | None:
    """
    Auto-detect a reliable single-column primary key only if an `id`-like column
    is present, non-null, and unique in both versions.
    """
    common = [c for c in df_from.columns if c in df_to.columns]
    preferred = [
        c for c in common
        if c.lower() in {"id", "employee_id", "emp_id", "record_id", "uuid", "key"}
        or c.lower().endswith("_id")
    ]
    for col in preferred:
        ok, _ = _validate_primary_key(df_from, df_to, [col])
        if ok:
            return [col]
    return None


class VersionDiffStore:
    """
    Computes and persists immutable dataset version-pair diff reports in SQLite.
    """

    def __init__(
        self,
        dataset_store: DatasetStore,
        version_store: VersionStore,
        db_path: str | Path | None = None,
    ) -> None:
        self.dataset_store = dataset_store
        self.version_store = version_store
        self.db_path = str(db_path or dataset_store.db_path)
        self._lock = _get_diff_lock(self.db_path)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dataset_version_diffs (
                        diff_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        from_dataset_id TEXT NOT NULL,
                        to_dataset_id TEXT NOT NULL,
                        from_version_id TEXT NOT NULL,
                        to_version_id TEXT NOT NULL,
                        from_version_number INTEGER,
                        to_version_number INTEGER,
                        comparison_methodology TEXT NOT NULL,
                        primary_key_json TEXT,
                        status TEXT NOT NULL DEFAULT 'completed',
                        diff_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        UNIQUE(from_version_id, to_version_id, sheet_name)
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_diffs_doc_id ON dataset_version_diffs(document_id)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_diffs_to_ver ON dataset_version_diffs(to_version_id)"
                )
                conn.commit()

    def _read_table_df(self, table_name: str) -> pd.DataFrame:
        with self.dataset_store._connect() as conn:
            return pd.read_sql_query(f'SELECT * FROM "{table_name}"', conn)

    def _row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        payload = json.loads(row["diff_json"])
        payload.update(
            {
                "diff_id": row["diff_id"],
                "document_id": row["document_id"],
                "file_name": row["file_name"],
                "sheet_name": row["sheet_name"] or None,
                "from_dataset_id": row["from_dataset_id"],
                "to_dataset_id": row["to_dataset_id"],
                "from_version_id": row["from_version_id"],
                "to_version_id": row["to_version_id"],
                "from_version_number": row["from_version_number"],
                "to_version_number": row["to_version_number"],
                "comparison_methodology": row["comparison_methodology"],
                "primary_key": json.loads(row["primary_key_json"]) if row["primary_key_json"] else None,
                "status": row["status"],
                "created_at": row["created_at"],
            }
        )
        return payload

    def compute_and_store_diff(
        self,
        *,
        from_dataset: dict[str, Any],
        to_dataset: dict[str, Any],
        primary_key: list[str] | str | None = None,
        column_mapping: dict[str, str] | None = None,
        sample_limit: int = 25,
    ) -> dict[str, Any]:
        """
        Idempotently compute and persist the diff between `from_dataset` and `to_dataset`.
        If the diff for (from_version_id, to_version_id, sheet_name) already exists,
        returns the persisted immutable report without recomputing or duplicating.
        """
        sheet_key = to_dataset.get("sheet_name") or from_dataset.get("sheet_name") or ""
        from_ver_id = from_dataset["version_id"]
        to_ver_id = to_dataset["version_id"]

        with self._lock:
            with self._connect() as conn:
                existing = conn.execute(
                    """
                    SELECT * FROM dataset_version_diffs
                    WHERE from_version_id = ? AND to_version_id = ? AND sheet_name = ?
                    """,
                    (from_ver_id, to_ver_id, sheet_key),
                ).fetchone()
                if existing is not None:
                    return self._row_to_dict(existing)

        df_from = self._read_table_df(from_dataset["table_name"])
        df_to = self._read_table_df(to_dataset["table_name"])

        if column_mapping:
            df_from = df_from.rename(columns=column_mapping)

        from_schema_map = {c["name"]: c for c in from_dataset["schema"]}
        to_schema_map = {c["name"]: c for c in to_dataset["schema"]}
        if column_mapping:
            from_schema_map = {
                column_mapping.get(k, k): v for k, v in from_schema_map.items()
            }

        from_cols = list(from_schema_map.keys())
        to_cols = list(to_schema_map.keys())
        added_columns = [c for c in to_cols if c not in from_schema_map]
        removed_columns = [c for c in from_cols if c not in to_schema_map]
        common_columns = [c for c in to_cols if c in from_schema_map]

        dtype_changes: list[dict[str, str]] = []
        null_count_changes: list[dict[str, Any]] = []
        for col in common_columns:
            old_t = from_schema_map[col]["dtype"]
            new_t = to_schema_map[col]["dtype"]
            if old_t != new_t:
                dtype_changes.append({"column": col, "from_dtype": old_t, "to_dtype": new_t})
            old_nulls = int(from_schema_map[col]["null_count"])
            new_nulls = int(to_schema_map[col]["null_count"])
            if old_nulls != new_nulls:
                null_count_changes.append(
                    {
                        "column": col,
                        "from_null_count": old_nulls,
                        "to_null_count": new_nulls,
                        "delta": new_nulls - old_nulls,
                    }
                )

        # Flag suspected column renames as unconfirmed unless explicitly mapped
        suspected_renames: list[dict[str, str]] = []
        if removed_columns and added_columns:
            for rem in removed_columns:
                rem_type = from_schema_map[rem]["dtype"]
                for add in added_columns:
                    if to_schema_map[add]["dtype"] == rem_type:
                        suspected_renames.append(
                            {
                                "from_column": rem,
                                "to_column": add,
                                "dtype": rem_type,
                                "confirmed": False,
                                "note": "Unconfirmed suspected rename (not mapped automatically).",
                            }
                        )

        # Numeric aggregate deltas
        numeric_deltas: list[dict[str, Any]] = []
        for col in common_columns:
            old_t = from_schema_map[col]["dtype"]
            new_t = to_schema_map[col]["dtype"]
            if old_t in NUMERIC_DTYPES or new_t in NUMERIC_DTYPES:
                old_stats = _compute_numeric_stats(df_from, col)
                new_stats = _compute_numeric_stats(df_to, col)
                if old_stats["count"] > 0 or new_stats["count"] > 0:
                    metrics: dict[str, Any] = {}
                    for m in ("sum", "avg", "min", "max", "count"):
                        ov = old_stats[m]
                        nv = new_stats[m]
                        abs_diff = (
                            round(float(nv) - float(ov), 6)
                            if ov is not None and nv is not None
                            else None
                        )
                        metrics[m] = {
                            "from": ov,
                            "to": nv,
                            "abs_diff": abs_diff,
                            "pct_change": _safe_pct_change(ov, nv),
                        }
                    numeric_deltas.append({"column": col, "metrics": metrics})

        # Primary key validation or row-hash multiset comparison
        requested_keys = (
            [primary_key]
            if isinstance(primary_key, str)
            else (list(primary_key) if primary_key else None)
        )
        used_keys: list[str] | None = None
        key_warning: str | None = None

        if requested_keys is not None:
            ok, reason = _validate_primary_key(df_from, df_to, requested_keys)
            if ok:
                used_keys = requested_keys
            else:
                key_warning = reason
        else:
            used_keys = _auto_detect_primary_key(df_from, df_to)

        added_rows_sample: list[dict[str, Any]] = []
        removed_rows_sample: list[dict[str, Any]] = []
        modified_rows_sample: list[dict[str, Any]] = []

        if used_keys:
            methodology = "primary_key"
            modified_status = "exact"

            def _key_tuple(row_dict: dict[str, Any]) -> tuple[Any, ...]:
                return tuple(_normalize_cell(row_dict.get(k)) for k in used_keys)

            from_records = {
                _key_tuple(r): r for r in df_from.to_dict(orient="records")
            }
            to_records = {
                _key_tuple(r): r for r in df_to.to_dict(orient="records")
            }

            added_keys = [k for k in to_records if k not in from_records]
            removed_keys = [k for k in from_records if k not in to_records]
            shared_keys = [k for k in to_records if k in from_records]

            added_count = len(added_keys)
            removed_count = len(removed_keys)
            modified_count = 0
            unchanged_count = 0

            for k in added_keys[:sample_limit]:
                added_rows_sample.append(
                    {col: _normalize_cell(val) for col, val in to_records[k].items()}
                )
            for k in removed_keys[:sample_limit]:
                removed_rows_sample.append(
                    {col: _normalize_cell(val) for col, val in from_records[k].items()}
                )

            for k in shared_keys:
                old_r = from_records[k]
                new_r = to_records[k]
                changed_fields: dict[str, dict[str, Any]] = {}
                for col in common_columns:
                    ov = _normalize_cell(old_r.get(col))
                    nv = _normalize_cell(new_r.get(col))
                    if ov != nv:
                        changed_fields[col] = {"from": ov, "to": nv}
                if changed_fields or added_columns or removed_columns:
                    if changed_fields:
                        modified_count += 1
                        if len(modified_rows_sample) < sample_limit:
                            modified_rows_sample.append(
                                {
                                    "key": {col: _normalize_cell(new_r.get(col)) for col in used_keys},
                                    "changes": changed_fields,
                                }
                            )
                    else:
                        unchanged_count += 1
                else:
                    unchanged_count += 1
        else:
            methodology = "row_hash_multiset"
            modified_status = "unidentifiable_without_reliable_key"
            hash_cols = common_columns if common_columns else sorted(set(from_cols) | set(to_cols))

            from_hashes = Counter(
                _row_hash(r, hash_cols) for r in df_from.to_dict(orient="records")
            )
            to_hashes = Counter(
                _row_hash(r, hash_cols) for r in df_to.to_dict(orient="records")
            )

            unchanged_counter = from_hashes & to_hashes
            removed_counter = from_hashes - to_hashes
            added_counter = to_hashes - from_hashes

            unchanged_count = sum(unchanged_counter.values())
            removed_count = sum(removed_counter.values())
            added_count = sum(added_counter.values())
            modified_count = None

            # Collect samples for added/removed rows
            rem_needed = dict(removed_counter)
            for r in df_from.to_dict(orient="records"):
                if len(removed_rows_sample) >= sample_limit:
                    break
                h = _row_hash(r, hash_cols)
                if rem_needed.get(h, 0) > 0:
                    rem_needed[h] -= 1
                    removed_rows_sample.append(
                        {col: _normalize_cell(val) for col, val in r.items()}
                    )

            add_needed = dict(added_counter)
            for r in df_to.to_dict(orient="records"):
                if len(added_rows_sample) >= sample_limit:
                    break
                h = _row_hash(r, hash_cols)
                if add_needed.get(h, 0) > 0:
                    add_needed[h] -= 1
                    added_rows_sample.append(
                        {col: _normalize_cell(val) for col, val in r.items()}
                    )

        ver_map = {
            h["version_id"]: h
            for h in self.version_store.list_history(document_name=to_dataset["document_id"])
        }
        from_ver_num = ver_map.get(from_ver_id, {}).get("version_number")
        to_ver_num = ver_map.get(to_ver_id, {}).get("version_number")

        row_count_from = int(from_dataset["row_count"])
        row_count_to = int(to_dataset["row_count"])

        diff_payload = {
            "row_count_change": {
                "from": row_count_from,
                "to": row_count_to,
                "abs_diff": row_count_to - row_count_from,
                "pct_change": _safe_pct_change(row_count_from, row_count_to),
            },
            "row_changes": {
                "added_count": added_count,
                "removed_count": removed_count,
                "modified_count": modified_count,
                "unchanged_count": unchanged_count,
                "modified_rows_status": modified_status,
                "key_warning": key_warning,
            },
            "schema_changes": {
                "added_columns": added_columns,
                "removed_columns": removed_columns,
                "dtype_changes": dtype_changes,
                "null_count_changes": null_count_changes,
                "suspected_renames": suspected_renames,
            },
            "numeric_aggregate_changes": numeric_deltas,
            "samples": {
                "added_rows": added_rows_sample,
                "removed_rows": removed_rows_sample,
                "modified_rows": modified_rows_sample,
            },
        }

        diff_id = _make_diff_id(from_ver_id, to_ver_id, sheet_key)
        created_at = _utc_now_iso()

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT * FROM dataset_version_diffs
                    WHERE from_version_id = ? AND to_version_id = ? AND sheet_name = ?
                    """,
                    (from_ver_id, to_ver_id, sheet_key),
                ).fetchone()
                if existing is not None:
                    conn.rollback()
                    return self._row_to_dict(existing)

                conn.execute(
                    """
                    INSERT INTO dataset_version_diffs (
                        diff_id, document_id, file_name, sheet_name,
                        from_dataset_id, to_dataset_id,
                        from_version_id, to_version_id,
                        from_version_number, to_version_number,
                        comparison_methodology, primary_key_json,
                        status, diff_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'completed', ?, ?)
                    """,
                    (
                        diff_id,
                        to_dataset["document_id"],
                        to_dataset["file_name"],
                        sheet_key,
                        from_dataset["dataset_id"],
                        to_dataset["dataset_id"],
                        from_ver_id,
                        to_ver_id,
                        from_ver_num,
                        to_ver_num,
                        methodology,
                        json.dumps(used_keys) if used_keys else None,
                        json.dumps(diff_payload),
                        created_at,
                    ),
                )
                conn.commit()
                saved = conn.execute(
                    "SELECT * FROM dataset_version_diffs WHERE diff_id = ?",
                    (diff_id,),
                ).fetchone()
                return self._row_to_dict(saved)

    def compute_diffs_for_new_version(
        self,
        *,
        document_id: str,
        new_version_id: str,
        primary_key: list[str] | str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Compare all sheets of `new_version_id` against the immediately preceding
        version of `document_id` (ordered by version_number).
        """
        history = self.version_store.list_history(document_name=document_id)
        if len(history) < 2:
            return []

        ordered = sorted(history, key=lambda h: int(h.get("version_number") or 0))
        prev_ver = None
        for idx, h in enumerate(ordered):
            if h["version_id"] == new_version_id and idx > 0:
                prev_ver = ordered[idx - 1]
                break

        if prev_ver is None:
            return []

        prev_datasets = self.dataset_store.get_datasets_for_versions([prev_ver["version_id"]])
        new_datasets = self.dataset_store.get_datasets_for_versions([new_version_id])
        prev_by_sheet = {(d.get("sheet_name") or ""): d for d in prev_datasets}

        diffs: list[dict[str, Any]] = []
        for new_ds in new_datasets:
            sheet_key = new_ds.get("sheet_name") or ""
            prev_ds = prev_by_sheet.get(sheet_key)
            if prev_ds is not None:
                diffs.append(
                    self.compute_and_store_diff(
                        from_dataset=prev_ds,
                        to_dataset=new_ds,
                        primary_key=primary_key,
                    )
                )
        return diffs

    def list_diffs(
        self,
        *,
        document_id: str | None = None,
        to_version_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if document_id:
            clauses.append("document_id = ?")
            params.append(document_id)
        if to_version_id:
            clauses.append("to_version_id = ?")
            params.append(to_version_id)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 200)))

        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM dataset_version_diffs
                    {where_sql}
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def get_diff(self, diff_id: str) -> dict[str, Any] | None:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT * FROM dataset_version_diffs WHERE diff_id = ?",
                    (diff_id,),
                ).fetchone()
        return self._row_to_dict(row) if row is not None else None

    def record_failed_diff(
        self,
        *,
        from_dataset: dict[str, Any],
        to_dataset: dict[str, Any],
        error_message: str,
    ) -> dict[str, Any]:
        """
        Persist a `failed` diff record so transient diff computation errors
        can be retried/recovered later without blocking or corrupting ingestion.
        """
        sheet_key = to_dataset.get("sheet_name") or from_dataset.get("sheet_name") or ""
        from_ver_id = from_dataset["version_id"]
        to_ver_id = to_dataset["version_id"]
        diff_id = _make_diff_id(from_ver_id, to_ver_id, sheet_key)
        created_at = _utc_now_iso()
        payload = {"error": error_message[:500]}

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO dataset_version_diffs (
                        diff_id, document_id, file_name, sheet_name,
                        from_dataset_id, to_dataset_id,
                        from_version_id, to_version_id,
                        from_version_number, to_version_number,
                        comparison_methodology, primary_key_json,
                        status, diff_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 'failed', NULL, 'failed', ?, ?)
                    """,
                    (
                        diff_id,
                        to_dataset["document_id"],
                        to_dataset["file_name"],
                        sheet_key,
                        from_dataset["dataset_id"],
                        to_dataset["dataset_id"],
                        from_ver_id,
                        to_ver_id,
                        json.dumps(payload),
                        created_at,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM dataset_version_diffs WHERE diff_id = ?",
                    (diff_id,),
                ).fetchone()
        return self._row_to_dict(row)

    def retry_failed_diffs(
        self,
        *,
        document_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Retry all `failed` diff records (optionally filtered by document_id),
        replacing them with completed immutable diff reports on success.
        """
        with self._lock:
            with self._connect() as conn:
                if document_id:
                    failed_rows = conn.execute(
                        "SELECT * FROM dataset_version_diffs WHERE status = 'failed' AND document_id = ?",
                        (document_id,),
                    ).fetchall()
                else:
                    failed_rows = conn.execute(
                        "SELECT * FROM dataset_version_diffs WHERE status = 'failed'"
                    ).fetchall()

        recovered: list[dict[str, Any]] = []
        for row in failed_rows:
            from_ds = self.dataset_store.get_dataset_metadata(row["from_dataset_id"])
            to_ds = self.dataset_store.get_dataset_metadata(row["to_dataset_id"])
            if from_ds is None or to_ds is None:
                continue
            with self._lock:
                with self._connect() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(
                        "DELETE FROM dataset_version_diffs WHERE diff_id = ? AND status = 'failed'",
                        (row["diff_id"],),
                    )
                    conn.commit()
            recovered.append(
                self.compute_and_store_diff(from_dataset=from_ds, to_dataset=to_ds)
            )
        return recovered

