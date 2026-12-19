"""
SQLite Structured Dataset Store (Phase 7.2)

Stores each ingested CSV dataset, Excel sheet, and JSON dataset as an
immutable versioned SQLite table in `structured_data.db`, alongside a
`dataset_catalog` tracking schema, validation reports, and version status.
"""

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

_DB_LOCKS_GUARD = threading.Lock()
_DB_LOCKS: dict[str, threading.RLock] = {}


def _get_db_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _DB_LOCKS_GUARD:
        if resolved not in _DB_LOCKS:
            _DB_LOCKS[resolved] = threading.RLock()
        return _DB_LOCKS[resolved]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_dataset_id(version_id: str, sheet_name: str | None = None) -> str:
    """Create a deterministic dataset_id for a (version_id, sheet_name) pair."""
    raw = f"{version_id}::{sheet_name or ''}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"dset_{digest}"


def make_safe_table_name(version_id: str, sheet_name: str | None = None) -> str:
    """
    Generate a safe, strictly alphanumeric SQLite table name (`ds_<16_hex>`).
    Never interpolates untrusted filenames or sheet names into SQL identifiers.
    """
    raw = f"{version_id}::{sheet_name or ''}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"ds_{digest}"


class DatasetStore:
    """Manages immutable versioned structured tables and catalog metadata in SQLite."""

    def __init__(self, db_path: str | Path = "structured_data.db") -> None:
        self.db_path = str(db_path)
        self._lock = _get_db_lock(self.db_path)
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
                    CREATE TABLE IF NOT EXISTS dataset_catalog (
                        dataset_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        version_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        file_type TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        table_name TEXT UNIQUE NOT NULL,
                        row_count INTEGER NOT NULL,
                        column_count INTEGER NOT NULL,
                        schema_json TEXT NOT NULL,
                        validation_json TEXT NOT NULL,
                        content_hash TEXT NOT NULL,
                        is_current INTEGER NOT NULL DEFAULT 1,
                        status TEXT NOT NULL DEFAULT 'active',
                        created_at TEXT NOT NULL,
                        UNIQUE(version_id, sheet_name)
                    )
                    """
                )
                conn.commit()

    def _row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "dataset_id": row["dataset_id"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "file_name": row["file_name"],
            "file_type": row["file_type"],
            "sheet_name": row["sheet_name"] or None,
            "table_name": row["table_name"],
            "row_count": row["row_count"],
            "column_count": row["column_count"],
            "schema": json.loads(row["schema_json"]),
            "validation": json.loads(row["validation_json"]),
            "content_hash": row["content_hash"],
            "is_current": bool(row["is_current"]),
            "status": row["status"],
            "created_at": row["created_at"],
        }

    def register_dataset(
        self,
        dataset: dict[str, Any],
        document_id: str,
        version_id: str,
        is_current: bool = True,
        status: str = "active",
    ) -> dict[str, Any]:
        """
        Store a DataFrame into an immutable versioned SQLite table and register
        its metadata in `dataset_catalog`.

        Idempotent on (version_id, sheet_name): concurrent or duplicate calls
        return {"action": "exists", "dataset": ...} without overwriting data.
        """
        sheet_key = dataset.get("sheet_name") or ""
        dataset_id = make_dataset_id(version_id, sheet_key)
        table_name = make_safe_table_name(version_id, sheet_key)
        df: pd.DataFrame = dataset["dataframe"]

        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT * FROM dataset_catalog
                    WHERE version_id = ? AND sheet_name = ?
                    """,
                    (version_id, sheet_key),
                ).fetchone()

                if existing is not None:
                    conn.rollback()
                    return {
                        "action": "exists",
                        "dataset": self._row_to_dict(existing),
                    }

                # Write DataFrame to its own immutable table
                df.to_sql(table_name, conn, if_exists="fail", index=False)

                now_iso = _utc_now_iso()
                val = dataset["validation"]
                conn.execute(
                    """
                    INSERT INTO dataset_catalog (
                        dataset_id, document_id, version_id, file_name, file_type,
                        sheet_name, table_name, row_count, column_count,
                        schema_json, validation_json, content_hash,
                        is_current, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        dataset_id,
                        document_id,
                        version_id,
                        dataset["file_name"],
                        dataset["file_type"],
                        sheet_key,
                        table_name,
                        val["row_count"],
                        val["column_count"],
                        json.dumps(dataset["schema"], ensure_ascii=False),
                        json.dumps(val, ensure_ascii=False),
                        dataset["content_hash"],
                        1 if is_current else 0,
                        status,
                        now_iso,
                    ),
                )
                conn.commit()

                created_row = conn.execute(
                    "SELECT * FROM dataset_catalog WHERE dataset_id = ?",
                    (dataset_id,),
                ).fetchone()
                return {
                    "action": "created",
                    "dataset": self._row_to_dict(created_row),
                }
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def register_datasets(
        self,
        datasets: list[dict[str, Any]],
        document_id: str,
        version_id: str,
        is_current: bool = True,
        status: str = "active",
    ) -> list[dict[str, Any]]:
        """Register all sheets/tables belonging to a single document version."""
        return [
            self.register_dataset(
                ds,
                document_id=document_id,
                version_id=version_id,
                is_current=is_current,
                status=status,
            )
            for ds in datasets
        ]

    def sync_version_status(
        self,
        version_id: str,
        is_current: bool,
        status: str | None = None,
    ) -> int:
        """
        Update is_current (and optionally status, e.g., 'deleted') on catalog rows
        for a superseded or soft-deleted version without removing historical tables.
        """
        with self._lock:
            with self._connect() as conn:
                if status is not None:
                    cur = conn.execute(
                        """
                        UPDATE dataset_catalog
                        SET is_current = ?, status = ?
                        WHERE version_id = ?
                        """,
                        (1 if is_current else 0, status, version_id),
                    )
                else:
                    cur = conn.execute(
                        """
                        UPDATE dataset_catalog
                        SET is_current = ?
                        WHERE version_id = ?
                        """,
                        (1 if is_current else 0, version_id),
                    )
                conn.commit()
                return cur.rowcount

    def get_dataset_metadata(self, dataset_id: str) -> dict[str, Any] | None:
        """Retrieve catalog metadata for a single dataset_id."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM dataset_catalog WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
        return self._row_to_dict(row) if row is not None else None

    def list_datasets(
        self,
        current_only: bool = True,
        document_id: str | None = None,
        file_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """List registered datasets, optionally filtered by current status or document."""
        query = "SELECT * FROM dataset_catalog WHERE 1=1"
        params: list[Any] = []

        if current_only:
            query += " AND is_current = 1 AND status = 'active'"
        if document_id is not None and document_id.strip():
            query += " AND document_id = ?"
            params.append(document_id.strip())
        if file_name is not None and file_name.strip():
            query += " AND file_name = ?"
            params.append(file_name.strip())

        query += " ORDER BY created_at DESC, file_name ASC, sheet_name ASC"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_dict(row) for row in rows]

    def get_datasets_for_versions(
        self,
        version_ids: list[str],
    ) -> list[dict[str, Any]]:
        """
        Retrieve catalog metadata for a list of version_ids (for example,
        resolved by VersionStore.get_versions_for_query()).
        """
        if not version_ids:
            return []
        placeholders = ", ".join("?" for _ in version_ids)
        query = f"""
            SELECT * FROM dataset_catalog
            WHERE version_id IN ({placeholders})
            ORDER BY created_at DESC, file_name ASC, sheet_name ASC
        """
        with self._connect() as conn:
            rows = conn.execute(query, version_ids).fetchall()
        return [self._row_to_dict(row) for row in rows]

    def read_table_as_dataframe(
        self,
        table_name: str,
        limit: int | None = None,
    ) -> pd.DataFrame:
        """
        Safely read a cataloged dataset table into a pandas DataFrame.
        Rejects any table_name not present in `dataset_catalog`.
        """
        with self._connect() as conn:
            catalog_row = conn.execute(
                "SELECT table_name FROM dataset_catalog WHERE table_name = ?",
                (table_name,),
            ).fetchone()
            if catalog_row is None:
                raise ValueError(f"Unregistered dataset table: '{table_name}'")

            verified_name = catalog_row["table_name"]
            sql = f'SELECT * FROM "{verified_name}"'
            if limit is not None:
                if limit <= 0:
                    raise ValueError("limit must be greater than 0.")
                sql += f" LIMIT {int(limit)}"
            return pd.read_sql_query(sql, conn)

    def permanently_delete_document(self, document_id: str) -> int:
        """Drop physical tables and remove catalog/diff rows for `document_id`."""
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    "SELECT table_name FROM dataset_catalog WHERE document_id = ?",
                    (document_id,),
                ).fetchall()
                for row in rows:
                    conn.execute(f'DROP TABLE IF EXISTS "{row["table_name"]}"')
                conn.execute(
                    "DELETE FROM dataset_catalog WHERE document_id = ?",
                    (document_id,),
                )
                has_diff_tbl = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='dataset_version_diffs'"
                ).fetchone()
                if has_diff_tbl:
                    conn.execute(
                        "DELETE FROM dataset_version_diffs WHERE document_id = ?",
                        (document_id,),
                    )
                conn.commit()
        return len(rows)

    def permanently_delete_version(self, version_id: str) -> int:
        """Drop physical tables and remove catalog/diff rows for a single `version_id`."""
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    "SELECT table_name FROM dataset_catalog WHERE version_id = ?",
                    (version_id,),
                ).fetchall()
                for row in rows:
                    conn.execute(f'DROP TABLE IF EXISTS "{row["table_name"]}"')
                conn.execute(
                    "DELETE FROM dataset_catalog WHERE version_id = ?",
                    (version_id,),
                )
                has_diff_tbl = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='dataset_version_diffs'"
                ).fetchone()
                if has_diff_tbl:
                    conn.execute(
                        "DELETE FROM dataset_version_diffs WHERE from_version_id = ? OR to_version_id = ?",
                        (version_id, version_id),
                    )
                conn.commit()
        return len(rows)

