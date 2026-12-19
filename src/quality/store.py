"""
Persistent SQLite Data Quality Store (Phase 9.1–9.4)

Stores immutable version-specific quality reports, configurable per-dataset rules,
schema drift reports, statistical anomaly reports, and quality alerts in `data_quality.db`.
Uses WAL mode, RLock, BEGIN IMMEDIATE transactions, indexes, and owner/heartbeat
safe recovery for incomplete quality assessments.
"""

import hashlib
import json
import os
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.quality.config import normalize_dataset_rules

_QUALITY_LOCKS_GUARD = threading.Lock()
_QUALITY_LOCKS: dict[str, threading.RLock] = {}


def _get_quality_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _QUALITY_LOCKS_GUARD:
        if resolved not in _QUALITY_LOCKS:
            _QUALITY_LOCKS[resolved] = threading.RLock()
        return _QUALITY_LOCKS[resolved]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _make_report_id(version_id: str, sheet_name: str | None) -> str:
    raw = f"qr::{version_id}::{sheet_name or ''}"
    return f"qr_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


class DataQualityStore:
    """Thread-safe & cross-process-safe SQLite store for all Phase 9 quality data."""

    def __init__(self, db_path: str | Path = "data_quality.db") -> None:
        self.db_path = str(db_path)
        self._lock = _get_quality_lock(self.db_path)
        self._owner_id = f"pid_{os.getpid()}_{uuid.uuid4().hex[:8]}"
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
                    CREATE TABLE IF NOT EXISTS quality_reports (
                        report_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        version_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        source_category TEXT NOT NULL,
                        file_type TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        overall_score REAL,
                        status TEXT NOT NULL,
                        dimensions_json TEXT NOT NULL,
                        issues_json TEXT NOT NULL,
                        issue_counts_json TEXT NOT NULL,
                        affected_columns_json TEXT NOT NULL,
                        null_percentages_json TEXT NOT NULL,
                        methodology_json TEXT NOT NULL,
                        rule_config_version TEXT NOT NULL,
                        processing_state TEXT NOT NULL DEFAULT 'completed',
                        owner_id TEXT,
                        heartbeat_at TEXT,
                        created_at TEXT NOT NULL,
                        UNIQUE(version_id, sheet_name)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dataset_quality_rules (
                        document_id TEXT PRIMARY KEY,
                        rules_json TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS schema_drift_reports (
                        drift_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        from_version_id TEXT NOT NULL,
                        to_version_id TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        is_breaking INTEGER NOT NULL DEFAULT 0,
                        drift_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        UNIQUE(from_version_id, to_version_id, sheet_name)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS anomaly_reports (
                        anomaly_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        version_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        column_name TEXT NOT NULL DEFAULT '',
                        anomaly_type TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        method TEXT NOT NULL,
                        details_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        UNIQUE(version_id, sheet_name, column_name, anomaly_type)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS quality_alerts (
                        alert_id TEXT PRIMARY KEY,
                        document_id TEXT NOT NULL,
                        version_id TEXT NOT NULL,
                        file_name TEXT NOT NULL,
                        sheet_name TEXT NOT NULL DEFAULT '',
                        source_type TEXT NOT NULL,
                        severity TEXT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'open',
                        title TEXT NOT NULL,
                        details_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS quality_alert_audit (
                        audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        alert_id TEXT NOT NULL,
                        from_state TEXT,
                        to_state TEXT NOT NULL,
                        actor TEXT NOT NULL,
                        note TEXT,
                        changed_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_qr_doc_id ON quality_reports(document_id)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_qr_ver_id ON quality_reports(version_id)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_drift_ver ON schema_drift_reports(to_version_id)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_anom_ver ON anomaly_reports(version_id)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_alerts_state ON quality_alerts(state, severity)"
                )
                conn.commit()

    def set_dataset_rules(self, document_id: str, rules: dict[str, Any]) -> dict[str, Any]:
        normalized = normalize_dataset_rules(rules)
        now_iso = _utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO dataset_quality_rules (document_id, rules_json, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(document_id) DO UPDATE SET
                        rules_json = excluded.rules_json,
                        updated_at = excluded.updated_at
                    """,
                    (document_id, json.dumps(normalized), now_iso),
                )
                conn.commit()
        return {"document_id": document_id, "rules": normalized, "updated_at": now_iso}

    def get_dataset_rules(self, document_id: str) -> dict[str, Any]:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT rules_json FROM dataset_quality_rules WHERE document_id = ?",
                    (document_id,),
                ).fetchone()
        if row is None:
            return normalize_dataset_rules({})
        return normalize_dataset_rules(json.loads(row["rules_json"]))

    def _row_to_report(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "report_id": row["report_id"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "file_name": row["file_name"],
            "source_category": row["source_category"],
            "file_type": row["file_type"],
            "sheet_name": row["sheet_name"] or None,
            "overall_score": row["overall_score"],
            "status": row["status"],
            "dimensions": json.loads(row["dimensions_json"]),
            "issues": json.loads(row["issues_json"]),
            "issue_counts": json.loads(row["issue_counts_json"]),
            "affected_columns": json.loads(row["affected_columns_json"]),
            "null_percentages": json.loads(row["null_percentages_json"]),
            "methodology": json.loads(row["methodology_json"]),
            "rule_config_version": row["rule_config_version"],
            "processing_state": row["processing_state"],
            "created_at": row["created_at"],
        }

    def save_quality_report(self, report: dict[str, Any]) -> dict[str, Any]:
        """Idempotently persist an immutable version-specific quality report."""
        sheet_key = report.get("sheet_name") or ""
        version_id = report["version_id"]
        report_id = _make_report_id(version_id, sheet_key)
        now_iso = _utc_now_iso()

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT * FROM quality_reports WHERE version_id = ? AND sheet_name = ?",
                    (version_id, sheet_key),
                ).fetchone()
                if existing is not None and existing["processing_state"] == "completed":
                    conn.rollback()
                    return self._row_to_report(existing)

                conn.execute(
                    """
                    INSERT INTO quality_reports (
                        report_id, document_id, version_id, file_name,
                        source_category, file_type, sheet_name,
                        overall_score, status, dimensions_json, issues_json,
                        issue_counts_json, affected_columns_json, null_percentages_json,
                        methodology_json, rule_config_version,
                        processing_state, owner_id, heartbeat_at, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'completed', ?, ?, ?)
                    ON CONFLICT(version_id, sheet_name) DO UPDATE SET
                        overall_score = excluded.overall_score,
                        status = excluded.status,
                        dimensions_json = excluded.dimensions_json,
                        issues_json = excluded.issues_json,
                        issue_counts_json = excluded.issue_counts_json,
                        affected_columns_json = excluded.affected_columns_json,
                        null_percentages_json = excluded.null_percentages_json,
                        methodology_json = excluded.methodology_json,
                        processing_state = 'completed',
                        heartbeat_at = excluded.heartbeat_at
                    """,
                    (
                        report_id,
                        report["document_id"],
                        version_id,
                        report["file_name"],
                        report["source_category"],
                        report["file_type"],
                        sheet_key,
                        report["overall_score"],
                        report["status"],
                        json.dumps(report["dimensions"]),
                        json.dumps(report["issues"]),
                        json.dumps(report["issue_counts"]),
                        json.dumps(report["affected_columns"]),
                        json.dumps(report["null_percentages"]),
                        json.dumps(report["methodology"]),
                        report["rule_config_version"],
                        self._owner_id,
                        now_iso,
                        now_iso,
                    ),
                )
                conn.commit()
                saved = conn.execute(
                    "SELECT * FROM quality_reports WHERE report_id = ?",
                    (report_id,),
                ).fetchone()
                return self._row_to_report(saved)

    def get_reports_for_versions(self, version_ids: list[str]) -> list[dict[str, Any]]:
        if not version_ids:
            return []
        placeholders = ",".join("?" for _ in version_ids)
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM quality_reports
                    WHERE version_id IN ({placeholders})
                    ORDER BY created_at DESC
                    """,
                    version_ids,
                ).fetchall()
        return [self._row_to_report(r) for r in rows]

    def start_assessment(
        self,
        *,
        document_id: str,
        version_id: str,
        file_name: str,
        source_category: str,
        file_type: str,
        sheet_name: str | None = None,
        owner_id: str | None = None,
    ) -> str:
        """Record an in-progress quality assessment with owner & heartbeat."""
        sheet_key = sheet_name or ""
        report_id = _make_report_id(version_id, sheet_key)
        now_iso = _utc_now_iso()
        eff_owner = owner_id or self._owner_id

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO quality_reports (
                        report_id, document_id, version_id, file_name,
                        source_category, file_type, sheet_name,
                        overall_score, status, dimensions_json, issues_json,
                        issue_counts_json, affected_columns_json, null_percentages_json,
                        methodology_json, rule_config_version,
                        processing_state, owner_id, heartbeat_at, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'Unassessed', '{}', '[]', '{}', '[]', '{}', '{}', '1.0.0', 'in_progress', ?, ?, ?)
                    """,
                    (
                        report_id,
                        document_id,
                        version_id,
                        file_name,
                        source_category,
                        file_type,
                        sheet_key,
                        eff_owner,
                        now_iso,
                        now_iso,
                    ),
                )
                conn.commit()
        return report_id

    def heartbeat_assessment(self, report_id: str, owner_id: str | None = None) -> None:
        """Refresh heartbeat_at so long-running assessments are never treated as stale."""
        now_iso = _utc_now_iso()
        eff_owner = owner_id or self._owner_id
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE quality_reports
                    SET heartbeat_at = ?
                    WHERE report_id = ? AND processing_state = 'in_progress' AND owner_id = ?
                    """,
                    (now_iso, report_id, eff_owner),
                )
                conn.commit()

    def recover_incomplete_assessments(self, stale_heartbeat_seconds: float = 300.0) -> int:
        """
        Mark only truly stale `in_progress` assessments (whose heartbeat_at is older
        than `stale_heartbeat_seconds`) as `failed` so active long-running tasks
        updating their heartbeat are never prematurely marked failed.
        """
        now_dt = datetime.now(timezone.utc)
        recovered = 0
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    "SELECT report_id, heartbeat_at, created_at FROM quality_reports WHERE processing_state = 'in_progress'"
                ).fetchall()
                for row in rows:
                    hb_str = row["heartbeat_at"] or row["created_at"]
                    hb_dt = datetime.fromisoformat(hb_str.replace("Z", "+00:00"))
                    if (now_dt - hb_dt).total_seconds() >= stale_heartbeat_seconds:
                        conn.execute(
                            "UPDATE quality_reports SET processing_state = 'failed' WHERE report_id = ?",
                            (row["report_id"],),
                        )
                        recovered += 1
                conn.commit()
        return recovered

    def list_reports(
        self,
        *,
        document_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if document_id:
            clauses.append("document_id = ?")
            params.append(document_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))

        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM quality_reports
                    {where_sql}
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_report(r) for r in rows]

    def start_assessment(
        self,
        *,
        document_id: str,
        version_id: str,
        file_name: str,
        source_category: str,
        file_type: str,
        sheet_name: str | None = None,
        owner_id: str | None = None,
    ) -> str:
        """Record an in-progress quality assessment with owner & heartbeat."""
        sheet_key = sheet_name or ""
        report_id = _make_report_id(version_id, sheet_key)
        now_iso = _utc_now_iso()
        eff_owner = owner_id or self._owner_id

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO quality_reports (
                        report_id, document_id, version_id, file_name,
                        source_category, file_type, sheet_name,
                        overall_score, status, dimensions_json, issues_json,
                        issue_counts_json, affected_columns_json, null_percentages_json,
                        methodology_json, rule_config_version,
                        processing_state, owner_id, heartbeat_at, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'Unassessed', '{}', '[]', '{}', '[]', '{}', '{}', '1.0.0', 'in_progress', ?, ?, ?)
                    """,
                    (
                        report_id,
                        document_id,
                        version_id,
                        file_name,
                        source_category,
                        file_type,
                        sheet_key,
                        eff_owner,
                        now_iso,
                        now_iso,
                    ),
                )
                conn.commit()
        return report_id

    def heartbeat_assessment(self, report_id: str, owner_id: str | None = None) -> None:
        """Refresh heartbeat_at so long-running assessments are never treated as stale."""
        now_iso = _utc_now_iso()
        eff_owner = owner_id or self._owner_id
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE quality_reports
                    SET heartbeat_at = ?
                    WHERE report_id = ? AND processing_state = 'in_progress' AND owner_id = ?
                    """,
                    (now_iso, report_id, eff_owner),
                )
                conn.commit()

    def recover_incomplete_assessments(self, stale_heartbeat_seconds: float = 300.0) -> int:
        """
        Mark only truly stale `in_progress` assessments (whose heartbeat_at is older
        than `stale_heartbeat_seconds`) as `failed` so active long-running tasks
        updating their heartbeat are never prematurely marked failed.
        """
        now_dt = datetime.now(timezone.utc)
        recovered = 0
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute(
                    "SELECT report_id, heartbeat_at, created_at FROM quality_reports WHERE processing_state = 'in_progress'"
                ).fetchall()
                for row in rows:
                    hb_str = row["heartbeat_at"] or row["created_at"]
                    hb_dt = datetime.fromisoformat(hb_str.replace("Z", "+00:00"))
                    if (now_dt - hb_dt).total_seconds() >= stale_heartbeat_seconds:
                        conn.execute(
                            "UPDATE quality_reports SET processing_state = 'failed' WHERE report_id = ?",
                            (row["report_id"],),
                        )
                        recovered += 1
                conn.commit()
        return recovered

