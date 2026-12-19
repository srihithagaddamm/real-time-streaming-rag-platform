"""
Quality Alert Store & Ingestion Policy Guardrails (Phase 9.4)

Manages persistent alerts (`open`, `acknowledged`, `resolved`, `dismissed`) with
deduplication and audit history, and evaluates the configurable ingestion policy
(`accept`, `accept_with_warning`, `quarantine`, `reject`).
"""

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from src.quality.store import DataQualityStore

VALID_ALERT_STATES = {"open", "acknowledged", "resolved", "dismissed"}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _make_alert_id(
    version_id: str,
    sheet_name: str | None,
    source_type: str,
    title: str,
) -> str:
    raw = f"alert::{version_id}::{sheet_name or ''}::{source_type}::{title}"
    return f"alt_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


def evaluate_ingestion_policy(
    *,
    quality_reports: list[dict[str, Any]],
    drift_reports: list[dict[str, Any]],
    anomalies: list[dict[str, Any]],
    policy_mode: str = "standard",
) -> dict[str, Any]:
    """
    Determine ingestion policy outcome:
      - `accept`
      - `accept_with_warning`
      - `quarantine`
      - `reject`

    Important invariant: NEVER quarantine a dataset solely for a statistical outlier.
    Only objectively unusable data or explicitly configured critical contract
    violations (or `strict` mode criticals) trigger quarantine/reject.
    """
    unusable_codes = {"empty_table", "pdf_read_error"}
    has_unusable = False
    has_critical_quality = False
    has_warning = False
    reasons: list[str] = []

    for rep in quality_reports:
        for issue in rep.get("issues", []):
            if issue.get("code") in unusable_codes:
                has_unusable = True
                reasons.append(issue["message"])
            elif issue.get("severity") == "critical":
                has_critical_quality = True
                reasons.append(issue["message"])
            elif issue.get("severity") == "warning":
                has_warning = True

        # If all pages of a PDF are empty, it is objectively unusable
        denom = rep.get("methodology", {}).get("denominators", {})
        if rep.get("source_category") == "unstructured":
            for issue in rep.get("issues", []):
                if issue.get("code") == "empty_pages" and issue.get("count", 0) >= denom.get("total_pages", 1):
                    has_unusable = True
                    reasons.append("All pages in document have zero extractable text.")

    has_breaking_drift = any(d.get("is_breaking") for d in drift_reports)
    if has_breaking_drift:
        reasons.append("Breaking schema drift detected against previous version.")
    elif any(d.get("severity") == "warning" for d in drift_reports):
        has_warning = True

    if anomalies:
        has_warning = True

    if policy_mode == "permissive":
        outcome = "accept_with_warning" if (has_unusable or has_critical_quality or has_breaking_drift or has_warning) else "accept"
    elif policy_mode == "strict":
        if has_unusable or has_critical_quality or has_breaking_drift:
            outcome = "quarantine"
        elif has_warning:
            outcome = "accept_with_warning"
        else:
            outcome = "accept"
    else:
        # standard policy
        if has_unusable or has_breaking_drift:
            outcome = "quarantine"
        elif has_critical_quality or has_warning:
            outcome = "accept_with_warning"
        else:
            outcome = "accept"

    return {
        "outcome": outcome,
        "policy_mode": policy_mode,
        "reasons": reasons,
    }


class QualityAlertStore:
    """Manages persistent deduplicated quality alerts and their audit history."""

    def __init__(self, quality_store: DataQualityStore) -> None:
        self.quality_store = quality_store

    def upsert_alert(
        self,
        *,
        document_id: str,
        version_id: str,
        file_name: str,
        sheet_name: str | None,
        source_type: str,
        severity: str,
        title: str,
        details: dict[str, Any],
    ) -> dict[str, Any]:
        sheet_key = sheet_name or ""
        alert_id = _make_alert_id(version_id, sheet_key, source_type, title)
        now_iso = _utc_now_iso()

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT * FROM quality_alerts WHERE alert_id = ?",
                    (alert_id,),
                ).fetchone()
                if existing is not None:
                    conn.rollback()
                    return self._row_to_dict(existing)

                conn.execute(
                    """
                    INSERT INTO quality_alerts (
                        alert_id, document_id, version_id, file_name, sheet_name,
                        source_type, severity, state, title, details_json,
                        created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?, ?)
                    """,
                    (
                        alert_id,
                        document_id,
                        version_id,
                        file_name,
                        sheet_key,
                        source_type,
                        severity,
                        title,
                        json.dumps(details),
                        now_iso,
                        now_iso,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO quality_alert_audit (
                        alert_id, from_state, to_state, actor, note, changed_at
                    )
                    VALUES (?, NULL, 'open', 'system', 'Alert created automatically', ?)
                    """,
                    (alert_id, now_iso),
                )
                conn.commit()
                saved = conn.execute(
                    "SELECT * FROM quality_alerts WHERE alert_id = ?",
                    (alert_id,),
                ).fetchone()
                return self._row_to_dict(saved)

    def create_alerts_for_ingestion(
        self,
        *,
        quality_reports: list[dict[str, Any]],
        drift_reports: list[dict[str, Any]],
        anomalies: list[dict[str, Any]],
        policy_result: dict[str, Any],
    ) -> list[dict[str, Any]]:
        created: list[dict[str, Any]] = []
        for rep in quality_reports:
            for issue in rep.get("issues", []):
                if issue.get("severity") in {"warning", "critical"}:
                    created.append(
                        self.upsert_alert(
                            document_id=rep["document_id"],
                            version_id=rep["version_id"],
                            file_name=rep["file_name"],
                            sheet_name=rep.get("sheet_name"),
                            source_type="quality_issue",
                            severity=issue["severity"],
                            title=f"{issue['code']}: {issue.get('column') or rep['file_name']}",
                            details={
                                "message": issue["message"],
                                "dimension": issue["dimension"],
                                "column": issue.get("column"),
                                "count": issue.get("count", 1),
                                "safe_record_ids": issue.get("safe_record_ids", []),
                            },
                        )
                    )

        for dr in drift_reports:
            if dr.get("severity") in {"warning", "critical"} or dr.get("is_breaking"):
                created.append(
                    self.upsert_alert(
                        document_id=dr["document_id"],
                        version_id=dr["to_version_id"],
                        file_name=dr["file_name"],
                        sheet_name=dr.get("sheet_name"),
                        source_type="schema_drift",
                        severity=dr["severity"],
                        title=f"Schema drift ({dr['severity']}) on {dr['file_name']}",
                        details={
                            "from_version_id": dr["from_version_id"],
                            "is_breaking": dr["is_breaking"],
                            "affected_fields": dr.get("affected_fields", []),
                            "changes": dr.get("changes", []),
                        },
                    )
                )

        for an in anomalies:
            created.append(
                self.upsert_alert(
                    document_id=an["document_id"],
                    version_id=an["version_id"],
                    file_name=an["file_name"],
                    sheet_name=an.get("sheet_name"),
                    source_type="anomaly",
                    severity=an["severity"],
                    title=f"{an['anomaly_type']}: {an.get('column_name') or an['file_name']}",
                    details=an["details"],
                )
            )

        if policy_result.get("outcome") in {"quarantine", "reject"} and quality_reports:
            rep0 = quality_reports[0]
            created.append(
                self.upsert_alert(
                    document_id=rep0["document_id"],
                    version_id=rep0["version_id"],
                    file_name=rep0["file_name"],
                    sheet_name=rep0.get("sheet_name"),
                    source_type="policy_quarantine",
                    severity="critical",
                    title=f"Version {policy_result['outcome']}d: {rep0['file_name']}",
                    details={"reasons": policy_result.get("reasons", [])},
                )
            )

        return created

    def transition_alert(
        self,
        *,
        alert_id: str,
        new_state: str,
        actor: str = "user",
        note: str | None = None,
    ) -> dict[str, Any] | None:
        if new_state not in VALID_ALERT_STATES:
            raise ValueError(f"Invalid alert state '{new_state}'. Must be one of {sorted(VALID_ALERT_STATES)}.")
        now_iso = _utc_now_iso()
        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT * FROM quality_alerts WHERE alert_id = ?",
                    (alert_id,),
                ).fetchone()
                if existing is None:
                    conn.rollback()
                    return None
                prev_state = existing["state"]
                conn.execute(
                    "UPDATE quality_alerts SET state = ?, updated_at = ? WHERE alert_id = ?",
                    (new_state, now_iso, alert_id),
                )
                conn.execute(
                    """
                    INSERT INTO quality_alert_audit (
                        alert_id, from_state, to_state, actor, note, changed_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (alert_id, prev_state, new_state, actor, note, now_iso),
                )
                conn.commit()
                updated = conn.execute(
                    "SELECT * FROM quality_alerts WHERE alert_id = ?",
                    (alert_id,),
                ).fetchone()
                return self._row_to_dict(updated)

    def _row_to_dict(self, row: Any) -> dict[str, Any]:
        return {
            "alert_id": row["alert_id"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "file_name": row["file_name"],
            "sheet_name": row["sheet_name"] or None,
            "source_type": row["source_type"],
            "severity": row["severity"],
            "state": row["state"],
            "title": row["title"],
            "details": json.loads(row["details_json"]),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_alerts(
        self,
        *,
        document_id: str | None = None,
        version_id: str | None = None,
        state: str | None = None,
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
        if state:
            clauses.append("state = ?")
            params.append(state)
        if severity:
            clauses.append("severity = ?")
            params.append(severity)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM quality_alerts
                    {where_sql}
                    ORDER BY updated_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

