"""
Automated Schema Drift Detector (Phase 9.2)

Compares incoming structured dataset versions against their previous valid version
by reusing Phase 8 `VersionDiffStore` and `DatasetStore` metadata, classifying
changes into `info`, `warning`, and `critical` (breaking) severities.
"""

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from src.quality.store import DataQualityStore
from src.structured.dataset_store import DatasetStore
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore

_WIDENING_PAIRS = {("integer", "float"), ("integer", "numeric"), ("float", "numeric")}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _make_drift_id(from_version_id: str, to_version_id: str, sheet_name: str | None) -> str:
    raw = f"drift::{from_version_id}->{to_version_id}::{sheet_name or ''}"
    return f"drift_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


def _severity_rank(sev: str) -> int:
    return {"info": 1, "warning": 2, "critical": 3}.get(sev, 0)


class SchemaDriftDetector:
    """Detects, classifies, and persists schema drift across dataset versions."""

    def __init__(
        self,
        *,
        quality_store: DataQualityStore,
        dataset_store: DatasetStore,
        version_store: VersionStore,
        diff_store: VersionDiffStore,
    ) -> None:
        self.quality_store = quality_store
        self.dataset_store = dataset_store
        self.version_store = version_store
        self.diff_store = diff_store

    def detect_for_new_version(
        self,
        *,
        document_id: str,
        new_version_id: str,
        version_diffs: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Detect schema drift for `new_version_id` against the immediately preceding
        active version of `document_id`. Returns `[]` on first-time ingestion.
        """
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
            if h["version_id"] == new_version_id and idx > 0:
                prev_ver = history[idx - 1]
                break

        if prev_ver is None:
            return []

        prev_datasets = self.dataset_store.get_datasets_for_versions([prev_ver["version_id"]])
        new_datasets = self.dataset_store.get_datasets_for_versions([new_version_id])
        if not prev_datasets or not new_datasets:
            return []

        rules = self.quality_store.get_dataset_rules(document_id)
        prev_by_sheet = {(d.get("sheet_name") or ""): d for d in prev_datasets}
        new_by_sheet = {(d.get("sheet_name") or ""): d for d in new_datasets}
        diffs_by_sheet = {
            (d.get("sheet_name") or ""): d for d in (version_diffs or [])
        }

        reports: list[dict[str, Any]] = []

        # Check sheet-level additions / removals for multi-sheet Excel
        removed_sheets = [s for s in prev_by_sheet if s not in new_by_sheet and s]
        added_sheets = [s for s in new_by_sheet if s not in prev_by_sheet and s]

        for sheet_key, new_ds in new_by_sheet.items():
            prev_ds = prev_by_sheet.get(sheet_key)
            if prev_ds is None:
                # Newly added Excel sheet
                report = self._build_and_save_report(
                    document_id=document_id,
                    file_name=new_ds["file_name"],
                    sheet_name=new_ds.get("sheet_name"),
                    from_version_id=prev_ver["version_id"],
                    to_version_id=new_version_id,
                    prev_schema=[],
                    curr_schema=new_ds["schema"],
                    changes=[
                        {
                            "change_type": "sheet_added",
                            "severity": "info",
                            "breaking": False,
                            "field": new_ds.get("sheet_name"),
                            "message": f"New Excel sheet '{new_ds.get('sheet_name')}' added.",
                            "action": "No action required unless downstream expects fixed sheet names.",
                        }
                    ],
                )
                reports.append(report)
                continue

            diff = diffs_by_sheet.get(sheet_key)
            if diff is None:
                diff = self.diff_store.compute_and_store_diff(
                    from_dataset=prev_ds,
                    to_dataset=new_ds,
                    primary_key=rules["primary_key"] or None,
                )

            changes: list[dict[str, Any]] = []
            prev_cols = [c["name"] for c in prev_ds["schema"]]
            curr_cols = [c["name"] for c in new_ds["schema"]]
            prev_map = {c["name"]: c for c in prev_ds["schema"]}
            curr_map = {c["name"]: c for c in new_ds["schema"]}

            sc = diff.get("schema_changes", {})
            added_cols = sc.get("added_columns", [])
            removed_cols = sc.get("removed_columns", [])
            dtype_changes = sc.get("dtype_changes", [])
            suspected_renames = sc.get("suspected_renames", [])

            # Harmless column reordering check
            if (
                not added_cols
                and not removed_cols
                and prev_cols != curr_cols
                and set(prev_cols) == set(curr_cols)
            ):
                changes.append(
                    {
                        "change_type": "columns_reordered",
                        "severity": "info",
                        "breaking": False,
                        "field": None,
                        "message": "Columns were reordered without changing column names or types.",
                        "action": "Non-breaking change; no action required.",
                    }
                )

            for col in added_cols:
                is_nested = "." in col
                changes.append(
                    {
                        "change_type": "nested_field_added" if is_nested else "column_added",
                        "severity": "info",
                        "breaking": False,
                        "field": col,
                        "message": f"Optional column '{col}' ({curr_map[col]['dtype']}) added.",
                        "action": "Update downstream views if the new field should be included.",
                    }
                )

            req_set = set(rules["required_columns"]) | set(rules["primary_key"])
            for col in removed_cols:
                is_req = col in req_set
                changes.append(
                    {
                        "change_type": "column_removed",
                        "severity": "critical" if is_req else "warning",
                        "breaking": is_req,
                        "field": col,
                        "message": f"{'Required ' if is_req else ''}column '{col}' was removed.",
                        "action": "Restore missing required column or update schema contract.",
                    }
                )

            for dt in dtype_changes:
                col = dt["column"]
                f_type = dt["from_dtype"]
                t_type = dt["to_dtype"]
                is_widening = (f_type, t_type) in _WIDENING_PAIRS
                changes.append(
                    {
                        "change_type": "dtype_changed",
                        "severity": "warning" if is_widening else "critical",
                        "breaking": not is_widening,
                        "field": col,
                        "from_dtype": f_type,
                        "to_dtype": t_type,
                        "message": f"Column '{col}' type changed from '{f_type}' to '{t_type}'.",
                        "action": "Verify numeric/date parsing or fix upstream type coercion.",
                    }
                )

            # Nullability expectations
            non_null_contract = set(rules["non_nullable_columns"]) | set(rules["primary_key"])
            for col, cmeta in curr_map.items():
                if col in prev_map:
                    prev_nulls = int(prev_map[col]["null_count"])
                    curr_nulls = int(cmeta["null_count"])
                    if prev_nulls == 0 and curr_nulls > 0:
                        is_contract = col in non_null_contract
                        changes.append(
                            {
                                "change_type": "nullability_changed",
                                "severity": "critical" if is_contract else "warning",
                                "breaking": is_contract,
                                "field": col,
                                "message": f"Column '{col}' gained {curr_nulls} null value(s) (was non-null).",
                                "action": "Investigate missing values in upstream source.",
                            }
                        )

            # Categorical domain checks (if configured)
            for col, allowed in rules["categorical_domains"].items():
                if col in curr_map:
                    samples = {str(s) for s in curr_map[col].get("sample_values", [])}
                    unexpected = [s for s in samples if s not in set(allowed)]
                    if unexpected:
                        changes.append(
                            {
                                "change_type": "categorical_domain_drift",
                                "severity": "warning",
                                "breaking": False,
                                "field": col,
                                "message": f"Column '{col}' has unexpected categorical sample(s): {unexpected}.",
                                "action": "Verify new category values or update allowed domain.",
                            }
                        )

            # Suspected renames (unconfirmed)
            for ren in suspected_renames:
                changes.append(
                    {
                        "change_type": "suspected_column_rename",
                        "severity": "warning",
                        "breaking": False,
                        "confirmed": False,
                        "field": f"{ren['from_column']} -> {ren['to_column']}",
                        "message": f"Unconfirmed suspected rename: '{ren['from_column']}' -> '{ren['to_column']}' ({ren['dtype']}).",
                        "action": "Confirm column mapping explicitly if this was an intentional rename.",
                    }
                )

            # Primary key validation drift
            rc = diff.get("row_changes", {})
            if rc.get("key_warning"):
                changes.append(
                    {
                        "change_type": "primary_key_invalid",
                        "severity": "critical",
                        "breaking": True,
                        "field": ",".join(rules["primary_key"]) or None,
                        "message": rc["key_warning"],
                        "action": "Resolve duplicate or missing primary key values.",
                    }
                )

            if removed_sheets and sheet_key == "":
                for rs in removed_sheets:
                    changes.append(
                        {
                            "change_type": "sheet_removed",
                            "severity": "warning",
                            "breaking": False,
                            "field": rs,
                            "message": f"Excel sheet '{rs}' was removed.",
                            "action": "Confirm whether sheet removal was intentional.",
                        }
                    )

            reports.append(
                self._build_and_save_report(
                    document_id=document_id,
                    file_name=new_ds["file_name"],
                    sheet_name=new_ds.get("sheet_name"),
                    from_version_id=prev_ver["version_id"],
                    to_version_id=new_version_id,
                    prev_schema=prev_ds["schema"],
                    curr_schema=new_ds["schema"],
                    changes=changes,
                )
            )

        # Also record removed Excel sheets if none of the remaining sheets carried them
        for rs in removed_sheets:
            reports.append(
                self._build_and_save_report(
                    document_id=document_id,
                    file_name=new_datasets[0]["file_name"],
                    sheet_name=rs,
                    from_version_id=prev_ver["version_id"],
                    to_version_id=new_version_id,
                    prev_schema=prev_by_sheet[rs]["schema"],
                    curr_schema=[],
                    changes=[
                        {
                            "change_type": "sheet_removed",
                            "severity": "warning",
                            "breaking": False,
                            "field": rs,
                            "message": f"Excel sheet '{rs}' present in previous version was removed.",
                            "action": "Confirm sheet removal or restore missing Excel sheet.",
                        }
                    ],
                )
            )

        return reports

    def _build_and_save_report(
        self,
        *,
        document_id: str,
        file_name: str,
        sheet_name: str | None,
        from_version_id: str,
        to_version_id: str,
        prev_schema: list[dict[str, Any]],
        curr_schema: list[dict[str, Any]],
        changes: list[dict[str, Any]],
    ) -> dict[str, Any]:
        sheet_key = sheet_name or ""
        drift_id = _make_drift_id(from_version_id, to_version_id, sheet_key)
        max_sev = "info"
        is_breaking = False
        for ch in changes:
            if _severity_rank(ch.get("severity", "info")) > _severity_rank(max_sev):
                max_sev = ch["severity"]
            if ch.get("breaking"):
                is_breaking = True

        payload = {
            "previous_schema": prev_schema,
            "current_schema": curr_schema,
            "changes": changes,
            "affected_fields": sorted(
                {str(ch["field"]) for ch in changes if ch.get("field")}
            ),
            "has_drift": len(changes) > 0,
        }
        now_iso = _utc_now_iso()

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    """
                    SELECT * FROM schema_drift_reports
                    WHERE from_version_id = ? AND to_version_id = ? AND sheet_name = ?
                    """,
                    (from_version_id, to_version_id, sheet_key),
                ).fetchone()
                if existing is not None:
                    conn.rollback()
                    return self._row_to_dict(existing)

                conn.execute(
                    """
                    INSERT INTO schema_drift_reports (
                        drift_id, document_id, file_name, sheet_name,
                        from_version_id, to_version_id,
                        severity, is_breaking, drift_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        drift_id,
                        document_id,
                        file_name,
                        sheet_key,
                        from_version_id,
                        to_version_id,
                        max_sev if changes else "info",
                        1 if is_breaking else 0,
                        json.dumps(payload),
                        now_iso,
                    ),
                )
                conn.commit()
                saved = conn.execute(
                    "SELECT * FROM schema_drift_reports WHERE drift_id = ?",
                    (drift_id,),
                ).fetchone()
                return self._row_to_dict(saved)

    def _row_to_dict(self, row: Any) -> dict[str, Any]:
        payload = json.loads(row["drift_json"])
        payload.update(
            {
                "drift_id": row["drift_id"],
                "document_id": row["document_id"],
                "file_name": row["file_name"],
                "sheet_name": row["sheet_name"] or None,
                "from_version_id": row["from_version_id"],
                "to_version_id": row["to_version_id"],
                "severity": row["severity"],
                "is_breaking": bool(row["is_breaking"]),
                "created_at": row["created_at"],
            }
        )
        return payload

    def list_drift_reports(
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

        with self.quality_store._lock:
            with self.quality_store._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT * FROM schema_drift_reports
                    {where_sql}
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

