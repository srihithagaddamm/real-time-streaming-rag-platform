"""
SQLite Version History Store (Phase 4 - Temporal Reasoning)

Acts as the persistent source of truth for:
  - Stable logical document IDs (independent of filename changes)
  - Document versions, source filenames, and content hashes
  - System recording time (recorded_at) vs. validity interval (valid_from, valid_to)
  - Non-overlapping timeline enforcement (at most one current version per logical doc)
  - Soft-deletion status (preserving historical records)
"""

import hashlib
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def make_document_id(logical_name: str) -> str:
    """Generate a stable, deterministic document_id from a logical document name."""
    digest = hashlib.sha256(logical_name.strip().encode("utf-8")).hexdigest()[:12]
    return f"doc_{digest}"


def parse_timestamp(value: str, end_of_day_if_date_only: bool = False) -> datetime:
    """
    Parse a YYYY-MM-DD or ISO-8601 timestamp string into a UTC-aware datetime.

    Raises ValueError with a helpful message if the format is invalid.
    """
    cleaned = value.strip()
    if not cleaned:
        raise ValueError("Timestamp cannot be empty.")

    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"

    date_only = len(cleaned) == 10 and "T" not in cleaned and " " not in cleaned
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(
            f"Invalid date/timestamp '{value}'. Expected YYYY-MM-DD or ISO-8601 format."
        ) from exc

    if date_only and end_of_day_if_date_only:
        dt = dt.replace(hour=23, minute=59, second=59, microsecond=999999)

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    return dt


class VersionStore:
    """Manages document version history in a persistent SQLite database."""

    def __init__(self, db_path: str | Path = "temporal_history.db") -> None:
        self.db_path = str(db_path)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        """Create tables if they do not exist, and apply safe schema migrations."""
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS documents (
                    document_id TEXT PRIMARY KEY,
                    document_name TEXT UNIQUE NOT NULL,
                    created_at TEXT NOT NULL,
                    is_deleted INTEGER NOT NULL DEFAULT 0,
                    deleted_at TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS document_versions (
                    version_id TEXT PRIMARY KEY,
                    document_id TEXT NOT NULL,
                    version_number INTEGER NOT NULL,
                    content_hash TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    valid_from TEXT NOT NULL,
                    valid_to TEXT,
                    is_current INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'active',
                    source_filename TEXT,
                    FOREIGN KEY (document_id) REFERENCES documents (document_id)
                )
                """
            )
            # Non-destructive migration for existing Phase 4 databases
            cols = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(document_versions)").fetchall()
            }
            if "source_filename" not in cols:
                conn.execute(
                    "ALTER TABLE document_versions ADD COLUMN source_filename TEXT"
                )
            if "previous_status" not in cols:
                conn.execute(
                    "ALTER TABLE document_versions ADD COLUMN previous_status TEXT"
                )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS deletion_tombstones (
                    tombstone_id TEXT PRIMARY KEY,
                    document_id TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    source_filename TEXT NOT NULL,
                    deletion_type TEXT NOT NULL,
                    deleted_at TEXT NOT NULL,
                    UNIQUE(document_id, content_hash)
                )
                """
            )
            conn.commit()

    def _row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        source_filename = row["source_filename"] if "source_filename" in keys else None
        return {
            "version_id": row["version_id"],
            "document_id": row["document_id"],
            "document_name": row["document_name"],
            "source_filename": source_filename or row["document_name"],
            "version_number": row["version_number"],
            "content_hash": row["content_hash"],
            "recorded_at": row["recorded_at"],
            "valid_from": row["valid_from"],
            "valid_to": row["valid_to"],
            "is_current": bool(row["is_current"]),
            "status": row["status"],
        }

    def _recompute_timeline(
        self,
        conn: sqlite3.Connection,
        doc_id: str,
        is_deleted: bool,
    ) -> list[dict[str, Any]]:
        """
        Enforce non-overlapping [valid_from, valid_to) intervals for all active
        versions of a logical document, ensuring at most one version is current.
        Returns all active version dicts after recomputation.
        """
        rows = conn.execute(
            """
            SELECT v.*, d.document_name
            FROM document_versions v
            JOIN documents d ON v.document_id = d.document_id
            WHERE v.document_id = ? AND v.status = 'active'
            """,
            (doc_id,),
        ).fetchall()

        if not rows:
            return []

        # Sort chronologically by valid_from, breaking ties by version_number.
        sorted_rows = sorted(
            rows,
            key=lambda r: (parse_timestamp(r["valid_from"]), r["version_number"]),
        )

        updated_versions: list[dict[str, Any]] = []
        last_idx = len(sorted_rows) - 1

        for idx, row in enumerate(sorted_rows):
            is_last = idx == last_idx
            new_valid_to = None if is_last else sorted_rows[idx + 1]["valid_from"]
            new_is_current = 1 if (is_last and not is_deleted) else 0

            conn.execute(
                """
                UPDATE document_versions
                SET valid_to = ?, is_current = ?
                WHERE version_id = ?
                """,
                (new_valid_to, new_is_current, row["version_id"]),
            )
            item = self._row_to_dict(row)
            item["valid_to"] = new_valid_to
            item["is_current"] = bool(new_is_current)
            updated_versions.append(item)

        return updated_versions

    def register_document_version(
        self,
        document_name: str,
        content_hash: str,
        valid_from: str | None = None,
        recorded_at: str | None = None,
        logical_doc_id: str | None = None,
        source_filename: str | None = None,
    ) -> dict[str, Any]:
        """
        Register a document ingestion event for a logical document.

        - If logical_doc_id is provided, it is used as the stable document_id
          (allowing different filenames to map to the same logical document).
        - Otherwise, document_id is derived from document_name.
        - If the active current version already has content_hash, no new version is created.
        - When a new version is created, the timeline is recomputed so previous
          versions are closed and only one version is current.
        """
        now_iso = parse_timestamp(recorded_at).isoformat() if recorded_at else utc_now_iso()
        effective_from = (
            parse_timestamp(valid_from).isoformat() if valid_from else now_iso
        )
        actual_filename = source_filename or document_name

        with self._connect() as conn:
            # Resolve logical document_id:
            # 1. Explicit logical_doc_id takes precedence.
            # 2. Otherwise check if this filename is already mapped to an existing logical document
            #    (either as documents.document_name or document_versions.source_filename).
            # 3. Otherwise derive a new deterministic document_id from document_name.
            if logical_doc_id:
                doc_id = logical_doc_id.strip()
            else:
                mapped_row = conn.execute(
                    """
                    SELECT document_id FROM documents WHERE document_name = ?
                    UNION
                    SELECT document_id FROM document_versions WHERE source_filename = ?
                    LIMIT 1
                    """,
                    (actual_filename, actual_filename),
                ).fetchone()
                doc_id = (
                    mapped_row["document_id"]
                    if mapped_row is not None
                    else make_document_id(document_name)
                )

            doc_row = conn.execute(
                "SELECT * FROM documents WHERE document_id = ?",
                (doc_id,),
            ).fetchone()

            if doc_row is None:
                conn.execute(
                    """
                    INSERT INTO documents (document_id, document_name, created_at, is_deleted, deleted_at)
                    VALUES (?, ?, ?, 0, NULL)
                    """,
                    (doc_id, document_name, now_iso),
                )
                is_deleted = False
            else:
                is_deleted = bool(doc_row["is_deleted"])

            # Check if this exact content_hash is already the current version OR already
            # recorded for this filename under this active logical document (idempotent re-scan).
            existing_match = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.document_id = ?
                  AND v.content_hash = ?
                  AND v.status = 'active'
                  AND (v.is_current = 1 OR v.source_filename = ? OR d.document_name = ?)
                ORDER BY v.is_current DESC, v.version_number DESC
                LIMIT 1
                """,
                (doc_id, content_hash, actual_filename, actual_filename),
            ).fetchone()

            if existing_match is not None and not is_deleted:
                return {
                    "action": "unchanged",
                    "version": self._row_to_dict(existing_match),
                    "previous_version": None,
                    "synced_versions": [],
                }

            if is_deleted:
                conn.execute(
                    "UPDATE documents SET is_deleted = 0, deleted_at = NULL WHERE document_id = ?",
                    (doc_id,),
                )
                is_deleted = False
            conn.execute(
                "DELETE FROM deletion_tombstones WHERE document_id = ? AND content_hash = ?",
                (doc_id, content_hash),
            )

            max_ver_row = conn.execute(
                "SELECT COALESCE(MAX(version_number), 0) AS max_ver FROM document_versions WHERE document_id = ?",
                (doc_id,),
            ).fetchone()
            next_version_num = int(max_ver_row["max_ver"]) + 1
            version_id = f"{doc_id}_v{next_version_num}"
            while (
                conn.execute(
                    "SELECT 1 FROM document_versions WHERE version_id = ?",
                    (version_id,),
                ).fetchone()
                is not None
            ):
                next_version_num += 1
                version_id = f"{doc_id}_v{next_version_num}"

            conn.execute(
                """
                INSERT INTO document_versions (
                    version_id, document_id, version_number, content_hash,
                    recorded_at, valid_from, valid_to, is_current, status, source_filename
                )
                VALUES (?, ?, ?, ?, ?, ?, NULL, 1, 'active', ?)
                """,
                (
                    version_id,
                    doc_id,
                    next_version_num,
                    content_hash,
                    now_iso,
                    effective_from,
                    actual_filename,
                ),
            )

            synced_versions = self._recompute_timeline(conn, doc_id, is_deleted=False)
            conn.commit()

            new_version = next(
                v for v in synced_versions if v["version_id"] == version_id
            )
            previous_versions = [
                v for v in synced_versions if v["version_id"] != version_id
            ]

            return {
                "action": "created",
                "version": new_version,
                "previous_version": previous_versions[-1] if previous_versions else None,
                "synced_versions": previous_versions,
            }

    def set_version_status(
        self,
        version_id: str,
        new_status: str,
    ) -> dict[str, Any]:
        """
        Update a version's status ('active', 'quarantined', 'rejected', 'deleted')
        and recompute the active timeline so quarantined/rejected versions never
        replace the last valid active version.
        """
        if new_status not in {"active", "quarantined", "rejected", "deleted"}:
            raise ValueError(f"Unsupported version status: {new_status}")

        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT v.*, d.document_name, d.is_deleted
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Version '{version_id}' not found.")

            doc_id = row["document_id"]
            is_deleted = bool(row["is_deleted"])
            conn.execute(
                """
                UPDATE document_versions
                SET status = ?, is_current = CASE WHEN ? = 'active' THEN is_current ELSE 0 END
                WHERE version_id = ?
                """,
                (new_status, new_status, version_id),
            )
            synced_active = self._recompute_timeline(conn, doc_id, is_deleted=is_deleted)
            updated_row = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            conn.commit()

        return {
            "version": self._row_to_dict(updated_row),
            "synced_active_versions": synced_active,
        }

    def merge_documents(
        self,
        target_doc_name: str,
        source_doc_name: str,
        target_valid_from: str | None = None,
    ) -> dict[str, Any]:
        """
        Explicitly merge an existing ingested document (source_doc_name) into
        target_doc_name as subsequent version(s) of the same logical document.
        Recomputes the timeline so only one version is current.
        """
        target_id = make_document_id(target_doc_name)
        source_id = make_document_id(source_doc_name)
        if target_id == source_id:
            raise ValueError("Target and source refer to the same logical document.")

        with self._connect() as conn:
            target_doc = conn.execute(
                "SELECT * FROM documents WHERE document_id = ? OR document_name = ?",
                (target_id, target_doc_name),
            ).fetchone()
            source_doc = conn.execute(
                "SELECT * FROM documents WHERE document_id = ? OR document_name = ?",
                (source_id, source_doc_name),
            ).fetchone()

            if target_doc is None:
                raise ValueError(f"Target document not found: '{target_doc_name}'")
            if source_doc is None:
                raise ValueError(f"Source document not found: '{source_doc_name}'")

            t_doc_id = target_doc["document_id"]
            s_doc_id = source_doc["document_id"]

            if target_valid_from is not None:
                new_t_from = parse_timestamp(target_valid_from).isoformat()
                conn.execute(
                    """
                    UPDATE document_versions
                    SET valid_from = ?
                    WHERE document_id = ? AND version_number = 1
                    """,
                    (new_t_from, t_doc_id),
                )

            max_ver = conn.execute(
                "SELECT COALESCE(MAX(version_number), 0) AS m FROM document_versions WHERE document_id = ?",
                (t_doc_id,),
            ).fetchone()["m"]

            source_versions = conn.execute(
                """
                SELECT * FROM document_versions
                WHERE document_id = ?
                ORDER BY version_number ASC
                """,
                (s_doc_id,),
            ).fetchall()

            reassigned: list[dict[str, Any]] = []
            for offset, sv in enumerate(source_versions, start=1):
                new_ver_num = int(max_ver) + offset
                src_fname = sv["source_filename"] or source_doc["document_name"]
                conn.execute(
                    """
                    UPDATE document_versions
                    SET document_id = ?, version_number = ?, source_filename = ?
                    WHERE version_id = ?
                    """,
                    (t_doc_id, new_ver_num, src_fname, sv["version_id"]),
                )
                reassigned.append(
                    {
                        "version_id": sv["version_id"],
                        "old_document_id": s_doc_id,
                        "new_document_id": t_doc_id,
                        "new_version_number": new_ver_num,
                    }
                )

            conn.execute("DELETE FROM documents WHERE document_id = ?", (s_doc_id,))
            synced = self._recompute_timeline(
                conn, t_doc_id, is_deleted=bool(target_doc["is_deleted"])
            )
            conn.commit()

            return {
                "target_document_id": t_doc_id,
                "target_document_name": target_doc["document_name"],
                "reassigned": reassigned,
                "synced_versions": synced,
            }

    def soft_delete_document(
        self,
        document_name: str,
        deleted_at: str | None = None,
    ) -> dict[str, Any] | None:
        """
        Mark a document and its current version as deleted without erasing history.
        """
        now_iso = parse_timestamp(deleted_at).isoformat() if deleted_at else utc_now_iso()

        with self._connect() as conn:
            doc_row = conn.execute(
                "SELECT * FROM documents WHERE document_name = ? OR document_id = ?",
                (document_name, document_name),
            ).fetchone()
            if doc_row is None or bool(doc_row["is_deleted"]):
                return None

            doc_id = doc_row["document_id"]
            current_row = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.document_id = ? AND v.is_current = 1
                """,
                (doc_id,),
            ).fetchone()

            conn.execute(
                "UPDATE documents SET is_deleted = 1, deleted_at = ? WHERE document_id = ?",
                (now_iso, doc_id),
            )

            deactivated: dict[str, Any] | None = None
            if current_row is not None:
                conn.execute(
                    """
                    UPDATE document_versions
                    SET is_current = 0, valid_to = ?, status = 'deleted'
                    WHERE version_id = ?
                    """,
                    (now_iso, current_row["version_id"]),
                )
                deactivated = self._row_to_dict(current_row)
                deactivated["is_current"] = False
                deactivated["valid_to"] = now_iso
                deactivated["status"] = "deleted"

            conn.commit()
            return deactivated

    def list_trash(self) -> list[dict[str, Any]]:
        """List all soft-deleted logical documents with their latest version metadata."""
        with self._connect() as conn:
            docs = conn.execute(
                "SELECT * FROM documents WHERE is_deleted = 1 ORDER BY deleted_at DESC"
            ).fetchall()
            results: list[dict[str, Any]] = []
            for d in docs:
                ver = conn.execute(
                    """
                    SELECT v.*, d.document_name
                    FROM document_versions v
                    JOIN documents d ON v.document_id = d.document_id
                    WHERE v.document_id = ?
                    ORDER BY v.version_number DESC
                    LIMIT 1
                    """,
                    (d["document_id"],),
                ).fetchone()
                results.append(
                    {
                        "document_id": d["document_id"],
                        "document_name": d["document_name"],
                        "deleted_at": d["deleted_at"],
                        "latest_version": self._row_to_dict(ver) if ver is not None else None,
                    }
                )
        return results

    def restore_document(self, document_name_or_id: str) -> list[dict[str, Any]]:
        """Restore a soft-deleted logical document and recompute its active timeline."""
        with self._connect() as conn:
            doc = conn.execute(
                "SELECT * FROM documents WHERE document_id = ? OR document_name = ?",
                (document_name_or_id, document_name_or_id),
            ).fetchone()
            if doc is None:
                raise ValueError(f"Document '{document_name_or_id}' not found.")
            if not bool(doc["is_deleted"]):
                raise ValueError(f"Document '{document_name_or_id}' is not in Trash.")

            doc_id = doc["document_id"]
            conn.execute(
                "UPDATE documents SET is_deleted = 0, deleted_at = NULL WHERE document_id = ?",
                (doc_id,),
            )
            conn.execute(
                "UPDATE document_versions SET status = 'active' WHERE document_id = ? AND status = 'deleted'",
                (doc_id,),
            )
            synced = self._recompute_timeline(conn, doc_id, is_deleted=False)
            conn.commit()
        return synced

    def permanently_delete_document(self, document_name_or_id: str) -> dict[str, Any]:
        """Permanently delete a logical document and all its version rows."""
        with self._connect() as conn:
            doc = conn.execute(
                "SELECT * FROM documents WHERE document_id = ? OR document_name = ?",
                (document_name_or_id, document_name_or_id),
            ).fetchone()
            if doc is None:
                raise ValueError(f"Document '{document_name_or_id}' not found.")
            doc_id = doc["document_id"]
            vers = conn.execute(
                "SELECT version_id, source_filename FROM document_versions WHERE document_id = ?",
                (doc_id,),
            ).fetchall()
            version_ids = [r["version_id"] for r in vers]
            filenames = sorted(
                {r["source_filename"] for r in vers if r["source_filename"]} | {doc["document_name"]}
            )
            conn.execute("DELETE FROM document_versions WHERE document_id = ?", (doc_id,))
            conn.execute("DELETE FROM documents WHERE document_id = ?", (doc_id,))
            conn.commit()
        return {
            "document_id": doc_id,
            "document_name": doc["document_name"],
            "version_ids": version_ids,
            "filenames": filenames,
        }

    def add_tombstone(
        self,
        *,
        document_id: str,
        content_hash: str,
        source_filename: str,
        deletion_type: str = "soft",
    ) -> None:
        now_iso = utc_now_iso()
        t_id = hashlib.sha256(f"{document_id}::{content_hash}".encode("utf-8")).hexdigest()[:16]
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO deletion_tombstones (
                    tombstone_id, document_id, content_hash, source_filename, deletion_type, deleted_at
                )
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(document_id, content_hash) DO UPDATE SET
                    deletion_type = excluded.deletion_type,
                    deleted_at = excluded.deleted_at
                """,
                (f"tomb_{t_id}", document_id, content_hash, source_filename, deletion_type, now_iso),
            )
            conn.commit()

    def clear_tombstones(self, document_id: str, content_hash: str | None = None) -> None:
        with self._connect() as conn:
            if content_hash:
                conn.execute(
                    "DELETE FROM deletion_tombstones WHERE document_id = ? AND content_hash = ?",
                    (document_id, content_hash),
                )
            else:
                conn.execute(
                    "DELETE FROM deletion_tombstones WHERE document_id = ?",
                    (document_id,),
                )
            conn.commit()

    def is_tombstoned(self, document_id: str, content_hash: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM deletion_tombstones WHERE document_id = ? AND content_hash = ?",
                (document_id, content_hash),
            ).fetchone()
        return row is not None

    def soft_delete_version(
        self,
        version_id: str,
        *,
        promote_previous: bool = False,
        deleted_at: str | None = None,
    ) -> dict[str, Any]:
        """
        Soft-delete an individual version. If it was current and `promote_previous`
        is False (default), the document remains inactive rather than silently
        promoting an older version.
        """
        now_iso = parse_timestamp(deleted_at).isoformat() if deleted_at else utc_now_iso()
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Version '{version_id}' not found.")
            doc_id = row["document_id"]
            prev_status = row["status"]
            was_current = bool(row["is_current"])
            conn.execute(
                """
                UPDATE document_versions
                SET status = 'deleted', is_current = 0, valid_to = COALESCE(valid_to, ?),
                    previous_status = COALESCE(previous_status, ?)
                WHERE version_id = ?
                """,
                (now_iso, prev_status, version_id),
            )
            synced_active: list[dict[str, Any]] = []
            if was_current and promote_previous:
                synced_active = self._recompute_timeline(conn, doc_id, is_deleted=False)
            updated = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            conn.commit()
        self.add_tombstone(
            document_id=doc_id,
            content_hash=row["content_hash"],
            source_filename=row["source_filename"] or row["document_name"],
            deletion_type="soft",
        )
        return {
            "version": self._row_to_dict(updated),
            "previous_status": prev_status,
            "synced_active_versions": synced_active,
        }

    def restore_version(self, version_id: str) -> dict[str, Any]:
        """Restore a single soft-deleted version without letting an older version replace a newer active one."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT v.*, d.document_name, d.is_deleted
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Version '{version_id}' not found.")
            doc_id = row["document_id"]
            target_status = row["previous_status"] if row["previous_status"] in {"active", "quarantined"} else "active"
            conn.execute(
                "UPDATE documents SET is_deleted = 0, deleted_at = NULL WHERE document_id = ?",
                (doc_id,),
            )
            conn.execute(
                "UPDATE document_versions SET status = ? WHERE version_id = ?",
                (target_status, version_id),
            )
            synced = self._recompute_timeline(conn, doc_id, is_deleted=False)
            updated = conn.execute(
                """
                SELECT v.*, d.document_name
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            conn.commit()
        self.clear_tombstones(doc_id, row["content_hash"])
        return {
            "version": self._row_to_dict(updated),
            "synced_active_versions": synced,
        }

    def permanently_delete_version(self, version_id: str) -> dict[str, Any]:
        """Permanently delete a single version row and recompute timeline if active versions remain."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT v.*, d.document_name, d.is_deleted
                FROM document_versions v
                JOIN documents d ON v.document_id = d.document_id
                WHERE v.version_id = ?
                """,
                (version_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Version '{version_id}' not found.")
            doc_id = row["document_id"]
            conn.execute("DELETE FROM document_versions WHERE version_id = ?", (version_id,))
            remaining = conn.execute(
                "SELECT COUNT(*) AS cnt FROM document_versions WHERE document_id = ?",
                (doc_id,),
            ).fetchone()["cnt"]
            synced: list[dict[str, Any]] = []
            if remaining == 0:
                conn.execute("DELETE FROM documents WHERE document_id = ?", (doc_id,))
            else:
                synced = self._recompute_timeline(conn, doc_id, is_deleted=bool(row["is_deleted"]))
            conn.commit()
        return {
            "version_id": version_id,
            "document_id": doc_id,
            "remaining_versions": remaining,
            "synced_active_versions": synced,
        }

    def get_versions_for_query(
        self,
        time_mode: str = "current",
        target_date: str | None = None,
        document_name: str | None = None,
    ) -> list[str]:
        """
        Return matching version_ids for a temporal query:
          - 'current': currently active versions only
          - 'historical': previous/inactive versions only (is_current = 0)
          - 'as_of': versions whose [valid_from, valid_to) interval covers target_date
          - 'all': all stored versions
        """
        if time_mode not in {"current", "historical", "as_of", "all"}:
            raise ValueError("time_mode must be 'current', 'historical', 'as_of', or 'all'.")

        target_dt: datetime | None = None
        if time_mode == "as_of":
            if not target_date:
                raise ValueError("target_date is required when time_mode is 'as_of'.")
            target_dt = parse_timestamp(target_date, end_of_day_if_date_only=True)

        query = """
            SELECT v.*, d.document_name, d.is_deleted
            FROM document_versions v
            JOIN documents d ON v.document_id = d.document_id
        """
        params: list[Any] = []
        if document_name is not None and document_name.strip():
            filter_val = document_name.strip()
            query += " WHERE (d.document_name = ? OR d.document_id = ? OR v.source_filename = ?)"
            params.extend([filter_val, filter_val, filter_val])
        query += " ORDER BY v.recorded_at ASC, v.version_number ASC"

        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()

        matching_ids: list[str] = []
        for row in rows:
            if row["status"] in {"quarantined", "rejected", "deleted"} or row["is_deleted"] == 1:
                continue
            if time_mode == "current":
                if row["is_current"] == 1 and row["status"] == "active" and row["is_deleted"] == 0:
                    matching_ids.append(row["version_id"])
            elif time_mode == "historical":
                if row["is_current"] == 0:
                    matching_ids.append(row["version_id"])
            elif time_mode == "as_of" and target_dt is not None:
                v_from = parse_timestamp(row["valid_from"])
                v_to = parse_timestamp(row["valid_to"]) if row["valid_to"] else None
                if v_from <= target_dt and (v_to is None or target_dt < v_to):
                    matching_ids.append(row["version_id"])
            else:
                matching_ids.append(row["version_id"])

        return matching_ids

    def list_history(self, document_name: str | None = None) -> list[dict[str, Any]]:
        """Return full version history records for inspection."""
        query = """
            SELECT v.*, d.document_name, d.is_deleted
            FROM document_versions v
            JOIN documents d ON v.document_id = d.document_id
        """
        params: list[Any] = []
        if document_name is not None and document_name.strip():
            filter_val = document_name.strip()
            query += " WHERE (d.document_name = ? OR d.document_id = ? OR v.source_filename = ?)"
            params.extend([filter_val, filter_val, filter_val])
        query += " ORDER BY d.document_name ASC, v.version_number ASC"

        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_dict(row) for row in rows]
