"""
Centralized Document & Dataset Deletion Coordinator (Phase 9 Upload Management)

Coordinates soft deletion, version-level deletion, restoration, bulk deletion,
and permanent deletion across:
  - VersionStore (temporal_history.db + deletion_tombstones)
  - DatasetStore (structured_data.db + physical ds_* tables + diffs)
  - VectorStore (ChromaDB chunks)
  - DataQualityStore (data_quality.db reports, drift, anomalies, alerts)
  - Managed source files strictly inside `docs_dir` (never arbitrary paths)

Records per-stage failures cleanly without corrupting unrelated datasets.
"""

import logging
from pathlib import Path
from typing import Any

from src.embeddings.vector_store import VectorStore
from src.quality.store import DataQualityStore
from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore

logger = logging.getLogger(__name__)


class DeletionCoordinator:
    """Safely orchestrates multi-store soft/permanent deletion and restoration."""

    def __init__(
        self,
        *,
        docs_dir: Path,
        version_store: VersionStore,
        dataset_store: DatasetStore,
        vector_store: VectorStore,
        quality_store: DataQualityStore,
    ) -> None:
        self.docs_dir = Path(docs_dir).resolve()
        self.version_store = version_store
        self.dataset_store = dataset_store
        self.vector_store = vector_store
        self.quality_store = quality_store

    def _safe_remove_managed_file(self, filename: str) -> bool:
        """Delete a file ONLY if it resides directly inside `self.docs_dir`."""
        if not filename:
            return False
        candidate = (self.docs_dir / Path(filename).name).resolve()
        if not candidate.is_relative_to(self.docs_dir) or candidate == self.docs_dir:
            return False
        if candidate.is_file():
            candidate.unlink()
            return True
        return False

    def _sync_active_versions(self, versions: list[dict[str, Any]]) -> None:
        for v in versions:
            self.vector_store.sync_version_metadata(
                version_id=v["version_id"],
                is_current=v["is_current"],
                valid_to=v["valid_to"],
                valid_from=v["valid_from"],
            )
            self.dataset_store.sync_version_status(
                version_id=v["version_id"],
                is_current=v["is_current"],
                status=v["status"],
            )

    def soft_delete_document(self, document_id_or_name: str) -> dict[str, Any]:
        """Soft-delete an entire logical document (all versions moved to Trash)."""
        history = self.version_store.list_history(document_name=document_id_or_name)
        if not history:
            raise ValueError(f"Document '{document_id_or_name}' not found.")

        doc_id = history[0]["document_id"]
        deactivated = self.version_store.soft_delete_document(doc_id)
        for h in history:
            self.version_store.add_tombstone(
                document_id=doc_id,
                content_hash=h["content_hash"],
                source_filename=h["source_filename"] or h["document_name"],
                deletion_type="soft",
            )
            self.vector_store.sync_version_metadata(
                version_id=h["version_id"],
                is_current=False,
                valid_to=h.get("valid_to") or (deactivated["valid_to"] if deactivated else None),
            )
            self.dataset_store.sync_version_status(
                version_id=h["version_id"],
                is_current=False,
                status="deleted",
            )
        return {
            "status": "moved_to_trash",
            "document_id": doc_id,
            "affected_versions": [h["version_id"] for h in history],
            "version": deactivated,
        }

    def soft_delete_version(
        self,
        version_id: str,
        *,
        promote_previous: bool = False,
    ) -> dict[str, Any]:
        """Soft-delete a single version, explicitly controlling promotion of older versions."""
        res = self.version_store.soft_delete_version(
            version_id, promote_previous=promote_previous
        )
        ver = res["version"]
        self.vector_store.sync_version_metadata(
            version_id=version_id,
            is_current=False,
            valid_to=ver.get("valid_to"),
        )
        self.dataset_store.sync_version_status(
            version_id=version_id,
            is_current=False,
            status="deleted",
        )
        self._sync_active_versions(res.get("synced_active_versions", []))
        return {
            "status": "version_moved_to_trash",
            "version": ver,
            "previous_status": res["previous_status"],
            "promoted_active": [
                v["version_id"] for v in res.get("synced_active_versions", []) if v["is_current"]
            ],
        }

    def restore_document(self, document_id_or_name: str) -> dict[str, Any]:
        synced = self.version_store.restore_document(document_id_or_name)
        doc_id = synced[0]["document_id"] if synced else document_id_or_name
        self.version_store.clear_tombstones(doc_id)
        self._sync_active_versions(synced)
        return {"status": "restored", "document_id": doc_id, "versions": synced}

    def restore_version(self, version_id: str) -> dict[str, Any]:
        res = self.version_store.restore_version(version_id)
        self._sync_active_versions(res.get("synced_active_versions", []))
        return {"status": "version_restored", "version": res["version"]}

    def permanently_delete_document(
        self,
        document_id_or_name: str,
        *,
        remove_managed_files: bool = True,
    ) -> dict[str, Any]:
        """Permanently delete a logical document across all stores and managed files."""
        history = self.version_store.list_history(document_name=document_id_or_name)
        info = self.version_store.permanently_delete_document(document_id_or_name)
        doc_id = info["document_id"]

        for h in history:
            self.version_store.add_tombstone(
                document_id=doc_id,
                content_hash=h["content_hash"],
                source_filename=h["source_filename"] or h["document_name"],
                deletion_type="permanent",
            )

        stage_errors: list[str] = []
        try:
            self.dataset_store.permanently_delete_document(doc_id)
        except Exception as exc:
            stage_errors.append(f"dataset_store: {exc}")

        try:
            self.vector_store.collection.delete(where={"document_id": doc_id})
        except Exception as exc:
            stage_errors.append(f"vector_store: {exc}")

        try:
            with self.quality_store._lock:
                with self.quality_store._connect() as conn:
                    for tbl in ("quality_reports", "schema_drift_reports", "anomaly_reports", "quality_alerts"):
                        conn.execute(f"DELETE FROM {tbl} WHERE document_id = ?", (doc_id,))
                    conn.commit()
        except Exception as exc:
            stage_errors.append(f"quality_store: {exc}")

        removed_files: list[str] = []
        if remove_managed_files:
            for fname in info.get("filenames", []):
                # Only remove if no other active document uses this filename
                other_refs = [
                    r for r in self.version_store.list_history(document_name=fname)
                    if r["document_id"] != doc_id
                ]
                if not other_refs and self._safe_remove_managed_file(fname):
                    removed_files.append(fname)

        return {
            "status": "partial_failure" if stage_errors else "permanently_deleted",
            "document_id": doc_id,
            "document_name": info["document_name"],
            "removed_files": removed_files,
            "stage_errors": stage_errors,
            "disclosure": (
                "Stored chunks, SQLite dataset tables, quality reports, and managed upload files "
                "have been removed. Operational metrics/audit summaries and external backups are retained."
            ),
        }

    def permanently_delete_version(self, version_id: str) -> dict[str, Any]:
        info = self.version_store.permanently_delete_version(version_id)
        stage_errors: list[str] = []
        try:
            self.dataset_store.permanently_delete_version(version_id)
        except Exception as exc:
            stage_errors.append(f"dataset_store: {exc}")
        try:
            self.vector_store.collection.delete(where={"version_id": version_id})
        except Exception as exc:
            stage_errors.append(f"vector_store: {exc}")
        try:
            with self.quality_store._lock:
                with self.quality_store._connect() as conn:
                    conn.execute("DELETE FROM quality_reports WHERE version_id = ?", (version_id,))
                    conn.execute("DELETE FROM anomaly_reports WHERE version_id = ?", (version_id,))
                    conn.execute("DELETE FROM quality_alerts WHERE version_id = ?", (version_id,))
                    conn.execute(
                        "DELETE FROM schema_drift_reports WHERE from_version_id = ? OR to_version_id = ?",
                        (version_id, version_id),
                    )
                    conn.commit()
        except Exception as exc:
            stage_errors.append(f"quality_store: {exc}")
        self._sync_active_versions(info.get("synced_active_versions", []))
        return {
            "status": "partial_failure" if stage_errors else "version_permanently_deleted",
            "version_id": version_id,
            "document_id": info["document_id"],
            "remaining_versions": info["remaining_versions"],
            "stage_errors": stage_errors,
        }

    def bulk_delete(
        self,
        *,
        document_ids: list[str] | None = None,
        version_ids: list[str] | None = None,
        permanent: bool = False,
    ) -> dict[str, Any]:
        succeeded: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []

        for doc_id in document_ids or []:
            try:
                if permanent:
                    succeeded.append(self.permanently_delete_document(doc_id))
                else:
                    succeeded.append(self.soft_delete_document(doc_id))
            except Exception as exc:
                failed.append({"target": doc_id, "error": str(exc)})

        for vid in version_ids or []:
            try:
                if permanent:
                    succeeded.append(self.permanently_delete_version(vid))
                else:
                    succeeded.append(self.soft_delete_version(vid))
            except Exception as exc:
                failed.append({"target": vid, "error": str(exc)})

        return {
            "succeeded_count": len(succeeded),
            "failed_count": len(failed),
            "succeeded": succeeded,
            "failed": failed,
        }

