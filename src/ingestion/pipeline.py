"""
Unified Multi-Source Ingestion Pipeline (Phase 7.4)

Provides a single idempotent `ingest_file()` entry point for:
  - Unstructured documents (.pdf, .txt) -> PyMuPDF/TXT -> ChromaDB
  - Structured datasets (.csv, .xlsx, .json) -> SQLite DatasetStore + concise schema summary in ChromaDB

Protected by per-file cross-process locking (fcntl.flock + threading.RLock),
content-hash deduplication in VersionStore, and rollback cleanup on partial failures.
"""

import fcntl
import hashlib
import logging
import os
import sqlite3
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from src.embeddings.embedder import Embedder
from src.embeddings.vector_store import VectorStore
from src.ingestion.document_loader import compute_chunks_hash, load_document
from src.ingestion.structured_loader import (
    SUPPORTED_STRUCTURED_EXTENSIONS,
    load_structured_file,
    summarize_structured_dataset,
)
from src.quality import (
    AnomalyDetector,
    DataQualityProfiler,
    DataQualityStore,
    QualityAlertStore,
    SchemaDriftDetector,
    evaluate_ingestion_policy,
)
from src.structured.dataset_store import DatasetStore
from src.structured.version_diff import VersionDiffStore
from src.temporal.version_store import VersionStore

logger = logging.getLogger(__name__)

SUPPORTED_TEXT_EXTENSIONS = {".pdf", ".txt"}
ALL_SUPPORTED_EXTENSIONS = SUPPORTED_TEXT_EXTENSIONS | SUPPORTED_STRUCTURED_EXTENSIONS

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[str, threading.RLock] = {}


def _get_thread_lock(key: str) -> threading.RLock:
    with _THREAD_LOCKS_GUARD:
        if key not in _THREAD_LOCKS:
            _THREAD_LOCKS[key] = threading.RLock()
        return _THREAD_LOCKS[key]


@contextmanager
def _cross_process_file_lock(temporal_db_path: str, file_path: Path) -> Iterator[None]:
    """
    Acquire both an in-process RLock and an OS-level fcntl.flock advisory lock
    so concurrent API uploads and Kafka consumer processes never race on the same file.
    """
    lock_key = hashlib.sha256(
        f"{Path(temporal_db_path).resolve()}::{file_path.resolve()}".encode("utf-8")
    ).hexdigest()[:16]
    thread_lock = _get_thread_lock(lock_key)
    lock_file = Path(tempfile.gettempdir()) / f"rag_ingest_{lock_key}.lock"

    with thread_lock:
        fd = os.open(lock_file, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _compute_combined_structured_hash(datasets: list[dict[str, Any]]) -> str:
    """Compute a single deterministic SHA-256 hash across all sheets/tables of a file."""
    parts = sorted(
        f"{ds.get('sheet_name') or ''}::{ds['content_hash']}"
        for ds in datasets
    )
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


def _rollback_incomplete_version(
    version_store: VersionStore,
    version_id: str,
    document_id: str,
) -> None:
    """
    Roll back a newly created version row in SQLite if downstream ChromaDB
    or DatasetStore writes fail, preventing partial inconsistent state.
    """
    with sqlite3.connect(version_store.db_path, timeout=30.0) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute(
            "DELETE FROM document_versions WHERE version_id = ?",
            (version_id,),
        )
        version_store._recompute_timeline(conn, document_id, is_deleted=False)
        conn.commit()


def _build_structured_summary_chunks(
    datasets: list[dict[str, Any]],
    version_meta: dict[str, Any],
    dataset_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """
    Create concise schema + validation summary chunks for ChromaDB so datasets
    can be discovered semantically without dumping raw rows into the vector store.
    """
    chunks: list[dict[str, Any]] = []
    for idx, (ds, ds_rec) in enumerate(zip(datasets, dataset_records)):
        summary = summarize_structured_dataset(ds)
        warnings = ds["validation"].get("warnings", [])
        if warnings:
            summary += " | Warnings: " + "; ".join(warnings)

        chunks.append(
            {
                "text": summary,
                "metadata": {
                    "document_name": version_meta["document_name"],
                    "source_filename": version_meta["source_filename"],
                    "page_number": idx + 1,
                    "chunk_index": idx,
                    "source_type": "structured",
                    "file_type": ds["file_type"],
                    "sheet_name": ds.get("sheet_name") or "",
                    "dataset_id": ds_rec["dataset_id"],
                    "table_name": ds_rec["table_name"],
                    "document_id": version_meta["document_id"],
                    "version_id": version_meta["version_id"],
                    "version_number": version_meta["version_number"],
                    "recorded_at": version_meta["recorded_at"],
                    "valid_from": version_meta["valid_from"],
                    "valid_to": version_meta["valid_to"] or "",
                    "is_current": version_meta["is_current"],
                    "content_hash": version_meta["content_hash"],
                },
            }
        )
    return chunks


def ingest_file(
    file_path: str | Path,
    embedder: Embedder,
    vector_store: VectorStore,
    version_store: VersionStore,
    dataset_store: DatasetStore | None = None,
    valid_from: str | None = None,
    recorded_at: str | None = None,
    logical_doc_id: str | None = None,
    quality_store: DataQualityStore | None = None,
    allow_reupload: bool = False,
) -> dict[str, Any]:
    """
    Unified, idempotent ingestion entry point for PDF, TXT, CSV, Excel (.xlsx), and JSON.

    Returns a result dictionary containing:
      - status: 'created' | 'unchanged'
      - source_category: 'unstructured' | 'structured'
      - version: VersionStore version dict
      - chunks_added: int
      - datasets: list of DatasetStore catalog dicts (for structured files)
    """
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Document not found: {path}")

    suffix = path.suffix.lower()
    if suffix not in ALL_SUPPORTED_EXTENSIONS:
        raise ValueError(
            f"Unsupported file type '{suffix}'. "
            f"Supported: {sorted(ALL_SUPPORTED_EXTENSIONS)}"
        )

    is_structured = suffix in SUPPORTED_STRUCTURED_EXTENSIONS
    if is_structured and dataset_store is None:
        raise ValueError("dataset_store is required when ingesting structured files.")

    with _cross_process_file_lock(version_store.db_path, path):
        # 1. Extract & validate content BEFORE touching any database
        if is_structured:
            datasets = load_structured_file(path)
            content_hash = _compute_combined_structured_hash(datasets)
            chunks: list[dict[str, Any]] = []
        else:
            datasets = []
            chunks = load_document(path)
            if not chunks:
                raise RuntimeError(f"No extractable text found in '{path.name}'.")
            content_hash = compute_chunks_hash(chunks)

        # 1b. Tombstone check: prevent automatic Kafka/watcher re-ingestion of deleted files
        resolved_doc_id = logical_doc_id or version_store.resolve_logical_doc_id(path.name) if hasattr(version_store, "resolve_logical_doc_id") else None
        if not allow_reupload:
            from src.temporal.version_store import make_document_id

            chk_doc_id = resolved_doc_id or make_document_id(path.name)
            if version_store.is_tombstoned(chk_doc_id, content_hash):
                return {
                    "status": "tombstone_skipped",
                    "source_category": "structured" if is_structured else "unstructured",
                    "version": {"document_id": chk_doc_id, "version_id": "", "version_number": 0},
                    "chunks_added": 0,
                    "datasets": [],
                }

        # 2. Register version in SQLite VersionStore (idempotent on content_hash)
        reg = version_store.register_document_version(
            document_name=path.name,
            content_hash=content_hash,
            valid_from=valid_from,
            recorded_at=recorded_at,
            logical_doc_id=logical_doc_id,
            source_filename=path.name,
        )
        ver = reg["version"]

        if reg["action"] == "unchanged":
            existing_datasets = (
                dataset_store.get_datasets_for_versions([ver["version_id"]])
                if is_structured and dataset_store is not None
                else []
            )
            return {
                "status": "unchanged",
                "source_category": "structured" if is_structured else "unstructured",
                "version": ver,
                "chunks_added": 0,
                "datasets": existing_datasets,
            }

        # 3. Persist new version data (with rollback if a downstream store fails)
        registered_datasets: list[dict[str, Any]] = []
        try:
            if is_structured and dataset_store is not None:
                ds_results = dataset_store.register_datasets(
                    datasets,
                    document_id=ver["document_id"],
                    version_id=ver["version_id"],
                    is_current=ver["is_current"],
                    status=ver["status"],
                )
                registered_datasets = [r["dataset"] for r in ds_results]
                chunks = _build_structured_summary_chunks(
                    datasets, ver, registered_datasets
                )
            else:
                for chunk in chunks:
                    chunk["metadata"].update(
                        {
                            "source_type": "unstructured",
                            "document_id": ver["document_id"],
                            "version_id": ver["version_id"],
                            "version_number": ver["version_number"],
                            "recorded_at": ver["recorded_at"],
                            "valid_from": ver["valid_from"],
                            "valid_to": ver["valid_to"] or "",
                            "is_current": ver["is_current"],
                            "content_hash": ver["content_hash"],
                        }
                    )

            stats = vector_store.add_chunks(chunks, embedder)
        except Exception:
            _rollback_incomplete_version(
                version_store=version_store,
                version_id=ver["version_id"],
                document_id=ver["document_id"],
            )
            raise

        # 4. Sync superseded previous versions in ChromaDB & DatasetStore
        for synced in reg.get("synced_versions", []):
            vector_store.sync_version_metadata(
                version_id=synced["version_id"],
                is_current=synced["is_current"],
                valid_to=synced["valid_to"],
                valid_from=synced["valid_from"],
            )
            if dataset_store is not None:
                dataset_store.sync_version_status(
                    version_id=synced["version_id"],
                    is_current=synced["is_current"],
                    status=synced["status"],
                )

        # 5. Phase 8.2: Automated version diff computation for structured datasets
        version_diffs: list[dict[str, Any]] = []
        diff_error: str | None = None
        if is_structured and dataset_store is not None:
            diff_store = VersionDiffStore(
                dataset_store=dataset_store,
                version_store=version_store,
            )
            try:
                version_diffs = diff_store.compute_diffs_for_new_version(
                    document_id=ver["document_id"],
                    new_version_id=ver["version_id"],
                )
            except Exception as exc:
                diff_error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "Automated version diff failed for '%s' (%s), keeping ingestion intact: %s",
                    path.name,
                    ver["version_id"],
                    exc,
                )
                try:
                    history = sorted(
                        version_store.list_history(document_name=ver["document_id"]),
                        key=lambda h: int(h.get("version_number") or 0),
                    )
                    prev_ver = next(
                        (
                            history[i - 1]
                            for i, h in enumerate(history)
                            if h["version_id"] == ver["version_id"] and i > 0
                        ),
                        None,
                    )
                    if prev_ver is not None:
                        prev_ds_list = dataset_store.get_datasets_for_versions([prev_ver["version_id"]])
                        prev_by_sheet = {(d.get("sheet_name") or ""): d for d in prev_ds_list}
                        for new_ds in registered_datasets:
                            prev_ds = prev_by_sheet.get(new_ds.get("sheet_name") or "")
                            if prev_ds is not None:
                                diff_store.record_failed_diff(
                                    from_dataset=prev_ds,
                                    to_dataset=new_ds,
                                    error_message=diff_error,
                                )
                except Exception:
                    logger.exception("Failed to persist failed-diff recovery marker")

        return {
            "status": "created",
            "source_category": "structured" if is_structured else "unstructured",
            "version": ver,
            "chunks_added": stats["added"],
            "datasets": registered_datasets,
            "version_diffs": version_diffs,
            "diff_error": diff_error,
            **_run_phase9_quality(
                file_path=path,
                is_structured=is_structured,
                datasets=datasets,
                chunks=chunks,
                ver=ver,
                registered_datasets=registered_datasets,
                version_diffs=version_diffs,
                version_store=version_store,
                vector_store=vector_store,
                dataset_store=dataset_store,
                quality_store=quality_store,
            ),
        }


def _run_phase9_quality(
    *,
    file_path: Path,
    is_structured: bool,
    datasets: list[dict[str, Any]],
    chunks: list[dict[str, Any]],
    ver: dict[str, Any],
    registered_datasets: list[dict[str, Any]],
    version_diffs: list[dict[str, Any]],
    version_store: VersionStore,
    vector_store: VectorStore,
    dataset_store: DatasetStore | None,
    quality_store: DataQualityStore | None,
) -> dict[str, Any]:
    """
    Run Phase 9 quality profiling, schema drift detection, anomaly detection,
    alerts, and quarantine guardrails without breaking valid ingestion on errors.
    """
    q_store = quality_store or DataQualityStore(
        db_path=Path(version_store.db_path).parent / "data_quality.db"
    )
    profiler = DataQualityProfiler()
    alert_store = QualityAlertStore(q_store)

    quality_reports: list[dict[str, Any]] = []
    drift_reports: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []
    policy_result: dict[str, Any] = {
        "outcome": "accept",
        "policy_mode": "standard",
        "reasons": [],
    }

    try:
        rules = q_store.get_dataset_rules(ver["document_id"])
        if is_structured:
            for ds in datasets:
                rep = profiler.profile_structured_dataset(
                    file_path=file_path,
                    dataset=ds,
                    document_id=ver["document_id"],
                    version_id=ver["version_id"],
                    rules=rules,
                )
                quality_reports.append(q_store.save_quality_report(rep))

            if dataset_store is not None:
                diff_store = VersionDiffStore(
                    dataset_store=dataset_store,
                    version_store=version_store,
                )
                drift_detector = SchemaDriftDetector(
                    quality_store=q_store,
                    dataset_store=dataset_store,
                    version_store=version_store,
                    diff_store=diff_store,
                )
                drift_reports = drift_detector.detect_for_new_version(
                    document_id=ver["document_id"],
                    new_version_id=ver["version_id"],
                    version_diffs=version_diffs,
                )

                anomaly_detector = AnomalyDetector(
                    quality_store=q_store,
                    dataset_store=dataset_store,
                    version_store=version_store,
                )
                anomalies = anomaly_detector.detect_for_version(
                    document_id=ver["document_id"],
                    version_id=ver["version_id"],
                    datasets=[{**ds, "table_name": r["table_name"], "dataset_id": r["dataset_id"]} for ds, r in zip(datasets, registered_datasets)],
                    version_diffs=version_diffs,
                )
        else:
            rep = profiler.profile_unstructured_document(
                file_path=file_path,
                chunks=chunks,
                document_id=ver["document_id"],
                version_id=ver["version_id"],
            )
            quality_reports.append(q_store.save_quality_report(rep))

        policy_result = evaluate_ingestion_policy(
            quality_reports=quality_reports,
            drift_reports=drift_reports,
            anomalies=anomalies,
            policy_mode=rules.get("policy", "standard"),
        )
        alerts = alert_store.create_alerts_for_ingestion(
            quality_reports=quality_reports,
            drift_reports=drift_reports,
            anomalies=anomalies,
            policy_result=policy_result,
        )

        if policy_result["outcome"] in {"quarantine", "reject"}:
            target_status = "quarantined" if policy_result["outcome"] == "quarantine" else "rejected"
            status_res = version_store.set_version_status(ver["version_id"], target_status)
            ver["status"] = target_status
            ver["is_current"] = False
            vector_store.sync_version_metadata(
                version_id=ver["version_id"],
                is_current=False,
                valid_to=ver["valid_from"],
            )
            if dataset_store is not None:
                dataset_store.sync_version_status(
                    version_id=ver["version_id"],
                    is_current=False,
                    status=target_status,
                )
            for active_v in status_res.get("synced_active_versions", []):
                vector_store.sync_version_metadata(
                    version_id=active_v["version_id"],
                    is_current=active_v["is_current"],
                    valid_to=active_v["valid_to"],
                    valid_from=active_v["valid_from"],
                )
                if dataset_store is not None:
                    dataset_store.sync_version_status(
                        version_id=active_v["version_id"],
                        is_current=active_v["is_current"],
                        status=active_v["status"],
                    )
    except Exception as exc:
        logger.warning(
            "Phase 9 quality assessment failed for '%s' (%s): %s",
            file_path.name,
            ver["version_id"],
            exc,
        )

    return {
        "quality_reports": quality_reports,
        "schema_drift": drift_reports,
        "anomalies": anomalies,
        "quality_alerts": alerts,
        "policy_outcome": policy_result["outcome"],
        "policy_reasons": policy_result.get("reasons", []),
    }


def release_quarantined_version(
    *,
    version_id: str,
    version_store: VersionStore,
    vector_store: VectorStore,
    dataset_store: DatasetStore | None = None,
) -> dict[str, Any]:
    """Explicitly release a quarantined version into active status and sync all stores."""
    res = version_store.set_version_status(version_id, "active")
    for active_v in res.get("synced_active_versions", []):
        vector_store.sync_version_metadata(
            version_id=active_v["version_id"],
            is_current=active_v["is_current"],
            valid_to=active_v["valid_to"],
            valid_from=active_v["valid_from"],
        )
        if dataset_store is not None:
            dataset_store.sync_version_status(
                version_id=active_v["version_id"],
                is_current=active_v["is_current"],
                status=active_v["status"],
            )
    return res["version"]


def soft_delete_file(
    document_name_or_id: str,
    version_store: VersionStore,
    vector_store: VectorStore,
    dataset_store: DatasetStore | None = None,
    deleted_at: str | None = None,
) -> dict[str, Any] | None:
    """
    Soft-delete a document across VersionStore, VectorStore, and DatasetStore
    while preserving all historical versions, tables, and chunks.
    """
    deactivated = version_store.soft_delete_document(
        document_name_or_id,
        deleted_at=deleted_at,
    )
    if deactivated is None:
        return None

    vector_store.sync_version_metadata(
        version_id=deactivated["version_id"],
        is_current=False,
        valid_to=deactivated["valid_to"],
    )
    if dataset_store is not None:
        dataset_store.sync_version_status(
            version_id=deactivated["version_id"],
            is_current=False,
            status="deleted",
        )
    return deactivated

