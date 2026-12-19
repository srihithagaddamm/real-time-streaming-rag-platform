"""
FastAPI Backend Application (Phase 6)

Exposes REST endpoints for document upload, versioned history,
current Q&A, and historical/as-of Q&A by reusing the existing
Phase 1-5 RAG, temporal, and Kafka modules.
"""

import logging
import re
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, File, Form, HTTPException, Query, Request, UploadFile, status
from fastapi.middleware.cors import CORSMiddleware

from api.dependencies import RAGServices, get_rag_services
from api.schemas import (
    ActiveDocumentSummary,
    AlertTransitionRequest,
    BulkDeleteRequest,
    DatasetDetailResponse,
    DatasetDiffDetailResponse,
    DatasetDiffListResponse,
    DatasetListResponse,
    DatasetRulesUpdateRequest,
    DatasetSummary,
    DatasetTrendsResponse,
    DocumentHistoryResponse,
    DocumentListResponse,
    DocumentUploadResponse,
    DocumentVersionRecord,
    HealthResponse,
    HistoricalQueryRequest,
    QuarantineDecisionRequest,
    QueryRequest,
    QueryResponse,
    SourceCitation,
    StreamingEventsResponse,
    StreamingSummaryResponse,
    StreamingTimeseriesResponse,
)
from src.ingestion.pipeline import (
    ALL_SUPPORTED_EXTENSIONS,
    ingest_file,
    release_quarantined_version,
    soft_delete_file,
)
from src.evaluation import EvaluationRunner, get_default_benchmarks
from src.observability import TraceRecorder, inspect_kafka_observability
from src.quality import resolve_question_quality_warnings
from src.retrieval.multi_source_comparator import MultiSourceComparator
from src.retrieval.source_identity import resolve_explicit_sources_in_query
from src.streaming import make_manual_event_id
from src.structured import UnsafeSQLError
from src.structured.query_planner import extract_named_datasets, resolve_conversational_state
from src.temporal import parse_timestamp

logger = logging.getLogger(__name__)
SUPPORTED_EXTENSIONS = ALL_SUPPORTED_EXTENSIONS


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Pre-warm embedding and reranker models once on startup."""
    application.state.startup_error = None
    if get_rag_services not in application.dependency_overrides:
        try:
            get_rag_services()
        except Exception as exc:
            application.state.startup_error = f"{type(exc).__name__}: {exc}"
            logger.exception("Failed to pre-warm RAGServices during startup")
    yield


app = FastAPI(
    title="Real-Time Streaming RAG API",
    description="FastAPI backend for document ingestion, hybrid+reranked RAG, temporal reasoning, and Kafka streaming.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health_check(
    request: Request,
    services: RAGServices = Depends(get_rag_services),
) -> HealthResponse:
    """Check application, ChromaDB, SQLite, Kafka, and Gemini configuration health."""
    startup_error = getattr(request.app.state, "startup_error", None)
    history = services.version_store.list_history()
    active_docs = [h for h in history if h["is_current"] and h["status"] == "active"]

    return HealthResponse(
        status="degraded" if startup_error else "ok",
        chroma_chunks=services.vector_store.count(),
        active_documents=len(active_docs),
        total_versions=len(history),
        kafka_connected=services.is_kafka_connected(),
        gemini_configured=services.is_gemini_configured(),
    )


@app.post(
    "/documents/upload",
    response_model=DocumentUploadResponse,
    tags=["Documents"],
)
async def upload_document(
    file: UploadFile = File(...),
    valid_from: str | None = Form(default=None),
    logical_doc_id: str | None = Form(default=None),
    services: RAGServices = Depends(get_rag_services),
) -> DocumentUploadResponse:
    """
    Upload a PDF or TXT file, persist it to data/documents/, register its version
    in SQLite, store embeddings in ChromaDB, and publish a Kafka event if available.
    """
    if not file.filename:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Uploaded file must have a filename.",
        )

    safe_name = Path(file.filename).name
    suffix = Path(safe_name).suffix.lower()
    if suffix not in SUPPORTED_EXTENSIONS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                f"Unsupported file type '{suffix}'. "
                f"Supported types: {', '.join(sorted(SUPPORTED_EXTENSIONS))}."
            ),
        )

    if valid_from is not None and valid_from.strip():
        try:
            parse_timestamp(valid_from)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc
    else:
        valid_from = None

    content_bytes = await file.read()
    if not content_bytes:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Uploaded file is empty.",
        )

    dest_path = services.docs_dir / safe_name
    is_modification = dest_path.exists() or bool(
        services.version_store.list_history(document_name=safe_name)
    )
    dest_path.write_bytes(content_bytes)

    proc_start_dt = datetime.now(timezone.utc)
    t0 = time.monotonic()
    manual_event_id = make_manual_event_id(safe_name)
    event_type = "DOCUMENT_MODIFIED" if is_modification else "DOCUMENT_ADDED"

    try:
        result = ingest_file(
            file_path=dest_path,
            embedder=services.embedder,
            vector_store=services.vector_store,
            version_store=services.version_store,
            dataset_store=services.dataset_store,
            valid_from=valid_from,
            logical_doc_id=logical_doc_id,
            quality_store=services.quality_store,
            allow_reupload=True,
        )
    except (RuntimeError, ValueError) as exc:
        try:
            services.metrics_store.record_event_outcome(
                event_id=manual_event_id,
                event_type=event_type,
                source_filename=safe_name,
                ingestion_source="manual_upload",
                ingestion_status="failed",
                event_timestamp=proc_start_dt,
                processing_timestamp=proc_start_dt,
                completion_timestamp=datetime.now(timezone.utc),
                processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                error_summary=str(exc),
            )
        except Exception:
            logger.exception("Failed to record manual upload failure metric")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to ingest '{safe_name}': {exc}",
        ) from exc

    ver = result["version"]
    chunks_added = result["chunks_added"]
    dataset_summaries = [DatasetSummary(**ds) for ds in result.get("datasets", [])]

    try:
        services.metrics_store.record_event_outcome(
            event_id=manual_event_id,
            event_type=event_type,
            source_filename=safe_name,
            ingestion_source="manual_upload",
            ingestion_status="unchanged" if result["status"] == "unchanged" else "success",
            event_timestamp=proc_start_dt,
            processing_timestamp=proc_start_dt,
            completion_timestamp=datetime.now(timezone.utc),
            processing_duration_ms=(time.monotonic() - t0) * 1000.0,
            document_id=ver["document_id"],
            version_id=ver["version_id"],
        )
    except Exception:
        logger.exception("Failed to record manual upload success metric")

    # Publish to Kafka when reachable; shared ingest_file() ensures idempotency.
    kafka_meta = {"valid_from": valid_from} if valid_from else {}
    kafka_published = services.try_publish_kafka_event(
        file_path=dest_path,
        is_modification=is_modification,
        logical_doc_id=ver["document_id"],
        metadata=kafka_meta,
    )

    # Phase 10: record lineage graph, trace, audit event, and complete lease (non-fatal)
    obs = getattr(services, "obs_store", None)
    if obs is not None:
        try:
            doc_id = ver["document_id"]
            vid = ver["version_id"]
            obs.upsert_node(
                node_id=f"doc:{doc_id}",
                node_type="source_document",
                label=safe_name,
                document_id=doc_id,
                granularity="document",
                status="active",
                metadata={"source_filename": safe_name, "source_category": result["source_category"]},
            )
            obs.upsert_node(
                node_id=f"ver:{vid}",
                node_type="document_version",
                label=f"{safe_name} v{ver['version_number']}",
                document_id=doc_id,
                version_id=vid,
                granularity="version",
                status="active",
                metadata={"version_number": ver["version_number"], "valid_from": ver["valid_from"], "content_hash": ver.get("content_hash")},
            )
            obs.add_edge(source_node_id=f"doc:{doc_id}", target_node_id=f"ver:{vid}", relation_type="HAS_VERSION", granularity="version")
            obs.upsert_node(
                node_id=f"evt:{manual_event_id}",
                node_type="ingestion_event",
                label=f"{event_type} ({result['status']})",
                document_id=doc_id,
                version_id=vid,
                granularity="document",
                status=result["status"],
                metadata={"ingestion_source": "manual_upload", "kafka_published": kafka_published},
            )
            obs.add_edge(source_node_id=f"ver:{vid}", target_node_id=f"evt:{manual_event_id}", relation_type="INGESTED_BY", granularity="version")
            if chunks_added > 0:
                cnode = f"chunks:{vid}"
                obs.upsert_node(
                    node_id=cnode,
                    node_type="vector_chunk_group",
                    label=f"ChromaDB chunks ({chunks_added})",
                    document_id=doc_id,
                    version_id=vid,
                    granularity="chunk_group",
                    status="active",
                    metadata={"chunk_count": chunks_added},
                )
                obs.add_edge(source_node_id=f"ver:{vid}", target_node_id=cnode, relation_type="PRODUCED_CHUNKS", granularity="chunk_group")
            for ds in dataset_summaries:
                ds_node = f"ds:{ds.dataset_id}"
                obs.upsert_node(
                    node_id=ds_node,
                    node_type="structured_table",
                    label=ds.sheet_name or ds.file_name,
                    document_id=doc_id,
                    version_id=vid,
                    dataset_id=ds.dataset_id,
                    sheet_name=ds.sheet_name,
                    granularity="sheet" if ds.sheet_name else "table",
                    status="active",
                    metadata={"row_count": ds.row_count, "column_count": ds.column_count, "columns": [c.name for c in ds.schema_info]},
                )
                obs.add_edge(source_node_id=f"ver:{vid}", target_node_id=ds_node, relation_type="PRODUCED_TABLE", granularity="table")
            obs.record_audit_event(
                event_type="document_uploaded" if not is_modification else "version_created",
                status="ok",
                document_id=doc_id,
                version_id=vid,
                target_label=safe_name,
                details={"source_category": result["source_category"], "chunks_added": chunks_added, "ingestion_status": result["status"]},
            )
            trc = TraceRecorder(
                obs,
                trace_type="ingestion",
                operation_name="POST /documents/upload",
                event_id=manual_event_id,
                document_id=doc_id,
                version_id=vid,
                metadata={"file_name": safe_name, "source_category": result["source_category"]},
            )
            trc.finish(status="ok")
        except Exception:
            logger.exception("Phase 10 lineage recording failed (non-fatal)")

    msg = (
        f"Document '{safe_name}' is unchanged (current: v{ver['version_number']})."
        if result["status"] == "unchanged"
        else f"Document '{safe_name}' ingested as v{ver['version_number']} ({chunks_added} chunks added)."
    )

    return DocumentUploadResponse(
        status=result["status"],
        source_category=result["source_category"],
        file_name=safe_name,
        document_id=ver["document_id"],
        version_number=ver["version_number"],
        version_id=ver["version_id"],
        valid_from=ver["valid_from"],
        chunks_added=chunks_added,
        kafka_event_published=kafka_published,
        message=msg,
        datasets=dataset_summaries,
    )


@app.get("/documents", response_model=DocumentListResponse, tags=["Documents"])
def list_documents(
    services: RAGServices = Depends(get_rag_services),
) -> DocumentListResponse:
    """List currently active documents stored in the system."""
    history = services.version_store.list_history()
    active = [
        ActiveDocumentSummary(
            document_id=rec["document_id"],
            document_name=rec["document_name"],
            source_filename=rec["source_filename"],
            current_version=rec["version_number"],
            version_id=rec["version_id"],
            valid_from=rec["valid_from"],
        )
        for rec in history
        if rec["is_current"] and rec["status"] == "active"
    ]
    return DocumentListResponse(documents=active, total_documents=len(active))


@app.get("/documents/history", response_model=DocumentHistoryResponse, tags=["Documents"])
def get_document_history(
    document_name: str | None = Query(default=None, description="Optional document name or ID filter."),
    services: RAGServices = Depends(get_rag_services),
) -> DocumentHistoryResponse:
    """Return full document version history (current, historical, and soft-deleted)."""
    records = services.version_store.list_history(document_name=document_name)
    history = [DocumentVersionRecord(**rec) for rec in records]
    return DocumentHistoryResponse(history=history, total_versions=len(history))


@app.get("/documents/trash", tags=["Documents"])
def list_trashed_documents(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """List soft-deleted logical documents and individually soft-deleted versions in Trash."""
    doc_items = services.version_store.list_trash()
    all_hist = services.version_store.list_history()
    doc_ver_counts: dict[str, int] = {}
    for h in all_hist:
        doc_ver_counts[h["document_id"]] = doc_ver_counts.get(h["document_id"], 0) + 1
    for item in doc_items:
        item["version_count"] = doc_ver_counts.get(item["document_id"], 0)

    trashed_doc_ids = {d["document_id"] for d in doc_items}
    deleted_versions = [
        h for h in all_hist
        if h["status"] == "deleted" and h["document_id"] not in trashed_doc_ids
    ]
    return {
        "documents": doc_items,
        "deleted_versions": deleted_versions,
        "total": len(doc_items) + len(deleted_versions),
    }


@app.delete("/documents/versions/{version_id}", tags=["Documents"])
def soft_delete_version_endpoint(
    version_id: str,
    promote_previous: bool = Query(default=False, description="Promote earlier valid version if deleting current."),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Soft-delete an individual version (moving it to Trash without silently promoting older versions)."""
    try:
        return services.deletion_coordinator.soft_delete_version(
            version_id, promote_previous=promote_previous
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@app.post("/documents/versions/{version_id}/restore", tags=["Documents"])
def restore_version_endpoint(
    version_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Restore a single soft-deleted version from Trash."""
    try:
        return services.deletion_coordinator.restore_version(version_id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@app.delete("/documents/versions/{version_id}/permanent", tags=["Documents"])
def permanently_delete_version_endpoint(
    version_id: str,
    confirm: bool = Query(default=False, description="Must be true to permanently delete."),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Permanently delete a single version across all stores."""
    if not confirm:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pass ?confirm=true to permanently delete a version.",
        )
    try:
        return services.deletion_coordinator.permanently_delete_version(version_id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@app.post("/documents/bulk-delete", tags=["Documents"])
def bulk_delete_endpoint(
    body: BulkDeleteRequest,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Bulk soft-delete or permanently delete selected documents/versions."""
    if body.permanent and not body.confirm:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Permanent bulk deletion requires confirm=true.",
        )
    return services.deletion_coordinator.bulk_delete(
        document_ids=body.document_ids,
        version_ids=body.version_ids,
        permanent=body.permanent,
    )


@app.delete("/documents/{document_id}", tags=["Documents"])
def soft_delete_document_endpoint(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Soft-delete a document (move to Trash) while preserving all historical data."""
    try:
        res = services.deletion_coordinator.soft_delete_document(document_id)
        obs = getattr(services, "obs_store", None)
        if obs is not None:
            try:
                obs.record_audit_event(event_type="document_trashed", status="ok", document_id=document_id, target_label=document_id)
            except Exception:
                pass
        return res
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc


@app.post("/documents/{document_id}/restore", tags=["Documents"])
def restore_document_endpoint(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Restore a soft-deleted document from Trash and re-activate its latest version."""
    try:
        res = services.deletion_coordinator.restore_document(document_id)
        obs = getattr(services, "obs_store", None)
        if obs is not None:
            try:
                obs.record_audit_event(event_type="document_restored", status="ok", document_id=document_id, target_label=document_id)
            except Exception:
                pass
        return res
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc


@app.delete("/documents/{document_id}/permanent", tags=["Documents"])
def permanently_delete_document_endpoint(
    document_id: str,
    confirm: bool = Query(default=False, description="Must be true to permanently delete."),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Permanently delete a document's SQLite, ChromaDB, DatasetStore, quality records, and managed files."""
    if not confirm:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Pass ?confirm=true to permanently delete a document.",
        )
    try:
        res = services.deletion_coordinator.permanently_delete_document(document_id)
        obs = getattr(services, "obs_store", None)
        if obs is not None:
            try:
                obs.redact_document_lineage(document_id)
                obs.record_audit_event(event_type="document_permanently_deleted", status="ok", document_id=document_id, target_label="[PERMANENTLY DELETED]")
            except Exception:
                pass
        return res
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc


@app.get("/datasets", response_model=DatasetListResponse, tags=["Datasets"])
def list_datasets(
    current_only: bool = Query(default=True, description="Only return active current dataset versions."),
    document_id: str | None = Query(default=None),
    file_name: str | None = Query(default=None),
    services: RAGServices = Depends(get_rag_services),
) -> DatasetListResponse:
    """List structured datasets (CSV, Excel sheets, JSON) with schema and validation metadata."""
    records = services.dataset_store.list_datasets(
        current_only=current_only,
        document_id=document_id,
        file_name=file_name,
    )
    datasets = [DatasetSummary(**rec) for rec in records]
    return DatasetListResponse(datasets=datasets, total_datasets=len(datasets))


@app.get("/datasets/diffs", response_model=DatasetDiffListResponse, tags=["Datasets"])
def list_dataset_diffs(
    document_id: str | None = Query(default=None),
    to_version_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    services: RAGServices = Depends(get_rag_services),
) -> DatasetDiffListResponse:
    """List persisted dataset version-pair diff reports."""
    diffs = services.diff_store.list_diffs(
        document_id=document_id,
        to_version_id=to_version_id,
        limit=limit,
    )
    return DatasetDiffListResponse(diffs=diffs, total_diffs=len(diffs))


@app.get("/datasets/diffs/{diff_id}", response_model=DatasetDiffDetailResponse, tags=["Datasets"])
def get_dataset_diff(
    diff_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> DatasetDiffDetailResponse:
    """Retrieve a specific immutable dataset version diff report."""
    diff = services.diff_store.get_diff(diff_id)
    if diff is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Diff '{diff_id}' not found.",
        )
    return DatasetDiffDetailResponse(diff=diff)


@app.get("/datasets/{document_id}/versions", response_model=DatasetListResponse, tags=["Datasets"])
def list_dataset_versions(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> DatasetListResponse:
    """List all structured dataset versions (current and historical) for a document_id."""
    records = services.dataset_store.list_datasets(
        current_only=False,
        document_id=document_id,
    )
    datasets = [DatasetSummary(**rec) for rec in records]
    return DatasetListResponse(datasets=datasets, total_datasets=len(datasets))


@app.get("/datasets/{document_id}/trends", response_model=DatasetTrendsResponse, tags=["Datasets"])
def get_dataset_trends(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> DatasetTrendsResponse:
    """Compute historical metric trends (row count and numeric SUM/AVG/MIN/MAX) across dataset versions."""
    history = sorted(
        services.version_store.list_history(document_name=document_id),
        key=lambda h: int(h.get("version_number") or 0),
    )
    if not history:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No versions found for document '{document_id}'.",
        )

    version_ids = [h["version_id"] for h in history]
    ds_records = services.dataset_store.get_datasets_for_versions(version_ids)
    ds_by_ver: dict[str, list[dict]] = {}
    for ds in ds_records:
        ds_by_ver.setdefault(ds["version_id"], []).append(ds)

    from src.structured.version_diff import NUMERIC_DTYPES, _compute_numeric_stats

    trend_versions: list[dict] = []
    file_name = history[0].get("source_filename") or history[0].get("document_name")
    for h in history:
        for ds in ds_by_ver.get(h["version_id"], []):
            df = services.diff_store._read_table_df(ds["table_name"])
            numeric_summary: dict[str, dict] = {}
            for col in ds["schema"]:
                if col["dtype"] in NUMERIC_DTYPES:
                    numeric_summary[col["name"]] = _compute_numeric_stats(df, col["name"])
            trend_versions.append(
                {
                    "version_id": h["version_id"],
                    "version_number": h["version_number"],
                    "valid_from": h["valid_from"],
                    "valid_to": h["valid_to"],
                    "is_current": h["is_current"],
                    "status": h["status"],
                    "dataset_id": ds["dataset_id"],
                    "sheet_name": ds.get("sheet_name"),
                    "row_count": ds["row_count"],
                    "column_count": ds["column_count"],
                    "numeric_metrics": numeric_summary,
                }
            )

    return DatasetTrendsResponse(
        document_id=document_id,
        file_name=file_name,
        versions=trend_versions,
        total_versions=len(trend_versions),
    )


@app.get(
    "/analytics/streaming/summary",
    response_model=StreamingSummaryResponse,
    tags=["Streaming Analytics"],
)
def get_streaming_summary(
    time_axis: str = Query(default="processing", pattern="^(processing|event)$"),
    services: RAGServices = Depends(get_rag_services),
) -> StreamingSummaryResponse:
    """Return rolling 5m, 1h, and 24h streaming/ingestion metrics plus lifetime totals."""
    summary = services.metrics_store.get_summary(time_axis=time_axis)
    return StreamingSummaryResponse(**summary)


@app.get(
    "/analytics/streaming/timeseries",
    response_model=StreamingTimeseriesResponse,
    tags=["Streaming Analytics"],
)
def get_streaming_timeseries(
    window_type: str = Query(default="tumbling", pattern="^(tumbling|sliding)$"),
    lookback_minutes: int = Query(default=60, ge=5, le=10080),
    bucket_minutes: int = Query(default=5, ge=1, le=1440),
    slide_minutes: int | None = Query(default=None, ge=1, le=720),
    time_axis: str = Query(default="processing", pattern="^(processing|event)$"),
    services: RAGServices = Depends(get_rag_services),
) -> StreamingTimeseriesResponse:
    """Return tumbling or sliding windowed throughput and latency time-series."""
    buckets = services.metrics_store.get_windowed_timeseries(
        window_type=window_type,
        lookback_minutes=lookback_minutes,
        bucket_minutes=bucket_minutes,
        slide_minutes=slide_minutes,
        time_axis=time_axis,
    )
    return StreamingTimeseriesResponse(
        window_type=window_type,
        lookback_minutes=lookback_minutes,
        bucket_minutes=bucket_minutes,
        time_axis=time_axis,
        buckets=buckets,
    )


@app.get(
    "/analytics/streaming/events",
    response_model=StreamingEventsResponse,
    tags=["Streaming Analytics"],
)
def get_streaming_events(
    limit: int = Query(default=50, ge=1, le=500),
    status_filter: str | None = Query(default=None, alias="status"),
    ingestion_source: str | None = Query(default=None),
    services: RAGServices = Depends(get_rag_services),
) -> StreamingEventsResponse:
    """List recent streaming and manual ingestion events with latency and status."""
    events = services.metrics_store.list_recent_events(
        limit=limit,
        status_filter=status_filter,
        ingestion_source=ingestion_source,
    )
    return StreamingEventsResponse(events=events, total_events=len(events))


@app.get("/quality/summary", tags=["Data Quality"])
def get_quality_summary(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """Return overall data quality health counts, active reports, and unresolved alerts."""
    history = services.version_store.list_history()
    active_versions = [
        h for h in history if h["is_current"] and h["status"] == "active"
    ]
    active_vids = [h["version_id"] for h in active_versions]
    reports = services.quality_store.get_reports_for_versions(active_vids)
    reports_by_vid: dict[str, list[dict]] = {}
    for r in reports:
        reports_by_vid.setdefault(r["version_id"], []).append(r)

    healthy_count = 0
    warning_count = 0
    critical_count = 0
    unassessed_count = 0
    scores: list[float] = []

    for h in active_versions:
        v_reps = reports_by_vid.get(h["version_id"], [])
        if not v_reps:
            unassessed_count += 1
            continue
        statuses = {r["status"] for r in v_reps}
        for r in v_reps:
            if r["overall_score"] is not None:
                scores.append(float(r["overall_score"]))
        if "Critical" in statuses:
            critical_count += 1
        elif "Warning" in statuses:
            warning_count += 1
        elif "Healthy" in statuses:
            healthy_count += 1
        else:
            unassessed_count += 1

    open_alerts = services.alert_store.list_alerts(state="open", limit=200)
    critical_alerts = [a for a in open_alerts if a["severity"] == "critical"]
    quarantined = [h for h in history if h["status"] == "quarantined"]

    return {
        "active_versions_count": len(active_versions),
        "assessed_count": len(active_versions) - unassessed_count,
        "healthy_count": healthy_count,
        "warning_count": warning_count,
        "critical_count": critical_count,
        "unassessed_count": unassessed_count,
        "average_score": round(sum(scores) / len(scores), 2) if scores else None,
        "open_alerts_count": len(open_alerts),
        "critical_alerts_count": len(critical_alerts),
        "quarantined_versions_count": len(quarantined),
    }


@app.get("/quality/reports", tags=["Data Quality"])
def list_quality_reports(
    document_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=100, ge=1, le=500),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    reports = services.quality_store.list_reports(
        document_id=document_id,
        status=status_filter,
        limit=limit,
    )
    return {"reports": reports, "total_reports": len(reports)}


@app.get("/quality/reports/{document_id}/trends", tags=["Data Quality"])
def get_quality_trends(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    history = sorted(
        services.version_store.list_history(document_name=document_id),
        key=lambda h: int(h.get("version_number") or 0),
    )
    if not history:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No versions found for '{document_id}'.",
        )
    reports = services.quality_store.get_reports_for_versions(
        [h["version_id"] for h in history]
    )
    by_vid = {r["version_id"]: r for r in reports}
    items = []
    for h in history:
        rep = by_vid.get(h["version_id"])
        items.append(
            {
                "version_id": h["version_id"],
                "version_number": h["version_number"],
                "status": h["status"],
                "is_current": h["is_current"],
                "recorded_at": h["recorded_at"],
                "quality_score": rep["overall_score"] if rep else None,
                "quality_status": rep["status"] if rep else "Unassessed",
                "issue_counts": rep["issue_counts"] if rep else {},
            }
        )
    return {"document_id": document_id, "trends": items}


@app.get("/quality/drift", tags=["Data Quality"])
def list_schema_drift_reports(
    document_id: str | None = Query(default=None),
    to_version_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    reports = services.drift_detector.list_drift_reports(
        document_id=document_id,
        to_version_id=to_version_id,
        limit=limit,
    )
    return {"drift_reports": reports, "total_reports": len(reports)}


@app.get("/quality/anomalies", tags=["Data Quality"])
def list_anomalies(
    document_id: str | None = Query(default=None),
    version_id: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    items = services.anomaly_detector.list_anomalies(
        document_id=document_id,
        version_id=version_id,
        severity=severity,
        limit=limit,
    )
    return {"anomalies": items, "total_anomalies": len(items)}


@app.get("/quality/alerts", tags=["Data Quality"])
def list_quality_alerts(
    document_id: str | None = Query(default=None),
    state: str | None = Query(default=None),
    severity: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    alerts = services.alert_store.list_alerts(
        document_id=document_id,
        state=state,
        severity=severity,
        limit=limit,
    )
    return {"alerts": alerts, "total_alerts": len(alerts)}


@app.post("/quality/alerts/{alert_id}/transition", tags=["Data Quality"])
def transition_quality_alert(
    alert_id: str,
    body: AlertTransitionRequest,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    updated = services.alert_store.transition_alert(
        alert_id=alert_id,
        new_state=body.state,
        note=body.note,
    )
    if updated is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Alert '{alert_id}' not found.",
        )
    return {"alert": updated}


@app.get("/quality/rules/{document_id}", tags=["Data Quality"])
def get_dataset_quality_rules(
    document_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    return {
        "document_id": document_id,
        "rules": services.quality_store.get_dataset_rules(document_id),
    }


@app.put("/quality/rules/{document_id}", tags=["Data Quality"])
def update_dataset_quality_rules(
    document_id: str,
    body: DatasetRulesUpdateRequest,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    return services.quality_store.set_dataset_rules(document_id, body.rules)


@app.get("/quality/quarantine", tags=["Data Quality"])
def list_quarantined_versions(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    history = services.version_store.list_history()
    quarantined = [h for h in history if h["status"] in {"quarantined", "rejected"}]
    return {"versions": quarantined, "total": len(quarantined)}


@app.post("/quality/quarantine/{version_id}/review", tags=["Data Quality"])
def review_quarantined_version(
    version_id: str,
    body: QuarantineDecisionRequest,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    try:
        if body.action == "release":
            updated = release_quarantined_version(
                version_id=version_id,
                version_store=services.version_store,
                vector_store=services.vector_store,
                dataset_store=services.dataset_store,
            )
        else:
            res = services.version_store.set_version_status(version_id, "rejected")
            updated = res["version"]
            services.dataset_store.sync_version_status(
                version_id=version_id,
                is_current=False,
                status="rejected",
            )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    return {"version": updated, "action": body.action}


@app.post("/quality/backfill", tags=["Data Quality"])
def backfill_existing_quality(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    """
    Safely profile existing active structured/unstructured versions that have not yet
    been assessed, without quarantining or modifying active versions.
    """
    from src.quality import DataQualityProfiler

    profiler = DataQualityProfiler()
    history = services.version_store.list_history()
    existing_vids = {
        r["version_id"] for r in services.quality_store.list_reports(limit=500)
    }
    assessed = 0
    for h in history:
        if h["version_id"] in existing_vids or h["status"] == "deleted":
            continue
        ds_list = services.dataset_store.get_datasets_for_versions([h["version_id"]])
        if ds_list:
            rules = services.quality_store.get_dataset_rules(h["document_id"])
            for ds in ds_list:
                df = services.diff_store._read_table_df(ds["table_name"])
                rep = profiler.profile_structured_dataset(
                    file_path=services.docs_dir / ds["file_name"],
                    dataset={**ds, "dataframe": df},
                    document_id=h["document_id"],
                    version_id=h["version_id"],
                    rules=rules,
                )
                services.quality_store.save_quality_report(rep)
            assessed += 1
    return {"backfilled_versions": assessed}


@app.get("/datasets/{dataset_id}/schema", response_model=DatasetDetailResponse, tags=["Datasets"])
def get_dataset_schema(
    dataset_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> DatasetDetailResponse:
    """Retrieve schema, column statistics, and validation report for a specific dataset_id."""
    record = services.dataset_store.get_dataset_metadata(dataset_id)
    if record is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Dataset '{dataset_id}' not found.",
        )
    return DatasetDetailResponse(dataset=DatasetSummary(**record))


def _build_query_quality_context(
    services: RAGServices,
    version_ids: list[str],
    question: str = "",
    columns_used: list[str] | None = None,
    is_direct_lookup: bool = False,
) -> tuple[list[dict], dict | None]:
    """
    Build concise, evidence-linked trust warnings derived ONLY from the exact
    document/dataset versions actually used to answer the query.
    """
    unique_vids = list(dict.fromkeys(v for v in version_ids if v))
    if not unique_vids:
        return [], None

    reports = services.quality_store.get_reports_for_versions(unique_vids)
    anomalies = [
        an
        for vid in unique_vids
        for an in services.anomaly_detector.list_anomalies(version_id=vid, limit=20)
    ]
    drifts = [
        dr
        for vid in unique_vids
        for dr in services.drift_detector.list_drift_reports(to_version_id=vid, limit=10)
    ]
    ver_num_map = {
        h["version_id"]: h.get("version_number")
        for h in services.version_store.list_history()
        if h["version_id"] in unique_vids
    }
    return resolve_question_quality_warnings(
        question=question,
        version_ids=unique_vids,
        quality_reports=reports,
        anomalies=anomalies,
        drift_reports=drifts,
        version_numbers=ver_num_map,
        columns_used=columns_used,
        is_direct_lookup=is_direct_lookup,
    )


def _execute_query(
    req: QueryRequest,
    time_mode: str,
    as_of_date: str | None,
    services: RAGServices,
) -> QueryResponse:
    """Shared helper for current and historical/as-of Q&A endpoints."""
    cleaned_question = req.question.strip()
    if not cleaned_question:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Question cannot be empty.",
        )

    history_dicts = [
        {"role": turn.role, "text": turn.text} for turn in req.chat_history[-6:]
    ]
    active_datasets = [
        ds for ds in services.dataset_store.list_datasets(current_only=False)
        if ds.get("status") not in {"deleted", "quarantined", "rejected"}
    ]
    convo_state = resolve_conversational_state(
        cleaned_question,
        history_dicts,
        comparison_context=req.comparison_context,
        all_datasets=active_datasets,
    )

    # Strict source identity resolution BEFORE retrieval or SQL execution.
    # Prevents OS_Test.pdf / missing PDFs from silently falling back to unrelated
    # PDFs or emitting irrelevant employee quality warnings.
    explicit_source_res: dict | None = None
    if not (req.assistant_mode == "compare" and req.comparison_sources and len(req.comparison_sources) >= 2):
        explicit_source_res = resolve_explicit_sources_in_query(
            cleaned_question,
            services.version_store,
            services.dataset_store,
            explicit_document_name=req.document_name,
            explicit_version_numbers=req.version_numbers,
            time_mode=time_mode,
        )
        if explicit_source_res["status"] == "source_unavailable":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"{explicit_source_res['reason']}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Verify the exact filename in Data Workspace or check whether the source was moved to Trash or quarantined."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                quality_warnings=[],
                quality_metadata=None,
            )
        if explicit_source_res["status"] == "version_unavailable":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"{explicit_source_res['reason']}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Check the Document History panel to see which version numbers exist for this source."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                quality_warnings=[],
                quality_metadata=None,
            )
        if explicit_source_res["status"] == "ambiguous_source":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"{explicit_source_res['reason']}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Select the specific source in the filter dropdown so unrelated documents are not mixed."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                quality_warnings=[],
                quality_metadata=None,
            )

    use_structured_engine = req.assistant_mode == "data_analysis"
    effective_comparison_sources = req.comparison_sources
    if req.assistant_mode == "compare":
        named_in_q = extract_named_datasets(cleaned_question, active_datasets)
        resolved_explicit = (explicit_source_res or {}).get("resolved_sources", [])
        if (
            not (effective_comparison_sources and len(effective_comparison_sources) >= 2)
            and explicit_source_res
            and len(resolved_explicit) >= 2
            and (
                explicit_source_res.get("has_mixed_types")
                or any(not s["is_structured"] for s in resolved_explicit)
            )
        ):
            # Auto-route explicit multi-PDF, multi-version (e.g. v1 vs v4 or all 4 versions),
            # and mixed PDF + CSV comparisons through MultiSourceComparator!
            from api.schemas import ComparisonSourceSpec

            effective_comparison_sources = [
                ComparisonSourceSpec(
                    document_id=s["document_id"],
                    version_id=s["version_id"],
                    version_number=s.get("version_number"),
                )
                for s in resolved_explicit
            ]
        elif (
            (req.dataset_a and req.dataset_b)
            or len(named_in_q) >= 2
            or (
                convo_state.get("comparison_state") is not None
                and (convo_state.get("is_comparative_followup") or convo_state.get("single_dataset_override"))
            )
        ):
            use_structured_engine = True

    if req.assistant_mode == "compare" and effective_comparison_sources and len(effective_comparison_sources) >= 2:
        comparator = MultiSourceComparator(
            retriever=services.retriever,
            version_store=services.version_store,
            dataset_store=services.dataset_store,
            analyzer=services.get_analyzer(),
        )
        raw_specs = [s.model_dump() for s in effective_comparison_sources]
        resolved_info = comparator.resolve_sources(raw_specs)
        resolved_list = resolved_info["resolved"]
        # If exactly 2 structured datasets (and no unstructured docs), use StructuredAnalyzer SQL comparison
        if (
            len(resolved_list) == 2
            and all(s["is_structured"] for s in resolved_list)
            and not resolved_info["missing"]
        ):
            req.dataset_a = resolved_list[0]["document_id"]
            req.dataset_b = resolved_list[1]["document_id"]
            req.version_a = resolved_list[0]["version_number"]
            req.version_b = resolved_list[1]["version_number"]
            use_structured_engine = True
        else:
            cmp_res = comparator.compare(
                cleaned_question,
                raw_specs,
                per_source_top_k=max(req.top_k, 4),
                search_mode=req.search_mode,
                use_reranker=req.use_reranker,
                max_distance=req.max_distance,
            )
            if cmp_res["status"] == "sources_unavailable":
                return QueryResponse(
                    question=cleaned_question,
                    answer=(
                        "Source-Based Information\n"
                        f"None of the requested comparison sources are available ({', '.join(cmp_res['missing'])}).\n\n"
                        "Additional AI Explanation (General AI-generated information)\n"
                        "Ensure the selected documents or versions exist and have not been moved to Trash or quarantined."
                    ),
                    sources=[],
                    assistant_mode=req.assistant_mode,
                    time_mode=time_mode,
                    as_of_date=as_of_date,
                )
            try:
                generator = services.get_generator()
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail=str(exc),
                ) from exc
            try:
                gen_res = generator.generate_multi_source_comparison_answer(
                    cleaned_question,
                    per_source_evidence=cmp_res["per_source_evidence"],
                    deterministic_diffs=cmp_res["deterministic_diffs"],
                    structured_results=cmp_res["structured_results"],
                    truncation_notice=cmp_res["truncation_notice"],
                    chat_history=history_dicts,
                )
            except RuntimeError as exc:
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail=str(exc),
                ) from exc

            citations = [SourceCitation(**src) for src in gen_res["sources"]]
            q_warnings, q_meta = _build_query_quality_context(
                services,
                [src.version_id for src in citations if src.version_id],
                question=cleaned_question,
            )
            return QueryResponse(
                question=cleaned_question,
                answer=gen_res["answer"],
                sources=citations,
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                quality_warnings=q_warnings,
                quality_metadata=q_meta,
            )

    if use_structured_engine:
        try:
            analyzer = services.get_analyzer()
            analysis_query = convo_state["resolved_question"]

            eff_doc_name = req.document_name
            eff_dataset_a = req.dataset_a
            eff_dataset_b = req.dataset_b
            eff_version_a = req.version_a
            eff_version_b = req.version_b
            eff_cross_version = req.cross_version

            if not (eff_dataset_a and eff_dataset_b):
                if convo_state.get("single_dataset_override"):
                    eff_doc_name = convo_state["single_dataset_override"]
                    eff_dataset_a = None
                    eff_dataset_b = None
                    eff_cross_version = False
                elif convo_state.get("comparison_state") and (
                    convo_state.get("is_comparative_followup") or not eff_doc_name
                ):
                    cmp_state = convo_state["comparison_state"]
                    eff_dataset_a = cmp_state.get("dataset_a_doc_id")
                    eff_dataset_b = cmp_state.get("dataset_b_doc_id")
                    if eff_version_a is None:
                        eff_version_a = cmp_state.get("version_a_number")
                    if eff_version_b is None:
                        eff_version_b = cmp_state.get("version_b_number")

            analysis_result = analyzer.analyze(
                analysis_query,
                time_mode=time_mode,
                as_of_date=as_of_date,
                document_name=eff_doc_name,
                version_numbers=req.version_numbers,
                compare_dates=req.compare_dates,
                cross_version=eff_cross_version,
                dataset_a=eff_dataset_a,
                dataset_b=eff_dataset_b,
                version_a=eff_version_a,
                version_b=eff_version_b,
            )
        except (ValueError, UnsafeSQLError) as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc
        except TimeoutError as exc:
            raise HTTPException(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                detail=str(exc),
            ) from exc
        except RuntimeError as exc:
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=str(exc),
            ) from exc

        if analysis_result["status"] == "destructive_blocked":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    "No destructive SQL was generated or executed. Data Analysis Mode only permits read-only SELECT queries against registered datasets.\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "To remove or deactivate a dataset, use the authorized document management or quarantine controls rather than SQL."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "non_analytical_in_data_mode":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    "No SQL query was executed because this question is conceptual or document-based rather than an analytical query over your structured datasets.\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Switch to Document Mode or Learning Mode to answer conceptual and PDF-grounded questions with accurate document citations."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "version_unavailable":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"{analysis_result.get('reason')}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "No SQL query was executed because the requested version does not exist for the selected dataset."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "missing_columns":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"{analysis_result.get('reason')}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "No SQL query was executed because the requested field is absent from the dataset schema."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "ambiguous_datasets":
            candidates = analysis_result.get("candidates", [])
            names = ", ".join(
                f"{c['file_name']} ({c['document_id']})" for c in candidates
            )
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"Multiple structured datasets could match this cross-version question: {names}. "
                    "Please select a specific dataset in the filter dropdown or mention the filename so the comparison runs on the exact dataset.\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Cross-version SQL comparisons require a single unambiguous logical dataset so unrelated schemas are not joined or compared."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "incompatible_schemas":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    f"The selected dataset versions cannot be compared directly: {analysis_result.get('reason') or 'schemas share no common columns.'}\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Select versions that share at least one common column or inspect each version individually."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        if analysis_result["status"] == "no_datasets":
            return QueryResponse(
                question=cleaned_question,
                answer=(
                    "Source-Based Information\n"
                    "No matching structured datasets (CSV, Excel, or JSON) were found for the "
                    "requested criteria, so no calculations could be performed.\n\n"
                    "Additional AI Explanation (General AI-generated information)\n"
                    "Upload a CSV, Excel (.xlsx), or JSON dataset in Data Workspace first, "
                    "or adjust your document/date filters."
                ),
                sources=[],
                assistant_mode=req.assistant_mode,
                time_mode=time_mode,
                as_of_date=as_of_date,
                analysis_metadata=None,
            )

        try:
            generator = services.get_generator()
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc

        history_payload = [
            {"role": turn.role, "text": turn.text} for turn in req.chat_history[-6:]
        ]
        try:
            result = generator.generate_data_analysis_answer(
                cleaned_question,
                analysis_result,
                chat_history=history_payload,
            )
        except RuntimeError as exc:
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=str(exc),
            ) from exc

        citations = [SourceCitation(**src) for src in result["sources"]]
        is_lookup = bool(
            re.search(r"\b(which\s+city|what\s+(?:is|was)\s+.*\b(city|salary)\b|confirm\s+this)\b", analysis_query, re.IGNORECASE)
            and not re.search(r"\b(average|avg|sum|total|median|typical|outlier|all\s+employees|group)\b", analysis_query, re.IGNORECASE)
        )
        q_warnings, q_meta = _build_query_quality_context(
            services,
            [src.version_id for src in citations if src.version_id],
            question=analysis_query,
            columns_used=analysis_result.get("columns_used"),
            is_direct_lookup=is_lookup,
        )
        updated_comparison_context: dict[str, Any] | None = None
        used_ds = analysis_result.get("datasets_used", [])
        if analysis_result.get("comparison_methodology") == "cross_dataset_sql" and len(used_ds) >= 2:
            ds0, ds1 = used_ds[0], used_ds[1]
            updated_comparison_context = {
                "comparison_type": "cross_dataset",
                "dataset_a_doc_id": ds0.get("document_id"),
                "dataset_b_doc_id": ds1.get("document_id"),
                "dataset_a_name": ds0.get("file_name"),
                "dataset_b_name": ds1.get("file_name"),
                "version_a_id": ds0.get("version_id"),
                "version_b_id": ds1.get("version_id"),
                "version_a_number": ds0.get("version_number"),
                "version_b_number": ds1.get("version_number"),
                "sheet_a": ds0.get("sheet_name"),
                "sheet_b": ds1.get("sheet_name"),
                "matching_key": analysis_result.get("matching_key"),
                "previous_operation": cleaned_question,
            }

        return QueryResponse(
            question=cleaned_question,
            answer=result["answer"],
            sources=citations,
            assistant_mode=req.assistant_mode,
            time_mode=time_mode,
            as_of_date=as_of_date,
            analysis_metadata={
                "sql": analysis_result["sql"],
                "columns_used": analysis_result["columns_used"],
                "row_count": analysis_result["row_count"],
                "truncated": analysis_result["truncated"],
                "comparison_methodology": analysis_result.get("comparison_methodology", "single_version_sql"),
                "versions_used": analysis_result.get("versions_used", []),
                "matching_key": analysis_result.get("matching_key"),
                "authoritative_sources": used_ds,
            },
            comparison_context=updated_comparison_context,
            quality_warnings=q_warnings,
            quality_metadata=q_meta,
        )

    retrieval_query = cleaned_question
    if req.chat_history:
        prior_user_turns = [
            t.text.strip() for t in req.chat_history if t.role == "user" and t.text.strip()
        ]
        # Enrich short/referential follow-up questions with the prior user turn for retrieval
        if prior_user_turns and len(cleaned_question.split()) <= 12:
            retrieval_query = f"{prior_user_turns[-1]} {cleaned_question}"

    effective_top_k = max(req.top_k, 6) if req.assistant_mode == "compare" else req.top_k
    eff_retrieval_doc = req.document_name
    eff_explicit_vids: list[str] | None = None
    if explicit_source_res and explicit_source_res.get("explicit_mention"):
        resolved_single = explicit_source_res.get("resolved_sources", [])
        if resolved_single:
            eff_retrieval_doc = resolved_single[0]["document_id"]
            if explicit_source_res.get("requested_versions") or explicit_source_res.get("all_versions_requested"):
                eff_explicit_vids = [s["version_id"] for s in resolved_single]

    try:
        retrieved = services.retriever.retrieve(
            retrieval_query,
            top_k=effective_top_k,
            max_distance=req.max_distance,
            min_similarity=req.min_similarity,
            document_name=eff_retrieval_doc,
            page_number=req.page_number,
            search_mode=req.search_mode,
            use_reranker=req.use_reranker,
            min_rerank_score=req.min_rerank_score,
            time_mode=time_mode,
            as_of_date=as_of_date,
            explicit_version_ids=eff_explicit_vids,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc

    # Filter out structured schema-summary chunks from unstructured modes so
    # CSV/XLSX/JSON files never appear with fabricated Page 1 citations or
    # irrelevant employee quality warnings on PDF/TXT queries.
    if req.assistant_mode in {"document", "learning", "historical", "compare"} and retrieved:
        structured_vids = {ds["version_id"] for ds in active_datasets}
        if not (explicit_source_res and explicit_source_res.get("explicit_mention") and any(s["is_structured"] for s in explicit_source_res.get("resolved_sources", []))):
            retrieved = [
                ch for ch in retrieved
                if ch.get("metadata", {}).get("version_id") not in structured_vids
                and ch.get("metadata", {}).get("source_category") != "structured"
            ]

    # When the user explicitly named a real document (e.g. "Summarize alpha_notes.pdf" or
    # "What unique topic appears in gamma_notes.pdf?"), strict cosine distance thresholds
    # can drop every chunk because meta-words like "summarize"/"unique"/"topic" aren't in
    # the PDF body. Fall back to the explicitly selected document's ordered chunks.
    if (
        not retrieved
        and explicit_source_res
        and explicit_source_res.get("explicit_mention")
        and explicit_source_res.get("resolved_sources")
    ):
        resolved_vids = [
            s["version_id"] for s in explicit_source_res["resolved_sources"]
            if not s.get("is_structured")
        ]
        if resolved_vids:
            doc_chunks = services.vector_store.get_chunks(allowed_version_ids=resolved_vids)
            if doc_chunks:
                ordered = sorted(
                    doc_chunks,
                    key=lambda c: (
                        int(c.get("metadata", {}).get("page_number") or 0),
                        int(c.get("metadata", {}).get("chunk_index") or 0),
                    ),
                )
                retrieved = ordered[:effective_top_k]

    if not retrieved:
        return QueryResponse(
            question=cleaned_question,
            answer=(
                "Source-Based Information\n"
                "I don't have enough information in the provided documents to answer this question "
                "because no relevant source chunks were found for the requested criteria.\n\n"
                "Additional AI Explanation (General AI-generated information)\n"
                "No additional explanation is provided because no matching source context was retrieved."
            ),
            sources=[],
            assistant_mode=req.assistant_mode,
            time_mode=time_mode,
            as_of_date=as_of_date,
        )

    try:
        generator = services.get_generator()
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    history_payload = [
        {"role": turn.role, "text": turn.text} for turn in req.chat_history[-6:]
    ]
    try:
        result = generator.generate_answer(
            cleaned_question,
            retrieved,
            chat_history=history_payload,
            assistant_mode=req.assistant_mode,
        )
    except RuntimeError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=str(exc),
        ) from exc

    citations = [SourceCitation(**src) for src in result["sources"]]
    q_warnings, q_meta = _build_query_quality_context(
        services,
        [src.version_id for src in citations if src.version_id],
        question=cleaned_question,
    )
    return QueryResponse(
        question=cleaned_question,
        answer=result["answer"],
        sources=citations,
        assistant_mode=req.assistant_mode,
        time_mode=time_mode,
        as_of_date=as_of_date,
        quality_warnings=q_warnings,
        quality_metadata=q_meta,
    )


def _record_query_observability(
    services: RAGServices,
    *,
    endpoint: str,
    assistant_mode: str,
    time_mode: str,
    response: QueryResponse,
    total_ms: float,
) -> QueryResponse:
    """Non-fatally record query trace, backward answer lineage, and API performance metrics."""
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return response
    try:
        trc = TraceRecorder(
            obs,
            trace_type="query",
            operation_name=endpoint,
            metadata={
                "assistant_mode": assistant_mode,
                "time_mode": time_mode,
                "source_count": len(response.sources),
                "has_sql": bool(response.analysis_metadata and response.analysis_metadata.get("sql")),
                "warning_count": len(response.quality_warnings),
            },
        )
        ans_node = f"answer:{trc.trace_id}"
        obs.upsert_node(
            node_id=ans_node,
            node_type="query_answer",
            label=f"{assistant_mode} answer ({len(response.sources)} sources)",
            granularity="document",
            status="ok",
            metadata={
                "assistant_mode": assistant_mode,
                "time_mode": time_mode,
                "has_sql": bool(response.analysis_metadata and response.analysis_metadata.get("sql")),
                "warning_count": len(response.quality_warnings),
            },
        )
        for src in response.sources:
            if src.version_id:
                vnode = f"ver:{src.version_id}"
                obs.upsert_node(
                    node_id=vnode,
                    node_type="document_version",
                    label=f"{src.document_name} v{src.version_number if src.version_number is not None else '?'}",
                    version_id=src.version_id,
                    granularity="version",
                    status="active",
                    metadata={"document_name": src.document_name, "version_number": src.version_number},
                )
                rel = "QUERIED_BY" if str(src.page_number) == "Dataset" else "CITED_BY"
                gran = "table" if str(src.page_number) == "Dataset" else "page"
                obs.add_edge(
                    source_node_id=vnode,
                    target_node_id=ans_node,
                    relation_type=rel,
                    granularity=gran,
                    metadata={"page_or_sheet": str(src.page_number)},
                )
        trc.finish(status="ok")
        obs.record_api_perf(
            endpoint=endpoint,
            status="ok",
            total_ms=total_ms,
            trace_id=trc.trace_id,
            assistant_mode=assistant_mode,
            source_resolution_failed=("could not be found" in response.answer.lower() or "unavailable" in response.answer.lower()) and len(response.sources) == 0,
        )
        obs.record_audit_event(
            event_type="query_executed",
            status="ok",
            target_label=endpoint,
            details={"trace_id": trc.trace_id, "assistant_mode": assistant_mode, "source_count": len(response.sources)},
        )
        response.trace_id = trc.trace_id
    except Exception:
        logger.exception("Phase 10 query observability failed (non-fatal)")
    return response


@app.post("/query", response_model=QueryResponse, tags=["Query"])
def query_current(
    request: QueryRequest,
    services: RAGServices = Depends(get_rag_services),
) -> QueryResponse:
    """Answer a question using only currently active document versions."""
    t0 = time.monotonic()
    resp = _execute_query(
        req=request,
        time_mode="current",
        as_of_date=None,
        services=services,
    )
    return _record_query_observability(
        services,
        endpoint="POST /query",
        assistant_mode=request.assistant_mode,
        time_mode="current",
        response=resp,
        total_ms=(time.monotonic() - t0) * 1000.0,
    )


@app.post("/query/historical", response_model=QueryResponse, tags=["Query"])
def query_historical(
    request: HistoricalQueryRequest,
    services: RAGServices = Depends(get_rag_services),
) -> QueryResponse:
    """Answer a question using historical, all, or specific-date (as_of) versions."""
    t0 = time.monotonic()
    effective_mode = "as_of" if request.as_of_date else request.time_mode
    resp = _execute_query(
        req=request,
        time_mode=effective_mode,
        as_of_date=request.as_of_date,
        services=services,
    )
    return _record_query_observability(
        services,
        endpoint="POST /query/historical",
        assistant_mode=request.assistant_mode,
        time_mode=effective_mode,
        response=resp,
        total_ms=(time.monotonic() - t0) * 1000.0,
    )


# ---------------------------------------------------------------------------
# Phase 10 — Data Lineage, Tracing, Kafka Observability, Audit & Recovery
# ---------------------------------------------------------------------------


@app.get("/observability/health", tags=["Observability & Lineage"])
def observability_health(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"status": "degraded", "observability_enabled": False}
    kafka = inspect_kafka_observability(
        bootstrap_servers=services.kafka_config.bootstrap_servers,
        main_topic=services.kafka_config.events_topic,
        dlq_topic=services.kafka_config.dlq_topic,
        group_id=services.kafka_config.consumer_group_id,
    )
    perf = obs.get_performance_summary(window_minutes=60)
    ops = obs.list_recoverable_operations(limit=20)
    return {
        "status": "ok",
        "observability_enabled": True,
        "kafka_status": kafka.get("broker_status"),
        "kafka_aggregate_lag": kafka.get("aggregate_lag"),
        "kafka_dlq_messages": kafka.get("dlq_message_count"),
        "requests_last_1h": perf.get("request_volume", 0),
        "p95_latency_ms_1h": perf.get("latency_ms", {}).get("p95"),
        "insufficient_perf_data": perf.get("insufficient_data", True),
        "active_or_recoverable_operations": len(ops),
    }


@app.get("/observability/lineage", tags=["Observability & Lineage"])
def get_lineage_graph(
    document_id: str | None = Query(default=None),
    version_id: str | None = Query(default=None),
    dataset_id: str | None = Query(default=None),
    trace_id: str | None = Query(default=None),
    root_node_id: str | None = Query(default=None),
    direction: str = Query(default="both", pattern="^(both|forward|backward)$"),
    max_depth: int = Query(default=4, ge=1, le=8),
    max_nodes: int = Query(default=80, ge=5, le=200),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"nodes": [], "edges": [], "truncated": False, "seeds": [], "degraded": True}
    return obs.get_lineage_graph(
        root_node_id=root_node_id,
        document_id=document_id,
        version_id=version_id,
        dataset_id=dataset_id,
        trace_id=trace_id,
        direction=direction,
        max_depth=max_depth,
        max_nodes=max_nodes,
    )


@app.get("/observability/traces", tags=["Observability & Lineage"])
def list_traces(
    trace_type: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    document_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"traces": [], "total_traces": 0, "degraded": True}
    items = obs.list_traces(
        trace_type=trace_type,
        status=status_filter,
        document_id=document_id,
        limit=limit,
        offset=offset,
    )
    return {"traces": items, "total_traces": len(items)}


@app.get("/observability/traces/{trace_id}", tags=["Observability & Lineage"])
def get_trace_detail(
    trace_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        raise HTTPException(status_code=503, detail="Observability store unavailable.")
    detail = obs.get_trace_detail(trace_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Trace '{trace_id}' not found.")
    return detail


@app.get("/observability/kafka", tags=["Observability & Lineage"])
def get_kafka_observability(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    return inspect_kafka_observability(
        bootstrap_servers=services.kafka_config.bootstrap_servers,
        main_topic=services.kafka_config.events_topic,
        dlq_topic=services.kafka_config.dlq_topic,
        group_id=services.kafka_config.consumer_group_id,
    )


@app.get("/observability/performance", tags=["Observability & Lineage"])
def get_performance_metrics(
    window_minutes: int = Query(default=60, ge=5, le=10080),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"insufficient_data": True, "degraded": True, "request_volume": 0}
    return obs.get_performance_summary(window_minutes=window_minutes)


@app.get("/observability/audit", tags=["Observability & Lineage"])
def list_audit_events(
    event_type: str | None = Query(default=None),
    document_id: str | None = Query(default=None),
    status_filter: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"events": [], "total_events": 0, "degraded": True}
    events = obs.list_audit_events(
        event_type=event_type,
        document_id=document_id,
        status=status_filter,
        limit=limit,
        offset=offset,
    )
    return {"events": events, "total_events": len(events)}


@app.get("/observability/operations", tags=["Observability & Lineage"])
def list_recoverable_operations(
    status_filter: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=100, ge=1, le=500),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"operations": [], "total_operations": 0, "degraded": True}
    ops = obs.list_recoverable_operations(status=status_filter, limit=limit)
    return {"operations": ops, "total_operations": len(ops)}


@app.post("/observability/operations/recover", tags=["Observability & Lineage"])
def trigger_lease_recovery(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    obs = getattr(services, "obs_store", None)
    if obs is None:
        return {"recovered_abandoned": 0, "degraded": True}
    recovered = obs.recover_expired_leases()
    obs.record_audit_event(
        event_type="lease_recovery_run",
        status="ok",
        details={"recovered_abandoned": recovered},
    )
    return {"recovered_abandoned": recovered}


# ---------------------------------------------------------------------------
# Phase 11 — RAG Evaluation, Benchmarks & Regression Detection
# ---------------------------------------------------------------------------


@app.get("/evaluation/benchmarks", tags=["RAG Evaluation"])
def list_evaluation_benchmarks(
    category: str | None = Query(default=None),
    assistant_mode: str | None = Query(default=None),
    enabled_only: bool = Query(default=False),
    limit: int = Query(default=200, ge=1, le=500),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        return {"cases": [], "total_cases": 0, "degraded": True}
    cases = eval_store.list_cases(
        category=category,
        assistant_mode=assistant_mode,
        enabled_only=enabled_only,
        limit=limit,
    )
    return {"cases": cases, "total_cases": len(cases)}


@app.post("/evaluation/benchmarks/seed", tags=["RAG Evaluation"])
def seed_default_evaluation_benchmarks(
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    res = eval_store.import_cases(get_default_benchmarks())
    return {"seeded": res["imported"], "errors": res["errors"]}


@app.post("/evaluation/benchmarks", tags=["RAG Evaluation"])
def upsert_evaluation_benchmark(
    payload: dict,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    try:
        saved = eval_store.upsert_case(payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"case": saved}


@app.post("/evaluation/benchmarks/import", tags=["RAG Evaluation"])
def import_evaluation_benchmarks(
    payload: dict,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    cases = payload.get("cases")
    if not isinstance(cases, list):
        raise HTTPException(status_code=400, detail="Payload must contain a 'cases' list.")
    return eval_store.import_cases(cases)


@app.get("/evaluation/benchmarks/export", tags=["RAG Evaluation"])
def export_evaluation_benchmarks(
    category: str | None = Query(default=None),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        return {"version": "v1", "cases": []}
    return {"version": "v1", "cases": eval_store.list_cases(category=category, limit=500)}


@app.patch("/evaluation/benchmarks/{case_id}/toggle", tags=["RAG Evaluation"])
def toggle_evaluation_benchmark(
    case_id: str,
    enabled: bool = Query(...),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    ok = eval_store.set_case_enabled(case_id, enabled)
    if not ok:
        raise HTTPException(status_code=404, detail=f"Benchmark case '{case_id}' not found.")
    return {"case_id": case_id, "enabled": enabled}


@app.delete("/evaluation/benchmarks/{case_id}", tags=["RAG Evaluation"])
def delete_evaluation_benchmark(
    case_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    ok = eval_store.delete_case(case_id)
    if not ok:
        raise HTTPException(status_code=404, detail=f"Benchmark case '{case_id}' not found.")
    return {"deleted": True, "case_id": case_id}


@app.post("/evaluation/runs", tags=["RAG Evaluation"])
def run_evaluation_suite(
    payload: dict | None = None,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    body = payload or {}
    category = body.get("category")
    label = body.get("label")
    case_ids = body.get("case_ids")
    limit = int(body.get("limit") or 100)

    cases = eval_store.list_cases(category=category, enabled_only=True, limit=limit)
    if isinstance(case_ids, list) and case_ids:
        wanted = set(case_ids)
        cases = [c for c in cases if c["case_id"] in wanted]
    if not cases:
        raise HTTPException(status_code=400, detail="No enabled benchmark cases matched the selection.")

    def _run_case(case: dict) -> dict:
        req = QueryRequest(
            question=case["question"],
            assistant_mode=case["assistant_mode"],
            document_name=case.get("document_name"),
            top_k=6 if case["assistant_mode"] == "compare" else 4,
        )
        t0 = time.monotonic()
        resp = _execute_query(
            req=req,
            time_mode=case.get("time_mode") or "current",
            as_of_date=case.get("as_of_date"),
            services=services,
        )
        resp = _record_query_observability(
            services,
            endpoint="POST /evaluation/runs",
            assistant_mode=case["assistant_mode"],
            time_mode=case.get("time_mode") or "current",
            response=resp,
            total_ms=(time.monotonic() - t0) * 1000.0,
        )
        return resp.model_dump()

    runner = EvaluationRunner(eval_store)
    result = runner.run_suite(
        cases,
        _run_case,
        label=label,
        benchmark_set_version=str(body.get("benchmark_set_version") or "v1"),
        model_name=str(body.get("model_name") or "default"),
        config={"category": category, "case_count": len(cases)},
    )
    return result


@app.get("/evaluation/runs", tags=["RAG Evaluation"])
def list_evaluation_runs(
    limit: int = Query(default=30, ge=1, le=200),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        return {"runs": [], "total_runs": 0, "degraded": True}
    runs = eval_store.list_runs(limit=limit)
    return {"runs": runs, "total_runs": len(runs)}


@app.get("/evaluation/runs/{run_id}", tags=["RAG Evaluation"])
def get_evaluation_run_detail(
    run_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    detail = eval_store.get_run_detail(run_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Evaluation run '{run_id}' not found.")
    return detail


@app.post("/evaluation/runs/{run_id}/cancel", tags=["RAG Evaluation"])
def cancel_evaluation_run(
    run_id: str,
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    ok = eval_store.cancel_run(run_id)
    return {"run_id": run_id, "cancelled": ok}


@app.get("/evaluation/compare", tags=["RAG Evaluation"])
def compare_evaluation_runs(
    baseline_run_id: str = Query(...),
    candidate_run_id: str = Query(...),
    regression_threshold: float = Query(default=0.05, ge=0.0, le=1.0),
    services: RAGServices = Depends(get_rag_services),
) -> dict:
    eval_store = getattr(services, "eval_store", None)
    if eval_store is None:
        raise HTTPException(status_code=503, detail="Evaluation store unavailable.")
    try:
        return eval_store.compare_runs(
            baseline_run_id,
            candidate_run_id,
            regression_threshold=regression_threshold,
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

