"""
Phase 10 — Non-Blocking Distributed-Style Trace & Span Recorder

Uses `time.monotonic()` for accurate durations and catches all observability
write errors so tracing failures NEVER corrupt or fail primary operations.
"""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from src.observability.store import ObservabilityStore, sanitize_metadata, utc_now_iso

logger = logging.getLogger(__name__)


class TraceRecorder:
    """Collects parent-child spans for a single request or ingestion operation."""

    def __init__(
        self,
        store: ObservabilityStore | None,
        *,
        trace_type: str,
        operation_name: str,
        correlation_id: str | None = None,
        request_id: str | None = None,
        event_id: str | None = None,
        document_id: str | None = None,
        version_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self.store = store
        self.trace_id = f"trc_{uuid.uuid4().hex[:16]}"
        self.correlation_id = correlation_id or self.trace_id
        self.request_id = request_id or f"req_{uuid.uuid4().hex[:12]}"
        self.event_id = event_id
        self.trace_type = trace_type
        self.operation_name = operation_name
        self.document_id = document_id
        self.version_id = version_id
        self.metadata = sanitize_metadata(metadata or {})
        self.start_time = utc_now_iso()
        self._t0 = time.monotonic()
        self.spans: list[dict[str, Any]] = []
        self._span_stack: list[str] = []
        self.status = "ok"
        self.error_summary: str | None = None
        self.degraded = store is None

    @contextmanager
    def span(
        self,
        operation_name: str,
        *,
        service_name: str = "api",
        metadata: dict[str, Any] | None = None,
    ) -> Iterator[dict[str, Any]]:
        span_id = f"spn_{uuid.uuid4().hex[:12]}"
        parent_id = self._span_stack[-1] if self._span_stack else None
        start_iso = utc_now_iso()
        t0 = time.monotonic()
        record: dict[str, Any] = {
            "span_id": span_id,
            "parent_span_id": parent_id,
            "operation_name": operation_name,
            "service_name": service_name,
            "status": "ok",
            "start_time": start_iso,
            "end_time": None,
            "duration_ms": 0.0,
            "retry_count": 0,
            "metadata": sanitize_metadata(metadata or {}),
            "error_summary": None,
        }
        self._span_stack.append(span_id)
        try:
            yield record
        except Exception as exc:
            record["status"] = "error"
            record["error_summary"] = f"{type(exc).__name__}: {exc}"[:300]
            raise
        finally:
            record["duration_ms"] = round((time.monotonic() - t0) * 1000.0, 2)
            record["end_time"] = utc_now_iso()
            if self._span_stack and self._span_stack[-1] == span_id:
                self._span_stack.pop()
            self.spans.append(record)

    def finish(self, *, status: str = "ok", error_summary: str | None = None) -> None:
        self.status = status
        self.error_summary = (error_summary or "")[:300] or None
        wall_ms = round((time.monotonic() - self._t0) * 1000.0, 2)
        total_span_ms = round(sum(float(s.get("duration_ms") or 0.0) for s in self.spans), 2)
        end_iso = utc_now_iso()

        if self.store is None:
            self.degraded = True
            return
        try:
            self.store.save_trace(
                trace_id=self.trace_id,
                trace_type=self.trace_type,
                operation_name=self.operation_name,
                status=self.status,
                start_time=self.start_time,
                end_time=end_iso,
                wall_duration_ms=wall_ms,
                total_span_duration_ms=total_span_ms,
                correlation_id=self.correlation_id,
                request_id=self.request_id,
                event_id=self.event_id,
                document_id=self.document_id,
                version_id=self.version_id,
                metadata=self.metadata,
                error_summary=self.error_summary,
                spans=self.spans,
            )
        except Exception as exc:
            self.degraded = True
            logger.warning("Observability trace write failed (non-fatal): %s", exc)
