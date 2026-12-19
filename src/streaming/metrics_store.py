"""
Streaming Event Metrics and Windowed Throughput Store (Phase 8.1)

Persists ingestion and streaming event telemetry in SQLite (`streaming_metrics.db`),
supporting:
  - Event-time vs. processing-time separation
  - Idempotent event outcome tracking (no duplicate success inflation on replay)
  - Separate retry, duplicate-skip, late/out-of-order, failure, and DLQ tracking
  - Rolling 5-minute, 1-hour, and 24-hour metrics (configurable windows)
  - Tumbling and sliding windowed time-series aggregations
  - Crash recovery for incomplete in-flight events
"""

import hashlib
import math
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.temporal.version_store import parse_timestamp

_METRICS_LOCKS_GUARD = threading.Lock()
_METRICS_LOCKS: dict[str, threading.RLock] = {}

DEFAULT_WINDOWS_MINUTES: dict[str, int] = {
    "5m": 5,
    "1h": 60,
    "24h": 1440,
}


def _get_metrics_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _METRICS_LOCKS_GUARD:
        if resolved not in _METRICS_LOCKS:
            _METRICS_LOCKS[resolved] = threading.RLock()
        return _METRICS_LOCKS[resolved]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _to_utc_iso(dt: datetime | str | None) -> str:
    if dt is None:
        return _utc_now().isoformat()
    if isinstance(dt, str):
        parsed = parse_timestamp(dt)
    else:
        parsed = dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


def _to_epoch_seconds(dt_or_iso: datetime | str) -> float:
    if isinstance(dt_or_iso, str):
        parsed = parse_timestamp(dt_or_iso)
    else:
        parsed = (
            dt_or_iso
            if dt_or_iso.tzinfo is not None
            else dt_or_iso.replace(tzinfo=timezone.utc)
        )
    return parsed.astimezone(timezone.utc).timestamp()


def _percentile(sorted_values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile on a sorted non-empty list."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return float(sorted_values[low])
    weight = rank - low
    return float(sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight)


def _infer_file_type(filename: str | None) -> str:
    if not filename or "." not in filename:
        return "unknown"
    return Path(filename).suffix.lower().lstrip(".") or "unknown"


def make_manual_event_id(filename: str, content_hash: str | None = None) -> str:
    """Create a unique event_id for a manual upload event."""
    seed = f"manual::{filename}::{content_hash or ''}::{uuid.uuid4().hex}"
    return f"evt_manual_{hashlib.sha256(seed.encode('utf-8')).hexdigest()[:16]}"


class StreamingMetricsStore:
    """
    Thread-safe and cross-process-safe SQLite store for streaming & ingestion metrics.
    """

    def __init__(self, db_path: str | Path = "streaming_metrics.db") -> None:
        self.db_path = str(db_path)
        self._lock = _get_metrics_lock(self.db_path)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("PRAGMA journal_mode=WAL")
                # Primary idempotent event outcomes table (one canonical outcome per event_id)
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS streaming_event_metrics (
                        event_id TEXT PRIMARY KEY,
                        event_type TEXT NOT NULL,
                        document_id TEXT,
                        version_id TEXT,
                        source_filename TEXT NOT NULL,
                        file_type TEXT NOT NULL,
                        ingestion_source TEXT NOT NULL,
                        event_timestamp TEXT NOT NULL,
                        event_epoch REAL NOT NULL,
                        processing_timestamp TEXT NOT NULL,
                        processing_epoch REAL NOT NULL,
                        completion_timestamp TEXT,
                        completion_epoch REAL,
                        processing_duration_ms REAL NOT NULL DEFAULT 0.0,
                        ingestion_status TEXT NOT NULL,
                        retries INTEGER NOT NULL DEFAULT 0,
                        is_late INTEGER NOT NULL DEFAULT 0,
                        is_out_of_order INTEGER NOT NULL DEFAULT 0,
                        error_summary TEXT
                    )
                    """
                )
                # Append-only attempt/duplicate/retry/DLQ log so replays & retries
                # are tracked separately without inflating successful_ingestion_count.
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS streaming_attempt_events (
                        attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        event_id TEXT NOT NULL,
                        event_type TEXT NOT NULL,
                        source_filename TEXT NOT NULL,
                        file_type TEXT NOT NULL,
                        ingestion_source TEXT NOT NULL,
                        outcome TEXT NOT NULL,
                        attempt_number INTEGER NOT NULL DEFAULT 1,
                        event_timestamp TEXT NOT NULL,
                        event_epoch REAL NOT NULL,
                        recorded_at TEXT NOT NULL,
                        recorded_epoch REAL NOT NULL,
                        processing_duration_ms REAL NOT NULL DEFAULT 0.0,
                        error_summary TEXT
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_metrics_proc_epoch ON streaming_event_metrics(processing_epoch)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_metrics_event_epoch ON streaming_event_metrics(event_epoch)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_metrics_status ON streaming_event_metrics(ingestion_status)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_attempts_rec_epoch ON streaming_attempt_events(recorded_epoch)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_attempts_outcome ON streaming_attempt_events(outcome)"
                )
                conn.commit()

    def start_event(
        self,
        *,
        event_id: str,
        event_type: str,
        source_filename: str,
        ingestion_source: str = "kafka",
        event_timestamp: str | datetime | None = None,
        processing_timestamp: str | datetime | None = None,
        document_id: str | None = None,
        file_type: str | None = None,
    ) -> None:
        """
        Mark an event as `incomplete` at processing start so crashes can be detected
        and recovered cleanly on restart.
        """
        evt_iso = _to_utc_iso(event_timestamp)
        proc_iso = _to_utc_iso(processing_timestamp)
        evt_epoch = _to_epoch_seconds(evt_iso)
        proc_epoch = _to_epoch_seconds(proc_iso)
        ftype = file_type or _infer_file_type(source_filename)

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO streaming_event_metrics (
                        event_id, event_type, document_id, version_id,
                        source_filename, file_type, ingestion_source,
                        event_timestamp, event_epoch,
                        processing_timestamp, processing_epoch,
                        completion_timestamp, completion_epoch,
                        processing_duration_ms, ingestion_status, retries
                    )
                    VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 0.0, 'incomplete', 0)
                    """,
                    (
                        event_id,
                        event_type,
                        document_id,
                        source_filename,
                        ftype,
                        ingestion_source,
                        evt_iso,
                        evt_epoch,
                        proc_iso,
                        proc_epoch,
                    ),
                )
                conn.commit()

    def recover_incomplete_events(
        self,
        stale_after_seconds: float = 300.0,
    ) -> int:
        """
        Mark stale `incomplete` events (older than `stale_after_seconds`) as `failed`
        with an explicit recovery note, without disturbing active in-flight ingestions
        in other threads or processes.
        """
        now_iso = _utc_now().isoformat()
        now_epoch = _to_epoch_seconds(now_iso)
        cutoff_epoch = now_epoch - max(0.0, float(stale_after_seconds))
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE streaming_event_metrics
                    SET ingestion_status = 'failed',
                        completion_timestamp = COALESCE(completion_timestamp, ?),
                        completion_epoch = COALESCE(completion_epoch, ?),
                        error_summary = COALESCE(error_summary, 'Recovered incomplete event after process restart')
                    WHERE ingestion_status = 'incomplete'
                      AND processing_epoch <= ?
                    """,
                    (now_iso, now_epoch, cutoff_epoch),
                )
                conn.commit()
                return cur.rowcount

    def record_event_outcome(
        self,
        *,
        event_id: str,
        event_type: str,
        source_filename: str,
        ingestion_source: str,
        ingestion_status: str,
        event_timestamp: str | datetime | None = None,
        processing_timestamp: str | datetime | None = None,
        completion_timestamp: str | datetime | None = None,
        processing_duration_ms: float | None = None,
        retries: int = 0,
        is_late: bool = False,
        is_out_of_order: bool = False,
        document_id: str | None = None,
        version_id: str | None = None,
        file_type: str | None = None,
        error_summary: str | None = None,
    ) -> dict[str, Any]:
        """
        Idempotently record an event's canonical outcome in `streaming_event_metrics`
        and log the attempt in `streaming_attempt_events`.

        If `event_id` already has a finalized (`success` or `unchanged`) outcome,
        replaying it will NOT duplicate the canonical success metric; instead,
        it records a `duplicate_skipped` attempt in `streaming_attempt_events`.
        """
        evt_iso = _to_utc_iso(event_timestamp)
        proc_iso = _to_utc_iso(processing_timestamp)
        comp_iso = _to_utc_iso(completion_timestamp)
        evt_epoch = _to_epoch_seconds(evt_iso)
        proc_epoch = _to_epoch_seconds(proc_iso)
        comp_epoch = _to_epoch_seconds(comp_iso)

        if processing_duration_ms is None:
            duration_ms = max(0.0, (comp_epoch - proc_epoch) * 1000.0)
        else:
            duration_ms = max(0.0, float(processing_duration_ms))

        ftype = file_type or _infer_file_type(source_filename)
        safe_error = (error_summary or "")[:300] or None

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT ingestion_status FROM streaming_event_metrics WHERE event_id = ?",
                    (event_id,),
                ).fetchone()

                attempt_outcome = ingestion_status
                canonical_updated = False

                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO streaming_event_metrics (
                            event_id, event_type, document_id, version_id,
                            source_filename, file_type, ingestion_source,
                            event_timestamp, event_epoch,
                            processing_timestamp, processing_epoch,
                            completion_timestamp, completion_epoch,
                            processing_duration_ms, ingestion_status,
                            retries, is_late, is_out_of_order, error_summary
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event_id,
                            event_type,
                            document_id,
                            version_id,
                            source_filename,
                            ftype,
                            ingestion_source,
                            evt_iso,
                            evt_epoch,
                            proc_iso,
                            proc_epoch,
                            comp_iso,
                            comp_epoch,
                            duration_ms,
                            ingestion_status,
                            int(retries),
                            1 if is_late else 0,
                            1 if is_out_of_order else 0,
                            safe_error,
                        ),
                    )
                    canonical_updated = True
                elif existing["ingestion_status"] in {"incomplete", "failed"} and ingestion_status != "duplicate_skipped":
                    conn.execute(
                        """
                        UPDATE streaming_event_metrics
                        SET document_id = COALESCE(?, document_id),
                            version_id = COALESCE(?, version_id),
                            completion_timestamp = ?,
                            completion_epoch = ?,
                            processing_duration_ms = ?,
                            ingestion_status = ?,
                            retries = retries + ?,
                            is_late = MAX(is_late, ?),
                            is_out_of_order = MAX(is_out_of_order, ?),
                            error_summary = ?
                        WHERE event_id = ?
                        """,
                        (
                            document_id,
                            version_id,
                            comp_iso,
                            comp_epoch,
                            duration_ms,
                            ingestion_status,
                            int(retries),
                            1 if is_late else 0,
                            1 if is_out_of_order else 0,
                            safe_error,
                            event_id,
                        ),
                    )
                    canonical_updated = True
                elif existing["ingestion_status"] in {"success", "unchanged", "dlq"}:
                    # Replay / duplicate delivery: never overwrite or inflate canonical success
                    attempt_outcome = "duplicate_skipped"

                conn.execute(
                    """
                    INSERT INTO streaming_attempt_events (
                        event_id, event_type, source_filename, file_type,
                        ingestion_source, outcome, attempt_number,
                        event_timestamp, event_epoch,
                        recorded_at, recorded_epoch,
                        processing_duration_ms, error_summary
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event_id,
                        event_type,
                        source_filename,
                        ftype,
                        ingestion_source,
                        attempt_outcome,
                        max(1, int(retries) + 1),
                        evt_iso,
                        evt_epoch,
                        comp_iso,
                        comp_epoch,
                        duration_ms,
                        safe_error,
                    ),
                )
                conn.commit()

        return {
            "event_id": event_id,
            "canonical_updated": canonical_updated,
            "attempt_outcome": attempt_outcome,
        }

    def record_retry(
        self,
        *,
        event_id: str,
        event_type: str,
        source_filename: str,
        ingestion_source: str,
        attempt_number: int,
        event_timestamp: str | datetime | None = None,
        recorded_at: str | datetime | None = None,
        error_summary: str | None = None,
    ) -> None:
        """Record a transient retry attempt without inflating success or DLQ counts."""
        evt_iso = _to_utc_iso(event_timestamp)
        now_iso = _to_utc_iso(recorded_at)
        evt_epoch = _to_epoch_seconds(evt_iso)
        now_epoch = _to_epoch_seconds(now_iso)
        ftype = _infer_file_type(source_filename)
        safe_error = (error_summary or "")[:300] or None

        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE streaming_event_metrics
                    SET retries = MAX(retries, ?)
                    WHERE event_id = ?
                    """,
                    (max(0, attempt_number), event_id),
                )
                conn.execute(
                    """
                    INSERT INTO streaming_attempt_events (
                        event_id, event_type, source_filename, file_type,
                        ingestion_source, outcome, attempt_number,
                        event_timestamp, event_epoch,
                        recorded_at, recorded_epoch,
                        processing_duration_ms, error_summary
                    )
                    VALUES (?, ?, ?, ?, ?, 'retry', ?, ?, ?, ?, ?, 0.0, ?)
                    """,
                    (
                        event_id,
                        event_type,
                        source_filename,
                        ftype,
                        ingestion_source,
                        attempt_number,
                        evt_iso,
                        evt_epoch,
                        now_iso,
                        now_epoch,
                        safe_error,
                    ),
                )
                conn.commit()

    def get_window_stats(
        self,
        *,
        window_minutes: int = 60,
        reference_time: datetime | str | None = None,
        time_axis: str = "processing",
    ) -> dict[str, Any]:
        """
        Compute rolling statistics for a configurable window (e.g. 5, 60, 1440 minutes).
        `time_axis='processing'` uses completion/processing time; `'event'` uses event time.
        """
        if window_minutes <= 0:
            raise ValueError("window_minutes must be positive.")

        ref_dt = (
            _utc_now()
            if reference_time is None
            else (
                parse_timestamp(reference_time)
                if isinstance(reference_time, str)
                else reference_time.astimezone(timezone.utc)
            )
        )
        end_epoch = ref_dt.timestamp()
        start_epoch = end_epoch - (window_minutes * 60.0)

        epoch_col = "event_epoch" if time_axis == "event" else "processing_epoch"
        attempt_epoch_col = "event_epoch" if time_axis == "event" else "recorded_epoch"

        with self._lock:
            with self._connect() as conn:
                canonical_rows = conn.execute(
                    f"""
                    SELECT ingestion_status, processing_duration_ms, retries,
                           is_late, is_out_of_order, ingestion_source, file_type
                    FROM streaming_event_metrics
                    WHERE {epoch_col} >= ? AND {epoch_col} <= ?
                    """,
                    (start_epoch, end_epoch),
                ).fetchall()

                attempt_rows = conn.execute(
                    f"""
                    SELECT outcome
                    FROM streaming_attempt_events
                    WHERE {attempt_epoch_col} >= ? AND {attempt_epoch_col} <= ?
                    """,
                    (start_epoch, end_epoch),
                ).fetchall()

        total_events = len(canonical_rows)
        success_count = sum(
            1 for r in canonical_rows if r["ingestion_status"] == "success"
        )
        unchanged_count = sum(
            1 for r in canonical_rows if r["ingestion_status"] == "unchanged"
        )
        failed_count = sum(
            1 for r in canonical_rows if r["ingestion_status"] == "failed"
        )
        dlq_count = sum(1 for r in canonical_rows if r["ingestion_status"] == "dlq")
        out_of_order_count = sum(1 for r in canonical_rows if r["is_out_of_order"])
        late_count = sum(1 for r in canonical_rows if r["is_late"])

        duplicate_skips = sum(
            1 for r in attempt_rows if r["outcome"] == "duplicate_skipped"
        )
        retry_count = sum(1 for r in attempt_rows if r["outcome"] == "retry")
        total_attempts = len(attempt_rows)

        latencies = sorted(
            float(r["processing_duration_ms"])
            for r in canonical_rows
            if r["ingestion_status"] in {"success", "unchanged", "failed", "dlq"}
        )

        avg_latency = (sum(latencies) / len(latencies)) if latencies else 0.0
        max_latency = max(latencies) if latencies else 0.0
        p95_latency = _percentile(latencies, 95.0)

        failure_denominator = total_events if total_events > 0 else 0
        failure_rate = (
            round((failed_count + dlq_count) / failure_denominator, 4)
            if failure_denominator > 0
            else 0.0
        )
        duplicate_rate = (
            round(duplicate_skips / total_attempts, 4)
            if total_attempts > 0
            else 0.0
        )

        events_per_min = round(total_events / float(window_minutes), 4)
        throughput_per_min = round(success_count / float(window_minutes), 4)

        return {
            "window_minutes": window_minutes,
            "time_axis": time_axis,
            "window_start": datetime.fromtimestamp(start_epoch, tz=timezone.utc).isoformat(),
            "window_end": datetime.fromtimestamp(end_epoch, tz=timezone.utc).isoformat(),
            "total_events": total_events,
            "total_attempts": total_attempts,
            "successful_ingestion_count": success_count,
            "unchanged_count": unchanged_count,
            "failed_count": failed_count,
            "dlq_count": dlq_count,
            "retry_count": retry_count,
            "duplicate_skip_count": duplicate_skips,
            "late_event_count": late_count,
            "out_of_order_count": out_of_order_count,
            "events_per_minute": events_per_min,
            "ingestion_throughput_per_minute": throughput_per_min,
            "avg_processing_latency_ms": round(avg_latency, 2),
            "max_processing_latency_ms": round(max_latency, 2),
            "p95_processing_latency_ms": round(p95_latency, 2),
            "failure_rate": failure_rate,
            "duplicate_rate": duplicate_rate,
        }

    def get_summary(
        self,
        *,
        reference_time: datetime | str | None = None,
        windows: dict[str, int] | None = None,
        time_axis: str = "processing",
    ) -> dict[str, Any]:
        """Return rolling 5m, 1h, and 24h (or custom) summaries plus overall totals."""
        win_map = windows or DEFAULT_WINDOWS_MINUTES
        window_stats = {
            label: self.get_window_stats(
                window_minutes=minutes,
                reference_time=reference_time,
                time_axis=time_axis,
            )
            for label, minutes in win_map.items()
        }

        with self._lock:
            with self._connect() as conn:
                totals = conn.execute(
                    """
                    SELECT
                        COUNT(*) AS total_events,
                        SUM(CASE WHEN ingestion_status = 'success' THEN 1 ELSE 0 END) AS successful_ingestions,
                        SUM(CASE WHEN ingestion_status = 'unchanged' THEN 1 ELSE 0 END) AS unchanged_events,
                        SUM(CASE WHEN ingestion_status = 'failed' THEN 1 ELSE 0 END) AS failed_events,
                        SUM(CASE WHEN ingestion_status = 'dlq' THEN 1 ELSE 0 END) AS dlq_events,
                        SUM(CASE WHEN ingestion_status = 'incomplete' THEN 1 ELSE 0 END) AS incomplete_events,
                        SUM(retries) AS total_retries
                    FROM streaming_event_metrics
                    """
                ).fetchone()
                dup_row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM streaming_attempt_events WHERE outcome = 'duplicate_skipped'"
                ).fetchone()

        return {
            "time_axis": time_axis,
            "windows": window_stats,
            "lifetime": {
                "total_events": totals["total_events"] or 0,
                "successful_ingestions": totals["successful_ingestions"] or 0,
                "unchanged_events": totals["unchanged_events"] or 0,
                "failed_events": totals["failed_events"] or 0,
                "dlq_events": totals["dlq_events"] or 0,
                "incomplete_events": totals["incomplete_events"] or 0,
                "total_retries": totals["total_retries"] or 0,
                "duplicate_skips": dup_row["cnt"] if dup_row else 0,
            },
        }

    def get_windowed_timeseries(
        self,
        *,
        window_type: str = "tumbling",
        lookback_minutes: int = 60,
        bucket_minutes: int = 5,
        slide_minutes: int | None = None,
        time_axis: str = "processing",
        reference_time: datetime | str | None = None,
    ) -> list[dict[str, Any]]:
        """
        Compute tumbling or sliding windowed time-series buckets over `lookback_minutes`.
        """
        if bucket_minutes <= 0 or lookback_minutes <= 0:
            raise ValueError("bucket_minutes and lookback_minutes must be positive.")
        if window_type not in {"tumbling", "sliding"}:
            raise ValueError("window_type must be 'tumbling' or 'sliding'.")

        step_minutes = bucket_minutes if window_type == "tumbling" else (slide_minutes or max(1, bucket_minutes // 2))
        if step_minutes <= 0:
            raise ValueError("slide_minutes must be positive.")

        ref_dt = (
            _utc_now()
            if reference_time is None
            else (
                parse_timestamp(reference_time)
                if isinstance(reference_time, str)
                else reference_time.astimezone(timezone.utc)
            )
        )
        end_epoch = ref_dt.timestamp()
        start_epoch = end_epoch - (lookback_minutes * 60.0)

        epoch_col = "event_epoch" if time_axis == "event" else "processing_epoch"
        attempt_epoch_col = "event_epoch" if time_axis == "event" else "recorded_epoch"

        with self._lock:
            with self._connect() as conn:
                events = conn.execute(
                    f"""
                    SELECT {epoch_col} AS ts, ingestion_status, processing_duration_ms
                    FROM streaming_event_metrics
                    WHERE {epoch_col} >= ? AND {epoch_col} <= ?
                    """,
                    (start_epoch - bucket_minutes * 60.0, end_epoch),
                ).fetchall()
                attempts = conn.execute(
                    f"""
                    SELECT {attempt_epoch_col} AS ts, outcome
                    FROM streaming_attempt_events
                    WHERE {attempt_epoch_col} >= ? AND {attempt_epoch_col} <= ?
                    """,
                    (start_epoch - bucket_minutes * 60.0, end_epoch),
                ).fetchall()

        buckets: list[dict[str, Any]] = []
        bucket_sec = bucket_minutes * 60.0
        step_sec = step_minutes * 60.0
        cursor = start_epoch + bucket_sec if window_type == "tumbling" else start_epoch + step_sec

        # Ensure at least one bucket covers [start_epoch, end_epoch]
        while cursor <= end_epoch + 1e-6:
            w_end = cursor
            w_start = w_end - bucket_sec
            in_win = [e for e in events if w_start <= float(e["ts"]) < w_end]
            in_att = [a for a in attempts if w_start <= float(a["ts"]) < w_end]

            success = sum(1 for e in in_win if e["ingestion_status"] == "success")
            failed = sum(1 for e in in_win if e["ingestion_status"] in {"failed", "dlq"})
            dups = sum(1 for a in in_att if a["outcome"] == "duplicate_skipped")
            retries = sum(1 for a in in_att if a["outcome"] == "retry")
            lats = sorted(float(e["processing_duration_ms"]) for e in in_win)

            buckets.append(
                {
                    "bucket_start": datetime.fromtimestamp(w_start, tz=timezone.utc).isoformat(),
                    "bucket_end": datetime.fromtimestamp(w_end, tz=timezone.utc).isoformat(),
                    "window_type": window_type,
                    "event_count": len(in_win),
                    "successful_count": success,
                    "failed_count": failed,
                    "duplicate_skip_count": dups,
                    "retry_count": retries,
                    "events_per_minute": round(len(in_win) / float(bucket_minutes), 4),
                    "avg_latency_ms": round(sum(lats) / len(lats), 2) if lats else 0.0,
                    "p95_latency_ms": round(_percentile(lats, 95.0), 2),
                }
            )
            cursor += step_sec

        return buckets

    def list_recent_events(
        self,
        *,
        limit: int = 50,
        status_filter: str | None = None,
        ingestion_source: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return recent canonical streaming/ingestion events ordered newest first."""
        clauses: list[str] = []
        params: list[Any] = []
        if status_filter:
            clauses.append("ingestion_status = ?")
            params.append(status_filter)
        if ingestion_source:
            clauses.append("ingestion_source = ?")
            params.append(ingestion_source)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))

        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    f"""
                    SELECT event_id, event_type, document_id, version_id,
                           source_filename, file_type, ingestion_source,
                           event_timestamp, processing_timestamp, completion_timestamp,
                           processing_duration_ms, ingestion_status, retries,
                           is_late, is_out_of_order, error_summary
                    FROM streaming_event_metrics
                    {where_sql}
                    ORDER BY processing_epoch DESC
                    LIMIT ?
                    """,
                    params,
                ).fetchall()

        return [
            {
                "event_id": r["event_id"],
                "event_type": r["event_type"],
                "document_id": r["document_id"],
                "version_id": r["version_id"],
                "source_filename": r["source_filename"],
                "file_type": r["file_type"],
                "ingestion_source": r["ingestion_source"],
                "event_timestamp": r["event_timestamp"],
                "processing_timestamp": r["processing_timestamp"],
                "completion_timestamp": r["completion_timestamp"],
                "processing_duration_ms": round(float(r["processing_duration_ms"]), 2),
                "ingestion_status": r["ingestion_status"],
                "retries": r["retries"],
                "is_late": bool(r["is_late"]),
                "is_out_of_order": bool(r["is_out_of_order"]),
                "error_summary": r["error_summary"],
            }
            for r in rows
        ]
