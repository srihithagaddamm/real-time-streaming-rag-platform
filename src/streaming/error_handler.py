"""
Streaming Error Handling, Idempotency State & Dead-Letter Queue (Phase 5)

Provides:
  - TransientProcessingError vs. permanent InvalidEventError
  - StreamingStateStore (SQLite) to track processed event_ids (deduplication)
    and latest processed event_timestamp per document_id (out-of-order guard)
  - DeadLetterPublisher to route repeatedly failing events to document-events-dlq
"""

import json
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Producer

from src.temporal.version_store import parse_timestamp

logger = logging.getLogger(__name__)


class TransientProcessingError(RuntimeError):
    """Temporary error (e.g., locked file or transient I/O) eligible for retry."""


class StreamingStateStore:
    """
    Persists processed event_ids and latest per-document event timestamps
    in a lightweight SQLite database so consumer restarts remain idempotent.
    """

    def __init__(self, db_path: str | Path = "streaming_state.db") -> None:
        self.db_path = str(db_path)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    document_id TEXT NOT NULL,
                    event_timestamp TEXT NOT NULL,
                    status TEXT NOT NULL,
                    processed_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS document_event_watermarks (
                    document_id TEXT PRIMARY KEY,
                    latest_event_timestamp TEXT NOT NULL,
                    latest_event_id TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def is_event_processed(self, event_id: str) -> bool:
        """Return True if event_id has already been processed or sent to DLQ."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM processed_events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
        return row is not None

    def is_out_of_order(self, document_id: str, event_timestamp: str) -> bool:
        """
        Return True if we have already processed a NEWER event_timestamp
        for this logical document_id (preventing stale events from overwriting newer state).
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT latest_event_timestamp FROM document_event_watermarks WHERE document_id = ?",
                (document_id,),
            ).fetchone()
        if row is None:
            return False

        incoming_dt = parse_timestamp(event_timestamp)
        latest_dt = parse_timestamp(row["latest_event_timestamp"])
        return incoming_dt < latest_dt

    def record_event(
        self,
        event_id: str,
        event_type: str,
        document_id: str,
        event_timestamp: str,
        status: str = "processed",
        update_watermark: bool = True,
    ) -> None:
        """Persist event_id as handled and optionally advance the document watermark."""
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO processed_events (
                    event_id, event_type, document_id, event_timestamp, status, processed_at
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (event_id, event_type, document_id, event_timestamp, status, now_iso),
            )
            if update_watermark:
                row = conn.execute(
                    "SELECT latest_event_timestamp FROM document_event_watermarks WHERE document_id = ?",
                    (document_id,),
                ).fetchone()
                should_update = row is None or (
                    parse_timestamp(event_timestamp) >= parse_timestamp(row["latest_event_timestamp"])
                )
                if should_update:
                    conn.execute(
                        """
                        INSERT INTO document_event_watermarks (
                            document_id, latest_event_timestamp, latest_event_id
                        )
                        VALUES (?, ?, ?)
                        ON CONFLICT(document_id) DO UPDATE SET
                            latest_event_timestamp = excluded.latest_event_timestamp,
                            latest_event_id = excluded.latest_event_id
                        """,
                        (document_id, event_timestamp, event_id),
                    )
            conn.commit()


class DeadLetterPublisher:
    """Publishes failed or invalid events to the Dead-Letter Queue (DLQ) topic."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        dlq_topic: str = "document-events-dlq",
    ) -> None:
        self.dlq_topic = dlq_topic
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})

    def send_to_dlq(
        self,
        raw_payload: str | bytes,
        error_reason: str,
        attempts: int,
        event_id: str | None = None,
    ) -> None:
        """Wrap the failed payload with error context and publish to the DLQ topic."""
        if isinstance(raw_payload, bytes):
            payload_str = raw_payload.decode("utf-8", errors="replace")
        else:
            payload_str = raw_payload

        dlq_record: dict[str, Any] = {
            "event_id": event_id,
            "error_reason": error_reason,
            "attempts": attempts,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "original_payload": payload_str,
        }
        self.producer.produce(
            topic=self.dlq_topic,
            key=event_id.encode("utf-8") if event_id else None,
            value=json.dumps(dlq_record, ensure_ascii=False).encode("utf-8"),
        )
        self.producer.flush(timeout=5.0)
        logger.error(
            "Sent event '%s' to DLQ '%s' after %d attempt(s): %s",
            event_id or "unknown",
            self.dlq_topic,
            attempts,
            error_reason,
        )

