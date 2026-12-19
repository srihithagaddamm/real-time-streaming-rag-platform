"""
Kafka Document Event Consumer (Phase 5)

Subscribes to `document-events`, validates each event, guards against duplicates
and out-of-order events, reuses the existing Phase 1-4 RAG ingestion & temporal
modules, retries transient failures, routes persistent failures to the DLQ,
and commits Kafka offsets ONLY after successful handling.
"""

import argparse
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError

from src.embeddings import Embedder, VectorStore
from src.ingestion import ingest_file, soft_delete_file
from src.quality import DataQualityStore
from src.streaming.config import KafkaConfig
from src.streaming.error_handler import (
    DeadLetterPublisher,
    StreamingStateStore,
    TransientProcessingError,
)
from src.streaming.metrics_store import StreamingMetricsStore
from src.streaming.schemas import DocumentEvent, EventType, InvalidEventError
from src.streaming.topics import ensure_topics_exist
from src.structured import DatasetStore
from src.temporal import VersionStore, parse_timestamp

logger = logging.getLogger(__name__)


class DocumentEventConsumer:
    """Consumes Kafka document events and updates SQLite + ChromaDB safely."""

    def __init__(
        self,
        config: KafkaConfig | None = None,
        embedder: Embedder | None = None,
        vector_store: VectorStore | None = None,
        version_store: VersionStore | None = None,
        dataset_store: DatasetStore | None = None,
        state_store: StreamingStateStore | None = None,
        metrics_store: StreamingMetricsStore | None = None,
        quality_store: DataQualityStore | None = None,
        dlq_publisher: DeadLetterPublisher | None = None,
        ensure_topics: bool = True,
        subscribe: bool = True,
    ) -> None:
        self.config = config or KafkaConfig()
        if ensure_topics:
            ensure_topics_exist(self.config)

        self.embedder = embedder or Embedder()
        self.vector_store = vector_store or VectorStore(
            persist_directory=self.config.chroma_dir
        )
        self.version_store = version_store or VersionStore(
            db_path=self.config.temporal_db_path
        )
        self.dataset_store = dataset_store or DatasetStore(
            db_path=self.config.structured_db_path
        )
        self.state_store = state_store or StreamingStateStore(
            db_path=self.config.streaming_state_db_path
        )
        self.metrics_store = metrics_store or StreamingMetricsStore(
            db_path=self.config.streaming_metrics_db_path
        )
        self.quality_store = quality_store or DataQualityStore(
            db_path=self.config.quality_db_path
        )
        self.metrics_store.recover_incomplete_events()
        self.dlq_publisher = dlq_publisher or DeadLetterPublisher(
            bootstrap_servers=self.config.bootstrap_servers,
            dlq_topic=self.config.dlq_topic,
        )

        self.consumer: Consumer | None = None
        if subscribe:
            self.consumer = Consumer(
                {
                    "bootstrap.servers": self.config.bootstrap_servers,
                    "group.id": self.config.consumer_group_id,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": False,
                }
            )
            self.consumer.subscribe([self.config.events_topic])

    def process_event(self, event: DocumentEvent) -> dict[str, Any]:
        """
        Execute the appropriate existing RAG pipeline action for a validated DocumentEvent.
        """
        if event.event_type in {EventType.DOCUMENT_ADDED, EventType.DOCUMENT_MODIFIED}:
            file_path = Path(event.file_path)
            if not file_path.is_file():
                logger.warning(
                    "File '%s' no longer exists on disk during %s; skipping.",
                    file_path,
                    event.event_type,
                )
                return {"status": "skipped_missing_file"}

            try:
                result = ingest_file(
                    file_path=file_path,
                    embedder=self.embedder,
                    vector_store=self.vector_store,
                    version_store=self.version_store,
                    dataset_store=self.dataset_store,
                    valid_from=event.metadata.get("valid_from"),
                    recorded_at=event.event_timestamp,
                    logical_doc_id=event.document_id,
                    quality_store=self.quality_store,
                )
            except (RuntimeError, ValueError) as exc:
                raise TransientProcessingError(str(exc)) from exc

            ver = result["version"]
            if result["status"] in {"unchanged", "tombstone_skipped"}:
                logger.info(
                    "Idempotent/tombstone skip (%s): '%s'.",
                    result["status"],
                    event.file_name,
                )
                return {"status": result["status"], "version_id": ver["version_id"]}

            logger.info(
                "Processed %s (%s) for '%s' -> v%s (added %d chunks).",
                event.event_type,
                result["source_category"],
                event.file_name,
                ver["version_number"],
                result["chunks_added"],
            )
            return {
                "status": "created",
                "source_category": result["source_category"],
                "version_id": ver["version_id"],
                "chunks_added": result["chunks_added"],
            }

        if event.event_type == EventType.DOCUMENT_DELETED:
            deactivated = soft_delete_file(
                event.file_name,
                version_store=self.version_store,
                vector_store=self.vector_store,
                dataset_store=self.dataset_store,
                deleted_at=event.event_timestamp,
            )
            if deactivated is None:
                deactivated = soft_delete_file(
                    event.document_id,
                    version_store=self.version_store,
                    vector_store=self.vector_store,
                    dataset_store=self.dataset_store,
                    deleted_at=event.event_timestamp,
                )

            if deactivated is None:
                logger.info(
                    "Soft-delete skipped: '%s' not found or already deleted.",
                    event.file_name,
                )
                return {"status": "already_deleted_or_missing"}

            logger.info(
                "Processed DOCUMENT_DELETED for '%s' (v%s marked inactive; history preserved).",
                event.file_name,
                deactivated["version_number"],
            )
            return {"status": "deleted", "version_id": deactivated["version_id"]}

        raise InvalidEventError(f"Unhandled event_type: {event.event_type}")

    def handle_raw_payload(self, raw_payload: str | bytes) -> dict[str, Any]:
        """
        Validate, deduplicate, order-check, retry, and process a raw Kafka payload.
        Routes permanent/exhausted failures to the DLQ and records Phase 8.1 metrics.
        """
        proc_start_dt = datetime.now(timezone.utc)
        t0 = time.monotonic()

        try:
            event = DocumentEvent.from_json(raw_payload)
        except InvalidEventError as exc:
            self.dlq_publisher.send_to_dlq(
                raw_payload=raw_payload,
                error_reason=str(exc),
                attempts=1,
                event_id=None,
            )
            self.metrics_store.record_event_outcome(
                event_id=f"invalid_{int(proc_start_dt.timestamp() * 1000)}",
                event_type="INVALID_EVENT",
                source_filename="unknown",
                ingestion_source="kafka",
                ingestion_status="dlq",
                event_timestamp=proc_start_dt,
                processing_timestamp=proc_start_dt,
                completion_timestamp=datetime.now(timezone.utc),
                processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                error_summary=str(exc),
            )
            return {"status": "dlq", "reason": str(exc)}

        try:
            is_late = (
                proc_start_dt - parse_timestamp(event.event_timestamp)
            ).total_seconds() > 300.0
        except Exception:
            is_late = False

        if self.state_store.is_event_processed(event.event_id):
            logger.info("Duplicate event_id '%s' skipped.", event.event_id)
            self.metrics_store.record_event_outcome(
                event_id=event.event_id,
                event_type=event.event_type,
                source_filename=event.file_name,
                ingestion_source="kafka",
                ingestion_status="duplicate_skipped",
                event_timestamp=event.event_timestamp,
                processing_timestamp=proc_start_dt,
                completion_timestamp=datetime.now(timezone.utc),
                processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                is_late=is_late,
                document_id=event.document_id,
            )
            return {"status": "duplicate_skipped", "event_id": event.event_id}

        if self.state_store.is_out_of_order(event.document_id, event.event_timestamp):
            logger.warning(
                "Out-of-order event '%s' (%s) for doc '%s' skipped.",
                event.event_id,
                event.event_timestamp,
                event.document_id,
            )
            self.state_store.record_event(
                event_id=event.event_id,
                event_type=event.event_type,
                document_id=event.document_id,
                event_timestamp=event.event_timestamp,
                status="skipped_out_of_order",
                update_watermark=False,
            )
            self.metrics_store.record_event_outcome(
                event_id=event.event_id,
                event_type=event.event_type,
                source_filename=event.file_name,
                ingestion_source="kafka",
                ingestion_status="out_of_order_skipped",
                event_timestamp=event.event_timestamp,
                processing_timestamp=proc_start_dt,
                completion_timestamp=datetime.now(timezone.utc),
                processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                is_late=True,
                is_out_of_order=True,
                document_id=event.document_id,
            )
            return {"status": "out_of_order_skipped", "event_id": event.event_id}

        self.metrics_store.start_event(
            event_id=event.event_id,
            event_type=event.event_type,
            source_filename=event.file_name,
            ingestion_source="kafka",
            event_timestamp=event.event_timestamp,
            processing_timestamp=proc_start_dt,
            document_id=event.document_id,
        )

        last_error: Exception | None = None
        for attempt in range(1, self.config.max_retries + 1):
            try:
                result = self.process_event(event)
                self.state_store.record_event(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    document_id=event.document_id,
                    event_timestamp=event.event_timestamp,
                    status="processed",
                    update_watermark=True,
                )
                status_label = (
                    "unchanged"
                    if result.get("status") in {"unchanged", "skipped_missing_file", "already_deleted_or_missing"}
                    else "success"
                )
                self.metrics_store.record_event_outcome(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    source_filename=event.file_name,
                    ingestion_source="kafka",
                    ingestion_status=status_label,
                    event_timestamp=event.event_timestamp,
                    processing_timestamp=proc_start_dt,
                    completion_timestamp=datetime.now(timezone.utc),
                    processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                    retries=attempt - 1,
                    is_late=is_late,
                    document_id=event.document_id,
                    version_id=result.get("version_id"),
                )
                return result
            except InvalidEventError as exc:
                self.dlq_publisher.send_to_dlq(
                    raw_payload=raw_payload,
                    error_reason=str(exc),
                    attempts=attempt,
                    event_id=event.event_id,
                )
                self.state_store.record_event(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    document_id=event.document_id,
                    event_timestamp=event.event_timestamp,
                    status="dlq",
                    update_watermark=False,
                )
                self.metrics_store.record_event_outcome(
                    event_id=event.event_id,
                    event_type=event.event_type,
                    source_filename=event.file_name,
                    ingestion_source="kafka",
                    ingestion_status="dlq",
                    event_timestamp=event.event_timestamp,
                    processing_timestamp=proc_start_dt,
                    completion_timestamp=datetime.now(timezone.utc),
                    processing_duration_ms=(time.monotonic() - t0) * 1000.0,
                    retries=attempt - 1,
                    is_late=is_late,
                    document_id=event.document_id,
                    error_summary=str(exc),
                )
                return {"status": "dlq", "reason": str(exc)}
            except Exception as exc:
                last_error = exc
                logger.warning(
                    "Attempt %d/%d failed for event '%s': %s",
                    attempt,
                    self.config.max_retries,
                    event.event_id,
                    exc,
                )
                if attempt < self.config.max_retries:
                    self.metrics_store.record_retry(
                        event_id=event.event_id,
                        event_type=event.event_type,
                        source_filename=event.file_name,
                        ingestion_source="kafka",
                        attempt_number=attempt,
                        event_timestamp=event.event_timestamp,
                        error_summary=str(exc),
                    )
                    time.sleep(self.config.retry_backoff_seconds * attempt)

        reason = str(last_error) if last_error else "Unknown processing error"
        self.dlq_publisher.send_to_dlq(
            raw_payload=raw_payload,
            error_reason=reason,
            attempts=self.config.max_retries,
            event_id=event.event_id,
        )
        self.state_store.record_event(
            event_id=event.event_id,
            event_type=event.event_type,
            document_id=event.document_id,
            event_timestamp=event.event_timestamp,
            status="dlq",
            update_watermark=False,
        )
        self.metrics_store.record_event_outcome(
            event_id=event.event_id,
            event_type=event.event_type,
            source_filename=event.file_name,
            ingestion_source="kafka",
            ingestion_status="dlq",
            event_timestamp=event.event_timestamp,
            processing_timestamp=proc_start_dt,
            completion_timestamp=datetime.now(timezone.utc),
            processing_duration_ms=(time.monotonic() - t0) * 1000.0,
            retries=self.config.max_retries - 1,
            is_late=is_late,
            document_id=event.document_id,
            error_summary=reason,
        )
        return {"status": "dlq", "reason": reason}

    def poll_once(self, timeout: float = 1.0) -> dict[str, Any] | None:
        """
        Poll Kafka for one message, process it, and commit the offset ONLY after handling.
        Returns the processing result dict, or None if no message arrived.
        """
        if self.consumer is None:
            raise RuntimeError("Consumer is not subscribed to Kafka.")

        msg = self.consumer.poll(timeout=timeout)
        if msg is None:
            return None

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                return None
            raise RuntimeError(f"Kafka consumer error: {msg.error()}")

        result = self.handle_raw_payload(msg.value())
        # Commit offset only after successful processing or DLQ handoff.
        self.consumer.commit(message=msg, asynchronous=False)
        return result

    def run_forever(self) -> None:
        """Continuously consume and process Kafka document events until Ctrl+C."""
        print(
            f"Kafka consumer started -> topic='{self.config.events_topic}', "
            f"group='{self.config.consumer_group_id}', broker='{self.config.bootstrap_servers}'"
        )
        print("Waiting for document events... Press Ctrl+C to stop.\n")

        try:
            while True:
                self.poll_once(timeout=1.0)
        except KeyboardInterrupt:
            print("\nStopping Kafka consumer...")
        finally:
            self.close()
            print("Kafka consumer stopped.")

    def close(self) -> None:
        if self.consumer is not None:
            self.consumer.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Run the Phase 5 Kafka RAG consumer.")
    parser.add_argument(
        "--group-id",
        type=str,
        default=KafkaConfig.consumer_group_id,
        help="Kafka consumer group ID.",
    )
    args = parser.parse_args()
    consumer = DocumentEventConsumer(config=KafkaConfig(consumer_group_id=args.group_id))
    consumer.run_forever()

