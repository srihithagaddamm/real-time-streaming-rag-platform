"""
Kafka Document Event Producer (Phase 5)

Publishes structured JSON events (DOCUMENT_ADDED, DOCUMENT_MODIFIED, DOCUMENT_DELETED)
to the `document-events` Kafka topic, keyed by logical document_id.
"""

import hashlib
import logging
from pathlib import Path
from typing import Any

from confluent_kafka import Producer

from src.streaming.config import KafkaConfig
from src.streaming.schemas import DocumentEvent, EventType
from src.streaming.topics import ensure_topics_exist
from src.temporal.version_store import VersionStore, make_document_id

logger = logging.getLogger(__name__)


def compute_file_bytes_hash(file_path: str | Path) -> str:
    """Compute a SHA-256 hash of a file's raw bytes for fast change detection."""
    path = Path(file_path)
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


class DocumentEventProducer:
    """Publishes document lifecycle events to Kafka while avoiding unchanged duplicates."""

    def __init__(
        self,
        config: KafkaConfig | None = None,
        ensure_topics: bool = True,
        version_store: VersionStore | None = None,
    ) -> None:
        self.config = config or KafkaConfig()
        if ensure_topics:
            ensure_topics_exist(self.config)

        self.producer = Producer(
            {
                "bootstrap.servers": self.config.bootstrap_servers,
                "acks": "all",
            }
        )
        self.version_store = version_store or VersionStore(
            db_path=self.config.temporal_db_path
        )
        # Tracks last published file hash per resolved path to avoid duplicate events
        self._last_published_hashes: dict[str, str] = {}

    def resolve_document_id(
        self,
        file_name: str,
        logical_doc_id: str | None = None,
    ) -> str:
        """
        Resolve the stable logical document_id for a filename.
        Reuses existing SQLite mapping if this filename was previously merged/linked.
        """
        if logical_doc_id and logical_doc_id.strip():
            return logical_doc_id.strip()

        history = self.version_store.list_history(document_name=file_name)
        if history:
            return history[0]["document_id"]
        return make_document_id(file_name)

    def _delivery_callback(self, err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed: %s", err)
        else:
            logger.info(
                "Published event to %s [partition=%s, offset=%s]",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def publish_event(self, event: DocumentEvent) -> None:
        """Serialize a DocumentEvent to JSON and publish it to Kafka."""
        self.producer.produce(
            topic=self.config.events_topic,
            key=event.document_id.encode("utf-8"),
            value=event.to_json().encode("utf-8"),
            callback=self._delivery_callback,
        )
        self.producer.flush(timeout=10.0)

    def publish_file_added(
        self,
        file_path: str | Path,
        logical_doc_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DocumentEvent | None:
        """Publish a DOCUMENT_ADDED event if the file has not already been published unchanged."""
        return self._publish_file_change(
            event_type=EventType.DOCUMENT_ADDED,
            file_path=file_path,
            logical_doc_id=logical_doc_id,
            metadata=metadata,
        )

    def publish_file_modified(
        self,
        file_path: str | Path,
        logical_doc_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DocumentEvent | None:
        """Publish a DOCUMENT_MODIFIED event if the file content actually changed."""
        return self._publish_file_change(
            event_type=EventType.DOCUMENT_MODIFIED,
            file_path=file_path,
            logical_doc_id=logical_doc_id,
            metadata=metadata,
        )

    def _publish_file_change(
        self,
        event_type: str,
        file_path: str | Path,
        logical_doc_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DocumentEvent | None:
        path = Path(file_path)
        if not path.is_file():
            logger.warning("Skipping %s for missing file: %s", event_type, path)
            return None

        resolved_key = str(path.resolve())
        content_hash = compute_file_bytes_hash(path)

        # Avoid publishing duplicate events for unchanged files.
        if self._last_published_hashes.get(resolved_key) == content_hash:
            logger.info("Skipping duplicate %s for unchanged file: %s", event_type, path.name)
            return None

        doc_id = self.resolve_document_id(path.name, logical_doc_id=logical_doc_id)
        event_meta = dict(metadata or {})
        event_meta.setdefault("file_size_bytes", path.stat().st_size)

        event = DocumentEvent(
            event_type=event_type,
            document_id=doc_id,
            file_path=str(path),
            file_name=path.name,
            content_hash=content_hash,
            metadata=event_meta,
        )
        self.publish_event(event)
        self._last_published_hashes[resolved_key] = content_hash
        return event

    def publish_file_deleted(
        self,
        file_path: str | Path,
        logical_doc_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DocumentEvent:
        """Publish a DOCUMENT_DELETED event for a removed file."""
        path = Path(file_path)
        resolved_key = str(path.resolve())
        self._last_published_hashes.pop(resolved_key, None)

        doc_id = self.resolve_document_id(path.name, logical_doc_id=logical_doc_id)
        event = DocumentEvent(
            event_type=EventType.DOCUMENT_DELETED,
            document_id=doc_id,
            file_path=str(path),
            file_name=path.name,
            content_hash=None,
            metadata=dict(metadata or {}),
        )
        self.publish_event(event)
        return event

    def close(self) -> None:
        self.producer.flush(timeout=5.0)

