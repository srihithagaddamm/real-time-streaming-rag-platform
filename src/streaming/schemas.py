"""
Kafka Event Schemas (Phase 5)

Defines the JSON event contract shared between the Kafka Producer
and the Kafka Consumer, plus validation helpers.
"""

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any


class EventType:
    """Supported document lifecycle event types."""

    DOCUMENT_ADDED = "DOCUMENT_ADDED"
    DOCUMENT_MODIFIED = "DOCUMENT_MODIFIED"
    DOCUMENT_DELETED = "DOCUMENT_DELETED"

    ALL = {DOCUMENT_ADDED, DOCUMENT_MODIFIED, DOCUMENT_DELETED}


class InvalidEventError(ValueError):
    """Raised when a Kafka message fails schema or field validation."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class DocumentEvent:
    """Structured event published when a document is added, modified, or deleted."""

    event_type: str
    document_id: str
    file_path: str
    file_name: str
    content_hash: str | None = None
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_timestamp: str = field(default_factory=_utc_now_iso)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw_payload: str | bytes) -> "DocumentEvent":
        """Parse and validate a raw JSON message into a DocumentEvent."""
        if isinstance(raw_payload, bytes):
            try:
                raw_payload = raw_payload.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise InvalidEventError(f"Event payload is not valid UTF-8: {exc}") from exc

        try:
            data = json.loads(raw_payload)
        except json.JSONDecodeError as exc:
            raise InvalidEventError(f"Event payload is not valid JSON: {exc}") from exc

        if not isinstance(data, dict):
            raise InvalidEventError("Event JSON must be an object.")

        return cls.from_dict(data)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "DocumentEvent":
        """Validate required fields and construct a DocumentEvent."""
        required_fields = (
            "event_id",
            "event_type",
            "document_id",
            "file_path",
            "file_name",
            "event_timestamp",
        )
        for field_name in required_fields:
            value = data.get(field_name)
            if not isinstance(value, str) or not value.strip():
                raise InvalidEventError(f"Missing or invalid required field: '{field_name}'.")

        event_type = data["event_type"].strip()
        if event_type not in EventType.ALL:
            raise InvalidEventError(
                f"Unsupported event_type '{event_type}'. Must be one of {sorted(EventType.ALL)}."
            )

        content_hash = data.get("content_hash")
        if event_type in {EventType.DOCUMENT_ADDED, EventType.DOCUMENT_MODIFIED}:
            if content_hash is not None and not isinstance(content_hash, str):
                raise InvalidEventError("'content_hash' must be a string or null.")

        metadata = data.get("metadata") or {}
        if not isinstance(metadata, dict):
            raise InvalidEventError("'metadata' must be a JSON object.")

        return cls(
            event_id=data["event_id"].strip(),
            event_type=event_type,
            document_id=data["document_id"].strip(),
            file_path=data["file_path"].strip(),
            file_name=data["file_name"].strip(),
            content_hash=content_hash,
            event_timestamp=data["event_timestamp"].strip(),
            metadata=metadata,
        )

