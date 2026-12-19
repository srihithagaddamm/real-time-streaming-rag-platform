"""Kafka streaming package (Phase 5) for real-time document ingestion."""

from src.streaming.config import KafkaConfig
from src.streaming.consumer import DocumentEventConsumer
from src.streaming.error_handler import (
    DeadLetterPublisher,
    StreamingStateStore,
    TransientProcessingError,
)
from src.streaming.file_watcher import DocumentWatchHandler, run_file_watcher
from src.streaming.metrics_store import StreamingMetricsStore, make_manual_event_id
from src.streaming.producer import DocumentEventProducer
from src.streaming.schemas import DocumentEvent, EventType, InvalidEventError
from src.streaming.topics import ensure_topics_exist, verify_kafka_connection

__all__ = [
    "DeadLetterPublisher",
    "DocumentEvent",
    "DocumentEventConsumer",
    "DocumentEventProducer",
    "DocumentWatchHandler",
    "EventType",
    "InvalidEventError",
    "KafkaConfig",
    "StreamingMetricsStore",
    "StreamingStateStore",
    "TransientProcessingError",
    "ensure_topics_exist",
    "make_manual_event_id",
    "run_file_watcher",
    "verify_kafka_connection",
]

