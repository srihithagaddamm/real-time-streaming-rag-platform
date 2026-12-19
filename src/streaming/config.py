"""
Kafka Streaming Configuration (Phase 5)

Centralizes all Kafka, topic, retry, and file-watcher settings so they are
easy to understand and adjust for local single-node development.
"""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class KafkaConfig:
    """Configuration for local Kafka streaming and RAG ingestion."""

    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    events_topic: str = os.getenv("KAFKA_EVENTS_TOPIC", "document-events")
    dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "document-events-dlq")
    consumer_group_id: str = os.getenv("KAFKA_CONSUMER_GROUP", "rag-ingestion-consumer")

    # Single-node development topic settings
    num_partitions: int = 1
    replication_factor: int = 1
    events_retention_ms: int = 7 * 24 * 60 * 60 * 1000   # 7 days
    dlq_retention_ms: int = 14 * 24 * 60 * 60 * 1000     # 14 days

    # Reliability settings
    max_retries: int = 3
    retry_backoff_seconds: float = 1.0
    debounce_seconds: float = 1.5

    # Local paths (reusing existing Phase 1-4 & Phase 7 storage)
    docs_dir: Path = Path("data/documents")
    chroma_dir: str = "chroma_db"
    temporal_db_path: str = "temporal_history.db"
    structured_db_path: str = "structured_data.db"
    streaming_state_db_path: str = "streaming_state.db"
    streaming_metrics_db_path: str = "streaming_metrics.db"
    quality_db_path: str = "data_quality.db"

