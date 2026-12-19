"""
Kafka Topic Management (Phase 5)

Verifies broker connectivity and explicitly creates the required topics:
  - document-events
  - document-events-dlq
"""

import logging

from confluent_kafka.admin import AdminClient, NewTopic

from src.streaming.config import KafkaConfig

logger = logging.getLogger(__name__)


def verify_kafka_connection(
    bootstrap_servers: str = "localhost:9092",
    timeout: float = 5.0,
) -> list[str]:
    """
    Verify connectivity to the Kafka broker and return existing topic names.
    Raises RuntimeError if the broker is unreachable.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    try:
        metadata = admin.list_topics(timeout=timeout)
        return sorted(metadata.topics.keys())
    except Exception as exc:
        raise RuntimeError(
            f"Cannot connect to Kafka at '{bootstrap_servers}'. "
            "Ensure Docker Desktop and 'docker compose up -d' are running."
        ) from exc


def ensure_topics_exist(config: KafkaConfig | None = None) -> dict[str, str]:
    """
    Explicitly create `document-events` and `document-events-dlq` if missing,
    using single-node development partition, replication, and retention settings.
    """
    cfg = config or KafkaConfig()
    admin = AdminClient({"bootstrap.servers": cfg.bootstrap_servers})

    try:
        existing = set(admin.list_topics(timeout=5.0).topics.keys())
    except Exception as exc:
        raise RuntimeError(
            f"Failed to connect to Kafka at '{cfg.bootstrap_servers}': {exc}"
        ) from exc

    desired_topics = [
        (
            cfg.events_topic,
            {
                "retention.ms": str(cfg.events_retention_ms),
                "cleanup.policy": "delete",
            },
        ),
        (
            cfg.dlq_topic,
            {
                "retention.ms": str(cfg.dlq_retention_ms),
                "cleanup.policy": "delete",
            },
        ),
    ]

    to_create: list[NewTopic] = []
    statuses: dict[str, str] = {}

    for topic_name, topic_config in desired_topics:
        if topic_name in existing:
            statuses[topic_name] = "exists"
        else:
            to_create.append(
                NewTopic(
                    topic=topic_name,
                    num_partitions=cfg.num_partitions,
                    replication_factor=cfg.replication_factor,
                    config=topic_config,
                )
            )

    if to_create:
        futures = admin.create_topics(to_create)
        for topic_name, future in futures.items():
            try:
                future.result(timeout=10.0)
                statuses[topic_name] = "created"
                logger.info("Created Kafka topic '%s'", topic_name)
            except Exception as exc:
                # Handle race condition if another process created it simultaneously
                if "TOPIC_ALREADY_EXISTS" in str(exc):
                    statuses[topic_name] = "exists"
                else:
                    raise RuntimeError(
                        f"Failed to create Kafka topic '{topic_name}': {exc}"
                    ) from exc

    return statuses

