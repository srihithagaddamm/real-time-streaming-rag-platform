"""
Phase 10 — Real Kafka Broker & Consumer-Group Lag Observability

Queries actual broker/topic/partition/offset metadata via `confluent_kafka`.
Explicitly distinguishes:
  - `connected` with real 0 lag
  - `unknown` lag / `uncommitted` offsets
  - `disconnected` broker
  - `unavailable` consumer group
Never fabricates placeholder metrics that look live.
"""

from __future__ import annotations

from typing import Any


def inspect_kafka_observability(
    bootstrap_servers: str = "localhost:9092",
    main_topic: str = "document-events",
    dlq_topic: str = "document-events-dlq",
    group_id: str = "rag-document-consumer",
    timeout_seconds: float = 3.0,
) -> dict[str, Any]:
    """Inspect real Kafka cluster, partition watermarks, committed offsets, and consumer lag."""
    try:
        from confluent_kafka import Consumer, TopicPartition
        from confluent_kafka.admin import AdminClient
    except ImportError:
        return {
            "broker_status": "unavailable",
            "broker": bootstrap_servers,
            "error": "confluent_kafka package is not installed.",
            "topics": [],
            "aggregate_lag": None,
            "dlq_message_count": None,
            "group_id": group_id,
        }

    try:
        admin = AdminClient({"bootstrap.servers": bootstrap_servers, "socket.timeout.ms": int(timeout_seconds * 1000)})
        meta = admin.list_topics(timeout=timeout_seconds)
    except Exception as exc:
        return {
            "broker_status": "disconnected",
            "broker": bootstrap_servers,
            "error": f"{type(exc).__name__}: {exc}",
            "topics": [],
            "aggregate_lag": None,
            "dlq_message_count": None,
            "group_id": group_id,
        }

    consumer: Consumer | None = None
    try:
        consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "session.timeout.ms": 6000,
        })

        topics_out: list[dict[str, Any]] = []
        aggregate_lag: int | None = 0
        any_unknown_lag = False
        dlq_count: int | None = None

        for tname in (main_topic, dlq_topic):
            tmeta = meta.topics.get(tname)
            if tmeta is None or tmeta.error is not None:
                topics_out.append({
                    "topic": tname,
                    "status": "missing",
                    "partitions": [],
                    "total_messages": None,
                    "total_lag": None,
                })
                continue

            parts: list[dict[str, Any]] = []
            t_total_msgs = 0
            t_lag = 0
            t_unknown = False

            for pid in sorted(tmeta.partitions.keys()):
                tp = TopicPartition(tname, pid)
                try:
                    low, high = consumer.get_watermark_offsets(tp, timeout=timeout_seconds)
                except Exception:
                    parts.append({
                        "partition": pid,
                        "low_offset": None,
                        "high_watermark": None,
                        "committed_offset": None,
                        "lag": None,
                        "lag_status": "unknown",
                    })
                    t_unknown = True
                    continue

                t_total_msgs += max(0, high - low)
                committed_offset: int | None = None
                lag: int | None = None
                lag_status = "ok"

                if tname == main_topic:
                    try:
                        committed_list = consumer.committed([tp], timeout=timeout_seconds)
                        raw_off = committed_list[0].offset if committed_list else -1001
                        if raw_off is None or raw_off < 0:
                            lag_status = "uncommitted"
                            t_unknown = True
                        else:
                            committed_offset = int(raw_off)
                            lag = max(0, int(high) - committed_offset)
                            t_lag += lag
                    except Exception:
                        lag_status = "unknown"
                        t_unknown = True

                parts.append({
                    "partition": pid,
                    "low_offset": int(low),
                    "high_watermark": int(high),
                    "committed_offset": committed_offset,
                    "lag": lag,
                    "lag_status": lag_status,
                })

            if tname == dlq_topic:
                dlq_count = t_total_msgs
            if tname == main_topic and t_unknown:
                any_unknown_lag = True

            topics_out.append({
                "topic": tname,
                "status": "available",
                "partitions": parts,
                "total_messages": t_total_msgs,
                "total_lag": (None if (tname == main_topic and t_unknown) else (t_lag if tname == main_topic else None)),
            })

        if any_unknown_lag:
            aggregate_lag = None
        else:
            main_t = next((t for t in topics_out if t["topic"] == main_topic), None)
            aggregate_lag = main_t["total_lag"] if main_t else None

        return {
            "broker_status": "connected",
            "broker": bootstrap_servers,
            "broker_count": len(meta.brokers),
            "group_id": group_id,
            "topics": topics_out,
            "aggregate_lag": aggregate_lag,
            "lag_status": "unknown_or_uncommitted" if any_unknown_lag else "measured",
            "dlq_message_count": dlq_count,
        }
    except Exception as exc:
        return {
            "broker_status": "degraded",
            "broker": bootstrap_servers,
            "error": f"{type(exc).__name__}: {exc}",
            "topics": [],
            "aggregate_lag": None,
            "dlq_message_count": None,
            "group_id": group_id,
        }
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                pass
