"""
Phase 5 Comprehensive Unit & Live Kafka Integration Tests

Tests all 14 requirements using isolated temporary storage and real Kafka
topics on localhost:9092 without touching temporal_history.db or chroma_db/.
"""

import json
import shutil
import tempfile
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pymupdf
from confluent_kafka import Consumer

from src.embeddings import Embedder, VectorStore
from src.retrieval import ContextOptimizer, Reranker, Retriever
from src.streaming import (
    DocumentEvent,
    DocumentEventConsumer,
    DocumentEventProducer,
    EventType,
    KafkaConfig,
    StreamingStateStore,
    TransientProcessingError,
    ensure_topics_exist,
    verify_kafka_connection,
)
from src.temporal import VersionStore


def _create_pdf(path: Path, text: str) -> None:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((72, 72), text)
    doc.save(path)
    doc.close()


def _consume_until_result(consumer: DocumentEventConsumer, max_polls: int = 15) -> dict | None:
    for _ in range(max_polls):
        res = consumer.poll_once(timeout=1.0)
        if res is not None:
            return res
    return None


def run_phase5_tests() -> None:
    # Verify real Kafka broker & ensure production topics exist
    verify_kafka_connection("localhost:9092")
    prod_topics = ensure_topics_exist(KafkaConfig())
    assert "document-events" in prod_topics and "document-events-dlq" in prod_topics
    print(f"[PASS] Kafka connected; production topics verified: {prod_topics}")

    run_id = uuid.uuid4().hex[:8]
    tmp_dir = Path(tempfile.mkdtemp(prefix="rag_phase5_"))

    try:
        docs_dir = tmp_dir / "docs"
        docs_dir.mkdir()
        cfg = KafkaConfig(
            bootstrap_servers="localhost:9092",
            events_topic=f"test-doc-events-{run_id}",
            dlq_topic=f"test-doc-events-dlq-{run_id}",
            consumer_group_id=f"test-group-{run_id}",
            retry_backoff_seconds=0.1,
            docs_dir=docs_dir,
            chroma_dir=str(tmp_dir / "chroma"),
            temporal_db_path=str(tmp_dir / "temporal.db"),
            streaming_state_db_path=str(tmp_dir / "streaming_state.db"),
        )

        embedder = Embedder()
        reranker = Reranker()
        optimizer = ContextOptimizer()
        vector_store = VectorStore(persist_directory=cfg.chroma_dir)
        version_store = VersionStore(db_path=cfg.temporal_db_path)
        state_store = StreamingStateStore(db_path=cfg.streaming_state_db_path)

        producer = DocumentEventProducer(config=cfg, ensure_topics=True, version_store=version_store)
        consumer = DocumentEventConsumer(
            config=cfg,
            embedder=embedder,
            vector_store=vector_store,
            version_store=version_store,
            state_store=state_store,
            ensure_topics=True,
        )

        # 1-3. Producer publishes DOCUMENT_ADDED for a new PDF; Consumer processes it
        pdf_path = docs_dir / "streaming_policy.pdf"
        _create_pdf(pdf_path, "Streaming Policy v1: Kafka retention is 7 days.")
        ev_add = producer.publish_file_added(pdf_path, metadata={"valid_from": "2026-01-01"})
        assert ev_add is not None and ev_add.event_type == EventType.DOCUMENT_ADDED
        res_add = _consume_until_result(consumer)
        assert res_add is not None and res_add["status"] == "created"
        assert vector_store.count() == 1
        print("[PASS] 1-3. Producer -> Kafka -> Consumer processed DOCUMENT_ADDED for new PDF")

        # Duplicate unchanged file is skipped by producer
        assert producer.publish_file_modified(pdf_path) is None
        print("[PASS] Producer skips unchanged file (no duplicate event published)")

        # 4. Modifying existing PDF -> DOCUMENT_MODIFIED -> creates v2, preserves v1
        _create_pdf(pdf_path, "Streaming Policy v2: Kafka retention is 30 days.")
        ev_mod = producer.publish_file_modified(pdf_path, metadata={"valid_from": "2026-06-01"})
        assert ev_mod is not None and ev_mod.event_type == EventType.DOCUMENT_MODIFIED
        res_mod = _consume_until_result(consumer)
        assert res_mod is not None and res_mod["status"] == "created"

        hist = version_store.list_history("streaming_policy.pdf")
        assert len(hist) == 2
        assert hist[0]["version_number"] == 1 and hist[0]["is_current"] is False
        assert hist[1]["version_number"] == 2 and hist[1]["is_current"] is True
        assert vector_store.count() == 2
        print("[PASS] 4, 11, 12. DOCUMENT_MODIFIED creates v2 while preserving v1 in SQLite & ChromaDB")

        # 13-14. Phase 2-4 retrieval (current, historical, as-of, hybrid + reranker)
        retriever = Retriever(
            embedder=embedder,
            vector_store=vector_store,
            reranker=reranker,
            context_optimizer=optimizer,
            version_store=version_store,
        )
        curr_hits = retriever.retrieve("What is the Kafka retention?", time_mode="current", search_mode="hybrid")
        assert len(curr_hits) == 1 and "30 days" in curr_hits[0]["text"]
        hist_hits = retriever.retrieve("What is the Kafka retention?", time_mode="historical", search_mode="hybrid")
        assert len(hist_hits) == 1 and "7 days" in hist_hits[0]["text"]
        as_of_hits = retriever.retrieve("What is the Kafka retention?", as_of_date="2026-03-15")
        assert len(as_of_hits) == 1 and "7 days" in as_of_hits[0]["text"]
        print("[PASS] 13-14. Current, historical, as-of, and Phase 3 hybrid+rerank retrieval work")

        # 6. Duplicate event_id handling
        producer.publish_event(ev_mod)
        res_dup = _consume_until_result(consumer)
        assert res_dup is not None and res_dup["status"] == "duplicate_skipped"
        print("[PASS] 6. Duplicate event_id skipped idempotently")

        # 9. Out-of-order event handling (older timestamp after newer event)
        older_ts = (datetime.now(timezone.utc) - timedelta(days=5)).isoformat()
        stale_event = DocumentEvent(
            event_type=EventType.DOCUMENT_MODIFIED,
            document_id=ev_mod.document_id,
            file_path=str(pdf_path),
            file_name=pdf_path.name,
            content_hash="stale_hash",
            event_timestamp=older_ts,
        )
        producer.publish_event(stale_event)
        res_ooo = _consume_until_result(consumer)
        assert res_ooo is not None and res_ooo["status"] == "out_of_order_skipped"
        assert len(version_store.list_history("streaming_policy.pdf")) == 2
        print("[PASS] 9. Out-of-order older event skipped without overwriting newer version")

        # 7. Retry handling (fail once with TransientProcessingError, succeed on attempt 2)
        txt_path = docs_dir / "retry_doc.txt"
        txt_path.write_text("Retry test document content.", encoding="utf-8")
        ev_retry = producer.publish_file_added(txt_path)
        assert ev_retry is not None
        original_process = consumer.process_event
        calls = {"count": 0}

        def flaky_process(ev: DocumentEvent) -> dict:
            calls["count"] += 1
            if calls["count"] == 1:
                raise TransientProcessingError("Simulated transient I/O lock")
            return original_process(ev)

        with patch.object(consumer, "process_event", side_effect=flaky_process):
            res_retry = _consume_until_result(consumer)
        assert res_retry is not None and res_retry["status"] == "created"
        assert calls["count"] == 2
        print("[PASS] 7. Transient failure retried and succeeded on attempt 2")

        # 8. Dead-letter queue handling (malformed JSON event -> DLQ topic)
        consumer.producer_dlq_test = None
        producer.producer.produce(topic=cfg.events_topic, value=b"{invalid json payload")
        producer.producer.flush(timeout=5.0)
        res_dlq = _consume_until_result(consumer)
        assert res_dlq is not None and res_dlq["status"] == "dlq"

        dlq_consumer = Consumer(
            {
                "bootstrap.servers": cfg.bootstrap_servers,
                "group.id": f"dlq-verify-{run_id}",
                "auto.offset.reset": "earliest",
            }
        )
        dlq_consumer.subscribe([cfg.dlq_topic])
        dlq_msg = None
        for _ in range(10):
            m = dlq_consumer.poll(1.0)
            if m is not None and not m.error():
                dlq_msg = json.loads(m.value().decode("utf-8"))
                break
        dlq_consumer.close()
        assert dlq_msg is not None and "{invalid json payload" in dlq_msg["original_payload"]
        print("[PASS] 8. Invalid event routed to Dead-Letter Queue (DLQ) topic")

        # 5. Deletion event -> soft-delete preserves history and excludes from current
        pdf_path.unlink()
        producer.publish_file_deleted(pdf_path)
        res_del = _consume_until_result(consumer)
        assert res_del is not None and res_del["status"] == "deleted"
        assert len(retriever.retrieve("What is the Kafka retention?", document_name="streaming_policy.pdf", time_mode="current")) == 0
        assert len(version_store.list_history("streaming_policy.pdf")) == 2
        print("[PASS] 5. DOCUMENT_DELETED excludes from current retrieval while preserving history")

        # 10. Consumer restart and event recovery
        consumer.close()
        offline_txt = docs_dir / "offline_recovery.txt"
        offline_txt.write_text("Created while consumer was offline.", encoding="utf-8")
        producer.publish_file_added(offline_txt)

        restarted_consumer = DocumentEventConsumer(
            config=cfg,
            embedder=embedder,
            vector_store=vector_store,
            version_store=version_store,
            state_store=state_store,
            ensure_topics=False,
        )
        res_rec = _consume_until_result(restarted_consumer)
        assert res_rec is not None and res_rec["status"] == "created"
        assert len(version_store.list_history("offline_recovery.txt")) == 1
        restarted_consumer.close()
        print("[PASS] 10. Consumer restart recovered unconsumed event cleanly")

        producer.close()
        print("\nALL 14 PHASE 5 STREAMING TESTS PASSED!")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    run_phase5_tests()

