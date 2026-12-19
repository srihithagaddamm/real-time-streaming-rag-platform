"""
Phase 10 Automated Verification Suite — Data Lineage & Observability

Run with:
    PYTHONPATH=. .venv/bin/python -m pytest tests/test_phase10_observability.py -v
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from api.dependencies import RAGServices, get_rag_services
from api.main import app
from src.observability import (
    ObservabilityStore,
    TraceRecorder,
    inspect_kafka_observability,
    sanitize_metadata,
)


def test_lineage_graph_traversal_and_redaction(tmp_path: Path):
    obs = ObservabilityStore(tmp_path / "obs.db")

    obs.upsert_node(node_id="doc:d1", node_type="source_document", label="report.pdf", document_id="d1", granularity="document")
    obs.upsert_node(node_id="ver:d1_v1", node_type="document_version", label="report.pdf v1", document_id="d1", version_id="d1_v1", granularity="version")
    obs.upsert_node(node_id="chunks:d1_v1", node_type="vector_chunk_group", label="chunks (4)", document_id="d1", version_id="d1_v1", granularity="chunk_group")
    obs.upsert_node(node_id="answer:t1", node_type="query_answer", label="answer", granularity="document")

    obs.add_edge(source_node_id="doc:d1", target_node_id="ver:d1_v1", relation_type="HAS_VERSION", granularity="version")
    obs.add_edge(source_node_id="ver:d1_v1", target_node_id="chunks:d1_v1", relation_type="PRODUCED_CHUNKS", granularity="chunk_group")
    obs.add_edge(source_node_id="ver:d1_v1", target_node_id="answer:t1", relation_type="CITED_BY", granularity="page")
    # Introduce a cycle to verify BFS cycle safety
    obs.add_edge(source_node_id="answer:t1", target_node_id="doc:d1", relation_type="CYCLE_TEST")

    fwd = obs.get_lineage_graph(document_id="d1", direction="forward", max_depth=3)
    node_ids = {n["node_id"] for n in fwd["nodes"]}
    assert {"doc:d1", "ver:d1_v1", "chunks:d1_v1", "answer:t1"} <= node_ids

    bwd = obs.get_lineage_graph(trace_id="t1", direction="backward", max_depth=2)
    bwd_ids = {n["node_id"] for n in bwd["nodes"]}
    assert "ver:d1_v1" in bwd_ids
    assert "doc:d1" in bwd_ids

    # Permanent delete redaction removes metadata & label while preserving minimal audit node
    redacted_count = obs.redact_document_lineage("d1")
    assert redacted_count == 3
    after = obs.get_lineage_graph(document_id="d1", direction="forward", max_depth=1)
    doc_node = next(n for n in after["nodes"] if n["node_id"] == "doc:d1")
    assert doc_node["is_redacted"] is True
    assert doc_node["label"] == "[PERMANENTLY DELETED]"
    assert doc_node["metadata"] == {}


def test_trace_spans_monotonic_durations_and_non_fatal_failure(tmp_path: Path):
    obs = ObservabilityStore(tmp_path / "obs.db")
    trc = TraceRecorder(obs, trace_type="query", operation_name="POST /query")

    with trc.span("retrieval", service_name="retriever"):
        time.sleep(0.01)
        with trc.span("rerank", service_name="reranker"):
            time.sleep(0.005)
    trc.finish(status="ok")

    detail = obs.get_trace_detail(trc.trace_id)
    assert detail is not None
    assert detail["status"] == "ok"
    assert len(detail["spans"]) == 2
    assert detail["wall_duration_ms"] >= 0
    parent = next(s for s in detail["spans"] if s["operation_name"] == "retrieval")
    child = next(s for s in detail["spans"] if s["operation_name"] == "rerank")
    assert child["parent_span_id"] == parent["span_id"]

    # Non-fatal when store raises
    class _BrokenStore:
        def save_trace(self, **kwargs):
            raise RuntimeError("disk full")

    bad_trc = TraceRecorder(_BrokenStore(), trace_type="query", operation_name="broken")
    bad_trc.finish(status="ok")
    assert bad_trc.degraded is True


def test_privacy_sanitization_and_perf_percentiles(tmp_path: Path):
    safe = sanitize_metadata({
        "api_key": "sk-secret-123",
        "full_prompt": "sensitive prompt",
        "dataset_rows": [{"salary": 999}],
        "nested": {"password": "pw", "safe_field": "ok"},
    })
    assert safe["api_key"] == "[REDACTED]"
    assert safe["full_prompt"] == "[REDACTED]"
    assert safe["dataset_rows"] == "[REDACTED]"
    assert safe["nested"]["password"] == "[REDACTED]"
    assert safe["nested"]["safe_field"] == "ok"

    obs = ObservabilityStore(tmp_path / "obs.db")
    # Fewer than 3 samples => insufficient_data is True
    obs.record_api_perf(endpoint="POST /query", status="ok", total_ms=100.0)
    obs.record_api_perf(endpoint="POST /query", status="ok", total_ms=200.0)
    s_low = obs.get_performance_summary(window_minutes=60)
    assert s_low["insufficient_data"] is True
    assert s_low["request_volume"] == 2

    # Add 3rd sample => sufficient data with real p50/p95/p99
    obs.record_api_perf(endpoint="POST /query", status="ok", total_ms=500.0, retrieval_ms=40.0)
    s_ok = obs.get_performance_summary(window_minutes=60)
    assert s_ok["insufficient_data"] is False
    assert s_ok["latency_ms"]["p50"] == 200.0
    assert s_ok["latency_ms"]["p95"] == 470.0
    assert s_ok["token_usage"]["input_tokens"] is None


def test_worker_leases_heartbeats_and_expired_recovery(tmp_path: Path):
    obs = ObservabilityStore(tmp_path / "obs.db")

    # Worker A claims op1; Worker B cannot steal active lease
    assert obs.claim_lease(operation_id="op1", operation_type="ingest", worker_id="wA", lease_seconds=30) is True
    assert obs.claim_lease(operation_id="op1", operation_type="ingest", worker_id="wB", lease_seconds=30) is False

    # Long-running valid op renewing heartbeat remains active (NOT marked failed!)
    assert obs.heartbeat_lease("op1", "wA", lease_seconds=60) is True
    assert obs.recover_expired_leases() == 0

    # Simulate an abandoned expired lease
    past = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
    past_ts = (datetime.now(timezone.utc) - timedelta(seconds=120)).timestamp()
    with obs._connect() as conn:
        conn.execute(
            "INSERT INTO operation_leases (operation_id, operation_type, worker_id, status, started_at, heartbeat_at, lease_expires_at, lease_expires_epoch, retry_count, max_retries, metadata_json) "
            "VALUES ('op_stale', 'ingest', 'dead_worker', 'active', ?, ?, ?, ?, 0, 3, '{}')",
            (past, past, past, past_ts),
        )
        conn.commit()

    recovered = obs.recover_expired_leases()
    assert recovered == 1
    # Reclaim abandoned op safely
    assert obs.claim_lease(operation_id="op_stale", operation_type="ingest", worker_id="wC", lease_seconds=30) is True
    assert obs.complete_lease("op_stale", "wC") is True
    # Completed op cannot be double-claimed
    assert obs.claim_lease(operation_id="op_stale", operation_type="ingest", worker_id="wD", lease_seconds=30) is False


def test_disconnected_kafka_reports_honest_status():
    res = inspect_kafka_observability(bootstrap_servers="127.0.0.1:19999", timeout_seconds=1.0)
    assert res["broker_status"] in {"disconnected", "unavailable"}
    assert res["aggregate_lag"] is None
    assert res["dlq_message_count"] is None


def test_observability_api_endpoints_and_retention(tmp_path: Path):
    obs = ObservabilityStore(tmp_path / "obs.db")
    obs.record_audit_event(event_type="document_uploaded", status="ok", document_id="doc_x", target_label="x.pdf")

    services = RAGServices.__new__(RAGServices)
    services.obs_store = obs
    services.kafka_config = SimpleNamespace(
        bootstrap_servers="127.0.0.1:19999",
        events_topic="document-events",
        dlq_topic="document-events-dlq",
        consumer_group_id="rag-test-group",
    )

    app.dependency_overrides[get_rag_services] = lambda: services
    try:
        client = TestClient(app)
        assert client.get("/observability/health").status_code == 200
        assert client.get("/observability/lineage").status_code == 200
        assert client.get("/observability/traces").status_code == 200
        assert client.get("/observability/performance").status_code == 200
        aud = client.get("/observability/audit").json()
        assert aud["total_events"] == 1
        assert aud["events"][0]["event_type"] == "document_uploaded"
        assert client.get("/observability/operations").status_code == 200
        assert client.post("/observability/operations/recover").json()["recovered_abandoned"] == 0
    finally:
        app.dependency_overrides.clear()

    # Retention policy prunes only records older than retention_days
    pruned = obs.apply_retention_policy(retention_days=30)
    assert pruned["audit_events_pruned"] == 0
