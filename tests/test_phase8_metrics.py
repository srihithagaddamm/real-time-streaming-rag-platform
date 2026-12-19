from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

from src.streaming.metrics_store import StreamingMetricsStore


def test_metrics_idempotency_retries_and_empty_windows(tmp_path):
    store = StreamingMetricsStore(db_path=tmp_path / "metrics.db")

    # Empty window must return 0.0 safely without zero-division errors
    empty = store.get_window_stats(window_minutes=5)
    assert empty["total_events"] == 0
    assert empty["failure_rate"] == 0.0
    assert empty["duplicate_rate"] == 0.0
    assert empty["p95_processing_latency_ms"] == 0.0

    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    store.start_event(
        event_id="evt_1",
        event_type="DOCUMENT_ADDED",
        source_filename="a.csv",
        ingestion_source="kafka",
        event_timestamp=now - timedelta(seconds=10),
        processing_timestamp=now - timedelta(seconds=5),
        document_id="doc_1",
    )
    store.record_retry(
        event_id="evt_1",
        event_type="DOCUMENT_ADDED",
        source_filename="a.csv",
        ingestion_source="kafka",
        attempt_number=1,
        event_timestamp=now - timedelta(seconds=10),
        recorded_at=now - timedelta(seconds=3),
        error_summary="temporary lock",
    )
    res1 = store.record_event_outcome(
        event_id="evt_1",
        event_type="DOCUMENT_ADDED",
        source_filename="a.csv",
        ingestion_source="kafka",
        ingestion_status="success",
        event_timestamp=now - timedelta(seconds=10),
        processing_timestamp=now - timedelta(seconds=5),
        completion_timestamp=now,
        processing_duration_ms=120.0,
        retries=1,
        document_id="doc_1",
        version_id="doc_1_v1",
    )
    assert res1["canonical_updated"] is True

    # Replay the same event_id -> must NOT inflate successful_ingestion_count
    res_dup = store.record_event_outcome(
        event_id="evt_1",
        event_type="DOCUMENT_ADDED",
        source_filename="a.csv",
        ingestion_source="kafka",
        ingestion_status="success",
        event_timestamp=now - timedelta(seconds=10),
        processing_timestamp=now,
        completion_timestamp=now,
        processing_duration_ms=5.0,
        document_id="doc_1",
    )
    assert res_dup["canonical_updated"] is False
    assert res_dup["attempt_outcome"] == "duplicate_skipped"

    stats_5m = store.get_window_stats(window_minutes=5, reference_time=now)
    assert stats_5m["total_events"] == 1
    assert stats_5m["successful_ingestion_count"] == 1
    assert stats_5m["retry_count"] == 1
    assert stats_5m["duplicate_skip_count"] == 1
    assert stats_5m["avg_processing_latency_ms"] == 120.0


def test_event_time_vs_processing_time_and_windows(tmp_path):
    store = StreamingMetricsStore(db_path=tmp_path / "metrics_win.db")
    ref = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)

    # Late event: event_timestamp 2 hours ago, processed 2 minutes ago
    store.record_event_outcome(
        event_id="evt_late",
        event_type="DOCUMENT_MODIFIED",
        source_filename="b.csv",
        ingestion_source="kafka",
        ingestion_status="success",
        event_timestamp=ref - timedelta(hours=2),
        processing_timestamp=ref - timedelta(minutes=2),
        completion_timestamp=ref - timedelta(minutes=1),
        processing_duration_ms=250.0,
        is_late=True,
    )
    # Out-of-order skipped event processed 1 minute ago
    store.record_event_outcome(
        event_id="evt_ooo",
        event_type="DOCUMENT_MODIFIED",
        source_filename="b.csv",
        ingestion_source="kafka",
        ingestion_status="out_of_order_skipped",
        event_timestamp=ref - timedelta(hours=3),
        processing_timestamp=ref - timedelta(minutes=1),
        completion_timestamp=ref - timedelta(minutes=1),
        processing_duration_ms=15.0,
        is_late=True,
        is_out_of_order=True,
    )

    proc_5m = store.get_window_stats(window_minutes=5, reference_time=ref, time_axis="processing")
    evt_5m = store.get_window_stats(window_minutes=5, reference_time=ref, time_axis="event")
    assert proc_5m["total_events"] == 2
    assert proc_5m["late_event_count"] == 2
    assert proc_5m["out_of_order_count"] == 1
    assert evt_5m["total_events"] == 0

    tumbling = store.get_windowed_timeseries(
        window_type="tumbling",
        lookback_minutes=15,
        bucket_minutes=5,
        reference_time=ref,
    )
    sliding = store.get_windowed_timeseries(
        window_type="sliding",
        lookback_minutes=15,
        bucket_minutes=5,
        slide_minutes=3,
        reference_time=ref,
    )
    assert len(tumbling) == 3
    assert len(sliding) >= 4


def test_crash_recovery_and_concurrency(tmp_path):
    store = StreamingMetricsStore(db_path=tmp_path / "metrics_rec.db")
    # Active in-flight event started right now must NOT be marked failed by default stale threshold
    store.start_event(
        event_id="evt_active_inflight",
        event_type="DOCUMENT_ADDED",
        source_filename="active.csv",
        ingestion_source="kafka",
    )
    assert store.recover_incomplete_events(stale_after_seconds=300.0) == 0

    # Stale event from 10 minutes ago MUST be recovered as failed
    stale_time = datetime.now(timezone.utc) - timedelta(minutes=10)
    store.start_event(
        event_id="evt_crashed",
        event_type="DOCUMENT_ADDED",
        source_filename="crash.csv",
        ingestion_source="kafka",
        processing_timestamp=stale_time,
    )
    recovered = store.recover_incomplete_events(stale_after_seconds=300.0)
    assert recovered == 1
    events = {e["event_id"]: e for e in store.list_recent_events(limit=10)}
    assert events["evt_crashed"]["ingestion_status"] == "failed"
    assert events["evt_active_inflight"]["ingestion_status"] == "incomplete"

    def _worker(i: int):
        store.record_event_outcome(
            event_id=f"evt_conc_{i}",
            event_type="DOCUMENT_ADDED",
            source_filename=f"f_{i}.csv",
            ingestion_source="manual_upload",
            ingestion_status="success",
            processing_duration_ms=10.0 + i,
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_worker, range(20)))

    summary = store.get_summary()
    assert summary["lifetime"]["successful_ingestions"] == 20
