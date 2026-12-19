"""
Phase 10 — Centralized Persistent Data Lineage & Observability Store

SQLite-backed (`observability.db`) with:
  - WAL mode, threading.RLock, BEGIN IMMEDIATE transactions
  - Indexed metadata & bounded BFS graph traversal (cycle-safe)
  - Privacy sanitization (never stores API keys, raw document text, rows, or full prompts)
  - Permanent deletion redaction (preserves minimal non-content audit trail only)
  - Explicit worker leases with heartbeats & renewable TTLs (fixes Phase 8 stale timeout)
  - Real p50/p95/p99 latency percentiles with sample counts & insufficient-data guards
  - Configurable retention policy
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

_OBS_LOCKS_GUARD = threading.Lock()
_OBS_LOCKS: dict[str, threading.RLock] = {}

_SENSITIVE_KEY_PARTS = (
    "api_key",
    "secret",
    "password",
    "token",
    "authorization",
    "credential",
    "raw_text",
    "raw_content",
    "full_prompt",
    "prompt",
    "dataset_rows",
    "private_key",
)


def _get_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _OBS_LOCKS_GUARD:
        if resolved not in _OBS_LOCKS:
            _OBS_LOCKS[resolved] = threading.RLock()
        return _OBS_LOCKS[resolved]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(float(sorted_vals[0]), 2)
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return round(float(sorted_vals[lo]), 2)
    w = rank - lo
    return round(float(sorted_vals[lo] * (1.0 - w) + sorted_vals[hi] * w), 2)


def sanitize_metadata(data: Any, *, max_str_len: int = 240, max_items: int = 25) -> Any:
    """Recursively strip secrets, raw contents, prompts, and truncate long strings."""
    if data is None or isinstance(data, (bool, int, float)):
        return data
    if isinstance(data, str):
        return data[:max_str_len] + ("…" if len(data) > max_str_len else "")
    if isinstance(data, (list, tuple)):
        return [sanitize_metadata(item, max_str_len=max_str_len, max_items=max_items) for item in list(data)[:max_items]]
    if isinstance(data, dict):
        cleaned: dict[str, Any] = {}
        for idx, (k, v) in enumerate(data.items()):
            if idx >= max_items:
                break
            ks = str(k)
            kl = ks.lower()
            if any(part in kl for part in _SENSITIVE_KEY_PARTS):
                cleaned[ks] = "[REDACTED]"
            else:
                cleaned[ks] = sanitize_metadata(v, max_str_len=max_str_len, max_items=max_items)
        return cleaned
    return str(data)[:max_str_len]


def make_edge_id(source_node_id: str, target_node_id: str, relation_type: str) -> str:
    raw = f"{source_node_id}->{relation_type}->{target_node_id}"
    return f"edge_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


class ObservabilityStore:
    """Thread-safe and process-safe SQLite store for lineage, traces, perf, audit & leases."""

    def __init__(self, db_path: str | Path = "observability.db") -> None:
        self.db_path = str(db_path)
        self._lock = _get_lock(self.db_path)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS lineage_nodes (
                        node_id TEXT PRIMARY KEY,
                        node_type TEXT NOT NULL,
                        label TEXT NOT NULL,
                        document_id TEXT,
                        version_id TEXT,
                        dataset_id TEXT,
                        sheet_name TEXT,
                        granularity TEXT NOT NULL DEFAULT 'document',
                        status TEXT NOT NULL DEFAULT 'active',
                        metadata_json TEXT NOT NULL DEFAULT '{}',
                        created_at TEXT NOT NULL,
                        is_redacted INTEGER NOT NULL DEFAULT 0
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS lineage_edges (
                        edge_id TEXT PRIMARY KEY,
                        source_node_id TEXT NOT NULL,
                        target_node_id TEXT NOT NULL,
                        relation_type TEXT NOT NULL,
                        granularity TEXT NOT NULL DEFAULT 'document',
                        metadata_json TEXT NOT NULL DEFAULT '{}',
                        created_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS traces (
                        trace_id TEXT PRIMARY KEY,
                        correlation_id TEXT,
                        request_id TEXT,
                        event_id TEXT,
                        trace_type TEXT NOT NULL,
                        operation_name TEXT NOT NULL,
                        status TEXT NOT NULL,
                        start_time TEXT NOT NULL,
                        start_epoch REAL NOT NULL,
                        end_time TEXT,
                        wall_duration_ms REAL,
                        total_span_duration_ms REAL,
                        document_id TEXT,
                        version_id TEXT,
                        metadata_json TEXT NOT NULL DEFAULT '{}',
                        error_summary TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS spans (
                        span_id TEXT PRIMARY KEY,
                        trace_id TEXT NOT NULL,
                        parent_span_id TEXT,
                        operation_name TEXT NOT NULL,
                        service_name TEXT NOT NULL,
                        status TEXT NOT NULL,
                        start_time TEXT NOT NULL,
                        end_time TEXT,
                        duration_ms REAL,
                        retry_count INTEGER NOT NULL DEFAULT 0,
                        metadata_json TEXT NOT NULL DEFAULT '{}',
                        error_summary TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS api_perf_metrics (
                        metric_id TEXT PRIMARY KEY,
                        timestamp TEXT NOT NULL,
                        epoch REAL NOT NULL,
                        trace_id TEXT,
                        endpoint TEXT NOT NULL,
                        assistant_mode TEXT,
                        status TEXT NOT NULL,
                        total_ms REAL NOT NULL,
                        retrieval_ms REAL,
                        rerank_ms REAL,
                        sql_gen_ms REAL,
                        sql_exec_ms REAL,
                        llm_ms REAL,
                        timeout_hit INTEGER NOT NULL DEFAULT 0,
                        rate_limit_hit INTEGER NOT NULL DEFAULT 0,
                        retry_count INTEGER NOT NULL DEFAULT 0,
                        source_resolution_failed INTEGER NOT NULL DEFAULT 0,
                        answer_gen_failed INTEGER NOT NULL DEFAULT 0,
                        input_tokens INTEGER,
                        output_tokens INTEGER,
                        token_source TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS audit_events (
                        audit_id TEXT PRIMARY KEY,
                        timestamp TEXT NOT NULL,
                        epoch REAL NOT NULL,
                        event_type TEXT NOT NULL,
                        actor TEXT NOT NULL DEFAULT 'system',
                        document_id TEXT,
                        version_id TEXT,
                        target_label TEXT,
                        status TEXT NOT NULL,
                        details_json TEXT NOT NULL DEFAULT '{}'
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS operation_leases (
                        operation_id TEXT PRIMARY KEY,
                        operation_type TEXT NOT NULL,
                        document_id TEXT,
                        worker_id TEXT NOT NULL,
                        status TEXT NOT NULL,
                        started_at TEXT NOT NULL,
                        heartbeat_at TEXT NOT NULL,
                        lease_expires_at TEXT NOT NULL,
                        lease_expires_epoch REAL NOT NULL,
                        retry_count INTEGER NOT NULL DEFAULT 0,
                        max_retries INTEGER NOT NULL DEFAULT 3,
                        error_classification TEXT,
                        error_summary TEXT,
                        metadata_json TEXT NOT NULL DEFAULT '{}'
                    )
                    """
                )
                # Indexes for bounded fast queries
                conn.execute("CREATE INDEX IF NOT EXISTS idx_ln_doc ON lineage_nodes(document_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_ln_ver ON lineage_nodes(version_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_ln_ds ON lineage_nodes(dataset_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_le_src ON lineage_edges(source_node_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_le_tgt ON lineage_edges(target_node_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_tr_epoch ON traces(start_epoch)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_tr_type ON traces(trace_type)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_sp_trace ON spans(trace_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_perf_epoch ON api_perf_metrics(epoch)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_audit_epoch ON audit_events(epoch)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_audit_doc ON audit_events(document_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_lease_status ON operation_leases(status)")
                conn.commit()

    # ------------------------------------------------------------------
    # Lineage Graph
    # ------------------------------------------------------------------

    def upsert_node(
        self,
        *,
        node_id: str,
        node_type: str,
        label: str,
        document_id: str | None = None,
        version_id: str | None = None,
        dataset_id: str | None = None,
        sheet_name: str | None = None,
        granularity: str = "document",
        status: str = "active",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        safe_meta = sanitize_metadata(metadata or {})
        now_iso = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO lineage_nodes (
                        node_id, node_type, label, document_id, version_id, dataset_id,
                        sheet_name, granularity, status, metadata_json, created_at, is_redacted
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    ON CONFLICT(node_id) DO UPDATE SET
                        label = excluded.label,
                        status = excluded.status,
                        metadata_json = excluded.metadata_json,
                        granularity = excluded.granularity
                    """,
                    (
                        node_id,
                        node_type,
                        str(label)[:180],
                        document_id,
                        version_id,
                        dataset_id,
                        sheet_name,
                        granularity,
                        status,
                        json.dumps(safe_meta),
                        now_iso,
                    ),
                )
                conn.commit()
        return {"node_id": node_id, "node_type": node_type, "label": label}

    def add_edge(
        self,
        *,
        source_node_id: str,
        target_node_id: str,
        relation_type: str,
        granularity: str = "document",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        edge_id = make_edge_id(source_node_id, target_node_id, relation_type)
        safe_meta = sanitize_metadata(metadata or {})
        now_iso = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO lineage_edges (
                        edge_id, source_node_id, target_node_id, relation_type,
                        granularity, metadata_json, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        edge_id,
                        source_node_id,
                        target_node_id,
                        relation_type,
                        granularity,
                        json.dumps(safe_meta),
                        now_iso,
                    ),
                )
                conn.commit()
        return {"edge_id": edge_id, "source": source_node_id, "target": target_node_id, "relation_type": relation_type}

    def get_lineage_graph(
        self,
        *,
        root_node_id: str | None = None,
        document_id: str | None = None,
        version_id: str | None = None,
        dataset_id: str | None = None,
        trace_id: str | None = None,
        direction: str = "both",
        max_depth: int = 4,
        max_nodes: int = 80,
    ) -> dict[str, Any]:
        """Bounded, cycle-safe BFS lineage traversal."""
        seeds: list[str] = []
        if root_node_id:
            seeds.append(root_node_id)
        if trace_id:
            seeds.append(f"answer:{trace_id}")
        if version_id:
            seeds.append(f"ver:{version_id}")
        if dataset_id:
            seeds.append(f"ds:{dataset_id}")
        if document_id:
            seeds.append(f"doc:{document_id}")

        with self._connect() as conn:
            if not seeds:
                # Default recent overview graph (bounded)
                node_rows = conn.execute(
                    "SELECT * FROM lineage_nodes ORDER BY created_at DESC LIMIT ?",
                    (max_nodes,),
                ).fetchall()
                node_ids = {r["node_id"] for r in node_rows}
                if not node_ids:
                    return {"nodes": [], "edges": [], "truncated": False, "seeds": []}
                ph = ",".join("?" for _ in node_ids)
                edge_rows = conn.execute(
                    f"SELECT * FROM lineage_edges WHERE source_node_id IN ({ph}) AND target_node_id IN ({ph})",
                    [*node_ids, *node_ids],
                ).fetchall()
                return {
                    "nodes": [self._node_row_to_dict(r) for r in node_rows],
                    "edges": [self._edge_row_to_dict(r) for r in edge_rows],
                    "truncated": len(node_rows) >= max_nodes,
                    "seeds": [],
                }

            visited: set[str] = set()
            queue: deque[tuple[str, int]] = deque()
            for s in seeds:
                if s not in visited:
                    visited.add(s)
                    queue.append((s, 0))

            edges_seen: dict[str, dict[str, Any]] = {}
            truncated = False

            while queue:
                curr, depth = queue.popleft()
                if depth >= max_depth:
                    continue
                if direction in {"both", "forward"}:
                    for er in conn.execute(
                        "SELECT * FROM lineage_edges WHERE source_node_id = ?",
                        (curr,),
                    ).fetchall():
                        edges_seen[er["edge_id"]] = self._edge_row_to_dict(er)
                        nxt = er["target_node_id"]
                        if nxt not in visited:
                            if len(visited) >= max_nodes:
                                truncated = True
                                continue
                            visited.add(nxt)
                            queue.append((nxt, depth + 1))
                if direction in {"both", "backward"}:
                    for er in conn.execute(
                        "SELECT * FROM lineage_edges WHERE target_node_id = ?",
                        (curr,),
                    ).fetchall():
                        edges_seen[er["edge_id"]] = self._edge_row_to_dict(er)
                        prv = er["source_node_id"]
                        if prv not in visited:
                            if len(visited) >= max_nodes:
                                truncated = True
                                continue
                            visited.add(prv)
                            queue.append((prv, depth + 1))

            ph = ",".join("?" for _ in visited)
            node_rows = conn.execute(
                f"SELECT * FROM lineage_nodes WHERE node_id IN ({ph})",
                list(visited),
            ).fetchall()
            valid_ids = {r["node_id"] for r in node_rows}
            filtered_edges = [
                e for e in edges_seen.values()
                if e["source_node_id"] in valid_ids and e["target_node_id"] in valid_ids
            ]

            return {
                "nodes": [self._node_row_to_dict(r) for r in node_rows],
                "edges": filtered_edges,
                "truncated": truncated,
                "seeds": seeds,
            }

    def redact_document_lineage(self, document_id: str) -> int:
        """
        Remove sensitive metadata/details from lineage nodes for permanently deleted
        sources while preserving minimal non-content audit identity.
        """
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE lineage_nodes
                    SET label = '[PERMANENTLY DELETED]',
                        sheet_name = NULL,
                        status = 'deleted',
                        metadata_json = '{}',
                        is_redacted = 1
                    WHERE document_id = ?
                    """,
                    (document_id,),
                )
                conn.commit()
                return cur.rowcount

    def _node_row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "node_id": row["node_id"],
            "node_type": row["node_type"],
            "label": row["label"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "dataset_id": row["dataset_id"],
            "sheet_name": row["sheet_name"],
            "granularity": row["granularity"],
            "status": row["status"],
            "metadata": json.loads(row["metadata_json"] or "{}"),
            "created_at": row["created_at"],
            "is_redacted": bool(row["is_redacted"]),
        }

    def _edge_row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "edge_id": row["edge_id"],
            "source_node_id": row["source_node_id"],
            "target_node_id": row["target_node_id"],
            "relation_type": row["relation_type"],
            "granularity": row["granularity"],
            "metadata": json.loads(row["metadata_json"] or "{}"),
            "created_at": row["created_at"],
        }

    # ------------------------------------------------------------------
    # Distributed-Style Traces & Spans
    # ------------------------------------------------------------------

    def save_trace(
        self,
        *,
        trace_id: str,
        trace_type: str,
        operation_name: str,
        status: str,
        start_time: str,
        end_time: str | None = None,
        wall_duration_ms: float | None = None,
        total_span_duration_ms: float | None = None,
        correlation_id: str | None = None,
        request_id: str | None = None,
        event_id: str | None = None,
        document_id: str | None = None,
        version_id: str | None = None,
        metadata: dict[str, Any] | None = None,
        error_summary: str | None = None,
        spans: list[dict[str, Any]] | None = None,
    ) -> None:
        start_epoch = datetime.fromisoformat(start_time.replace("Z", "+00:00")).timestamp()
        safe_meta = sanitize_metadata(metadata or {})
        safe_err = (error_summary or "")[:300] or None
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO traces (
                        trace_id, correlation_id, request_id, event_id, trace_type,
                        operation_name, status, start_time, start_epoch, end_time,
                        wall_duration_ms, total_span_duration_ms, document_id,
                        version_id, metadata_json, error_summary
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        trace_id,
                        correlation_id,
                        request_id,
                        event_id,
                        trace_type,
                        operation_name,
                        status,
                        start_time,
                        start_epoch,
                        end_time,
                        round(wall_duration_ms, 2) if wall_duration_ms is not None else None,
                        round(total_span_duration_ms, 2) if total_span_duration_ms is not None else None,
                        document_id,
                        version_id,
                        json.dumps(safe_meta),
                        safe_err,
                    ),
                )
                for sp in (spans or []):
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO spans (
                            span_id, trace_id, parent_span_id, operation_name,
                            service_name, status, start_time, end_time, duration_ms,
                            retry_count, metadata_json, error_summary
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            sp["span_id"],
                            trace_id,
                            sp.get("parent_span_id"),
                            sp["operation_name"],
                            sp.get("service_name", "api"),
                            sp.get("status", "ok"),
                            sp["start_time"],
                            sp.get("end_time"),
                            round(float(sp["duration_ms"]), 2) if sp.get("duration_ms") is not None else None,
                            int(sp.get("retry_count", 0)),
                            json.dumps(sanitize_metadata(sp.get("metadata") or {})),
                            (sp.get("error_summary") or "")[:300] or None,
                        ),
                    )
                conn.commit()

    def list_traces(
        self,
        *,
        trace_type: str | None = None,
        status: str | None = None,
        document_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if trace_type:
            clauses.append("trace_type = ?")
            params.append(trace_type)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if document_id:
            clauses.append("document_id = ?")
            params.append(document_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM traces {where} ORDER BY start_epoch DESC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
        return [self._trace_row_to_dict(r) for r in rows]

    def get_trace_detail(self, trace_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            tr = conn.execute("SELECT * FROM traces WHERE trace_id = ?", (trace_id,)).fetchone()
            if tr is None:
                return None
            sp_rows = conn.execute(
                "SELECT * FROM spans WHERE trace_id = ? ORDER BY start_time ASC",
                (trace_id,),
            ).fetchall()
        data = self._trace_row_to_dict(tr)
        data["spans"] = [
            {
                "span_id": r["span_id"],
                "trace_id": r["trace_id"],
                "parent_span_id": r["parent_span_id"],
                "operation_name": r["operation_name"],
                "service_name": r["service_name"],
                "status": r["status"],
                "start_time": r["start_time"],
                "end_time": r["end_time"],
                "duration_ms": r["duration_ms"],
                "retry_count": r["retry_count"],
                "metadata": json.loads(r["metadata_json"] or "{}"),
                "error_summary": r["error_summary"],
            }
            for r in sp_rows
        ]
        return data

    def _trace_row_to_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "trace_id": row["trace_id"],
            "correlation_id": row["correlation_id"],
            "request_id": row["request_id"],
            "event_id": row["event_id"],
            "trace_type": row["trace_type"],
            "operation_name": row["operation_name"],
            "status": row["status"],
            "start_time": row["start_time"],
            "end_time": row["end_time"],
            "wall_duration_ms": row["wall_duration_ms"],
            "total_span_duration_ms": row["total_span_duration_ms"],
            "document_id": row["document_id"],
            "version_id": row["version_id"],
            "metadata": json.loads(row["metadata_json"] or "{}"),
            "error_summary": row["error_summary"],
        }

    # ------------------------------------------------------------------
    # API / AI Performance Metrics (real p50/p95/p99)
    # ------------------------------------------------------------------

    def record_api_perf(
        self,
        *,
        endpoint: str,
        status: str,
        total_ms: float,
        trace_id: str | None = None,
        assistant_mode: str | None = None,
        retrieval_ms: float | None = None,
        rerank_ms: float | None = None,
        sql_gen_ms: float | None = None,
        sql_exec_ms: float | None = None,
        llm_ms: float | None = None,
        timeout_hit: bool = False,
        rate_limit_hit: bool = False,
        retry_count: int = 0,
        source_resolution_failed: bool = False,
        answer_gen_failed: bool = False,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        token_source: str | None = None,
    ) -> None:
        now = utc_now()
        mid = f"pm_{uuid.uuid4().hex[:16]}"
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO api_perf_metrics (
                        metric_id, timestamp, epoch, trace_id, endpoint, assistant_mode,
                        status, total_ms, retrieval_ms, rerank_ms, sql_gen_ms, sql_exec_ms,
                        llm_ms, timeout_hit, rate_limit_hit, retry_count,
                        source_resolution_failed, answer_gen_failed,
                        input_tokens, output_tokens, token_source
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mid,
                        now.isoformat(),
                        now.timestamp(),
                        trace_id,
                        endpoint,
                        assistant_mode,
                        status,
                        round(float(total_ms), 2),
                        round(float(retrieval_ms), 2) if retrieval_ms is not None else None,
                        round(float(rerank_ms), 2) if rerank_ms is not None else None,
                        round(float(sql_gen_ms), 2) if sql_gen_ms is not None else None,
                        round(float(sql_exec_ms), 2) if sql_exec_ms is not None else None,
                        round(float(llm_ms), 2) if llm_ms is not None else None,
                        1 if timeout_hit else 0,
                        1 if rate_limit_hit else 0,
                        int(retry_count),
                        1 if source_resolution_failed else 0,
                        1 if answer_gen_failed else 0,
                        input_tokens,
                        output_tokens,
                        token_source,
                    ),
                )
                conn.commit()

    def get_performance_summary(self, *, window_minutes: int = 60, min_samples_for_percentiles: int = 3) -> dict[str, Any]:
        cutoff = utc_now().timestamp() - (window_minutes * 60)
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM api_perf_metrics WHERE epoch >= ? ORDER BY epoch ASC",
                (cutoff,),
            ).fetchall()

        total = len(rows)
        ok_count = sum(1 for r in rows if r["status"] == "ok")
        fail_count = total - ok_count
        latencies = sorted(float(r["total_ms"]) for r in rows)
        insufficient = total < min_samples_for_percentiles

        def _stage_stats(col: str) -> dict[str, Any]:
            vals = sorted(float(r[col]) for r in rows if r[col] is not None)
            if not vals:
                return {"sample_count": 0, "insufficient_data": True, "p50_ms": None, "p95_ms": None, "p99_ms": None}
            return {
                "sample_count": len(vals),
                "insufficient_data": len(vals) < min_samples_for_percentiles,
                "p50_ms": _percentile(vals, 50),
                "p95_ms": _percentile(vals, 95),
                "p99_ms": _percentile(vals, 99),
            }

        token_rows = [r for r in rows if r["input_tokens"] is not None or r["output_tokens"] is not None]
        return {
            "window_minutes": window_minutes,
            "request_volume": total,
            "successful_requests": ok_count,
            "failed_requests": fail_count,
            "insufficient_data": insufficient,
            "latency_ms": {
                "sample_count": total,
                "p50": _percentile(latencies, 50),
                "p95": _percentile(latencies, 95),
                "p99": _percentile(latencies, 99),
                "avg": round(sum(latencies) / total, 2) if total else None,
            },
            "stages": {
                "retrieval": _stage_stats("retrieval_ms"),
                "rerank": _stage_stats("rerank_ms"),
                "sql_generation": _stage_stats("sql_gen_ms"),
                "sql_execution": _stage_stats("sql_exec_ms"),
                "gemini_llm": _stage_stats("llm_ms"),
            },
            "counts": {
                "timeouts": sum(int(r["timeout_hit"]) for r in rows),
                "rate_limits": sum(int(r["rate_limit_hit"]) for r in rows),
                "retries": sum(int(r["retry_count"]) for r in rows),
                "source_resolution_failures": sum(int(r["source_resolution_failed"]) for r in rows),
                "answer_generation_failures": sum(int(r["answer_gen_failed"]) for r in rows),
            },
            "token_usage": {
                "measured_requests": len(token_rows),
                "input_tokens": sum(int(r["input_tokens"] or 0) for r in token_rows) if token_rows else None,
                "output_tokens": sum(int(r["output_tokens"] or 0) for r in token_rows) if token_rows else None,
                "note": "Measured from provider metadata only; no estimated costs fabricated." if token_rows else "No provider token metadata recorded in this window.",
            },
        }

    # ------------------------------------------------------------------
    # Audit Trail
    # ------------------------------------------------------------------

    def record_audit_event(
        self,
        *,
        event_type: str,
        status: str = "ok",
        actor: str = "system",
        document_id: str | None = None,
        version_id: str | None = None,
        target_label: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> str:
        now = utc_now()
        aid = f"aud_{uuid.uuid4().hex[:16]}"
        safe_details = sanitize_metadata(details or {})
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, timestamp, epoch, event_type, actor,
                        document_id, version_id, target_label, status, details_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        aid,
                        now.isoformat(),
                        now.timestamp(),
                        event_type,
                        actor,
                        document_id,
                        version_id,
                        (target_label or "")[:180] or None,
                        status,
                        json.dumps(safe_details),
                    ),
                )
                conn.commit()
        return aid

    def list_audit_events(
        self,
        *,
        event_type: str | None = None,
        document_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type)
        if document_id:
            clauses.append("document_id = ?")
            params.append(document_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM audit_events {where} ORDER BY epoch DESC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
        return [
            {
                "audit_id": r["audit_id"],
                "timestamp": r["timestamp"],
                "event_type": r["event_type"],
                "actor": r["actor"],
                "document_id": r["document_id"],
                "version_id": r["version_id"],
                "target_label": r["target_label"],
                "status": r["status"],
                "details": json.loads(r["details_json"] or "{}"),
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Lease-Based Failure Detection & Safe Recovery (Fixes Phase 8)
    # ------------------------------------------------------------------

    def claim_lease(
        self,
        *,
        operation_id: str,
        operation_type: str,
        worker_id: str,
        lease_seconds: float = 60.0,
        document_id: str | None = None,
        max_retries: int = 3,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        """Atomically claim an operation lease; prevents concurrent double-claiming."""
        now = utc_now()
        exp = now + timedelta(seconds=max(5.0, float(lease_seconds)))
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT status, worker_id, lease_expires_epoch FROM operation_leases WHERE operation_id = ?",
                    (operation_id,),
                ).fetchone()
                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO operation_leases (
                            operation_id, operation_type, document_id, worker_id, status,
                            started_at, heartbeat_at, lease_expires_at, lease_expires_epoch,
                            retry_count, max_retries, metadata_json
                        )
                        VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, 0, ?, ?)
                        """,
                        (
                            operation_id,
                            operation_type,
                            document_id,
                            worker_id,
                            now.isoformat(),
                            now.isoformat(),
                            exp.isoformat(),
                            exp.timestamp(),
                            int(max_retries),
                            json.dumps(sanitize_metadata(metadata or {})),
                        ),
                    )
                    conn.commit()
                    return True
                # Already completed or actively held by a live lease
                if existing["status"] == "completed":
                    return False
                if existing["status"] == "active" and float(existing["lease_expires_epoch"]) > now.timestamp():
                    return existing["worker_id"] == worker_id
                # Expired or recoverable failure: reclaim atomically
                conn.execute(
                    """
                    UPDATE operation_leases
                    SET worker_id = ?, status = 'active', heartbeat_at = ?,
                        lease_expires_at = ?, lease_expires_epoch = ?,
                        retry_count = retry_count + 1
                    WHERE operation_id = ?
                    """,
                    (worker_id, now.isoformat(), exp.isoformat(), exp.timestamp(), operation_id),
                )
                conn.commit()
                return True

    def heartbeat_lease(self, operation_id: str, worker_id: str, lease_seconds: float = 60.0) -> bool:
        """Renew an active operation's lease so long-running valid work is NEVER timed out."""
        now = utc_now()
        exp = now + timedelta(seconds=max(5.0, float(lease_seconds)))
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE operation_leases
                    SET heartbeat_at = ?, lease_expires_at = ?, lease_expires_epoch = ?
                    WHERE operation_id = ? AND worker_id = ? AND status = 'active'
                    """,
                    (now.isoformat(), exp.isoformat(), exp.timestamp(), operation_id, worker_id),
                )
                conn.commit()
                return cur.rowcount == 1

    def complete_lease(self, operation_id: str, worker_id: str) -> bool:
        now_iso = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE operation_leases
                    SET status = 'completed', heartbeat_at = ?, error_classification = NULL, error_summary = NULL
                    WHERE operation_id = ? AND worker_id = ?
                    """,
                    (now_iso, operation_id, worker_id),
                )
                conn.commit()
                return cur.rowcount == 1

    def fail_lease(
        self,
        operation_id: str,
        worker_id: str,
        *,
        error_classification: str = "transient_error",
        error_summary: str = "",
    ) -> bool:
        now_iso = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE operation_leases
                    SET status = 'failed', heartbeat_at = ?,
                        error_classification = ?, error_summary = ?
                    WHERE operation_id = ? AND worker_id = ?
                    """,
                    (now_iso, error_classification, error_summary[:300], operation_id, worker_id),
                )
                conn.commit()
                return cur.rowcount == 1

    def recover_expired_leases(self) -> int:
        """
        Mark ONLY operations whose renewable lease has expired as `abandoned`.
        Long-running valid operations that keep sending heartbeats remain `active`.
        """
        now_ts = utc_now().timestamp()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    """
                    UPDATE operation_leases
                    SET status = 'abandoned',
                        error_classification = COALESCE(error_classification, 'lease_expired'),
                        error_summary = COALESCE(error_summary, 'Worker heartbeat lease expired; safe to retry.')
                    WHERE status = 'active' AND lease_expires_epoch < ?
                    """,
                    (now_ts,),
                )
                conn.commit()
                return cur.rowcount

    def list_recoverable_operations(self, *, status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        self.recover_expired_leases()
        clauses = ["status IN ('failed', 'abandoned', 'active')"] if not status else ["status = ?"]
        params: list[Any] = [] if not status else [status]
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM operation_leases WHERE {' AND '.join(clauses)} ORDER BY heartbeat_at DESC LIMIT ?",
                params,
            ).fetchall()
        return [
            {
                "operation_id": r["operation_id"],
                "operation_type": r["operation_type"],
                "document_id": r["document_id"],
                "worker_id": r["worker_id"],
                "status": r["status"],
                "started_at": r["started_at"],
                "heartbeat_at": r["heartbeat_at"],
                "lease_expires_at": r["lease_expires_at"],
                "retry_count": r["retry_count"],
                "max_retries": r["max_retries"],
                "error_classification": r["error_classification"],
                "error_summary": r["error_summary"],
                "metadata": json.loads(r["metadata_json"] or "{}"),
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Retention Policy
    # ------------------------------------------------------------------

    def apply_retention_policy(self, *, retention_days: int = 30) -> dict[str, int]:
        cutoff = utc_now().timestamp() - (max(1, int(retention_days)) * 86400)
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                t_del = conn.execute("DELETE FROM traces WHERE start_epoch < ?", (cutoff,)).rowcount
                conn.execute("DELETE FROM spans WHERE trace_id NOT IN (SELECT trace_id FROM traces)")
                p_del = conn.execute("DELETE FROM api_perf_metrics WHERE epoch < ?", (cutoff,)).rowcount
                a_del = conn.execute("DELETE FROM audit_events WHERE epoch < ?", (cutoff,)).rowcount
                conn.commit()
        return {"traces_pruned": t_del, "perf_metrics_pruned": p_del, "audit_events_pruned": a_del}
