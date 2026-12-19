"""
Phase 11 — Persistent Evaluation Store (SQLite `evaluation.db`)

WAL mode, threading.RLock, BEGIN IMMEDIATE transactions, indexed metadata,
privacy sanitization, benchmark CRUD/import/export, durable evaluation runs,
per-case results, and reproducible run-to-run regression comparisons.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.observability.store import sanitize_metadata

_EVAL_LOCKS_GUARD = threading.Lock()
_EVAL_LOCKS: dict[str, threading.RLock] = {}

VALID_ASSISTANT_MODES = {"document", "learning", "compare", "historical", "data_analysis"}


def _get_lock(db_path: str) -> threading.RLock:
    resolved = str(Path(db_path).resolve())
    with _EVAL_LOCKS_GUARD:
        if resolved not in _EVAL_LOCKS:
            _EVAL_LOCKS[resolved] = threading.RLock()
        return _EVAL_LOCKS[resolved]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_benchmark_case(case: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a benchmark case definition before storage/import."""
    question = str(case.get("question") or "").strip()
    if not question:
        raise ValueError("Benchmark case 'question' cannot be empty.")
    mode = str(case.get("assistant_mode") or "document").strip().lower()
    if mode not in VALID_ASSISTANT_MODES:
        raise ValueError(f"Unsupported assistant_mode '{mode}'. Expected one of {sorted(VALID_ASSISTANT_MODES)}.")
    category = str(case.get("category") or "general").strip().lower()
    return {
        "case_id": str(case.get("case_id") or f"bm_{uuid.uuid4().hex[:12]}").strip(),
        "category": category,
        "question": question,
        "assistant_mode": mode,
        "time_mode": str(case.get("time_mode") or ("all" if mode == "compare" else "current")),
        "as_of_date": case.get("as_of_date"),
        "document_name": case.get("document_name"),
        "expected_facts": list(case.get("expected_facts") or []),
        "forbidden_facts": list(case.get("forbidden_facts") or []),
        "expected_numbers": list(case.get("expected_numbers") or []),
        "number_tolerance": float(case.get("number_tolerance") if case.get("number_tolerance") is not None else 0.01),
        "expected_document_names": case.get("expected_document_names"),
        "expected_versions": case.get("expected_versions"),
        "expected_relevant_ids": list(case.get("expected_relevant_ids") or []),
        "expect_abstention": bool(case.get("expect_abstention", False)),
        "enabled": bool(case.get("enabled", True)),
        "notes": str(case.get("notes") or "")[:400],
    }


class EvaluationStore:
    """Thread-safe and process-safe SQLite store for benchmarks, runs, results & regressions."""

    def __init__(self, db_path: str | Path = "evaluation.db") -> None:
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
                    CREATE TABLE IF NOT EXISTS benchmark_cases (
                        case_id TEXT PRIMARY KEY,
                        category TEXT NOT NULL,
                        question TEXT NOT NULL,
                        assistant_mode TEXT NOT NULL,
                        time_mode TEXT NOT NULL DEFAULT 'current',
                        as_of_date TEXT,
                        document_name TEXT,
                        spec_json TEXT NOT NULL,
                        enabled INTEGER NOT NULL DEFAULT 1,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS evaluation_runs (
                        run_id TEXT PRIMARY KEY,
                        label TEXT,
                        benchmark_set_version TEXT NOT NULL DEFAULT 'v1',
                        model_name TEXT,
                        status TEXT NOT NULL,
                        total_cases INTEGER NOT NULL DEFAULT 0,
                        completed_cases INTEGER NOT NULL DEFAULT 0,
                        started_at TEXT NOT NULL,
                        completed_at TEXT,
                        duration_ms REAL,
                        config_json TEXT NOT NULL DEFAULT '{}',
                        summary_json TEXT NOT NULL DEFAULT '{}',
                        error_summary TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS evaluation_results (
                        result_id TEXT PRIMARY KEY,
                        run_id TEXT NOT NULL,
                        case_id TEXT NOT NULL,
                        category TEXT NOT NULL,
                        status TEXT NOT NULL,
                        score REAL,
                        evaluation_method TEXT NOT NULL DEFAULT 'deterministic',
                        duration_ms REAL,
                        trace_id TEXT,
                        details_json TEXT NOT NULL DEFAULT '{}',
                        recorded_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute("CREATE INDEX IF NOT EXISTS idx_bm_cat ON benchmark_cases(category)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_er_run ON evaluation_results(run_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_er_case ON evaluation_results(case_id)")
                conn.execute("CREATE INDEX IF NOT EXISTS idx_runs_started ON evaluation_runs(started_at)")
                conn.commit()

    # ------------------------------------------------------------------
    # Benchmark Cases CRUD + Import / Export
    # ------------------------------------------------------------------

    def upsert_case(self, raw_case: dict[str, Any]) -> dict[str, Any]:
        spec = validate_benchmark_case(raw_case)
        now = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO benchmark_cases (
                        case_id, category, question, assistant_mode, time_mode,
                        as_of_date, document_name, spec_json, enabled, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(case_id) DO UPDATE SET
                        category = excluded.category,
                        question = excluded.question,
                        assistant_mode = excluded.assistant_mode,
                        time_mode = excluded.time_mode,
                        as_of_date = excluded.as_of_date,
                        document_name = excluded.document_name,
                        spec_json = excluded.spec_json,
                        enabled = excluded.enabled,
                        updated_at = excluded.updated_at
                    """,
                    (
                        spec["case_id"],
                        spec["category"],
                        spec["question"],
                        spec["assistant_mode"],
                        spec["time_mode"],
                        spec["as_of_date"],
                        spec["document_name"],
                        json.dumps(spec),
                        1 if spec["enabled"] else 0,
                        now,
                        now,
                    ),
                )
                conn.commit()
        return spec

    def list_cases(
        self,
        *,
        category: str | None = None,
        assistant_mode: str | None = None,
        enabled_only: bool = False,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if category:
            clauses.append("category = ?")
            params.append(category.lower())
        if assistant_mode:
            clauses.append("assistant_mode = ?")
            params.append(assistant_mode.lower())
        if enabled_only:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM benchmark_cases {where} ORDER BY category ASC, case_id ASC LIMIT ?",
                params,
            ).fetchall()
        out = []
        for r in rows:
            spec = json.loads(r["spec_json"])
            spec["enabled"] = bool(r["enabled"])
            spec["created_at"] = r["created_at"]
            spec["updated_at"] = r["updated_at"]
            out.append(spec)
        return out

    def get_case(self, case_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            r = conn.execute("SELECT * FROM benchmark_cases WHERE case_id = ?", (case_id,)).fetchone()
        if r is None:
            return None
        spec = json.loads(r["spec_json"])
        spec["enabled"] = bool(r["enabled"])
        return spec

    def set_case_enabled(self, case_id: str, enabled: bool) -> bool:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE benchmark_cases SET enabled = ?, updated_at = ? WHERE case_id = ?",
                    (1 if enabled else 0, utc_now_iso(), case_id),
                )
                conn.commit()
                return cur.rowcount == 1

    def delete_case(self, case_id: str) -> bool:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute("DELETE FROM benchmark_cases WHERE case_id = ?", (case_id,))
                conn.commit()
                return cur.rowcount == 1

    def import_cases(self, cases: list[dict[str, Any]]) -> dict[str, Any]:
        imported = 0
        errors: list[dict[str, str]] = []
        for idx, raw in enumerate(cases):
            try:
                self.upsert_case(raw)
                imported += 1
            except ValueError as exc:
                errors.append({"index": str(idx), "error": str(exc)})
        return {"imported": imported, "errors": errors}

    # ------------------------------------------------------------------
    # Durable Evaluation Runs & Per-Case Results
    # ------------------------------------------------------------------

    def create_run(
        self,
        *,
        run_id: str | None = None,
        label: str | None = None,
        benchmark_set_version: str = "v1",
        model_name: str | None = None,
        total_cases: int = 0,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        rid = run_id or f"run_{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO evaluation_runs (
                        run_id, label, benchmark_set_version, model_name, status,
                        total_cases, completed_cases, started_at, config_json, summary_json
                    )
                    VALUES (?, ?, ?, ?, 'running', ?, 0, ?, ?, '{}')
                    """,
                    (
                        rid,
                        label or rid,
                        benchmark_set_version,
                        model_name,
                        int(total_cases),
                        now,
                        json.dumps(sanitize_metadata(config or {})),
                    ),
                )
                conn.commit()
        return {"run_id": rid, "status": "running", "started_at": now}

    def record_case_result(
        self,
        *,
        run_id: str,
        case_id: str,
        category: str,
        status: str,
        score: float | None,
        evaluation_method: str = "deterministic",
        duration_ms: float | None = None,
        trace_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> str:
        res_id = f"res_{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()
        safe_details = sanitize_metadata(details or {}, max_str_len=400)
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT INTO evaluation_results (
                        result_id, run_id, case_id, category, status, score,
                        evaluation_method, duration_ms, trace_id, details_json, recorded_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        res_id,
                        run_id,
                        case_id,
                        category,
                        status,
                        score,
                        evaluation_method,
                        round(float(duration_ms), 2) if duration_ms is not None else None,
                        trace_id,
                        json.dumps(safe_details),
                        now,
                    ),
                )
                conn.execute(
                    "UPDATE evaluation_runs SET completed_cases = completed_cases + 1 WHERE run_id = ?",
                    (run_id,),
                )
                conn.commit()
        return res_id

    def finish_run(
        self,
        run_id: str,
        *,
        status: str = "completed",
        summary: dict[str, Any] | None = None,
        duration_ms: float | None = None,
        error_summary: str | None = None,
    ) -> None:
        now = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    UPDATE evaluation_runs
                    SET status = ?, completed_at = ?, duration_ms = ?,
                        summary_json = ?, error_summary = ?
                    WHERE run_id = ?
                    """,
                    (
                        status,
                        now,
                        round(float(duration_ms), 2) if duration_ms is not None else None,
                        json.dumps(sanitize_metadata(summary or {})),
                        (error_summary or "")[:300] or None,
                        run_id,
                    ),
                )
                conn.commit()

    def cancel_run(self, run_id: str) -> bool:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE evaluation_runs SET status = 'cancelled', completed_at = ? WHERE run_id = ? AND status IN ('running', 'pending')",
                    (utc_now_iso(), run_id),
                )
                conn.commit()
                return cur.rowcount == 1

    def list_runs(self, *, limit: int = 30) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM evaluation_runs ORDER BY started_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [self._run_row_to_dict(r) for r in rows]

    def get_run_detail(self, run_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            r = conn.execute("SELECT * FROM evaluation_runs WHERE run_id = ?", (run_id,)).fetchone()
            if r is None:
                return None
            res_rows = conn.execute(
                "SELECT * FROM evaluation_results WHERE run_id = ? ORDER BY category ASC, case_id ASC",
                (run_id,),
            ).fetchall()
        data = self._run_row_to_dict(r)
        data["results"] = [
            {
                "result_id": rr["result_id"],
                "case_id": rr["case_id"],
                "category": rr["category"],
                "status": rr["status"],
                "score": rr["score"],
                "evaluation_method": rr["evaluation_method"],
                "duration_ms": rr["duration_ms"],
                "trace_id": rr["trace_id"],
                "details": json.loads(rr["details_json"] or "{}"),
                "recorded_at": rr["recorded_at"],
            }
            for rr in res_rows
        ]
        return data

    def _run_row_to_dict(self, r: sqlite3.Row) -> dict[str, Any]:
        return {
            "run_id": r["run_id"],
            "label": r["label"],
            "benchmark_set_version": r["benchmark_set_version"],
            "model_name": r["model_name"],
            "status": r["status"],
            "total_cases": r["total_cases"],
            "completed_cases": r["completed_cases"],
            "started_at": r["started_at"],
            "completed_at": r["completed_at"],
            "duration_ms": r["duration_ms"],
            "config": json.loads(r["config_json"] or "{}"),
            "summary": json.loads(r["summary_json"] or "{}"),
            "error_summary": r["error_summary"],
        }

    # ------------------------------------------------------------------
    # Regression Comparison
    # ------------------------------------------------------------------

    def compare_runs(
        self,
        baseline_run_id: str,
        candidate_run_id: str,
        *,
        regression_threshold: float = 0.05,
    ) -> dict[str, Any]:
        base = self.get_run_detail(baseline_run_id)
        cand = self.get_run_detail(candidate_run_id)
        if base is None or cand is None:
            raise ValueError("Both baseline_run_id and candidate_run_id must exist.")

        comparable = (
            base["benchmark_set_version"] == cand["benchmark_set_version"]
            and base.get("model_name") == cand.get("model_name")
        )
        base_map = {r["case_id"]: r for r in base["results"]}
        cand_map = {r["case_id"]: r for r in cand["results"]}
        shared_ids = sorted(set(base_map) & set(cand_map))

        newly_failing: list[str] = []
        newly_passing: list[str] = []
        degraded: list[dict[str, Any]] = []
        improved: list[dict[str, Any]] = []

        for cid in shared_ids:
            br, cr = base_map[cid], cand_map[cid]
            if br["status"] == "pass" and cr["status"] in {"fail", "error"}:
                newly_failing.append(cid)
            elif br["status"] in {"fail", "error"} and cr["status"] == "pass":
                newly_passing.append(cid)
            if br["score"] is not None and cr["score"] is not None:
                delta = round(float(cr["score"]) - float(br["score"]), 4)
                if delta <= -abs(regression_threshold):
                    degraded.append({"case_id": cid, "baseline_score": br["score"], "candidate_score": cr["score"], "delta": delta})
                elif delta >= abs(regression_threshold):
                    improved.append({"case_id": cid, "baseline_score": br["score"], "candidate_score": cr["score"], "delta": delta})

        b_pass = (base.get("summary") or {}).get("micro_pass_rate")
        c_pass = (cand.get("summary") or {}).get("micro_pass_rate")
        pass_delta = round(c_pass - b_pass, 4) if (b_pass is not None and c_pass is not None) else None

        return {
            "baseline_run_id": baseline_run_id,
            "candidate_run_id": candidate_run_id,
            "directly_comparable": comparable,
            "comparability_warning": None if comparable else "Benchmark set version or model name differs between runs; interpret deltas cautiously.",
            "shared_cases": len(shared_ids),
            "baseline_pass_rate": b_pass,
            "candidate_pass_rate": c_pass,
            "pass_rate_delta": pass_delta,
            "newly_failing": newly_failing,
            "newly_passing": newly_passing,
            "degraded_cases": degraded,
            "improved_cases": improved,
            "regression_detected": bool(newly_failing or degraded),
        }
