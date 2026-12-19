# Real-Time Streaming RAG & Intelligent Data Analytics Platform

A full-stack, modular **Retrieval-Augmented Generation (RAG)** and **Intelligent Data Analytics** platform spanning **Phases 1–11**, combining hybrid search, Cross-Encoder reranking, SQLite temporal versioning, real-time Apache Kafka streaming, read-only NL-to-SQL structured analytics, automated data quality & anomaly intelligence, end-to-end data lineage & observability, and reproducible RAG evaluation.

## Verified Status (Phases 1–11)

- **Backend Regression & E2E Suite:** `99 passed, 0 failed` (`pytest -q`, 7 benign third-party deprecation warnings)
- **Cumulative Live Benchmark Suite (across 3 runs, isolated real Gemini + ChromaDB + SQLite):** `54 / 54 passed (100.0%)`
  - *Run 1:* `39/54` passed (`11` hit free-tier Gemini 429 quota; `4` broad retrieval cases failed and were fixed via explicit-source fallback)
  - *Run 2 (targeted 15):* `+14` passed (`doc_02`, `doc_03`, `doc_04`, `doc_06`, `cmp_01`–`cmp_05`, `sql_09`, `sql_10`, `qual_01`–`qual_03`)
  - *Run 3 (targeted `cmp_06`):* `+1` passed (`cmp_06`) after adding bounded SQL complexity regeneration
  - *Note:* Cumulative benchmark pass rate verifies these 54 controlled fixture cases across runs; it is **not** a guarantee of universal AI accuracy on arbitrary real-world inputs.
- **Frontend Production Build:** Passes (`vite build`)
- **Operational Note (Kafka):** Live Kafka broker (`localhost:9092`, KRaft mode) is connected with `document-events` (`high_watermark=23`, `committed_offset=5`, `lag=18`) and `document-events-dlq` (`0` messages). Start `python -m src.streaming.consumer` to drain pending messages when needed.

---

## Architecture Overview

```mermaid
flowchart LR
    A["data/documents/<br/>PDF, TXT, CSV, XLSX, JSON"] --> B["Watchdog File Watcher<br/>(debounce + hash)"]
    A --> C["FastAPI Upload<br/>POST /documents/upload"]
    B --> D["Kafka Producer<br/>(document-events)"]
    D --> E["Kafka Broker (KRaft)<br/>localhost:9092 + DLQ"]
    E --> F["Kafka Consumer<br/>(idempotent + retries)"]
    C --> G["Unified Ingestion Pipeline<br/>(src/ingestion/pipeline.py)"]
    F --> G
    G --> H["SQLite Temporal History<br/>(temporal_history.db)"]
    G --> I["ChromaDB Vector Store<br/>(chroma_db/)"]
    G --> J["SQLite Structured Store<br/>(structured_data.db)"]
    G --> K["Data Quality & Anomalies<br/>(data_quality.db)"]
    G --> L["Lineage & Observability<br/>(observability.db)"]
    H & I & J & K --> M["Query Pipeline<br/>Source Identity -> Hybrid Search / SQL -> Gemini"]
    M --> N["React Editorial Frontend<br/>(5 Modes + System Explorer + RAG Evaluation)"]
    M --> L
    M --> O["Evaluation Suite<br/>(evaluation.db)"]
```

### All 11 Development Phases

| Phase | Module | Key Capability |
| --- | --- | --- |
| 1–4 | Core RAG & Temporal | PyMuPDF/TXT ingestion, Sentence-Transformers, ChromaDB, Hybrid RRF + Cross-Encoder reranking, SQLite temporal versioning (`current`, `historical`, `as_of`, `all`) |
| 5 | Kafka Streaming | KRaft broker (`docker-compose.yml`), `watchdog` watcher, idempotent consumer, retries, DLQ |
| 6 | API & Frontend | FastAPI backend (`api/`) + React/Vite/Tailwind editorial UI (`frontend/`) with 5 assistant modes |
| 7 | Structured Analytics | CSV/XLSX/JSON ingestion + read-only SQLite NL-to-SQL (`SQLGlot` AST + URI `mode=ro` + authorizer) |
| 8 | Streaming Analytics | `StreamingMetricsStore`, tumbling/sliding windows, `VersionDiffStore`, cross-version trends |
| 9 | Data Quality & Stabilization | Raw missing-value/malformed checks, MAD/IQR/Z-score anomalies, schema drift, quarantine policies, strict source identity, mixed PDF+CSV SQL comparison, Trash/restore/permanent delete |
| 10 | Lineage & Observability | `ObservabilityStore` (`observability.db`), BFS lineage graph, `TraceRecorder` spans, real Kafka partition lag, `p50`/`p95`/`p99` perf metrics, audit trail, worker heartbeats & leases |
| 11 | RAG Evaluation | `EvaluationStore` (`evaluation.db`), 54-case benchmark suite, deterministic retrieval/answer/citation/faithfulness/abstention metrics, durable runs, regression detection, **RAG Evaluation** tab |

---

## Quick Start (Fresh Machine)

### Prerequisites
- Python **3.11+** (tested with Python 3.14)
- Node.js **18+** and `npm`
- Docker Desktop (optional, required only for live Apache Kafka streaming)
- A Google AI Studio Gemini API key (`GEMINI_API_KEY`)

### 1. Clone & Configure

```bash
git clone https://github.com/srihithagaddamm/real-time-streaming-rag-platform.git
cd real-time-streaming-rag-platform
cp .env.example .env
# Add your real GEMINI_API_KEY to .env (never commit .env!)
```

### 2. Backend Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Frontend Setup

```bash
cd frontend
npm ci
npm run build   # or: npm run dev (http://localhost:5173)
```

### 4. Local Startup

1. **Kafka (optional, for real-time streaming):** `docker compose up -d`
2. **FastAPI backend:** `uvicorn api.main:app --reload --host 127.0.0.1 --port 8000` (Swagger UI: `http://127.0.0.1:8000/docs`)
3. **React frontend:** `cd frontend && npm run dev` (`http://localhost:5173`)
4. **Kafka consumer (required to drain pending events):** `python -m src.streaming.consumer`
5. **File watcher (optional):** `python -m src.streaming.file_watcher`

### Security & SQL Guardrails

- All generated SQL is validated through **SQLGlot AST parsing** (`SELECT`-only, registered table allowlist, allowed function allowlist, max joins/subqueries/length), executed on a read-only SQLite URI (`?mode=ro`) with `PRAGMA query_only = ON`, `set_authorizer`, and timeout protection.
- Recoverable complexity limit errors (e.g., excessive scalar subqueries) trigger **one bounded regeneration** asking Gemini for a simpler equivalent query; destructive or unauthorized SQL is **never** retried.

### Licensing & Scope Note

- Designed for **local execution** (no cloud deployment or paid hosting required).
- No open-source license has been added yet; public source visibility does not automatically grant a license.

---

## Original Architecture Flow

```text
data/documents/ (PDF & TXT)
   │
   ▼
File Watcher (watchdog + debounce)
   │
   ▼
Kafka Producer (DOCUMENT_ADDED / MODIFIED / DELETED)
   │
   ▼
Kafka Broker (localhost:9092, KRaft mode)
   ├── document-events      (main event stream)
   └── document-events-dlq  (dead-letter queue for failed events)
   │
   ▼
Kafka Consumer (dedup + ordering + retries + manual commit)
   │
   ├──► Existing RAG Ingestion (PyMuPDF + Sentence Transformers)
   ├──► SQLite (temporal_history.db: document versions & validity)
   └──► ChromaDB (chroma_db/: versioned embeddings & metadata)
   │
   ▼
Query Pipeline (main.py: Hybrid Search -> Reranking -> Gemini API)
```

---

## Phase 5 Kafka Modules (`src/streaming/`)

- **`config.py`**: Centralizes Kafka broker address (`localhost:9092`), topic names, retry limits, debounce delay, and database paths.
- **`schemas.py`**: Defines and validates the JSON `DocumentEvent` schema (`event_id`, `event_type`, `document_id`, `file_path`, `file_name`, `content_hash`, `event_timestamp`, `metadata`).
- **`topics.py`**: Verifies broker connectivity and explicitly creates `document-events` and `document-events-dlq` with single-node partition/replication/retention settings.
- **`error_handler.py`**:
  - `StreamingStateStore` (`streaming_state.db`): Tracks processed `event_id`s (idempotency) and per-document timestamps (prevents out-of-order older events from overwriting newer versions).
  - `DeadLetterPublisher`: Sends invalid or repeatedly failing events to `document-events-dlq`.
- **`producer.py`**: Publishes `DOCUMENT_ADDED`, `DOCUMENT_MODIFIED`, and `DOCUMENT_DELETED` events keyed by `document_id`, skipping unchanged files.
- **`file_watcher.py`**: Uses `watchdog` to monitor `data/documents/`, debounces rapid filesystem events (`1.5s`), waits for file writes to stabilize, and publishes events to Kafka.
- **`consumer.py`**: Subscribes to `document-events`, reuses the existing ingestion/temporal/ChromaDB modules, retries transient errors, routes permanent failures to the DLQ, and commits Kafka offsets **only after** successful handling.

---

## Installation

1. Create and activate the virtual environment, then install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. Create `.env` from `.env.example` and add your Gemini API key:
   ```bash
   cp .env.example .env
   ```

---

## Running Kafka with Docker Compose

Start the local KRaft-mode Kafka broker (`rag-kafka` on `localhost:9092` with persistent volume `kafka_data`):

```bash
docker compose up -d
docker compose ps
```

*(If `docker` is not on your PATH on macOS, use `/Applications/Docker.app/Contents/Resources/bin/docker compose ...`.)*

To stop Kafka (keeping your topics and messages in `kafka_data`):
```bash
docker compose stop
```

---

## Running the Real-Time Streaming Pipeline

Open **three terminals** (with `source .venv/bin/activate` in each):

1. **Terminal 1 — Start the Kafka Consumer**:
   ```bash
   python -m src.streaming.consumer
   ```
2. **Terminal 2 — Start the File Watcher (Producer)**:
   ```bash
   python -m src.streaming.file_watcher
   ```
3. **Terminal 3 — Ask Questions Independently**:
   ```bash
   python main.py --question "What is Set 3 Q1?" --time-mode current
   python main.py --question "What is Set 3 Q1?" --as-of 2026-03-15
   python main.py --history
   ```

---

## Testing Addition, Modification, and Deletion

With the Consumer and File Watcher running:
1. **Add**: Copy a `.pdf` or `.txt` file into `data/documents/`. The watcher publishes `DOCUMENT_ADDED`, and the consumer creates `v1` in SQLite + ChromaDB.
2. **Modify**: Edit or overwrite that file with new text. The watcher publishes `DOCUMENT_MODIFIED`, and the consumer creates `v2`, closes `v1`, and preserves both.
3. **Delete**: Remove the file from `data/documents/`. The watcher publishes `DOCUMENT_DELETED`, and the consumer soft-deletes it (excluding it from `current` queries while preserving history).

Run the automated Phase 5 test suite:
```bash
PYTHONPATH=. python tests/test_phase5_streaming.py
```

---

## Phase 6: FastAPI Backend (`api/`)

Start the FastAPI server with Uvicorn:

```bash
source .venv/bin/activate
uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
```

Interactive API docs (Swagger UI) will be available at `http://localhost:8000/docs`.

### Available Endpoints

- `GET /health` — Check API, ChromaDB, SQLite, Kafka, and Gemini configuration status.
- `POST /documents/upload` — Upload a `.pdf` or `.txt` file (`valid_from` and `logical_doc_id` optional), register its version, store embeddings, and publish a Kafka event if the broker is running.
- `GET /documents` — List currently active documents.
- `GET /documents/history` — View full document version history (optional `?document_name=...`).
- `POST /query` — Ask a question against currently active document versions.
- `POST /query/historical` — Ask historical (`time_mode: "historical"`), `all`, or specific-date (`as_of_date: "YYYY-MM-DD"`) questions.

Run the FastAPI test suite (`pytest` + `httpx`):
```bash
PYTHONPATH=. pytest tests/test_phase6_api.py -v
```

---

## React Frontend (`frontend/`)

An editorial-style React + Vite + Tailwind CSS workspace wired to the FastAPI backend.

### Setup & Run

```bash
cd frontend
cp .env.example .env   # optional if backend is not on http://localhost:8000
npm install
npm run dev
```

Open `http://localhost:5173` in your browser while FastAPI (`uvicorn api.main:app --reload --port 8000`) is running.

### Production Build

```bash
cd frontend
npm run build
```

---

## Phase 7: Multi-Source Structured Data & Analytics

The platform now supports `.csv`, `.xlsx` (multi-sheet), and `.json` (nested objects and arrays) alongside `.pdf` and `.txt`:
- **Unified Ingestion**: `src/ingestion/pipeline.py` (`ingest_file()`) routes structured files to `structured_data.db` (`DatasetStore`) and indexes concise schema summaries in ChromaDB.
- **Data Analysis Mode**: `src/structured/analyzer.py` (`StructuredAnalyzer`) converts natural-language questions into read-only SQLite `SELECT` queries validated by **SQLGlot AST**, **read-only URI mode**, and **SQLite `set_authorizer`**, then formats exact calculated results in the two-section response format.
- **API Endpoints**:
  - `GET /datasets` — List active/historical structured datasets.
  - `GET /datasets/{dataset_id}/schema` — Inspect column types, stats, and validation warnings.

### Live Kafka Verification Procedure (Multi-Source)

1. Start Docker Desktop, then start Kafka:
   ```bash
   docker compose up -d
   docker compose ps   # wait until rag-kafka shows (healthy)
   ```
2. Start the Consumer and File Watcher in two terminals:
   ```bash
   source .venv/bin/activate
   python -m src.streaming.consumer
   ```
   ```bash
   source .venv/bin/activate
   python -m src.streaming.file_watcher
   ```
3. Run the live Kafka integration test suite:
   ```bash
   PYTHONPATH=. pytest tests/test_phase5_streaming.py tests/test_phase7_integration.py -v
   ```
4. Or test manually by dropping a `.csv`, `.xlsx`, or `.json` file into `data/documents/`, verifying it appears in `GET /datasets` (or the **Data Workspace -> Datasets** tab), and querying it in **AI Assistant -> Data Analysis** mode.

---

## Troubleshooting

- **`Cannot connect to Kafka at 'localhost:9092'`**: Make sure Docker Desktop is running and run `docker compose up -d`. Check `docker compose ps` until `rag-kafka` shows `(healthy)`.
- **`docker: command not found`**: Add `/Applications/Docker.app/Contents/Resources/bin` to your shell `PATH`.
- **Consumer doesn't pick up new events**: Verify both the File Watcher and Consumer are pointing to `localhost:9092` and `document-events`, and check `streaming_state.db` or `docker logs rag-kafka`.
- **Events going to `document-events-dlq`**: Inspect the DLQ messages to see the `error_reason` and `attempts` fields:
  ```bash
  docker exec rag-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic document-events-dlq --from-beginning
  ```


---

## Phase 8 — Advanced Streaming Analytics

Phase 8 adds real-time streaming telemetry, automated dataset version diffing, cross-version NL-to-SQL trend/comparison queries, and live analytics dashboards while preserving all Phase 1–7 functionality.

### Architecture & New Modules

1. **Streaming Event Metrics (`src/streaming/metrics_store.py`)**:
   - SQLite-backed `StreamingMetricsStore` (`streaming_metrics.db`) with WAL mode, `threading.RLock`, `BEGIN IMMEDIATE` transactions, and indexed `event_epoch` / `processing_epoch` columns.
   - Tracks `streaming_event_metrics` (idempotent canonical outcomes per `event_id`) and `streaming_attempt_events` (retries, duplicate skips, and DLQ attempts without inflating `successful_ingestion_count`).
   - Computes rolling `5m`, `1h`, and `24h` stats (events/min, throughput, avg/max/P95 latency, failure rate, duplicate rate), tumbling & sliding windowed time-series, and crash recovery (`recover_incomplete_events()`).
2. **Automated Dataset Version Diffs (`src/structured/version_diff.py`)**:
   - `VersionDiffStore` persists immutable version-pair diff reports in `dataset_version_diffs` inside `structured_data.db`, automatically triggered from `ingest_file()` on new structured dataset versions.
   - Validates configurable or auto-detected primary keys (`id`, `*_id`) for uniqueness and completeness; falls back to deterministic `row_hash_multiset` comparison when no reliable key exists.
   - Reports added/removed/modified/unchanged row counts, added/removed columns, dtype changes, null-count changes, unconfirmed suspected column renames, and numeric `SUM`/`AVG`/`MIN`/`MAX`/`COUNT` deltas with zero-denominator safety.
3. **Cross-Version Trend & Comparison Queries (`src/structured/analyzer.py`)**:
   - `StructuredAnalyzer` supports multi-version SQLite `JOIN` and `UNION ALL` queries (`from v1 to v2`, `across all versions`, `compare_dates`, `version_numbers`), ambiguity detection (`ambiguous_datasets`), and schema compatibility validation (`incompatible_schemas`) under strict SQLGlot AST + SQLite authorizer guards.
4. **Phase 8 FastAPI Endpoints (`api/main.py`)**:
   - `GET /analytics/streaming/summary`
   - `GET /analytics/streaming/timeseries`
   - `GET /analytics/streaming/events`
   - `GET /datasets/diffs` and `GET /datasets/diffs/{diff_id}`
   - `GET /datasets/{document_id}/versions`
   - `GET /datasets/{document_id}/trends`

### Example Cross-Version Queries (Data Analysis Mode)

- *"How did average salary per city change from v1 to v2?"*
- *"Which employees received salary increases from v1 to v2?"*
- *"Which records were added or removed in the latest version?"*
- *"How has total salary changed across all versions?"*
- *"Compare employee counts between two historical dates."*

### Phase 8 Verification Commands

```bash
# Run all Phase 1–8 backend tests (45 tests)
.venv/bin/python -m pytest -v

# Run frontend production build
cd frontend && npm run build
```

---

## Phase 9 — Data Quality and Anomaly Intelligence

Phase 9 adds automated quality profiling, schema drift detection, statistical anomaly detection, quarantine guardrails, alert management, and trust-aware RAG responses while preserving all Phase 1–8 functionality.

### Architecture & Modules

1. **Quality Profiling & Scoring (`src/quality/profiler.py`, `src/quality/store.py`)**:
   - Inspects raw pre-coercion CSV/XLSX/JSON values and PDF/TXT extractability to score `completeness`, `uniqueness`, `validity`, `consistency`, and `extractability` (0–100) using normalized weights over applicable dimensions only.
   - Maps scores to `Healthy` (≥ 80), `Warning` (50–79.99), `Critical` (< 50), or `Unassessed`, persisted in `data_quality.db`.
2. **Schema Drift Detection (`src/quality/schema_drift.py`)**:
   - Reuses `VersionDiffStore` and per-dataset contracts (`dataset_quality_rules`) to classify added/removed columns, dtype changes, nullability changes, primary-key violations, suspected renames (unconfirmed), and Excel sheet changes into `info`, `warning`, or `critical` (breaking).
3. **Statistical Anomaly Detection (`src/quality/anomaly_detector.py`)**:
   - Uses deterministic `MAD`, `IQR`, and `Z-score` (skewness-guarded) for numeric outliers, cross-version row/aggregate/null-rate deltas, and `PSI`/`KS` distribution shifts (`n >= 20`). Distinguishes `statistical_outlier` from confirmed errors and never quarantines solely for outliers.
4. **Alerts, Quarantine & Trust Warnings (`src/quality/alerts.py`, `api/main.py`)**:
   - Evaluates `accept`, `accept_with_warning`, `quarantine`, and `reject` ingestion policies; quarantined versions do not replace the last valid active version.
   - Exposes `/quality/summary`, `/quality/reports`, `/quality/reports/{document_id}/trends`, `/quality/drift`, `/quality/anomalies`, `/quality/alerts`, `/quality/rules/{document_id}`, `/quality/quarantine`, and `/quality/backfill`.
   - Attaches version-specific `quality_warnings` and `quality_metadata` to `QueryResponse` across all 5 assistant modes.

---

## Phase 10 — Data Lineage and Observability

Phase 10 adds persistent end-to-end data lineage, distributed-style tracing, real Kafka broker/partition lag observability, API/AI latency percentiles, privacy-sanitized audit trails, and lease-based worker recovery while preserving all Phase 1–9 functionality and existing user data.

### Architecture & New Modules (`src/observability/`)

1. **`ObservabilityStore` (`src/observability/store.py`, SQLite `observability.db`)**:
   - WAL mode, `threading.RLock`, `BEGIN IMMEDIATE` transactions, indexed metadata, bounded cycle-safe BFS graph traversal, and configurable retention pruning (`apply_retention_policy()`).
   - Persists `lineage_nodes`, `lineage_edges`, `traces`, `spans`, `api_perf_metrics`, `audit_events`, and `operation_leases`.
   - Privacy sanitization strips API keys, tokens, secrets, passwords, full prompts, raw document text, and dataset rows; permanent deletion redacts lineage labels/metadata while preserving minimal non-content audit identity.
   - Lease-based worker recovery (`claim_lease`, `heartbeat_lease`, `complete_lease`, `fail_lease`, `recover_expired_leases`) prevents active long-running operations from being prematurely marked failed.
2. **`TraceRecorder` (`src/observability/tracing.py`)**:
   - Records monotonic wall-clock vs summed span durations and parent-child hierarchies non-fatally (exposes `degraded=True` on write failure without failing primary ingestion or query operations).
3. **`inspect_kafka_observability()` (`src/observability/kafka_metrics.py`)**:
   - Queries actual Kafka broker metadata, partition watermarks, committed offsets, consumer lag, and DLQ counts; clearly distinguishes `0` lag from `uncommitted`, `unknown`, `disconnected`, or `unavailable` states.

### Phase 10 FastAPI Endpoints

- `GET /observability/health`
- `GET /observability/lineage` (`document_id`, `version_id`, `dataset_id`, `trace_id`, `direction`, `max_depth`, `max_nodes`)
- `GET /observability/traces` and `GET /observability/traces/{trace_id}`
- `GET /observability/kafka`
- `GET /observability/performance` (`window_minutes`, real `p50`/`p95`/`p99` with `insufficient_data` guard)
- `GET /observability/audit`
- `GET /observability/operations` and `POST /observability/operations/recover`

### Phase 10 Verification Commands

```bash
# Run Phase 10 observability suite
PYTHONPATH=. .venv/bin/python -m pytest tests/test_phase10_observability.py -v

# Run full Phase 1–10 backend regression + E2E suite
PYTHONPATH=. .venv/bin/python -m pytest -v

# Build frontend production bundle
cd frontend && npm run build
```

---

## Phase 11 — RAG Evaluation and Reliability

Phase 11 completes the platform with persistent benchmark management, deterministic retrieval/answer/citation/faithfulness/abstention metrics, durable evaluation runs, run-to-run regression detection, and the **RAG Evaluation** dashboard inside **System Explorer**.

### Architecture & New Modules (`src/evaluation/`)

1. **`metrics.py`**: Pure, transparent formulas for `precision@k`, `recall@k`, `hit_rate@k`, `MRR`, `nDCG@k`, normalized fact/numeric tolerance checks, `Source-Based Information` vs `Additional AI Explanation` separation, citation identity/version/page validation (catching fabricated CSV `Page 1` citations), deterministic faithfulness number-grounding, abstention classification (`correct_abstention`, `unnecessary_refusal`, `missed_abstention`), and macro/micro rollups (returning `None`/`unassessed` when labels are missing—never inventing 100%).
2. **`store.py` (`EvaluationStore`, SQLite `evaluation.db`)**: WAL mode, `threading.RLock`, `BEGIN IMMEDIATE` transactions, benchmark CRUD/import/export/enable-disable, durable run state with cancel support, per-case results linked to Phase 10 `trace_id`s, and regression comparison (`compare_runs`) with comparability guards.
3. **`benchmarks.py`**: 54 diverse seeded benchmark cases distributed across all 5 assistant modes (`document`, `learning`, `compare`, `historical`, `data_analysis`) and categories (`retrieval`, `citation`, `learning`, `temporal`, `multi_source`, `mixed_source`, `structured_sql`, `abstention`, `quality_warnings`, `security`).
4. **`runner.py` (`EvaluationRunner`)**: Reproducible sequential runner respecting durable cancellation flags and recording per-case metrics, durations, and trace links.

### Phase 11 FastAPI Endpoints

- `GET /evaluation/benchmarks`, `POST /evaluation/benchmarks`, `POST /evaluation/benchmarks/seed`
- `POST /evaluation/benchmarks/import`, `GET /evaluation/benchmarks/export`
- `PATCH /evaluation/benchmarks/{case_id}/toggle`, `DELETE /evaluation/benchmarks/{case_id}`
- `POST /evaluation/runs`, `GET /evaluation/runs`, `GET /evaluation/runs/{run_id}`, `POST /evaluation/runs/{run_id}/cancel`
- `GET /evaluation/compare` (`baseline_run_id`, `candidate_run_id`, `regression_threshold`)

### Phase 11 Verification Commands

```bash
# Run Phase 11 evaluation suite
PYTHONPATH=. .venv/bin/python -m pytest tests/test_phase11_evaluation.py -v

# Run full Phase 1–11 backend regression + E2E suite
PYTHONPATH=. .venv/bin/python -m pytest -v

# Build frontend production bundle
cd frontend && npm run build
```
