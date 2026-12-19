import { useCallback, useEffect, useState } from 'react'
import {
  Activity,
  ClipboardCheck,
  GitBranch,
  RefreshCw,
  ScrollText,
  ShieldCheck,
} from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { Button, IconButton } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  MetricCard,
} from '@/components/ui/card'
import { EmptyState, ErrorBanner, LoadingSkeleton } from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import { Select } from '@/components/ui/input'
import { Tabs } from '@/components/ui/tabs'
import {
  fetchAuditEvents,
  fetchDocuments,
  fetchEvaluationBenchmarks,
  fetchEvaluationRunDetail,
  fetchEvaluationRuns,
  fetchHealth,
  fetchKafkaObservability,
  fetchLineageGraph,
  fetchPerformanceSummary,
  fetchRecoverableOperations,
  fetchTraceDetail,
  fetchTraces,
  getApiErrorMessage,
  runEvaluationSuite,
  seedEvaluationBenchmarks,
  triggerLeaseRecovery,
} from '@/lib/api'
import { formatIsoDate } from '@/lib/utils'

const EXPLORER_TABS = [
  { id: 'lineage', label: 'Data Lineage', icon: GitBranch },
  { id: 'pipeline', label: 'Pipeline Explorer', icon: Activity },
  { id: 'traces', label: 'Query Traces', icon: ScrollText },
  { id: 'audit', label: 'Audit Trail', icon: ShieldCheck },
  { id: 'evaluation', label: 'RAG Evaluation', icon: ClipboardCheck },
]

const NODE_TONES = {
  source_document: 'info',
  document_version: 'neutral',
  ingestion_event: 'success',
  vector_chunk_group: 'info',
  structured_table: 'info',
  query_answer: 'success',
}

export function SystemExplorerPage() {
  const [activeTab, setActiveTab] = useState('lineage')
  const [health, setHealth] = useState(null)
  const [documents, setDocuments] = useState([])
  const [selectedDocId, setSelectedDocId] = useState('')
  const [direction, setDirection] = useState('both')
  const [lineage, setLineage] = useState({ nodes: [], edges: [], truncated: false })
  const [selectedNode, setSelectedNode] = useState(null)
  const [kafka, setKafka] = useState(null)
  const [perf, setPerf] = useState(null)
  const [operations, setOperations] = useState([])
  const [traces, setTraces] = useState([])
  const [selectedTrace, setSelectedTrace] = useState(null)
  const [auditEvents, setAuditEvents] = useState([])
  const [evalCases, setEvalCases] = useState([])
  const [evalRuns, setEvalRuns] = useState([])
  const [selectedRun, setSelectedRun] = useState(null)
  const [evalCategory, setEvalCategory] = useState('')
  const [evalBusy, setEvalBusy] = useState(false)
  const [loading, setLoading] = useState(true)
  const [recovering, setRecovering] = useState(false)
  const [error, setError] = useState('')

  const loadAll = useCallback(async () => {
    setLoading(true)
    setError('')
    try {
      const [h, docsRes, linRes, kRes, pRes, opsRes, trRes, audRes, bmRes, runsRes] = await Promise.all([
        fetchHealth(),
        fetchDocuments().catch(() => ({ documents: [] })),
        fetchLineageGraph({ documentId: selectedDocId || undefined, direction }).catch(() => ({
          nodes: [],
          edges: [],
          truncated: false,
        })),
        fetchKafkaObservability().catch(() => null),
        fetchPerformanceSummary(60).catch(() => null),
        fetchRecoverableOperations({ limit: 50 }).catch(() => ({ operations: [] })),
        fetchTraces({ limit: 40 }).catch(() => ({ traces: [] })),
        fetchAuditEvents({ limit: 60 }).catch(() => ({ events: [] })),
        fetchEvaluationBenchmarks().catch(() => ({ cases: [] })),
        fetchEvaluationRuns(20).catch(() => ({ runs: [] })),
      ])
      setHealth(h)
      setDocuments(docsRes.documents || [])
      setLineage(linRes)
      setKafka(kRes)
      setPerf(pRes)
      setOperations(opsRes.operations || [])
      setTraces(trRes.traces || [])
      setAuditEvents(audRes.events || [])
      setEvalCases(bmRes.cases || [])
      setEvalRuns(runsRes.runs || [])
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to load observability telemetry.'))
    } finally {
      setLoading(false)
    }
  }, [selectedDocId, direction])

  useEffect(() => {
    loadAll()
  }, [loadAll])

  async function handleSelectTrace(traceId) {
    try {
      const detail = await fetchTraceDetail(traceId)
      setSelectedTrace(detail)
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to load trace details.'))
    }
  }

  async function handleRecover() {
    setRecovering(true)
    try {
      await triggerLeaseRecovery()
      await loadAll()
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to run lease recovery.'))
    } finally {
      setRecovering(false)
    }
  }

  async function handleSeedBenchmarks() {
    setEvalBusy(true)
    setError('')
    try {
      await seedEvaluationBenchmarks()
      await loadAll()
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to seed benchmarks.'))
    } finally {
      setEvalBusy(false)
    }
  }

  async function handleRunEvaluation() {
    setEvalBusy(true)
    setError('')
    try {
      const detail = await runEvaluationSuite({
        category: evalCategory || undefined,
        label: evalCategory ? `eval-${evalCategory}` : 'eval-full',
      })
      setSelectedRun(detail)
      await loadAll()
    } catch (err) {
      setError(getApiErrorMessage(err, 'Evaluation run failed.'))
    } finally {
      setEvalBusy(false)
    }
  }

  async function handleSelectRun(runId) {
    try {
      setSelectedRun(await fetchEvaluationRunDetail(runId))
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to load run details.'))
    }
  }

  const nodeLabelById = Object.fromEntries(
    (lineage.nodes || []).map((n) => [n.node_id, n.label])
  )

  return (
    <div className="space-y-6">
      <PageHeader
        eyebrow="Phase 10 · Data Lineage & Observability"
        title="System Explorer"
        description="Trace document provenance, monitor real Kafka lag and latency percentiles, inspect query traces, and audit system operations."
        actions={
          <IconButton label="Refresh observability" onClick={loadAll} disabled={loading}>
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
          </IconButton>
        }
      />

      <ErrorBanner message={error} />

      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <MetricCard
          label="API Latency P95 (1h)"
          value={
            perf?.insufficient_data
              ? 'Insufficient data'
              : perf?.latency_ms?.p95 != null
                ? `${perf.latency_ms.p95} ms`
                : '—'
          }
          subtitle={`${perf?.request_volume ?? 0} request sample(s)`}
        />
        <MetricCard
          label="Kafka Broker"
          value={kafka?.broker_status || 'unknown'}
          subtitle={
            kafka?.aggregate_lag != null
              ? `Aggregate lag: ${kafka.aggregate_lag}`
              : `Lag: ${kafka?.lag_status || 'unknown'}`
          }
        />
        <MetricCard
          label="DLQ Messages"
          value={kafka?.dlq_message_count != null ? kafka.dlq_message_count : 'Unknown'}
          subtitle="document-events-dlq"
        />
        <MetricCard
          label="Active / Recoverable Ops"
          value={operations.length}
          subtitle={`${health?.active_documents ?? 0} active docs · ${health?.chroma_chunks ?? 0} chunks`}
        />
      </div>

      <Tabs tabs={EXPLORER_TABS} activeTab={activeTab} onChange={setActiveTab} />

      {loading ? (
        <LoadingSkeleton rows={4} />
      ) : activeTab === 'lineage' ? (
        <Card>
          <CardHeader>
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div>
                <CardTitle>Interactive Data Lineage Graph</CardTitle>
                <CardDescription>
                  Select a node to inspect exact provenance granularity and metadata.
                  {lineage.truncated ? ' (Graph bounded by traversal limit.)' : ''}
                </CardDescription>
              </div>
              <div className="flex flex-wrap gap-2">
                <Select
                  aria-label="Filter lineage by document"
                  value={selectedDocId}
                  onChange={(e) => setSelectedDocId(e.target.value)}
                  className="w-48"
                >
                  <option value="">All Recent Nodes</option>
                  {documents.map((d) => (
                    <option key={d.document_id} value={d.document_id}>
                      {d.source_filename || d.document_name}
                    </option>
                  ))}
                </Select>
                <Select
                  aria-label="Traversal direction"
                  value={direction}
                  onChange={(e) => setDirection(e.target.value)}
                  className="w-32"
                >
                  <option value="both">Both</option>
                  <option value="forward">Forward</option>
                  <option value="backward">Backward</option>
                </Select>
              </div>
            </div>
          </CardHeader>
          <CardContent className="space-y-4">
            {(lineage.nodes || []).length === 0 ? (
              <EmptyState
                title="No lineage nodes recorded yet"
                description="Upload a document or run a query to populate end-to-end lineage."
              />
            ) : (
              <div className="grid gap-4 lg:grid-cols-3">
                <div className="space-y-2 lg:col-span-2">
                  <div className="flex flex-wrap gap-2">
                    {lineage.nodes.map((node) => (
                      <button
                        key={node.node_id}
                        type="button"
                        onClick={() => setSelectedNode(node)}
                        className={`rounded-lg border px-3 py-2 text-left text-xs transition ${
                          selectedNode?.node_id === node.node_id
                            ? 'border-[var(--sage)] bg-[var(--sage-light)]'
                            : 'border-[var(--border-color)] bg-[var(--bg-page)] hover:border-[var(--sage)]'
                        }`}
                      >
                        <div className="flex items-center gap-1.5">
                          <StatusBadge tone={NODE_TONES[node.node_type] || 'neutral'} showIcon={false}>
                            {node.node_type}
                          </StatusBadge>
                          <span className="text-[10px] text-[var(--text-secondary)]">
                            {node.granularity}
                          </span>
                        </div>
                        <p className="mt-1 font-medium text-[var(--text-primary)] whitespace-pre">
                          {node.label}
                        </p>
                      </button>
                    ))}
                  </div>
                  {(lineage.edges || []).length > 0 && (
                    <div className="mt-3 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-3">
                      <p className="mb-2 text-xs font-medium text-[var(--text-secondary)]">
                        Directed Relationships ({lineage.edges.length})
                      </p>
                      <ul className="space-y-1 text-xs">
                        {lineage.edges.slice(0, 30).map((e) => (
                          <li key={e.edge_id} className="text-[var(--text-secondary)]">
                            <span className="font-medium text-[var(--text-primary)]">
                              {nodeLabelById[e.source_node_id] || e.source_node_id}
                            </span>{' '}
                            → <code className="rounded bg-[var(--bg-card)] px-1">{e.relation_type}</code> →{' '}
                            <span className="font-medium text-[var(--text-primary)]">
                              {nodeLabelById[e.target_node_id] || e.target_node_id}
                            </span>
                          </li>
                        ))}
                      </ul>
                    </div>
                  )}
                </div>

                <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-4 text-xs">
                  <p className="font-semibold text-[var(--text-primary)]">Node Inspector</p>
                  {selectedNode ? (
                    <div className="mt-2 space-y-2">
                      <p><strong>ID:</strong> <code>{selectedNode.node_id}</code></p>
                      <p><strong>Type:</strong> {selectedNode.node_type}</p>
                      <p><strong>Granularity:</strong> {selectedNode.granularity}</p>
                      <p><strong>Status:</strong> {selectedNode.status}</p>
                      {selectedNode.is_redacted && (
                        <StatusBadge tone="warning">Redacted (Permanently Deleted)</StatusBadge>
                      )}
                      <pre className="overflow-auto rounded border border-[var(--border-color)] bg-[var(--bg-card)] p-2 text-[11px]">
                        {JSON.stringify(selectedNode.metadata, null, 2)}
                      </pre>
                    </div>
                  ) : (
                    <p className="mt-2 text-[var(--text-secondary)]">
                      Click any lineage node to inspect its metadata and provenance scope.
                    </p>
                  )}
                </div>
              </div>
            )}
          </CardContent>
        </Card>
      ) : activeTab === 'pipeline' ? (
        <div className="space-y-4">
          <Card>
            <CardHeader>
              <CardTitle>Kafka Broker &amp; Partition Lag</CardTitle>
              <CardDescription>
                Live broker metadata from <code>{kafka?.broker || 'localhost:9092'}</code> (group: <code>{kafka?.group_id || 'rag-document-consumer'}</code>).
              </CardDescription>
            </CardHeader>
            <CardContent className="space-y-3">
              {!kafka || kafka.broker_status !== 'connected' ? (
                <StatusBadge tone="warning">
                  Broker {kafka?.broker_status || 'unavailable'}: {kafka?.error || 'No live connection'}
                </StatusBadge>
              ) : (
                (kafka.topics || []).map((t) => (
                  <div key={t.topic} className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-3 text-xs">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-semibold">{t.topic}</span>
                      <StatusBadge tone={t.status === 'available' ? 'success' : 'warning'}>
                        {t.status} · {t.total_messages ?? '?'} msgs
                        {t.total_lag != null ? ` · lag=${t.total_lag}` : ''}
                      </StatusBadge>
                    </div>
                    {(t.partitions || []).length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-2">
                        {t.partitions.map((p) => (
                          <span
                            key={`${t.topic}-${p.partition}`}
                            className="rounded border border-[var(--border-color)] bg-[var(--bg-card)] px-2 py-1 font-mono"
                          >
                            p{p.partition}: hw={p.high_watermark ?? '?'} commit={p.committed_offset ?? 'none'} lag={p.lag ?? p.lag_status}
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                ))
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <CardTitle>Worker Leases &amp; Safe Recovery</CardTitle>
                  <CardDescription>
                    Long-running valid operations renew heartbeats; only expired leases become recoverable.
                  </CardDescription>
                </div>
                <Button size="sm" variant="outline" onClick={handleRecover} disabled={recovering}>
                  {recovering ? 'Recovering…' : 'Recover Expired Leases'}
                </Button>
              </div>
            </CardHeader>
            <CardContent>
              {operations.length === 0 ? (
                <EmptyState
                  title="No active or recoverable operations"
                  description="All worker leases have completed cleanly."
                />
              ) : (
                <ul className="space-y-2 text-xs">
                  {operations.map((op) => (
                    <li
                      key={op.operation_id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2"
                    >
                      <span>
                        <strong>{op.operation_type}</strong> · worker <code>{op.worker_id}</code>
                      </span>
                      <StatusBadge tone={op.status === 'active' ? 'info' : 'warning'}>
                        {op.status} · retries={op.retry_count}
                      </StatusBadge>
                    </li>
                  ))}
                </ul>
              )}
            </CardContent>
          </Card>
        </div>
      ) : activeTab === 'traces' ? (
        <Card>
          <CardHeader>
            <CardTitle>Query &amp; Ingestion Traces</CardTitle>
            <CardDescription>
              Measured wall-clock durations and parent-child span waterfalls.
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            {traces.length === 0 ? (
              <EmptyState title="No traces recorded yet" description="Run a query or upload a document to inspect traces." />
            ) : (
              <div className="grid gap-4 lg:grid-cols-2">
                <ul className="space-y-2 text-xs">
                  {traces.map((tr) => (
                    <li key={tr.trace_id}>
                      <button
                        type="button"
                        onClick={() => handleSelectTrace(tr.trace_id)}
                        className={`flex w-full items-center justify-between rounded-lg border px-3 py-2 text-left ${
                          selectedTrace?.trace_id === tr.trace_id
                            ? 'border-[var(--sage)] bg-[var(--sage-light)]'
                            : 'border-[var(--border-color)] bg-[var(--bg-page)]'
                        }`}
                      >
                        <div>
                          <p className="font-medium text-[var(--text-primary)]">{tr.operation_name}</p>
                          <p className="text-[var(--text-secondary)]">
                            {tr.trace_id} · {formatIsoDate(tr.start_time)}
                          </p>
                        </div>
                        <StatusBadge tone={tr.status === 'ok' ? 'success' : 'error'}>
                          {tr.wall_duration_ms ?? 0} ms
                        </StatusBadge>
                      </button>
                    </li>
                  ))}
                </ul>

                <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-4 text-xs">
                  <p className="font-semibold text-[var(--text-primary)]">Trace Waterfall</p>
                  {selectedTrace ? (
                    <div className="mt-2 space-y-2">
                      <p>
                        Wall: <strong>{selectedTrace.wall_duration_ms ?? 0} ms</strong> · Sum of spans:{' '}
                        <strong>{selectedTrace.total_span_duration_ms ?? 0} ms</strong>
                      </p>
                      {(selectedTrace.spans || []).length === 0 ? (
                        <p className="text-[var(--text-secondary)]">Single top-level operation recorded.</p>
                      ) : (
                        <ul className="space-y-1.5">
                          {selectedTrace.spans.map((sp) => (
                            <li
                              key={sp.span_id}
                              className="rounded border border-[var(--border-color)] bg-[var(--bg-card)] px-2.5 py-1.5"
                            >
                              <div className="flex justify-between">
                                <span className="font-medium">{sp.operation_name}</span>
                                <span className="font-mono">{sp.duration_ms ?? 0} ms</span>
                              </div>
                            </li>
                          ))}
                        </ul>
                      )}
                      <pre className="overflow-auto rounded border border-[var(--border-color)] bg-[var(--bg-card)] p-2 text-[11px]">
                        {JSON.stringify(selectedTrace.metadata, null, 2)}
                      </pre>
                    </div>
                  ) : (
                    <p className="mt-2 text-[var(--text-secondary)]">
                      Select a trace on the left to inspect its waterfall and metadata.
                    </p>
                  )}
                </div>
              </div>
            )}
          </CardContent>
        </Card>
      ) : activeTab === 'evaluation' ? (
        <div className="space-y-4">
          <Card>
            <CardHeader>
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <CardTitle>RAG Evaluation &amp; Reliability Suite</CardTitle>
                  <CardDescription>
                    Deterministic benchmark evaluation ({evalCases.length} cases loaded) — never fabricates scores for missing data.
                  </CardDescription>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  <Select
                    aria-label="Evaluation category filter"
                    value={evalCategory}
                    onChange={(e) => setEvalCategory(e.target.value)}
                    className="w-40"
                  >
                    <option value="">All Categories</option>
                    <option value="retrieval">retrieval</option>
                    <option value="temporal">temporal</option>
                    <option value="multi_source">multi_source</option>
                    <option value="mixed_source">mixed_source</option>
                    <option value="structured_sql">structured_sql</option>
                    <option value="abstention">abstention</option>
                    <option value="quality_warnings">quality_warnings</option>
                    <option value="security">security</option>
                  </Select>
                  {evalCases.length === 0 && (
                    <Button size="sm" variant="outline" onClick={handleSeedBenchmarks} disabled={evalBusy}>
                      Seed 54 Benchmarks
                    </Button>
                  )}
                  <Button size="sm" onClick={handleRunEvaluation} disabled={evalBusy || evalCases.length === 0}>
                    {evalBusy ? 'Running…' : 'Run Evaluation'}
                  </Button>
                </div>
              </div>
            </CardHeader>
            <CardContent className="space-y-4">
              {evalRuns.length === 0 ? (
                <EmptyState
                  title="No evaluation runs recorded yet"
                  description="Seed the 54-case benchmark suite and click Run Evaluation to measure real pass rates."
                />
              ) : (
                <div className="grid gap-4 lg:grid-cols-2">
                  <ul className="space-y-2 text-xs">
                    {evalRuns.map((run) => {
                      const passRate = run.summary?.micro_pass_rate
                      return (
                        <li key={run.run_id}>
                          <button
                            type="button"
                            onClick={() => handleSelectRun(run.run_id)}
                            className={`flex w-full items-center justify-between rounded-lg border px-3 py-2 text-left ${
                              selectedRun?.run_id === run.run_id
                                ? 'border-[var(--sage)] bg-[var(--sage-light)]'
                                : 'border-[var(--border-color)] bg-[var(--bg-page)]'
                            }`}
                          >
                            <div>
                              <p className="font-medium text-[var(--text-primary)]">{run.label || run.run_id}</p>
                              <p className="text-[var(--text-secondary)]">
                                {run.completed_cases}/{run.total_cases} cases · {formatIsoDate(run.started_at)}
                              </p>
                            </div>
                            <StatusBadge tone={run.status === 'completed' ? (passRate >= 0.8 ? 'success' : 'warning') : 'info'}>
                              {passRate != null ? `${(passRate * 100).toFixed(1)}%` : run.status}
                            </StatusBadge>
                          </button>
                        </li>
                      )
                    })}
                  </ul>
                  <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-4 text-xs">
                    <p className="font-semibold text-[var(--text-primary)]">Run Details</p>
                    {selectedRun ? (
                      <div className="mt-2 space-y-2">
                        <p>
                          Passed: <strong>{selectedRun.summary?.passed_count ?? 0}</strong> · Failed:{' '}
                          <strong>{selectedRun.summary?.failed_count ?? 0}</strong> · Partial:{' '}
                          <strong>{selectedRun.summary?.partial_count ?? 0}</strong>
                        </p>
                        <ul className="max-h-64 space-y-1.5 overflow-auto">
                          {(selectedRun.results || []).map((rr) => (
                            <li
                              key={rr.result_id}
                              className="flex items-center justify-between rounded border border-[var(--border-color)] bg-[var(--bg-card)] px-2.5 py-1.5"
                            >
                              <span>
                                <strong>{rr.case_id}</strong> ({rr.category})
                              </span>
                              <StatusBadge tone={rr.status === 'pass' ? 'success' : rr.status === 'partial' ? 'warning' : 'error'}>
                                {rr.status}
                                {rr.score != null ? ` · ${rr.score}` : ''}
                              </StatusBadge>
                            </li>
                          ))}
                        </ul>
                      </div>
                    ) : (
                      <p className="mt-2 text-[var(--text-secondary)]">
                        Select a run to inspect per-case pass/fail scores and trace links.
                      </p>
                    )}
                  </div>
                </div>
              )}
            </CardContent>
          </Card>
        </div>
      ) : (
        <Card>
          <CardHeader>
            <CardTitle>Durable Audit Trail</CardTitle>
            <CardDescription>
              Sanitized operational events without raw document contents, prompts, or secrets.
            </CardDescription>
          </CardHeader>
          <CardContent>
            {auditEvents.length === 0 ? (
              <EmptyState title="No audit events recorded yet" description="System operations will appear here automatically." />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full border-collapse text-left text-xs">
                  <thead>
                    <tr className="border-b border-[var(--border-color)] text-[var(--text-secondary)]">
                      <th className="py-2 pr-3 font-medium">Timestamp</th>
                      <th className="py-2 pr-3 font-medium">Event</th>
                      <th className="py-2 pr-3 font-medium">Target</th>
                      <th className="py-2 pr-3 font-medium">Status</th>
                    </tr>
                  </thead>
                  <tbody>
                    {auditEvents.map((ev) => (
                      <tr key={ev.audit_id} className="border-b border-[var(--border-color)] last:border-b-0">
                        <td className="py-2 pr-3 text-[var(--text-secondary)]">{formatIsoDate(ev.timestamp)}</td>
                        <td className="py-2 pr-3 font-medium">{ev.event_type}</td>
                        <td className="py-2 pr-3 whitespace-pre">{ev.target_label || ev.document_id || '—'}</td>
                        <td className="py-2 pr-3">
                          <StatusBadge tone={ev.status === 'ok' ? 'success' : 'error'}>{ev.status}</StatusBadge>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>
      )}
    </div>
  )
}
