import { useEffect, useState } from 'react'
import {
  Activity,
  ArrowRight,
  BarChart3,
  FolderKanban,
  MessageSquareText,
  RefreshCw,
} from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  MetricCard,
} from '@/components/ui/card'
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
} from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import {
  fetchDocumentHistory,
  fetchHealth,
  fetchQualitySummary,
  fetchStreamingSummary,
  getApiErrorMessage,
} from '@/lib/api'
import { formatIsoDate } from '@/lib/utils'

export function OverviewPage({ onNavigate, onHealthChange }) {
  const [health, setHealth] = useState(null)
  const [recentHistory, setRecentHistory] = useState([])
  const [streamingSummary, setStreamingSummary] = useState(null)
  const [qualitySummary, setQualitySummary] = useState(null)
  const [metricsError, setMetricsError] = useState(false)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')

  async function loadOverview() {
    setLoading(true)
    setError('')
    setMetricsError(false)
    try {
      const [h, hist, sumRes, qRes] = await Promise.all([
        fetchHealth(),
        fetchDocumentHistory(),
        fetchStreamingSummary().catch(() => null),
        fetchQualitySummary().catch(() => null),
      ])
      setHealth(h)
      onHealthChange?.(h)
      if (sumRes) {
        setStreamingSummary(sumRes)
      } else {
        setMetricsError(true)
      }
      if (qRes) {
        setQualitySummary(qRes)
      }
      const sorted = [...(hist.history || [])].sort(
        (a, b) => new Date(b.recorded_at) - new Date(a.recorded_at)
      )
      setRecentHistory(sorted.slice(0, 5))
    } catch (err) {
      onHealthChange?.({ status: 'offline' })
      setError(getApiErrorMessage(err, 'Unable to reach FastAPI backend.'))
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    loadOverview()
  }, [])

  return (
    <div className="space-y-7">
      <PageHeader
        eyebrow="Editorial Knowledge Workspace"
        title="Overview"
        description="Monitor your streaming RAG corpus, versioned documents, and live backend health."
        actions={
          <Button variant="outline" size="sm" onClick={loadOverview} disabled={loading}>
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
            Refresh
          </Button>
        }
      />

      <ErrorBanner message={error} />

      <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <MetricCard
          label="Active Documents"
          value={loading ? '—' : health?.active_documents ?? 0}
          subtitle={loading ? 'Checking…' : `${health?.total_versions ?? 0} total versions`}
        />
        <MetricCard
          label="Indexed Chunks"
          value={loading ? '—' : health?.chroma_chunks ?? 0}
          subtitle="Stored in ChromaDB"
        />
        <MetricCard
          label="FastAPI & Gemini"
          value={loading ? '—' : health?.status === 'ok' ? 'Online' : 'Offline'}
          badge={
            !loading && (
              <StatusBadge tone={health?.gemini_configured ? 'success' : 'warning'}>
                {health?.gemini_configured ? 'Gemini Ready' : 'Key Missing'}
              </StatusBadge>
            )
          }
          subtitle="Verified via GET /health"
        />
        <MetricCard
          label="Kafka Broker"
          value={loading ? '—' : health?.kafka_connected ? 'Connected' : 'Offline'}
          badge={
            !loading && (
              <StatusBadge tone={health?.kafka_connected ? 'success' : 'warning'}>
                {health?.kafka_connected ? 'Port 9092' : 'Stopped'}
              </StatusBadge>
            )
          }
          subtitle="KRaft streaming bus"
        />
      </section>

      <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <MetricCard
          label="Data Health Score"
          value={
            loading
              ? '—'
              : qualitySummary?.average_score != null
                ? `${qualitySummary.average_score}/100`
                : 'Unassessed'
          }
          subtitle={
            qualitySummary
              ? `${qualitySummary.healthy_count} healthy · ${qualitySummary.warning_count + qualitySummary.critical_count} flagged · ${qualitySummary.unassessed_count} unassessed`
              : 'Quality summary unavailable'
          }
        />
        <MetricCard
          label="Open Quality Alerts"
          value={loading ? '—' : qualitySummary?.open_alerts_count ?? 0}
          badge={
            !loading && qualitySummary?.critical_alerts_count > 0 && (
              <StatusBadge tone="error">
                {qualitySummary.critical_alerts_count} Critical
              </StatusBadge>
            )
          }
          subtitle={`${qualitySummary?.quarantined_versions_count ?? 0} quarantined version(s)`}
        />
        <MetricCard
          label="1h Ingestion Rate"
          value={
            loading
              ? '—'
              : metricsError
                ? 'Unavailable'
                : `${streamingSummary?.windows?.['1h']?.events_per_minute ?? 0}/min`
          }
          subtitle={
            metricsError
              ? 'Metrics endpoint offline'
              : `${streamingSummary?.windows?.['1h']?.total_events ?? 0} events in last 1h`
          }
        />
        <MetricCard
          label="Successful (24h)"
          value={
            loading
              ? '—'
              : metricsError
                ? 'Unavailable'
                : streamingSummary?.windows?.['24h']?.successful_ingestion_count ?? 0
          }
          subtitle="Deduplicated ingestions"
        />
        <MetricCard
          label="Avg Latency (1h)"
          value={
            loading
              ? '—'
              : metricsError
                ? 'Unavailable'
                : `${streamingSummary?.windows?.['1h']?.avg_processing_latency_ms ?? 0} ms`
          }
          subtitle={
            metricsError
              ? '—'
              : `P95: ${streamingSummary?.windows?.['1h']?.p95_processing_latency_ms ?? 0} ms`
          }
        />
      </section>

      <section className="grid gap-6 lg:grid-cols-5">
        <Card className="lg:col-span-3">
          <CardHeader>
            <CardTitle>Recent Document Activity</CardTitle>
            <CardDescription>
              Latest versioned ingestion events from SQLite history.
            </CardDescription>
          </CardHeader>
          <CardContent>
            {loading ? (
              <LoadingSkeleton rows={4} />
            ) : recentHistory.length === 0 ? (
              <EmptyState
                title="No document activity yet"
                description="Upload a PDF or TXT document in Data Workspace to begin."
                action={
                  <Button size="sm" onClick={() => onNavigate('workspace')}>
                    Open Data Workspace
                  </Button>
                }
              />
            ) : (
              <ul className="divide-y divide-[var(--border-color)]">
                {recentHistory.map((item) => (
                  <li
                    key={item.version_id}
                    className="flex flex-col gap-2 py-3 sm:flex-row sm:items-center sm:justify-between"
                  >
                    <div className="min-w-0">
                      <p className="truncate text-sm font-medium text-[var(--text-primary)]">
                        {item.source_filename || item.document_name}
                      </p>
                      <p className="text-xs text-[var(--text-secondary)]">
                        v{item.version_number} · {formatIsoDate(item.recorded_at)}
                      </p>
                    </div>
                    <div className="flex items-center gap-2 shrink-0">
                      <StatusBadge tone={item.is_current ? 'success' : 'info'}>
                        {item.is_current ? 'Current' : 'Historical'}
                      </StatusBadge>
                      {item.status === 'deleted' && (
                        <StatusBadge tone="error">Deleted</StatusBadge>
                      )}
                    </div>
                  </li>
                ))}
              </ul>
            )}
          </CardContent>
        </Card>

        <Card className="lg:col-span-2">
          <CardHeader>
            <CardTitle>Quick Navigation</CardTitle>
            <CardDescription>Move directly to any workspace view.</CardDescription>
          </CardHeader>
          <CardContent className="space-y-2.5">
            {[
              { id: 'assistant', label: 'AI Assistant', desc: 'Current & as-of Q&A', icon: MessageSquareText },
              { id: 'workspace', label: 'Data Workspace', desc: 'Upload & manage versions', icon: FolderKanban },
              { id: 'activity', label: 'Live Activity', desc: 'Inspect ingestion events', icon: Activity },
              { id: 'insights', label: 'Data Insights', desc: 'Corpus & version analytics', icon: BarChart3 },
            ].map((nav) => {
              const Icon = nav.icon
              return (
                <button
                  key={nav.id}
                  onClick={() => onNavigate(nav.id)}
                  className="flex w-full items-center justify-between rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3.5 py-2.5 text-left transition-colors hover:border-[var(--sage)] hover:bg-[var(--sage-light)]/50 cursor-pointer"
                >
                  <div className="flex items-center gap-3">
                    <Icon className="h-4 w-4 text-[var(--sage)]" />
                    <div>
                      <p className="text-sm font-medium text-[var(--text-primary)]">{nav.label}</p>
                      <p className="text-xs text-[var(--text-secondary)]">{nav.desc}</p>
                    </div>
                  </div>
                  <ArrowRight className="h-4 w-4 text-[var(--text-secondary)]" />
                </button>
              )
            })}
          </CardContent>
        </Card>
      </section>
    </div>
  )
}

