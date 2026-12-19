import { useCallback, useEffect, useRef, useState } from 'react'
import { Pause, Play, RefreshCw } from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { Button, IconButton } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle, MetricCard } from '@/components/ui/card'
import {
  ChartContainer,
  HorizontalBarChart,
} from '@/components/ui/chart-container'
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
} from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import { SearchBar, Select } from '@/components/ui/input'
import { ExpandablePanel } from '@/components/ui/overlay'
import {
  fetchDocumentHistory,
  fetchHealth,
  fetchStreamingEvents,
  fetchStreamingSummary,
  fetchStreamingTimeseries,
  getApiErrorMessage,
} from '@/lib/api'
import { formatIsoDate } from '@/lib/utils'

export function LiveActivityPage() {
  const [health, setHealth] = useState(null)
  const [events, setEvents] = useState([])
  const [streamingEvents, setStreamingEvents] = useState([])
  const [summary, setSummary] = useState(null)
  const [timeseries, setTimeseries] = useState([])
  const [selectedWindow, setSelectedWindow] = useState('1h')
  const [windowType, setWindowType] = useState('tumbling')
  const [search, setSearch] = useState('')
  const [statusFilter, setStatusFilter] = useState('all')
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [autoRefresh, setAutoRefresh] = useState(false)
  const inFlightRef = useRef(false)

  const windowLookback = selectedWindow === '5m' ? 15 : selectedWindow === '24h' ? 1440 : 60
  const bucketMinutes = selectedWindow === '5m' ? 1 : selectedWindow === '24h' ? 120 : 10

  const loadActivity = useCallback(async ({ silent = false } = {}) => {
    if (inFlightRef.current) return
    inFlightRef.current = true
    if (!silent) setLoading(true)
    setError('')
    try {
      const [h, hist, sumRes, tsRes, evtRes] = await Promise.all([
        fetchHealth(),
        fetchDocumentHistory(),
        fetchStreamingSummary().catch(() => null),
        fetchStreamingTimeseries({
          windowType,
          lookbackMinutes: windowLookback,
          bucketMinutes,
        }).catch(() => null),
        fetchStreamingEvents({ limit: 50 }).catch(() => null),
      ])
      setHealth(h)
      const sorted = [...(hist.history || [])].sort(
        (a, b) => new Date(b.recorded_at) - new Date(a.recorded_at)
      )
      setEvents(sorted)
      if (sumRes) setSummary(sumRes)
      if (tsRes) setTimeseries(tsRes.buckets || [])
      if (evtRes) setStreamingEvents(evtRes.events || [])
    } catch (err) {
      setError(getApiErrorMessage(err, 'Unable to load activity log.'))
    } finally {
      inFlightRef.current = false
      if (!silent) setLoading(false)
    }
  }, [windowType, windowLookback, bucketMinutes])

  useEffect(() => {
    loadActivity()
  }, [loadActivity])

  useEffect(() => {
    if (!autoRefresh) return undefined
    const timerId = setInterval(() => {
      loadActivity({ silent: true })
    }, 5000)
    return () => clearInterval(timerId)
  }, [autoRefresh, loadActivity])

  const filtered = events.filter((item) => {
    const matchesSearch =
      !search.trim() ||
      (item.source_filename || item.document_name)
        .toLowerCase()
        .includes(search.toLowerCase()) ||
      item.version_id.toLowerCase().includes(search.toLowerCase())
    const matchesStatus =
      statusFilter === 'all' ||
      (statusFilter === 'current' && item.is_current) ||
      (statusFilter === 'historical' && !item.is_current && item.status !== 'deleted') ||
      (statusFilter === 'deleted' && item.status === 'deleted')
    return matchesSearch && matchesStatus
  })

  return (
    <div className="space-y-7">
      <PageHeader
        eyebrow="Streaming & Ingestion Log"
        title="Live Activity"
        description="Inspect recorded document ingestion events and live Kafka broker connectivity."
        actions={
          <div className="flex items-center gap-2">
            <Button
              variant={autoRefresh ? 'primary' : 'outline'}
              size="sm"
              onClick={() => setAutoRefresh((prev) => !prev)}
              aria-pressed={autoRefresh}
            >
              {autoRefresh ? (
                <Pause className="h-3.5 w-3.5" />
              ) : (
                <Play className="h-3.5 w-3.5" />
              )}
              {autoRefresh ? 'Auto-refresh: On (5s)' : 'Auto-refresh: Off'}
            </Button>
            <IconButton
              label="Refresh activity"
              onClick={() => loadActivity()}
              disabled={loading}
            >
              <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
            </IconButton>
          </div>
        }
      />

      <ErrorBanner message={error} />

      <div className="flex flex-wrap items-center gap-3">
        <StatusBadge tone={health?.status === 'ok' ? 'success' : 'error'}>
          FastAPI: {health?.status === 'ok' ? 'Online' : 'Offline'}
        </StatusBadge>
        <StatusBadge tone={health?.kafka_connected ? 'success' : 'warning'}>
          Kafka Broker: {health?.kafka_connected ? 'Connected (localhost:9092)' : 'Offline'}
        </StatusBadge>
        <StatusBadge tone="info">
          {events.length} Recorded Version Events
        </StatusBadge>
        <div className="ml-auto flex flex-wrap items-center gap-2">
          <Select
            aria-label="Rolling window"
            value={selectedWindow}
            onChange={(e) => setSelectedWindow(e.target.value)}
            className="w-28"
          >
            <option value="5m">Window: 5m</option>
            <option value="1h">Window: 1h</option>
            <option value="24h">Window: 24h</option>
          </Select>
          <Select
            aria-label="Window type"
            value={windowType}
            onChange={(e) => setWindowType(e.target.value)}
            className="w-32"
          >
            <option value="tumbling">Tumbling</option>
            <option value="sliding">Sliding</option>
          </Select>
        </div>
      </div>

      {summary && (
        <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
          <MetricCard
            label={`Events (${selectedWindow})`}
            value={summary.windows?.[selectedWindow]?.total_events ?? 0}
            subtitle={`${summary.windows?.[selectedWindow]?.events_per_minute ?? 0} events/min`}
          />
          <MetricCard
            label="Successful Ingestions"
            value={summary.windows?.[selectedWindow]?.successful_ingestion_count ?? 0}
            subtitle={`${summary.windows?.[selectedWindow]?.unchanged_count ?? 0} unchanged skips`}
          />
          <MetricCard
            label="Avg / P95 Latency"
            value={`${summary.windows?.[selectedWindow]?.avg_processing_latency_ms ?? 0} ms`}
            subtitle={`P95: ${summary.windows?.[selectedWindow]?.p95_processing_latency_ms ?? 0} ms · Max: ${summary.windows?.[selectedWindow]?.max_processing_latency_ms ?? 0} ms`}
          />
          <MetricCard
            label="Retries / Failures / Dups"
            value={`${summary.windows?.[selectedWindow]?.retry_count ?? 0} / ${(summary.windows?.[selectedWindow]?.failed_count ?? 0) + (summary.windows?.[selectedWindow]?.dlq_count ?? 0)} / ${summary.windows?.[selectedWindow]?.duplicate_skip_count ?? 0}`}
            subtitle={`Failure rate: ${((summary.windows?.[selectedWindow]?.failure_rate ?? 0) * 100).toFixed(1)}%`}
          />
        </section>
      )}

      {timeseries.length > 0 && (
        <div className="grid gap-6 lg:grid-cols-2">
          <ChartContainer
            title={`Windowed Throughput (${windowType})`}
            description={`Events per ${bucketMinutes}m bucket over the last ${windowLookback}m.`}
          >
            <HorizontalBarChart
              items={timeseries.slice(-6).map((b) => ({
                label: new Date(b.bucket_end).toLocaleTimeString([], {
                  hour: '2-digit',
                  minute: '2-digit',
                }),
                value: b.event_count,
                color: 'var(--sage)',
              }))}
            />
          </ChartContainer>
          <ChartContainer
            title="Windowed Avg Latency (ms)"
            description="Processing duration across recent time buckets."
          >
            <HorizontalBarChart
              items={timeseries.slice(-6).map((b) => ({
                label: new Date(b.bucket_end).toLocaleTimeString([], {
                  hour: '2-digit',
                  minute: '2-digit',
                }),
                value: Math.round(b.avg_latency_ms),
                color: 'var(--terracotta)',
              }))}
            />
          </ChartContainer>
        </div>
      )}

      {streamingEvents.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>Recent Streaming &amp; Upload Events</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2">
            {streamingEvents.slice(0, 8).map((ev) => (
              <div
                key={ev.event_id}
                className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs"
              >
                <div className="flex flex-wrap items-center gap-2">
                  <StatusBadge
                    tone={
                      ev.ingestion_status === 'success'
                        ? 'success'
                        : ev.ingestion_status === 'failed' || ev.ingestion_status === 'dlq'
                          ? 'error'
                          : 'neutral'
                    }
                  >
                    {ev.ingestion_status}
                  </StatusBadge>
                  <span className="font-medium text-[var(--text-primary)]">
                    {ev.source_filename}
                  </span>
                  <span className="text-[var(--text-secondary)]">
                    {ev.event_type} · {ev.ingestion_source}
                  </span>
                </div>
                <div className="flex items-center gap-3 text-[var(--text-secondary)]">
                  <span>{ev.processing_duration_ms} ms</span>
                  {ev.retries > 0 && <span>{ev.retries} retries</span>}
                  <span>{formatIsoDate(ev.processing_timestamp)}</span>
                </div>
              </div>
            ))}
          </CardContent>
        </Card>
      )}

      <Card>
        <CardHeader className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <CardTitle>Ingestion &amp; Version Events</CardTitle>
          <div className="flex flex-wrap gap-2">
            <SearchBar
              placeholder="Search file or version ID…"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              className="w-56"
            />
            <Select
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
              className="w-40"
            >
              <option value="all">All States</option>
              <option value="current">Current Only</option>
              <option value="historical">Historical Only</option>
              <option value="deleted">Deleted Only</option>
            </Select>
          </div>
        </CardHeader>
        <CardContent className="space-y-3">
          {loading ? (
            <LoadingSkeleton rows={4} />
          ) : filtered.length === 0 ? (
            <EmptyState
              title="No matching activity"
              description="Adjust your search or status filter to view recorded events."
            />
          ) : (
            filtered.map((ev) => (
              <ExpandablePanel
                key={ev.version_id}
                title={`${ev.source_filename || ev.document_name} · v${ev.version_number}`}
                subtitle={`Recorded ${formatIsoDate(ev.recorded_at)} · ${
                  ev.status === 'deleted'
                    ? 'Soft-deleted'
                    : ev.is_current
                    ? 'Current active version'
                    : 'Historical superseded version'
                }`}
              >
                <div className="grid gap-2 sm:grid-cols-2">
                  <p>
                    <span className="text-[var(--text-secondary)]">Version ID: </span>
                    <span className="font-mono">{ev.version_id}</span>
                  </p>
                  <p>
                    <span className="text-[var(--text-secondary)]">Logical Doc ID: </span>
                    <span className="font-mono">{ev.document_id}</span>
                  </p>
                  <p>
                    <span className="text-[var(--text-secondary)]">Valid From: </span>
                    {formatIsoDate(ev.valid_from)}
                  </p>
                  <p>
                    <span className="text-[var(--text-secondary)]">Valid To: </span>
                    {formatIsoDate(ev.valid_to)}
                  </p>
                  <p className="sm:col-span-2">
                    <span className="text-[var(--text-secondary)]">Content Hash: </span>
                    <span className="font-mono break-all">{ev.content_hash}</span>
                  </p>
                </div>
              </ExpandablePanel>
            ))
          )}
        </CardContent>
      </Card>
    </div>
  )
}

