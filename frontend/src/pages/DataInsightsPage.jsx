import { useEffect, useState } from 'react'
import { RefreshCw } from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { IconButton } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle, MetricCard } from '@/components/ui/card'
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
import { Select } from '@/components/ui/input'
import {
  fetchAnomalies,
  fetchDatasetDiffs,
  fetchDatasets,
  fetchDatasetTrends,
  fetchDocumentHistory,
  fetchHealth,
  fetchQualityAlerts,
  fetchQualitySummary,
  fetchSchemaDrift,
  getApiErrorMessage,
  transitionQualityAlert,
} from '@/lib/api'
import { Button } from '@/components/ui/button'

export function DataInsightsPage() {
  const [health, setHealth] = useState(null)
  const [history, setHistory] = useState([])
  const [datasets, setDatasets] = useState([])
  const [diffs, setDiffs] = useState([])
  const [selectedDocId, setSelectedDocId] = useState('')
  const [trends, setTrends] = useState(null)
  const [qualitySummary, setQualitySummary] = useState(null)
  const [alerts, setAlerts] = useState([])
  const [anomalies, setAnomalies] = useState([])
  const [driftReports, setDriftReports] = useState([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')

  async function loadInsights() {
    setLoading(true)
    setError('')
    try {
      const [h, hist, dsRes, diffsRes, qSum, alRes, anRes, drRes] = await Promise.all([
        fetchHealth(),
        fetchDocumentHistory(),
        fetchDatasets(false).catch(() => ({ datasets: [] })),
        fetchDatasetDiffs({ limit: 25 }).catch(() => ({ diffs: [] })),
        fetchQualitySummary().catch(() => null),
        fetchQualityAlerts({ limit: 30 }).catch(() => ({ alerts: [] })),
        fetchAnomalies({ limit: 30 }).catch(() => ({ anomalies: [] })),
        fetchSchemaDrift({ limit: 25 }).catch(() => ({ drift_reports: [] })),
      ])
      setHealth(h)
      setHistory(hist.history || [])
      const allDs = dsRes.datasets || []
      setDatasets(allDs)
      setDiffs(diffsRes.diffs || [])
      if (qSum) setQualitySummary(qSum)
      setAlerts(alRes.alerts || [])
      setAnomalies(anRes.anomalies || [])
      setDriftReports(drRes.drift_reports || [])
      if (!selectedDocId && allDs.length > 0) {
        setSelectedDocId(allDs[0].document_id)
      }
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to load corpus insights.'))
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    loadInsights()
  }, [])

  useEffect(() => {
    if (!selectedDocId) {
      setTrends(null)
      return
    }
    fetchDatasetTrends(selectedDocId)
      .then((res) => setTrends(res))
      .catch(() => setTrends(null))
  }, [selectedDocId])

  const currentCount = history.filter(
    (h) => h.is_current && h.status === 'active'
  ).length
  const historicalCount = history.filter(
    (h) => !h.is_current && h.status !== 'deleted'
  ).length
  const deletedCount = history.filter((h) => h.status === 'deleted').length

  const versionsByDoc = Object.values(
    history.reduce((acc, rec) => {
      const key = rec.document_name
      if (!acc[key]) {
        acc[key] = { label: key, value: 0, color: 'var(--sage)' }
      }
      acc[key].value += 1
      return acc
    }, {})
  ).sort((a, b) => b.value - a.value)

  return (
    <div className="space-y-7">
      <PageHeader
        eyebrow="Corpus Analytics"
        title="Data Insights"
        description="Real version and storage metrics derived directly from SQLite and ChromaDB."
        actions={
          <IconButton label="Refresh insights" onClick={loadInsights} disabled={loading}>
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
          </IconButton>
        }
      />

      <ErrorBanner message={error} />

      <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <MetricCard
          label="Total Versions"
          value={loading ? '—' : history.length}
          subtitle="All SQLite version records"
        />
        <MetricCard
          label="Current Active"
          value={loading ? '—' : currentCount}
          subtitle="Queryable in current mode"
        />
        <MetricCard
          label="Historical Revisions"
          value={loading ? '—' : historicalCount}
          subtitle="Superseded & preserved"
        />
        <MetricCard
          label="ChromaDB Chunks"
          value={loading ? '—' : health?.chroma_chunks ?? 0}
          subtitle="Total stored vectors"
        />
      </section>

      {loading ? (
        <LoadingSkeleton rows={4} />
      ) : history.length === 0 ? (
        <EmptyState
          title="No analytics available yet"
          description="Ingest documents in Data Workspace to see version distributions."
        />
      ) : (
        <div className="grid gap-6 lg:grid-cols-2">
          <ChartContainer
            title="Version Lifecycle Distribution"
            description="Breakdown of all tracked versions by current temporal state."
          >
            <HorizontalBarChart
              items={[
                { label: 'Current Active', value: currentCount, color: 'var(--status-success)' },
                { label: 'Historical Superseded', value: historicalCount, color: 'var(--status-info)' },
                { label: 'Soft-Deleted', value: deletedCount, color: 'var(--status-error)' },
              ]}
            />
          </ChartContainer>

          <ChartContainer
            title="Versions per Logical Document"
            description="Number of revisions tracked for each logical document."
          >
            <HorizontalBarChart items={versionsByDoc.slice(0, 8)} />
          </ChartContainer>
        </div>
      )}

      {datasets.length > 0 && (
        <section className="space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h2 className="text-base font-semibold text-[var(--text-primary)]">
                Structured Dataset Version Trends &amp; Diffs
              </h2>
              <p className="text-xs text-[var(--text-secondary)]">
                Historical row counts and verified version-to-version changes from SQLite.
              </p>
            </div>
            <Select
              aria-label="Select dataset for trends"
              value={selectedDocId}
              onChange={(e) => setSelectedDocId(e.target.value)}
              className="w-64"
            >
              {Array.from(new Map(datasets.map((d) => [d.document_id, d])).values()).map((d) => (
                <option key={d.document_id} value={d.document_id}>
                  {d.file_name}
                </option>
              ))}
            </Select>
          </div>

          {trends?.versions?.length > 0 && (
            <ChartContainer
              title={`Row Count Across Versions — ${trends.file_name || selectedDocId}`}
              description="Exact SQLite row counts recorded for each dataset version."
            >
              <HorizontalBarChart
                items={trends.versions.map((v) => ({
                  label: `v${v.version_number}${v.sheet_name ? ` (${v.sheet_name})` : ''}`,
                  value: v.row_count,
                  color: v.is_current ? 'var(--sage)' : 'var(--status-info)',
                }))}
              />
            </ChartContainer>
          )}

          {diffs.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle>Recent Dataset Version Diffs</CardTitle>
                <CardDescription>
                  Automated change reports computed upon new structured dataset ingestion.
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                {diffs.slice(0, 6).map((df) => (
                  <div
                    key={df.diff_id}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs"
                  >
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusBadge tone="info" showIcon={false}>
                        v{df.from_version_number ?? '?'} → v{df.to_version_number ?? '?'}
                      </StatusBadge>
                      <span className="font-medium text-[var(--text-primary)]">
                        {df.file_name}{df.sheet_name ? ` (${df.sheet_name})` : ''}
                      </span>
                    </div>
                    <div className="text-[var(--text-secondary)]">
                      +{df.row_changes?.added_count ?? 0} added · -{df.row_changes?.removed_count ?? 0} removed ·{' '}
                      {df.row_changes?.modified_count ?? 'N/A'} modified · {df.comparison_methodology}
                    </div>
                  </div>
                ))}
              </CardContent>
            </Card>
          )}
        </section>
      )}

      {(qualitySummary || alerts.length > 0 || anomalies.length > 0 || driftReports.length > 0) && (
        <section className="space-y-4">
          <div>
            <h2 className="text-base font-semibold text-[var(--text-primary)]">
              Data Quality &amp; Anomaly Intelligence
            </h2>
            <p className="text-xs text-[var(--text-secondary)]">
              Automated quality profiles, schema drift checks, statistical anomalies, and active alerts.
            </p>
          </div>

          {alerts.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle>Quality Alerts ({alerts.length})</CardTitle>
                <CardDescription>
                  Deduplicated alerts with state transitions (open, acknowledged, resolved).
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                {alerts.slice(0, 8).map((al) => (
                  <div
                    key={al.alert_id}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs"
                  >
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusBadge tone={al.severity === 'critical' ? 'error' : 'warning'}>
                        {al.severity}
                      </StatusBadge>
                      <StatusBadge tone="neutral" showIcon={false}>
                        {al.state}
                      </StatusBadge>
                      <span className="font-medium text-[var(--text-primary)]">{al.title}</span>
                    </div>
                    <div className="flex items-center gap-1.5">
                      {al.state === 'open' && (
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            await transitionQualityAlert(al.alert_id, 'acknowledged')
                            loadInsights()
                          }}
                        >
                          Acknowledge
                        </Button>
                      )}
                      {al.state !== 'resolved' && (
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            await transitionQualityAlert(al.alert_id, 'resolved')
                            loadInsights()
                          }}
                        >
                          Resolve
                        </Button>
                      )}
                    </div>
                  </div>
                ))}
              </CardContent>
            </Card>
          )}

          {anomalies.length > 0 && (
            <Card>
              <CardHeader>
                <CardTitle>Detected Statistical Anomalies ({anomalies.length})</CardTitle>
                <CardDescription>
                  Outliers and distribution shifts distinguished from confirmed data errors.
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                {anomalies.slice(0, 8).map((an) => (
                  <div
                    key={an.anomaly_id}
                    className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs space-y-1"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-medium text-[var(--text-primary)]">
                        {an.file_name} {an.column_name ? `· ${an.column_name}` : ''} ({an.anomaly_type})
                      </span>
                      <StatusBadge tone="info" showIcon={false}>
                        {an.method}
                      </StatusBadge>
                    </div>
                    <p className="text-[var(--text-secondary)]">
                      {an.details?.explanation}
                    </p>
                  </div>
                ))}
              </CardContent>
            </Card>
          )}
        </section>
      )}
    </div>
  )
}

