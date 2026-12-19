import axios from 'axios'

const DEFAULT_API_BASE_URL =
  import.meta.env.VITE_API_BASE_URL?.trim() || 'http://localhost:8000'

const STORAGE_KEY = 'archivum_api_base_url'

export function getApiBaseUrl() {
  try {
    return localStorage.getItem(STORAGE_KEY)?.trim() || DEFAULT_API_BASE_URL
  } catch {
    return DEFAULT_API_BASE_URL
  }
}

export function setApiBaseUrl(url) {
  const cleaned = (url || '').trim().replace(/\/+$/, '') || DEFAULT_API_BASE_URL
  try {
    localStorage.setItem(STORAGE_KEY, cleaned)
  } catch {
    // ignore storage errors
  }
  apiClient.defaults.baseURL = cleaned
  return cleaned
}

export function resetApiBaseUrl() {
  try {
    localStorage.removeItem(STORAGE_KEY)
  } catch {
    // ignore
  }
  apiClient.defaults.baseURL = DEFAULT_API_BASE_URL
  return DEFAULT_API_BASE_URL
}

export const API_BASE_URL = getApiBaseUrl()

export const apiClient = axios.create({
  baseURL: API_BASE_URL,
  timeout: 60000,
})

export function getApiErrorMessage(err, fallback = 'Request failed') {
  if (err?.response?.data?.detail) {
    return typeof err.response.data.detail === 'string'
      ? err.response.data.detail
      : JSON.stringify(err.response.data.detail)
  }
  if (err?.message) return err.message
  return fallback
}

export async function fetchHealth() {
  const { data } = await apiClient.get('/health')
  return data
}

export async function fetchDocuments() {
  const { data } = await apiClient.get('/documents')
  return data
}

export async function fetchDocumentHistory(documentName = '') {
  const params = documentName.trim() ? { document_name: documentName.trim() } : {}
  const { data } = await apiClient.get('/documents/history', { params })
  return data
}

export async function fetchDatasets(currentOnly = true) {
  const { data } = await apiClient.get('/datasets', {
    params: { current_only: currentOnly },
  })
  return data
}

export async function fetchDatasetSchema(datasetId) {
  const { data } = await apiClient.get(`/datasets/${datasetId}/schema`)
  return data
}

export async function uploadDocument({ file, validFrom, logicalDocId }) {
  const formData = new FormData()
  formData.append('file', file)
  if (validFrom?.trim()) {
    formData.append('valid_from', validFrom.trim())
  }
  if (logicalDocId?.trim()) {
    formData.append('logical_doc_id', logicalDocId.trim())
  }
  const { data } = await apiClient.post('/documents/upload', formData, {
    headers: { 'Content-Type': 'multipart/form-data' },
  })
  return data
}

export async function queryCurrent(payload, config = {}) {
  const { data } = await apiClient.post('/query', payload, config)
  return data
}

export async function queryHistorical(payload, config = {}) {
  const { data } = await apiClient.post('/query/historical', payload, config)
  return data
}

export async function fetchStreamingSummary(timeAxis = 'processing') {
  const { data } = await apiClient.get('/analytics/streaming/summary', {
    params: { time_axis: timeAxis },
  })
  return data
}

export async function fetchStreamingTimeseries({
  windowType = 'tumbling',
  lookbackMinutes = 60,
  bucketMinutes = 5,
  timeAxis = 'processing',
} = {}) {
  const { data } = await apiClient.get('/analytics/streaming/timeseries', {
    params: {
      window_type: windowType,
      lookback_minutes: lookbackMinutes,
      bucket_minutes: bucketMinutes,
      time_axis: timeAxis,
    },
  })
  return data
}

export async function fetchStreamingEvents({
  limit = 50,
  status,
  ingestionSource,
} = {}) {
  const params = { limit }
  if (status) params.status = status
  if (ingestionSource) params.ingestion_source = ingestionSource
  const { data } = await apiClient.get('/analytics/streaming/events', { params })
  return data
}

export async function fetchDatasetDiffs({
  documentId,
  toVersionId,
  limit = 50,
} = {}) {
  const params = { limit }
  if (documentId) params.document_id = documentId
  if (toVersionId) params.to_version_id = toVersionId
  const { data } = await apiClient.get('/datasets/diffs', { params })
  return data
}

export async function fetchDatasetVersions(documentId) {
  const { data } = await apiClient.get(`/datasets/${documentId}/versions`)
  return data
}

export async function fetchDatasetTrends(documentId) {
  const { data } = await apiClient.get(`/datasets/${documentId}/trends`)
  return data
}

export async function fetchQualitySummary() {
  const { data } = await apiClient.get('/quality/summary')
  return data
}

export async function fetchQualityReports({ documentId, status, limit = 100 } = {}) {
  const params = { limit }
  if (documentId) params.document_id = documentId
  if (status) params.status = status
  const { data } = await apiClient.get('/quality/reports', { params })
  return data
}

export async function fetchQualityTrends(documentId) {
  const { data } = await apiClient.get(`/quality/reports/${documentId}/trends`)
  return data
}

export async function fetchSchemaDrift({ documentId, toVersionId, limit = 50 } = {}) {
  const params = { limit }
  if (documentId) params.document_id = documentId
  if (toVersionId) params.to_version_id = toVersionId
  const { data } = await apiClient.get('/quality/drift', { params })
  return data
}

export async function fetchAnomalies({ documentId, versionId, severity, limit = 100 } = {}) {
  const params = { limit }
  if (documentId) params.document_id = documentId
  if (versionId) params.version_id = versionId
  if (severity) params.severity = severity
  const { data } = await apiClient.get('/quality/anomalies', { params })
  return data
}

export async function fetchQualityAlerts({ documentId, state, severity, limit = 100 } = {}) {
  const params = { limit }
  if (documentId) params.document_id = documentId
  if (state) params.state = state
  if (severity) params.severity = severity
  const { data } = await apiClient.get('/quality/alerts', { params })
  return data
}

export async function transitionQualityAlert(alertId, state, note = '') {
  const { data } = await apiClient.post(`/quality/alerts/${alertId}/transition`, {
    state,
    note: note || null,
  })
  return data
}

export async function fetchQuarantinedVersions() {
  const { data } = await apiClient.get('/quality/quarantine')
  return data
}

export async function reviewQuarantinedVersion(versionId, action, note = '') {
  const { data } = await apiClient.post(`/quality/quarantine/${versionId}/review`, {
    action,
    note: note || null,
  })
  return data
}

export async function triggerQualityBackfill() {
  const { data } = await apiClient.post('/quality/backfill')
  return data
}

export async function fetchTrashedDocuments() {
  const { data } = await apiClient.get('/documents/trash')
  return data
}

export async function softDeleteDocument(documentId) {
  const { data } = await apiClient.delete(`/documents/${documentId}`)
  return data
}

export async function restoreDocument(documentId) {
  const { data } = await apiClient.post(`/documents/${documentId}/restore`)
  return data
}

export async function permanentlyDeleteDocument(documentId) {
  const { data } = await apiClient.delete(`/documents/${documentId}/permanent`, {
    params: { confirm: true },
  })
  return data
}

export async function softDeleteVersion(versionId, promotePrevious = false) {
  const { data } = await apiClient.delete(`/documents/versions/${versionId}`, {
    params: { promote_previous: promotePrevious },
  })
  return data
}

export async function restoreVersion(versionId) {
  const { data } = await apiClient.post(`/documents/versions/${versionId}/restore`)
  return data
}

export async function permanentlyDeleteVersion(versionId) {
  const { data } = await apiClient.delete(`/documents/versions/${versionId}/permanent`, {
    params: { confirm: true },
  })
  return data
}

export async function bulkDeleteDocuments({
  documentIds = [],
  versionIds = [],
  permanent = false,
  confirm = false,
}) {
  const { data } = await apiClient.post('/documents/bulk-delete', {
    document_ids: documentIds,
    version_ids: versionIds,
    permanent,
    confirm,
  })
  return data
}

// Phase 10 — Data Lineage & Observability
export async function fetchObservabilityHealth() {
  const { data } = await apiClient.get('/observability/health')
  return data
}

export async function fetchLineageGraph({
  documentId,
  versionId,
  datasetId,
  traceId,
  rootNodeId,
  direction = 'both',
  maxDepth = 4,
  maxNodes = 80,
} = {}) {
  const params = { direction, max_depth: maxDepth, max_nodes: maxNodes }
  if (documentId) params.document_id = documentId
  if (versionId) params.version_id = versionId
  if (datasetId) params.dataset_id = datasetId
  if (traceId) params.trace_id = traceId
  if (rootNodeId) params.root_node_id = rootNodeId
  const { data } = await apiClient.get('/observability/lineage', { params })
  return data
}

export async function fetchTraces({ traceType, status, documentId, limit = 50, offset = 0 } = {}) {
  const params = { limit, offset }
  if (traceType) params.trace_type = traceType
  if (status) params.status = status
  if (documentId) params.document_id = documentId
  const { data } = await apiClient.get('/observability/traces', { params })
  return data
}

export async function fetchTraceDetail(traceId) {
  const { data } = await apiClient.get(`/observability/traces/${traceId}`)
  return data
}

export async function fetchKafkaObservability() {
  const { data } = await apiClient.get('/observability/kafka')
  return data
}

export async function fetchPerformanceSummary(windowMinutes = 60) {
  const { data } = await apiClient.get('/observability/performance', {
    params: { window_minutes: windowMinutes },
  })
  return data
}

export async function fetchAuditEvents({ eventType, documentId, status, limit = 100, offset = 0 } = {}) {
  const params = { limit, offset }
  if (eventType) params.event_type = eventType
  if (documentId) params.document_id = documentId
  if (status) params.status = status
  const { data } = await apiClient.get('/observability/audit', { params })
  return data
}

export async function fetchRecoverableOperations({ status, limit = 100 } = {}) {
  const params = { limit }
  if (status) params.status = status
  const { data } = await apiClient.get('/observability/operations', { params })
  return data
}

export async function triggerLeaseRecovery() {
  const { data } = await apiClient.post('/observability/operations/recover')
  return data
}

// Phase 11 — RAG Evaluation & Reliability
export async function fetchEvaluationBenchmarks({ category, assistantMode, enabledOnly = false } = {}) {
  const params = { enabled_only: enabledOnly }
  if (category) params.category = category
  if (assistantMode) params.assistant_mode = assistantMode
  const { data } = await apiClient.get('/evaluation/benchmarks', { params })
  return data
}

export async function seedEvaluationBenchmarks() {
  const { data } = await apiClient.post('/evaluation/benchmarks/seed')
  return data
}

export async function runEvaluationSuite({ category, label, limit = 100 } = {}) {
  const { data } = await apiClient.post('/evaluation/runs', {
    category: category || null,
    label: label || null,
    limit,
  })
  return data
}

export async function fetchEvaluationRuns(limit = 30) {
  const { data } = await apiClient.get('/evaluation/runs', { params: { limit } })
  return data
}

export async function fetchEvaluationRunDetail(runId) {
  const { data } = await apiClient.get(`/evaluation/runs/${runId}`)
  return data
}

export async function compareEvaluationRuns(baselineRunId, candidateRunId, regressionThreshold = 0.05) {
  const { data } = await apiClient.get('/evaluation/compare', {
    params: {
      baseline_run_id: baselineRunId,
      candidate_run_id: candidateRunId,
      regression_threshold: regressionThreshold,
    },
  })
  return data
}

export { DEFAULT_API_BASE_URL }

