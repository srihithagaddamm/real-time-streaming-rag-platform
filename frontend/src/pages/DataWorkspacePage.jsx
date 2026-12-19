import { useEffect, useState } from 'react'
import { AlertTriangle, Database, FileText, History, RefreshCw, RotateCcw, Trash2, Upload } from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { Button, IconButton } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { DataTable } from '@/components/ui/data-table'
import {
  EmptyState,
  ErrorBanner,
  LoadingSkeleton,
  NotificationBanner,
} from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import { Input, SearchBar } from '@/components/ui/input'
import { ExpandablePanel, Tooltip } from '@/components/ui/overlay'
import { Tabs } from '@/components/ui/tabs'
import {
  bulkDeleteDocuments,
  fetchDatasetDiffs,
  fetchDatasets,
  fetchDocumentHistory,
  fetchDocuments,
  fetchQualityReports,
  fetchQuarantinedVersions,
  fetchSchemaDrift,
  fetchTrashedDocuments,
  getApiErrorMessage,
  permanentlyDeleteDocument,
  permanentlyDeleteVersion,
  restoreDocument,
  restoreVersion,
  reviewQuarantinedVersion,
  softDeleteDocument,
  softDeleteVersion,
  triggerQualityBackfill,
  uploadDocument,
} from '@/lib/api'
import { formatIsoDate } from '@/lib/utils'

export function DataWorkspacePage() {
  const [activeTab, setActiveTab] = useState('library')
  const [documents, setDocuments] = useState([])
  const [datasets, setDatasets] = useState([])
  const [datasetDiffs, setDatasetDiffs] = useState([])
  const [qualityReports, setQualityReports] = useState([])
  const [quarantinedVersions, setQuarantinedVersions] = useState([])
  const [trashedDocs, setTrashedDocs] = useState([])
  const [trashedVersions, setTrashedVersions] = useState([])
  const [driftReports, setDriftReports] = useState([])
  const [history, setHistory] = useState([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [historySearch, setHistorySearch] = useState('')
  const [trashSearch, setTrashSearch] = useState('')
  const [selectedDocIds, setSelectedDocIds] = useState([])
  const [confirmModal, setConfirmModal] = useState(null)
  const [confirmBusy, setConfirmBusy] = useState(false)
  const [actionNotice, setActionNotice] = useState('')
  const [actionError, setActionError] = useState('')

  const [selectedFile, setSelectedFile] = useState(null)
  const [validFrom, setValidFrom] = useState('')
  const [logicalDocId, setLogicalDocId] = useState('')
  const [uploading, setUploading] = useState(false)
  const [uploadError, setUploadError] = useState('')
  const [uploadNotice, setUploadNotice] = useState('')

  async function loadWorkspace(docFilter = historySearch) {
    setLoading(true)
    setError('')
    try {
      const [docsRes, dsetsRes, histRes, diffsRes, qRes, quarRes, drRes, trashRes] = await Promise.all([
        fetchDocuments(),
        fetchDatasets(true),
        fetchDocumentHistory(docFilter),
        fetchDatasetDiffs({ limit: 50 }).catch(() => ({ diffs: [] })),
        fetchQualityReports({ limit: 200 }).catch(() => ({ reports: [] })),
        fetchQuarantinedVersions().catch(() => ({ versions: [] })),
        fetchSchemaDrift({ limit: 50 }).catch(() => ({ drift_reports: [] })),
        fetchTrashedDocuments().catch(() => ({ documents: [], deleted_versions: [] })),
      ])
      setDocuments(docsRes.documents || [])
      setDatasets(dsetsRes.datasets || [])
      setHistory(histRes.history || [])
      setDatasetDiffs(diffsRes.diffs || [])
      setQualityReports(qRes.reports || [])
      setQuarantinedVersions(quarRes.versions || [])
      setDriftReports(drRes.drift_reports || [])
      setTrashedDocs(trashRes.documents || [])
      setTrashedVersions(trashRes.deleted_versions || [])
      setSelectedDocIds((prev) =>
        prev.filter((id) => (docsRes.documents || []).some((d) => d.document_id === id))
      )
    } catch (err) {
      setError(getApiErrorMessage(err, 'Failed to load workspace data.'))
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    loadWorkspace('')
  }, [])

  async function handleUpload(e) {
    e.preventDefault()
    if (!selectedFile) {
      setUploadError('Please select a .pdf, .txt, .csv, .xlsx, or .json file first.')
      return
    }
    setUploading(true)
    setUploadError('')
    setUploadNotice('')
    try {
      const res = await uploadDocument({
        file: selectedFile,
        validFrom,
        logicalDocId,
      })
      setUploadNotice(
        `${res.message} (${res.kafka_event_published ? 'Kafka event published' : 'Direct ingest'})`
      )
      setSelectedFile(null)
      setValidFrom('')
      setLogicalDocId('')
      e.target.reset()
      await loadWorkspace()
    } catch (err) {
      setUploadError(getApiErrorMessage(err, 'Document upload failed.'))
    } finally {
      setUploading(false)
    }
  }

  function hasSimilarNamedSibling(targetName, targetDocId) {
    const normalized = (targetName || '').replace(/\s+/g, '').toLowerCase()
    return documents.some(
      (d) =>
        d.document_id !== targetDocId &&
        (d.source_filename || d.document_name || '').replace(/\s+/g, '').toLowerCase() === normalized
    )
  }

  function toggleDocSelection(documentId) {
    setSelectedDocIds((prev) =>
      prev.includes(documentId)
        ? prev.filter((id) => id !== documentId)
        : [...prev, documentId]
    )
  }

  function toggleSelectAllDocs() {
    if (selectedDocIds.length === documents.length) {
      setSelectedDocIds([])
    } else {
      setSelectedDocIds(documents.map((d) => d.document_id))
    }
  }

  async function executeConfirmAction() {
    if (!confirmModal) return
    setConfirmBusy(true)
    setActionError('')
    setActionNotice('')
    try {
      const msg = await confirmModal.onConfirm()
      setConfirmModal(null)
      if (msg) setActionNotice(msg)
      await loadWorkspace()
    } catch (err) {
      setActionError(getApiErrorMessage(err, 'Action failed.'))
    } finally {
      setConfirmBusy(false)
    }
  }

  const activeColumns = [
    {
      key: 'select',
      label: (
        <input
          type="checkbox"
          aria-label="Select all active documents"
          checked={documents.length > 0 && selectedDocIds.length === documents.length}
          onChange={toggleSelectAllDocs}
          className="h-3.5 w-3.5 accent-[var(--sage)] cursor-pointer"
        />
      ),
      render: (doc) => (
        <input
          type="checkbox"
          aria-label={`Select ${doc.source_filename || doc.document_name}`}
          checked={selectedDocIds.includes(doc.document_id)}
          onChange={() => toggleDocSelection(doc.document_id)}
          className="h-3.5 w-3.5 accent-[var(--sage)] cursor-pointer"
        />
      ),
    },
    {
      key: 'document_name',
      label: 'Document',
      render: (doc) => (
        <div className="flex items-center gap-2.5">
          <FileText className="h-4 w-4 text-[var(--sage)] shrink-0" />
          <div>
            <p className="font-medium text-[var(--text-primary)] whitespace-pre">
              {doc.source_filename || doc.document_name}
            </p>
            {doc.source_filename !== doc.document_name && (
              <p className="text-xs text-[var(--text-secondary)]">
                Logical: {doc.document_name}
              </p>
            )}
          </div>
        </div>
      ),
    },
    {
      key: 'document_id',
      label: 'Logical ID',
      render: (doc) => (
        <span className="font-mono text-xs text-[var(--text-secondary)]">
          {doc.document_id}
        </span>
      ),
    },
    {
      key: 'current_version',
      label: 'Version',
      render: (doc) => <StatusBadge tone="success">v{doc.current_version}</StatusBadge>,
    },
    {
      key: 'valid_from',
      label: 'Valid From',
      render: (doc) => (
        <span className="text-xs text-[var(--text-secondary)]">
          {formatIsoDate(doc.valid_from)}
        </span>
      ),
    },
    {
      key: 'actions',
      label: 'Actions',
      render: (doc) => {
        const displayName = doc.source_filename || doc.document_name
        const similarWarning = hasSimilarNamedSibling(displayName, doc.document_id)
        return (
          <div className="flex flex-wrap gap-1.5">
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                setHistorySearch(doc.document_id)
                setActiveTab('history')
                loadWorkspace(doc.document_id)
              }}
            >
              History
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={() =>
                setConfirmModal({
                  title: 'Move Document to Trash',
                  filename: displayName,
                  documentId: doc.document_id,
                  scopeText: 'All active and historical versions of this logical document will be soft-deleted and excluded from normal retrieval and SQL analysis. You can restore it later from Trash.',
                  permanent: false,
                  similarWarning,
                  onConfirm: async () => {
                    await softDeleteDocument(doc.document_id)
                    return `Moved '${displayName}' (${doc.document_id}) to Trash.`
                  },
                })
              }
            >
              Move to Trash
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={() =>
                setConfirmModal({
                  title: 'Permanently Delete Document',
                  filename: displayName,
                  documentId: doc.document_id,
                  scopeText: 'All versions, SQLite dataset tables, ChromaDB chunks, quality reports, and managed files for this document will be permanently removed. Associated historical content will no longer be available.',
                  permanent: true,
                  similarWarning,
                  onConfirm: async () => {
                    await permanentlyDeleteDocument(doc.document_id)
                    return `Permanently deleted '${displayName}' (${doc.document_id}).`
                  },
                })
              }
            >
              Delete Permanently
            </Button>
          </div>
        )
      },
    },
  ]

  const historyColumns = [
    {
      key: 'document_name',
      label: 'Document & File',
      render: (rec) => (
        <div>
          <p className="font-medium text-[var(--text-primary)] whitespace-pre">{rec.document_name}</p>
          <p className="text-xs text-[var(--text-secondary)]">
            {rec.document_id}
            {rec.source_filename !== rec.document_name
              ? ` · file: ${rec.source_filename}`
              : ''}
          </p>
        </div>
      ),
    },
    {
      key: 'version_number',
      label: 'Version',
      render: (rec) => (
        <span className="font-mono text-xs text-[var(--text-primary)]">
          v{rec.version_number}
        </span>
      ),
    },
    {
      key: 'state',
      label: 'Status',
      render: (rec) => (
        <div className="flex flex-wrap gap-1.5">
          <StatusBadge tone={rec.is_current ? 'success' : 'info'}>
            {rec.is_current ? 'Current' : 'Historical'}
          </StatusBadge>
          {rec.status === 'deleted' && <StatusBadge tone="error">Deleted</StatusBadge>}
          {rec.status === 'quarantined' && <StatusBadge tone="warning">Quarantined</StatusBadge>}
        </div>
      ),
    },
    {
      key: 'valid_from',
      label: 'Valid From',
      render: (rec) => (
        <span className="text-xs text-[var(--text-secondary)]">
          {formatIsoDate(rec.valid_from)}
        </span>
      ),
    },
    {
      key: 'valid_to',
      label: 'Valid To',
      render: (rec) => (
        <span className="text-xs text-[var(--text-secondary)]">
          {formatIsoDate(rec.valid_to)}
        </span>
      ),
    },
    {
      key: 'actions',
      label: 'Actions',
      render: (rec) => (
        <div className="flex flex-wrap gap-1.5">
          {rec.status !== 'deleted' ? (
            <Button
              variant="outline"
              size="sm"
              onClick={() =>
                setConfirmModal({
                  title: `Move Version v${rec.version_number} to Trash`,
                  filename: rec.source_filename || rec.document_name,
                  documentId: rec.document_id,
                  versionId: rec.version_id,
                  scopeText: `Only version v${rec.version_number} (${rec.version_id}) will be moved to Trash. Other versions of this document will remain intact.`,
                  permanent: false,
                  similarWarning: hasSimilarNamedSibling(
                    rec.source_filename || rec.document_name,
                    rec.document_id
                  ),
                  onConfirm: async () => {
                    await softDeleteVersion(rec.version_id, false)
                    return `Moved version v${rec.version_number} of '${rec.document_name}' to Trash.`
                  },
                })
              }
            >
              Move to Trash
            </Button>
          ) : (
            <>
              <Button
                variant="outline"
                size="sm"
                onClick={async () => {
                  setActionError('')
                  try {
                    await restoreVersion(rec.version_id)
                    setActionNotice(`Restored v${rec.version_number} of '${rec.document_name}'.`)
                    await loadWorkspace()
                  } catch (err) {
                    setActionError(getApiErrorMessage(err, 'Failed to restore version.'))
                  }
                }}
              >
                Restore
              </Button>
              <Button
                variant="outline"
                size="sm"
                onClick={() =>
                  setConfirmModal({
                    title: `Permanently Delete Version v${rec.version_number}`,
                    filename: rec.source_filename || rec.document_name,
                    documentId: rec.document_id,
                    versionId: rec.version_id,
                    scopeText: `Version v${rec.version_number} (${rec.version_id}) and its stored chunks/table will be permanently deleted. Associated historical content for this version will no longer be available.`,
                    permanent: true,
                    similarWarning: false,
                    onConfirm: async () => {
                      await permanentlyDeleteVersion(rec.version_id)
                      return `Permanently deleted v${rec.version_number} (${rec.version_id}).`
                    },
                  })
                }
              >
                Delete Permanently
              </Button>
            </>
          )}
        </div>
      ),
    },
  ]

  return (
    <div className="space-y-7">
      <PageHeader
        eyebrow="Corpus & Temporal Management"
        title="Data Workspace"
        description="Upload PDF or TXT documents, inspect active records, and review version history."
        actions={
          <IconButton
            label="Refresh workspace"
            onClick={() => loadWorkspace()}
            disabled={loading}
          >
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
          </IconButton>
        }
      />

      <Tabs
        activeTab={activeTab}
        onChange={setActiveTab}
        tabs={[
          { id: 'library', label: `Library (${documents.length})`, icon: FileText },
          { id: 'datasets', label: `Datasets (${datasets.length})`, icon: Database },
          { id: 'history', label: `Version History (${history.length})`, icon: History },
        ]}
      />

      <ErrorBanner message={error} />

      {activeTab === 'library' ? (
        <div className="space-y-6">
          <Card>
            <CardHeader>
              <CardTitle>Upload Document or Dataset</CardTitle>
              <CardDescription>
                Ingests <code>.pdf</code>, <code>.txt</code>, <code>.csv</code>,{' '}
                <code>.xlsx</code>, and <code>.json</code> files through the unified
                versioned pipeline.
              </CardDescription>
            </CardHeader>
            <CardContent>
              <form onSubmit={handleUpload} className="space-y-4">
                <div className="grid gap-4 md:grid-cols-3">
                  <div>
                    <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                      File (.pdf, .txt, .csv, .xlsx, .json) *
                    </label>
                    <Input
                      type="file"
                      accept=".pdf,.txt,.csv,.xlsx,.json"
                      onChange={(e) => setSelectedFile(e.target.files?.[0] || null)}
                      className="pt-2"
                    />
                  </div>

                  <div>
                    <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                      <Tooltip text="Optional effective date (YYYY-MM-DD). Defaults to ingestion time if left blank.">
                        Valid From (optional)
                      </Tooltip>
                    </label>
                    <Input
                      type="date"
                      value={validFrom}
                      onChange={(e) => setValidFrom(e.target.value)}
                    />
                  </div>

                  <div>
                    <label className="mb-1.5 block text-xs font-medium text-[var(--text-secondary)]">
                      <Tooltip text="Choose whether to upload as an independent document or as a new version of an existing document.">
                        Upload Target (Independent vs New Version)
                      </Tooltip>
                    </label>
                    <select
                      value={logicalDocId}
                      onChange={(e) => setLogicalDocId(e.target.value)}
                      className="w-full rounded-lg border border-[var(--border-color)] bg-[var(--bg-card)] px-3 py-2 text-sm text-[var(--text-primary)] focus:border-[var(--sage)] focus:outline-none"
                    >
                      <option value="">New independent document</option>
                      {documents.map((doc) => (
                        <option key={doc.document_id} value={doc.document_id}>
                          New version of: {doc.source_filename || doc.document_name} (v{doc.current_version})
                        </option>
                      ))}
                    </select>
                  </div>
                </div>

                <Button type="submit" disabled={uploading}>
                  <Upload className="h-4 w-4" />
                  {uploading ? 'Ingesting Document…' : 'Upload & Ingest'}
                </Button>

                <ErrorBanner message={uploadError} />
                <NotificationBanner
                  tone="success"
                  message={uploadNotice}
                  onDismiss={() => setUploadNotice('')}
                />
              </form>
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
              <div>
                <CardTitle>Active Documents</CardTitle>
                <CardDescription>
                  Currently active versions returned by <code>GET /documents</code>.
                </CardDescription>
              </div>
              {selectedDocIds.length > 0 && (
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-xs font-medium text-[var(--text-secondary)]">
                    {selectedDocIds.length} selected
                  </span>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      setConfirmModal({
                        title: `Move ${selectedDocIds.length} Selected Items to Trash`,
                        filename: documents
                          .filter((d) => selectedDocIds.includes(d.document_id))
                          .map((d) => `${d.source_filename || d.document_name} (${d.document_id})`)
                          .join(', '),
                        documentId: `${selectedDocIds.length} logical documents`,
                        scopeText: 'All selected documents and their versions will be soft-deleted and excluded from normal retrieval and SQL analysis.',
                        permanent: false,
                        similarWarning: false,
                        onConfirm: async () => {
                          const res = await bulkDeleteDocuments({
                            documentIds: selectedDocIds,
                            permanent: false,
                            confirm: false,
                          })
                          setSelectedDocIds([])
                          return `Moved ${res.succeeded_count} document(s) to Trash.`
                        },
                      })
                    }
                  >
                    Move Selected to Trash
                  </Button>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      setConfirmModal({
                        title: `Permanently Delete ${selectedDocIds.length} Selected Items`,
                        filename: documents
                          .filter((d) => selectedDocIds.includes(d.document_id))
                          .map((d) => `${d.source_filename || d.document_name} (${d.document_id})`)
                          .join(', '),
                        documentId: `${selectedDocIds.length} logical documents`,
                        scopeText: 'All selected documents, versions, SQLite tables, ChromaDB chunks, and managed files will be permanently removed. Associated historical content will no longer be available.',
                        permanent: true,
                        similarWarning: false,
                        onConfirm: async () => {
                          const res = await bulkDeleteDocuments({
                            documentIds: selectedDocIds,
                            permanent: true,
                            confirm: true,
                          })
                          setSelectedDocIds([])
                          return `Permanently deleted ${res.succeeded_count} document(s).`
                        },
                      })
                    }
                  >
                    Delete Permanently
                  </Button>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setSelectedDocIds([])}
                  >
                    Clear
                  </Button>
                </div>
              )}
            </CardHeader>
            <CardContent className="space-y-3">
              <ErrorBanner message={actionError} />
              <NotificationBanner
                tone="success"
                message={actionNotice}
                onDismiss={() => setActionNotice('')}
              />
              {loading ? (
                <LoadingSkeleton rows={3} />
              ) : documents.length === 0 ? (
                <EmptyState
                  title="No active documents"
                  description="Upload a PDF or TXT file above to populate your knowledge base."
                />
              ) : (
                <DataTable
                  columns={activeColumns}
                  rows={documents}
                  getRowKey={(doc) => doc.version_id}
                />
              )}
            </CardContent>
          </Card>

          {(trashedDocs.length > 0 || trashedVersions.length > 0) && (
            <Card>
              <CardHeader className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
                <div>
                  <CardTitle className="flex items-center gap-2">
                    <Trash2 className="h-4 w-4 text-[var(--terracotta)]" />
                    Trash ({trashedDocs.length} documents · {trashedVersions.length} versions)
                  </CardTitle>
                  <CardDescription>
                    Soft-deleted items are excluded from normal retrieval and SQL analysis. Restore to reactivate or delete permanently.
                  </CardDescription>
                </div>
                <SearchBar
                  placeholder="Search trash…"
                  value={trashSearch}
                  onChange={(e) => setTrashSearch(e.target.value)}
                  className="w-56"
                />
              </CardHeader>
              <CardContent className="space-y-2.5">
                {trashedDocs
                  .filter((item) => {
                    if (!trashSearch.trim()) return true
                    const q = trashSearch.trim().toLowerCase()
                    return (
                      (item.document_name || '').toLowerCase().includes(q) ||
                      (item.document_id || '').toLowerCase().includes(q)
                    )
                  })
                  .map((item) => (
                    <div
                      key={item.document_id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2.5 text-xs"
                    >
                      <div className="space-y-0.5">
                        <p className="font-medium text-[var(--text-primary)] whitespace-pre">
                          {item.document_name}
                        </p>
                        <p className="text-[var(--text-secondary)]">
                          <span className="font-mono">{item.document_id}</span> · {item.version_count || 1} version(s) · Deleted {formatIsoDate(item.deleted_at)} · Previous: {item.previous_status || 'active'}
                        </p>
                      </div>
                      <div className="flex gap-2">
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            setActionError('')
                            try {
                              await restoreDocument(item.document_id)
                              setActionNotice(`Restored '${item.document_name}' (${item.document_id}).`)
                              await loadWorkspace()
                            } catch (err) {
                              setActionError(getApiErrorMessage(err, 'Failed to restore document.'))
                            }
                          }}
                        >
                          <RotateCcw className="h-3.5 w-3.5 mr-1" />
                          Restore
                        </Button>
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={() =>
                            setConfirmModal({
                              title: 'Permanently Delete from Trash',
                              filename: item.document_name,
                              documentId: item.document_id,
                              scopeText: `All ${item.version_count || 1} version(s), SQLite tables, ChromaDB chunks, and managed files will be permanently erased. Associated historical content will no longer be available.`,
                              permanent: true,
                              similarWarning: false,
                              onConfirm: async () => {
                                await permanentlyDeleteDocument(item.document_id)
                                return `Permanently deleted '${item.document_name}' (${item.document_id}).`
                              },
                            })
                          }
                        >
                          Delete Permanently
                        </Button>
                      </div>
                    </div>
                  ))}
                {trashedVersions
                  .filter((v) => {
                    if (!trashSearch.trim()) return true
                    const q = trashSearch.trim().toLowerCase()
                    return (
                      (v.document_name || '').toLowerCase().includes(q) ||
                      (v.document_id || '').toLowerCase().includes(q) ||
                      (v.version_id || '').toLowerCase().includes(q)
                    )
                  })
                  .map((v) => (
                    <div
                      key={v.version_id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2.5 text-xs"
                    >
                      <div className="space-y-0.5">
                        <p className="font-medium text-[var(--text-primary)] whitespace-pre">
                          {v.source_filename || v.document_name} (v{v.version_number})
                        </p>
                        <p className="text-[var(--text-secondary)]">
                          <span className="font-mono">{v.document_id}</span> · <span className="font-mono">{v.version_id}</span> · Deleted {formatIsoDate(v.deleted_at)} · Previous: {v.previous_status || 'historical'}
                        </p>
                      </div>
                      <div className="flex gap-2">
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            setActionError('')
                            try {
                              await restoreVersion(v.version_id)
                              setActionNotice(`Restored v${v.version_number} of '${v.document_name}'.`)
                              await loadWorkspace()
                            } catch (err) {
                              setActionError(getApiErrorMessage(err, 'Failed to restore version.'))
                            }
                          }}
                        >
                          <RotateCcw className="h-3.5 w-3.5 mr-1" />
                          Restore Version
                        </Button>
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={() =>
                            setConfirmModal({
                              title: `Permanently Delete Version v${v.version_number}`,
                              filename: v.source_filename || v.document_name,
                              documentId: v.document_id,
                              versionId: v.version_id,
                              scopeText: `Version v${v.version_number} (${v.version_id}) and its stored data will be permanently erased. Associated historical content for this version will no longer be available.`,
                              permanent: true,
                              similarWarning: false,
                              onConfirm: async () => {
                                await permanentlyDeleteVersion(v.version_id)
                                return `Permanently deleted v${v.version_number} (${v.version_id}).`
                              },
                            })
                          }
                        >
                          Delete Permanently
                        </Button>
                      </div>
                    </div>
                  ))}
              </CardContent>
            </Card>
          )}
        </div>
      ) : activeTab === 'datasets' ? (
        <Card>
          <CardHeader className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div>
              <CardTitle>Structured Datasets</CardTitle>
              <CardDescription>
                Active CSV, Excel sheets, and JSON tables from <code>GET /datasets</code>.
              </CardDescription>
            </div>
            <Button
              variant="outline"
              size="sm"
              onClick={async () => {
                await triggerQualityBackfill()
                await loadWorkspace()
              }}
            >
              Assess Unassessed
            </Button>
          </CardHeader>
          <CardContent className="space-y-3">
            {quarantinedVersions.length > 0 && (
              <div className="rounded-lg border border-[#E7C9BE] bg-[var(--status-warning-light)] p-3 text-xs space-y-2">
                <p className="font-medium text-[var(--status-warning)]">
                  Quarantined / Rejected Versions ({quarantinedVersions.length})
                </p>
                {quarantinedVersions.map((qv) => (
                  <div key={qv.version_id} className="flex flex-wrap items-center justify-between gap-2">
                    <span>
                      {qv.source_filename || qv.document_name} · v{qv.version_number} ({qv.status})
                    </span>
                    <div className="flex gap-1.5">
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={async () => {
                          await reviewQuarantinedVersion(qv.version_id, 'release')
                          await loadWorkspace()
                        }}
                      >
                        Release
                      </Button>
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={async () => {
                          await reviewQuarantinedVersion(qv.version_id, 'reject')
                          await loadWorkspace()
                        }}
                      >
                        Reject
                      </Button>
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() =>
                          setConfirmModal({
                            title: `Move Quarantined Version v${qv.version_number} to Trash`,
                            filename: qv.source_filename || qv.document_name,
                            documentId: qv.document_id,
                            versionId: qv.version_id,
                            scopeText: `Quarantined version v${qv.version_number} (${qv.version_id}) will be moved to Trash.`,
                            permanent: false,
                            similarWarning: false,
                            onConfirm: async () => {
                              await softDeleteVersion(qv.version_id, false)
                              return `Moved quarantined version v${qv.version_number} to Trash.`
                            },
                          })
                        }
                      >
                        Move to Trash
                      </Button>
                    </div>
                  </div>
                ))}
              </div>
            )}
            {loading ? (
              <LoadingSkeleton rows={3} />
            ) : datasets.length === 0 ? (
              <EmptyState
                title="No structured datasets yet"
                description="Upload a .csv, .xlsx, or .json file in the Library tab to inspect schemas and query data."
              />
            ) : (
              datasets.map((ds) => {
                const warnings = ds.validation?.warnings || []
                const qReport = qualityReports.find(
                  (r) =>
                    r.version_id === ds.version_id &&
                    (r.sheet_name || null) === (ds.sheet_name || null)
                )
                const driftRep = driftReports.find(
                  (d) =>
                    d.to_version_id === ds.version_id &&
                    (d.sheet_name || null) === (ds.sheet_name || null)
                )
                const latestDiff = datasetDiffs.find(
                  (d) =>
                    d.document_id === ds.document_id &&
                    (d.sheet_name || null) === (ds.sheet_name || null)
                )
                return (
                  <ExpandablePanel
                    key={ds.dataset_id}
                    title={`${ds.file_name}${ds.sheet_name ? ` — Sheet: ${ds.sheet_name}` : ''}`}
                    subtitle={`${ds.file_type.toUpperCase()} · ${ds.row_count} rows · ${ds.column_count} columns · ${
                      qReport
                        ? `Quality: ${qReport.overall_score}/100 (${qReport.status})`
                        : 'Quality: Unassessed'
                    }${
                      latestDiff
                        ? ` · Diff v${latestDiff.from_version_number ?? '?'}→v${latestDiff.to_version_number ?? '?'}: +${latestDiff.row_changes?.added_count ?? 0}/-${latestDiff.row_changes?.removed_count ?? 0}`
                        : ''
                    }`}
                  >
                    <div className="space-y-3">
                      {qReport && (
                        <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs space-y-1">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="font-medium text-[var(--text-primary)]">
                              Data Quality Profile (Score: {qReport.overall_score}/100)
                            </span>
                            <StatusBadge
                              tone={
                                qReport.status === 'Healthy'
                                  ? 'success'
                                  : qReport.status === 'Critical'
                                    ? 'error'
                                    : 'warning'
                              }
                            >
                              {qReport.status}
                            </StatusBadge>
                          </div>
                          <p className="text-[var(--text-secondary)]">
                            Completeness: {qReport.dimensions?.completeness ?? '—'}% · Uniqueness: {qReport.dimensions?.uniqueness ?? '—'}% · Validity: {qReport.dimensions?.validity ?? '—'}% · Consistency: {qReport.dimensions?.consistency ?? '—'}%
                          </p>
                          {driftRep?.has_drift && (
                            <p className="text-[var(--text-secondary)]">
                              Schema Drift ({driftRep.severity}): {(driftRep.changes || []).map((c) => c.message).join(' ')}
                            </p>
                          )}
                        </div>
                      )}
                      {latestDiff && (
                        <div className="rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] px-3 py-2 text-xs space-y-1">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="font-medium text-[var(--text-primary)]">
                              Latest Version Change Summary (v{latestDiff.from_version_number ?? '?'} → v{latestDiff.to_version_number ?? '?'})
                            </span>
                            <StatusBadge tone="info" showIcon={false}>
                              {latestDiff.comparison_methodology === 'primary_key'
                                ? `Key: ${(latestDiff.primary_key || []).join(', ')}`
                                : 'Row-hash multiset'}
                            </StatusBadge>
                          </div>
                          <p className="text-[var(--text-secondary)]">
                            Added: {latestDiff.row_changes?.added_count ?? 0} · Removed:{' '}
                            {latestDiff.row_changes?.removed_count ?? 0} · Modified:{' '}
                            {latestDiff.row_changes?.modified_count ?? 'Unidentifiable'} · Unchanged:{' '}
                            {latestDiff.row_changes?.unchanged_count ?? 0}
                          </p>
                          {(latestDiff.schema_changes?.added_columns?.length > 0 ||
                            latestDiff.schema_changes?.removed_columns?.length > 0) && (
                            <p className="text-[var(--text-secondary)]">
                              Schema changes — Added: {(latestDiff.schema_changes.added_columns || []).join(', ') || 'None'} · Removed: {(latestDiff.schema_changes.removed_columns || []).join(', ') || 'None'}
                            </p>
                          )}
                        </div>
                      )}
                      {warnings.length > 0 && (
                        <div className="rounded-lg border border-[#E7C9BE] bg-[var(--status-warning-light)] px-3 py-2 text-xs text-[var(--status-warning)]">
                          {warnings.join(' ')}
                        </div>
                      )}
                      <div className="overflow-x-auto">
                        <table className="w-full text-left text-xs">
                          <thead>
                            <tr className="border-b border-[var(--border-color)] text-[var(--text-secondary)]">
                              <th className="py-1.5 pr-3 font-medium">Column</th>
                              <th className="py-1.5 pr-3 font-medium">Type</th>
                              <th className="py-1.5 pr-3 font-medium">Nulls</th>
                              <th className="py-1.5 font-medium">Samples</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[var(--border-color)]">
                            {(ds.schema || []).map((col) => (
                              <tr key={col.name}>
                                <td className="py-1.5 pr-3 font-mono font-medium">{col.name}</td>
                                <td className="py-1.5 pr-3">{col.dtype}</td>
                                <td className="py-1.5 pr-3">{col.null_count}</td>
                                <td className="py-1.5 text-[var(--text-secondary)]">
                                  {(col.sample_values || []).join(', ') || '—'}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  </ExpandablePanel>
                )
              })
            )}
          </CardContent>
        </Card>
      ) : (
        <Card>
          <CardHeader className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div>
              <CardTitle>Version Timeline</CardTitle>
              <CardDescription>
                Complete history from <code>GET /documents/history</code>.
              </CardDescription>
            </div>
            <form
              onSubmit={(e) => {
                e.preventDefault()
                loadWorkspace(historySearch)
              }}
              className="flex gap-2"
            >
              <SearchBar
                placeholder="Filter by name or ID…"
                value={historySearch}
                onChange={(e) => setHistorySearch(e.target.value)}
                className="w-56"
              />
              <Button type="submit" variant="secondary" size="md">
                Filter
              </Button>
            </form>
          </CardHeader>
          <CardContent>
            {loading ? (
              <LoadingSkeleton rows={4} />
            ) : history.length === 0 ? (
              <EmptyState
                title="No version records found"
                description="Try clearing the search filter or uploading a document."
              />
            ) : (
              <DataTable
                columns={historyColumns}
                rows={history}
                getRowKey={(rec) => rec.version_id}
              />
            )}
          </CardContent>
        </Card>
      )}

      {confirmModal && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/40 p-4"
          role="dialog"
          aria-modal="true"
          aria-labelledby="confirm-modal-title"
        >
          <div className="w-full max-w-lg rounded-xl border border-[var(--border-color)] bg-[var(--bg-card)] p-6 shadow-lg space-y-4">
            <div className="flex items-start gap-3">
              <AlertTriangle
                className={`h-5 w-5 shrink-0 mt-0.5 ${
                  confirmModal.permanent ? 'text-[#B65F55]' : 'text-[#B97860]'
                }`}
              />
              <div className="space-y-1">
                <h3
                  id="confirm-modal-title"
                  className="font-serif text-lg font-medium text-[var(--text-primary)]"
                >
                  {confirmModal.title}
                </h3>
                <p className="text-xs text-[var(--text-secondary)]">
                  Target file:{' '}
                  <code className="rounded bg-[var(--bg-page)] px-1.5 py-0.5 font-mono text-[var(--text-primary)] whitespace-pre">
                    "{confirmModal.filename}"
                  </code>
                </p>
                <p className="text-xs text-[var(--text-secondary)]">
                  Logical ID:{' '}
                  <code className="font-mono text-[var(--text-primary)]">
                    {confirmModal.documentId}
                  </code>
                  {confirmModal.versionId ? (
                    <>
                      {' · Version ID: '}
                      <code className="font-mono text-[var(--text-primary)]">
                        {confirmModal.versionId}
                      </code>
                    </>
                  ) : null}
                </p>
              </div>
            </div>

            {confirmModal.similarWarning && (
              <div className="rounded-lg border border-[#E7C9BE] bg-[var(--status-warning-light)] px-3 py-2 text-xs text-[var(--status-warning)]">
                Another active file has a very similar name (such as extra whitespace). Verify the exact filename and Logical ID above before confirming; sibling datasets will not be touched.
              </div>
            )}

            <p className="text-sm text-[var(--text-primary)] leading-relaxed">
              {confirmModal.scopeText}
            </p>

            <div className="flex justify-end gap-2 pt-2">
              <Button
                variant="outline"
                size="md"
                onClick={() => setConfirmModal(null)}
                disabled={confirmBusy}
              >
                Cancel
              </Button>
              <Button
                variant={confirmModal.permanent ? 'destructive' : 'primary'}
                size="md"
                onClick={executeConfirmAction}
                disabled={confirmBusy}
              >
                {confirmBusy
                  ? 'Processing…'
                  : confirmModal.permanent
                    ? 'Confirm Permanent Delete'
                    : 'Confirm Move to Trash'}
              </Button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}

