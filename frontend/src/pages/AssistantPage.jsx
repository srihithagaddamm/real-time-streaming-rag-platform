import { useEffect, useRef, useState } from 'react'
import {
  BarChart2,
  BookMarked,
  FileText,
  GitCompare,
  GraduationCap,
  History,
  Send,
  Sparkles,
} from 'lucide-react'
import { StatusBadge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent } from '@/components/ui/card'
import { ErrorBanner, NotificationBanner } from '@/components/ui/feedback'
import { PageHeader } from '@/components/ui/headers'
import { Input, Select } from '@/components/ui/input'
import { MarkdownContent } from '@/components/ui/markdown'
import { ExpandablePanel, Tooltip } from '@/components/ui/overlay'
import { Tabs } from '@/components/ui/tabs'
import {
  fetchDatasets,
  fetchDocumentHistory,
  fetchDocuments,
  getApiErrorMessage,
  queryCurrent,
  queryHistorical,
} from '@/lib/api'

const ASSISTANT_MODES = [
  {
    id: 'document',
    label: 'Document',
    icon: FileText,
    description:
      'Answers strictly from retrieved uploaded documents with document, version, and page citations.',
  },
  {
    id: 'learning',
    label: 'Learning',
    icon: GraduationCap,
    description:
      'Explains concepts in connected paragraphs with relatable examples, clearly separating Document Evidence from Additional AI Explanation.',
  },
  {
    id: 'compare',
    label: 'Compare',
    icon: GitCompare,
    description:
      'Compares documents, versions, or concepts across your corpus with cited similarities and differences.',
  },
  {
    id: 'historical',
    label: 'Historical',
    icon: History,
    description:
      'Queries previous document versions or information valid at a specific historical date.',
  },
  {
    id: 'data_analysis',
    label: 'Data Analysis',
    icon: BarChart2,
    description:
      'Runs validated read-only SQL queries against uploaded CSV, Excel, and JSON datasets for exact calculations.',
  },
]

const ASSISTANT_MODE_STORAGE_KEY = 'archivum_assistant_mode'

export function AssistantPage() {
  const [documents, setDocuments] = useState([])
  const [datasets, setDatasets] = useState([])
  const [docHistory, setDocHistory] = useState([])
  const [comparisonSources, setComparisonSources] = useState([])
  const [assistantMode, setAssistantMode] = useState(() => {
    try {
      const saved = sessionStorage.getItem(ASSISTANT_MODE_STORAGE_KEY)
      if (saved && ASSISTANT_MODES.some((m) => m.id === saved)) {
        return saved
      }
    } catch {
      // Ignore storage access errors
    }
    return 'document'
  })
  const [historicalScope, setHistoricalScope] = useState('historical')
  const [dataTimeScope, setDataTimeScope] = useState('current')
  const [versionPair, setVersionPair] = useState('')
  const [datasetA, setDatasetA] = useState('')
  const [datasetB, setDatasetB] = useState('')
  const [versionA, setVersionA] = useState('')
  const [versionB, setVersionB] = useState('')
  const [asOfDate, setAsOfDate] = useState('')
  const [searchMode, setSearchMode] = useState('hybrid')
  const [documentName, setDocumentName] = useState('')
  const [question, setQuestion] = useState('')
  const [messages, setMessages] = useState([])
  const [comparisonContext, setComparisonContext] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const requestSeqRef = useRef(0)
  const abortRef = useRef(null)

  const cancelInFlight = () => {
    requestSeqRef.current += 1
    if (abortRef.current) {
      abortRef.current.abort()
      abortRef.current = null
    }
    setLoading(false)
  }

  useEffect(() => {
    return () => cancelInFlight()
  }, [])

  const loadSources = () => {
    Promise.all([fetchDocuments(), fetchDatasets(true), fetchDocumentHistory('').catch(() => ({ history: [] }))])
      .then(([docsRes, dsRes, histRes]) => {
        setDocuments(docsRes.documents || [])
        setDatasets(dsRes.datasets || [])
        setDocHistory((histRes.history || []).filter((h) => h.status !== 'deleted' && h.status !== 'quarantined'))
      })
      .catch(() => {})
  }

  useEffect(() => {
    try {
      sessionStorage.setItem(ASSISTANT_MODE_STORAGE_KEY, assistantMode)
    } catch {
      // Ignore storage access errors
    }
  }, [assistantMode])

  useEffect(() => {
    loadSources()
    window.addEventListener('focus', loadSources)
    return () => window.removeEventListener('focus', loadSources)
  }, [assistantMode])

  const activeModeMeta =
    ASSISTANT_MODES.find((m) => m.id === assistantMode) || ASSISTANT_MODES[0]

  async function handleAsk(e) {
    e.preventDefault()
    const trimmed = question.trim()
    if (!trimmed) return

    const isAsOf =
      (assistantMode === 'historical' && historicalScope === 'as_of') ||
      (assistantMode === 'data_analysis' && dataTimeScope === 'as_of')

    if (isAsOf && !asOfDate.trim()) {
      setError('Please select a target date for an As-Of query.')
      return
    }

    setError('')
    setLoading(true)
    const reqId = ++requestSeqRef.current
    if (abortRef.current) {
      abortRef.current.abort()
    }
    const controller = new AbortController()
    abortRef.current = controller

    const recentHistory = messages.slice(-6).map((m) => ({
      role: m.role,
      text: m.text,
    }))

    const resolvedTimeMode =
      assistantMode === 'historical'
        ? historicalScope
        : assistantMode === 'compare'
        ? 'all'
        : assistantMode === 'data_analysis'
        ? dataTimeScope
        : 'current'

    setMessages((prev) => [
      ...prev,
      {
        id: Date.now(),
        role: 'user',
        text: trimmed,
        assistantMode,
        timeMode: resolvedTimeMode,
        asOfDate: isAsOf ? asOfDate : null,
      },
    ])
    setQuestion('')

    const parsedVersions =
      assistantMode === 'data_analysis' && dataTimeScope === 'cross_version' && versionPair.trim()
        ? versionPair
            .split(',')
            .map((v) => parseInt(v.trim(), 10))
            .filter((n) => !Number.isNaN(n) && n > 0)
        : null

    const basePayload = {
      question: trimmed,
      assistant_mode: assistantMode,
      top_k: assistantMode === 'compare' ? 6 : 4,
      search_mode: searchMode,
      document_name: documentName || null,
      use_reranker: true,
      chat_history: recentHistory,
      ...((assistantMode === 'data_analysis' || assistantMode === 'compare') && comparisonContext
        ? { comparison_context: comparisonContext }
        : {}),
      ...(assistantMode === 'compare' && comparisonSources.length >= 2
        ? {
            comparison_sources: comparisonSources.map((s) => ({
              document_id: s.document_id,
              version_id: s.version_id || null,
              version_number: s.version_number ? Number(s.version_number) : null,
            })),
          }
        : {}),
      ...(assistantMode === 'data_analysis' && dataTimeScope === 'cross_version'
        ? {
            cross_version: true,
            ...(parsedVersions && parsedVersions.length > 0
              ? { version_numbers: parsedVersions }
              : {}),
          }
        : {}),
      ...(assistantMode === 'data_analysis' && dataTimeScope === 'cross_dataset'
        ? {
            ...(datasetA ? { dataset_a: datasetA } : {}),
            ...(datasetB ? { dataset_b: datasetB } : {}),
            ...(versionA && !Number.isNaN(parseInt(versionA, 10))
              ? { version_a: parseInt(versionA, 10) }
              : {}),
            ...(versionB && !Number.isNaN(parseInt(versionB, 10))
              ? { version_b: parseInt(versionB, 10) }
              : {}),
          }
        : {}),
    }

    try {
      let res
      if (
        assistantMode === 'historical' ||
        (assistantMode === 'data_analysis' &&
          dataTimeScope !== 'current' &&
          dataTimeScope !== 'cross_version' &&
          dataTimeScope !== 'cross_dataset')
      ) {
        res = await queryHistorical({
          ...basePayload,
          time_mode: resolvedTimeMode,
          as_of_date: isAsOf ? asOfDate : null,
        }, { signal: controller.signal })
      } else if (assistantMode === 'data_analysis' && dataTimeScope === 'cross_version') {
        res = await queryHistorical({
          ...basePayload,
          time_mode: 'all',
          as_of_date: null,
        }, { signal: controller.signal })
      } else if (assistantMode === 'compare') {
        res = await queryHistorical({
          ...basePayload,
          time_mode: 'all',
        }, { signal: controller.signal })
      } else {
        res = await queryCurrent(basePayload, { signal: controller.signal })
      }

      if (reqId !== requestSeqRef.current) return

      if (res.comparison_context) {
        setComparisonContext(res.comparison_context)
      } else if (!res.analysis_metadata) {
        setComparisonContext(null)
      }

      setMessages((prev) => [
        ...prev,
        {
          id: Date.now() + 1,
          role: 'assistant',
          text: res.answer,
          sources: res.sources || [],
          assistantMode: res.assistant_mode || assistantMode,
          timeMode: res.time_mode,
          asOfDate: res.as_of_date,
          analysisMetadata: res.analysis_metadata || null,
          qualityWarnings: res.quality_warnings || [],
          qualityMetadata: res.quality_metadata || null,
          traceId: res.trace_id || null,
        },
      ])
    } catch (err) {
      if (err?.name === 'CanceledError' || err?.code === 'ERR_CANCELED') return
      if (reqId !== requestSeqRef.current) return
      setError(getApiErrorMessage(err, 'Failed to generate an answer.'))
    } finally {
      if (reqId === requestSeqRef.current) {
        setLoading(false)
      }
    }
  }

  return (
    <div className="space-y-6">
      <PageHeader
        eyebrow="Intelligent Data Platform"
        title="AI Knowledge Assistant"
        description="One unified assistant with five specialized reasoning modes and shared conversation context."
        actions={
          messages.length > 0 && (
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                setMessages([])
                setComparisonContext(null)
                setError('')
              }}
              disabled={loading}
            >
              Clear Chat
            </Button>
          )
        }
      />

      <Card>
        <CardContent className="space-y-4 pt-5">
          <div className="flex flex-col gap-2">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-xs font-medium text-[var(--text-secondary)]">
                Assistant Mode
              </span>
              <StatusBadge tone="info" showIcon={false}>
                Active: {activeModeMeta.label} Mode
              </StatusBadge>
            </div>
            <Tabs
              tabs={ASSISTANT_MODES}
              activeTab={assistantMode}
              onChange={(mode) => {
                cancelInFlight()
                setAssistantMode(mode)
                setError('')
                const validIds =
                  mode === 'data_analysis'
                    ? datasets.map((d) => d.document_id)
                    : documents.map((d) => d.document_id)
                if (documentName && !validIds.includes(documentName)) {
                  setDocumentName('')
                }
              }}
            />
            <p className="text-xs text-[var(--text-secondary)]">
              {activeModeMeta.description}
            </p>
          </div>

          <div className="grid gap-3 border-t border-[var(--border-color)] pt-4 sm:grid-cols-2 lg:grid-cols-4">
            {assistantMode === 'historical' && (
              <>
                <div>
                  <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                    <Tooltip text="Historical searches superseded versions; As Of searches versions valid on a specific date; All searches every version.">
                      Historical Scope
                    </Tooltip>
                  </label>
                  <Select
                    value={historicalScope}
                    onChange={(e) => setHistoricalScope(e.target.value)}
                  >
                    <option value="historical">Superseded Versions</option>
                    <option value="as_of">As Of Specific Date</option>
                    <option value="all">All Versions</option>
                  </Select>
                </div>

                {historicalScope === 'as_of' && (
                  <div>
                    <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                      Target Date
                    </label>
                    <Input
                      type="date"
                      value={asOfDate}
                      onChange={(e) => setAsOfDate(e.target.value)}
                    />
                  </div>
                )}
              </>
            )}

            {assistantMode === 'data_analysis' && (
              <>
                <div>
                  <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                    Dataset Version Scope
                  </label>
                  <Select
                    value={dataTimeScope}
                    onChange={(e) => setDataTimeScope(e.target.value)}
                  >
                    <option value="current">Current Datasets</option>
                    <option value="cross_dataset">Compare Datasets (A vs B)</option>
                    <option value="cross_version">Compare Versions (v1 vs v2)</option>
                    <option value="historical">Historical Datasets</option>
                    <option value="as_of">As Of Specific Date</option>
                  </Select>
                </div>

                {dataTimeScope === 'cross_dataset' && (
                  <>
                    <div>
                      <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                        Dataset A
                      </label>
                      <Select
                        value={datasetA}
                        onChange={(e) => setDatasetA(e.target.value)}
                      >
                        <option value="">Auto-detect from question</option>
                        {Array.from(new Map(datasets.map((d) => [d.document_id, d])).values()).map((item) => (
                          <option key={`a-${item.document_id}`} value={item.document_id}>
                            {item.file_name}
                          </option>
                        ))}
                      </Select>
                    </div>
                    <div>
                      <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                        Dataset B
                      </label>
                      <Select
                        value={datasetB}
                        onChange={(e) => setDatasetB(e.target.value)}
                      >
                        <option value="">Auto-detect from question</option>
                        {Array.from(new Map(datasets.map((d) => [d.document_id, d])).values()).map((item) => (
                          <option key={`b-${item.document_id}`} value={item.document_id}>
                            {item.file_name}
                          </option>
                        ))}
                      </Select>
                    </div>
                    <div className="grid grid-cols-2 gap-2">
                      <div>
                        <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                          Ver A
                        </label>
                        <Input
                          type="number"
                          min="1"
                          placeholder="Curr"
                          value={versionA}
                          onChange={(e) => setVersionA(e.target.value)}
                        />
                      </div>
                      <div>
                        <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                          Ver B
                        </label>
                        <Input
                          type="number"
                          min="1"
                          placeholder="Curr"
                          value={versionB}
                          onChange={(e) => setVersionB(e.target.value)}
                        />
                      </div>
                    </div>
                  </>
                )}

                {dataTimeScope === 'cross_version' && (
                  <div>
                    <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                      Versions (optional, e.g. 1,2)
                    </label>
                    <Input
                      type="text"
                      placeholder="Auto (e.g. 1,2)"
                      value={versionPair}
                      onChange={(e) => setVersionPair(e.target.value)}
                    />
                  </div>
                )}

                {dataTimeScope === 'as_of' && (
                  <div>
                    <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                      Target Date
                    </label>
                    <Input
                      type="date"
                      value={asOfDate}
                      onChange={(e) => setAsOfDate(e.target.value)}
                    />
                  </div>
                )}
              </>
            )}

            {assistantMode === 'compare' && (
              <div className="sm:col-span-3 space-y-2 rounded-lg border border-[var(--border-color)] bg-[var(--bg-page)] p-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="text-xs font-medium text-[var(--text-primary)]">
                    Unified Comparison Sources ({comparisonSources.length} selected · max 6)
                  </span>
                  {comparisonSources.length > 0 && (
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      onClick={() => setComparisonSources([])}
                    >
                      Clear Selection
                    </Button>
                  )}
                </div>
                <p className="text-xs text-[var(--text-secondary)]">
                  Select 2 or more PDF/TXT documents, multiple versions of one document, or mixed PDF + CSV sources. Leave empty to let the assistant resolve sources from your question.
                </p>
                <div className="flex flex-wrap gap-2">
                  {documents.map((doc) => {
                    const selectedForDoc = comparisonSources.filter((s) => s.document_id === doc.document_id)
                    const isSelected = selectedForDoc.length > 0
                    const versionsForDoc = docHistory.filter((h) => h.document_id === doc.document_id)
                    return (
                      <div
                        key={doc.document_id}
                        className={`flex items-center gap-2 rounded-md border px-2.5 py-1.5 text-xs ${
                          isSelected
                            ? 'border-[var(--sage)] bg-[var(--sage-light)] text-[var(--text-primary)]'
                            : 'border-[var(--border-color)] bg-[var(--bg-card)] text-[var(--text-secondary)]'
                        }`}
                      >
                        <label className="flex items-center gap-1.5 cursor-pointer">
                          <input
                            type="checkbox"
                            checked={isSelected}
                            onChange={(e) => {
                              if (e.target.checked) {
                                setComparisonSources((prev) => [
                                  ...prev,
                                  {
                                    document_id: doc.document_id,
                                    version_id: doc.version_id,
                                    version_number: doc.current_version,
                                    label: doc.source_filename || doc.document_name,
                                  },
                                ])
                              } else {
                                setComparisonSources((prev) =>
                                  prev.filter((s) => s.document_id !== doc.document_id)
                                )
                              }
                            }}
                            className="h-3.5 w-3.5 accent-[var(--sage)]"
                          />
                          <span className="font-medium whitespace-pre">
                            {doc.source_filename || doc.document_name}
                          </span>
                        </label>
                        {isSelected && versionsForDoc.length > 1 && (
                          <select
                            aria-label={`Version for ${doc.source_filename || doc.document_name}`}
                            value={selectedForDoc[0]?.version_id || ''}
                            onChange={(e) => {
                              const picked = versionsForDoc.find((v) => v.version_id === e.target.value)
                              if (!picked) return
                              setComparisonSources((prev) =>
                                prev.map((s) =>
                                  s.document_id === doc.document_id && s.version_id === selectedForDoc[0]?.version_id
                                    ? {
                                        ...s,
                                        version_id: picked.version_id,
                                        version_number: picked.version_number,
                                      }
                                    : s
                                )
                              )
                            }}
                            className="rounded border border-[var(--border-color)] bg-[var(--bg-card)] px-1.5 py-0.5 text-xs"
                          >
                            {versionsForDoc.map((v) => (
                              <option key={v.version_id} value={v.version_id}>
                                v{v.version_number}{v.is_current ? ' (current)' : ''}
                              </option>
                            ))}
                          </select>
                        )}
                      </div>
                    )
                  })}
                </div>
              </div>
            )}

            {assistantMode !== 'data_analysis' && (
              <div>
                <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                  <Tooltip text="Hybrid combines Sentence-Transformer semantic search with BM25 keyword search, followed by Cross-Encoder reranking.">
                    Retrieval Mode
                  </Tooltip>
                </label>
                <Select
                  value={searchMode}
                  onChange={(e) => setSearchMode(e.target.value)}
                >
                  <option value="hybrid">Hybrid (Semantic + BM25)</option>
                  <option value="semantic">Semantic Only</option>
                  <option value="keyword">Keyword Only (BM25)</option>
                </Select>
              </div>
            )}

            <div>
              <label className="mb-1 block text-xs font-medium text-[var(--text-secondary)]">
                {assistantMode === 'data_analysis'
                  ? 'Filter by Dataset'
                  : 'Filter by Document'}
              </label>
              <Select
                value={documentName}
                onChange={(e) => {
                  cancelInFlight()
                  setDocumentName(e.target.value)
                }}
              >
                <option value="">
                  {assistantMode === 'data_analysis'
                    ? 'All Structured Datasets'
                    : 'All Documents'}
                </option>
                {(assistantMode === 'data_analysis'
                  ? Array.from(new Map(datasets.map((d) => [d.document_id, d])).values())
                  : documents
                ).map((item) => (
                  <option key={item.document_id} value={item.document_id}>
                    {item.file_name || item.source_filename || item.document_name}
                  </option>
                ))}
              </Select>
            </div>
          </div>
        </CardContent>
      </Card>

      <div className="space-y-4">
        {messages.length === 0 ? (
          <Card>
            <CardContent className="py-12 text-center">
              <Sparkles className="mx-auto h-6 w-6 text-[var(--sage)]" />
              <p className="mt-3 font-serif text-2xl text-[var(--text-primary)]">
                Ask your knowledge base
              </p>
              <p className="mx-auto mt-1 max-w-md text-xs text-[var(--text-secondary)]">
                Switch modes anytime without losing your conversation context.
                Document-supported facts always include source, version, and page citations.
              </p>
            </CardContent>
          </Card>
        ) : (
          messages.map((msg) => {
            const modeLabel =
              ASSISTANT_MODES.find((m) => m.id === msg.assistantMode)?.label ||
              'Document'
            return (
              <div
                key={msg.id}
                className={`rounded-xl border p-5 ${
                  msg.role === 'user'
                    ? 'ml-auto max-w-2xl border-[#C9D8C5] bg-[var(--sage-light)]'
                    : 'border-[var(--border-color)] bg-[var(--bg-card)]'
                }`}
              >
                <div className="mb-2 flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold uppercase tracking-wider text-[var(--text-secondary)]">
                    {msg.role === 'user' ? 'You' : 'Assistant'}
                  </span>
                  <div className="flex items-center gap-1.5">
                    <StatusBadge tone="info" showIcon={false}>
                      {modeLabel}
                    </StatusBadge>
                    {msg.asOfDate && (
                      <StatusBadge tone="neutral" showIcon={false}>
                        as_of: {msg.asOfDate}
                      </StatusBadge>
                    )}
                  </div>
                </div>

                <MarkdownContent text={msg.text} />

                {msg.qualityWarnings && msg.qualityWarnings.length > 0 && (
                  <div className="mt-3">
                    <ExpandablePanel
                      title={`Data Quality & Trust Warnings (${msg.qualityWarnings.length})`}
                      subtitle={
                        msg.qualityMetadata?.lowest_score != null
                          ? `Lowest source health score: ${msg.qualityMetadata.lowest_score}/100`
                          : 'Evidence-linked notices for queried versions'
                      }
                    >
                      <ul className="space-y-1.5 text-xs">
                        {msg.qualityWarnings.map((qw, qIdx) => (
                          <li
                            key={`${qw.version_id || 'v'}-${qw.type}-${qIdx}`}
                            className="flex items-start gap-2 text-[var(--text-secondary)]"
                          >
                            <StatusBadge
                              tone={qw.severity === 'critical' ? 'error' : 'warning'}
                              showIcon={false}
                            >
                              {qw.label || qw.type}
                            </StatusBadge>
                            <span>{qw.message}</span>
                          </li>
                        ))}
                      </ul>
                    </ExpandablePanel>
                  </div>
                )}

                {msg.sources && msg.sources.length > 0 && (
                  <div className="mt-4 space-y-2 border-t border-[var(--border-color)] pt-3">
                    <p className="flex items-center gap-1.5 text-xs font-medium text-[var(--text-secondary)]">
                      <BookMarked className="h-3.5 w-3.5 text-[var(--sage)]" />
                      Source Citations ({msg.sources.length})
                    </p>
                    <div className="flex flex-wrap gap-2">
                      {msg.sources.map((src, idx) => {
                        const pageStr =
                          src.page_number != null ? String(src.page_number).trim() : ''
                        const pageLabel = !pageStr
                          ? ''
                          : /^\d+$/.test(pageStr)
                            ? ` · Page ${pageStr}`
                            : ` · ${pageStr}`
                        return (
                          <StatusBadge
                            key={`${src.document_name}-${src.version_id || idx}-${src.page_number}`}
                            tone="neutral"
                          >
                            <span className="whitespace-pre">{src.document_name}</span>
                            {src.version_number != null ? ` · v${src.version_number}` : ''}
                            {pageLabel}
                            {idx < msg.sources.length - 1 ? <span className="sr-only">, </span> : null}
                          </StatusBadge>
                        )
                      })}
                    </div>

                    <ExpandablePanel
                      title={
                        msg.analysisMetadata
                          ? 'Executed SQL & Query Details'
                          : 'Retrieval Relevance Details'
                      }
                      subtitle={msg.traceId ? `Trace ID: ${msg.traceId}` : undefined}
                    >
                      {msg.analysisMetadata ? (
                        <div className="space-y-2 text-xs">
                          <p className="font-mono break-all rounded bg-[var(--bg-card)] p-2 border border-[var(--border-color)]">
                            {msg.analysisMetadata.sql}
                          </p>
                          <p className="text-[var(--text-secondary)]">
                            Columns: {(msg.analysisMetadata.columns_used || []).join(', ') || '—'} ·{' '}
                            Rows returned: {msg.analysisMetadata.row_count}
                            {msg.analysisMetadata.truncated ? ' (truncated)' : ''}
                            {msg.analysisMetadata.comparison_methodology
                              ? ` · Mode: ${msg.analysisMetadata.comparison_methodology}`
                              : ''}
                            {msg.analysisMetadata.versions_used?.length > 0
                              ? ` · Versions: v${msg.analysisMetadata.versions_used.join(', v')}`
                              : ''}
                            {msg.analysisMetadata.matching_key
                              ? ` · Key: ${msg.analysisMetadata.matching_key}`
                              : ''}
                          </p>
                        </div>
                      ) : (
                        <ul className="space-y-1.5">
                          {msg.sources.map((src, idx) => (
                            <li
                              key={`${src.version_id || idx}-${src.page_number}-detail`}
                              className="flex flex-wrap items-center justify-between gap-2 text-xs"
                            >
                              <span className="font-medium whitespace-pre">
                                {src.document_name} (v{src.version_number ?? '?'},{' '}
                                {/^\d+$/.test(String(src.page_number ?? '').trim())
                                  ? `Page ${src.page_number}`
                                  : String(src.page_number || 'Dataset')}
                                )
                              </span>
                              <span className="font-mono text-[var(--text-secondary)]">
                                {src.rerank_score != null
                                  ? `rerank=${src.rerank_score.toFixed(2)}`
                                  : 'rerank=n/a'}
                                {' · '}
                                {src.similarity_score != null
                                  ? `sim=${src.similarity_score.toFixed(2)}`
                                  : 'sim=n/a'}
                              </span>
                            </li>
                          ))}
                        </ul>
                      )}
                    </ExpandablePanel>
                  </div>
                )}
              </div>
            )
          })
        )}
      </div>

      <ErrorBanner message={error} />

      <form onSubmit={handleAsk} className="flex gap-3">
        <Input
          type="text"
          placeholder={`Ask in ${activeModeMeta.label} Mode…`}
          value={question}
          onChange={(e) => setQuestion(e.target.value)}
          disabled={loading}
          className="h-11"
        />
        <Button type="submit" size="lg" disabled={loading || !question.trim()}>
          <Send className="h-4 w-4" />
          {loading ? 'Thinking…' : 'Ask'}
        </Button>
      </form>
    </div>
  )
}
