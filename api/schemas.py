"""
Pydantic Request and Response Schemas (Phase 6 - FastAPI)
"""

from typing import Any, Literal

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str
    chroma_chunks: int
    active_documents: int
    total_versions: int
    kafka_connected: bool
    gemini_configured: bool


class DatasetColumnSchema(BaseModel):
    name: str
    dtype: str
    non_null_count: int
    null_count: int
    unique_count: int
    sample_values: list[Any] = Field(default_factory=list)
    min: Any = None
    max: Any = None


class DatasetValidationReport(BaseModel):
    row_count: int
    column_count: int
    missing_values_by_column: dict[str, int] = Field(default_factory=dict)
    total_missing_values: int
    duplicate_row_count: int
    warnings: list[str] = Field(default_factory=list)


class DatasetSummary(BaseModel):
    dataset_id: str
    document_id: str
    version_id: str
    file_name: str
    file_type: str
    sheet_name: str | None = None
    table_name: str
    row_count: int
    column_count: int
    is_current: bool
    status: str
    created_at: str
    schema_info: list[DatasetColumnSchema] = Field(default_factory=list, alias="schema")
    validation: DatasetValidationReport

    model_config = {"populate_by_name": True}


class DatasetListResponse(BaseModel):
    datasets: list[DatasetSummary]
    total_datasets: int


class DatasetDetailResponse(BaseModel):
    dataset: DatasetSummary


class DocumentUploadResponse(BaseModel):
    status: str
    source_category: str = "unstructured"
    file_name: str
    document_id: str
    version_number: int
    version_id: str
    valid_from: str
    chunks_added: int
    kafka_event_published: bool
    message: str
    datasets: list[DatasetSummary] = Field(default_factory=list)


AssistantMode = Literal[
    "document",
    "learning",
    "compare",
    "historical",
    "data_analysis",
]


class ChatTurn(BaseModel):
    role: Literal["user", "assistant"]
    text: str = Field(..., min_length=1, max_length=4000)


class ComparisonSourceSpec(BaseModel):
    document_id: str | None = None
    version_id: str | None = None
    version_number: int | None = Field(default=None, ge=1)
    sheet_name: str | None = None


class QueryRequest(BaseModel):
    question: str = Field(..., min_length=1, description="User question to answer.")
    assistant_mode: AssistantMode = Field(
        default="document",
        description="Assistant reasoning mode: document, learning, compare, historical, or data_analysis.",
    )
    top_k: int = Field(default=4, ge=1, le=20)
    search_mode: Literal["hybrid", "semantic", "keyword"] = "hybrid"
    document_name: str | None = None
    page_number: int | None = Field(default=None, ge=1)
    max_distance: float | None = Field(default=0.80, ge=0.0, le=2.0)
    min_similarity: float | None = Field(default=None, ge=0.0, le=1.0)
    min_rerank_score: float | None = Field(default=None, ge=0.0, le=1.0)
    use_reranker: bool = True
    chat_history: list[ChatTurn] = Field(
        default_factory=list,
        max_length=10,
        description="Optional recent conversation turns for follow-up context.",
    )
    version_numbers: list[int] | None = Field(
        default=None,
        description="Optional explicit dataset version numbers for cross-version comparison (e.g. [1, 2]).",
    )
    compare_dates: list[str] | None = Field(
        default=None,
        description="Optional two historical dates (YYYY-MM-DD or ISO-8601) for cross-version comparison.",
    )
    cross_version: bool | None = Field(
        default=None,
        description="Explicitly enable or disable cross-version comparison in Data Analysis mode.",
    )
    dataset_a: str | None = Field(
        default=None,
        description="First dataset ID or filename for explicit cross-dataset comparison.",
    )
    dataset_b: str | None = Field(
        default=None,
        description="Second dataset ID or filename for explicit cross-dataset comparison.",
    )
    version_a: int | None = Field(
        default=None,
        ge=1,
        description="Optional version number for dataset_a.",
    )
    version_b: int | None = Field(
        default=None,
        ge=1,
        description="Optional version number for dataset_b.",
    )
    comparison_context: dict[str, Any] | None = Field(
        default=None,
        description="Optional persisted structured comparison state from prior turn.",
    )
    comparison_sources: list[ComparisonSourceSpec] | None = Field(
        default=None,
        description="Optional explicit multi-source comparison targets (PDF/TXT/CSV/XLSX/JSON + versions).",
    )


class HistoricalQueryRequest(QueryRequest):
    time_mode: Literal["historical", "as_of", "all"] = "historical"
    as_of_date: str | None = Field(
        default=None,
        description="Date string (YYYY-MM-DD or ISO-8601) when time_mode='as_of'.",
    )


class SourceCitation(BaseModel):
    document_name: str
    version_number: int | None = None
    version_id: str | None = None
    valid_from: str | None = None
    valid_to: str | None = None
    page_number: int | str
    similarity_score: float | None = None
    rerank_score: float | None = None


class QueryResponse(BaseModel):
    question: str
    answer: str
    sources: list[SourceCitation]
    assistant_mode: str = "document"
    time_mode: str
    as_of_date: str | None = None
    analysis_metadata: dict[str, Any] | None = None
    comparison_context: dict[str, Any] | None = None
    quality_warnings: list[dict[str, Any]] = Field(default_factory=list)
    quality_metadata: dict[str, Any] | None = None
    trace_id: str | None = None


class ActiveDocumentSummary(BaseModel):
    document_id: str
    document_name: str
    source_filename: str
    current_version: int
    version_id: str
    valid_from: str


class DocumentListResponse(BaseModel):
    documents: list[ActiveDocumentSummary]
    total_documents: int


class DocumentVersionRecord(BaseModel):
    version_id: str
    document_id: str
    document_name: str
    source_filename: str
    version_number: int
    content_hash: str
    recorded_at: str
    valid_from: str
    valid_to: str | None = None
    is_current: bool
    status: str


class DocumentHistoryResponse(BaseModel):
    history: list[DocumentVersionRecord]
    total_versions: int


class StreamingSummaryResponse(BaseModel):
    time_axis: str
    windows: dict[str, dict[str, Any]]
    lifetime: dict[str, Any]


class StreamingTimeseriesResponse(BaseModel):
    window_type: str
    lookback_minutes: int
    bucket_minutes: int
    time_axis: str
    buckets: list[dict[str, Any]]


class StreamingEventsResponse(BaseModel):
    events: list[dict[str, Any]]
    total_events: int


class DatasetDiffListResponse(BaseModel):
    diffs: list[dict[str, Any]]
    total_diffs: int


class DatasetDiffDetailResponse(BaseModel):
    diff: dict[str, Any]


class DatasetTrendsResponse(BaseModel):
    document_id: str
    file_name: str | None = None
    versions: list[dict[str, Any]]
    total_versions: int


class AlertTransitionRequest(BaseModel):
    state: Literal["open", "acknowledged", "resolved", "dismissed"]
    note: str | None = Field(default=None, max_length=500)


class DatasetRulesUpdateRequest(BaseModel):
    rules: dict[str, Any] = Field(default_factory=dict)


class QuarantineDecisionRequest(BaseModel):
    action: Literal["release", "reject"]
    note: str | None = Field(default=None, max_length=500)


class BulkDeleteRequest(BaseModel):
    document_ids: list[str] = Field(default_factory=list)
    version_ids: list[str] = Field(default_factory=list)
    permanent: bool = False
    confirm: bool = False

