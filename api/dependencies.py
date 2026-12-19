"""
FastAPI Service Dependencies (Phase 6)

Initializes and shares the existing Phase 1-5 RAG components cleanly,
while remaining easy to override in pytest/HTTPX tests.
"""

from functools import lru_cache
from pathlib import Path
from typing import Any

from src.embeddings import Embedder, VectorStore
from src.generation import GeminiGenerator
from src.evaluation import EvaluationStore
from src.ingestion.deletion_coordinator import DeletionCoordinator
from src.observability import ObservabilityStore
from src.quality import (
    AnomalyDetector,
    DataQualityStore,
    QualityAlertStore,
    SchemaDriftDetector,
)
from src.retrieval import ContextOptimizer, Reranker, Retriever
from src.streaming import (
    DocumentEventProducer,
    KafkaConfig,
    StreamingMetricsStore,
    verify_kafka_connection,
)
from src.structured import DatasetStore, StructuredAnalyzer, VersionDiffStore
from src.temporal import VersionStore


class RAGServices:
    """Container holding all shared Phase 2-7 RAG and structured data components."""

    def __init__(
        self,
        docs_dir: Path = Path("data/documents"),
        chroma_dir: str = "chroma_db",
        temporal_db_path: str = "temporal_history.db",
        structured_db_path: str = "structured_data.db",
        metrics_db_path: str = "streaming_metrics.db",
        quality_db_path: str = "data_quality.db",
        observability_db_path: str = "observability.db",
        evaluation_db_path: str = "evaluation.db",
        kafka_bootstrap_servers: str = "localhost:9092",
    ) -> None:
        self.docs_dir = Path(docs_dir)
        self.docs_dir.mkdir(parents=True, exist_ok=True)
        self.kafka_config = KafkaConfig(
            bootstrap_servers=kafka_bootstrap_servers,
            docs_dir=self.docs_dir,
            chroma_dir=chroma_dir,
            temporal_db_path=temporal_db_path,
            structured_db_path=structured_db_path,
            streaming_metrics_db_path=metrics_db_path,
            quality_db_path=quality_db_path,
        )

        self.embedder = Embedder()
        self.vector_store = VectorStore(persist_directory=chroma_dir)
        self.version_store = VersionStore(db_path=temporal_db_path)
        self.dataset_store = DatasetStore(db_path=structured_db_path)
        self.diff_store = VersionDiffStore(
            dataset_store=self.dataset_store,
            version_store=self.version_store,
        )
        self.metrics_store = StreamingMetricsStore(db_path=metrics_db_path)
        self.metrics_store.recover_incomplete_events()
        self.obs_store = ObservabilityStore(db_path=observability_db_path)
        self.obs_store.recover_expired_leases()
        self.eval_store = EvaluationStore(db_path=evaluation_db_path)
        self.quality_store = DataQualityStore(db_path=quality_db_path)
        self.drift_detector = SchemaDriftDetector(
            quality_store=self.quality_store,
            dataset_store=self.dataset_store,
            version_store=self.version_store,
            diff_store=self.diff_store,
        )
        self.anomaly_detector = AnomalyDetector(
            quality_store=self.quality_store,
            dataset_store=self.dataset_store,
            version_store=self.version_store,
        )
        self.alert_store = QualityAlertStore(self.quality_store)
        self.deletion_coordinator = DeletionCoordinator(
            docs_dir=self.docs_dir,
            version_store=self.version_store,
            dataset_store=self.dataset_store,
            vector_store=self.vector_store,
            quality_store=self.quality_store,
        )
        self.reranker = Reranker()
        self.context_optimizer = ContextOptimizer()
        self.retriever = Retriever(
            embedder=self.embedder,
            vector_store=self.vector_store,
            reranker=self.reranker,
            context_optimizer=self.context_optimizer,
            version_store=self.version_store,
        )
        self._generator: GeminiGenerator | None = None
        self._analyzer: StructuredAnalyzer | None = None

    def get_generator(self) -> GeminiGenerator:
        """Lazily initialize GeminiGenerator so non-LLM endpoints work without an API key."""
        if self._generator is None:
            self._generator = GeminiGenerator()
        return self._generator

    def get_analyzer(self) -> StructuredAnalyzer:
        """Lazily initialize StructuredAnalyzer sharing DatasetStore and VersionStore."""
        if self._analyzer is None:
            self._analyzer = StructuredAnalyzer(
                dataset_store=self.dataset_store,
                version_store=self.version_store,
                diff_store=self.diff_store,
            )
        return self._analyzer

    def is_gemini_configured(self) -> bool:
        """Safely check whether GeminiGenerator can initialize without exposing the key."""
        try:
            self.get_generator()
            return True
        except ValueError:
            return False

    def is_kafka_connected(self) -> bool:
        """Check whether the local Kafka broker is reachable."""
        try:
            verify_kafka_connection(self.kafka_config.bootstrap_servers, timeout=1.5)
            return True
        except RuntimeError:
            return False

    def try_publish_kafka_event(
        self,
        file_path: Path,
        is_modification: bool,
        logical_doc_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        """
        Publish DOCUMENT_ADDED or DOCUMENT_MODIFIED to Kafka if the broker is reachable.
        Returns True if published, False if Kafka is offline.
        """
        if not self.is_kafka_connected():
            return False

        producer = DocumentEventProducer(
            config=self.kafka_config,
            ensure_topics=True,
            version_store=self.version_store,
        )
        try:
            if is_modification:
                producer.publish_file_modified(
                    file_path, logical_doc_id=logical_doc_id, metadata=metadata
                )
            else:
                producer.publish_file_added(
                    file_path, logical_doc_id=logical_doc_id, metadata=metadata
                )
            return True
        finally:
            producer.close()


@lru_cache(maxsize=1)
def get_rag_services() -> RAGServices:
    """FastAPI dependency returning the singleton RAGServices instance."""
    return RAGServices()

