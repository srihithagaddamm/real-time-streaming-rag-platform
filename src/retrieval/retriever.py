"""
Advanced Retriever (Phase 3 - Hybrid Search, Metadata Filtering, Reranking & Optimization)

Supports:
  1. Metadata filtering by document_name and page_number
  2. Semantic search (ChromaDB + Sentence Transformers)
  3. Keyword search (BM25Okapi via rank-bm25)
  4. Hybrid search combining semantic + keyword ranks using Reciprocal Rank Fusion (RRF)
  5. Similarity score handling & configurable relevance thresholds
  6. Cross-Encoder reranking & context optimization (when configured)
"""

import re
from typing import Any

from rank_bm25 import BM25Okapi

from src.embeddings.embedder import Embedder
from src.embeddings.vector_store import VectorStore
from src.retrieval.context_optimizer import ContextOptimizer
from src.retrieval.reranker import Reranker
from src.temporal.version_store import VersionStore


def _tokenize(text: str) -> list[str]:
    """Simple, beginner-friendly word tokenizer for BM25 keyword search."""
    return re.findall(r"\w+", text.lower())


class Retriever:
    """Retrieves, fuses, reranks, and optimizes relevant chunks from ChromaDB."""

    def __init__(
        self,
        embedder: Embedder,
        vector_store: VectorStore,
        reranker: Reranker | None = None,
        context_optimizer: ContextOptimizer | None = None,
        version_store: VersionStore | None = None,
    ) -> None:
        self.embedder = embedder
        self.vector_store = vector_store
        self.reranker = reranker
        self.context_optimizer = context_optimizer
        self.version_store = version_store

    def _semantic_search(
        self,
        question: str,
        top_k: int,
        document_name: str | None = None,
        page_number: int | None = None,
        allowed_version_ids: list[str] | None = None,
        max_distance: float | None = 0.80,
    ) -> list[dict[str, Any]]:
        """Run dense vector similarity search in ChromaDB with optional metadata & version filters."""
        query_embedding = self.embedder.embed_query(question)
        results = self.vector_store.query(
            query_embedding=query_embedding,
            top_k=top_k,
            document_name=document_name,
            page_number=page_number,
            allowed_version_ids=allowed_version_ids,
        )

        if max_distance is None:
            return results

        return [
            item
            for item in results
            if item.get("distance") is None or item["distance"] <= max_distance
        ]

    def _keyword_search(
        self,
        question: str,
        top_k: int,
        document_name: str | None = None,
        page_number: int | None = None,
        allowed_version_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Run BM25 keyword search over chunks matching optional metadata & version filters."""
        corpus_chunks = self.vector_store.get_chunks(
            document_name=document_name,
            page_number=page_number,
            allowed_version_ids=allowed_version_ids,
        )
        if not corpus_chunks:
            return []

        query_tokens = _tokenize(question)
        if not query_tokens:
            return []

        tokenized_corpus = [_tokenize(chunk["text"]) for chunk in corpus_chunks]
        bm25 = BM25Okapi(tokenized_corpus)
        scores = bm25.get_scores(query_tokens)

        scored_chunks: list[dict[str, Any]] = []
        for chunk, score in zip(corpus_chunks, scores):
            if float(score) > 0.0:
                enriched = dict(chunk)
                enriched["keyword_score"] = round(float(score), 4)
                scored_chunks.append(enriched)

        scored_chunks.sort(key=lambda item: item["keyword_score"], reverse=True)
        return scored_chunks[:top_k]

    def _fuse_results(
        self,
        semantic_hits: list[dict[str, Any]],
        keyword_hits: list[dict[str, Any]],
        semantic_weight: float = 0.6,
        keyword_weight: float = 0.4,
        rrf_k: int = 60,
    ) -> list[dict[str, Any]]:
        """
        Combine semantic and keyword rankings using Reciprocal Rank Fusion (RRF).

        RRF avoids scale mismatch between cosine similarity (0..1) and BM25 scores (0..inf).
        """
        fused_by_id: dict[str, dict[str, Any]] = {}

        for rank, item in enumerate(semantic_hits, start=1):
            chunk_id = item["id"]
            entry = dict(item)
            entry["hybrid_score"] = semantic_weight / (rrf_k + rank)
            fused_by_id[chunk_id] = entry

        for rank, item in enumerate(keyword_hits, start=1):
            chunk_id = item["id"]
            rrf_contribution = keyword_weight / (rrf_k + rank)
            if chunk_id in fused_by_id:
                fused_by_id[chunk_id]["hybrid_score"] += rrf_contribution
                fused_by_id[chunk_id]["keyword_score"] = item.get("keyword_score")
            else:
                entry = dict(item)
                entry["hybrid_score"] = rrf_contribution
                fused_by_id[chunk_id] = entry

        fused = list(fused_by_id.values())
        for entry in fused:
            entry["hybrid_score"] = round(entry["hybrid_score"], 6)

        fused.sort(key=lambda item: item["hybrid_score"], reverse=True)
        return fused

    def retrieve(
        self,
        question: str,
        top_k: int = 4,
        max_distance: float | None = 0.80,
        min_similarity: float | None = None,
        document_name: str | None = None,
        page_number: int | None = None,
        search_mode: str = "hybrid",
        use_reranker: bool = True,
        use_optimizer: bool = True,
        min_rerank_score: float | None = None,
        time_mode: str = "current",
        as_of_date: str | None = None,
        explicit_version_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Retrieve relevant chunks using semantic, keyword, or hybrid search,
        with optional metadata filtering, temporal filtering, reranking, and optimization.
        """
        cleaned_question = question.strip()
        if not cleaned_question:
            raise ValueError("Question cannot be empty.")
        if top_k <= 0:
            raise ValueError("top_k must be greater than 0.")
        if search_mode not in {"hybrid", "semantic", "keyword"}:
            raise ValueError("search_mode must be 'hybrid', 'semantic', or 'keyword'.")

        # Resolve allowed version IDs from SQLite VersionStore when configured.
        allowed_version_ids: list[str] | None = None
        chroma_doc_filter = document_name
        if explicit_version_ids is not None:
            if self.version_store is not None:
                all_hist = {h["version_id"]: h for h in self.version_store.list_history()}
                allowed_version_ids = [
                    vid for vid in explicit_version_ids
                    if vid in all_hist and all_hist[vid].get("status") not in {"deleted", "quarantined", "rejected"} and not all_hist[vid].get("is_deleted")
                ]
            else:
                allowed_version_ids = list(explicit_version_ids)
            if not allowed_version_ids:
                return []
            chroma_doc_filter = None
        elif self.version_store is not None:
            effective_time_mode = "as_of" if as_of_date else time_mode
            allowed_version_ids = self.version_store.get_versions_for_query(
                time_mode=effective_time_mode,
                target_date=as_of_date,
                document_name=document_name,
            )
            if not allowed_version_ids:
                return []
            # VersionStore already resolved the logical document filter to exact version_ids,
            # so versions with different source filenames are all included.
            chroma_doc_filter = None

        # Convert min_similarity (0..1) to max_distance if provided.
        effective_max_distance = max_distance
        if min_similarity is not None:
            if not 0.0 <= min_similarity <= 1.0:
                raise ValueError("min_similarity must be between 0.0 and 1.0.")
            effective_max_distance = 1.0 - min_similarity

        if effective_max_distance is not None and effective_max_distance < 0:
            raise ValueError("max_distance must be >= 0 or None.")

        # Fetch a wider candidate pool when reranking or optimizing.
        will_rerank = use_reranker and self.reranker is not None
        will_optimize = use_optimizer and self.context_optimizer is not None
        candidate_k = max(top_k * 3, 10) if (will_rerank or will_optimize) else top_k

        if search_mode == "semantic":
            candidates = self._semantic_search(
                cleaned_question,
                top_k=candidate_k,
                document_name=chroma_doc_filter,
                page_number=page_number,
                allowed_version_ids=allowed_version_ids,
                max_distance=effective_max_distance,
            )
        elif search_mode == "keyword":
            candidates = self._keyword_search(
                cleaned_question,
                top_k=candidate_k,
                document_name=chroma_doc_filter,
                page_number=page_number,
                allowed_version_ids=allowed_version_ids,
            )
        else:
            semantic_hits = self._semantic_search(
                cleaned_question,
                top_k=candidate_k,
                document_name=chroma_doc_filter,
                page_number=page_number,
                allowed_version_ids=allowed_version_ids,
                max_distance=effective_max_distance,
            )
            keyword_hits = self._keyword_search(
                cleaned_question,
                top_k=candidate_k,
                document_name=chroma_doc_filter,
                page_number=page_number,
                allowed_version_ids=allowed_version_ids,
            )
            candidates = self._fuse_results(semantic_hits, keyword_hits)

        if not candidates:
            return []

        if will_rerank and self.reranker is not None:
            candidates = self.reranker.rerank(cleaned_question, candidates)

        if will_optimize and self.context_optimizer is not None:
            return self.context_optimizer.optimize(
                candidates,
                max_chunks=top_k,
                min_rerank_score=min_rerank_score,
            )

        return candidates[:top_k]
