"""
Cross-Encoder Reranker (Phase 3 - Reranking)

Bi-encoder embeddings (used in ChromaDB) encode the question and each chunk
separately, which is fast but approximate. A Cross-Encoder reads the question
and chunk TOGETHER to score how well the chunk actually answers the question.
"""

import math
import os
from typing import Any

os.environ.setdefault("HF_HUB_DISABLE_XET", "1")

from sentence_transformers import CrossEncoder


def _sigmoid(x: float) -> float:
    """Convert a raw Cross-Encoder logit into a 0-to-1 probability score."""
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    exp_x = math.exp(x)
    return exp_x / (1.0 + exp_x)


class Reranker:
    """Reranks retrieved chunks using a lightweight Sentence-Transformers CrossEncoder."""

    def __init__(
        self,
        model_name: str = "cross-encoder/ms-marco-MiniLM-L-6-v2",
    ) -> None:
        self.model_name = model_name
        self.model = CrossEncoder(model_name)

    def rerank(
        self,
        question: str,
        chunks: list[dict[str, Any]],
        top_n: int | None = None,
    ) -> list[dict[str, Any]]:
        """
        Score and sort chunks from most relevant to least relevant.

        Adds 'rerank_score' (0.0 to 1.0) to each chunk dictionary.
        """
        if not chunks:
            return []

        pairs = [(question, chunk["text"]) for chunk in chunks]
        raw_scores = self.model.predict(pairs)

        reranked: list[dict[str, Any]] = []
        for chunk, raw_score in zip(chunks, raw_scores):
            updated = dict(chunk)
            updated["rerank_score"] = round(_sigmoid(float(raw_score)), 4)
            reranked.append(updated)

        reranked.sort(key=lambda item: item["rerank_score"], reverse=True)

        if top_n is not None and top_n > 0:
            return reranked[:top_n]
        return reranked

