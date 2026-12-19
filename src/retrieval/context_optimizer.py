"""
Context Optimizer (Phase 3 - Context Optimization)

Cleans and trims retrieved chunks before sending them to Gemini:
  1. Drops chunks that fall below relevance thresholds.
  2. Removes exact and near-duplicate chunks (from overlapping splits).
  3. Enforces max_chunks and max_context_chars budgets.
"""

import re
from typing import Any


def _word_set(text: str) -> set[str]:
    """Extract lowercase word tokens for overlap comparison."""
    return set(re.findall(r"\w+", text.lower()))


def _jaccard_similarity(set_a: set[str], set_b: set[str]) -> float:
    """Compute Jaccard similarity between two token sets."""
    if not set_a or not set_b:
        return 0.0
    intersection = len(set_a & set_b)
    union = len(set_a | set_b)
    return intersection / union if union else 0.0


class ContextOptimizer:
    """Filters irrelevant chunks, deduplicates overlaps, and caps context size."""

    def __init__(
        self,
        duplicate_threshold: float = 0.85,
        max_context_chars: int = 4000,
    ) -> None:
        if not 0.0 < duplicate_threshold <= 1.0:
            raise ValueError("duplicate_threshold must be in (0.0, 1.0].")
        if max_context_chars <= 0:
            raise ValueError("max_context_chars must be greater than 0.")

        self.duplicate_threshold = duplicate_threshold
        self.max_context_chars = max_context_chars

    def optimize(
        self,
        chunks: list[dict[str, Any]],
        max_chunks: int = 4,
        min_rerank_score: float | None = None,
    ) -> list[dict[str, Any]]:
        """
        Optimize a ranked list of chunks before passing them to Gemini.
        """
        if not chunks or max_chunks <= 0:
            return []

        selected: list[dict[str, Any]] = []
        selected_token_sets: list[set[str]] = []
        seen_texts: set[str] = set()
        total_chars = 0

        for chunk in chunks:
            # 1. Drop chunks below rerank threshold (if reranking was used).
            rerank_score = chunk.get("rerank_score")
            if (
                min_rerank_score is not None
                and rerank_score is not None
                and rerank_score < min_rerank_score
            ):
                continue

            text = (chunk.get("text") or "").strip()
            if not text:
                continue

            # 2. Skip exact text duplicates.
            normalized = " ".join(text.lower().split())
            if normalized in seen_texts:
                continue

            # 3. Skip near-duplicate chunks (e.g., heavily overlapping neighbors).
            tokens = _word_set(text)
            is_near_duplicate = any(
                _jaccard_similarity(tokens, prev_tokens) >= self.duplicate_threshold
                for prev_tokens in selected_token_sets
            )
            if is_near_duplicate:
                continue

            # 4. Enforce character budget (always allow at least 1 chunk if under max_chunks).
            if selected and (total_chars + len(text) > self.max_context_chars):
                break

            seen_texts.add(normalized)
            selected_token_sets.append(tokens)
            selected.append(chunk)
            total_chars += len(text)

            if len(selected) >= max_chunks:
                break

        return selected

