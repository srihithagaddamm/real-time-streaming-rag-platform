"""
Text Embedder (Phase 2 - Embeddings)

Uses Sentence Transformers to convert text chunks and user questions
into numerical vectors (embeddings) so we can search by meaning.
"""

import os

# Avoid potential hangs from huggingface_hub's xet transfer on some macOS setups.
os.environ.setdefault("HF_HUB_DISABLE_XET", "1")

from sentence_transformers import SentenceTransformer


class Embedder:
    """Wrapper around a SentenceTransformer embedding model."""

    def __init__(self, model_name: str = "all-MiniLM-L6-v2") -> None:
        self.model_name = model_name
        # Loads the local embedding model (downloads automatically on first run).
        self.model = SentenceTransformer(model_name)

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        """Convert a list of text strings into a list of embedding vectors."""
        if not texts:
            return []
        embeddings = self.model.encode(texts, convert_to_numpy=True)
        return embeddings.tolist()

    def embed_query(self, query: str) -> list[float]:
        """Convert a single user question into an embedding vector."""
        embedding = self.model.encode(query, convert_to_numpy=True)
        return embedding.tolist()

