"""
Vector Database Store (Phase 2 - Vector Database)

Uses ChromaDB to store document chunks, their embeddings, and metadata.
Generates deterministic IDs so duplicate chunks are skipped instead of stored twice.
"""

import hashlib
from typing import Any

import chromadb

from src.embeddings.embedder import Embedder


def _make_chunk_id(
    document_name: str,
    page_number: int,
    text: str,
    version_id: str | None = None,
    chunk_index: int | None = None,
) -> str:
    """
    Create a deterministic ID for a chunk.

    When version_id is provided, chunk IDs are version-specific so old and new
    versions of the same document never overwrite each other in ChromaDB.
    """
    scope = version_id if version_id else document_name
    idx_part = f"::chunk_{chunk_index}" if chunk_index is not None else ""
    raw = f"{scope}::page_{page_number}{idx_part}::{text}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class VectorStore:
    """Manages storing and querying document chunks in ChromaDB."""

    def __init__(
        self,
        persist_directory: str = "chroma_db",
        collection_name: str = "rag_documents",
    ) -> None:
        self.persist_directory = persist_directory
        self.collection_name = collection_name

        # PersistentClient saves the database to disk so you don't lose data on exit.
        self.client = chromadb.PersistentClient(path=persist_directory)
        self.collection = self.client.get_or_create_collection(
            name=collection_name,
            metadata={"hnsw:space": "cosine"},
        )

    def add_chunks(
        self,
        chunks: list[dict[str, Any]],
        embedder: Embedder,
    ) -> dict[str, int]:
        """
        Embed and store chunks in ChromaDB, skipping any duplicates.

        Returns a summary dictionary with 'added' and 'skipped' counts.
        """
        if not chunks:
            return {"added": 0, "skipped": 0}

        # 1. Deduplicate within the incoming batch itself.
        unique_chunks: dict[str, dict[str, Any]] = {}
        duplicate_in_batch = 0

        for chunk in chunks:
            meta = chunk["metadata"]
            chunk_id = _make_chunk_id(
                document_name=meta["document_name"],
                page_number=meta["page_number"],
                text=chunk["text"],
                version_id=meta.get("version_id"),
                chunk_index=meta.get("chunk_index") if meta.get("version_id") else None,
            )
            if chunk_id in unique_chunks:
                duplicate_in_batch += 1
            else:
                unique_chunks[chunk_id] = chunk

        # 2. Check which IDs already exist in ChromaDB.
        candidate_ids = list(unique_chunks.keys())
        existing_records = self.collection.get(ids=candidate_ids, include=[])
        existing_ids = set(existing_records["ids"])

        # 3. Filter down to only new chunks.
        new_ids: list[str] = []
        new_texts: list[str] = []
        new_metadatas: list[dict[str, Any]] = []

        for chunk_id, chunk in unique_chunks.items():
            if chunk_id not in existing_ids:
                new_ids.append(chunk_id)
                new_texts.append(chunk["text"])
                new_metadatas.append(chunk["metadata"])

        skipped_count = duplicate_in_batch + len(existing_ids)

        if not new_ids:
            return {"added": 0, "skipped": skipped_count}

        # 4. Generate embeddings only for new chunks and store them.
        embeddings = embedder.embed_texts(new_texts)
        self.collection.add(
            ids=new_ids,
            documents=new_texts,
            embeddings=embeddings,
            metadatas=new_metadatas,
        )

        return {"added": len(new_ids), "skipped": skipped_count}

    @staticmethod
    def _build_where_filter(
        document_name: str | None = None,
        page_number: int | None = None,
        allowed_version_ids: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """Build a ChromaDB `where` filter for metadata and temporal version IDs."""
        conditions: list[dict[str, Any]] = []
        if document_name is not None and document_name.strip():
            conditions.append({"document_name": document_name.strip()})
        if page_number is not None:
            conditions.append({"page_number": page_number})
        if allowed_version_ids is not None:
            conditions.append({"version_id": {"$in": allowed_version_ids}})

        if not conditions:
            return None
        if len(conditions) == 1:
            return conditions[0]
        return {"$and": conditions}

    def query(
        self,
        query_embedding: list[float],
        top_k: int = 4,
        document_name: str | None = None,
        page_number: int | None = None,
        allowed_version_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Retrieve the top_k most similar chunks for a given query embedding,
        optionally filtered by document_name, page_number, and allowed_version_ids.
        """
        if allowed_version_ids is not None and len(allowed_version_ids) == 0:
            return []

        total_docs = self.collection.count()
        if total_docs == 0:
            return []

        where_filter = self._build_where_filter(
            document_name=document_name,
            page_number=page_number,
            allowed_version_ids=allowed_version_ids,
        )
        n_results = min(top_k, total_docs)

        query_kwargs: dict[str, Any] = {
            "query_embeddings": [query_embedding],
            "n_results": n_results,
            "include": ["documents", "metadatas", "distances"],
        }
        if where_filter is not None:
            query_kwargs["where"] = where_filter

        results = self.collection.query(**query_kwargs)

        matches: list[dict[str, Any]] = []
        ids = results.get("ids", [[]])[0]
        documents = results.get("documents", [[]])[0]
        metadatas = results.get("metadatas", [[]])[0]
        distances = results.get("distances", [[]])[0]

        for chunk_id, text, metadata, distance in zip(ids, documents, metadatas, distances):
            similarity = max(0.0, 1.0 - float(distance))
            matches.append(
                {
                    "id": chunk_id,
                    "text": text,
                    "metadata": metadata,
                    "distance": float(distance),
                    "similarity_score": round(similarity, 4),
                }
            )

        return matches

    def get_chunks(
        self,
        document_name: str | None = None,
        page_number: int | None = None,
        allowed_version_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Fetch stored chunks (with id, text, metadata), optionally filtered by metadata
        and allowed_version_ids. Used by keyword (BM25) search in hybrid retrieval.
        """
        if allowed_version_ids is not None and len(allowed_version_ids) == 0:
            return []
        if self.collection.count() == 0:
            return []

        where_filter = self._build_where_filter(
            document_name=document_name,
            page_number=page_number,
            allowed_version_ids=allowed_version_ids,
        )
        get_kwargs: dict[str, Any] = {"include": ["documents", "metadatas"]}
        if where_filter is not None:
            get_kwargs["where"] = where_filter

        records = self.collection.get(**get_kwargs)
        chunks: list[dict[str, Any]] = []
        for chunk_id, text, metadata in zip(
            records.get("ids", []),
            records.get("documents", []),
            records.get("metadatas", []),
        ):
            chunks.append(
                {
                    "id": chunk_id,
                    "text": text,
                    "metadata": metadata,
                }
            )
        return chunks

    def sync_version_metadata(
        self,
        version_id: str,
        is_current: bool,
        valid_to: str | None = None,
        valid_from: str | None = None,
        document_id: str | None = None,
        version_number: int | None = None,
    ) -> int:
        """
        Update temporal metadata on all ChromaDB chunks belonging to a version_id.
        """
        records = self.collection.get(
            where={"version_id": version_id},
            include=["metadatas"],
        )
        ids = records.get("ids", [])
        metadatas = records.get("metadatas", [])
        if not ids:
            return 0

        updated_metadatas: list[dict[str, Any]] = []
        for meta in metadatas:
            new_meta = dict(meta)
            new_meta["is_current"] = is_current
            new_meta["valid_to"] = valid_to or ""
            if valid_from is not None:
                new_meta["valid_from"] = valid_from
            if document_id is not None:
                new_meta["document_id"] = document_id
            if version_number is not None:
                new_meta["version_number"] = version_number
            updated_metadatas.append(new_meta)

        self.collection.update(ids=ids, metadatas=updated_metadatas)
        return len(ids)

    def list_documents(self) -> list[str]:
        """Return a sorted list of unique document names stored in ChromaDB."""
        if self.collection.count() == 0:
            return []
        records = self.collection.get(include=["metadatas"])
        names = {
            meta["document_name"]
            for meta in records.get("metadatas", [])
            if meta and "document_name" in meta
        }
        return sorted(names)

    def count(self) -> int:
        """Return the total number of chunks currently stored in ChromaDB."""
        return self.collection.count()

