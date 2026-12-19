"""Document ingestion package for loading and chunking PDF and TXT files."""

from src.ingestion.document_loader import (
    chunk_text,
    compute_chunks_hash,
    load_document,
    load_documents_by_file,
    load_documents_from_directory,
)
from src.ingestion.pipeline import ingest_file, soft_delete_file

__all__ = [
    "chunk_text",
    "compute_chunks_hash",
    "ingest_file",
    "load_document",
    "load_documents_by_file",
    "load_documents_from_directory",
    "soft_delete_file",
]

