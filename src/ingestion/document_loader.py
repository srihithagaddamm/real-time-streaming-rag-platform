"""
Document Loader & Chunker (Phase 2 - Ingestion)

This module reads PDF and TXT files, extracts their text while keeping
track of metadata (document name and page number), and splits the text
into smaller overlapping chunks for embedding and retrieval.
"""

import hashlib
from pathlib import Path
from typing import Any

import pymupdf


def chunk_text(
    text: str,
    chunk_size: int = 500,
    chunk_overlap: int = 100,
) -> list[str]:
    """
    Split a long string of text into smaller, overlapping chunks.

    Overlap helps preserve context when an idea spans across chunk boundaries.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than 0.")
    if chunk_overlap < 0 or chunk_overlap >= chunk_size:
        raise ValueError("chunk_overlap must be >= 0 and smaller than chunk_size.")

    # Normalize extra whitespace so chunks are clean and readable.
    cleaned_text = " ".join(text.split())
    if not cleaned_text:
        return []

    chunks: list[str] = []
    start = 0
    text_length = len(cleaned_text)

    while start < text_length:
        end = start + chunk_size

        # If we are not at the end of the text, try to break at a space
        # so we don't cut a word in half—only if it still leaves forward progress.
        if end < text_length:
            last_space = cleaned_text.rfind(" ", start, end)
            if last_space > start + chunk_overlap:
                end = last_space

        chunk = cleaned_text[start:end].strip()
        if chunk:
            chunks.append(chunk)

        # If we reached the end of the text, stop.
        if end >= text_length:
            break

        # Move forward, stepping back by chunk_overlap characters,
        # while guaranteeing we always advance past `start`.
        next_start = end - chunk_overlap
        start = next_start if next_start > start else end

    return chunks


def _extract_pdf_pages(file_path: Path) -> list[tuple[int, str]]:
    """
    Extract text from each page of a PDF using PyMuPDF.

    Returns a list of (page_number, page_text) tuples (1-indexed).
    """
    pages: list[tuple[int, str]] = []

    try:
        with pymupdf.open(file_path) as pdf_doc:
            if pdf_doc.needs_pass:
                raise RuntimeError(f"PDF is password-protected and cannot be read: {file_path.name}")
            for page_index, page in enumerate(pdf_doc):
                page_text = page.get_text("text")
                if page_text and page_text.strip():
                    pages.append((page_index + 1, page_text))
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(f"Failed to read PDF '{file_path.name}': {exc}") from exc

    return pages


def _extract_txt_pages(file_path: Path) -> list[tuple[int, str]]:
    """
    Read a plain text (.txt) file.

    TXT files don't have physical pages, so we treat the file as page 1.
    """
    try:
        text = file_path.read_text(encoding="utf-8", errors="ignore")
    except OSError as exc:
        raise RuntimeError(f"Failed to read TXT '{file_path.name}': {exc}") from exc
    if not text.strip():
        return []
    return [(1, text)]


def load_document(
    file_path: str | Path,
    chunk_size: int = 500,
    chunk_overlap: int = 100,
) -> list[dict[str, Any]]:
    """
    Load a single PDF or TXT file and return a list of chunk dictionaries.

    Each chunk dictionary contains:
      - "text": the chunk string
      - "metadata": {"document_name": ..., "page_number": ..., "chunk_index": ...}
    """
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Document not found: {path}")

    suffix = path.suffix.lower()
    if suffix == ".pdf":
        pages = _extract_pdf_pages(path)
    elif suffix == ".txt":
        pages = _extract_txt_pages(path)
    else:
        raise ValueError(f"Unsupported file type '{suffix}'. Only .pdf and .txt are supported.")

    document_chunks: list[dict[str, Any]] = []
    chunk_counter = 0

    for page_number, page_text in pages:
        page_chunks = chunk_text(
            page_text,
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
        )
        for chunk in page_chunks:
            document_chunks.append(
                {
                    "text": chunk,
                    "metadata": {
                        "document_name": path.name,
                        "page_number": page_number,
                        "chunk_index": chunk_counter,
                    },
                }
            )
            chunk_counter += 1

    return document_chunks


def load_documents_from_directory(
    directory_path: str | Path,
    chunk_size: int = 500,
    chunk_overlap: int = 100,
) -> list[dict[str, Any]]:
    """
    Load and chunk all supported (.pdf, .txt) files in a directory.
    """
    directory = Path(directory_path)
    if not directory.exists():
        raise FileNotFoundError(f"Directory not found: {directory}")

    all_chunks: list[dict[str, Any]] = []
    supported_extensions = {".pdf", ".txt"}

    for file_path in sorted(directory.iterdir()):
        if file_path.is_file() and file_path.suffix.lower() in supported_extensions:
            try:
                chunks = load_document(
                    file_path,
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                )
                all_chunks.extend(chunks)
            except RuntimeError as exc:
                print(f"Warning: Skipping '{file_path.name}' ({exc})")

    return all_chunks


def compute_chunks_hash(chunks: list[dict[str, Any]]) -> str:
    """Compute a deterministic SHA-256 hash of a document's extracted chunks."""
    combined = "\n".join(chunk["text"] for chunk in chunks)
    return hashlib.sha256(combined.encode("utf-8")).hexdigest()


def load_documents_by_file(
    directory_path: str | Path,
    chunk_size: int = 500,
    chunk_overlap: int = 100,
) -> dict[str, list[dict[str, Any]]]:
    """
    Load and chunk all supported (.pdf, .txt) files in a directory,
    grouped by document filename.
    """
    directory = Path(directory_path)
    if not directory.exists():
        raise FileNotFoundError(f"Directory not found: {directory}")

    grouped: dict[str, list[dict[str, Any]]] = {}
    supported_extensions = {".pdf", ".txt"}

    for file_path in sorted(directory.iterdir()):
        if file_path.is_file() and file_path.suffix.lower() in supported_extensions:
            try:
                chunks = load_document(
                    file_path,
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                )
                if chunks:
                    grouped[file_path.name] = chunks
            except RuntimeError as exc:
                print(f"Warning: Skipping '{file_path.name}' ({exc})")

    return grouped

