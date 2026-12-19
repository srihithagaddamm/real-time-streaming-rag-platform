"""
Main Entry Point (Phase 4 - Temporal Reasoning RAG Pipeline)

Connects:
  1. Ingestion & Versioning (PDF/TXT -> content hash -> SQLite VersionStore)
  2. Embeddings & Vector Store (Sentence Transformers + versioned ChromaDB)
  3. Time-Aware Retrieval (Temporal + Metadata Filtering + Hybrid Search + Reranking + Optimization)
  4. Generation (Gemini API with version-aware citations & conflict handling)
"""

import argparse
from pathlib import Path

from src.embeddings import Embedder, VectorStore
from src.generation import GeminiGenerator
from src.ingestion import compute_chunks_hash, load_document, load_documents_by_file
from src.retrieval import ContextOptimizer, Reranker, Retriever
from src.temporal import VersionStore

DEFAULT_DOCS_DIR = Path("data/documents")
DEFAULT_CHROMA_DIR = "chroma_db"
DEFAULT_TEMPORAL_DB = "temporal_history.db"


def _register_and_store_document(
    doc_name: str,
    chunks: list[dict],
    embedder: Embedder,
    vector_store: VectorStore,
    version_store: VersionStore,
    valid_from: str | None = None,
    logical_doc_id: str | None = None,
) -> int:
    """Register a document version in SQLite, sync ChromaDB, and store new chunks."""
    content_hash = compute_chunks_hash(chunks)
    reg = version_store.register_document_version(
        document_name=doc_name,
        content_hash=content_hash,
        valid_from=valid_from,
        logical_doc_id=logical_doc_id,
        source_filename=doc_name,
    )
    ver = reg["version"]

    if reg["action"] == "unchanged":
        print(f"  - {doc_name}: unchanged (current: v{ver['version_number']}, id={ver['document_id']})")
        return 0

    for synced in reg.get("synced_versions", []):
        vector_store.sync_version_metadata(
            version_id=synced["version_id"],
            is_current=synced["is_current"],
            valid_to=synced["valid_to"],
            valid_from=synced["valid_from"],
        )

    for chunk in chunks:
        chunk["metadata"].update(
            {
                "document_id": ver["document_id"],
                "version_id": ver["version_id"],
                "version_number": ver["version_number"],
                "recorded_at": ver["recorded_at"],
                "valid_from": ver["valid_from"],
                "valid_to": ver["valid_to"] or "",
                "is_current": ver["is_current"],
                "content_hash": ver["content_hash"],
            }
        )

    stats = vector_store.add_chunks(chunks, embedder)
    print(
        f"  - {doc_name}: created v{ver['version_number']} (doc_id={ver['document_id']}, "
        f"valid_from={ver['valid_from']}, chunks_added={stats['added']})"
    )
    return stats["added"]


def ingest_documents(
    docs_dir: Path,
    embedder: Embedder,
    vector_store: VectorStore,
    version_store: VersionStore,
    valid_from: str | None = None,
) -> None:
    """
    Load PDF and TXT files from docs_dir, track versions in SQLite,
    and store only new/modified document versions in ChromaDB.
    """
    if not docs_dir.exists():
        docs_dir.mkdir(parents=True, exist_ok=True)
        print(f"Created documents folder at: {docs_dir}")
        print("Add .pdf or .txt files there and run again.")
        return

    print(f"\n[1/2] Scanning '{docs_dir}' for PDF and TXT files...")
    grouped_docs = load_documents_by_file(docs_dir)

    if not grouped_docs:
        print("No .pdf or .txt files with extractable text were found.")
        return

    total_added = 0
    for doc_name, chunks in grouped_docs.items():
        total_added += _register_and_store_document(
            doc_name=doc_name,
            chunks=chunks,
            embedder=embedder,
            vector_store=vector_store,
            version_store=version_store,
            valid_from=valid_from,
        )

    print(
        f"Ingestion complete -> New chunks added: {total_added}, "
        f"Total chunks in ChromaDB: {vector_store.count()}"
    )


def print_history(version_store: VersionStore, doc_name: str | None = None) -> None:
    """Display stored document version history from SQLite."""
    records = version_store.list_history(document_name=doc_name)
    if not records:
        print("No document version history found.")
        return

    print("\n--- Document Version History ---")
    for rec in records:
        current_tag = "CURRENT" if rec["is_current"] else "HISTORICAL"
        file_note = (
            f" file={rec['source_filename']}"
            if rec.get("source_filename") and rec["source_filename"] != rec["document_name"]
            else ""
        )
        print(
            f"- {rec['document_name']} ({rec['document_id']}) | v{rec['version_number']} ({rec['version_id']}) "
            f"[{current_tag}, status={rec['status']}]{file_note} "
            f"valid_from={rec['valid_from']} valid_to={rec['valid_to'] or 'present'}"
        )
    print()


def answer_question(
    question: str,
    retriever: Retriever,
    generator: GeminiGenerator,
    top_k: int = 4,
    max_distance: float | None = 0.80,
    min_similarity: float | None = None,
    document_name: str | None = None,
    page_number: int | None = None,
    search_mode: str = "hybrid",
    use_reranker: bool = True,
    min_rerank_score: float | None = None,
    time_mode: str = "current",
    as_of_date: str | None = None,
) -> None:
    """Retrieve relevant chunks for a question and print the Gemini answer."""
    try:
        retrieved = retriever.retrieve(
            question,
            top_k=top_k,
            max_distance=max_distance,
            min_similarity=min_similarity,
            document_name=document_name,
            page_number=page_number,
            search_mode=search_mode,
            use_reranker=use_reranker,
            min_rerank_score=min_rerank_score,
            time_mode=time_mode,
            as_of_date=as_of_date,
        )
        result = generator.generate_answer(question, retrieved)
    except (ValueError, RuntimeError) as err:
        print(f"\nError: {err}\n")
        return

    print("\n--- Answer ---")
    print(result["answer"])

    if result["sources"]:
        print("\n--- Retrieved Sources ---")
        for src in result["sources"]:
            ver_info = f"v{src['version_number']}, " if src.get("version_number") is not None else ""
            score_parts: list[str] = []
            if src.get("rerank_score") is not None:
                score_parts.append(f"rerank={src['rerank_score']:.2f}")
            if src.get("similarity_score") is not None:
                score_parts.append(f"sim={src['similarity_score']:.2f}")
            score_info = f" [{', '.join(score_parts)}]" if score_parts else ""
            print(
                f"- {src['document_name']} ({ver_info}Page {src['page_number']}){score_info}"
            )
    print()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Phase 4 Temporal Reasoning RAG Pipeline"
    )
    parser.add_argument(
        "--docs-dir",
        type=Path,
        default=DEFAULT_DOCS_DIR,
        help="Folder containing .pdf and .txt documents (default: data/documents)",
    )
    parser.add_argument(
        "--ingest-only",
        action="store_true",
        help="Only ingest documents and exit without starting Q&A.",
    )
    parser.add_argument(
        "--file",
        type=Path,
        default=None,
        help="Ingest a single specific PDF/TXT file (optionally paired with --doc-id).",
    )
    parser.add_argument(
        "--doc-id",
        type=str,
        default=None,
        help="Explicit logical document_id when ingesting a single --file revision.",
    )
    parser.add_argument(
        "--merge-docs",
        action="store_true",
        help="Merge --source-doc into --target-doc as a newer version of the same logical document.",
    )
    parser.add_argument(
        "--target-doc",
        type=str,
        default=None,
        help="Target logical document name or ID for --merge-docs.",
    )
    parser.add_argument(
        "--source-doc",
        type=str,
        default=None,
        help="Source document name or ID to merge into --target-doc.",
    )
    parser.add_argument(
        "--valid-from",
        type=str,
        default=None,
        help="Optional effective date (YYYY-MM-DD or ISO-8601) for newly ingested/target versions.",
    )
    parser.add_argument(
        "--delete-doc",
        type=str,
        default=None,
        help="Soft-delete a document by filename while preserving its history.",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="Show document version history from SQLite and exit.",
    )
    parser.add_argument(
        "--question",
        type=str,
        default=None,
        help="Ask a single question and exit (skips interactive mode).",
    )
    parser.add_argument(
        "--time-mode",
        choices=["current", "historical", "as_of", "all"],
        default="current",
        help="Temporal filter mode (default: current).",
    )
    parser.add_argument(
        "--as-of",
        type=str,
        default=None,
        help="Query information valid on a specific date (YYYY-MM-DD or ISO-8601).",
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=4,
        help="Number of final chunks to pass to Gemini (default: 4).",
    )
    parser.add_argument(
        "--search-mode",
        choices=["hybrid", "semantic", "keyword"],
        default="hybrid",
        help="Retrieval mode: hybrid (default), semantic, or keyword.",
    )
    parser.add_argument(
        "--doc-name",
        type=str,
        default=None,
        help="Optional metadata filter: only search inside this document filename.",
    )
    parser.add_argument(
        "--page",
        type=int,
        default=None,
        help="Optional metadata filter: only search this page number.",
    )
    parser.add_argument(
        "--max-distance",
        type=float,
        default=0.80,
        help="Maximum cosine distance for semantic matches (default: 0.80).",
    )
    parser.add_argument(
        "--min-similarity",
        type=float,
        default=None,
        help="Minimum cosine similarity (0.0 to 1.0); overrides --max-distance if set.",
    )
    parser.add_argument(
        "--min-rerank-score",
        type=float,
        default=None,
        help="Minimum Cross-Encoder rerank score (0.0 to 1.0) to keep a chunk.",
    )
    parser.add_argument(
        "--no-rerank",
        action="store_true",
        help="Disable Cross-Encoder reranking.",
    )
    args = parser.parse_args()

    if args.top_k <= 0:
        print("Configuration error: --top-k must be greater than 0.")
        return
    if args.max_distance < 0:
        print("Configuration error: --max-distance must be >= 0.")
        return
    if args.min_similarity is not None and not 0.0 <= args.min_similarity <= 1.0:
        print("Configuration error: --min-similarity must be between 0.0 and 1.0.")
        return

    version_store = VersionStore(db_path=DEFAULT_TEMPORAL_DB)
    vector_store = VectorStore(persist_directory=DEFAULT_CHROMA_DIR)

    if args.history:
        print_history(version_store, doc_name=args.doc_name)
        return

    if args.merge_docs:
        if not args.target_doc or not args.source_doc:
            print("Configuration error: --merge-docs requires both --target-doc and --source-doc.")
            return
        try:
            merge_res = version_store.merge_documents(
                target_doc_name=args.target_doc,
                source_doc_name=args.source_doc,
                target_valid_from=args.valid_from,
            )
            for sv in merge_res["synced_versions"]:
                vector_store.sync_version_metadata(
                    version_id=sv["version_id"],
                    is_current=sv["is_current"],
                    valid_to=sv["valid_to"],
                    valid_from=sv["valid_from"],
                    document_id=sv["document_id"],
                    version_number=sv["version_number"],
                )
            print(
                f"Merged '{args.source_doc}' into '{merge_res['target_document_name']}' "
                f"({merge_res['target_document_id']})."
            )
            print_history(version_store, doc_name=merge_res["target_document_id"])
        except ValueError as err:
            print(f"Merge error: {err}")
        return

    if args.delete_doc:
        deactivated = version_store.soft_delete_document(args.delete_doc)
        if deactivated is None:
            print(f"Document '{args.delete_doc}' was not found or is already deleted.")
        else:
            vector_store.sync_version_metadata(
                version_id=deactivated["version_id"],
                is_current=False,
                valid_to=deactivated["valid_to"],
            )
            print(
                f"Soft-deleted '{args.delete_doc}' (v{deactivated['version_number']} marked inactive; history preserved)."
            )
        return

    print("Initializing embedding model, ChromaDB, and temporal store...")
    embedder = Embedder()

    # Step 1: Ingest & version documents
    try:
        if args.file is not None:
            chunks = load_document(args.file)
            _register_and_store_document(
                doc_name=args.file.name,
                chunks=chunks,
                embedder=embedder,
                vector_store=vector_store,
                version_store=version_store,
                valid_from=args.valid_from,
                logical_doc_id=args.doc_id,
            )
        else:
            ingest_documents(
                args.docs_dir,
                embedder,
                vector_store,
                version_store,
                valid_from=args.valid_from,
            )
    except (ValueError, FileNotFoundError, RuntimeError) as err:
        print(f"Ingestion error: {err}")
        return

    if args.ingest_only:
        return

    if vector_store.count() == 0:
        print(
            "\nThe vector database is empty. Add a .pdf or .txt file to "
            f"'{args.docs_dir}' before asking questions."
        )
        return

    # Step 2: Initialize Reranker, ContextOptimizer, Retriever & Gemini Generator
    reranker = None if args.no_rerank else Reranker()
    optimizer = ContextOptimizer()
    retriever = Retriever(
        embedder=embedder,
        vector_store=vector_store,
        reranker=reranker,
        context_optimizer=optimizer,
        version_store=version_store,
    )

    try:
        generator = GeminiGenerator()
    except ValueError as err:
        print(f"\nConfiguration error: {err}")
        return

    effective_time_mode = "as_of" if args.as_of else args.time_mode

    # Single-question mode
    if args.question is not None:
        if not args.question.strip():
            print("\nError: --question cannot be empty.")
            return
        answer_question(
            args.question,
            retriever,
            generator,
            top_k=args.top_k,
            max_distance=args.max_distance,
            min_similarity=args.min_similarity,
            document_name=args.doc_name,
            page_number=args.page,
            search_mode=args.search_mode,
            use_reranker=not args.no_rerank,
            min_rerank_score=args.min_rerank_score,
            time_mode=effective_time_mode,
            as_of_date=args.as_of,
        )
        return

    # Interactive Q&A loop
    print(f"\n[2/2] Ready for questions (time_mode={effective_time_mode})! Type 'exit' or 'quit' to stop.\n")
    while True:
        try:
            question = input("Your question: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nGoodbye!")
            break

        if not question:
            continue
        if question.lower() in {"exit", "quit"}:
            print("Goodbye!")
            break

        answer_question(
            question,
            retriever,
            generator,
            top_k=args.top_k,
            max_distance=args.max_distance,
            min_similarity=args.min_similarity,
            document_name=args.doc_name,
            page_number=args.page,
            search_mode=args.search_mode,
            use_reranker=not args.no_rerank,
            min_rerank_score=args.min_rerank_score,
            time_mode=effective_time_mode,
            as_of_date=args.as_of,
        )


if __name__ == "__main__":
    main()
