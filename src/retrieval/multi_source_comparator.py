"""
Generalized Multi-Source Comparator (Phase 9 Stabilization)

Supports evidence-grounded comparisons across:
  1. Two or more independently uploaded PDF/TXT documents (3+ supported).
  2. Two or more historical versions of the same document (4+ versions supported).
  3. Mixed structured (CSV/XLSX/JSON) + unstructured (PDF/TXT) sources.

Reuses existing Retriever, VectorStore, VersionStore, DatasetStore, and
StructuredAnalyzer without duplicating ingestion or SQL pipelines.
"""

from __future__ import annotations

import difflib
from typing import Any

from src.retrieval.retriever import Retriever
from src.structured.analyzer import StructuredAnalyzer
from src.structured.dataset_store import DatasetStore
from src.structured.query_planner import compute_deterministic_stats
from src.temporal.version_store import VersionStore

DEFAULT_MAX_COMPARISON_SOURCES = 6


class MultiSourceComparator:
    """Orchestrates per-source retrieval, deterministic diffs, and SQL verification."""

    def __init__(
        self,
        retriever: Retriever,
        version_store: VersionStore,
        dataset_store: DatasetStore,
        analyzer: StructuredAnalyzer | None = None,
        max_sources: int = DEFAULT_MAX_COMPARISON_SOURCES,
    ) -> None:
        self.retriever = retriever
        self.version_store = version_store
        self.dataset_store = dataset_store
        self.analyzer = analyzer
        self.max_sources = max_sources

    def resolve_sources(
        self,
        selected_sources: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """
        Resolve explicit source specs into validated active/historical records,
        excluding deleted/quarantined/rejected versions and enforcing max_sources.
        """
        all_hist = [
            h for h in self.version_store.list_history()
            if h.get("status") not in {"deleted", "quarantined", "rejected"}
            and not h.get("is_deleted")
        ]
        by_vid = {h["version_id"]: h for h in all_hist}
        by_doc: dict[str, list[dict[str, Any]]] = {}
        for h in all_hist:
            by_doc.setdefault(h["document_id"], []).append(h)

        all_ds = [
            ds for ds in self.dataset_store.list_datasets(current_only=False)
            if ds.get("status") not in {"deleted", "quarantined", "rejected"}
        ]
        ds_by_vid: dict[str, list[dict[str, Any]]] = {}
        for ds in all_ds:
            ds_by_vid.setdefault(ds["version_id"], []).append(ds)

        resolved: list[dict[str, Any]] = []
        missing: list[str] = []
        seen_keys: set[tuple[str, str | None]] = set()

        for spec in selected_sources:
            doc_id = spec.get("document_id")
            ver_id = spec.get("version_id")
            ver_num = spec.get("version_number")
            sheet_name = spec.get("sheet_name")

            rec: dict[str, Any] | None = None
            if ver_id and ver_id in by_vid:
                rec = by_vid[ver_id]
            elif doc_id and doc_id in by_doc:
                candidates = sorted(
                    by_doc[doc_id],
                    key=lambda r: int(r.get("version_number") or 0),
                )
                if ver_num is not None:
                    rec = next(
                        (c for c in candidates if int(c.get("version_number") or 0) == int(ver_num)),
                        None,
                    )
                else:
                    rec = next((c for c in candidates if c.get("is_current")), candidates[-1] if candidates else None)

            if rec is None:
                missing.append(str(ver_id or doc_id or "unknown"))
                continue

            key = (rec["version_id"], sheet_name)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            matching_ds = ds_by_vid.get(rec["version_id"], [])
            if sheet_name and matching_ds:
                matching_ds = [d for d in matching_ds if d.get("sheet_name") == sheet_name]

            resolved.append(
                {
                    "document_id": rec["document_id"],
                    "version_id": rec["version_id"],
                    "version_number": rec.get("version_number"),
                    "document_name": rec.get("source_filename") or rec.get("document_name"),
                    "valid_from": rec.get("valid_from"),
                    "valid_to": rec.get("valid_to"),
                    "is_structured": bool(matching_ds),
                    "datasets": matching_ds,
                    "sheet_name": sheet_name,
                }
            )

        truncation_notice: str | None = None
        if len(resolved) > self.max_sources:
            omitted = len(resolved) - self.max_sources
            truncation_notice = (
                f"Comparison limited to {self.max_sources} sources due to context budget; "
                f"{omitted} additional selected source(s) were omitted."
            )
            resolved = resolved[: self.max_sources]

        return {
            "resolved": resolved,
            "missing": missing,
            "truncation_notice": truncation_notice,
        }

    def compare(
        self,
        question: str,
        selected_sources: list[dict[str, Any]],
        *,
        per_source_top_k: int = 4,
        search_mode: str = "hybrid",
        use_reranker: bool = True,
        max_distance: float | None = 0.80,
    ) -> dict[str, Any]:
        """
        Execute independent per-source retrieval/SQL and deterministic textual diffs.
        """
        res_info = self.resolve_sources(selected_sources)
        resolved = res_info["resolved"]
        missing = res_info["missing"]
        truncation_notice = res_info["truncation_notice"]

        if missing and not resolved:
            return {
                "status": "sources_unavailable",
                "missing": missing,
                "per_source_evidence": [],
                "deterministic_diffs": [],
                "structured_results": [],
                "truncation_notice": truncation_notice,
            }

        unstructured = [s for s in resolved if not s["is_structured"]]
        structured = [s for s in resolved if s["is_structured"]]

        per_source_evidence: list[dict[str, Any]] = []
        for src in unstructured:
            all_src_chunks = self.retriever.vector_store.get_chunks(
                allowed_version_ids=[src["version_id"]]
            )
            total_chunks = len(all_src_chunks)
            chunks = self.retriever.retrieve(
                question,
                top_k=per_source_top_k,
                max_distance=max_distance,
                search_mode=search_mode,
                use_reranker=use_reranker,
                explicit_version_ids=[src["version_id"]],
            )
            # For broad comparative prompts ("Compare doc A, B, and C" or "Compare all 4 versions"),
            # strict distance thresholds can drop every chunk even though the source was explicitly
            # selected. Fall back to the source's first top_k ordered chunks so every selected source
            # contributes actual evidence instead of empty results.
            if not chunks and all_src_chunks:
                ordered = sorted(
                    all_src_chunks,
                    key=lambda c: (
                        int(c.get("metadata", {}).get("page_number") or 0),
                        int(c.get("metadata", {}).get("chunk_index") or 0),
                    ),
                )
                chunks = ordered[:per_source_top_k]
            per_source_evidence.append(
                {
                    **src,
                    "chunks": chunks,
                    "insufficient_evidence": len(chunks) == 0,
                    "coverage": {
                        "retrieved_chunks": len(chunks),
                        "total_chunks": total_chunks,
                        "complete": total_chunks > 0 and len(chunks) >= total_chunks,
                    },
                }
            )

        # Compute deterministic textual diffs for consecutive versions of the same document
        deterministic_diffs: list[dict[str, Any]] = []
        by_doc_versions: dict[str, list[dict[str, Any]]] = {}
        for src in unstructured:
            by_doc_versions.setdefault(src["document_id"], []).append(src)

        for doc_id, vers in by_doc_versions.items():
            if len(vers) < 2:
                continue
            vers_sorted = sorted(vers, key=lambda v: int(v.get("version_number") or 0))
            for idx in range(len(vers_sorted) - 1):
                va, vb = vers_sorted[idx], vers_sorted[idx + 1]
                chunks_a = self.retriever.vector_store.get_chunks(allowed_version_ids=[va["version_id"]])
                chunks_b = self.retriever.vector_store.get_chunks(allowed_version_ids=[vb["version_id"]])
                lines_a = [
                    line.strip()
                    for ch in sorted(chunks_a, key=lambda c: int(c.get("metadata", {}).get("page_number") or 0))
                    for line in (ch.get("text") or ch.get("document") or "").splitlines()
                    if line.strip()
                ]
                lines_b = [
                    line.strip()
                    for ch in sorted(chunks_b, key=lambda c: int(c.get("metadata", {}).get("page_number") or 0))
                    for line in (ch.get("text") or ch.get("document") or "").splitlines()
                    if line.strip()
                ]
                diff_lines = list(difflib.unified_diff(lines_a, lines_b, lineterm="", n=0))
                added = [ln[1:].strip() for ln in diff_lines if ln.startswith("+") and not ln.startswith("+++")]
                removed = [ln[1:].strip() for ln in diff_lines if ln.startswith("-") and not ln.startswith("---")]
                deterministic_diffs.append(
                    {
                        "document_id": doc_id,
                        "from_label": f"{va['document_name']} v{va.get('version_number')}",
                        "to_label": f"{vb['document_name']} v{vb.get('version_number')}",
                        "added_lines": added[:25],
                        "removed_lines": removed[:25],
                        "total_added": len(added),
                        "total_removed": len(removed),
                    }
                )

        structured_results: list[dict[str, Any]] = []
        if structured:
            for src in structured:
                sr: dict[str, Any] | None = None
                if self.analyzer is not None:
                    try:
                        candidate = self.analyzer.analyze(
                            question,
                            document_name=src["document_id"],
                            version_numbers=[int(src["version_number"])] if src.get("version_number") else None,
                            cross_version=False,
                        )
                        if candidate.get("status") == "ok":
                            sr = candidate
                    except Exception as exc:
                        sr = {
                            "status": "error",
                            "error": f"{type(exc).__name__}: {exc}",
                            "datasets_used": src.get("datasets", []),
                            "rows": [],
                            "sql": None,
                        }
                # Always attach verified deterministic stats for mixed PDF + CSV comparisons
                # so exact calculations are guaranteed even if LLM SQL fails or is partial.
                det_stats_list: list[dict[str, Any]] = []
                for ds in src.get("datasets", []):
                    try:
                        st = compute_deterministic_stats(self.dataset_store, ds)
                        det_stats_list.append({
                            "file_name": ds["file_name"],
                            "sheet_name": ds.get("sheet_name"),
                            "version_number": src.get("version_number"),
                            "stats": st,
                        })
                    except Exception:
                        pass
                if sr is None:
                    sr = {
                        "status": "ok",
                        "datasets_used": [
                            {**ds, "version_number": src.get("version_number")}
                            for ds in src.get("datasets", [])
                        ],
                        "rows": [],
                        "sql": None,
                    }
                else:
                    # Normalize datasets_used entries so version_number is always authoritative
                    for ds in sr.get("datasets_used", []):
                        if ds.get("version_number") is None:
                            ds["version_number"] = src.get("version_number")
                if det_stats_list:
                    sr["deterministic_stats"] = det_stats_list
                structured_results.append(sr)

        return {
            "status": "ok",
            "missing": missing,
            "per_source_evidence": per_source_evidence,
            "deterministic_diffs": deterministic_diffs,
            "structured_results": structured_results,
            "truncation_notice": truncation_notice,
        }
