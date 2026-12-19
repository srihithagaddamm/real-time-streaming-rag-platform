"""
Strict Source Identity Resolution (Phase 1–9 Stabilization)

Resolves explicitly selected document IDs, exact filenames (preserving internal
whitespace such as 'employee_data .csv' vs 'employee_data.csv'), and requested
version numbers BEFORE retrieval or SQL execution.

Guarantees:
  - Unavailable or deleted filenames NEVER silently fall back to unrelated docs.
  - Unavailable version numbers (e.g. v99) return explicit version_unavailable
    instead of silently retrieving another version or unrelated PDF.
  - Mixed PDF/TXT + CSV/XLSX/JSON comparison queries are detected cleanly so
    Compare Mode coordinates document retrieval AND real read-only SQL execution.
"""

from __future__ import annotations

import re
from typing import Any

from src.structured.dataset_store import DatasetStore
from src.temporal.version_store import VersionStore

_FILENAME_MENTION_RE = re.compile(
    r"(?<![A-Za-z0-9_])([A-Za-z0-9][A-Za-z0-9_.\- ()]*?\.(?:pdf|txt|csv|xlsx|json))(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

_VERSION_NUM_RE = re.compile(r"\b(?:v|version\s+)(\d+)\b", re.IGNORECASE)
_ALL_VERSIONS_RE = re.compile(
    r"\b(all\s+(?:\d+\s+)?versions|every\s+version|across\s+all\s+versions|four\s+versions)\b",
    re.IGNORECASE,
)

_UNAVAILABLE_STATUSES = {"deleted", "quarantined", "rejected"}


def _clean_filename_candidate(raw: str) -> str:
    """Trim leading prepositions/version markers captured by greedy whitespace matching."""
    cleaned = raw.strip().strip("\"'`.,;:!?")
    # If greedy regex captured "... of OS_Test.pdf" or "... in Ghost_Missing.pdf",
    # keep the segment after the last preposition/conjunction phrase.
    m_prep = re.search(
        r".*\b(?:of|in|from|for|about|between|compare|against|with|and|vs\.?|versus|file|document|dataset|the)\s+([A-Za-z0-9][A-Za-z0-9_.\- ()]*?\.(?:pdf|txt|csv|xlsx|json))$",
        cleaned,
        re.IGNORECASE,
    )
    if m_prep:
        cleaned = m_prep.group(1).strip()
    return cleaned


def extract_explicit_filenames(
    question: str,
    known_filenames: list[str],
) -> list[str]:
    """
    Extract exact filenames referenced in `question`, prioritizing exact matches
    against `known_filenames` (longest-first to preserve internal whitespace like
    'employee_data .csv' over 'employee_data.csv'), followed by any unknown
    explicitly named file extensions (e.g. 'OS_Test.pdf' or 'missing.pdf').
    """
    q = question or ""
    if not q.strip():
        return []

    found: list[tuple[int, str]] = []
    masked = q

    # Pass 1: match known filenames longest-first (preserves exact spaces & parens)
    unique_known = sorted({f for f in known_filenames if f}, key=len, reverse=True)
    for fname in unique_known:
        pat = re.compile(rf"(?<!\w){re.escape(fname)}(?!\w)", re.IGNORECASE)
        for m in pat.finditer(masked):
            found.append((m.start(), fname))
            masked = masked[:m.start()] + (" " * (m.end() - m.start())) + masked[m.end():]

    # Pass 2: match any remaining explicit filename-like token with supported extension
    for m in _FILENAME_MENTION_RE.finditer(masked):
        candidate = _clean_filename_candidate(m.group(1))
        if not candidate or candidate.startswith("."):
            continue
        # Avoid re-capturing empty fragments
        if len(candidate) < 5:
            continue
        # Check if it's purely spaces + extension
        stem = candidate.rsplit(".", 1)[0].strip()
        if not stem:
            continue
        found.append((m.start(), candidate))

    found.sort(key=lambda x: x[0])
    # Deduplicate preserving order (case-insensitive exact whitespace kept)
    deduped: list[str] = []
    seen: set[str] = set()
    for _, name in found:
        key = name.lower()
        if key not in seen:
            seen.add(key)
            deduped.append(name)
    return deduped


def resolve_explicit_sources_in_query(
    question: str,
    version_store: VersionStore,
    dataset_store: DatasetStore,
    *,
    explicit_document_name: str | None = None,
    explicit_version_numbers: list[int] | None = None,
    time_mode: str = "current",
) -> dict[str, Any]:
    """
    Resolve explicit document IDs, exact filenames in `question`, and requested
    version numbers against authoritative VersionStore & DatasetStore catalogs.

    Returns a dict with:
      - status: 'ok' | 'source_unavailable' | 'version_unavailable' | 'ambiguous_source'
      - explicit_mention: bool (True if user selected a source or named a file)
      - resolved_sources: list[dict]
      - missing_sources: list[str]
      - unavailable_versions: list[dict]
      - has_mixed_types: bool
      - requested_versions: list[int]
      - all_versions_requested: bool
      - reason: str | None
    """
    all_hist = version_store.list_history()
    active_hist = [
        h for h in all_hist
        if h.get("status") not in _UNAVAILABLE_STATUSES and not h.get("is_deleted")
    ]
    all_ds = [
        ds for ds in dataset_store.list_datasets(current_only=False)
        if ds.get("status") not in _UNAVAILABLE_STATUSES
    ]
    structured_vids = {ds["version_id"] for ds in all_ds}

    known_filenames = list({
        *(h.get("source_filename") or "" for h in active_hist),
        *(h.get("document_name") or "" for h in active_hist),
        *(ds.get("file_name") or "" for ds in all_ds),
    })

    # Collect requested versions
    if explicit_version_numbers:
        requested_versions = list(dict.fromkeys(int(v) for v in explicit_version_numbers if int(v) > 0))
    else:
        requested_versions = list(dict.fromkeys(
            int(m) for m in _VERSION_NUM_RE.findall(question or "") if int(m) > 0
        ))
    all_versions_requested = bool(_ALL_VERSIONS_RE.search(question or ""))

    # Build lookup helpers
    by_doc: dict[str, list[dict[str, Any]]] = {}
    for h in active_hist:
        by_doc.setdefault(h["document_id"], []).append(h)
    for doc_id in by_doc:
        by_doc[doc_id].sort(key=lambda r: int(r.get("version_number") or 0))

    def _match_doc_ids(token: str) -> list[str]:
        t = token.strip()
        if not t:
            return []
        # 1. Exact document_id match
        if t in by_doc:
            return [t]
        # 2. Exact source_filename or document_name match (preserves whitespace!)
        exact = sorted({
            h["document_id"] for h in active_hist
            if (h.get("source_filename") == t or h.get("document_name") == t)
        })
        if exact:
            return exact
        # 3. Case-insensitive exact whitespace match
        t_low = t.lower()
        ci_exact = sorted({
            h["document_id"] for h in active_hist
            if (
                (h.get("source_filename") or "").lower() == t_low
                or (h.get("document_name") or "").lower() == t_low
            )
        })
        return ci_exact

    # Collect explicit tokens: dropdown document_name takes priority, plus exact filenames in question
    mentioned_files = extract_explicit_filenames(question, known_filenames)
    explicit_tokens: list[str] = []
    if explicit_document_name and explicit_document_name.strip():
        explicit_tokens.append(explicit_document_name.strip())
    for mf in mentioned_files:
        # Don't duplicate if dropdown already points to the exact same doc
        if explicit_document_name and _match_doc_ids(mf) == _match_doc_ids(explicit_document_name):
            continue
        explicit_tokens.append(mf)

    if not explicit_tokens:
        return {
            "status": "ok",
            "explicit_mention": False,
            "resolved_sources": [],
            "missing_sources": [],
            "unavailable_versions": [],
            "has_mixed_types": False,
            "requested_versions": requested_versions,
            "all_versions_requested": all_versions_requested,
            "reason": None,
        }

    resolved_sources: list[dict[str, Any]] = []
    missing_sources: list[str] = []
    unavailable_versions: list[dict[str, Any]] = []
    seen_vids: set[str] = set()

    for token in explicit_tokens:
        doc_ids = _match_doc_ids(token)
        if not doc_ids:
            missing_sources.append(token)
            continue

        if len(doc_ids) > 1:
            return {
                "status": "ambiguous_source",
                "explicit_mention": True,
                "resolved_sources": [],
                "missing_sources": [],
                "unavailable_versions": [],
                "has_mixed_types": False,
                "requested_versions": requested_versions,
                "all_versions_requested": all_versions_requested,
                "reason": f"Multiple active sources match '{token}'. Please select the exact source by ID.",
            }

        doc_id = doc_ids[0]
        vers = by_doc[doc_id]
        avail_nums = [int(v.get("version_number") or 0) for v in vers]
        is_doc_structured = any(v["version_id"] in structured_vids for v in vers)

        # Pick which version(s) of this doc to resolve
        picked: list[dict[str, Any]] = []
        if all_versions_requested and len(explicit_tokens) == 1:
            picked = list(vers)
        elif requested_versions and (len(explicit_tokens) == 1 or len(vers) > 1):
            for vn in requested_versions:
                match = next((v for v in vers if int(v.get("version_number") or 0) == vn), None)
                if match is not None:
                    picked.append(match)
                elif len(explicit_tokens) == 1:
                    unavailable_versions.append({
                        "source": token,
                        "document_id": doc_id,
                        "version_number": vn,
                        "available_versions": avail_nums,
                    })
            if not picked and len(explicit_tokens) > 1:
                # For multi-source queries where version only applies to the other doc,
                # pick current version of this doc
                curr = next((v for v in vers if v.get("is_current")), vers[-1])
                picked = [curr]
        elif time_mode == "historical":
            picked = [v for v in vers if not v.get("is_current")]
            if not picked:
                unavailable_versions.append({
                    "source": token,
                    "document_id": doc_id,
                    "version_number": None,
                    "available_versions": avail_nums,
                })
        else:
            curr = next((v for v in vers if v.get("is_current")), vers[-1])
            picked = [curr]

        for rec in picked:
            if rec["version_id"] in seen_vids:
                continue
            seen_vids.add(rec["version_id"])
            resolved_sources.append({
                "document_id": rec["document_id"],
                "version_id": rec["version_id"],
                "version_number": rec.get("version_number"),
                "document_name": rec.get("source_filename") or rec.get("document_name"),
                "valid_from": rec.get("valid_from"),
                "valid_to": rec.get("valid_to"),
                "is_structured": rec["version_id"] in structured_vids or is_doc_structured,
                "status": rec.get("status"),
            })

    if missing_sources and not resolved_sources:
        return {
            "status": "source_unavailable",
            "explicit_mention": True,
            "resolved_sources": [],
            "missing_sources": missing_sources,
            "unavailable_versions": unavailable_versions,
            "has_mixed_types": False,
            "requested_versions": requested_versions,
            "all_versions_requested": all_versions_requested,
            "reason": (
                f"The requested source(s) could not be found or are currently unavailable "
                f"(deleted, quarantined, or not uploaded): {', '.join(missing_sources)}. "
                f"No unrelated documents were substituted."
            ),
        }

    if unavailable_versions and not resolved_sources:
        details = "; ".join(
            f"{u['source']} v{u['version_number']} (available: {', '.join('v' + str(a) for a in u['available_versions']) or 'none'})"
            if u.get("version_number") is not None
            else f"{u['source']} has no superseded historical versions (available: {', '.join('v' + str(a) for a in u['available_versions']) or 'none'})"
            for u in unavailable_versions
        )
        return {
            "status": "version_unavailable",
            "explicit_mention": True,
            "resolved_sources": [],
            "missing_sources": missing_sources,
            "unavailable_versions": unavailable_versions,
            "has_mixed_types": False,
            "requested_versions": requested_versions,
            "all_versions_requested": all_versions_requested,
            "reason": f"Requested version is unavailable: {details}. No unrelated documents or versions were substituted.",
        }

    has_struct = any(s["is_structured"] for s in resolved_sources)
    has_unstruct = any(not s["is_structured"] for s in resolved_sources)
    return {
        "status": "ok",
        "explicit_mention": True,
        "resolved_sources": resolved_sources,
        "missing_sources": missing_sources,
        "unavailable_versions": unavailable_versions,
        "has_mixed_types": has_struct and has_unstruct,
        "requested_versions": requested_versions,
        "all_versions_requested": all_versions_requested,
        "reason": None,
    }
