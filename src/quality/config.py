"""
Data Quality & Anomaly Intelligence Configuration (Phase 9)

Centralizes configurable scoring weights, thresholds, schema contracts,
domain constraints, and ingestion quality policies.
"""

from dataclasses import dataclass, field
from typing import Any

RULE_CONFIG_VERSION = "1.0.0"

DEFAULT_STRUCTURED_WEIGHTS: dict[str, float] = {
    "completeness": 0.30,
    "uniqueness": 0.20,
    "validity": 0.30,
    "consistency": 0.20,
}

DEFAULT_UNSTRUCTURED_WEIGHTS: dict[str, float] = {
    "extractability": 0.40,
    "completeness": 0.25,
    "uniqueness": 0.15,
    "validity": 0.20,
}


@dataclass(frozen=True)
class QualityConfig:
    """Global configurable thresholds and policy defaults for Phase 9."""

    rule_config_version: str = RULE_CONFIG_VERSION
    db_path: str = "data_quality.db"

    # Health score thresholds (0-100)
    healthy_min_score: float = 80.0
    warning_min_score: float = 50.0

    # Ingestion policy mode:
    # - 'standard': accept readable data (with warnings); quarantine objectively unusable
    #   or critical contract-violating versions (never solely for statistical outliers).
    # - 'permissive': accept all readable data with warnings.
    # - 'strict': quarantine any Critical quality or breaking schema drift version.
    default_policy: str = "standard"

    # Unstructured document thresholds
    min_chars_per_page: int = 30
    min_chunk_chars: int = 40
    max_garbled_ratio: float = 0.05

    # Statistical anomaly thresholds
    min_samples_outlier: int = 5
    min_samples_distribution: int = 20
    iqr_multiplier: float = 1.5
    zscore_threshold: float = 3.0
    mad_threshold: float = 3.5
    skewness_zscore_cutoff: float = 1.0
    row_count_change_pct_threshold: float = 50.0
    aggregate_change_pct_threshold: float = 35.0
    null_rate_jump_threshold: float = 0.20
    psi_threshold: float = 0.25
    ks_threshold: float = 0.30

    structured_weights: dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_STRUCTURED_WEIGHTS)
    )
    unstructured_weights: dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_UNSTRUCTURED_WEIGHTS)
    )


def score_to_status(
    score: float | None,
    *,
    healthy_min: float = 80.0,
    warning_min: float = 50.0,
) -> str:
    """Map a 0-100 score to Healthy, Warning, Critical, or Unassessed."""
    if score is None:
        return "Unassessed"
    if score >= healthy_min:
        return "Healthy"
    if score >= warning_min:
        return "Warning"
    return "Critical"


def normalize_dataset_rules(raw: dict[str, Any] | None) -> dict[str, Any]:
    """Validate and normalize per-dataset schema contract and domain rules."""
    data = dict(raw or {})
    return {
        "primary_key": list(data.get("primary_key") or []),
        "required_columns": list(data.get("required_columns") or []),
        "non_nullable_columns": list(data.get("non_nullable_columns") or []),
        "expected_dtypes": dict(data.get("expected_dtypes") or {}),
        "categorical_domains": {
            k: list(v) for k, v in (data.get("categorical_domains") or {}).items()
        },
        "domain_rules": dict(data.get("domain_rules") or {}),
        "policy": data.get("policy") or "standard",
        "healthy_min_score": float(data.get("healthy_min_score", 80.0)),
        "warning_min_score": float(data.get("warning_min_score", 50.0)),
    }

