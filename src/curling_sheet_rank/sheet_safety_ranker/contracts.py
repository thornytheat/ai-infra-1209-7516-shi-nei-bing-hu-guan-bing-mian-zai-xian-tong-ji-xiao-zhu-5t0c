"""Contracts for batch-invariant sheet scoring, calibration, and OOD rejection."""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Any


class SheetRankerError(ValueError):
    """Raised on invalid ranker parameters or malformed scoring packets."""


DEFAULT_FEATURE_WEIGHTS: dict[str, float] = {
    "ice_surface_c": -0.25,
    "humidity_pct": -0.35,
    "hog_to_hog_sec": 0.60,
    "curl_feet": 0.30,
    "frost_index": -0.75,
    "pebble_age_min": -0.20,
}


@dataclass(frozen=True)
class RankerPolicyConfig:
    config_hash: str = "default"
    temperature: float = 1.25
    ood_energy_threshold: float = 5.5
    ood_znorm_threshold: float = 4.8
    feature_weights: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_FEATURE_WEIGHTS))

    def __post_init__(self) -> None:
        if self.temperature <= 0.0 or not math.isfinite(self.temperature):
            raise SheetRankerError(f"temperature must be positive finite, got {self.temperature}")
        if not math.isfinite(self.ood_energy_threshold):
            raise SheetRankerError("ood_energy_threshold must be finite")
        if self.ood_znorm_threshold <= 0.0 or not math.isfinite(self.ood_znorm_threshold):
            raise SheetRankerError("ood_znorm_threshold must be positive finite")


@dataclass(frozen=True)
class CandidateScorePacket:
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    prior_rating: float
    clipped_z_features: dict[str, float]
    z_l2_norm: float
    preference_bonus: float = 0.0
    pebble_age_min: float = 45.0
    scrape_windows: tuple[dict[str, Any], ...] = ()
    valid: bool = True
    explicit_logit: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "prior_rating": self.prior_rating,
            "clipped_z_features": dict(self.clipped_z_features),
            "z_l2_norm": self.z_l2_norm,
            "preference_bonus": self.preference_bonus,
            "pebble_age_min": self.pebble_age_min,
            "scrape_windows": list(self.scrape_windows),
            "valid": self.valid,
            "explicit_logit": self.explicit_logit,
        }


@dataclass(frozen=True)
class ScoredSheetEntry:
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    raw_logit: float
    calibrated_prob: float
    helmholtz_energy: float
    z_l2_norm: float
    ood_rejected: bool
    ood_reason: str | None
    pebble_age_min: float
    scrape_windows: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "raw_logit": round(self.raw_logit, 8),
            "calibrated_prob": round(self.calibrated_prob, 8),
            "helmholtz_energy": round(self.helmholtz_energy, 8),
            "z_l2_norm": round(self.z_l2_norm, 6),
            "ood_rejected": self.ood_rejected,
            "ood_reason": self.ood_reason,
            "pebble_age_min": self.pebble_age_min,
            "scrape_windows": list(self.scrape_windows),
        }


@dataclass(frozen=True)
class BatchRankResult:
    request_id: str
    config_hash: str
    ranked_entries: tuple[ScoredSheetEntry, ...]
    ood_rejected_entries: tuple[ScoredSheetEntry, ...]
    cache_hit: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "config_hash": self.config_hash,
            "ranked_entries": [e.to_dict() for e in self.ranked_entries],
            "ood_rejected_entries": [e.to_dict() for e in self.ood_rejected_entries],
            "cache_hit": self.cache_hit,
        }
