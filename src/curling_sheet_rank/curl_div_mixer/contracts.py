"""Contracts for Hamilton largest-remainder quota allocation and sliding-window diversity."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class QuotaPolicyError(ValueError):
    """Raised when curl bucket quota weights or slot budgets are invalid."""


DEFAULT_CURL_BUCKET_WEIGHTS: dict[str, float] = {
    "swing_fast": 0.35,
    "balanced_med": 0.30,
    "straight_fast": 0.20,
    "heavy_drag": 0.15,
}


@dataclass(frozen=True)
class DiversityMixConfig:
    bucket_weights: dict[str, float]
    sliding_window_size: int = 3
    max_in_window: int = 1

    def __post_init__(self) -> None:
        if not self.bucket_weights:
            raise QuotaPolicyError("bucket_weights cannot be empty")
        if self.sliding_window_size < 1:
            raise QuotaPolicyError(f"sliding_window_size must be >= 1, got {self.sliding_window_size}")
        if self.max_in_window < 1:
            raise QuotaPolicyError(f"max_in_window must be >= 1, got {self.max_in_window}")


@dataclass(frozen=True)
class CurlCandidateItem:
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    score: float
    pebble_age_min: float = 45.0
    scrape_windows: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "score": self.score,
            "pebble_age_min": self.pebble_age_min,
            "scrape_windows": list(self.scrape_windows),
        }


@dataclass(frozen=True)
class BucketAllocation:
    curl_bucket: str
    weight: float
    exact_share: str
    remainder: str
    allocated_quota: int
    available_supply: int
    assigned_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "curl_bucket": self.curl_bucket,
            "weight": self.weight,
            "exact_share": self.exact_share,
            "remainder": self.remainder,
            "allocated_quota": self.allocated_quota,
            "available_supply": self.available_supply,
            "assigned_count": self.assigned_count,
        }


@dataclass(frozen=True)
class MixedSlateEntry:
    position: int
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    score: float
    pebble_age_min: float
    diversity_relaxed: bool
    scrape_windows: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "position": self.position,
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "score": round(self.score, 8),
            "pebble_age_min": self.pebble_age_min,
            "diversity_relaxed": self.diversity_relaxed,
            "scrape_windows": list(self.scrape_windows),
        }


@dataclass(frozen=True)
class DiversityMixOutcome:
    target_slots: int
    actual_slots: int
    quotas_conserved: bool
    window_violations: int
    allocations: tuple[BucketAllocation, ...]
    slate: tuple[MixedSlateEntry, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_slots": self.target_slots,
            "actual_slots": self.actual_slots,
            "quotas_conserved": self.quotas_conserved,
            "window_violations": self.window_violations,
            "allocations": [a.to_dict() for a in self.allocations],
            "slate": [s.to_dict() for s in self.slate],
        }
