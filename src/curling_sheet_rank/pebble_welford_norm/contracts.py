"""Contracts for Welford ice telemetry statistics and masked feature normalization."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any


DEFAULT_ICE_FEATURES: tuple[str, ...] = (
    "ice_surface_c",
    "humidity_pct",
    "hog_to_hog_sec",
    "curl_feet",
    "frost_index",
    "pebble_age_min",
)


class FeatureNormalizerError(ValueError):
    """Raised on invalid telemetry normalization configuration or unfitted transform."""


@dataclass(frozen=True)
class IceFeatureSpec:
    channels: tuple[str, ...] = DEFAULT_ICE_FEATURES
    eps: float = 1e-8
    z_clip: float = 12.0
    use_population_var: bool = True

    def __post_init__(self) -> None:
        if not self.channels:
            raise FeatureNormalizerError("channels cannot be empty")
        if self.eps <= 0.0 or not math.isfinite(self.eps):
            raise FeatureNormalizerError(f"eps must be positive finite, got {self.eps}")
        if self.z_clip <= 0.0 or not math.isfinite(self.z_clip):
            raise FeatureNormalizerError(f"z_clip must be positive finite, got {self.z_clip}")


@dataclass
class WelfordChannelState:
    channel: str
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            raise FeatureNormalizerError(f"Non-finite telemetry value for {self.channel}: {value}")
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    def variance(self, population: bool = True) -> float:
        if self.count == 0:
            return 0.0
        if self.count == 1:
            return 0.0
        denom = self.count if population else (self.count - 1)
        return max(0.0, self.m2 / denom)

    def std(self, eps: float = 1e-8, population: bool = True) -> float:
        return math.sqrt(self.variance(population=population) + eps)

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "count": self.count,
            "mean": self.mean,
            "m2": self.m2,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> WelfordChannelState:
        return cls(
            channel=str(raw["channel"]),
            count=int(raw["count"]),
            mean=float(raw["mean"]),
            m2=float(raw["m2"]),
        )


@dataclass(frozen=True)
class IceStatsSnapshot:
    channels: tuple[str, ...]
    means: dict[str, float]
    variances: dict[str, float]
    stds: dict[str, float]
    sample_count: int
    eps: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "channels": list(self.channels),
            "means": dict(self.means),
            "variances": dict(self.variances),
            "stds": dict(self.stds),
            "sample_count": self.sample_count,
            "eps": self.eps,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> IceStatsSnapshot:
        return cls(
            channels=tuple(str(c) for c in raw["channels"]),
            means={str(k): float(v) for k, v in raw["means"].items()},
            variances={str(k): float(v) for k, v in raw["variances"].items()},
            stds={str(k): float(v) for k, v in raw["stds"].items()},
            sample_count=int(raw["sample_count"]),
            eps=float(raw["eps"]),
        )


@dataclass(frozen=True)
class NormalizedIceRow:
    row_id: str
    valid: bool
    z_features: dict[str, float]
    clipped_z_features: dict[str, float]
    z_l2_norm: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_id": self.row_id,
            "valid": self.valid,
            "z_features": dict(self.z_features),
            "clipped_z_features": dict(self.clipped_z_features),
            "z_l2_norm": self.z_l2_norm,
        }
