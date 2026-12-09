"""Single-pass Welford ice telemetry normalization with offset & zero-variance safety."""

from .contracts import (
    DEFAULT_ICE_FEATURES,
    FeatureNormalizerError,
    IceFeatureSpec,
    IceStatsSnapshot,
    NormalizedIceRow,
    WelfordChannelState,
)
from .service import PebbleWelfordNormalizer

__all__ = [
    "DEFAULT_ICE_FEATURES",
    "FeatureNormalizerError",
    "IceFeatureSpec",
    "IceStatsSnapshot",
    "NormalizedIceRow",
    "PebbleWelfordNormalizer",
    "WelfordChannelState",
]
