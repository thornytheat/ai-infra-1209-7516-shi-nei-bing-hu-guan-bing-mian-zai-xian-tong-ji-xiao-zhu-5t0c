"""Curl-speed diversity mixer with sliding-window scattering and Hamilton quota allocation."""

from .contracts import (
    BucketAllocation,
    CurlCandidateItem,
    DiversityMixConfig,
    DiversityMixOutcome,
    MixedSlateEntry,
    QuotaPolicyError,
)
from .service import CurlDiversityMixer, allocate_hamilton_quotas

__all__ = [
    "BucketAllocation",
    "CurlCandidateItem",
    "CurlDiversityMixer",
    "DiversityMixConfig",
    "DiversityMixOutcome",
    "MixedSlateEntry",
    "QuotaPolicyError",
    "allocate_hamilton_quotas",
]
