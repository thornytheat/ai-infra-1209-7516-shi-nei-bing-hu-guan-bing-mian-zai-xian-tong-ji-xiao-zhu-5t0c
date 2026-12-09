"""Batch-invariant candidate sheet ranker with shifted Softmax, calibration, and OOD rejection."""

from .contracts import (
    BatchRankResult,
    CandidateScorePacket,
    RankerPolicyConfig,
    ScoredSheetEntry,
    SheetRankerError,
)
from .service import (
    SheetSafetyRanker,
    compute_ece,
    compute_helmholtz_energy,
    shifted_logsumexp,
    shifted_softmax,
)

__all__ = [
    "BatchRankResult",
    "CandidateScorePacket",
    "RankerPolicyConfig",
    "ScoredSheetEntry",
    "SheetRankerError",
    "SheetSafetyRanker",
    "compute_ece",
    "compute_helmholtz_energy",
    "shifted_logsumexp",
    "shifted_softmax",
]
