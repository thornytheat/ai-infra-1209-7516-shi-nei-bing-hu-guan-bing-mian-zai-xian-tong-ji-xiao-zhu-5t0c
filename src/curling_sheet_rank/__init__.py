"""Indoor curling rink sheet ranking, diversity scattering, and maintenance reranking."""

from __future__ import annotations

__all__ = [
    "__version__",
    "RinkWalStore",
    "CurlingSheetOrchestrator",
    "BatchDispatchCoordinator",
    "ChunkReplayEngine",
    "PolicyPin",
    "run_fault_replay",
    "run_equivalence_fuzz",
    "benchmark_throughput",
]

__version__ = "0.1.0"


def __getattr__(name: str):
    if name == "RinkWalStore":
        from .rink_wal_store import RinkWalStore

        return RinkWalStore
    if name == "CurlingSheetOrchestrator":
        from .pipeline import CurlingSheetOrchestrator

        return CurlingSheetOrchestrator
    if name in {"BatchDispatchCoordinator", "ChunkReplayEngine", "PolicyPin"}:
        from . import batch_dispatch

        return getattr(batch_dispatch, name)
    if name == "run_fault_replay":
        from .batch_dispatch import run_fault_replay

        return run_fault_replay
    if name == "run_equivalence_fuzz":
        from .batch_dispatch import run_equivalence_fuzz

        return run_equivalence_fuzz
    if name == "benchmark_throughput":
        from .batch_dispatch import benchmark_throughput

        return benchmark_throughput
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
