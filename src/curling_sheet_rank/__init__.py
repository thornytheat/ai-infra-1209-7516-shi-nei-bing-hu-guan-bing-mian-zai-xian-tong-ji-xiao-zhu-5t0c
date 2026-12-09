"""Indoor curling rink sheet ranking, diversity scattering, and maintenance reranking."""

from __future__ import annotations

__all__ = [
    "__version__",
    "RinkWalStore",
    "CurlingSheetOrchestrator",
]

__version__ = "0.1.0"


def __getattr__(name: str):
    if name == "RinkWalStore":
        from .rink_wal_store import RinkWalStore

        return RinkWalStore
    if name == "CurlingSheetOrchestrator":
        from .pipeline import CurlingSheetOrchestrator

        return CurlingSheetOrchestrator
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
