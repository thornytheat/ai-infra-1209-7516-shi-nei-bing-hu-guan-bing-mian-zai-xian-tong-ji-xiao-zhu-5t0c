"""Contracts for SHA-256 hash-chained ranking ledger and atomic file export."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class LedgerError(RuntimeError):
    """Raised on ledger verification or atomic export errors."""


@dataclass(frozen=True)
class ChainVerificationReport:
    intact: bool
    total_entries: int
    broken_seq: int | None = None
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "intact": self.intact,
            "total_entries": self.total_entries,
            "broken_seq": self.broken_seq,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class LedgerSummary:
    config_hash: str
    total_entries: int
    latest_entry_hash: str
    total_kept_sheets: int
    total_excluded_sheets: int
    cache_hit: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "config_hash": self.config_hash,
            "total_entries": self.total_entries,
            "latest_entry_hash": self.latest_entry_hash,
            "total_kept_sheets": self.total_kept_sheets,
            "total_excluded_sheets": self.total_excluded_sheets,
            "cache_hit": self.cache_hit,
        }


@dataclass(frozen=True)
class AtomicExportReceipt:
    export_path: str
    bytes_written: int
    entry_count: int
    chain_intact: bool
    latest_entry_hash: str
    fsync_applied: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "bytes_written": self.bytes_written,
            "entry_count": self.entry_count,
            "chain_intact": self.chain_intact,
            "latest_entry_hash": self.latest_entry_hash,
            "fsync_applied": self.fsync_applied,
        }
