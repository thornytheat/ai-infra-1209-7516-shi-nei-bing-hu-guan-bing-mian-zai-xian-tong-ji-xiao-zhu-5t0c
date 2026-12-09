"""SHA-256 hash-chained ranking ledger with config_hash summary cache and atomic export."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Sequence
import uuid

from curling_sheet_rank.rink_wal_store import RinkWalStore

from .contracts import (
    AtomicExportReceipt,
    ChainVerificationReport,
    LedgerError,
    LedgerSummary,
)


GENESIS_HASH = "0" * 64


class CurlingRankLedger:
    """Appends ranking slates into a SHA-256 hash chain and supports atomic fsync exports."""

    def __init__(self, store: RinkWalStore, active_config_hash: str = "default") -> None:
        self.store = store
        self.active_config_hash = active_config_hash
        self._summary_cache: dict[str, LedgerSummary] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        cleared = len(self._summary_cache)
        self._summary_cache.clear()
        if new_config_hash is not None:
            self.active_config_hash = new_config_hash
        return cleared

    def record_ranking(
        self,
        request_id: str,
        config_hash: str,
        slate: list[dict[str, Any]],
        excluded: list[dict[str, Any]],
        diagnostics: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        entry = self.store.append_ledger_entry(
            request_id=request_id,
            config_hash=config_hash,
            slate=slate,
            excluded=excluded,
            diagnostics=diagnostics or {},
        )
        self._summary_cache.pop(config_hash, None)
        self._summary_cache.pop(self.active_config_hash, None)
        return entry

    def list_entries(self, limit: int | None = None) -> list[dict[str, Any]]:
        return self.store.read_ledger_entries(limit=limit)

    def verify_chain(self, entries: Sequence[dict[str, Any]] | None = None) -> ChainVerificationReport:
        rows = list(entries) if entries is not None else self.store.read_ledger_entries()
        expected_prev = GENESIS_HASH
        for idx, row in enumerate(rows):
            broken = self._verify_row(idx, row, expected_prev)
            if broken is not None:
                return broken
            expected_prev = str(row["entry_hash"])

        return ChainVerificationReport(intact=True, total_entries=len(rows))

    def verify_chain_streaming(self, batch_size: int = 256) -> ChainVerificationReport:
        """Verify the chain while streaming rows; peak memory stays O(batch + row size)."""
        expected_prev = GENESIS_HASH
        total = 0
        for idx, row in enumerate(self.store.iter_ledger_entries(batch_size=batch_size)):
            total += 1
            broken = self._verify_row(idx, row, expected_prev)
            if broken is not None:
                return broken
            expected_prev = str(row["entry_hash"])
        return ChainVerificationReport(intact=True, total_entries=total)

    def _verify_row(
        self,
        idx: int,
        row: dict[str, Any],
        expected_prev: str,
    ) -> ChainVerificationReport | None:
        seq = int(row["seq"])
        if seq != idx + 1:
            return ChainVerificationReport(
                intact=False,
                total_entries=idx + 1,
                broken_seq=seq,
                reason=f"Sequence gap or reorder at index {idx}: expected {idx + 1}, got {seq}",
            )
        if str(row["prev_hash"]) != expected_prev:
            return ChainVerificationReport(
                intact=False,
                total_entries=idx + 1,
                broken_seq=seq,
                reason=f"prev_hash mismatch at seq={seq}",
            )
        expected_hash = self.compute_entry_hash(
            seq=seq,
            request_id=str(row["request_id"]),
            config_hash=str(row["config_hash"]),
            prev_hash=str(row["prev_hash"]),
            slate=row["slate"],
            excluded=row["excluded"],
            diagnostics=row["diagnostics"],
            created_utc=str(row["created_utc"]),
        )
        if str(row["entry_hash"]) != expected_hash:
            return ChainVerificationReport(
                intact=False,
                total_entries=idx + 1,
                broken_seq=seq,
                reason=f"entry_hash mismatch at seq={seq}",
            )
        return None

    def get_summary(self, config_hash: str | None = None) -> LedgerSummary:
        target_hash = config_hash or self.active_config_hash
        cached = self._summary_cache.get(target_hash)
        if cached is not None:
            self.cache_hits += 1
            return LedgerSummary(
                config_hash=cached.config_hash,
                total_entries=cached.total_entries,
                latest_entry_hash=cached.latest_entry_hash,
                total_kept_sheets=cached.total_kept_sheets,
                total_excluded_sheets=cached.total_excluded_sheets,
                cache_hit=True,
            )

        self.cache_misses += 1
        entries = self.store.read_ledger_entries()
        kept_total = sum(len(e.get("slate", [])) for e in entries)
        excl_total = sum(len(e.get("excluded", [])) for e in entries)
        latest_hash = str(entries[-1]["entry_hash"]) if entries else GENESIS_HASH
        summary = LedgerSummary(
            config_hash=target_hash,
            total_entries=len(entries),
            latest_entry_hash=latest_hash,
            total_kept_sheets=kept_total,
            total_excluded_sheets=excl_total,
            cache_hit=False,
        )
        self._summary_cache[target_hash] = summary
        return summary

    def export_atomic_json(self, target_path: str | Path) -> AtomicExportReceipt:
        dest = Path(target_path)
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise LedgerError(f"Cannot create export parent directory {dest.parent}: {exc}") from exc

        entries = self.store.read_ledger_entries()
        verification = self.verify_chain(entries)
        summary = self.get_summary(self.active_config_hash)
        payload = {
            "active_config_hash": self.active_config_hash,
            "verification": verification.to_dict(),
            "summary": summary.to_dict(),
            "entries": entries,
        }
        encoded = (json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")

        tmp_name = f".{dest.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        tmp_path = dest.parent / tmp_name
        try:
            fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                view = memoryview(encoded)
                written = 0
                while written < len(encoded):
                    written += os.write(fd, view[written:])
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(str(tmp_path), str(dest))
        except OSError as exc:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise LedgerError(f"Atomic export failed for {dest}: {exc}") from exc

        return AtomicExportReceipt(
            export_path=str(dest),
            bytes_written=len(encoded),
            entry_count=len(entries),
            chain_intact=verification.intact,
            latest_entry_hash=summary.latest_entry_hash,
            fsync_applied=True,
        )

    @staticmethod
    def compute_entry_hash(
        seq: int,
        request_id: str,
        config_hash: str,
        prev_hash: str,
        slate: list[dict[str, Any]],
        excluded: list[dict[str, Any]],
        diagnostics: dict[str, Any],
        created_utc: str,
    ) -> str:
        slate_json = json.dumps(slate, sort_keys=True, ensure_ascii=False)
        excluded_json = json.dumps(excluded, sort_keys=True, ensure_ascii=False)
        diag_json = json.dumps(diagnostics, sort_keys=True, ensure_ascii=False)
        body = json.dumps(
            {
                "seq": seq,
                "request_id": request_id,
                "config_hash": config_hash,
                "prev_hash": prev_hash,
                "slate_json": slate_json,
                "excluded_json": excluded_json,
                "diagnostics_json": diag_json,
                "created_utc": created_utc,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        return hashlib.sha256(body.encode("utf-8")).hexdigest()
