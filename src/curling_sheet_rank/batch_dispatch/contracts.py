"""Contracts for chunked batch replay, version-pinned dispatch, and pending-roster adjudication."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from typing import Any


class BatchDispatchError(ValueError):
    """Base error for batch replay / dispatch coordination failures."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"[{code}] {detail}")
        self.code = code
        self.detail = detail


class ChunkAssemblyError(BatchDispatchError):
    """Raised when shuffled chunks carrying the same order disagree on the booking request."""

    def __init__(self, order_id: str, detail: str) -> None:
        super().__init__("CHUNK_ASSEMBLY_CONFLICT", f"order={order_id}: {detail}")
        self.order_id = order_id


class RosterWithheldError(BatchDispatchError):
    """Raised when a pending roster fails current-policy safety adjudication and cannot be released."""

    def __init__(self, roster_id: str, decisions: list[dict[str, Any]] | None = None) -> None:
        super().__init__(
            "ROSTER_UNSAFE",
            f"roster={roster_id} was withheld by safety adjudication",
        )
        self.roster_id = roster_id
        self.decisions = decisions or []


# Adjudication verdicts
DECISION_DISPATCHABLE = "dispatchable"
DECISION_WITHHELD = "withhold"

# Pending roster lifecycle states
ROSTER_PENDING = "pending"
ROSTER_DISPATCHABLE = "dispatchable"
ROSTER_WITHHELD = "withhold"
ROSTER_COMMITTED = "committed"


def canonical_json(value: Any) -> str:
    """Deterministic canonical JSON used for fingerprints and equality checks."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def short_digest(value: Any, length: int = 16) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()[:length]


# Keys of a policy payload that actually influence scoring / ranking / safety gates.
# Rollback revisions copy an older payload but stamp new version/marker fields and a new
# config_hash; the effective fingerprint lets adjudication recognize the same rules.
EFFECTIVE_POLICY_KEYS: tuple[str, ...] = (
    "temperature",
    "ood_energy_threshold",
    "ood_znorm_threshold",
    "feature_weights",
    "curl_bucket_weights",
    "sliding_window_size",
    "max_consecutive_same_curl",
    "scrape_buffer_seconds",
    "fresh_pebble_max_age_min",
    "fresh_pebble_bonus",
    "near_scrape_penalty",
    "baseline_telemetry",
)


@dataclass(frozen=True)
class PolicyPin:
    """An immutable (version, config_hash, payload) triple the artifacts of one order share."""

    version: int
    config_hash: str
    payload: dict[str, Any]
    policy_id: str = ""
    created_utc: str = ""

    @classmethod
    def from_snapshot(cls, snapshot: Any) -> "PolicyPin":
        return cls(
            version=int(snapshot.version),
            config_hash=str(snapshot.config_hash),
            payload=dict(snapshot.payload),
            policy_id=str(getattr(snapshot, "policy_id", "")),
            created_utc=str(getattr(snapshot, "created_utc", "")),
        )

    def effective_fingerprint(self) -> str:
        effective = {key: self.payload.get(key) for key in EFFECTIVE_POLICY_KEYS if key in self.payload}
        return short_digest(effective, length=24)

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "config_hash": self.config_hash,
            "policy_id": self.policy_id,
            "created_utc": self.created_utc,
            "effective_fingerprint": self.effective_fingerprint(),
            "payload": self.payload,
        }


@dataclass
class ChunkSlot:
    """One slot inside a replay chunk.

    ``order_id is None`` marks an explicit empty/padding slot (夹空槽) that must be
    isolated and never scored.
    """

    order_id: str | None
    sheets: list[dict[str, Any]] = field(default_factory=list)
    request: dict[str, Any] | None = None
    sheet_indices: list[int] = field(default_factory=list)
    slot_index: int = 0

    @property
    def is_empty(self) -> bool:
        return self.order_id is None or (not self.sheets and self.request is None)

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "request": self.request,
            "sheets": self.sheets,
            "sheet_indices": list(self.sheet_indices),
            "slot_index": self.slot_index,
            "empty": self.is_empty,
        }


@dataclass
class ReplayChunk:
    """A (possibly shuffled) batch of slots cut from one or more orders."""

    chunk_id: str
    slots: list[ChunkSlot]
    source_index: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk_id,
            "source_index": self.source_index,
            "slots": [slot.to_dict() for slot in self.slots],
        }


@dataclass
class AssembledOrder:
    """An order reassembled from arbitrarily shuffled chunks and empty slots."""

    order_id: str
    request: dict[str, Any]
    sheets: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {"order_id": self.order_id, "request": self.request, "sheets": self.sheets}


@dataclass
class OrderEquivalenceReport:
    order_id: str
    matched: bool
    slate_ids_match: bool = False
    positions_match: bool = False
    scores_match: bool = False
    max_score_diff: float = 0.0
    expected_fingerprint: str | None = None
    actual_fingerprint: str | None = None
    mismatches: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "matched": self.matched,
            "slate_ids_match": self.slate_ids_match,
            "positions_match": self.positions_match,
            "scores_match": self.scores_match,
            "max_score_diff": self.max_score_diff,
            "expected_fingerprint": self.expected_fingerprint,
            "actual_fingerprint": self.actual_fingerprint,
            "mismatches": self.mismatches,
        }


@dataclass
class ReplayReport:
    """Outcome of a chunked / streaming replay run."""

    total_orders: int = 0
    processed_orders: int = 0
    failed_orders: int = 0
    total_chunks: int = 0
    total_slots: int = 0
    empty_slots: int = 0
    ledger_entries_written: int = 0
    ledger_seq_start: int | None = None
    ledger_seq_end: int | None = None
    ledger_intact: bool = True
    chain_verified: bool = False
    elapsed_seconds: float = 0.0
    throughput_orders_per_sec: float = 0.0
    chunk_commit_batch_size: int = 64
    output_path: str | None = None
    equivalence: list[OrderEquivalenceReport] = field(default_factory=list)
    order_summaries: list[dict[str, Any]] = field(default_factory=list)
    failures: list[dict[str, Any]] = field(default_factory=list)
    results: dict[str, dict[str, Any]] = field(default_factory=dict)
    peak_memory_bytes: int | None = None

    @property
    def equivalence_passed(self) -> bool:
        return all(item.matched for item in self.equivalence)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_orders": self.total_orders,
            "processed_orders": self.processed_orders,
            "failed_orders": self.failed_orders,
            "total_chunks": self.total_chunks,
            "total_slots": self.total_slots,
            "empty_slots": self.empty_slots,
            "ledger_entries_written": self.ledger_entries_written,
            "ledger_seq_start": self.ledger_seq_start,
            "ledger_seq_end": self.ledger_seq_end,
            "ledger_intact": self.ledger_intact,
            "chain_verified": self.chain_verified,
            "elapsed_seconds": round(self.elapsed_seconds, 6),
            "throughput_orders_per_sec": round(self.throughput_orders_per_sec, 3),
            "chunk_commit_batch_size": self.chunk_commit_batch_size,
            "output_path": self.output_path,
            "equivalence_passed": self.equivalence_passed,
            "equivalence_ok": self.equivalence_passed,
            "equivalence": [item.to_dict() for item in self.equivalence],
            "order_summaries": self.order_summaries,
            "results": self.results,
            "failures": self.failures,
            "peak_memory_bytes": self.peak_memory_bytes,
        }


@dataclass
class PendingRoster:
    """A fully scored roster that has not yet been committed to the ledger (未落账名单)."""

    roster_id: str
    request_id: str
    policy_version: int
    config_hash: str
    raw_request: dict[str, Any]
    raw_sheets: list[dict[str, Any]]
    result: dict[str, Any]
    status: str = ROSTER_PENDING
    idempotency_key: str | None = None
    adjudication: dict[str, Any] | None = None
    ledger_seq: int | None = None
    ledger_entry_hash: str | None = None
    created_utc: str | None = None
    updated_utc: str | None = None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> "PendingRoster":
        return cls(
            roster_id=str(row["roster_id"]),
            request_id=str(row["request_id"]),
            policy_version=int(row["policy_version"]),
            config_hash=str(row["config_hash"]),
            raw_request=dict(row["raw_request"]),
            raw_sheets=list(row["raw_sheets"]),
            result=dict(row["result"]),
            status=str(row.get("status") or ROSTER_PENDING),
            idempotency_key=row.get("idempotency_key"),
            adjudication=row.get("adjudication"),
            ledger_seq=row.get("ledger_seq"),
            ledger_entry_hash=row.get("ledger_entry_hash"),
            created_utc=row.get("created_utc"),
            updated_utc=row.get("updated_utc"),
        )

    @property
    def pin(self) -> PolicyPin:
        return PolicyPin(
            version=self.policy_version,
            config_hash=self.config_hash,
            payload={},
        )

    def roster_sheet_ids(self) -> list[str]:
        return [str(item["sheet_id"]) for item in self.result.get("slate", [])]

    def to_dict(self) -> dict[str, Any]:
        return {
            "roster_id": self.roster_id,
            "request_id": self.request_id,
            "policy_version": self.policy_version,
            "config_hash": self.config_hash,
            "status": self.status,
            "idempotency_key": self.idempotency_key,
            "roster_sheet_ids": self.roster_sheet_ids(),
            "ledger_seq": self.ledger_seq,
            "ledger_entry_hash": self.ledger_entry_hash,
            "adjudication": self.adjudication,
            "created_utc": self.created_utc,
            "updated_utc": self.updated_utc,
        }


@dataclass
class AdjudicationDecision:
    roster_id: str
    request_id: str
    decision: str
    planned_policy_version: int
    planned_config_hash: str
    current_policy_version: int
    current_config_hash: str
    effective_config_match: bool
    checked_sheets: int
    failed_sheets: list[dict[str, Any]] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    adjudicated_utc: str = ""

    @property
    def dispatchable(self) -> bool:
        return self.decision == DECISION_DISPATCHABLE

    def to_dict(self) -> dict[str, Any]:
        return {
            "roster_id": self.roster_id,
            "request_id": self.request_id,
            "decision": self.decision,
            "dispatchable": self.dispatchable,
            "planned_policy_version": self.planned_policy_version,
            "planned_config_hash": self.planned_config_hash,
            "current_policy_version": self.current_policy_version,
            "current_config_hash": self.current_config_hash,
            "effective_config_match": self.effective_config_match,
            "checked_sheets": self.checked_sheets,
            "failed_sheets": self.failed_sheets,
            "reasons": self.reasons,
            "adjudicated_utc": self.adjudicated_utc,
        }


@dataclass
class DispatchReceipt:
    request_id: str
    idempotency_key: str
    policy_version: int
    config_hash: str
    ledger_seq: int | None
    ledger_entry_hash: str | None
    idempotent_replay: bool
    result: dict[str, Any]
    roster_id: str | None = None
    scope: str = "dispatch"

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "idempotency_key": self.idempotency_key,
            "scope": self.scope,
            "policy_version": self.policy_version,
            "config_hash": self.config_hash,
            "ledger_seq": self.ledger_seq,
            "ledger_entry_hash": self.ledger_entry_hash,
            "idempotent_replay": self.idempotent_replay,
            "roster_id": self.roster_id,
            "slate": self.result.get("slate", []),
            "result": self.result,
        }


@dataclass
class ReconciliationReport:
    coherent: bool
    chain_intact: bool
    total_ledger_entries: int
    total_idempotency_records: int
    total_pending_rosters: int
    committed_pending: int
    mismatches: list[dict[str, Any]] = field(default_factory=list)
    version_hash_index: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "coherent": self.coherent,
            "chain_intact": self.chain_intact,
            "total_ledger_entries": self.total_ledger_entries,
            "total_idempotency_records": self.total_idempotency_records,
            "total_pending_rosters": self.total_pending_rosters,
            "committed_pending": self.committed_pending,
            "mismatches": self.mismatches,
            "version_hash_index": dict(self.version_hash_index),
        }


@dataclass
class BenchmarkReport:
    orders: int
    baseline_elapsed_seconds: float
    replay_elapsed_seconds: float
    speedup_ratio: float
    time_saved_percent: float
    baseline_throughput_orders_per_sec: float
    replay_throughput_orders_per_sec: float
    baseline_peak_memory_bytes: int | None
    replay_peak_memory_bytes: int | None
    memory_reduction_percent: float | None
    target_speedup_10pct: bool
    target_lower_memory: bool
    targets_met: bool
    equivalence_passed: bool
    commit_batch_size: int
    generated_utc: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "orders": self.orders,
            "baseline_elapsed_seconds": round(self.baseline_elapsed_seconds, 6),
            "replay_elapsed_seconds": round(self.replay_elapsed_seconds, 6),
            "speedup_ratio": round(self.speedup_ratio, 4),
            "speedup": round(self.speedup_ratio, 4),
            "time_saved_percent": round(self.time_saved_percent, 2),
            "time_saved": round(self.time_saved_percent, 2),
            "baseline_throughput_orders_per_sec": round(self.baseline_throughput_orders_per_sec, 2),
            "replay_throughput_orders_per_sec": round(self.replay_throughput_orders_per_sec, 2),
            "baseline_peak_memory_bytes": self.baseline_peak_memory_bytes,
            "replay_peak_memory_bytes": self.replay_peak_memory_bytes,
            "memory_reduction_percent": (
                round(self.memory_reduction_percent, 2) if self.memory_reduction_percent is not None else None
            ),
            "peak_memory_lower": self.target_lower_memory,
            "target_speedup_at_least_10_percent": self.target_speedup_10pct,
            "target_speed_10pct": self.target_speedup_10pct,
            "target_lower_peak_memory": self.target_lower_memory,
            "targets_met": self.targets_met,
            "passed": self.targets_met,
            "equivalence_passed": self.equivalence_passed,
            "commit_batch_size": self.commit_batch_size,
            "generated_utc": self.generated_utc,
        }
