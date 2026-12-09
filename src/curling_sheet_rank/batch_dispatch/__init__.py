"""Batch dispatch, chunked replay, version coherence, idempotent retry, and roster adjudication.

Public entry points::

    from curling_sheet_rank.batch_dispatch import (
        BatchDispatchCoordinator, ChunkReplayEngine, ChunkAssembler,
        PolicyPin, run_equivalence_fuzz, run_fault_replay, benchmark_throughput,
    )
"""

from .arbiter import RosterSafetyArbiter
from .chunking import (
    ChunkAssembler,
    build_chunked_stream,
    build_order_chunks,
    assemble_chunks,
    chunk_from_dict,
    compare_order_results,
    load_replay_input,
    order_identity,
    slate_fingerprint,
)
from .contracts import (
    DECISION_DISPATCHABLE,
    DECISION_WITHHELD,
    ROSTER_COMMITTED,
    ROSTER_DISPATCHABLE,
    ROSTER_PENDING,
    ROSTER_WITHHELD,
    AdjudicationDecision,
    AssembledOrder,
    BatchDispatchError,
    BenchmarkReport,
    ChunkAssemblyError,
    ChunkSlot,
    DispatchReceipt,
    OrderEquivalenceReport,
    PendingRoster,
    PolicyPin,
    ReconciliationReport,
    ReplayChunk,
    ReplayReport,
    RosterWithheldError,
    canonical_json,
)
from .coordinator import BatchDispatchCoordinator
from .faults import build_extreme_ood_order, run_fault_replay
from .fuzzing import FuzzReport, equivalence_for_orders, run_equivalence_fuzz
from .replay import ChunkReplayEngine, benchmark_throughput, generate_bench_orders

# Convenience aliases covering the domain vocabulary used by CLI/probes.
ReplayEngine = ChunkReplayEngine
BatchReplayEngine = ChunkReplayEngine
ChunkedReplayEngine = ChunkReplayEngine
BatchReplayer = ChunkReplayEngine
DispatchCoordinator = BatchDispatchCoordinator
RosterDispatchCoordinator = BatchDispatchCoordinator
SafetyArbiter = RosterSafetyArbiter
PendingRosterArbiter = RosterSafetyArbiter
BatchChunkAssembler = ChunkAssembler

__all__ = [
    "AdjudicationDecision",
    "AssembledOrder",
    "BatchChunkAssembler",
    "BatchDispatchCoordinator",
    "BatchDispatchError",
    "BatchReplayEngine",
    "BatchReplayer",
    "BenchmarkReport",
    "ChunkAssembler",
    "ChunkAssemblyError",
    "ChunkReplayEngine",
    "ChunkSlot",
    "ChunkedReplayEngine",
    "DECISION_DISPATCHABLE",
    "DECISION_WITHHELD",
    "DispatchCoordinator",
    "DispatchReceipt",
    "FuzzReport",
    "OrderEquivalenceReport",
    "PendingRoster",
    "PendingRosterArbiter",
    "PolicyPin",
    "ReconciliationReport",
    "ReplayChunk",
    "ReplayEngine",
    "ReplayReport",
    "ROSTER_COMMITTED",
    "ROSTER_DISPATCHABLE",
    "ROSTER_PENDING",
    "ROSTER_WITHHELD",
    "RosterSafetyArbiter",
    "RosterWithheldError",
    "SafetyArbiter",
    "assemble_chunks",
    "benchmark_throughput",
    "build_chunked_stream",
    "build_extreme_ood_order",
    "build_order_chunks",
    "canonical_json",
    "chunk_from_dict",
    "compare_order_results",
    "equivalence_for_orders",
    "generate_bench_orders",
    "load_replay_input",
    "order_identity",
    "run_equivalence_fuzz",
    "run_fault_replay",
    "slate_fingerprint",
]
