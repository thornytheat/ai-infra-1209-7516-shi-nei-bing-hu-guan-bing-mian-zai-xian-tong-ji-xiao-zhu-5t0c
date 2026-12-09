"""Service facade re-exporting the batch replay engine and scenario runners."""

from ..batch_dispatch.replay import ChunkReplayEngine, benchmark_throughput, generate_bench_orders
from ..batch_dispatch.chunking import (
    ChunkAssembler,
    assemble_chunks,
    build_chunked_stream,
    build_order_chunks,
    chunk_from_dict,
    compare_order_results,
    load_replay_input,
    order_identity,
    slate_fingerprint,
)
from ..batch_dispatch.fuzzing import FuzzReport, equivalence_for_orders, run_equivalence_fuzz
from ..batch_dispatch.faults import build_extreme_ood_order, run_fault_replay

BatchReplayEngine = ChunkReplayEngine
ReplayEngine = ChunkReplayEngine
ChunkedReplayEngine = ChunkReplayEngine
BatchReplayer = ChunkReplayEngine

__all__ = [
    "BatchReplayEngine",
    "BatchReplayer",
    "ChunkAssembler",
    "ChunkReplayEngine",
    "ChunkedReplayEngine",
    "FuzzReport",
    "ReplayEngine",
    "assemble_chunks",
    "benchmark_throughput",
    "build_chunked_stream",
    "build_extreme_ood_order",
    "build_order_chunks",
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
