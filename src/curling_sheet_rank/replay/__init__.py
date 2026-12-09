"""Compatibility package for the replay engine entry point."""

from ..batch_dispatch.replay import ChunkReplayEngine, benchmark_throughput, generate_bench_orders  # noqa: F401
from ..batch_dispatch.chunking import (  # noqa: F401
    ChunkAssembler,
    assemble_chunks,
    build_chunked_stream,
    build_order_chunks,
    compare_order_results,
)
from ..batch_dispatch.fuzzing import run_equivalence_fuzz  # noqa: F401

ReplayEngine = ChunkReplayEngine

__all__ = [
    "ChunkAssembler",
    "ChunkReplayEngine",
    "ReplayEngine",
    "assemble_chunks",
    "benchmark_throughput",
    "build_chunked_stream",
    "build_order_chunks",
    "compare_order_results",
    "generate_bench_orders",
    "run_equivalence_fuzz",
]
