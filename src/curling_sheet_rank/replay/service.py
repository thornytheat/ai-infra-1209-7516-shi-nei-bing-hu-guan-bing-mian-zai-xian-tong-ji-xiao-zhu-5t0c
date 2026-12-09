"""Service facade for the replay package."""

from ..batch_dispatch.replay import ChunkReplayEngine, benchmark_throughput, generate_bench_orders

ReplayEngine = ChunkReplayEngine
BatchReplayEngine = ChunkReplayEngine

__all__ = [
    "BatchReplayEngine",
    "ChunkReplayEngine",
    "ReplayEngine",
    "benchmark_throughput",
    "generate_bench_orders",
]
