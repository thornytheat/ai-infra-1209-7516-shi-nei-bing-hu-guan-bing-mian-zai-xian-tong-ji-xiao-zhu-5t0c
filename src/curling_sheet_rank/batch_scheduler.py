"""Alias module for the batch scheduler / chunked replay subsystem."""

from .batch_dispatch import (  # noqa: F401
    BatchDispatchCoordinator,
    BatchReplayEngine,
    ChunkAssembler,
    ChunkReplayEngine,
    PolicyPin,
    ReplayEngine,
    benchmark_throughput,
    build_chunked_stream,
    run_equivalence_fuzz,
    run_fault_replay,
)

BatchScheduler = BatchDispatchCoordinator
BatchReplayScheduler = ChunkReplayEngine

__all__ = [
    "BatchDispatchCoordinator",
    "BatchReplayEngine",
    "BatchReplayScheduler",
    "BatchScheduler",
    "ChunkAssembler",
    "ChunkReplayEngine",
    "PolicyPin",
    "ReplayEngine",
    "benchmark_throughput",
    "build_chunked_stream",
    "run_equivalence_fuzz",
    "run_fault_replay",
]
