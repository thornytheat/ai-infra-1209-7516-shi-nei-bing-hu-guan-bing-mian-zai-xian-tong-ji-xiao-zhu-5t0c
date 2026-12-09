"""Alias module for the dispatch coordinator (version-pinned exactly-once dispatch)."""

from .batch_dispatch.coordinator import BatchDispatchCoordinator  # noqa: F401
from .batch_dispatch.arbiter import RosterSafetyArbiter  # noqa: F401

DispatchCoordinator = BatchDispatchCoordinator
RosterDispatchCoordinator = BatchDispatchCoordinator
SafetyArbiter = RosterSafetyArbiter

__all__ = [
    "BatchDispatchCoordinator",
    "DispatchCoordinator",
    "RosterDispatchCoordinator",
    "RosterSafetyArbiter",
    "SafetyArbiter",
]
