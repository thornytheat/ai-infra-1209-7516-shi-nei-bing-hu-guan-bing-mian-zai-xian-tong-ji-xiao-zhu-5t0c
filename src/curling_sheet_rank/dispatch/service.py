"""Service facade re-exporting the dispatch coordinator and safety arbiter."""

from ..batch_dispatch.coordinator import BatchDispatchCoordinator
from ..batch_dispatch.arbiter import RosterSafetyArbiter
from ..batch_dispatch.faults import run_fault_replay

DispatchCoordinator = BatchDispatchCoordinator
SafetyArbiter = RosterSafetyArbiter
PendingRosterArbiter = RosterSafetyArbiter

__all__ = [
    "BatchDispatchCoordinator",
    "DispatchCoordinator",
    "PendingRosterArbiter",
    "RosterSafetyArbiter",
    "SafetyArbiter",
    "run_fault_replay",
]
