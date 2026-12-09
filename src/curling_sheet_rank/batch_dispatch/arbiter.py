"""裁定未落账名单在策略切换/回滚后是否仍可安全下发。

The arbiter does not wait for a synchronized whole-batch recompute.  For each staged
roster it re-runs the *same production hard gates* under the current effective pin
(prep eligibility, Welford-locked OOD safety, half-open scrape-window exclusion) and
checks every sheet present in the old roster.  A roster whose sheets all pass is
``dispatchable``; any roster carrying a now-failing sheet is ``withhold`` with the
concrete reason codes, so the floor session is not missed while unsafe lists are held.
"""

from __future__ import annotations

from typing import Any

from ..rink_wal_store import utc_now_iso
from .contracts import (
    DECISION_DISPATCHABLE,
    DECISION_WITHHELD,
    AdjudicationDecision,
    PendingRoster,
    PolicyPin,
)


class RosterSafetyArbiter:
    """Re-validates pending rosters against a live policy pin via the production pipeline."""

    def __init__(self, orchestrator: Any) -> None:
        self.orch = orchestrator

    def evaluate(
        self,
        pending: PendingRoster,
        current_pin: PolicyPin,
    ) -> AdjudicationDecision:
        components = self.orch.build_pinned_components(current_pin, cache_enabled=False)
        execution = self.orch._execute_pipeline(
            pending.raw_request,
            pending.raw_sheets,
            components,
            policy_version=current_pin.version,
            config_hash=current_pin.config_hash,
        )
        gate_failures = execution.gate_failures

        roster_ids = pending.roster_sheet_ids()
        failed_sheets: list[dict[str, Any]] = []
        reasons: list[str] = []
        for sheet_id in roster_ids:
            failures = gate_failures.get(sheet_id)
            if failures:
                failed_sheets.append({"sheet_id": sheet_id, "checks": failures})
                for failure in failures:
                    reasons.append(f"{sheet_id}:{failure.get('reason_code')}")

        effective_match = pending.pin.effective_fingerprint() == current_pin.effective_fingerprint()
        decision = DECISION_DISPATCHABLE if not failed_sheets else DECISION_WITHHELD
        if not reasons and not roster_ids:
            reasons.append("EMPTY_ROSTER")
            decision = DECISION_WITHHELD

        return AdjudicationDecision(
            roster_id=pending.roster_id,
            request_id=pending.request_id,
            decision=decision,
            planned_policy_version=pending.policy_version,
            planned_config_hash=pending.config_hash,
            current_policy_version=current_pin.version,
            current_config_hash=current_pin.config_hash,
            effective_config_match=effective_match,
            checked_sheets=len(roster_ids),
            failed_sheets=failed_sheets,
            reasons=reasons,
            adjudicated_utc=utc_now_iso(),
        )

    def evaluate_dict(
        self,
        pending_row: dict[str, Any],
        current_pin: PolicyPin,
    ) -> AdjudicationDecision:
        return self.evaluate(PendingRoster.from_row(pending_row), current_pin)
