"""BatchDispatchCoordinator: version-pinned coherent dispatch with exactly-once retries.

Invariants enforced here:

1. Every dispatch resolves one immutable :class:`PolicyPin` before scoring; the score
   payload, roster stamps and ledger row all carry that pin's ``(version, config_hash)``.
   A concurrent publish/rollback only changes the *next* pin; an in-flight order uses
   its own isolated component bundle and never mixes versions.
2. The same ``idempotency_key`` (default: normalized ``request_id``) submitted by
   concurrent retries produces exactly one ledger entry.  A process-local key lock
   single-flights threads; a SQLite primary key + atomic
   ``commit_idempotent_dispatch`` transaction is the cross-thread/cross-process
   backstop.  Losing callers receive the stored receipt.
3. Rosters can be planned and staged as 未落账名单; :class:`RosterSafetyArbiter`
   adjudicates them against the current effective version; only dispatchable rosters
   are released to the ledger (exactly once per roster).
4. :meth:`reconcile` cross-checks the hash chain, policy revision index, idempotency
   receipts and committed pending rosters so 名单 and 台账 cannot silently diverge.
"""

from __future__ import annotations

import json
import threading
import uuid
from typing import Any, Sequence

from ..skip_ctx_prep.contracts import sanitize_dirty_text
from .arbiter import RosterSafetyArbiter
from .contracts import (
    DECISION_DISPATCHABLE,
    ROSTER_COMMITTED,
    ROSTER_PENDING,
    ROSTER_WITHHELD,
    AdjudicationDecision,
    BatchDispatchError,
    DispatchReceipt,
    PendingRoster,
    PolicyPin,
    ReconciliationReport,
    RosterWithheldError,
)


class BatchDispatchCoordinator:
    """Facade coordinating pinned dispatch, idempotency, pending rosters, and reconciliation."""

    DEFAULT_SCOPE = "dispatch"
    RELEASE_SCOPE = "pending_release"

    def __init__(self, orchestrator: Any, *, scope: str = DEFAULT_SCOPE) -> None:
        self.orch = orchestrator
        self.store = orchestrator.store
        self.ledger = orchestrator.ledger
        self.scope = scope
        self.arbiter = RosterSafetyArbiter(orchestrator)
        self._locks_guard = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}

    # ------------------------------------------------------------- pins/keys
    def current_pin(self) -> PolicyPin:
        snapshot = self.orch.vault.get_active_policy()
        if snapshot is None:
            raise BatchDispatchError("NO_ACTIVE_POLICY", "No active policy revision is available")
        return PolicyPin.from_snapshot(snapshot)

    def pin_from_snapshot(self, snapshot: Any) -> PolicyPin:
        return PolicyPin.from_snapshot(snapshot)

    def resolve_idempotency_key(self, raw_request: dict[str, Any] | None, key: str | None = None) -> str:
        if key is not None and str(key).strip():
            return sanitize_dirty_text(key) or str(key).strip()
        if isinstance(raw_request, dict):
            cleaned = sanitize_dirty_text(raw_request.get("request_id"))
            if cleaned:
                return cleaned
        return f"request-{uuid.uuid4().hex}"

    def _key_lock(self, key: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    # ------------------------------------------------------- one-shot dispatch
    def dispatch(
        self,
        raw_request: dict[str, Any],
        raw_sheets: list[dict[str, Any]],
        *,
        idempotency_key: str | None = None,
        scope: str | None = None,
        pin: PolicyPin | None = None,
        persist: bool = True,
    ) -> DispatchReceipt:
        """Compute under one pin and atomically commit the ledger + idempotency receipt."""
        use_scope = scope or self.scope
        key = self.resolve_idempotency_key(raw_request, idempotency_key)

        existing = self.store.get_idempotency_record(use_scope, key)
        if existing is not None and existing.get("result") is not None:
            return self._receipt_from_record(existing, key=key, scope=use_scope, replayed=True)

        lock = self._key_lock(f"{use_scope}:{key}")
        with lock:
            existing = self.store.get_idempotency_record(use_scope, key)
            if existing is not None and existing.get("result") is not None:
                return self._receipt_from_record(existing, key=key, scope=use_scope, replayed=True)

            active_pin = pin or self.current_pin()
            components = self.orch.build_pinned_components(active_pin, cache_enabled=False)
            execution = self.orch._execute_pipeline(
                raw_request,
                raw_sheets,
                components,
                policy_version=active_pin.version,
                config_hash=active_pin.config_hash,
            )
            result = execution.payload
            request_id = str(result["request"]["request_id"])

            if not persist:
                return DispatchReceipt(
                    request_id=request_id,
                    idempotency_key=key,
                    policy_version=active_pin.version,
                    config_hash=active_pin.config_hash,
                    ledger_seq=None,
                    ledger_entry_hash=None,
                    idempotent_replay=False,
                    result=result,
                    scope=use_scope,
                )

            result_json = json.dumps(result, sort_keys=True, ensure_ascii=False)
            commit = self.store.commit_idempotent_dispatch(
                scope=use_scope,
                idempotency_key=key,
                request_id=request_id,
                policy_version=active_pin.version,
                config_hash=active_pin.config_hash,
                slate=result["slate"],
                excluded=result["excluded"],
                diagnostics=result["diagnostics"],
                result_json=result_json,
            )
            if commit["already_committed"]:
                record = self.store.get_idempotency_record(use_scope, key)
                assert record is not None
                return self._receipt_from_record(record, key=key, scope=use_scope, replayed=True)

            result["ledger_entry_hash"] = commit["ledger_entry_hash"]
            return DispatchReceipt(
                request_id=request_id,
                idempotency_key=key,
                policy_version=active_pin.version,
                config_hash=active_pin.config_hash,
                ledger_seq=commit["ledger_seq"],
                ledger_entry_hash=commit["ledger_entry_hash"],
                idempotent_replay=False,
                result=result,
                scope=use_scope,
            )

    def dispatch_many(
        self,
        orders: Sequence[dict[str, Any]],
        *,
        pin: PolicyPin | None = None,
        persist: bool = True,
    ) -> list[DispatchReceipt]:
        receipts: list[DispatchReceipt] = []
        for order in orders:
            request = order.get("request") or order.get("default_request") or {}
            sheets = list(order.get("sheets") or [])
            key = order.get("idempotency_key") or request.get("idempotency_key")
            receipts.append(
                self.dispatch(
                    request,
                    sheets,
                    idempotency_key=key,
                    pin=pin,
                    persist=persist,
                )
            )
        return receipts

    @staticmethod
    def _receipt_from_record(record: dict[str, Any], *, key: str, scope: str, replayed: bool) -> DispatchReceipt:
        result = dict(record.get("result") or {})
        return DispatchReceipt(
            request_id=str(record["request_id"]),
            idempotency_key=str(record.get("idempotency_key") or key),
            policy_version=int(record["policy_version"]),
            config_hash=str(record["config_hash"]),
            ledger_seq=int(record["ledger_seq"]),
            ledger_entry_hash=str(record["ledger_entry_hash"]),
            idempotent_replay=replayed,
            result=result,
            scope=str(record.get("scope") or scope),
        )

    # ------------------------------------------------------- pending rosters
    def plan_roster(
        self,
        raw_request: dict[str, Any],
        raw_sheets: list[dict[str, Any]],
        *,
        roster_id: str | None = None,
        idempotency_key: str | None = None,
        pin: PolicyPin | None = None,
    ) -> PendingRoster:
        """Compute a roster under a pin and stage it as un-ledgered (未落账)."""
        key = self.resolve_idempotency_key(raw_request, idempotency_key)
        if idempotency_key is not None or raw_request.get("roster_id") is not None:
            existing_row = self.store.get_pending_roster_by_key(key)
            if existing_row is not None:
                return PendingRoster.from_row(existing_row)

        active_pin = pin or self.current_pin()
        components = self.orch.build_pinned_components(active_pin, cache_enabled=False)
        execution = self.orch._execute_pipeline(
            raw_request,
            raw_sheets,
            components,
            policy_version=active_pin.version,
            config_hash=active_pin.config_hash,
        )
        result = execution.payload
        request_id = str(result["request"]["request_id"])
        rid = roster_id or f"roster-{uuid.uuid4().hex[:16]}"

        self.store.save_pending_roster(
            roster_id=rid,
            idempotency_key=key if idempotency_key is not None else None,
            request_id=request_id,
            policy_version=active_pin.version,
            config_hash=active_pin.config_hash,
            raw_request=raw_request,
            raw_sheets=raw_sheets,
            result=result,
            status=ROSTER_PENDING,
        )
        row = self.store.get_pending_roster(rid)
        assert row is not None
        return PendingRoster.from_row(row)

    def list_pending_rosters(self, status: str | None = ROSTER_PENDING) -> list[PendingRoster]:
        return [PendingRoster.from_row(row) for row in self.store.list_pending_rosters(status)]

    def get_pending_roster(self, roster_id: str) -> PendingRoster:
        row = self.store.get_pending_roster(roster_id)
        if row is None:
            raise BatchDispatchError("PENDING_ROSTER_NOT_FOUND", f"roster={roster_id}")
        return PendingRoster.from_row(row)

    def adjudicate(
        self,
        roster_ids: Sequence[str] | None = None,
        *,
        pin: PolicyPin | None = None,
        persist_verdict: bool = True,
    ) -> list[AdjudicationDecision]:
        """Adjudicate pending rosters against the current effective policy."""
        current_pin = pin or self.current_pin()
        if roster_ids is None:
            rows = self.store.list_pending_rosters(ROSTER_PENDING)
        else:
            rows = [self.store.get_pending_roster(rid) for rid in roster_ids]
            rows = [row for row in rows if row is not None]

        decisions: list[AdjudicationDecision] = []
        for row in rows:
            pending = PendingRoster.from_row(row)
            try:
                decision = self.arbiter.evaluate(pending, current_pin)
            except Exception as exc:  # noqa: BLE001 - adjudication must be per-roster
                decision = AdjudicationDecision(
                    roster_id=pending.roster_id,
                    request_id=pending.request_id,
                    decision=ROSTER_WITHHELD,
                    planned_policy_version=pending.policy_version,
                    planned_config_hash=pending.config_hash,
                    current_policy_version=current_pin.version,
                    current_config_hash=current_pin.config_hash,
                    effective_config_match=False,
                    checked_sheets=len(pending.roster_sheet_ids()),
                    failed_sheets=[],
                    reasons=[f"ADJUDICATION_ERROR:{getattr(exc, 'code', type(exc).__name__)}:{exc}"],
                )
            decisions.append(decision)
            if persist_verdict:
                status = (
                    DECISION_DISPATCHABLE
                    if decision.decision == DECISION_DISPATCHABLE
                    else ROSTER_WITHHELD
                )
                self.store.update_pending_roster_adjudication(
                    pending.roster_id, decision.to_dict(), status
                )
        return decisions

    def release_roster(
        self,
        roster_id: str,
        *,
        mode: str = "as_planned",
        pin: PolicyPin | None = None,
        adjudication: AdjudicationDecision | None = None,
    ) -> DispatchReceipt:
        """Release an adjudicated roster to the ledger exactly once.

        ``mode="as_planned"`` commits the original roster under its planning pin (scores
        and roster stay identical to planning) with the current-policy adjudication
        attached as audit metadata.  ``mode="refresh_current"`` re-runs the pipeline
        under the current effective pin and commits that coherent fresh result.
        """
        pending = self.get_pending_roster(roster_id)
        if pending.status == ROSTER_COMMITTED and pending.ledger_entry_hash:
            record = self.store.get_idempotency_record(self.RELEASE_SCOPE, roster_id)
            if record is not None:
                return self._receipt_from_record(record, key=roster_id, scope=self.RELEASE_SCOPE, replayed=True)

        current_pin = pin or self.current_pin()

        if mode == "refresh_current":
            components = self.orch.build_pinned_components(current_pin, cache_enabled=False)
            execution = self.orch._execute_pipeline(
                pending.raw_request,
                pending.raw_sheets,
                components,
                policy_version=current_pin.version,
                config_hash=current_pin.config_hash,
            )
            result = execution.payload
            decision = adjudication or self.arbiter.evaluate(pending, current_pin)
        else:
            decision = adjudication or self.arbiter.evaluate(pending, current_pin)
            if decision.decision != DECISION_DISPATCHABLE:
                self.store.update_pending_roster_adjudication(
                    roster_id, decision.to_dict(), ROSTER_WITHHELD
                )
                raise RosterWithheldError(roster_id, [decision.to_dict()])
            result = dict(pending.result)
            result["policy_version"] = pending.policy_version
            result["config_hash"] = pending.config_hash
            diag = dict(result.get("diagnostics") or {})
            diag["policy_version"] = pending.policy_version
            diag["config_hash"] = pending.config_hash
            diag["adjudication"] = decision.to_dict()
            diag["released_under_current_version"] = current_pin.version
            diag["released_under_current_config_hash"] = current_pin.config_hash
            result["diagnostics"] = diag

        result_json = json.dumps(result, sort_keys=True, ensure_ascii=False)
        commit = self.store.commit_idempotent_dispatch(
            scope=self.RELEASE_SCOPE,
            idempotency_key=roster_id,
            request_id=pending.request_id,
            policy_version=int(result["policy_version"]),
            config_hash=str(result["config_hash"]),
            slate=result["slate"],
            excluded=result["excluded"],
            diagnostics=result["diagnostics"],
            result_json=result_json,
        )
        if commit["already_committed"]:
            record = self.store.get_idempotency_record(self.RELEASE_SCOPE, roster_id)
            assert record is not None
            self.store.mark_pending_roster_committed(
                roster_id,
                ledger_seq=record["ledger_seq"],
                ledger_entry_hash=record["ledger_entry_hash"],
            )
            return self._receipt_from_record(record, key=roster_id, scope=self.RELEASE_SCOPE, replayed=True)

        result["ledger_entry_hash"] = commit["ledger_entry_hash"]
        self.store.mark_pending_roster_committed(
            roster_id,
            ledger_seq=commit["ledger_seq"],
            ledger_entry_hash=commit["ledger_entry_hash"],
            result=result,
        )
        self.store.update_pending_roster_adjudication(
            roster_id, decision.to_dict() if decision else {}, ROSTER_COMMITTED
        )
        return DispatchReceipt(
            request_id=pending.request_id,
            idempotency_key=roster_id,
            policy_version=int(result["policy_version"]),
            config_hash=str(result["config_hash"]),
            ledger_seq=commit["ledger_seq"],
            ledger_entry_hash=commit["ledger_entry_hash"],
            idempotent_replay=False,
            result=result,
            roster_id=roster_id,
            scope=self.RELEASE_SCOPE,
        )

    def release_dispatchable(
        self,
        roster_ids: Sequence[str] | None = None,
        *,
        mode: str = "as_planned",
        pin: PolicyPin | None = None,
    ) -> dict[str, Any]:
        """Adjudicate (if needed) and release every dispatchable roster; withhold the rest."""
        decisions = self.adjudicate(roster_ids, pin=pin)
        released: list[dict[str, Any]] = []
        withheld: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for decision in decisions:
            if decision.dispatchable:
                try:
                    receipt = self.release_roster(
                        decision.roster_id,
                        mode=mode,
                        pin=pin,
                        adjudication=decision,
                    )
                    released.append(
                        {
                            "roster_id": decision.roster_id,
                            "request_id": decision.request_id,
                            "ledger_seq": receipt.ledger_seq,
                            "ledger_entry_hash": receipt.ledger_entry_hash,
                            "policy_version": receipt.policy_version,
                            "config_hash": receipt.config_hash,
                            "idempotent_replay": receipt.idempotent_replay,
                        }
                    )
                except Exception as exc:  # noqa: BLE001
                    errors.append(
                        {
                            "roster_id": decision.roster_id,
                            "error_code": getattr(exc, "code", type(exc).__name__),
                            "detail": str(exc),
                        }
                    )
            else:
                withheld.append(decision.to_dict())
        return {
            "adjudicated": len(decisions),
            "released": len(released),
            "withheld": len(withheld),
            "errors": len(errors),
            "released_rosters": released,
            "withheld_rosters": withheld,
            "errors": errors,
            "chain_intact": bool(self.ledger.verify_chain().intact),
        }

    # ----------------------------------------------------------- reconciliation
    def reconcile(self) -> ReconciliationReport:
        """Verify chain + version/hash correspondence across ledger, idempotency, pending."""
        chain = self.ledger.verify_chain()
        entries = self.ledger.list_entries()
        history = self.orch.vault.list_history()
        hash_to_version: dict[str, int] = {}
        for rev in history:
            hash_to_version[rev.config_hash] = rev.version

        mismatches: list[dict[str, Any]] = []

        for entry in entries:
            h = str(entry["config_hash"])
            if h not in hash_to_version:
                mismatches.append(
                    {
                        "kind": "ledger_config_hash_unknown",
                        "seq": entry["seq"],
                        "request_id": entry["request_id"],
                        "config_hash": h,
                    }
                )
                continue
            diag_version = (entry.get("diagnostics") or {}).get("policy_version")
            if diag_version is not None and int(diag_version) != hash_to_version[h]:
                mismatches.append(
                    {
                        "kind": "ledger_version_hash_mismatch",
                        "seq": entry["seq"],
                        "request_id": entry["request_id"],
                        "diagnostics_policy_version": diag_version,
                        "revision_version": hash_to_version[h],
                        "config_hash": h,
                    }
                )

        idem_records = self.store.list_idempotency_records()
        hash_by_seq = {int(e["seq"]): str(e["entry_hash"]) for e in entries}
        for rec in idem_records:
            seq = int(rec["ledger_seq"])
            if hash_by_seq.get(seq) != str(rec["ledger_entry_hash"]):
                mismatches.append(
                    {
                        "kind": "idempotency_ledger_pointer_mismatch",
                        "scope": rec["scope"],
                        "idempotency_key": rec["idempotency_key"],
                        "ledger_seq": seq,
                    }
                )

        pending_rows = self.store.list_pending_rosters(None)
        committed = 0
        for row in pending_rows:
            if row["status"] == ROSTER_COMMITTED:
                committed += 1
                seq = row.get("ledger_seq")
                if seq is None or hash_by_seq.get(int(seq)) != str(row.get("ledger_entry_hash")):
                    mismatches.append(
                        {
                            "kind": "pending_roster_ledger_pointer_mismatch",
                            "roster_id": row["roster_id"],
                            "ledger_seq": seq,
                        }
                    )
                if str(row["config_hash"]) not in hash_to_version:
                    mismatches.append(
                        {
                            "kind": "pending_roster_config_hash_unknown",
                            "roster_id": row["roster_id"],
                            "config_hash": row["config_hash"],
                        }
                    )

        coherent = bool(chain.intact) and not mismatches
        return ReconciliationReport(
            coherent=coherent,
            chain_intact=bool(chain.intact),
            total_ledger_entries=len(entries),
            total_idempotency_records=len(idem_records),
            total_pending_rosters=len(pending_rows),
            committed_pending=committed,
            mismatches=mismatches,
            version_hash_index=dict(sorted(hash_to_version.items())),
        )
