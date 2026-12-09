"""Deterministic adversarial fault replay: concurrent retries, policy switch/rollback, pending adjudication.

This module powers the ``fault-replay`` CLI and the integration test.  It scripted the
exact failure modes from the task brief:

* many threads retry the same order concurrently -> exactly one ledger effect;
* a policy publish + rollback races with concurrent distinct-order dispatches -> every
  score/roster/ledger triple stays on one pinned effective version;
* a roster planned under a relaxed (unsafe) policy is staged un-ledgered, then the
  strict policy is restored by rollback -> adjudication withholds the unsafe roster and
  releases the still-safe one; the withheld roster never reaches the ledger.
"""

from __future__ import annotations

import json
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .contracts import PolicyPin
from .coordinator import BatchDispatchCoordinator


def _load_seed() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    seed_path = Path(__file__).resolve().parents[3] / "configs" / "ice_sheets_seed.json"
    seed = json.loads(seed_path.read_text(encoding="utf-8"))
    return dict(seed["default_request"]), list(seed["sheets"])


def build_extreme_ood_order(
    template_request: dict[str, Any],
    seed_sheets: list[dict[str, Any]],
    *,
    run_tag: str = "fault",
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Build an order containing a telemetry-extreme sheet that strict gates reject."""
    request = dict(template_request)
    request["request_id"] = f"{run_tag}-extreme-ood-{uuid.uuid4().hex[:10]}"
    request["team_tier"] = "club_league"
    request["frost_tolerance"] = "medium"
    request["target_slots"] = 32
    request["pebble_preference"] = "any"
    request["curl_pref"] = "any"

    normal = [dict(seed_sheets[0]), dict(seed_sheets[4] if len(seed_sheets) > 4 else seed_sheets[1])]
    extreme = {
        "sheet_id": f"EXTREME-OOD-{uuid.uuid4().hex[:8]}",
        "hall": "Fault Hall",
        "sheet_length_ft": 150.0,
        "curl_bucket": "swing_fast",
        "pebble_density_grade": "crisp_fresh",
        # ~1500 population-sigma away from the seeded baseline -> z_l2_norm huge
        "ice_surface_c": -5.2,
        "humidity_pct": 5200.0,
        "hog_to_hog_sec": 15.0,
        "curl_feet": 4.0,
        "frost_index": 0.10,
        "pebble_age_min": 30.0,
        "prior_rating": 1.2,
        "scrape_windows": [],
    }
    return request, normal + [extreme]


def _relaxed_payload(active_payload: dict[str, Any]) -> dict[str, Any]:
    payload = dict(active_payload)
    payload["ood_znorm_threshold"] = 100000.0
    payload["ood_energy_threshold"] = 1.0e9
    return payload


def _publish_with_retry(vault: Any, payload: dict[str, Any], note: str, *, tries: int = 20) -> Any:
    from ..rink_wal_store import PolicyVersionConflictError

    last_exc: Exception | None = None
    for _ in range(tries):
        active = vault.get_active_policy()
        if active is None:
            raise RuntimeError("policy vault has no active revision")
        try:
            return vault.publish_policy(expected_version=active.version, new_payload=payload, note=note)
        except PolicyVersionConflictError as exc:  # pragma: no cover - timing dependent
            last_exc = exc
            time.sleep(0.01)
    raise RuntimeError(f"publish_with_retry exhausted: {last_exc}")


def _rollback_with_retry(vault: Any, target_version: int, note: str, *, tries: int = 20) -> Any:
    from ..rink_wal_store import PolicyVersionConflictError

    last_exc: Exception | None = None
    for _ in range(tries):
        active = vault.get_active_policy()
        if active is None:
            raise RuntimeError("policy vault has no active revision")
        try:
            return vault.rollback_policy(
                expected_version=active.version,
                target_version=target_version,
                note=note,
            )
        except PolicyVersionConflictError as exc:  # pragma: no cover - timing dependent
            last_exc = exc
            time.sleep(0.01)
    raise RuntimeError(f"rollback_with_retry exhausted: {last_exc}")


def run_fault_replay(
    *,
    db_path: str | Path | None = None,
    retry_threads: int = 16,
    concurrent_orders: int = 12,
    run_policy_churn: bool = True,
    run_pending_scenario: bool = True,
) -> dict[str, Any]:
    """Execute the full fault-replay scenario and return a structured report with ``ok``."""
    from ..pipeline import CurlingSheetOrchestrator

    own_tmp: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        own_tmp = tempfile.TemporaryDirectory(prefix="curling_fault_")
        db_path = Path(own_tmp.name) / "fault_replay.sqlite"

    orch = CurlingSheetOrchestrator(db_path=db_path)
    coord = BatchDispatchCoordinator(orch)
    vault = orch.vault
    ledger = orch.ledger
    store = orch.store

    template_request, seed_sheets = _load_seed()
    run_tag = uuid.uuid4().hex[:8]
    policy_events: list[dict[str, Any]] = []
    invariants: dict[str, bool] = {}

    try:
        # ------------------------------------------------------------ Phase 1
        same_request = dict(template_request)
        same_request["request_id"] = f"fault-retry-order-{run_tag}"
        same_key = f"fault-same-key-{run_tag}"
        barrier = threading.Barrier(max(1, int(retry_threads)))
        receipts: list[Any] = []
        worker_errors: list[BaseException] = []
        receipts_lock = threading.Lock()

        def retry_worker() -> None:
            barrier.wait()
            try:
                receipt = coord.dispatch(same_request, seed_sheets, idempotency_key=same_key)
                with receipts_lock:
                    receipts.append(receipt)
            except BaseException as exc:  # noqa: BLE001 - recorded for the report
                with receipts_lock:
                    worker_errors.append(exc)

        threads = [threading.Thread(target=retry_worker, name=f"retry-{i}") for i in range(retry_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        same_records = [e for e in ledger.list_entries() if e["request_id"] == same_request["request_id"]]
        hashes = {r.ledger_entry_hash for r in receipts if r.ledger_entry_hash}
        non_replay = sum(1 for r in receipts if not r.idempotent_replay)
        replay_flags = sum(1 for r in receipts if r.idempotent_replay)

        # A late retry after the wave must also be served from the idempotency record.
        late_receipt = coord.dispatch(same_request, seed_sheets, idempotency_key=same_key)
        idem_record = store.get_idempotency_record(coord.scope, same_key)

        invariants["same_key_no_worker_errors"] = not worker_errors
        invariants["same_key_exactly_one_ledger_entry"] = len(same_records) == 1
        invariants["same_key_all_receipt_hashes_equal"] = len(hashes) == 1
        invariants["same_key_single_effect"] = non_replay == 1 and replay_flags == retry_threads - 1
        invariants["same_key_late_retry_replayed"] = (
            late_receipt.idempotent_replay
            and late_receipt.ledger_entry_hash == same_records[0]["entry_hash"]
        )
        invariants["same_key_idempotency_record"] = (
            idem_record is not None and idem_record["ledger_entry_hash"] == same_records[0]["entry_hash"]
        )

        phase1 = {
            "threads": retry_threads,
            "receipts": len(receipts),
            "worker_errors": [f"{type(e).__name__}: {e}" for e in worker_errors[:5]],
            "ledger_entries_for_request": len(same_records),
            "distinct_ledger_hashes": len(hashes),
            "first_effects": non_replay,
            "replayed_effects": replay_flags,
            "late_retry_replayed": late_receipt.idempotent_replay,
            "ledger_entry_hash": same_records[0]["entry_hash"] if same_records else None,
        }

        # ------------------------------------------------------------ Phase 2
        phase2: dict[str, Any] = {"concurrent_orders": concurrent_orders, "receipts": 0}
        churn_error: str | None = None
        churn_thread: threading.Thread | None = None
        if run_policy_churn:
            active = vault.get_active_policy()
            assert active is not None
            relaxed_payload = _relaxed_payload(active.payload)

            def churn_worker() -> None:
                nonlocal churn_error
                try:
                    pub = _publish_with_retry(vault, relaxed_payload, note=f"fault-relax-{run_tag}")
                    policy_events.append(
                        {
                            "action": "publish",
                            "version": pub.active_snapshot.version,
                            "config_hash": pub.active_snapshot.config_hash,
                            "note": pub.active_snapshot.note,
                        }
                    )
                    time.sleep(0.05)
                    rb = _rollback_with_retry(vault, target_version=1, note=f"fault-rollback-{run_tag}")
                    policy_events.append(
                        {
                            "action": "rollback",
                            "version": rb.active_snapshot.version,
                            "config_hash": rb.active_snapshot.config_hash,
                            "note": rb.active_snapshot.note,
                            "target_version": 1,
                        }
                    )
                except BaseException as exc:  # noqa: BLE001
                    churn_error = f"{type(exc).__name__}: {exc}"

            churn_thread = threading.Thread(target=churn_worker, name="policy-churn")
            churn_thread.start()

        distinct_requests: list[dict[str, Any]] = []
        for i in range(concurrent_orders):
            req = dict(template_request)
            req["request_id"] = f"fault-concurrent-{run_tag}-{i:03d}"
            distinct_requests.append(req)

        dist_barrier = threading.Barrier(max(1, concurrent_orders))
        dist_receipts: list[Any] = []
        dist_errors: list[BaseException] = []
        dist_lock = threading.Lock()

        def dispatch_worker(idx: int) -> None:
            dist_barrier.wait()
            try:
                receipt = coord.dispatch(distinct_requests[idx], seed_sheets)
                with dist_lock:
                    dist_receipts.append(receipt)
            except BaseException as exc:  # noqa: BLE001
                with dist_lock:
                    dist_errors.append(exc)

        dist_threads = [
            threading.Thread(target=dispatch_worker, args=(i,), name=f"dispatch-{i}")
            for i in range(concurrent_orders)
        ]
        for t in dist_threads:
            t.start()
        for t in dist_threads:
            t.join(timeout=30)
        if churn_thread is not None:
            churn_thread.join(timeout=30)

        history = vault.list_history()
        hash_to_version = {rev.config_hash: rev.version for rev in history}
        coherent_receipts = 0
        for receipt in dist_receipts:
            if (
                receipt.config_hash in hash_to_version
                and hash_to_version[receipt.config_hash] == receipt.policy_version
                and receipt.result.get("policy_version") == receipt.policy_version
                and receipt.result.get("config_hash") == receipt.config_hash
                and receipt.ledger_entry_hash
            ):
                coherent_receipts += 1
        invariants["concurrent_dispatch_no_errors"] = not dist_errors
        invariants["concurrent_dispatch_version_coherent"] = (
            len(dist_receipts) == concurrent_orders and coherent_receipts == concurrent_orders
        )
        if run_policy_churn:
            invariants["policy_churn_completed"] = churn_error is None and len(policy_events) == 2
        else:
            invariants["policy_churn_completed"] = True
        phase2.update(
            {
                "receipts": len(dist_receipts),
                "coherent_receipts": coherent_receipts,
                "errors": [f"{type(e).__name__}: {e}" for e in dist_errors[:5]],
                "churn_error": churn_error,
                "policy_events": policy_events,
            }
        )

        recon_after_churn = coord.reconcile()
        invariants["reconcile_coherent_after_churn"] = recon_after_churn.coherent
        invariants["chain_intact_after_churn"] = recon_after_churn.chain_intact

        # ------------------------------------------------------------ Phase 3
        phase3: dict[str, Any] = {}
        if run_pending_scenario:
            active = vault.get_active_policy()
            assert active is not None
            relaxed_payload_2 = _relaxed_payload(active.payload)
            pub2 = _publish_with_retry(
                vault, relaxed_payload_2, note=f"fault-relax-pending-{run_tag}"
            )
            relaxed_pin = PolicyPin.from_snapshot(pub2.active_snapshot)
            policy_events.append(
                {
                    "action": "publish",
                    "version": relaxed_pin.version,
                    "config_hash": relaxed_pin.config_hash,
                    "note": pub2.active_snapshot.note,
                    "purpose": "stage_unsafe_pending",
                }
            )

            extreme_request, extreme_sheets = build_extreme_ood_order(
                template_request, seed_sheets, run_tag=f"pending-{run_tag}"
            )
            unsafe_pending = coord.plan_roster(
                extreme_request,
                extreme_sheets,
                pin=relaxed_pin,
                idempotency_key=f"unsafe-pending-key-{run_tag}",
            )

            rb = _rollback_with_retry(vault, target_version=1, note=f"fault-restore-strict-{run_tag}")
            strict_pin = PolicyPin.from_snapshot(rb.active_snapshot)
            policy_events.append(
                {
                    "action": "rollback",
                    "version": strict_pin.version,
                    "config_hash": strict_pin.config_hash,
                    "note": rb.active_snapshot.note,
                    "target_version": 1,
                    "purpose": "restore_strict_for_adjudication",
                }
            )

            safe_request = dict(template_request)
            safe_request["request_id"] = f"fault-safe-pending-{run_tag}"
            safe_pending = coord.plan_roster(
                safe_request,
                seed_sheets,
                pin=strict_pin,
                idempotency_key=f"safe-pending-key-{run_tag}",
            )

            decisions = coord.adjudicate(
                [unsafe_pending.roster_id, safe_pending.roster_id], pin=strict_pin
            )
            decision_by_id = {d.roster_id: d for d in decisions}
            unsafe_decision = decision_by_id[unsafe_pending.roster_id]
            safe_decision = decision_by_id[safe_pending.roster_id]

            release_report = coord.release_dispatchable(
                [unsafe_pending.roster_id, safe_pending.roster_id], pin=strict_pin
            )

            withheld_raised = False
            try:
                coord.release_roster(unsafe_pending.roster_id, pin=strict_pin)
            except Exception as exc:  # noqa: BLE001
                withheld_raised = type(exc).__name__ == "RosterWithheldError"

            safe_receipt_again = coord.release_roster(safe_pending.roster_id, pin=strict_pin)

            unsafe_ledger = [
                e for e in ledger.list_entries() if e["request_id"] == extreme_request["request_id"]
            ]
            safe_ledger = [
                e for e in ledger.list_entries() if e["request_id"] == safe_request["request_id"]
            ]

            ood_reasons = [
                check.get("reason_code")
                for failed in unsafe_decision.failed_sheets
                for check in failed.get("checks", [])
            ]
            invariants["unsafe_pending_withheld"] = (
                unsafe_decision.decision == "withhold"
                and any(reason in {"OOD_TELEMETRY_ZNORM", "OOD_FREE_ENERGY_BREACH"} for reason in ood_reasons)
            )
            invariants["safe_pending_dispatchable"] = safe_decision.decision == "dispatchable"
            invariants["withheld_roster_not_ledgered"] = len(unsafe_ledger) == 0
            invariants["withheld_release_raises"] = withheld_raised
            invariants["safe_pending_released_once"] = (
                release_report["released"] == 1
                and release_report["withheld"] == 1
                and len(safe_ledger) == 1
                and safe_receipt_again.idempotent_replay
                and safe_receipt_again.ledger_entry_hash == safe_ledger[0]["entry_hash"]
            )

            recon_final = coord.reconcile()
            invariants["reconcile_coherent_final"] = recon_final.coherent
            invariants["chain_intact_final"] = recon_final.chain_intact

            phase3 = {
                "relaxed_policy_version": relaxed_pin.version,
                "strict_policy_version": strict_pin.version,
                "unsafe_roster_id": unsafe_pending.roster_id,
                "safe_roster_id": safe_pending.roster_id,
                "adjudications": [d.to_dict() for d in decisions],
                "release_report": release_report,
                "withheld_release_raised": withheld_raised,
                "unsafe_ledger_entries": len(unsafe_ledger),
                "safe_ledger_entries": len(safe_ledger),
                "safe_repeat_replayed": safe_receipt_again.idempotent_replay,
                "reconciliation": recon_final.to_dict(),
            }
        else:
            recon_final = coord.reconcile()
            invariants["reconcile_coherent_final"] = recon_final.coherent
            invariants["chain_intact_final"] = recon_final.chain_intact

        chain_report = ledger.verify_chain().to_dict()
        recon = coord.reconcile().to_dict()
        ok = all(bool(value) for value in invariants.values())
        return {
            "scenario": "fault_replay_concurrency_rollback_adjudication",
            "ok": ok,
            "passed": ok,
            "success": ok,
            "invariants": invariants,
            "phase1_same_key_retry": phase1,
            "phase2_policy_churn_concurrent_dispatch": phase2,
            "phase3_pending_adjudication": phase3,
            "chain_verification": chain_report,
            "reconciliation": recon,
            "db_path": str(db_path),
            "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
    finally:
        if own_tmp is not None:
            own_tmp.cleanup()
