"""Tests for chunked batch replay equivalence, version-coherent dispatch, exactly-once
concurrent retries, pending-roster adjudication/rollback, batched ledger chains, and
the thousand-order performance/memory target."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.request

from curling_sheet_rank.batch_dispatch import (
    BatchDispatchCoordinator,
    ChunkAssembler,
    ChunkReplayEngine,
    PolicyPin,
    RosterWithheldError,
    benchmark_throughput,
    build_chunked_stream,
    build_order_chunks,
    compare_order_results,
    run_equivalence_fuzz,
    run_fault_replay,
)
from curling_sheet_rank.batch_dispatch.faults import build_extreme_ood_order
from curling_sheet_rank.curling_rank_ledger import CurlingRankLedger
from curling_sheet_rank.pipeline import CurlingSheetOrchestrator
from curling_sheet_rank.rink_wal_store import RinkWalStore

SEED_PATH = Path(__file__).resolve().parents[1] / "configs" / "ice_sheets_seed.json"
SEED = json.loads(SEED_PATH.read_text(encoding="utf-8"))
TEMPLATE_REQUEST = dict(SEED["default_request"])
SEED_SHEETS = list(SEED["sheets"])


def make_orch(tmp: str, name: str = "batch.sqlite") -> CurlingSheetOrchestrator:
    return CurlingSheetOrchestrator(db_path=Path(tmp) / name)


class TestChunkEquivalence(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.orch = make_orch(self.tmp, "equiv.sqlite")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _assert_layout_matches_single(self, order: dict, chunks) -> None:
        engine = ChunkReplayEngine(self.orch, cache_enabled=True)
        report = engine.replay_chunks(chunks, persist=False, keep_results=True)
        self.assertEqual(report.failed_orders, 0, msg=str(report.failures))
        retained = report.results
        request = order["request"]
        reference = self.orch.rank_sheets(request, order["sheets"], persist_ledger=False)
        actual = retained[request["request_id"]]
        eq = compare_order_results(request["request_id"], actual, reference)
        self.assertTrue(
            eq.matched,
            msg=f"layout mismatch: {eq.mismatches[:3]}",
        )
        self.assertEqual(eq.max_score_diff, 0.0)
        # Explicit slate triple equality against the documented single-run entry.
        exp_triples = [(s["position"], s["sheet_id"], s["final_score"]) for s in reference["slate"]]
        act_triples = [(s["position"], s["sheet_id"], s["final_score"]) for s in actual["slate"]]
        self.assertEqual(act_triples, exp_triples)

    def test_many_shuffled_chunk_layouts_with_empty_slots_match_single_run(self) -> None:
        for chunk_size in (1, 2, 3, 5, 100):
            for shuffle in (True, False):
                for empty in (0, 4):
                    with self.subTest(chunk_size=chunk_size, shuffle=shuffle, empty=empty):
                        req = dict(TEMPLATE_REQUEST)
                        req["request_id"] = f"equiv-c{chunk_size}-s{int(shuffle)}-e{empty}"
                        order = {"request": req, "sheets": SEED_SHEETS}
                        chunks = build_chunked_stream(
                            [order],
                            chunk_size=chunk_size,
                            shuffle_chunks=shuffle,
                            empty_slots=empty,
                            empty_per_chunk=1 if chunk_size <= 3 else 0,
                            seed=1000 + chunk_size * 7 + empty,
                        )
                        self._assert_layout_matches_single(order, chunks)

    def test_assembler_regroups_shuffled_slots_and_isolates_empty_slots(self) -> None:
        order = {"request": dict(TEMPLATE_REQUEST, request_id="assemble-me"), "sheets": SEED_SHEETS[:6]}
        chunks = build_order_chunks(
            order,
            chunk_size=2,
            shuffle_chunk_order=True,
            empty_slots=3,
            seed=5,
        )
        assembler = ChunkAssembler()
        for chunk in reversed(chunks):  # feed in reverse chunk order on purpose
            assembler.add_chunk(chunk)
        assembled = assembler.assemble()
        self.assertEqual(set(assembled), {"assemble-me"})
        ao = assembled["assemble-me"]
        # Original candidate order restored via index tags despite shuffled arrival.
        self.assertEqual([s["sheet_id"] for s in ao.sheets], [s["sheet_id"] for s in SEED_SHEETS[:6]])
        self.assertEqual(assembler.empty_slots, 3)
        self.assertTrue(all(slot.is_empty for chunk in chunks for slot in chunk.slots if slot.order_id is None))

    def test_hand_built_unindexed_shuffled_chunks_keep_slate_scores_and_ranks(self) -> None:
        # Truly arbitrary chunk cut: sheets split and chunks presented out of order with
        # padding slots, no index tags. The final slate (scores/ranks) must still match.
        from curling_sheet_rank.batch_dispatch.contracts import ChunkSlot, ReplayChunk

        sheets = SEED_SHEETS
        groups = [sheets[0:4], sheets[4:8], sheets[8:10]]
        chunks = []
        for i, group in enumerate(groups):
            slots = [ChunkSlot(order_id="hand-chunk", sheets=list(group))]
            if i == 1:
                slots.insert(0, ChunkSlot(order_id="hand-chunk", request=dict(TEMPLATE_REQUEST, request_id="hand-chunk")))
            slots.append(ChunkSlot(order_id=None))
            chunks.append(ReplayChunk(chunk_id=f"hand-{i}", slots=slots))
        # Shuffle chunk presentation order.
        chunks = [chunks[2], chunks[0], chunks[1]]
        engine = ChunkReplayEngine(self.orch)
        report = engine.replay_chunks(chunks, persist=False, keep_results=True)
        self.assertEqual(report.processed_orders, 1)
        actual = report.results["hand-chunk"]
        reference = self.orch.rank_sheets(
            dict(TEMPLATE_REQUEST, request_id="hand-chunk"), sheets, persist_ledger=False
        )
        self.assertEqual(
            [(s["position"], s["sheet_id"], s["final_score"]) for s in actual["slate"]],
            [(s["position"], s["sheet_id"], s["final_score"]) for s in reference["slate"]],
        )

    def test_run_equivalence_fuzz_small(self) -> None:
        report = run_equivalence_fuzz(rounds=12, seed_base=4242, db_path=Path(self.tmp) / "fuzz.sqlite")
        self.assertTrue(report.passed, msg=json.dumps(report.mismatches[:2], ensure_ascii=False))
        self.assertGreaterEqual(report.orders_checked, 12)


class TestIdempotentConcurrentDispatch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.orch = make_orch(self.tmp, "idem.sqlite")
        self.coord = BatchDispatchCoordinator(self.orch)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_concurrent_same_key_retries_commit_exactly_once(self) -> None:
        req = dict(TEMPLATE_REQUEST)
        req["request_id"] = "concurrent-same-key-order"
        key = "shared-retry-key-001"
        n = 24
        barrier = threading.Barrier(n)
        receipts: list = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def worker() -> None:
            barrier.wait()
            try:
                receipt = self.coord.dispatch(req, SEED_SHEETS, idempotency_key=key)
                with lock:
                    receipts.append(receipt)
            except BaseException as exc:  # noqa: BLE001
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        self.assertFalse(errors, msg=[repr(e) for e in errors])
        self.assertEqual(len(receipts), n)
        ledger_rows = [e for e in self.orch.ledger.list_entries() if e["request_id"] == req["request_id"]]
        self.assertEqual(len(ledger_rows), 1)
        hashes = {r.ledger_entry_hash for r in receipts}
        self.assertEqual(len(hashes), 1)
        self.assertEqual(hashes.pop(), ledger_rows[0]["entry_hash"])
        self.assertEqual(sum(1 for r in receipts if not r.idempotent_replay), 1)
        self.assertEqual(sum(1 for r in receipts if r.idempotent_replay), n - 1)

        # A later sequential retry is served from the stored receipt.
        late = self.coord.dispatch(req, SEED_SHEETS, idempotency_key=key)
        self.assertTrue(late.idempotent_replay)
        self.assertEqual(late.ledger_entry_hash, ledger_rows[0]["entry_hash"])
        self.assertEqual(
            len([e for e in self.orch.ledger.list_entries() if e["request_id"] == req["request_id"]]),
            1,
        )

    def test_same_key_across_two_coordinators_still_one_ledger_effect(self) -> None:
        req = dict(TEMPLATE_REQUEST)
        req["request_id"] = "cross-coordinator-key"
        key = "cross-coord-key"
        coord2 = BatchDispatchCoordinator(make_orch(self.tmp, "idem.sqlite"))
        n_per = 8
        barrier = threading.Barrier(2 * n_per)
        receipts: list = []
        lock = threading.Lock()

        def worker(coord: BatchDispatchCoordinator) -> None:
            barrier.wait()
            receipt = coord.dispatch(req, SEED_SHEETS, idempotency_key=key)
            with lock:
                receipts.append(receipt)

        threads = [threading.Thread(target=worker, args=(self.coord,)) for _ in range(n_per)]
        threads += [threading.Thread(target=worker, args=(coord2,)) for _ in range(n_per)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        self.assertEqual(len(receipts), 2 * n_per)
        rows = [e for e in self.orch.ledger.list_entries() if e["request_id"] == req["request_id"]]
        self.assertEqual(len(rows), 1)
        self.assertEqual(len({r.ledger_entry_hash for r in receipts}), 1)

    def test_distinct_keys_commit_distinct_entries(self) -> None:
        for i in range(5):
            req = dict(TEMPLATE_REQUEST, request_id=f"distinct-{i}")
            receipt = self.coord.dispatch(req, SEED_SHEETS, idempotency_key=f"key-{i}")
            self.assertFalse(receipt.idempotent_replay)
            self.assertIsNotNone(receipt.ledger_entry_hash)
        self.assertEqual(self.orch.ledger.verify_chain().total_entries, 5)
        self.assertTrue(self.orch.ledger.verify_chain().intact)


class TestVersionCoherenceAndReconcile(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.orch = make_orch(self.tmp, "coherent.sqlite")
        self.coord = BatchDispatchCoordinator(self.orch)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_receipt_roster_and_ledger_share_one_pin(self) -> None:
        req = dict(TEMPLATE_REQUEST, request_id="coherence-one")
        receipt = self.coord.dispatch(req, SEED_SHEETS, idempotency_key="coh-key")
        snap = self.orch.vault.get_active_policy()
        assert snap is not None
        self.assertEqual(receipt.policy_version, snap.version)
        self.assertEqual(receipt.config_hash, snap.config_hash)
        self.assertEqual(receipt.result["policy_version"], snap.version)
        self.assertEqual(receipt.result["config_hash"], snap.config_hash)

        entries = self.orch.ledger.list_entries()
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["config_hash"], snap.config_hash)
        self.assertEqual(entry["diagnostics"]["policy_version"], snap.version)
        self.assertEqual(entry["entry_hash"], receipt.ledger_entry_hash)

        report = self.coord.reconcile()
        self.assertTrue(report.coherent, msg=report.mismatches)
        self.assertTrue(report.chain_intact)

    def test_fault_replay_scenario_all_invariants_hold(self) -> None:
        report = run_fault_replay(
            db_path=Path(self.tmp) / "fault.sqlite",
            retry_threads=8,
            concurrent_orders=6,
        )
        self.assertTrue(report["ok"], msg=json.dumps(report["invariants"], indent=1))
        self.assertTrue(report["chain_verification"]["intact"])
        self.assertTrue(report["reconciliation"]["coherent"])


class TestPendingRosterAdjudication(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.orch = make_orch(self.tmp, "pending.sqlite")
        self.coord = BatchDispatchCoordinator(self.orch)
        self.vault = self.orch.vault

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _relax_policy(self) -> PolicyPin:
        active = self.vault.get_active_policy()
        assert active is not None
        relaxed = dict(active.payload)
        relaxed["ood_znorm_threshold"] = 100000.0
        relaxed["ood_energy_threshold"] = 1.0e9
        receipt = self.vault.publish_policy(
            expected_version=active.version,
            new_payload=relaxed,
            note="relaxed-for-unsafe-pending",
        )
        return PolicyPin.from_snapshot(receipt.active_snapshot)

    def _restore_strict(self) -> PolicyPin:
        active = self.vault.get_active_policy()
        assert active is not None
        receipt = self.vault.rollback_policy(
            expected_version=active.version,
            target_version=1,
            note="restore-strict-adjudication",
        )
        return PolicyPin.from_snapshot(receipt.active_snapshot)

    def test_rollback_adjudicates_pending_rosters_and_releases_only_safe(self) -> None:
        relaxed_pin = self._relax_policy()
        extreme_req, extreme_sheets = build_extreme_ood_order(
            TEMPLATE_REQUEST, SEED_SHEETS, run_tag="pending-test"
        )
        unsafe = self.coord.plan_roster(
            extreme_req,
            extreme_sheets,
            pin=relaxed_pin,
            idempotency_key="unsafe-pending-key",
        )
        # The extreme sheet must actually be rostered under the relaxed gates.
        self.assertIn(
            next(s["sheet_id"] for s in extreme_sheets if s["sheet_id"].startswith("EXTREME-OOD")),
            unsafe.roster_sheet_ids(),
        )

        strict_pin = self._restore_strict()
        safe_req = dict(TEMPLATE_REQUEST, request_id="safe-pending-after-rollback")
        safe = self.coord.plan_roster(
            safe_req,
            SEED_SHEETS,
            pin=strict_pin,
            idempotency_key="safe-pending-key",
        )

        decisions = self.coord.adjudicate([unsafe.roster_id, safe.roster_id], pin=strict_pin)
        by_id = {d.roster_id: d for d in decisions}
        unsafe_decision = by_id[unsafe.roster_id]
        safe_decision = by_id[safe.roster_id]

        self.assertEqual(unsafe_decision.decision, "withhold")
        reason_codes = {
            check["reason_code"]
            for failed in unsafe_decision.failed_sheets
            for check in failed["checks"]
        }
        self.assertTrue(
            reason_codes & {"OOD_TELEMETRY_ZNORM", "OOD_FREE_ENERGY_BREACH"},
            msg=reason_codes,
        )
        self.assertEqual(safe_decision.decision, "dispatchable")

        release = self.coord.release_dispatchable(
            [unsafe.roster_id, safe.roster_id], pin=strict_pin
        )
        self.assertEqual(release["released"], 1)
        self.assertEqual(release["withheld"], 1)
        self.assertTrue(release["chain_intact"])

        # Withheld roster can never be released directly.
        with self.assertRaises(RosterWithheldError):
            self.coord.release_roster(unsafe.roster_id, pin=strict_pin)

        # The safe roster is committed exactly once; repeating release is a replay.
        safe_rows = [e for e in self.orch.ledger.list_entries() if e["request_id"] == safe_req["request_id"]]
        self.assertEqual(len(safe_rows), 1)
        repeat = self.coord.release_roster(safe.roster_id, pin=strict_pin)
        self.assertTrue(repeat.idempotent_replay)
        self.assertEqual(repeat.ledger_entry_hash, safe_rows[0]["entry_hash"])
        self.assertEqual(
            len([e for e in self.orch.ledger.list_entries() if e["request_id"] == safe_req["request_id"]]),
            1,
        )

        # The unsafe roster never reached the ledger.
        unsafe_rows = [
            e for e in self.orch.ledger.list_entries() if e["request_id"] == extreme_req["request_id"]
        ]
        self.assertEqual(unsafe_rows, [])

        report = self.coord.reconcile()
        self.assertTrue(report.coherent, msg=report.mismatches)
        self.assertTrue(self.orch.ledger.verify_chain().intact)

        # Pending registry lifecycle states are persisted.
        self.assertEqual(self.coord.get_pending_roster(safe.roster_id).status, "committed")
        self.assertEqual(self.coord.get_pending_roster(unsafe.roster_id).status, "withhold")

    def test_plan_roster_is_idempotent_for_same_key(self) -> None:
        req = dict(TEMPLATE_REQUEST, request_id="plan-once")
        first = self.coord.plan_roster(req, SEED_SHEETS, idempotency_key="plan-key")
        second = self.coord.plan_roster(req, SEED_SHEETS, idempotency_key="plan-key")
        self.assertEqual(first.roster_id, second.roster_id)
        self.assertEqual(len(self.coord.list_pending_rosters(status=None)), 1)


class TestBatchLedgerChain(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.store = RinkWalStore(Path(self.tmp) / "chain.sqlite")
        self.ledger = CurlingRankLedger(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_batch_append_chain_is_contiguous_and_mixes_with_single_append(self) -> None:
        records = [
            {
                "request_id": f"batch-{i}",
                "config_hash": "hash-batch",
                "slate": [{"position": 1, "sheet_id": f"S{i}", "final_score": 1.0}],
                "excluded": [],
                "diagnostics": {"policy_version": 1},
            }
            for i in range(40)
        ]
        appended = self.store.append_ledger_entries_batch(records)
        self.assertEqual(len(appended), 40)
        self.assertEqual([e["seq"] for e in appended], list(range(1, 41)))

        # Streaming and full verification both accept the batch chain.
        self.assertTrue(self.ledger.verify_chain().intact)
        streaming = self.ledger.verify_chain_streaming()
        self.assertTrue(streaming.intact)
        self.assertEqual(streaming.total_entries, 40)

        # A normal single append after a batch flush keeps the chain valid.
        single = self.ledger.record_ranking(
            request_id="single-after-batch",
            config_hash="hash-single",
            slate=[],
            excluded=[],
            diagnostics={"policy_version": 2},
        )
        self.assertEqual(single["seq"], 41)
        report = self.ledger.verify_chain_streaming()
        self.assertTrue(report.intact)
        self.assertEqual(report.total_entries, 41)


class TestBenchmarkTargets(unittest.TestCase):
    def test_thousand_order_replay_is_faster_and_uses_less_peak_memory(self) -> None:
        report = benchmark_throughput(n=1000, commit_batch_size=64, check_equivalence=True)
        self.assertTrue(report.equivalence_passed)
        self.assertGreaterEqual(report.speedup_ratio, 1.10, msg=report.to_dict())
        self.assertTrue(report.target_lower_memory, msg=report.to_dict())
        self.assertTrue(report.targets_met, msg=report.to_dict())


class TestHttpBatchSurface(unittest.TestCase):
    def test_http_dispatch_replay_and_reconcile(self) -> None:
        from curling_sheet_rank.server import create_server

        with tempfile.TemporaryDirectory() as tmp:
            srv = create_server(
                host="127.0.0.1",
                port=0,
                db_path=Path(tmp) / "http_batch.sqlite",
                export_dir=Path(tmp) / "exports",
            )
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                payload = json.dumps(
                    {"request": TEMPLATE_REQUEST, "sheets": SEED_SHEETS, "idempotency_key": "http-batch-key"}
                ).encode()
                req = urllib.request.Request(
                    f"{base}/api/v1/dispatch", data=payload, headers={"Content-Type": "application/json"}, method="POST"
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["ledger_seq"], 1)
                self.assertEqual(len(body["slate"]), 6)

                replay_payload = json.dumps(
                    {
                        "orders": [
                            {"request": dict(TEMPLATE_REQUEST, request_id="http-replay-1"), "sheets": SEED_SHEETS},
                        ],
                    }
                ).encode()
                req = urllib.request.Request(
                    f"{base}/api/v1/replay",
                    data=replay_payload,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    replay = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(replay["processed_orders"], 1)
                self.assertEqual(replay["ledger_entries_written"], 1)

                with urllib.request.urlopen(f"{base}/api/v1/dispatch/reconcile", timeout=10) as resp:
                    reconcile = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(reconcile["coherent"], msg=reconcile["mismatches"])
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
