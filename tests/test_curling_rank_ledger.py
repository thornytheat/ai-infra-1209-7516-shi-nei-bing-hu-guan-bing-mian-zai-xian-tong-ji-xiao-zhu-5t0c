from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from curling_sheet_rank.curling_rank_ledger import CurlingRankLedger, LedgerError
from curling_sheet_rank.rink_wal_store import RinkWalStore


class TestCurlingRankLedger(unittest.TestCase):
    def test_hash_chain_links_sequentially_and_verifies_clean(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "ledger.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-1")

            e1 = ledger.record_ranking("REQ-1", "cfg-1", [{"sheet_id": "S1"}], [])
            e2 = ledger.record_ranking("REQ-2", "cfg-1", [{"sheet_id": "S2"}], [{"sheet_id": "S3"}])
            self.assertEqual(e1["prev_hash"], "0" * 64)
            self.assertEqual(e2["prev_hash"], e1["entry_hash"])

            report = ledger.verify_chain()
            self.assertTrue(report.intact)
            self.assertEqual(report.total_entries, 2)
            self.assertIsNone(report.broken_seq)

    def test_detects_tampered_payload_and_broken_prev_hash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "ledger_tamper.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-1")
            ledger.record_ranking("REQ-1", "cfg-1", [{"sheet_id": "S1"}], [])
            ledger.record_ranking("REQ-2", "cfg-1", [{"sheet_id": "S2"}], [])

            entries = ledger.list_entries()
            tampered_payload = [dict(entries[0]), dict(entries[1])]
            tampered_payload[0]["slate"] = [{"sheet_id": "HACKED"}]
            rep1 = ledger.verify_chain(tampered_payload)
            self.assertFalse(rep1.intact)
            self.assertEqual(rep1.broken_seq, 1)

            broken_link = [dict(entries[0]), dict(entries[1])]
            broken_link[1]["prev_hash"] = "f" * 64
            rep2 = ledger.verify_chain(broken_link)
            self.assertFalse(rep2.intact)
            self.assertEqual(rep2.broken_seq, 2)

    def test_atomic_json_export_fsync_replaces_target_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            store = RinkWalStore(tmp_dir / "ledger_export.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-exp")
            ledger.record_ranking("REQ-A", "cfg-exp", [{"sheet_id": "NORTH-S1"}], [])

            export_file = tmp_dir / "exports" / "slate_ledger.json"
            export_file.parent.mkdir(parents=True, exist_ok=True)
            export_file.write_text("stale-incomplete-content", encoding="utf-8")

            receipt = ledger.export_atomic_json(export_file)
            self.assertTrue(receipt.fsync_applied)
            self.assertTrue(receipt.chain_intact)
            self.assertEqual(receipt.entry_count, 1)

            loaded = json.loads(export_file.read_text(encoding="utf-8"))
            self.assertEqual(loaded["active_config_hash"], "cfg-exp")
            self.assertEqual(len(loaded["entries"]), 1)
            leftover_temps = [p for p in export_file.parent.iterdir() if ".tmp." in p.name]
            self.assertEqual(leftover_temps, [])

    def test_summary_cache_hit_and_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "ledger_cache.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-x")
            ledger.record_ranking("REQ-1", "cfg-x", [{"sheet_id": "S1"}, {"sheet_id": "S2"}], [{"sheet_id": "S3"}])

            s1 = ledger.get_summary("cfg-x")
            s2 = ledger.get_summary("cfg-x")
            self.assertFalse(s1.cache_hit)
            self.assertTrue(s2.cache_hit)
            self.assertEqual(s1.total_kept_sheets, 2)
            self.assertEqual(s1.total_excluded_sheets, 1)

            cleared = ledger.invalidate_cache("cfg-y")
            self.assertEqual(cleared, 1)
            s3 = ledger.get_summary()
            self.assertFalse(s3.cache_hit)
            self.assertEqual(s3.config_hash, "cfg-y")

    def test_empty_ledger_verification_and_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "ledger_empty.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-0")
            rep = ledger.verify_chain()
            self.assertTrue(rep.intact)
            self.assertEqual(rep.total_entries, 0)
            summary = ledger.get_summary()
            self.assertEqual(summary.latest_entry_hash, "0" * 64)

    def test_export_raises_ledger_error_when_parent_blocked_by_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "file_blocker"
            blocker.write_text("x", encoding="utf-8")
            store = RinkWalStore(Path(tmp) / "ledger_blk.sqlite")
            ledger = CurlingRankLedger(store=store, active_config_hash="cfg-blk")
            with self.assertRaises(LedgerError):
                ledger.export_atomic_json(blocker / "out.json")


if __name__ == "__main__":
    unittest.main()
