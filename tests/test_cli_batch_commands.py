"""CLI coverage for the new run / bench / fuzz / fault-replay subcommands."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from curling_sheet_rank.cli import dispatch_cli


class TestBatchCliCommands(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db = str(self.tmp / "cli_batch.sqlite")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_run_chunked_with_empty_slots_and_equivalence(self) -> None:
        output = self.tmp / "results.jsonl"
        code, payload = dispatch_cli(
            [
                "--db-path", self.db,
                "run",
                "--chunk-size", "3",
                "--shuffle",
                "--empty-slots", "4",
                "--seed", "7",
                "--output", str(output),
                "--check-equivalence",
                "--commit-batch-size", "4",
            ]
        )
        self.assertEqual(code, 0, msg=payload)
        self.assertEqual(payload["total_orders"], 1)
        self.assertEqual(payload["processed_orders"], 1)
        self.assertEqual(payload["failed_orders"], 0)
        self.assertGreaterEqual(payload["total_chunks"], 1)
        self.assertGreaterEqual(payload["empty_slots"], 4)
        self.assertEqual(payload["ledger_entries_written"], 1)
        self.assertTrue(payload["ledger_intact"])
        self.assertTrue(payload["chain_verified"])
        self.assertTrue(payload["equivalence_passed"])
        self.assertTrue(output.exists())
        lines = output.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(lines), 1)
        record = json_loads(lines[0])
        self.assertIn("result", record)
        self.assertEqual(len(record["result"]["slate"]), 6)

    def test_run_default_seed_input(self) -> None:
        code, payload = dispatch_cli(["--db-path", self.db, "run"])
        self.assertEqual(code, 0, msg=payload)
        self.assertEqual(payload["processed_orders"], 1)
        self.assertEqual(len(payload["order_summaries"][0]["slate_ids"]), 6)

    def test_bench_small_meets_targets_and_reports_metrics(self) -> None:
        code, payload = dispatch_cli(
            ["--db-path", self.db, "bench", "--orders", "64", "--commit-batch-size", "16"]
        )
        self.assertEqual(code, 0, msg=payload)
        self.assertEqual(payload["orders"], 64)
        self.assertGreater(payload["speedup_ratio"], 1.0)
        self.assertTrue(payload["target_speedup_at_least_10_percent"])
        self.assertTrue(payload["target_lower_peak_memory"])
        self.assertTrue(payload["equivalence_passed"])
        self.assertIsNotNone(payload["baseline_peak_memory_bytes"])
        self.assertIsNotNone(payload["replay_peak_memory_bytes"])

    def test_fuzz_cli_passes(self) -> None:
        code, payload = dispatch_cli(
            ["--db-path", self.db, "fuzz", "--rounds", "8", "--seed-base", "123"]
        )
        self.assertEqual(code, 0, msg=payload)
        self.assertTrue(payload["passed"], msg=payload.get("mismatches"))
        self.assertGreaterEqual(payload["orders_checked"], 8)

    def test_fault_replay_cli_ok(self) -> None:
        code, payload = dispatch_cli(
            [
                "--db-path", str(self.tmp / "fault_cli.sqlite"),
                "fault-replay",
                "--threads", "6",
                "--concurrent-orders", "4",
            ]
        )
        self.assertEqual(code, 0, msg=str(payload)[:2000])
        self.assertTrue(payload["ok"], msg=json_dumps(payload.get("invariants")))
        self.assertTrue(payload["chain_verification"]["intact"])
        self.assertTrue(payload["reconciliation"]["coherent"])

    def test_fault_replay_can_skip_phases(self) -> None:
        code, payload = dispatch_cli(
            [
                "--db-path", str(self.tmp / "fault_skip.sqlite"),
                "fault-replay",
                "--threads", "4",
                "--no-churn",
                "--no-pending",
            ]
        )
        self.assertEqual(code, 0, msg=payload)
        self.assertTrue(payload["ok"])


def json_loads(text: str):
    import json

    return json.loads(text)


def json_dumps(value) -> str:
    import json

    return json.dumps(value, ensure_ascii=False)


if __name__ == "__main__":
    unittest.main()
