from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from curling_sheet_rank.cli import dispatch_cli
from curling_sheet_rank.pipeline import CurlingSheetOrchestrator
from curling_sheet_rank.server import create_server


class TestEndToEnd(unittest.TestCase):
    def test_demo_pipeline_excludes_scrape_conflicts_and_scatters_curl_buckets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orch = CurlingSheetOrchestrator(db_path=Path(tmp) / "demo.sqlite")
            res = orch.run_demo()
            slate = res["slate"]
            self.assertEqual(len(slate), 6)
            self.assertTrue(res["diagnostics"]["quotas_conserved"])
            self.assertEqual(res["diagnostics"]["window_violations"], 0)

            excluded_reasons = {item["sheet_id"]: item["reason_code"] for item in res["excluded"]}
            # NORTH-S3 touches at 14:00+08:00 ([12:00, 14:00) vs [14:00, 16:00)) so it is NOT conflicted
            self.assertNotIn("NORTH-S3", excluded_reasons)
            self.assertEqual(excluded_reasons["SOUTH-S7"], "SCRAPE_WINDOW_CONFLICT")
            self.assertEqual(excluded_reasons["PRACTICE-S9"], "SHEET_TOO_SHORT")

            # Verify ledger hash chain stays intact after ranking
            self.assertTrue(orch.ledger.verify_chain().intact)

    def test_degraded_demo_isolates_dirty_requests_ood_fault_and_window_overlaps(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orch = CurlingSheetOrchestrator(db_path=Path(tmp) / "degraded.sqlite")
            report = orch.run_degraded_demo()
            self.assertEqual(len(report["processed_requests"]), 2)
            self.assertEqual(len(report["rejected_requests"]), 2)

            first_proc = report["processed_requests"][0]
            excluded_map = {item["sheet_id"]: item for item in first_proc["excluded"]}
            self.assertIn("SOUTH-S7-FAULT", excluded_map)
            self.assertEqual(excluded_map["SOUTH-S7-FAULT"]["stage"], "safety_ranker")
            self.assertIn("CORRUPT-NAN", excluded_map)
            self.assertEqual(excluded_map["CORRUPT-NAN"]["stage"], "prep")
            self.assertEqual(len(first_proc["diagnostics"]["window_overlaps"]), 1)
            self.assertTrue(report["ledger_verification"]["intact"])

    def test_policy_publish_updates_config_hash_and_invalidates_pipeline_caches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            orch = CurlingSheetOrchestrator(db_path=Path(tmp) / "policy_e2e.sqlite")
            first = orch.run_demo()
            second = orch.run_demo()
            self.assertTrue(second["diagnostics"]["ranker_cache_hit"])
            self.assertTrue(second["diagnostics"]["reranker_cache_hit"])

            active = orch.vault.get_active_policy()
            assert active is not None
            new_payload = dict(active.payload)
            new_payload["scrape_buffer_seconds"] = 1800
            new_payload["temperature"] = 1.5
            receipt = orch.vault.publish_policy(expected_version=active.version, new_payload=new_payload, note="e2e_v2")
            self.assertNotEqual(receipt.active_snapshot.config_hash, first["config_hash"])

            third = orch.run_demo()
            self.assertEqual(third["config_hash"], receipt.active_snapshot.config_hash)
            self.assertFalse(third["diagnostics"]["ranker_cache_hit"])
            self.assertFalse(third["diagnostics"]["reranker_cache_hit"])

    def test_cli_subcommands_demo_degraded_rerank_policy_eval(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli.sqlite")
            c_demo, out_demo = dispatch_cli(["--db-path", db, "demo"])
            self.assertEqual(c_demo, 0)
            self.assertEqual(len(out_demo["slate"]), 6)

            c_deg, out_deg = dispatch_cli(["--db-path", db, "degraded"])
            self.assertEqual(c_deg, 0)
            self.assertEqual(len(out_deg["rejected_requests"]), 2)

            c_rerank, out_rerank = dispatch_cli(["--db-path", db, "rerank", "--slots", "4"])
            self.assertEqual(c_rerank, 0)
            self.assertEqual(len(out_rerank["slate"]), 4)

            c_pol, out_pol = dispatch_cli(["--db-path", db, "policy", "get"])
            self.assertEqual(c_pol, 0)
            self.assertEqual(out_pol["active_policy"]["version"], 1)

            c_eval, out_eval = dispatch_cli(["--db-path", db, "eval"])
            self.assertEqual(c_eval, 0)
            self.assertEqual(out_eval["buckets"]["EMPTY_RELEVANT_SET"], 1)

    def test_http_server_routes_rerank_policy_export_and_400_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            srv = create_server(
                host="127.0.0.1",
                port=0,
                db_path=tmp_dir / "http.sqlite",
                export_dir=tmp_dir / "exports",
            )
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                with urllib.request.urlopen(f"{base}/healthz", timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["status"], "ok")

                with urllib.request.urlopen(f"{base}/routes", timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    routes = json.loads(resp.read().decode("utf-8"))
                    self.assertGreaterEqual(len(routes["routes"]), 10)

                seed = json.loads(
                    (Path(__file__).resolve().parents[1] / "configs" / "ice_sheets_seed.json").read_text(encoding="utf-8")
                )
                req_obj = urllib.request.Request(
                    f"{base}/api/v1/rerank",
                    data=json.dumps({"request": seed["default_request"], "sheets": seed["sheets"]}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req_obj, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    rerank_body = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(len(rerank_body["slate"]), 6)

                exp_req = urllib.request.Request(
                    f"{base}/api/v1/ledger/export",
                    data=json.dumps({"filename": "audit.json"}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(exp_req, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    exp_body = json.loads(resp.read().decode("utf-8"))
                    self.assertTrue(exp_body["chain_intact"])

                # Invalid payload must return HTTP 400
                bad_req = urllib.request.Request(
                    f"{base}/api/v1/rerank",
                    data=json.dumps({"request": {"request_id": ""}, "sheets": []}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as http_err:
                    urllib.request.urlopen(bad_req, timeout=3)
                self.assertEqual(http_err.exception.code, 400)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_end_to_end_blocked_db_fallback_still_ranks_and_persists(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker_file"
            blocker.write_text("blocks-subdir", encoding="utf-8")
            orch = CurlingSheetOrchestrator(db_path=blocker / "nested.sqlite")
            res = orch.run_demo()
            self.assertTrue(res["diagnostics"]["degraded_storage"])
            self.assertEqual(len(res["slate"]), 6)
            self.assertTrue(orch.ledger.verify_chain().intact)


if __name__ == "__main__":
    unittest.main()
