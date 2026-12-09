from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from curling_sheet_rank.curling_rank_ledger import CurlingRankLedger
from curling_sheet_rank.rink_policy_vault import PolicySpecError, RinkPolicyVault
from curling_sheet_rank.rink_wal_store import (
    PolicyTargetMissingError,
    PolicyVersionConflictError,
    RinkWalStore,
)
from curling_sheet_rank.scrape_maint_rerank import (
    RerankCandidate,
    RerankPolicyConfig,
    ScrapeMaintenanceReranker,
)
from curling_sheet_rank.sheet_safety_ranker import (
    CandidateScorePacket,
    RankerPolicyConfig,
    SheetSafetyRanker,
)


BASE_POLICY = {
    "policy_id": "rink-test",
    "temperature": 1.25,
    "ood_energy_threshold": 5.5,
    "ood_znorm_threshold": 4.8,
    "curl_bucket_weights": {"swing_fast": 0.4, "balanced_med": 0.35, "straight_fast": 0.25},
    "sliding_window_size": 3,
    "max_consecutive_same_curl": 1,
    "scrape_buffer_seconds": 900,
    "fresh_pebble_max_age_min": 90.0,
}


class TestRinkPolicyVault(unittest.TestCase):
    def test_stale_expected_version_rejected_under_wal_lock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "rink.sqlite")
            vault = RinkPolicyVault(store=store, seed_policy=BASE_POLICY)
            v1 = vault.get_active_policy()
            assert v1 is not None
            self.assertEqual(v1.version, 1)

            updated = dict(BASE_POLICY)
            updated["scrape_buffer_seconds"] = 1200
            receipt = vault.publish_policy(expected_version=1, new_payload=updated, note="bump_buffer")
            self.assertEqual(receipt.active_snapshot.version, 2)

            with self.assertRaises(PolicyVersionConflictError) as ctx:
                vault.publish_policy(expected_version=1, new_payload=updated, note="stale_write")
            self.assertEqual(ctx.exception.expected_version, 1)
            self.assertEqual(ctx.exception.actual_version, 2)

    def test_publish_and_rollback_invalidate_three_downstream_caches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "rink_cache.sqlite")
            ranker = SheetSafetyRanker(RankerPolicyConfig(config_hash="init"))
            reranker = ScrapeMaintenanceReranker(RerankPolicyConfig(config_hash="init"))
            ledger = CurlingRankLedger(store=store, active_config_hash="init")

            vault = RinkPolicyVault(
                store=store,
                seed_policy=BASE_POLICY,
                safety_ranker=ranker,
                maint_reranker=reranker,
                rank_ledger=ledger,
            )
            v1 = vault.get_active_policy()
            assert v1 is not None
            ranker.invalidate_cache(v1.config_hash)
            reranker.invalidate_cache(v1.config_hash)
            ledger.invalidate_cache(v1.config_hash)

            pkt = [
                CandidateScorePacket(
                    sheet_id="S1",
                    curl_bucket="swing_fast",
                    pebble_density_grade="fine",
                    prior_rating=1.0,
                    clipped_z_features={},
                    z_l2_norm=0.2,
                )
            ]
            cands = [RerankCandidate("S1", "swing_fast", "fine", 1.0, 20.0)]

            # Warm all three downstream caches
            ranker.score_single_request("R1", pkt)
            self.assertTrue(ranker.score_single_request("R1", pkt).cache_hit)
            reranker.rerank(cands, 1000, 2000)
            self.assertTrue(reranker.rerank(cands, 1000, 2000).cache_hit)
            ledger.get_summary(v1.config_hash)
            self.assertTrue(ledger.get_summary(v1.config_hash).cache_hit)

            # Publish v2 -> must change config_hash and invalidate all three caches
            v2_payload = dict(BASE_POLICY)
            v2_payload["temperature"] = 1.6
            pub_receipt = vault.publish_policy(expected_version=1, new_payload=v2_payload, note="temp_tune")
            v2_hash = pub_receipt.active_snapshot.config_hash
            self.assertNotEqual(v2_hash, v1.config_hash)
            self.assertEqual(
                set(pub_receipt.invalidated_caches),
                {"sheet_safety_ranker", "scrape_maint_rerank", "curling_rank_ledger"},
            )
            self.assertFalse(ranker.score_single_request("R1", pkt).cache_hit)
            self.assertFalse(reranker.rerank(cands, 1000, 2000).cache_hit)
            self.assertFalse(ledger.get_summary(v2_hash).cache_hit)

            # Rollback to v1 -> version becomes 3 with new hash, caches invalidated again
            rb_receipt = vault.rollback_policy(expected_version=2, target_version=1, note="revert_temp")
            self.assertEqual(rb_receipt.active_snapshot.version, 3)
            self.assertFalse(ranker.score_single_request("R1", pkt).cache_hit)
            self.assertFalse(reranker.rerank(cands, 1000, 2000).cache_hit)
            self.assertFalse(ledger.get_summary(rb_receipt.active_snapshot.config_hash).cache_hit)

    def test_unwritable_blocker_file_triggers_clean_wal_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker"
            blocker.write_text("regular-file-blocking-mkdir", encoding="utf-8")
            blocked_db = blocker / "nested.sqlite"

            store = RinkWalStore(blocked_db)
            self.assertTrue(store.degraded_storage)
            self.assertIsNotNone(store.fallback_reason)
            self.assertIn("regular file", store.fallback_reason or "")

            vault = RinkPolicyVault(store=store, seed_policy=BASE_POLICY)
            active = vault.get_active_policy()
            assert active is not None
            self.assertTrue(active.degraded_storage)
            self.assertEqual(active.version, 1)

    def test_rollback_missing_target_version_raises_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "rink_missing.sqlite")
            vault = RinkPolicyVault(store=store, seed_policy=BASE_POLICY)
            with self.assertRaises(PolicyTargetMissingError):
                vault.rollback_policy(expected_version=1, target_version=99)

    def test_rejects_invalid_quota_weights_or_negative_buffer(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "rink_invalid.sqlite")
            vault = RinkPolicyVault(store=store, seed_policy=BASE_POLICY)

            bad_weights = dict(BASE_POLICY)
            bad_weights["curl_bucket_weights"] = {"swing_fast": 0.0}
            with self.assertRaises(PolicySpecError):
                vault.publish_policy(expected_version=1, new_payload=bad_weights)

            bad_buf = dict(BASE_POLICY)
            bad_buf["scrape_buffer_seconds"] = -10
            with self.assertRaises(PolicySpecError):
                vault.publish_policy(expected_version=1, new_payload=bad_buf)

    def test_history_preserves_monotonic_versions_and_audit_notes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = RinkWalStore(Path(tmp) / "rink_hist.sqlite")
            vault = RinkPolicyVault(store=store, seed_policy=BASE_POLICY)
            v2 = dict(BASE_POLICY)
            v2["fresh_pebble_max_age_min"] = 60.0
            vault.publish_policy(expected_version=1, new_payload=v2, note="tight_pebble")
            history = vault.list_history()
            self.assertEqual([h.version for h in history], [1, 2])
            self.assertEqual(history[1].note, "tight_pebble")


if __name__ == "__main__":
    unittest.main()
