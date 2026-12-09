from __future__ import annotations

import unittest

from curling_sheet_rank.scrape_maint_rerank import (
    MaintenanceRerankError,
    RerankCandidate,
    RerankPolicyConfig,
    ScrapeMaintenanceReranker,
    ScrapeWindow,
    half_open_intervals_overlap,
    normalize_utc_seconds,
)


class TestScrapeMaintRerank(unittest.TestCase):
    def test_half_open_utc_boundary_and_mixed_timezone_exclusion(self) -> None:
        # Session: 06:00Z .. 08:00Z (= 14:00+08:00 .. 16:00+08:00)
        start_utc = normalize_utc_seconds("2026-12-06T14:00:00+08:00")
        end_utc = normalize_utc_seconds("2026-12-06T08:00:00Z")
        self.assertEqual(end_utc - start_utc, 7200)

        # Touching end at 06:00Z ([04:00Z, 06:00Z)) and touching start at 08:00Z ([08:00Z, 09:00Z)) do NOT overlap
        self.assertFalse(
            half_open_intervals_overlap(
                start_utc,
                end_utc,
                normalize_utc_seconds("2026-12-06T04:00:00Z"),
                normalize_utc_seconds("2026-12-06T06:00:00Z"),
            )
        )
        self.assertFalse(
            half_open_intervals_overlap(
                start_utc,
                end_utc,
                normalize_utc_seconds("2026-12-06T16:00:00+08:00"),
                normalize_utc_seconds("2026-12-06T17:00:00+08:00"),
            )
        )

        reranker = ScrapeMaintenanceReranker(RerankPolicyConfig(scrape_buffer_seconds=900))
        candidates = [
            RerankCandidate(
                sheet_id="S-TOUCH-BEFORE",
                curl_bucket="swing_fast",
                pebble_density_grade="fine",
                base_score=1.2,
                pebble_age_min=15.0,
                scrape_windows=(ScrapeWindow.from_raw("S-TOUCH-BEFORE", {"window_id": "w1", "start": "2026-12-06T04:00:00Z", "end": "2026-12-06T14:00:00+08:00"}),),
            ),
            RerankCandidate(
                sheet_id="S-CONFLICT-INSIDE",
                curl_bucket="balanced_med",
                pebble_density_grade="fine",
                base_score=1.5,
                pebble_age_min=10.0,
                scrape_windows=(ScrapeWindow.from_raw("S-CONFLICT-INSIDE", {"window_id": "w2", "start": "2026-12-06T15:30:00+08:00", "end": "2026-12-06T16:30:00+08:00"}),),
            ),
        ]
        outcome = reranker.rerank(candidates, start_utc, end_utc)
        self.assertEqual([k.sheet_id for k in outcome.kept_sheets], ["S-TOUCH-BEFORE"])
        self.assertEqual([e.sheet_id for e in outcome.excluded_sheets], ["S-CONFLICT-INSIDE"])
        self.assertEqual(outcome.excluded_sheets[0].reason_code, "SCRAPE_WINDOW_CONFLICT")

    def test_detects_overlapping_maintenance_windows_on_same_sheet(self) -> None:
        start_utc = normalize_utc_seconds("2026-12-06T06:00:00Z")
        end_utc = normalize_utc_seconds("2026-12-06T08:00:00Z")
        w1 = ScrapeWindow.from_raw("S2", {"window_id": "w-a", "start": "2026-12-06T16:15:00+08:00", "end": "2026-12-06T17:15:00+08:00"})
        w2 = ScrapeWindow.from_raw("S2", {"window_id": "w-b", "start": "2026-12-06T08:45:00Z", "end": "2026-12-06T09:30:00Z"})
        reranker = ScrapeMaintenanceReranker()
        outcome = reranker.rerank(
            [
                RerankCandidate(
                    sheet_id="S2",
                    curl_bucket="swing_fast",
                    pebble_density_grade="fine",
                    base_score=1.0,
                    pebble_age_min=20.0,
                    scrape_windows=(w1, w2),
                )
            ],
            start_utc,
            end_utc,
        )
        self.assertEqual(len(outcome.window_overlaps), 1)
        self.assertEqual(outcome.window_overlaps[0].sheet_id, "S2")
        self.assertEqual(outcome.window_overlaps[0].overlap_start_utc, normalize_utc_seconds("2026-12-06T08:45:00Z"))
        self.assertEqual(outcome.window_overlaps[0].overlap_end_utc, normalize_utc_seconds("2026-12-06T09:15:00Z"))

    def test_fresh_pebble_bonus_and_near_scrape_penalty_rerank_order(self) -> None:
        start_utc = normalize_utc_seconds("2026-12-06T06:00:00Z")
        end_utc = normalize_utc_seconds("2026-12-06T08:00:00Z")
        reranker = ScrapeMaintenanceReranker(
            RerankPolicyConfig(
                scrape_buffer_seconds=900,
                fresh_pebble_max_age_min=90.0,
                fresh_pebble_bonus=0.6,
                near_scrape_penalty=0.7,
            )
        )
        c_near = RerankCandidate(
            sheet_id="S-NEAR",
            curl_bucket="swing_fast",
            pebble_density_grade="coarse",
            base_score=1.2,
            pebble_age_min=100.0,
            scrape_windows=(ScrapeWindow.from_raw("S-NEAR", {"window_id": "w-soon", "start": "2026-12-06T08:05:00Z", "end": "2026-12-06T09:00:00Z"}),),
        )
        c_fresh = RerankCandidate(
            sheet_id="S-FRESH",
            curl_bucket="balanced_med",
            pebble_density_grade="crisp_fresh",
            base_score=1.0,
            pebble_age_min=15.0,
            scrape_windows=(),
        )
        outcome = reranker.rerank([c_near, c_fresh], start_utc, end_utc, prefer_fresh_pebble=True)
        self.assertEqual([k.sheet_id for k in outcome.kept_sheets], ["S-FRESH", "S-NEAR"])
        self.assertGreater(outcome.kept_sheets[0].freshness_bonus, 0.0)
        self.assertTrue(outcome.kept_sheets[1].near_scrape_warning)
        self.assertGreater(outcome.kept_sheets[1].buffer_penalty, 0.0)

    def test_cache_hit_and_invalidation_on_config_change(self) -> None:
        start_utc = normalize_utc_seconds("2026-12-06T06:00:00Z")
        end_utc = normalize_utc_seconds("2026-12-06T08:00:00Z")
        reranker = ScrapeMaintenanceReranker(RerankPolicyConfig(config_hash="h1"))
        cands = [RerankCandidate("S1", "swing_fast", "fine", 1.0, 20.0)]
        r1 = reranker.rerank(cands, start_utc, end_utc)
        r2 = reranker.rerank(cands, start_utc, end_utc)
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)

        reranker.invalidate_cache("h2")
        r3 = reranker.rerank(cands, start_utc, end_utc)
        self.assertFalse(r3.cache_hit)
        self.assertEqual(r3.config_hash, "h2")

    def test_rejects_invalid_scrape_or_session_interval(self) -> None:
        with self.assertRaises(MaintenanceRerankError):
            ScrapeWindow.from_raw("S1", {"start": "2026-12-06T09:00:00Z", "end": "2026-12-06T08:00:00Z"})
        reranker = ScrapeMaintenanceReranker()
        with self.assertRaises(MaintenanceRerankError):
            reranker.rerank([], 2000, 1000)

    def test_prefer_fresh_false_suppresses_freshness_bonus(self) -> None:
        reranker = ScrapeMaintenanceReranker()
        outcome = reranker.rerank(
            [RerankCandidate("S1", "balanced_med", "crisp_fresh", 1.0, 5.0)],
            1000,
            2000,
            prefer_fresh_pebble=False,
        )
        self.assertEqual(outcome.kept_sheets[0].freshness_bonus, 0.0)
        self.assertEqual(outcome.kept_sheets[0].final_score, 1.0)


if __name__ == "__main__":
    unittest.main()
