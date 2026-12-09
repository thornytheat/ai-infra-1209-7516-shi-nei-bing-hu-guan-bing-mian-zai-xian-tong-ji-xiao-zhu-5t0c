from __future__ import annotations

import unittest

from curling_sheet_rank.curl_div_mixer import (
    CurlCandidateItem,
    CurlDiversityMixer,
    DiversityMixConfig,
    QuotaPolicyError,
    allocate_hamilton_quotas,
)


class TestCurlDivMixer(unittest.TestCase):
    def test_hamilton_quota_exact_conservation_awkward_fractions(self) -> None:
        weights = {"swing_fast": 1, "balanced_med": 1, "straight_fast": 1}
        quotas, _ = allocate_hamilton_quotas(weights, total_slots=7)
        self.assertEqual(sum(quotas.values()), 7)
        self.assertEqual(sorted(quotas.values()), [2, 2, 3])

        # Tied remainders break deterministically by bucket name
        self.assertEqual(quotas["balanced_med"], 3)

        weights2 = {"swing_fast": 0.35, "balanced_med": 0.30, "straight_fast": 0.20, "heavy_drag": 0.15}
        for slots in (1, 3, 5, 6, 7, 11):
            q2, _ = allocate_hamilton_quotas(weights2, total_slots=slots)
            self.assertEqual(sum(q2.values()), slots)

    def test_sliding_window_prevents_same_curl_adjacent_streak(self) -> None:
        mixer = CurlDiversityMixer(
            DiversityMixConfig(
                bucket_weights={"swing_fast": 0.4, "balanced_med": 0.3, "straight_fast": 0.3},
                sliding_window_size=3,
                max_in_window=1,
            )
        )
        candidates = [
            CurlCandidateItem("S1", "swing_fast", "crisp_fresh", 9.9),
            CurlCandidateItem("S2", "swing_fast", "fine", 9.8),
            CurlCandidateItem("S3", "swing_fast", "balanced", 9.7),
            CurlCandidateItem("B1", "balanced_med", "fine", 8.5),
            CurlCandidateItem("B2", "balanced_med", "crisp_fresh", 8.4),
            CurlCandidateItem("T1", "straight_fast", "balanced", 8.1),
            CurlCandidateItem("T2", "straight_fast", "fine", 8.0),
        ]
        outcome = mixer.mix(candidates, target_slots=6)
        self.assertTrue(outcome.quotas_conserved)
        self.assertEqual(outcome.actual_slots, 6)
        self.assertEqual(outcome.window_violations, 0)

        buckets = [item.curl_bucket for item in outcome.slate]
        for idx in range(len(buckets) - 2):
            window = buckets[idx : idx + 3]
            self.assertEqual(len(set(window)), len(window), f"Duplicate curl bucket in window {window}")

    def test_supply_deficit_reallocates_to_conserve_target_slots(self) -> None:
        mixer = CurlDiversityMixer(
            DiversityMixConfig(
                bucket_weights={"swing_fast": 0.50, "balanced_med": 0.30, "heavy_drag": 0.20},
                sliding_window_size=2,
                max_in_window=1,
            )
        )
        candidates = [
            CurlCandidateItem("S1", "swing_fast", "crisp_fresh", 5.0),
            CurlCandidateItem("B1", "balanced_med", "fine", 4.5),
            CurlCandidateItem("B2", "balanced_med", "balanced", 4.2),
            CurlCandidateItem("B3", "balanced_med", "coarse", 4.0),
            CurlCandidateItem("H1", "heavy_drag", "coarse", 3.5),
        ]
        outcome = mixer.mix(candidates, target_slots=5)
        self.assertTrue(outcome.quotas_conserved)
        self.assertEqual(outcome.actual_slots, 5)
        self.assertEqual(len({s.sheet_id for s in outcome.slate}), 5)

    def test_explicit_relaxation_flag_when_single_bucket_supply_only(self) -> None:
        mixer = CurlDiversityMixer(
            DiversityMixConfig(bucket_weights={"swing_fast": 1.0}, sliding_window_size=3, max_in_window=1)
        )
        candidates = [
            CurlCandidateItem("S1", "swing_fast", "fine", 3.0),
            CurlCandidateItem("S2", "swing_fast", "coarse", 2.0),
            CurlCandidateItem("S3", "swing_fast", "balanced", 1.0),
        ]
        outcome = mixer.mix(candidates, target_slots=3)
        self.assertEqual(outcome.actual_slots, 3)
        self.assertGreater(outcome.window_violations, 0)
        self.assertTrue(any(item.diversity_relaxed for item in outcome.slate))

    def test_zero_target_slots_and_empty_candidates(self) -> None:
        mixer = CurlDiversityMixer()
        out_zero = mixer.mix([CurlCandidateItem("S1", "swing_fast", "fine", 1.0)], target_slots=0)
        self.assertEqual(out_zero.actual_slots, 0)
        self.assertTrue(out_zero.quotas_conserved)

        out_empty = mixer.mix([], target_slots=4)
        self.assertEqual(out_empty.actual_slots, 0)
        self.assertTrue(out_empty.quotas_conserved)

    def test_invalid_weights_or_negative_slots_raise_error(self) -> None:
        with self.assertRaises(QuotaPolicyError):
            allocate_hamilton_quotas({"swing_fast": -0.5}, 3)
        with self.assertRaises(QuotaPolicyError):
            allocate_hamilton_quotas({"swing_fast": 0.0}, 3)
        with self.assertRaises(QuotaPolicyError):
            DiversityMixConfig(bucket_weights={"swing_fast": 1.0}, sliding_window_size=0)


if __name__ == "__main__":
    unittest.main()
