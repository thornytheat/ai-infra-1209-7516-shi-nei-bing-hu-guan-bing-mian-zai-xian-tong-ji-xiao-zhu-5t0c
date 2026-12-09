from __future__ import annotations

from decimal import Decimal, getcontext
import math
import unittest

from curling_sheet_rank.sheet_safety_ranker import (
    CandidateScorePacket,
    RankerPolicyConfig,
    SheetRankerError,
    SheetSafetyRanker,
    compute_ece,
    shifted_logsumexp,
    shifted_softmax,
)


def _decimal_logsumexp(logits: list[float]) -> Decimal:
    getcontext().prec = 50
    dec_vals = [Decimal(str(x)) for x in logits]
    peak = max(dec_vals)
    acc = sum((x - peak).exp() for x in dec_vals)
    return peak + acc.ln()


class TestSheetSafetyRanker(unittest.TestCase):
    def test_shifted_logsumexp_softmax_extreme_logits_vs_decimal_oracle(self) -> None:
        extreme_logits = [500.0, 499.25, -500.0, 498.5]
        lse_val = shifted_logsumexp(extreme_logits)
        oracle_lse = float(_decimal_logsumexp(extreme_logits))
        self.assertTrue(math.isfinite(lse_val))
        self.assertLess(abs(lse_val - oracle_lse), 1e-6)

        probs = shifted_softmax(extreme_logits, temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=9)

        # Verify against high-precision Decimal softmax
        getcontext().prec = 50
        dec_vals = [Decimal(str(x)) for x in extreme_logits]
        peak = max(dec_vals)
        exps = [(x - peak).exp() for x in dec_vals]
        denom = sum(exps)
        for p, dec_p in zip(probs, [float(e / denom) for e in exps]):
            self.assertLess(abs(p - dec_p), 1e-6)

    def test_batch_invariance_single_vs_padded_batch8(self) -> None:
        ranker = SheetSafetyRanker(RankerPolicyConfig(config_hash="cfg-v1", temperature=1.25))
        target_packets = [
            CandidateScorePacket(
                sheet_id="NORTH-S1",
                curl_bucket="swing_fast",
                pebble_density_grade="crisp_fresh",
                prior_rating=1.35,
                clipped_z_features={"ice_surface_c": -0.5, "hog_to_hog_sec": 0.9},
                z_l2_norm=1.1,
                valid=True,
            ),
            CandidateScorePacket(
                sheet_id="SOUTH-S5",
                curl_bucket="balanced_med",
                pebble_density_grade="fine",
                prior_rating=1.05,
                clipped_z_features={"ice_surface_c": 0.1, "hog_to_hog_sec": 0.2},
                z_l2_norm=0.4,
                valid=True,
            ),
        ]
        # Single-item batch=1
        single_out = ranker.score_batch([("REQ-1", target_packets)])[0]

        # Padded batch=8 with poisoned valid=False slots inside REQ-1 and 7 extra requests
        poison_slot = CandidateScorePacket(
            sheet_id="PAD-NOISE",
            curl_bucket="heavy_drag",
            pebble_density_grade="coarse",
            prior_rating=500.0,
            clipped_z_features={"ice_surface_c": 12.0, "hog_to_hog_sec": -12.0},
            z_l2_norm=999.0,
            valid=False,
            explicit_logit=500.0,
        )
        padded_req_1 = list(target_packets) + [poison_slot, poison_slot, poison_slot]
        batch8 = [("REQ-1", padded_req_1)] + [
            (f"REQ-PAD-{i}", [poison_slot, target_packets[i % 2]]) for i in range(2, 9)
        ]
        ranker.invalidate_cache("cfg-v1")
        batch8_out = ranker.score_batch(batch8)[0]

        self.assertEqual(len(single_out.ranked_entries), len(batch8_out.ranked_entries))
        for a, b in zip(single_out.ranked_entries, batch8_out.ranked_entries):
            self.assertEqual(a.sheet_id, b.sheet_id)
            self.assertLess(abs(a.calibrated_prob - b.calibrated_prob), 1e-9)
            self.assertLess(abs(a.raw_logit - b.raw_logit), 1e-9)
            self.assertLess(abs(a.helmholtz_energy - b.helmholtz_energy), 1e-9)

    def test_temperature_calibration_reduces_ece_and_ood_rejects_fault(self) -> None:
        raw_logits = [3.2, 2.8, 2.4, 1.9, 1.4, -0.5, -1.2, -2.0]
        labels = [1, 0, 1, 0, 0, 0, 0, 0]
        uncal_probs = [1.0 / (1.0 + math.exp(-x)) for x in raw_logits]
        cal_probs = [1.0 / (1.0 + math.exp(-(x / 2.2))) for x in raw_logits]
        self.assertLess(compute_ece(cal_probs, labels), compute_ece(uncal_probs, labels))

        ranker = SheetSafetyRanker(
            RankerPolicyConfig(config_hash="v1", temperature=1.2, ood_energy_threshold=4.5, ood_znorm_threshold=4.0)
        )
        res = ranker.score_single_request(
            "REQ-OOD",
            [
                CandidateScorePacket(
                    sheet_id="NORMAL-S1",
                    curl_bucket="swing_fast",
                    pebble_density_grade="fine",
                    prior_rating=1.3,
                    clipped_z_features={"hog_to_hog_sec": 0.4},
                    z_l2_norm=0.8,
                ),
                CandidateScorePacket(
                    sheet_id="FAULT-S7",
                    curl_bucket="swing_fast",
                    pebble_density_grade="crisp_fresh",
                    prior_rating=2.8,
                    clipped_z_features={"frost_index": 8.0, "humidity_pct": 7.5},
                    z_l2_norm=9.5,
                ),
                CandidateScorePacket(
                    sheet_id="LOW-ENERGY-S9",
                    curl_bucket="heavy_drag",
                    pebble_density_grade="coarse",
                    prior_rating=-6.0,
                    clipped_z_features={"frost_index": 2.0},
                    z_l2_norm=3.8,
                ),
            ],
        )
        self.assertEqual([e.sheet_id for e in res.ranked_entries], ["NORMAL-S1"])
        rejected_reasons = {e.sheet_id: e.ood_reason for e in res.ood_rejected_entries}
        self.assertEqual(rejected_reasons["FAULT-S7"], "OOD_TELEMETRY_ZNORM")
        self.assertEqual(rejected_reasons["LOW-ENERGY-S9"], "OOD_FREE_ENERGY_BREACH")

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        ranker = SheetSafetyRanker(RankerPolicyConfig(config_hash="hash-a"))
        pkt = [
            CandidateScorePacket(
                sheet_id="S1",
                curl_bucket="balanced_med",
                pebble_density_grade="fine",
                prior_rating=1.0,
                clipped_z_features={},
                z_l2_norm=0.2,
            )
        ]
        first = ranker.score_single_request("R1", pkt)
        second = ranker.score_single_request("R1", pkt)
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        cleared = ranker.invalidate_cache("hash-b")
        self.assertEqual(cleared, 1)
        third = ranker.score_single_request("R1", pkt)
        self.assertFalse(third.cache_hit)
        self.assertEqual(third.config_hash, "hash-b")

    def test_empty_or_all_masked_packets_returns_empty_safely(self) -> None:
        ranker = SheetSafetyRanker()
        pad = CandidateScorePacket(
            sheet_id="PAD",
            curl_bucket="balanced_med",
            pebble_density_grade="fine",
            prior_rating=1.0,
            clipped_z_features={},
            z_l2_norm=0.0,
            valid=False,
        )
        res = ranker.score_single_request("R-EMPTY", [pad])
        self.assertEqual(res.ranked_entries, ())
        self.assertEqual(res.ood_rejected_entries, ())

    def test_rejects_non_finite_logits_or_temperature(self) -> None:
        with self.assertRaises(SheetRankerError):
            RankerPolicyConfig(temperature=0.0)
        with self.assertRaises(SheetRankerError):
            shifted_logsumexp([1.0, float("nan")])


if __name__ == "__main__":
    unittest.main()
