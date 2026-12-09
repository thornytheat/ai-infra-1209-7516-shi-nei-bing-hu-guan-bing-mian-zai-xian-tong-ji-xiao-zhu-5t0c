from __future__ import annotations

import math
import unittest

from curling_sheet_rank.pebble_welford_norm import (
    FeatureNormalizerError,
    IceFeatureSpec,
    IceStatsSnapshot,
    PebbleWelfordNormalizer,
)


class TestPebbleWelfordNorm(unittest.TestCase):
    def test_large_offset_1e5_and_zero_variance_constant_stability(self) -> None:
        spec = IceFeatureSpec(channels=("sensor_offset", "constant_col", "ice_surface_c"), eps=1e-8)
        norm = PebbleWelfordNormalizer(spec=spec)
        rows = [
            {"sheet_id": "A", "sensor_offset": 100000.0 + 0.001, "constant_col": 42.0, "ice_surface_c": -5.5},
            {"sheet_id": "B", "sensor_offset": 100000.0 + 0.002, "constant_col": 42.0, "ice_surface_c": -5.0},
            {"sheet_id": "C", "sensor_offset": 100000.0 + 0.003, "constant_col": 42.0, "ice_surface_c": -4.5},
        ]
        snap, out = norm.fit_transform(rows)

        self.assertAlmostEqual(snap.means["sensor_offset"], 100000.002, places=8)
        expected_var = ((0.001**2) * 2) / 3.0
        self.assertAlmostEqual(snap.variances["sensor_offset"], expected_var, places=12)
        self.assertEqual(snap.variances["constant_col"], 0.0)
        for item in out:
            self.assertTrue(math.isfinite(item.z_features["sensor_offset"]))
            self.assertEqual(item.z_features["constant_col"], 0.0)
        self.assertLess(out[0].z_features["sensor_offset"], 0.0)
        self.assertAlmostEqual(out[1].z_features["sensor_offset"], 0.0, places=9)
        self.assertGreater(out[2].z_features["sensor_offset"], 0.0)

    def test_masked_slots_excluded_from_fit_and_zeroed_on_transform(self) -> None:
        spec = IceFeatureSpec(channels=("ice_surface_c", "humidity_pct"))
        norm = PebbleWelfordNormalizer(spec=spec)
        rows = [
            {"sheet_id": "S1", "ice_surface_c": -5.0, "humidity_pct": 44.0},
            {"sheet_id": "S2", "ice_surface_c": -5.4, "humidity_pct": 46.0},
            {"sheet_id": "PAD", "ice_surface_c": 9999.0, "humidity_pct": -999.0},
        ]
        snap, out = norm.fit_transform(rows, valid_mask=[True, True, False])
        self.assertEqual(snap.sample_count, 2)
        self.assertAlmostEqual(snap.means["ice_surface_c"], -5.2, places=9)
        self.assertFalse(out[2].valid)
        self.assertEqual(out[2].z_features, {"ice_surface_c": 0.0, "humidity_pct": 0.0})
        self.assertEqual(out[2].z_l2_norm, 0.0)

    def test_locked_stats_do_not_leak_from_inference_batch(self) -> None:
        spec = IceFeatureSpec(channels=("ice_surface_c", "hog_to_hog_sec"))
        norm = PebbleWelfordNormalizer(spec=spec)
        train = [
            {"sheet_id": "T1", "ice_surface_c": -5.5, "hog_to_hog_sec": 15.4},
            {"sheet_id": "T2", "ice_surface_c": -4.9, "hog_to_hog_sec": 14.6},
        ]
        snap = norm.fit(train)
        row_a = {"sheet_id": "Q1", "ice_surface_c": -5.2, "hog_to_hog_sec": 15.0}
        res_single = norm.transform_batch([row_a])
        res_poison = norm.transform_batch([row_a, {"sheet_id": "Q2", "ice_surface_c": 25.0, "hog_to_hog_sec": 2.0}])
        self.assertEqual(res_single[0].z_features, res_poison[0].z_features)
        self.assertEqual(norm.snapshot, snap)

    def test_snapshot_roundtrip_serialization(self) -> None:
        spec = IceFeatureSpec(channels=("ice_surface_c", "curl_feet"))
        norm_a = PebbleWelfordNormalizer(spec=spec)
        snap = norm_a.fit(
            [
                {"ice_surface_c": -5.4, "curl_feet": 4.2},
                {"ice_surface_c": -4.8, "curl_feet": 3.4},
            ]
        )
        restored = IceStatsSnapshot.from_dict(snap.to_dict())
        norm_b = PebbleWelfordNormalizer(spec=spec)
        norm_b.load_snapshot(restored)
        row = {"sheet_id": "X", "ice_surface_c": -5.1, "curl_feet": 3.8}
        self.assertEqual(norm_a.transform_row(row).z_features, norm_b.transform_row(row).z_features)

    def test_raises_on_unfitted_transform_or_empty_valid_mask(self) -> None:
        norm = PebbleWelfordNormalizer()
        with self.assertRaises(FeatureNormalizerError):
            norm.transform_row({"ice_surface_c": -5.0})
        with self.assertRaises(FeatureNormalizerError):
            norm.fit([{"ice_surface_c": -5.0}], valid_mask=[False])

    def test_z_clip_bounds_extreme_outliers(self) -> None:
        spec = IceFeatureSpec(channels=("ice_surface_c",), z_clip=4.0)
        norm = PebbleWelfordNormalizer(spec=spec)
        norm.fit([{"ice_surface_c": -5.0}, {"ice_surface_c": -5.2}])
        extreme = norm.transform_row({"sheet_id": "EXT", "ice_surface_c": 100.0})
        self.assertGreater(extreme.z_features["ice_surface_c"], 50.0)
        self.assertEqual(extreme.clipped_z_features["ice_surface_c"], 4.0)


if __name__ == "__main__":
    unittest.main()
