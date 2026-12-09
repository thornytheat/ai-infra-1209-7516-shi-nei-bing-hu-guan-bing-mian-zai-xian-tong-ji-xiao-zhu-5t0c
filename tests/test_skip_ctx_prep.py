from __future__ import annotations

import unittest

from curling_sheet_rank.skip_ctx_prep import (
    CurlPreference,
    FrostTolerance,
    PebblePreference,
    SkipContextPreparer,
    SkipCtxValidationError,
    SkipTier,
    parse_utc_epoch_seconds,
    sanitize_dirty_text,
)


class TestSkipCtxPrep(unittest.TestCase):
    def setUp(self) -> None:
        self.preparer = SkipContextPreparer()

    def test_strip_bom_zero_width_and_fullwidth_digits(self) -> None:
        cleaned = sanitize_dirty_text("\ufeff\u200b１４６．５ft")
        self.assertEqual(cleaned, "146.5ft")

        ctx = self.preparer.normalize_request(
            {
                "request_id": "\ufeffREQ-\u200b101",
                "skip_name": "\ufeff\u200c王队长",
                "team_tier": "省队备战",
                "frost_tolerance": "低耐霜",
                "pebble_preference": "新点脆冰",
                "min_sheet_length_ft": "１４６",
                "curl_pref": "大弧度弯道",
                "target_slots": "５",
                "session_start": "2026-12-06T14:00:00+08:00",
                "session_end": "2026-12-06T16:00:00+08:00",
            }
        )
        self.assertEqual(ctx.request_id, "REQ-101")
        self.assertEqual(ctx.skip_name, "王队长")
        self.assertEqual(ctx.team_tier, SkipTier.PROVINCIAL)
        self.assertEqual(ctx.frost_tolerance, FrostTolerance.LOW)
        self.assertEqual(ctx.pebble_preference, PebblePreference.FRESH_CRISP)
        self.assertEqual(ctx.curl_pref, CurlPreference.HIGH_CURL)
        self.assertEqual(ctx.target_slots, 5)
        self.assertEqual(ctx.min_sheet_length_ft, 146.0)

    def test_utc_normalization_equates_z_and_offset(self) -> None:
        z_sec = parse_utc_epoch_seconds("2026-12-06T06:00:00Z", "start")
        plus8_sec = parse_utc_epoch_seconds("2026-12-06T14:00:00+08:00", "start")
        self.assertEqual(z_sec, plus8_sec)

    def test_rejects_inverted_session_window(self) -> None:
        with self.assertRaises(SkipCtxValidationError) as exc_ctx:
            self.preparer.normalize_request(
                {
                    "request_id": "REQ-BAD-WIN",
                    "session_start": "2026-12-06T10:00:00Z",
                    "session_end": "2026-12-06T09:00:00Z",
                }
            )
        self.assertEqual(exc_ctx.exception.code, "NON_POSITIVE_DURATION")

    def test_rejects_empty_request_id_and_bad_tier(self) -> None:
        with self.assertRaises(SkipCtxValidationError) as exc_empty:
            self.preparer.normalize_request(
                {
                    "request_id": "\ufeff\u200b   ",
                    "session_start": "2026-12-06T06:00:00Z",
                    "session_end": "2026-12-06T08:00:00Z",
                }
            )
        self.assertEqual(exc_empty.exception.code, "EMPTY_SKIP_ID")

        with self.assertRaises(SkipCtxValidationError) as exc_tier:
            self.preparer.normalize_request(
                {
                    "request_id": "REQ-BAD-TIER",
                    "team_tier": "galactic_olympics",
                    "session_start": "2026-12-06T06:00:00Z",
                    "session_end": "2026-12-06T08:00:00Z",
                }
            )
        self.assertEqual(exc_tier.exception.code, "UNKNOWN_ENUM_ALIAS")

    def test_championship_tier_enforces_min_length_floor(self) -> None:
        ctx = self.preparer.normalize_request(
            {
                "request_id": "REQ-CHAMP",
                "team_tier": "championship",
                "min_sheet_length_ft": 140.0,
                "session_start": "2026-12-06T06:00:00Z",
                "session_end": "2026-12-06T08:00:00Z",
            }
        )
        self.assertEqual(ctx.min_sheet_length_ft, 148.0)

    def test_quarantines_malformed_duplicate_and_short_sheets(self) -> None:
        req = {
            "request_id": "REQ-MIX",
            "team_tier": "provincial",
            "frost_tolerance": "low",
            "session_start": "2026-12-06T06:00:00Z",
            "session_end": "2026-12-06T08:00:00Z",
        }
        sheets = [
            {"sheet_id": "S1", "sheet_length_ft": "１５０", "frost_index": 0.12},
            {"sheet_id": "S1", "sheet_length_ft": 150.0, "frost_index": 0.12},
            {"sheet_id": "S2", "sheet_length_ft": 138.0, "frost_index": 0.10},
            {"sheet_id": "S3", "sheet_length_ft": 148.0, "frost_index": 0.40},
            {"sheet_id": "S4", "sheet_length_ft": "NaN", "ice_surface_c": -5.0},
        ]
        outcome = self.preparer.prepare(req, sheets)
        self.assertEqual([s.sheet_id for s in outcome.valid_sheets], ["S1"])
        reasons = {q.record_id: q.reason_code for q in outcome.quarantined_sheets}
        self.assertEqual(reasons["S1"], "DUPLICATE_SHEET_ID")
        self.assertEqual(reasons["S2"], "SHEET_TOO_SHORT")
        self.assertEqual(reasons["S3"], "FROST_TOLERANCE_EXCEEDED")
        self.assertEqual(reasons["S4"], "NON_FINITE_NUMBER")


if __name__ == "__main__":
    unittest.main()
