"""Service implementation for normalizing skip booking contexts and candidate ice sheets."""

from __future__ import annotations

from typing import Any

from .contracts import (
    CurlPreference,
    FrostTolerance,
    PebblePreference,
    PrepDiagnostic,
    PrepOutcome,
    SheetCandidateSpec,
    SkipBookingContext,
    SkipCtxValidationError,
    SkipTier,
    parse_clean_float,
    parse_clean_int,
    parse_utc_epoch_seconds,
    sanitize_dirty_text,
)


TIER_ALIASES: dict[str, SkipTier] = {
    "rec": SkipTier.RECREATIONAL,
    "recreational": SkipTier.RECREATIONAL,
    "amateur": SkipTier.RECREATIONAL,
    "体验": SkipTier.RECREATIONAL,
    "休闲": SkipTier.RECREATIONAL,
    "业余体验": SkipTier.RECREATIONAL,
    "club": SkipTier.CLUB_LEAGUE,
    "club_league": SkipTier.CLUB_LEAGUE,
    "league": SkipTier.CLUB_LEAGUE,
    "俱乐部": SkipTier.CLUB_LEAGUE,
    "俱乐部联赛": SkipTier.CLUB_LEAGUE,
    "provincial": SkipTier.PROVINCIAL,
    "prov": SkipTier.PROVINCIAL,
    "省队": SkipTier.PROVINCIAL,
    "省队备战": SkipTier.PROVINCIAL,
    "pro": SkipTier.CHAMPIONSHIP,
    "champ": SkipTier.CHAMPIONSHIP,
    "championship": SkipTier.CHAMPIONSHIP,
    "national": SkipTier.CHAMPIONSHIP,
    "锦标赛": SkipTier.CHAMPIONSHIP,
    "国赛": SkipTier.CHAMPIONSHIP,
}

FROST_ALIASES: dict[str, FrostTolerance] = {
    "low": FrostTolerance.LOW,
    "strict": FrostTolerance.LOW,
    "低": FrostTolerance.LOW,
    "低耐霜": FrostTolerance.LOW,
    "med": FrostTolerance.MEDIUM,
    "medium": FrostTolerance.MEDIUM,
    "moderate": FrostTolerance.MEDIUM,
    "中": FrostTolerance.MEDIUM,
    "中耐霜": FrostTolerance.MEDIUM,
    "high": FrostTolerance.HIGH,
    "tolerant": FrostTolerance.HIGH,
    "高": FrostTolerance.HIGH,
    "高耐霜": FrostTolerance.HIGH,
}

PEBBLE_ALIASES: dict[str, PebblePreference] = {
    "fresh": PebblePreference.FRESH_CRISP,
    "fresh_crisp": PebblePreference.FRESH_CRISP,
    "crisp": PebblePreference.FRESH_CRISP,
    "新点": PebblePreference.FRESH_CRISP,
    "新点脆冰": PebblePreference.FRESH_CRISP,
    "broken_in": PebblePreference.BROKEN_IN,
    "worn": PebblePreference.BROKEN_IN,
    "磨合": PebblePreference.BROKEN_IN,
    "any": PebblePreference.ANY,
    "all": PebblePreference.ANY,
    "不限": PebblePreference.ANY,
}

CURL_ALIASES: dict[str, CurlPreference] = {
    "high": CurlPreference.HIGH_CURL,
    "high_curl": CurlPreference.HIGH_CURL,
    "swing": CurlPreference.HIGH_CURL,
    "大弧度": CurlPreference.HIGH_CURL,
    "大弧度弯道": CurlPreference.HIGH_CURL,
    "moderate": CurlPreference.MODERATE_CURL,
    "moderate_curl": CurlPreference.MODERATE_CURL,
    "balanced": CurlPreference.MODERATE_CURL,
    "中等弧度": CurlPreference.MODERATE_CURL,
    "straight": CurlPreference.STRAIGHT_TRACK,
    "straight_track": CurlPreference.STRAIGHT_TRACK,
    "直道": CurlPreference.STRAIGHT_TRACK,
    "any": CurlPreference.ANY,
    "all": CurlPreference.ANY,
    "不限": CurlPreference.ANY,
}

DEFAULT_TIER_MIN_LENGTH: dict[SkipTier, float] = {
    SkipTier.RECREATIONAL: 136.0,
    SkipTier.CLUB_LEAGUE: 144.0,
    SkipTier.PROVINCIAL: 146.0,
    SkipTier.CHAMPIONSHIP: 148.0,
}

MAX_FROST_BY_TOLERANCE: dict[FrostTolerance, float] = {
    FrostTolerance.LOW: 0.25,
    FrostTolerance.MEDIUM: 0.45,
    FrostTolerance.HIGH: 0.75,
}


class SkipContextPreparer:
    """Normalizes dirty skip booking payloads and filters structurally invalid candidates."""

    def normalize_request(self, raw_request: dict[str, Any]) -> SkipBookingContext:
        if not isinstance(raw_request, dict):
            raise SkipCtxValidationError("INVALID_REQUEST_TYPE", "Request payload must be a JSON object")

        req_id = sanitize_dirty_text(raw_request.get("request_id"))
        if not req_id:
            raise SkipCtxValidationError("EMPTY_SKIP_ID", "request_id cannot be empty")

        skip_name = sanitize_dirty_text(raw_request.get("skip_name")) or "Unnamed-Skip"
        tier = self._resolve_alias(raw_request.get("team_tier", "club_league"), TIER_ALIASES, "team_tier")
        frost = self._resolve_alias(raw_request.get("frost_tolerance", "medium"), FROST_ALIASES, "frost_tolerance")
        pebble = self._resolve_alias(raw_request.get("pebble_preference", "any"), PEBBLE_ALIASES, "pebble_preference")
        curl_pref = self._resolve_alias(raw_request.get("curl_pref", "any"), CURL_ALIASES, "curl_pref")

        default_len = DEFAULT_TIER_MIN_LENGTH[tier]
        raw_len = raw_request.get("min_sheet_length_ft", default_len)
        min_length = parse_clean_float(raw_len, "min_sheet_length_ft")
        if min_length < 120.0 or min_length > 165.0:
            raise SkipCtxValidationError(
                "OUT_OF_RANGE_SHEET_LENGTH",
                f"min_sheet_length_ft={min_length} must lie within [120.0, 165.0]",
            )
        min_length = max(min_length, default_len) if tier in {SkipTier.PROVINCIAL, SkipTier.CHAMPIONSHIP} else min_length

        target_slots = parse_clean_int(raw_request.get("target_slots", 5), "target_slots")
        if target_slots <= 0 or target_slots > 32:
            raise SkipCtxValidationError("INVALID_TARGET_SLOTS", f"target_slots={target_slots} out of [1, 32]")

        start_raw = raw_request.get("session_start", raw_request.get("session_start_utc"))
        end_raw = raw_request.get("session_end", raw_request.get("session_end_utc"))
        start_utc = parse_utc_epoch_seconds(start_raw, "session_start")
        end_utc = parse_utc_epoch_seconds(end_raw, "session_end")
        if end_utc <= start_utc:
            raise SkipCtxValidationError(
                "NON_POSITIVE_DURATION",
                f"session_end ({end_utc}) must be strictly greater than session_start ({start_utc})",
            )

        return SkipBookingContext(
            request_id=req_id,
            skip_name=skip_name,
            team_tier=tier,
            frost_tolerance=frost,
            pebble_preference=pebble,
            min_sheet_length_ft=round(min_length, 2),
            curl_pref=curl_pref,
            target_slots=target_slots,
            session_start_utc=start_utc,
            session_end_utc=end_utc,
        )

    def normalize_sheet(self, raw_sheet: dict[str, Any]) -> SheetCandidateSpec:
        if not isinstance(raw_sheet, dict):
            raise SkipCtxValidationError("INVALID_SHEET_TYPE", "Sheet record must be an object")
        sheet_id = sanitize_dirty_text(raw_sheet.get("sheet_id"))
        if not sheet_id:
            raise SkipCtxValidationError("EMPTY_SHEET_ID", "sheet_id cannot be empty")
        hall = sanitize_dirty_text(raw_sheet.get("hall")) or "Main Hall"
        sheet_length_ft = parse_clean_float(raw_sheet.get("sheet_length_ft", 146.0), "sheet_length_ft")
        if sheet_length_ft < 100.0 or sheet_length_ft > 170.0:
            raise SkipCtxValidationError("MALFORMED_SHEET_LENGTH", f"sheet_length_ft={sheet_length_ft} out of range")

        curl_bucket = sanitize_dirty_text(raw_sheet.get("curl_bucket")).lower() or "balanced_med"
        pebble_grade = sanitize_dirty_text(raw_sheet.get("pebble_density_grade")).lower() or "balanced"
        ice_surface_c = parse_clean_float(raw_sheet.get("ice_surface_c", -5.0), "ice_surface_c")
        humidity_pct = parse_clean_float(raw_sheet.get("humidity_pct", 45.0), "humidity_pct")
        hog_to_hog_sec = parse_clean_float(raw_sheet.get("hog_to_hog_sec", 14.8), "hog_to_hog_sec")
        curl_feet = parse_clean_float(raw_sheet.get("curl_feet", 3.5), "curl_feet")
        frost_index = parse_clean_float(raw_sheet.get("frost_index", 0.15), "frost_index")
        pebble_age_min = parse_clean_float(raw_sheet.get("pebble_age_min", 45.0), "pebble_age_min")
        prior_rating = parse_clean_float(raw_sheet.get("prior_rating", 1.0), "prior_rating")
        const_offset = parse_clean_float(raw_sheet.get("constant_calib_offset", 0.0), "constant_calib_offset")

        windows_raw = raw_sheet.get("scrape_windows") or []
        if not isinstance(windows_raw, list):
            raise SkipCtxValidationError("BAD_SCRAPE_WINDOWS", "scrape_windows must be a list")

        return SheetCandidateSpec(
            sheet_id=sheet_id,
            hall=hall,
            sheet_length_ft=sheet_length_ft,
            curl_bucket=curl_bucket,
            pebble_density_grade=pebble_grade,
            ice_surface_c=ice_surface_c,
            humidity_pct=humidity_pct,
            hog_to_hog_sec=hog_to_hog_sec,
            curl_feet=curl_feet,
            frost_index=frost_index,
            pebble_age_min=pebble_age_min,
            prior_rating=prior_rating,
            scrape_windows=tuple(dict(w) for w in windows_raw if isinstance(w, dict)),
            constant_calib_offset=const_offset,
        )

    def prepare(
        self,
        raw_request: dict[str, Any],
        raw_sheets: list[dict[str, Any]],
        apply_hard_eligibility: bool = True,
    ) -> PrepOutcome:
        ctx = self.normalize_request(raw_request)
        valid: list[SheetCandidateSpec] = []
        quarantined: list[PrepDiagnostic] = []
        seen_ids: set[str] = set()
        frost_cap = MAX_FROST_BY_TOLERANCE[ctx.frost_tolerance]

        for idx, raw in enumerate(raw_sheets):
            fallback_id = sanitize_dirty_text(raw.get("sheet_id")) if isinstance(raw, dict) else ""
            rec_id = fallback_id or f"row#{idx}"
            try:
                spec = self.normalize_sheet(raw)
            except SkipCtxValidationError as exc:
                quarantined.append(PrepDiagnostic(record_id=rec_id, reason_code=exc.code, detail=exc.detail))
                continue

            if spec.sheet_id in seen_ids:
                quarantined.append(
                    PrepDiagnostic(
                        record_id=spec.sheet_id,
                        reason_code="DUPLICATE_SHEET_ID",
                        detail=f"Duplicate candidate sheet_id={spec.sheet_id}",
                    )
                )
                continue
            seen_ids.add(spec.sheet_id)

            if apply_hard_eligibility and spec.sheet_length_ft < ctx.min_sheet_length_ft:
                quarantined.append(
                    PrepDiagnostic(
                        record_id=spec.sheet_id,
                        reason_code="SHEET_TOO_SHORT",
                        detail=f"length={spec.sheet_length_ft} < required {ctx.min_sheet_length_ft}",
                    )
                )
                continue

            if apply_hard_eligibility and spec.frost_index > frost_cap and spec.frost_index <= 0.85:
                quarantined.append(
                    PrepDiagnostic(
                        record_id=spec.sheet_id,
                        reason_code="FROST_TOLERANCE_EXCEEDED",
                        detail=f"frost_index={spec.frost_index} > cap={frost_cap}",
                    )
                )
                continue

            valid.append(spec)

        return PrepOutcome(
            context=ctx,
            valid_sheets=tuple(valid),
            quarantined_sheets=tuple(quarantined),
        )

    @staticmethod
    def _resolve_alias(raw_val: Any, mapping: dict[str, Any], field_name: str) -> Any:
        key = sanitize_dirty_text(raw_val).lower()
        if key in mapping:
            return mapping[key]
        raise SkipCtxValidationError("UNKNOWN_ENUM_ALIAS", f"Unsupported {field_name} value: {raw_val!r}")
