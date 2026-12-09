"""Explicit contracts and text/UTC sanitizers for skip booking context preparation."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import math
import re
from typing import Any
import unicodedata


class SkipCtxValidationError(ValueError):
    """Raised when a skip booking request cannot be normalized safely."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"[{code}] {detail}")
        self.code = code
        self.detail = detail


class SkipTier(str, Enum):
    RECREATIONAL = "recreational"
    CLUB_LEAGUE = "club_league"
    PROVINCIAL = "provincial"
    CHAMPIONSHIP = "championship"


class FrostTolerance(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class PebblePreference(str, Enum):
    FRESH_CRISP = "fresh_crisp"
    BROKEN_IN = "broken_in"
    ANY = "any"


class CurlPreference(str, Enum):
    HIGH_CURL = "high_curl"
    MODERATE_CURL = "moderate_curl"
    STRAIGHT_TRACK = "straight_track"
    ANY = "any"


ZERO_WIDTH_CHARS = ("\ufeff", "\u200b", "\u200c", "\u200d", "\u2060", "\u00a0")
UNIT_SUFFIX_RE = re.compile(r"\s*(?:ft|feet|英尺|条|组|道|c|°c|%)\s*$", re.IGNORECASE)


def sanitize_dirty_text(raw: Any) -> str:
    """Strip BOM, zero-width control chars, and normalize fullwidth glyphs via NFKC."""
    if raw is None:
        return ""
    text = str(raw)
    for zw in ZERO_WIDTH_CHARS:
        text = text.replace(zw, "")
    text = unicodedata.normalize("NFKC", text)
    return re.sub(r"\s+", " ", text).strip()


def parse_clean_float(raw: Any, field_name: str) -> float:
    """Parse numeric field after removing fullwidth digits, commas, and unit suffixes."""
    if isinstance(raw, bool):
        raise SkipCtxValidationError("BAD_NUMERIC_FIELD", f"{field_name} cannot be boolean")
    if isinstance(raw, (int, float)):
        val = float(raw)
        if not math.isfinite(val):
            raise SkipCtxValidationError("NON_FINITE_NUMBER", f"{field_name} is not finite: {raw}")
        return val
    cleaned = sanitize_dirty_text(raw).replace(",", "")
    cleaned = UNIT_SUFFIX_RE.sub("", cleaned)
    if not cleaned:
        raise SkipCtxValidationError("EMPTY_NUMERIC_FIELD", f"{field_name} is empty")
    try:
        val = float(cleaned)
    except ValueError as exc:
        raise SkipCtxValidationError("MALFORMED_NUMERIC", f"{field_name} invalid numeric value: {raw!r}") from exc
    if not math.isfinite(val):
        raise SkipCtxValidationError("NON_FINITE_NUMBER", f"{field_name} is non-finite: {raw!r}")
    return val


def parse_clean_int(raw: Any, field_name: str) -> int:
    """Parse integer count field safely from dirty string or numeric input."""
    val = parse_clean_float(raw, field_name)
    if abs(val - round(val)) > 1e-6:
        raise SkipCtxValidationError("NON_INTEGER_COUNT", f"{field_name} must be an integer, got {raw!r}")
    return int(round(val))


def parse_utc_epoch_seconds(raw: Any, field_name: str) -> int:
    """Convert ISO-8601 strings (Z or +/-HH:MM) or epoch numbers to UTC integer seconds."""
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        if not math.isfinite(float(raw)):
            raise SkipCtxValidationError("INVALID_UTC_TIMESTAMP", f"{field_name} is non-finite")
        return int(round(float(raw)))
    text = sanitize_dirty_text(raw)
    if not text:
        raise SkipCtxValidationError("MISSING_UTC_TIMESTAMP", f"{field_name} is missing")
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise SkipCtxValidationError("INVALID_UTC_TIMESTAMP", f"{field_name} invalid ISO-8601: {raw!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


@dataclass(frozen=True)
class SkipBookingContext:
    request_id: str
    skip_name: str
    team_tier: SkipTier
    frost_tolerance: FrostTolerance
    pebble_preference: PebblePreference
    min_sheet_length_ft: float
    curl_pref: CurlPreference
    target_slots: int
    session_start_utc: int
    session_end_utc: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "skip_name": self.skip_name,
            "team_tier": self.team_tier.value,
            "frost_tolerance": self.frost_tolerance.value,
            "pebble_preference": self.pebble_preference.value,
            "min_sheet_length_ft": self.min_sheet_length_ft,
            "curl_pref": self.curl_pref.value,
            "target_slots": self.target_slots,
            "session_start_utc": self.session_start_utc,
            "session_end_utc": self.session_end_utc,
        }


@dataclass(frozen=True)
class SheetCandidateSpec:
    sheet_id: str
    hall: str
    sheet_length_ft: float
    curl_bucket: str
    pebble_density_grade: str
    ice_surface_c: float
    humidity_pct: float
    hog_to_hog_sec: float
    curl_feet: float
    frost_index: float
    pebble_age_min: float
    prior_rating: float
    scrape_windows: tuple[dict[str, Any], ...] = ()
    constant_calib_offset: float = 0.0

    def feature_map(self) -> dict[str, float]:
        return {
            "ice_surface_c": self.ice_surface_c,
            "humidity_pct": self.humidity_pct,
            "hog_to_hog_sec": self.hog_to_hog_sec,
            "curl_feet": self.curl_feet,
            "frost_index": self.frost_index,
            "pebble_age_min": self.pebble_age_min,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "hall": self.hall,
            "sheet_length_ft": self.sheet_length_ft,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "ice_surface_c": self.ice_surface_c,
            "humidity_pct": self.humidity_pct,
            "hog_to_hog_sec": self.hog_to_hog_sec,
            "curl_feet": self.curl_feet,
            "frost_index": self.frost_index,
            "pebble_age_min": self.pebble_age_min,
            "prior_rating": self.prior_rating,
            "scrape_windows": list(self.scrape_windows),
            "constant_calib_offset": self.constant_calib_offset,
        }


@dataclass(frozen=True)
class PrepDiagnostic:
    record_id: str
    reason_code: str
    detail: str

    def to_dict(self) -> dict[str, str]:
        return {
            "record_id": self.record_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class PrepOutcome:
    context: SkipBookingContext
    valid_sheets: tuple[SheetCandidateSpec, ...]
    quarantined_sheets: tuple[PrepDiagnostic, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "context": self.context.to_dict(),
            "valid_sheets": [s.to_dict() for s in self.valid_sheets],
            "quarantined_sheets": [q.to_dict() for q in self.quarantined_sheets],
        }
