"""Contracts and UTC half-open interval utilities for scrape maintenance reranking."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import math
from typing import Any


class MaintenanceRerankError(ValueError):
    """Raised when maintenance windows or session boundaries are invalid."""


def normalize_utc_seconds(raw_ts: Any, label: str = "timestamp") -> int:
    """Parse ISO-8601 (Z or offset) or numeric epoch into UTC integer seconds."""
    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool):
        if not math.isfinite(float(raw_ts)):
            raise MaintenanceRerankError(f"{label} is not finite: {raw_ts}")
        return int(round(float(raw_ts)))
    text = str(raw_ts or "").strip()
    if not text:
        raise MaintenanceRerankError(f"{label} is empty")
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise MaintenanceRerankError(f"Invalid UTC timestamp for {label}: {raw_ts!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def half_open_intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """Return True iff half-open intervals [a_start, a_end) and [b_start, b_end) intersect."""
    if a_end <= a_start or b_end <= b_start:
        return False
    return a_start < b_end and b_start < a_end


@dataclass(frozen=True)
class ScrapeWindow:
    window_id: str
    sheet_id: str
    start_utc: int
    end_utc: int
    task: str = "blade_scrape"

    def __post_init__(self) -> None:
        if self.end_utc <= self.start_utc:
            raise MaintenanceRerankError(
                f"ScrapeWindow {self.window_id} invalid [start, end): [{self.start_utc}, {self.end_utc})"
            )

    @classmethod
    def from_raw(cls, sheet_id: str, raw: dict[str, Any], index: int = 0) -> ScrapeWindow:
        wid = str(raw.get("window_id") or f"{sheet_id}-mw-{index}")
        start_val = raw.get("start_utc", raw.get("start"))
        end_val = raw.get("end_utc", raw.get("end"))
        return cls(
            window_id=wid,
            sheet_id=sheet_id,
            start_utc=normalize_utc_seconds(start_val, f"{wid}.start"),
            end_utc=normalize_utc_seconds(end_val, f"{wid}.end"),
            task=str(raw.get("task", "blade_scrape")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "sheet_id": self.sheet_id,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "task": self.task,
        }


@dataclass(frozen=True)
class RerankPolicyConfig:
    config_hash: str = "default"
    scrape_buffer_seconds: int = 900
    fresh_pebble_max_age_min: float = 90.0
    fresh_pebble_bonus: float = 0.45
    near_scrape_penalty: float = 0.65

    def __post_init__(self) -> None:
        if self.scrape_buffer_seconds < 0:
            raise MaintenanceRerankError("scrape_buffer_seconds must be non-negative")
        if self.fresh_pebble_max_age_min <= 0.0:
            raise MaintenanceRerankError("fresh_pebble_max_age_min must be positive")


@dataclass(frozen=True)
class RerankCandidate:
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    base_score: float
    pebble_age_min: float
    scrape_windows: tuple[ScrapeWindow, ...] = ()


@dataclass(frozen=True)
class ExcludedSheetRecord:
    sheet_id: str
    curl_bucket: str
    reason_code: str
    conflicting_window_id: str
    window_start_utc: int
    window_end_utc: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "reason_code": self.reason_code,
            "conflicting_window_id": self.conflicting_window_id,
            "window_start_utc": self.window_start_utc,
            "window_end_utc": self.window_end_utc,
        }


@dataclass(frozen=True)
class WindowOverlapDiagnostic:
    sheet_id: str
    window_a_id: str
    window_b_id: str
    overlap_start_utc: int
    overlap_end_utc: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "sheet_id": self.sheet_id,
            "window_a_id": self.window_a_id,
            "window_b_id": self.window_b_id,
            "overlap_start_utc": self.overlap_start_utc,
            "overlap_end_utc": self.overlap_end_utc,
        }


@dataclass(frozen=True)
class RerankedSheetRecord:
    final_rank: int
    sheet_id: str
    curl_bucket: str
    pebble_density_grade: str
    base_score: float
    freshness_bonus: float
    buffer_penalty: float
    final_score: float
    near_scrape_warning: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "final_rank": self.final_rank,
            "sheet_id": self.sheet_id,
            "curl_bucket": self.curl_bucket,
            "pebble_density_grade": self.pebble_density_grade,
            "base_score": round(self.base_score, 8),
            "freshness_bonus": round(self.freshness_bonus, 8),
            "buffer_penalty": round(self.buffer_penalty, 8),
            "final_score": round(self.final_score, 8),
            "near_scrape_warning": self.near_scrape_warning,
        }


@dataclass(frozen=True)
class RerankOutcome:
    config_hash: str
    session_start_utc: int
    session_end_utc: int
    cache_hit: bool
    kept_sheets: tuple[RerankedSheetRecord, ...]
    excluded_sheets: tuple[ExcludedSheetRecord, ...]
    window_overlaps: tuple[WindowOverlapDiagnostic, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "config_hash": self.config_hash,
            "session_start_utc": self.session_start_utc,
            "session_end_utc": self.session_end_utc,
            "cache_hit": self.cache_hit,
            "kept_sheets": [s.to_dict() for s in self.kept_sheets],
            "excluded_sheets": [e.to_dict() for e in self.excluded_sheets],
            "window_overlaps": [o.to_dict() for o in self.window_overlaps],
        }
