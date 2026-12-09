"""Service for UTC half-open scrape maintenance exclusion and freshness reranking."""

from __future__ import annotations

import hashlib
import json
from typing import Sequence

from .contracts import (
    ExcludedSheetRecord,
    MaintenanceRerankError,
    RerankCandidate,
    RerankOutcome,
    RerankPolicyConfig,
    RerankedSheetRecord,
    ScrapeWindow,
    WindowOverlapDiagnostic,
    half_open_intervals_overlap,
)


def detect_window_overlaps(windows: Sequence[ScrapeWindow]) -> list[WindowOverlapDiagnostic]:
    """Detect pairwise intersecting half-open maintenance windows on the same sheet."""
    by_sheet: dict[str, list[ScrapeWindow]] = {}
    for win in windows:
        by_sheet.setdefault(win.sheet_id, []).append(win)

    overlaps: list[WindowOverlapDiagnostic] = []
    for sheet_id in sorted(by_sheet):
        sheet_wins = sorted(by_sheet[sheet_id], key=lambda w: (w.start_utc, w.end_utc, w.window_id))
        for i in range(len(sheet_wins)):
            wa = sheet_wins[i]
            for j in range(i + 1, len(sheet_wins)):
                wb = sheet_wins[j]
                if half_open_intervals_overlap(wa.start_utc, wa.end_utc, wb.start_utc, wb.end_utc):
                    overlaps.append(
                        WindowOverlapDiagnostic(
                            sheet_id=sheet_id,
                            window_a_id=wa.window_id,
                            window_b_id=wb.window_id,
                            overlap_start_utc=max(wa.start_utc, wb.start_utc),
                            overlap_end_utc=min(wa.end_utc, wb.end_utc),
                        )
                    )
    return overlaps


class ScrapeMaintenanceReranker:
    """Excludes sheets intersecting UTC half-open [start, end) scrape windows and reranks."""

    def __init__(
        self,
        policy: RerankPolicyConfig | None = None,
        cache_enabled: bool = True,
    ) -> None:
        self.policy = policy or RerankPolicyConfig()
        self.cache_enabled = cache_enabled
        self._cache: dict[tuple[str, str], RerankOutcome] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    def update_policy(self, policy: RerankPolicyConfig) -> None:
        if policy.config_hash != self.policy.config_hash:
            self.invalidate_cache(policy.config_hash)
        self.policy = policy

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        cleared = len(self._cache)
        self._cache.clear()
        if new_config_hash is not None:
            self.policy = RerankPolicyConfig(
                config_hash=new_config_hash,
                scrape_buffer_seconds=self.policy.scrape_buffer_seconds,
                fresh_pebble_max_age_min=self.policy.fresh_pebble_max_age_min,
                fresh_pebble_bonus=self.policy.fresh_pebble_bonus,
                near_scrape_penalty=self.policy.near_scrape_penalty,
            )
        return cleared

    def rerank(
        self,
        candidates: Sequence[RerankCandidate],
        session_start_utc: int,
        session_end_utc: int,
        prefer_fresh_pebble: bool = True,
    ) -> RerankOutcome:
        if session_end_utc <= session_start_utc:
            raise MaintenanceRerankError(
                f"Invalid session window [{session_start_utc}, {session_end_utc})"
            )

        digest = self._input_digest(candidates, session_start_utc, session_end_utc, prefer_fresh_pebble)
        cache_key = (self.policy.config_hash, digest)
        if self.cache_enabled:
            cached = self._cache.get(cache_key)
            if cached is not None:
                self.cache_hits += 1
                return RerankOutcome(
                    config_hash=cached.config_hash,
                    session_start_utc=cached.session_start_utc,
                    session_end_utc=cached.session_end_utc,
                    cache_hit=True,
                    kept_sheets=cached.kept_sheets,
                    excluded_sheets=cached.excluded_sheets,
                    window_overlaps=cached.window_overlaps,
                )

        self.cache_misses += 1
        outcome = self._build_outcome(
            candidates,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
            prefer_fresh_pebble=prefer_fresh_pebble,
        )
        if self.cache_enabled:
            self._cache[cache_key] = outcome
        return outcome

    def _build_outcome(
        self,
        candidates: Sequence[RerankCandidate],
        *,
        session_start_utc: int,
        session_end_utc: int,
        prefer_fresh_pebble: bool,
    ) -> RerankOutcome:
        all_windows = [w for cand in candidates for w in cand.scrape_windows]
        overlaps = tuple(detect_window_overlaps(all_windows))

        kept_raw: list[tuple[RerankCandidate, float, float, float, bool]] = []
        excluded: list[ExcludedSheetRecord] = []

        for cand in candidates:
            blocking = self._find_blocking_window(cand.scrape_windows, session_start_utc, session_end_utc)
            if blocking is not None:
                excluded.append(
                    ExcludedSheetRecord(
                        sheet_id=cand.sheet_id,
                        curl_bucket=cand.curl_bucket,
                        reason_code="SCRAPE_WINDOW_CONFLICT",
                        conflicting_window_id=blocking.window_id,
                        window_start_utc=blocking.start_utc,
                        window_end_utc=blocking.end_utc,
                    )
                )
                continue

            fresh_bonus = self._compute_freshness_bonus(cand.pebble_age_min, prefer_fresh_pebble)
            near_penalty, near_warn = self._compute_near_scrape_penalty(
                cand.scrape_windows, session_end_utc
            )
            final_score = cand.base_score + fresh_bonus - near_penalty
            kept_raw.append((cand, fresh_bonus, near_penalty, final_score, near_warn))

        kept_raw.sort(key=lambda row: (-row[3], -row[0].base_score, row[0].sheet_id))
        kept_records = tuple(
            RerankedSheetRecord(
                final_rank=idx + 1,
                sheet_id=cand.sheet_id,
                curl_bucket=cand.curl_bucket,
                pebble_density_grade=cand.pebble_density_grade,
                base_score=cand.base_score,
                freshness_bonus=fresh_bonus,
                buffer_penalty=near_penalty,
                final_score=final_score,
                near_scrape_warning=near_warn,
            )
            for idx, (cand, fresh_bonus, near_penalty, final_score, near_warn) in enumerate(kept_raw)
        )

        return RerankOutcome(
            config_hash=self.policy.config_hash,
            session_start_utc=session_start_utc,
            session_end_utc=session_end_utc,
            cache_hit=False,
            kept_sheets=kept_records,
            excluded_sheets=tuple(excluded),
            window_overlaps=overlaps,
        )

    @staticmethod
    def _find_blocking_window(
        windows: Sequence[ScrapeWindow],
        session_start_utc: int,
        session_end_utc: int,
    ) -> ScrapeWindow | None:
        ordered = sorted(windows, key=lambda w: (w.start_utc, w.end_utc, w.window_id))
        for win in ordered:
            if half_open_intervals_overlap(session_start_utc, session_end_utc, win.start_utc, win.end_utc):
                return win
        return None

    def _compute_freshness_bonus(self, pebble_age_min: float, prefer_fresh_pebble: bool) -> float:
        if not prefer_fresh_pebble:
            return 0.0
        if pebble_age_min < 0.0:
            pebble_age_min = 0.0
        max_age = self.policy.fresh_pebble_max_age_min
        if pebble_age_min >= max_age:
            return 0.0
        ratio = 1.0 - (pebble_age_min / max_age)
        return self.policy.fresh_pebble_bonus * ratio

    def _compute_near_scrape_penalty(
        self,
        windows: Sequence[ScrapeWindow],
        session_end_utc: int,
    ) -> tuple[float, bool]:
        buf = self.policy.scrape_buffer_seconds
        if buf <= 0:
            return 0.0, False
        for win in windows:
            gap = win.start_utc - session_end_utc
            if 0 <= gap < buf:
                scale = 1.0 - (gap / buf) * 0.5
                return self.policy.near_scrape_penalty * scale, True
        return 0.0, False

    @staticmethod
    def _input_digest(
        candidates: Sequence[RerankCandidate],
        session_start_utc: int,
        session_end_utc: int,
        prefer_fresh_pebble: bool,
    ) -> str:
        payload = {
            "session_start_utc": session_start_utc,
            "session_end_utc": session_end_utc,
            "prefer_fresh_pebble": prefer_fresh_pebble,
            "candidates": [
                {
                    "sheet_id": c.sheet_id,
                    "base_score": round(c.base_score, 8),
                    "pebble_age_min": round(c.pebble_age_min, 4),
                    "windows": [w.to_dict() for w in c.scrape_windows],
                }
                for c in candidates
            ],
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
