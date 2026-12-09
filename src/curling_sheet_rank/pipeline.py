"""End-to-end orchestrator wiring all eight curling sheet ranking subsystems."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .curl_div_mixer import CurlCandidateItem, CurlDiversityMixer, DiversityMixConfig
from .curling_rank_ledger import CurlingRankLedger
from .pebble_welford_norm import IceStatsSnapshot, PebbleWelfordNormalizer
from .rink_eval_suite import RinkEvalSuite
from .rink_policy_vault import RinkPolicyVault
from .rink_wal_store import RinkWalStore
from .scrape_maint_rerank import (
    MaintenanceRerankError,
    RerankCandidate,
    RerankPolicyConfig,
    ScrapeMaintenanceReranker,
    ScrapeWindow,
)
from .sheet_safety_ranker import (
    CandidateScorePacket,
    RankerPolicyConfig,
    SheetSafetyRanker,
)
from .skip_ctx_prep import (
    CurlPreference,
    PebblePreference,
    PrepDiagnostic,
    SheetCandidateSpec,
    SkipBookingContext,
    SkipContextPreparer,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


DEFAULT_POLICY_FILE = _repo_root() / "configs" / "rink_policy.json"
DEFAULT_SEED_FILE = _repo_root() / "configs" / "ice_sheets_seed.json"
DEFAULT_SAMPLE_DIR = _repo_root() / "sample_data"


class CurlingSheetOrchestrator:
    """Coordinates intake, Welford norm, safety ranker, scrape reranker, diversity mix, and ledger."""

    def __init__(
        self,
        db_path: str | Path = "/tmp/curling_sheet_rank/rink_state.sqlite",
        policy_path: str | Path | None = None,
        seed_path: str | Path | None = None,
    ) -> None:
        self.policy_path = Path(policy_path) if policy_path else DEFAULT_POLICY_FILE
        self.seed_path = Path(seed_path) if seed_path else DEFAULT_SEED_FILE
        seed_policy = self._load_json(self.policy_path)

        self.store = RinkWalStore(db_path)
        self.preparer = SkipContextPreparer()
        self.normalizer = PebbleWelfordNormalizer()
        self.ranker = SheetSafetyRanker()
        self.mixer = CurlDiversityMixer()
        self.reranker = ScrapeMaintenanceReranker()
        self.ledger = CurlingRankLedger(self.store)
        self.vault = RinkPolicyVault(
            store=self.store,
            seed_policy=seed_policy,
            safety_ranker=self.ranker,
            maint_reranker=self.reranker,
            rank_ledger=self.ledger,
        )
        self.eval_suite = RinkEvalSuite()
        self._sync_active_policy_and_baseline()

    @staticmethod
    def _load_json(path: Path) -> dict[str, Any]:
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"Expected JSON object in {path}")
        return data

    def _sync_active_policy_and_baseline(self) -> None:
        snap = self.vault.get_active_policy()
        if snap is None:
            return
        payload = snap.payload
        config_hash = snap.config_hash

        self.ranker.update_policy(
            RankerPolicyConfig(
                config_hash=config_hash,
                temperature=float(payload.get("temperature", 1.25)),
                ood_energy_threshold=float(payload.get("ood_energy_threshold", 5.5)),
                ood_znorm_threshold=float(payload.get("ood_znorm_threshold", 4.8)),
                feature_weights=dict(payload.get("feature_weights", {})),
            )
        )
        self.mixer.update_config(
            DiversityMixConfig(
                bucket_weights=dict(payload.get("curl_bucket_weights", {"balanced_med": 1.0})),
                sliding_window_size=int(payload.get("sliding_window_size", 3)),
                max_in_window=int(payload.get("max_consecutive_same_curl", 1)),
            )
        )
        self.reranker.update_policy(
            RerankPolicyConfig(
                config_hash=config_hash,
                scrape_buffer_seconds=int(payload.get("scrape_buffer_seconds", 900)),
                fresh_pebble_max_age_min=float(payload.get("fresh_pebble_max_age_min", 90.0)),
                fresh_pebble_bonus=float(payload.get("fresh_pebble_bonus", 0.45)),
                near_scrape_penalty=float(payload.get("near_scrape_penalty", 0.65)),
            )
        )
        self.ledger.active_config_hash = config_hash

        baseline_rows = payload.get("baseline_telemetry")
        if isinstance(baseline_rows, list) and baseline_rows:
            saved = self.store.load_baseline("default_ice_telemetry")
            if saved is not None and saved.get("config_hash") == config_hash:
                self.normalizer.load_snapshot(IceStatsSnapshot.from_dict(saved["stats"]))
            else:
                stats_snap = self.normalizer.fit(baseline_rows)
                self.store.save_baseline("default_ice_telemetry", config_hash, stats_snap.to_dict())
        elif not self.normalizer.is_fitted:
            seed = self._load_json(self.seed_path)
            sheets = seed.get("sheets", [])
            if sheets:
                stats_snap = self.normalizer.fit(sheets)
                self.store.save_baseline("default_ice_telemetry", config_hash, stats_snap.to_dict())

    def rank_sheets(
        self,
        raw_request: dict[str, Any],
        raw_sheets: list[dict[str, Any]],
        persist_ledger: bool = True,
    ) -> dict[str, Any]:
        self._sync_active_policy_and_baseline()
        active_policy = self.vault.get_active_policy()
        config_hash = active_policy.config_hash if active_policy else "default"

        prep_outcome = self.preparer.prepare(raw_request, raw_sheets)
        ctx = prep_outcome.context

        feature_rows = [sheet.feature_map() for sheet in prep_outcome.valid_sheets]
        norm_rows = self.normalizer.transform_batch(feature_rows) if feature_rows else []

        packets: list[CandidateScorePacket] = []
        sheet_by_id: dict[str, SheetCandidateSpec] = {}
        for sheet, norm in zip(prep_outcome.valid_sheets, norm_rows):
            sheet_by_id[sheet.sheet_id] = sheet
            bonus = self._compute_preference_bonus(ctx, sheet)
            packets.append(
                CandidateScorePacket(
                    sheet_id=sheet.sheet_id,
                    curl_bucket=sheet.curl_bucket,
                    pebble_density_grade=sheet.pebble_density_grade,
                    prior_rating=sheet.prior_rating,
                    clipped_z_features=norm.clipped_z_features,
                    z_l2_norm=norm.z_l2_norm,
                    preference_bonus=bonus,
                    pebble_age_min=sheet.pebble_age_min,
                    scrape_windows=sheet.scrape_windows,
                    valid=True,
                )
            )

        rank_result = self.ranker.score_single_request(ctx.request_id, packets)

        rerank_candidates: list[RerankCandidate] = []
        malformed_windows: list[PrepDiagnostic] = []
        for entry in rank_result.ranked_entries:
            parsed_wins: list[ScrapeWindow] = []
            for idx, raw_win in enumerate(entry.scrape_windows):
                try:
                    parsed_wins.append(ScrapeWindow.from_raw(entry.sheet_id, raw_win, index=idx))
                except MaintenanceRerankError as exc:
                    malformed_windows.append(
                        PrepDiagnostic(
                            record_id=entry.sheet_id,
                            reason_code="BAD_SCRAPE_WINDOW",
                            detail=str(exc),
                        )
                    )
            rerank_candidates.append(
                RerankCandidate(
                    sheet_id=entry.sheet_id,
                    curl_bucket=entry.curl_bucket,
                    pebble_density_grade=entry.pebble_density_grade,
                    base_score=entry.calibrated_prob + entry.raw_logit * 0.25,
                    pebble_age_min=entry.pebble_age_min,
                    scrape_windows=tuple(parsed_wins),
                )
            )

        prefer_fresh = ctx.pebble_preference != PebblePreference.BROKEN_IN
        rerank_outcome = self.reranker.rerank(
            candidates=rerank_candidates,
            session_start_utc=ctx.session_start_utc,
            session_end_utc=ctx.session_end_utc,
            prefer_fresh_pebble=prefer_fresh,
        )

        reranked_by_id = {rec.sheet_id: rec for rec in rerank_outcome.kept_sheets}
        mix_inputs = [
            CurlCandidateItem(
                sheet_id=rec.sheet_id,
                curl_bucket=rec.curl_bucket,
                pebble_density_grade=rec.pebble_density_grade,
                score=rec.final_score,
                pebble_age_min=sheet_by_id[rec.sheet_id].pebble_age_min,
                scrape_windows=sheet_by_id[rec.sheet_id].scrape_windows,
            )
            for rec in rerank_outcome.kept_sheets
        ]
        mix_outcome = self.mixer.mix(mix_inputs, target_slots=ctx.target_slots)

        final_slate: list[dict[str, Any]] = []
        for slate_item in mix_outcome.slate:
            rr = reranked_by_id[slate_item.sheet_id]
            raw_spec = sheet_by_id[slate_item.sheet_id]
            final_slate.append(
                {
                    "position": slate_item.position,
                    "sheet_id": slate_item.sheet_id,
                    "hall": raw_spec.hall,
                    "curl_bucket": slate_item.curl_bucket,
                    "pebble_density_grade": slate_item.pebble_density_grade,
                    "sheet_length_ft": raw_spec.sheet_length_ft,
                    "final_score": round(rr.final_score, 6),
                    "freshness_bonus": round(rr.freshness_bonus, 6),
                    "buffer_penalty": round(rr.buffer_penalty, 6),
                    "near_scrape_warning": rr.near_scrape_warning,
                    "diversity_relaxed": slate_item.diversity_relaxed,
                }
            )

        excluded_all: list[dict[str, Any]] = []
        for q in prep_outcome.quarantined_sheets:
            excluded_all.append({"sheet_id": q.record_id, "stage": "prep", "reason_code": q.reason_code, "detail": q.detail})
        for ood in rank_result.ood_rejected_entries:
            excluded_all.append(
                {
                    "sheet_id": ood.sheet_id,
                    "stage": "safety_ranker",
                    "reason_code": ood.ood_reason,
                    "z_l2_norm": round(ood.z_l2_norm, 4),
                    "helmholtz_energy": round(ood.helmholtz_energy, 4),
                }
            )
        for ex in rerank_outcome.excluded_sheets:
            item = ex.to_dict()
            item["stage"] = "scrape_maint_rerank"
            excluded_all.append(item)

        diagnostics = {
            "policy_version": active_policy.version if active_policy else 0,
            "config_hash": config_hash,
            "degraded_storage": self.store.degraded_storage,
            "fallback_reason": self.store.fallback_reason,
            "quotas_conserved": mix_outcome.quotas_conserved,
            "window_violations": mix_outcome.window_violations,
            "window_overlaps": [ov.to_dict() for ov in rerank_outcome.window_overlaps],
            "malformed_windows": [m.to_dict() for m in malformed_windows],
            "ranker_cache_hit": rank_result.cache_hit,
            "reranker_cache_hit": rerank_outcome.cache_hit,
        }

        ledger_entry = None
        if persist_ledger:
            ledger_entry = self.ledger.record_ranking(
                request_id=ctx.request_id,
                config_hash=config_hash,
                slate=final_slate,
                excluded=excluded_all,
                diagnostics=diagnostics,
            )

        return {
            "request": ctx.to_dict(),
            "policy_version": active_policy.version if active_policy else 0,
            "config_hash": config_hash,
            "slate": final_slate,
            "excluded": excluded_all,
            "quota_allocations": [a.to_dict() for a in mix_outcome.allocations],
            "diagnostics": diagnostics,
            "ledger_entry_hash": ledger_entry["entry_hash"] if ledger_entry else None,
        }

    def run_demo(self) -> dict[str, Any]:
        seed = self._load_json(self.seed_path)
        return self.rank_sheets(seed["default_request"], seed["sheets"])

    def run_degraded_demo(self) -> dict[str, Any]:
        dirty_reqs = self._load_json(DEFAULT_SAMPLE_DIR / "dirty_skip_requests.json")
        dirty_sheets = self._load_json(DEFAULT_SAMPLE_DIR / "dirty_sheet_telemetry.json")
        request_reports: list[dict[str, Any]] = []
        rejected_requests: list[dict[str, Any]] = []
        for idx, raw_req in enumerate(dirty_reqs.get("requests", [])):
            try:
                res = self.rank_sheets(raw_req, dirty_sheets.get("sheets", []))
                request_reports.append(res)
            except Exception as exc:
                rejected_requests.append(
                    {
                        "index": idx,
                        "request_id": str(raw_req.get("request_id", "")),
                        "error_code": getattr(exc, "code", type(exc).__name__),
                        "detail": str(exc),
                    }
                )
        return {
            "scenario": "degraded_dirty_intake",
            "processed_requests": request_reports,
            "rejected_requests": rejected_requests,
            "ledger_verification": self.ledger.verify_chain().to_dict(),
        }

    def evaluate_benchmark(self, eval_payload: dict[str, Any] | None = None) -> dict[str, Any]:
        data = eval_payload if eval_payload is not None else self._load_json(DEFAULT_SAMPLE_DIR / "curling_eval_bench.json")
        cutoff_k = int(data.get("k", 4))
        queries = data.get("queries", [])
        report = self.eval_suite.evaluate_dataset(queries, cutoff_k=cutoff_k)
        return report.to_dict()

    @staticmethod
    def _compute_preference_bonus(ctx: SkipBookingContext, sheet: SheetCandidateSpec) -> float:
        bonus = 0.0
        if ctx.curl_pref == CurlPreference.HIGH_CURL and sheet.curl_bucket == "swing_fast":
            bonus += 0.35
        elif ctx.curl_pref == CurlPreference.MODERATE_CURL and sheet.curl_bucket == "balanced_med":
            bonus += 0.35
        elif ctx.curl_pref == CurlPreference.STRAIGHT_TRACK and sheet.curl_bucket == "straight_fast":
            bonus += 0.35

        if ctx.pebble_preference == PebblePreference.FRESH_CRISP and sheet.pebble_density_grade in {"crisp_fresh", "fine"}:
            bonus += 0.20
        elif ctx.pebble_preference == PebblePreference.BROKEN_IN and sheet.pebble_density_grade in {"balanced", "coarse"}:
            bonus += 0.15
        return bonus
