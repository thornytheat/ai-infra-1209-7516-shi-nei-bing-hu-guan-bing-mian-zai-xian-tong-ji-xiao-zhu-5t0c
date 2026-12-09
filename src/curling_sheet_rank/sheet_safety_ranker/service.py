"""Batch-invariant candidate sheet ranker with shifted Softmax and Helmholtz OOD guard."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Sequence

from .contracts import (
    BatchRankResult,
    CandidateScorePacket,
    RankerPolicyConfig,
    ScoredSheetEntry,
    SheetRankerError,
)


def shifted_logsumexp(logits: Sequence[float]) -> float:
    """Numerically stable log-sum-exp subtracting local maximum before exponentiation."""
    if not logits:
        raise SheetRankerError("shifted_logsumexp requires at least one logit")
    for val in logits:
        if not math.isfinite(val):
            raise SheetRankerError(f"Non-finite logit in shifted_logsumexp: {val}")
    peak = max(logits)
    acc = 0.0
    for val in logits:
        acc += math.exp(val - peak)
    return peak + math.log(acc)


def shifted_softmax(logits: Sequence[float], temperature: float = 1.0) -> list[float]:
    """Numerically stable temperature-scaled softmax safe against +/-500 extreme logits."""
    if not logits:
        return []
    if temperature <= 0.0 or not math.isfinite(temperature):
        raise SheetRankerError(f"Invalid softmax temperature: {temperature}")
    scaled = [float(x) / temperature for x in logits]
    peak = max(scaled)
    exps = [math.exp(x - peak) for x in scaled]
    denom = sum(exps)
    if denom <= 0.0 or not math.isfinite(denom):
        raise SheetRankerError("Softmax normalization denominator underflowed or overflowed")
    return [val / denom for val in exps]


def compute_helmholtz_energy(head_logits: Sequence[float], temperature: float = 1.0) -> float:
    """Helmholtz free energy E(x) = -T * logsumexp(logits / T); higher implies greater OOD risk."""
    if temperature <= 0.0 or not math.isfinite(temperature):
        raise SheetRankerError(f"Invalid energy temperature: {temperature}")
    scaled = [float(x) / temperature for x in head_logits]
    return -temperature * shifted_logsumexp(scaled)


def compute_ece(probs: Sequence[float], labels: Sequence[int], num_bins: int = 10) -> float:
    """Compute Expected Calibration Error across uniform probability bins."""
    if len(probs) != len(labels):
        raise SheetRankerError("probs and labels must have identical lengths")
    n = len(probs)
    if n == 0:
        return 0.0
    ece = 0.0
    for b in range(num_bins):
        low = b / num_bins
        high = (b + 1) / num_bins
        indices = [
            i for i, p in enumerate(probs)
            if (low <= p < high) or (b == num_bins - 1 and p == 1.0)
        ]
        if not indices:
            continue
        avg_conf = sum(probs[i] for i in indices) / len(indices)
        avg_acc = sum(labels[i] for i in indices) / len(indices)
        ece += (len(indices) / n) * abs(avg_conf - avg_acc)
    return ece


class SheetSafetyRanker:
    """Scores candidate curling sheets with batch invariance, calibration, OOD rejection, and cache."""

    def __init__(
        self,
        policy: RankerPolicyConfig | None = None,
        cache_enabled: bool = True,
    ) -> None:
        self.policy = policy or RankerPolicyConfig()
        self.cache_enabled = cache_enabled
        self._cache: dict[tuple[str, str], BatchRankResult] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    def update_policy(self, policy: RankerPolicyConfig) -> None:
        if policy.config_hash != self.policy.config_hash:
            self.invalidate_cache(policy.config_hash)
        self.policy = policy

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        cleared = len(self._cache)
        self._cache.clear()
        if new_config_hash is not None:
            self.policy = RankerPolicyConfig(
                config_hash=new_config_hash,
                temperature=self.policy.temperature,
                ood_energy_threshold=self.policy.ood_energy_threshold,
                ood_znorm_threshold=self.policy.ood_znorm_threshold,
                feature_weights=dict(self.policy.feature_weights),
            )
        return cleared

    def score_single_request(
        self,
        request_id: str,
        packets: Sequence[CandidateScorePacket],
    ) -> BatchRankResult:
        # Filter out padded/invalid slots strictly before any reduction or softmax
        valid_packets = [p for p in packets if p.valid]
        digest = self._request_digest(request_id, valid_packets)
        cache_key = (self.policy.config_hash, digest)
        if self.cache_enabled:
            cached = self._cache.get(cache_key)
            if cached is not None:
                self.cache_hits += 1
                return BatchRankResult(
                    request_id=cached.request_id,
                    config_hash=cached.config_hash,
                    ranked_entries=cached.ranked_entries,
                    ood_rejected_entries=cached.ood_rejected_entries,
                    cache_hit=True,
                )

        self.cache_misses += 1
        result = self._build_rank_result(request_id, valid_packets)
        if self.cache_enabled:
            self._cache[cache_key] = result
        return result

    def _build_rank_result(
        self,
        request_id: str,
        valid_packets: Sequence[CandidateScorePacket],
    ) -> BatchRankResult:
        if not valid_packets:
            return BatchRankResult(
                request_id=request_id,
                config_hash=self.policy.config_hash,
                ranked_entries=(),
                ood_rejected_entries=(),
                cache_hit=False,
            )

        raw_logits: list[float] = []
        energies: list[float] = []
        ood_flags: list[tuple[bool, str | None]] = []

        for pkt in valid_packets:
            logit = self._compute_packet_logit(pkt)
            # Couple telemetry stability head with quality logit so anomalous drift elevates free energy
            stability_head = 0.5 - 1.5 * pkt.z_l2_norm
            energy = compute_helmholtz_energy(
                [logit, stability_head],
                temperature=self.policy.temperature,
            )
            is_ood, reason = self._evaluate_ood(energy, pkt.z_l2_norm)
            raw_logits.append(logit)
            energies.append(energy)
            ood_flags.append((is_ood, reason))

        probs = shifted_softmax(raw_logits, temperature=self.policy.temperature)

        accepted: list[ScoredSheetEntry] = []
        rejected: list[ScoredSheetEntry] = []
        for idx, pkt in enumerate(valid_packets):
            is_ood, reason = ood_flags[idx]
            entry = ScoredSheetEntry(
                sheet_id=pkt.sheet_id,
                curl_bucket=pkt.curl_bucket,
                pebble_density_grade=pkt.pebble_density_grade,
                raw_logit=raw_logits[idx],
                calibrated_prob=probs[idx],
                helmholtz_energy=energies[idx],
                z_l2_norm=pkt.z_l2_norm,
                ood_rejected=is_ood,
                ood_reason=reason,
                pebble_age_min=pkt.pebble_age_min,
                scrape_windows=pkt.scrape_windows,
            )
            if is_ood:
                rejected.append(entry)
            else:
                accepted.append(entry)

        accepted.sort(key=lambda item: (-item.calibrated_prob, -item.raw_logit, item.sheet_id))
        rejected.sort(key=lambda item: (-item.z_l2_norm, item.sheet_id))

        return BatchRankResult(
            request_id=request_id,
            config_hash=self.policy.config_hash,
            ranked_entries=tuple(accepted),
            ood_rejected_entries=tuple(rejected),
            cache_hit=False,
        )

    def score_batch(
        self,
        batch_requests: Sequence[tuple[str, Sequence[CandidateScorePacket]]],
    ) -> list[BatchRankResult]:
        """Score multiple padded requests independently to guarantee strict batch invariance."""
        return [self.score_single_request(req_id, pkts) for req_id, pkts in batch_requests]

    def _compute_packet_logit(self, pkt: CandidateScorePacket) -> float:
        if pkt.explicit_logit is not None:
            if not math.isfinite(pkt.explicit_logit):
                raise SheetRankerError(f"Non-finite explicit_logit for {pkt.sheet_id}")
            return float(pkt.explicit_logit)
        score = float(pkt.prior_rating) + float(pkt.preference_bonus)
        for feat_name, weight in self.policy.feature_weights.items():
            score += float(weight) * float(pkt.clipped_z_features.get(feat_name, 0.0))
        if not math.isfinite(score):
            raise SheetRankerError(f"Computed non-finite logit for {pkt.sheet_id}")
        return score

    def _evaluate_ood(self, free_energy: float, z_norm: float) -> tuple[bool, str | None]:
        if z_norm > self.policy.ood_znorm_threshold:
            return True, "OOD_TELEMETRY_ZNORM"
        if free_energy > self.policy.ood_energy_threshold:
            return True, "OOD_FREE_ENERGY_BREACH"
        return False, None

    @staticmethod
    def _request_digest(request_id: str, valid_packets: Sequence[CandidateScorePacket]) -> str:
        payload = {
            "request_id": request_id,
            "packets": [
                {
                    "sheet_id": p.sheet_id,
                    "curl_bucket": p.curl_bucket,
                    "prior_rating": round(p.prior_rating, 8),
                    "preference_bonus": round(p.preference_bonus, 8),
                    "z_l2_norm": round(p.z_l2_norm, 8),
                    "clipped_z_features": {k: round(v, 8) for k, v in sorted(p.clipped_z_features.items())},
                    "explicit_logit": p.explicit_logit,
                }
                for p in valid_packets
            ],
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
