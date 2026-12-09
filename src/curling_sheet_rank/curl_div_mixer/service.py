"""Hamilton largest-remainder quota allocation and sliding-window diversity mixer."""

from __future__ import annotations

from decimal import Decimal, ROUND_FLOOR
from typing import Mapping, Sequence

from .contracts import (
    BucketAllocation,
    CurlCandidateItem,
    DEFAULT_CURL_BUCKET_WEIGHTS,
    DiversityMixConfig,
    DiversityMixOutcome,
    MixedSlateEntry,
    QuotaPolicyError,
)


def allocate_hamilton_quotas(
    bucket_weights: Mapping[str, float | int | Decimal],
    total_slots: int,
) -> tuple[dict[str, int], dict[str, tuple[Decimal, Decimal]]]:
    """Allocate integer slot quotas via Decimal Hamilton largest-remainder with exact conservation."""
    if total_slots < 0:
        raise QuotaPolicyError(f"total_slots must be non-negative, got {total_slots}")
    if not bucket_weights:
        raise QuotaPolicyError("bucket_weights cannot be empty")

    dec_weights: dict[str, Decimal] = {}
    total_weight = Decimal("0")
    for bucket, raw_w in bucket_weights.items():
        dec_w = Decimal(str(raw_w))
        if dec_w < 0:
            raise QuotaPolicyError(f"Negative quota weight for {bucket}: {raw_w}")
        dec_weights[bucket] = dec_w
        total_weight += dec_w

    if total_weight <= 0:
        raise QuotaPolicyError("Sum of bucket_weights must be positive")

    if total_slots == 0:
        zero_quotas = {b: 0 for b in dec_weights}
        zero_details = {b: (Decimal("0"), Decimal("0")) for b in dec_weights}
        return zero_quotas, zero_details

    floors: dict[str, int] = {}
    details: dict[str, tuple[Decimal, Decimal]] = {}
    remainders: list[tuple[Decimal, str]] = []
    slot_dec = Decimal(total_slots)

    for bucket, weight in dec_weights.items():
        exact = (weight * slot_dec) / total_weight
        base = int(exact.to_integral_value(rounding=ROUND_FLOOR))
        rem = exact - Decimal(base)
        floors[bucket] = base
        details[bucket] = (exact, rem)
        remainders.append((rem, bucket))

    deficit = total_slots - sum(floors.values())
    # Tie-break deterministically by ascending bucket name after descending remainder
    remainders.sort(key=lambda pair: (-pair[0], pair[1]))
    for idx in range(deficit):
        _, target_bucket = remainders[idx]
        floors[target_bucket] += 1

    if sum(floors.values()) != total_slots:
        raise QuotaPolicyError("Hamilton allocation violated slot conservation")
    return floors, details


class CurlDiversityMixer:
    """Balances curl-speed bucket quotas and scatters adjacent sheets via sliding windows."""

    def __init__(self, config: DiversityMixConfig | None = None) -> None:
        self.config = config or DiversityMixConfig(bucket_weights=dict(DEFAULT_CURL_BUCKET_WEIGHTS))

    def update_config(self, config: DiversityMixConfig) -> None:
        self.config = config

    def mix(
        self,
        candidates: Sequence[CurlCandidateItem],
        target_slots: int,
    ) -> DiversityMixOutcome:
        if target_slots < 0:
            raise QuotaPolicyError(f"target_slots must be non-negative, got {target_slots}")

        effective_slots = min(target_slots, len(candidates))
        grouped: dict[str, list[CurlCandidateItem]] = {}
        for item in candidates:
            grouped.setdefault(item.curl_bucket, []).append(item)
        for items in grouped.values():
            items.sort(key=lambda it: (-it.score, it.sheet_id))

        active_weights: dict[str, float] = {}
        for bucket, w in self.config.bucket_weights.items():
            active_weights[bucket] = float(w)
        for bucket in grouped:
            if bucket not in active_weights:
                active_weights[bucket] = 0.05

        quotas, quota_details = allocate_hamilton_quotas(active_weights, effective_slots)
        supply_counts = {b: len(grouped.get(b, ())) for b in active_weights}
        adjusted_quotas = self._reconcile_supply_caps(quotas, supply_counts, active_weights, effective_slots)

        remaining_quota = dict(adjusted_quotas)
        cursors: dict[str, int] = {b: 0 for b in active_weights}
        selected: list[MixedSlateEntry] = []
        recent_buckets: list[str] = []
        recent_pebbles: list[str] = []
        violations = 0
        lookback = max(0, self.config.sliding_window_size - 1)

        while len(selected) < effective_slots:
            win_buckets = recent_buckets[-lookback:] if lookback > 0 else []
            last_pebble = recent_pebbles[-1] if recent_pebbles else None
            chosen_bucket, relaxed = self._pick_next_bucket(
                grouped=grouped,
                cursors=cursors,
                remaining_quota=remaining_quota,
                win_buckets=win_buckets,
                last_pebble=last_pebble,
            )
            if chosen_bucket is None:
                break
            idx = cursors[chosen_bucket]
            item = grouped[chosen_bucket][idx]
            cursors[chosen_bucket] = idx + 1
            if remaining_quota.get(chosen_bucket, 0) > 0:
                remaining_quota[chosen_bucket] -= 1
            if relaxed:
                violations += 1

            selected.append(
                MixedSlateEntry(
                    position=len(selected) + 1,
                    sheet_id=item.sheet_id,
                    curl_bucket=item.curl_bucket,
                    pebble_density_grade=item.pebble_density_grade,
                    score=item.score,
                    pebble_age_min=item.pebble_age_min,
                    diversity_relaxed=relaxed,
                    scrape_windows=item.scrape_windows,
                )
            )
            recent_buckets.append(item.curl_bucket)
            recent_pebbles.append(item.pebble_density_grade)

        allocations: list[BucketAllocation] = []
        for bucket in sorted(active_weights):
            exact_val, rem_val = quota_details[bucket]
            allocations.append(
                BucketAllocation(
                    curl_bucket=bucket,
                    weight=active_weights[bucket],
                    exact_share=f"{exact_val:.4f}",
                    remainder=f"{rem_val:.4f}",
                    allocated_quota=adjusted_quotas[bucket],
                    available_supply=supply_counts.get(bucket, 0),
                    assigned_count=cursors.get(bucket, 0),
                )
            )

        conserved = sum(adjusted_quotas.values()) == effective_slots and len(selected) == effective_slots
        return DiversityMixOutcome(
            target_slots=target_slots,
            actual_slots=len(selected),
            quotas_conserved=conserved,
            window_violations=violations,
            allocations=tuple(allocations),
            slate=tuple(selected),
        )

    def _pick_next_bucket(
        self,
        grouped: dict[str, list[CurlCandidateItem]],
        cursors: dict[str, int],
        remaining_quota: dict[str, int],
        win_buckets: list[str],
        last_pebble: str | None,
    ) -> tuple[str | None, bool]:
        available_buckets = [
            b for b, items in grouped.items() if cursors.get(b, 0) < len(items)
        ]
        if not available_buckets:
            return None, False

        def candidate_score(bucket: str, respect_quota: bool, respect_pebble: bool) -> tuple[int, float, str] | None:
            if respect_quota and remaining_quota.get(bucket, 0) <= 0:
                return None
            item = grouped[bucket][cursors[bucket]]
            if respect_pebble and last_pebble is not None and item.pebble_density_grade == last_pebble:
                return None
            if win_buckets.count(bucket) >= self.config.max_in_window:
                return None
            return (1 if remaining_quota.get(bucket, 0) > 0 else 0, item.score, bucket)

        # Tier 1: Respect quota, sliding window, and pebble-grade alternation
        tier1 = [
            (candidate_score(b, True, True), b)
            for b in available_buckets
            if candidate_score(b, True, True) is not None
        ]
        if tier1:
            tier1.sort(key=lambda pair: (-pair[0][0], -pair[0][1], pair[0][2]))
            return tier1[0][1], False

        # Tier 2: Respect quota and sliding window (relax pebble-grade alternation)
        tier2 = [
            (candidate_score(b, True, False), b)
            for b in available_buckets
            if candidate_score(b, True, False) is not None
        ]
        if tier2:
            tier2.sort(key=lambda pair: (-pair[0][0], -pair[0][1], pair[0][2]))
            return tier2[0][1], False

        # Tier 3: Any bucket honoring sliding window even if quota was already exhausted
        tier3 = [
            (candidate_score(b, False, False), b)
            for b in available_buckets
            if candidate_score(b, False, False) is not None
        ]
        if tier3:
            tier3.sort(key=lambda pair: (-pair[0][0], -pair[0][1], pair[0][2]))
            return tier3[0][1], False

        # Tier 4: Supply exhausted -> must relax sliding window constraint explicitly
        fallback = sorted(
            available_buckets,
            key=lambda b: (
                -1 if remaining_quota.get(b, 0) > 0 else 0,
                -grouped[b][cursors[b]].score,
                b,
            ),
        )
        return fallback[0], True

    @staticmethod
    def _reconcile_supply_caps(
        quotas: dict[str, int],
        supply: dict[str, int],
        weights: dict[str, float],
        target_slots: int,
    ) -> dict[str, int]:
        capped = {b: min(q, supply.get(b, 0)) for b, q in quotas.items()}
        shortfall = target_slots - sum(capped.values())
        if shortfall <= 0:
            return capped

        eligible = sorted(
            (b for b in capped if supply.get(b, 0) > capped[b]),
            key=lambda b: (-weights.get(b, 0.0), b),
        )
        while shortfall > 0 and eligible:
            progressed = False
            for b in list(eligible):
                if shortfall == 0:
                    break
                if capped[b] < supply.get(b, 0):
                    capped[b] += 1
                    shortfall -= 1
                    progressed = True
            if not progressed:
                break
        return capped
