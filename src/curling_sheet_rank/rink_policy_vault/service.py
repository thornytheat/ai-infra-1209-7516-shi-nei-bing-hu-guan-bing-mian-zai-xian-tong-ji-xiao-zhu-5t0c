"""SQLite WAL optimistic-lock policy vault coordinating downstream cache invalidation."""

from __future__ import annotations

from typing import Any

from curling_sheet_rank.curling_rank_ledger.service import CurlingRankLedger
from curling_sheet_rank.rink_wal_store import RinkWalStore, StoredPolicyRevision
from curling_sheet_rank.scrape_maint_rerank.service import ScrapeMaintenanceReranker
from curling_sheet_rank.sheet_safety_ranker.service import SheetSafetyRanker

from .contracts import (
    PolicyMutationReceipt,
    RinkPolicySnapshot,
    validate_policy_payload,
)


DOWNSTREAM_CACHE_TARGETS: tuple[str, ...] = (
    "sheet_safety_ranker",
    "scrape_maint_rerank",
    "curling_rank_ledger",
)


class RinkPolicyVault:
    """Manages policy publish/rollback under WAL BEGIN IMMEDIATE and broadcasts cache invalidation."""

    def __init__(
        self,
        store: RinkWalStore,
        seed_policy: dict[str, Any] | None = None,
        safety_ranker: SheetSafetyRanker | None = None,
        maint_reranker: ScrapeMaintenanceReranker | None = None,
        rank_ledger: CurlingRankLedger | None = None,
    ) -> None:
        self.store = store
        self.safety_ranker = safety_ranker
        self.maint_reranker = maint_reranker
        self.rank_ledger = rank_ledger
        if seed_policy is not None:
            validated = validate_policy_payload(seed_policy)
            self.store.ensure_seed_policy(validated, note="initial_seed")

    def attach_observers(
        self,
        safety_ranker: SheetSafetyRanker | None = None,
        maint_reranker: ScrapeMaintenanceReranker | None = None,
        rank_ledger: CurlingRankLedger | None = None,
    ) -> None:
        if safety_ranker is not None:
            self.safety_ranker = safety_ranker
        if maint_reranker is not None:
            self.maint_reranker = maint_reranker
        if rank_ledger is not None:
            self.rank_ledger = rank_ledger

    def get_active_policy(self) -> RinkPolicySnapshot | None:
        rev = self.store.fetch_active_policy()
        if rev is None:
            return None
        return self._to_snapshot(rev)

    def list_history(self) -> list[RinkPolicySnapshot]:
        return [self._to_snapshot(rev) for rev in self.store.list_policy_revisions()]

    def publish_policy(
        self,
        expected_version: int,
        new_payload: dict[str, Any],
        note: str = "policy_publish",
    ) -> PolicyMutationReceipt:
        current = self.store.fetch_active_policy()
        prev_ver = current.version if current is not None else 0
        validated = validate_policy_payload(new_payload)
        rev = self.store.publish_policy(
            expected_version=expected_version,
            payload=validated,
            note=note,
        )
        invalidated, epoch_counts = self._broadcast_invalidation(rev.config_hash)
        return PolicyMutationReceipt(
            action="publish",
            previous_version=prev_ver,
            active_snapshot=self._to_snapshot(rev),
            invalidated_caches=invalidated,
            epoch_counts=epoch_counts,
        )

    def rollback_policy(
        self,
        expected_version: int,
        target_version: int,
        note: str = "policy_rollback",
    ) -> PolicyMutationReceipt:
        current = self.store.fetch_active_policy()
        prev_ver = current.version if current is not None else 0
        rev = self.store.rollback_policy(
            expected_version=expected_version,
            target_version=target_version,
            note=note,
        )
        invalidated, epoch_counts = self._broadcast_invalidation(rev.config_hash)
        return PolicyMutationReceipt(
            action="rollback",
            previous_version=prev_ver,
            active_snapshot=self._to_snapshot(rev),
            invalidated_caches=invalidated,
            epoch_counts=epoch_counts,
        )

    def _broadcast_invalidation(self, new_config_hash: str) -> tuple[tuple[str, ...], dict[str, int]]:
        invalidated: list[str] = []
        if self.safety_ranker is not None:
            self.safety_ranker.invalidate_cache(new_config_hash)
            invalidated.append("sheet_safety_ranker")
        else:
            invalidated.append("sheet_safety_ranker")

        if self.maint_reranker is not None:
            self.maint_reranker.invalidate_cache(new_config_hash)
            invalidated.append("scrape_maint_rerank")
        else:
            invalidated.append("scrape_maint_rerank")

        if self.rank_ledger is not None:
            self.rank_ledger.invalidate_cache(new_config_hash)
            invalidated.append("curling_rank_ledger")
        else:
            invalidated.append("curling_rank_ledger")

        epoch_counts = self.store.record_cache_epochs(list(DOWNSTREAM_CACHE_TARGETS), new_config_hash)
        return tuple(invalidated), epoch_counts

    def _to_snapshot(self, rev: StoredPolicyRevision) -> RinkPolicySnapshot:
        return RinkPolicySnapshot(
            version=rev.version,
            policy_id=rev.policy_id,
            config_hash=rev.config_hash,
            payload=rev.payload,
            note=rev.note,
            created_utc=rev.created_utc,
            degraded_storage=self.store.degraded_storage,
            fallback_reason=self.store.fallback_reason,
        )
