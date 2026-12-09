"""Offline evaluation metrics with explicit EMPTY_RELEVANT_SET, EMPTY_PREDICTIONS, ALL_NEGATIVE_BUCKET."""

from __future__ import annotations

import math
from typing import Any, Sequence

from .contracts import (
    BucketCounts,
    EvalQueryCase,
    EvalSuiteError,
    QueryEvalMetrics,
    RinkEvalReport,
)


def compute_intra_list_diversity(buckets: Sequence[str], cutoff_k: int) -> float:
    """Pairwise dissimilarity across curl_bucket labels in top-k slate; 0.0 for <=1 items."""
    top = list(buckets[:cutoff_k])
    n = len(top)
    if n < 2:
        return 0.0
    total_pairs = n * (n - 1) // 2
    diff_pairs = 0
    for i in range(n):
        for j in range(i + 1, n):
            if top[i] != top[j]:
                diff_pairs += 1
    return diff_pairs / total_pairs


def compute_ndcg_at_k(predicted_ids: Sequence[str], relevant_set: set[str], cutoff_k: int) -> float:
    """Compute binary-relevance NDCG@k assuming non-empty relevant_set."""
    if not relevant_set or cutoff_k <= 0:
        return 0.0
    top_preds = predicted_ids[:cutoff_k]
    dcg = 0.0
    for rank_idx, item_id in enumerate(top_preds):
        if item_id in relevant_set:
            dcg += 1.0 / math.log2(rank_idx + 2)
    ideal_hits = min(len(relevant_set), cutoff_k)
    idcg = sum(1.0 / math.log2(idx + 2) for idx in range(ideal_hits))
    if idcg <= 0.0:
        return 0.0
    return dcg / idcg


def compute_mrr(predicted_ids: Sequence[str], relevant_set: set[str]) -> float:
    """Compute Mean Reciprocal Rank for a single query without rank cutoff."""
    if not relevant_set:
        return 0.0
    for idx, item_id in enumerate(predicted_ids):
        if item_id in relevant_set:
            return 1.0 / (idx + 1)
    return 0.0


def compute_calibration_ece(probs: Sequence[float], labels: Sequence[int], bins: int = 10) -> float | None:
    if not probs or len(probs) != len(labels):
        return None
    total = len(probs)
    ece = 0.0
    for b in range(bins):
        lo = b / bins
        hi = (b + 1) / bins
        bucket_idx = [
            i for i, p in enumerate(probs)
            if (lo <= p < hi) or (b == bins - 1 and p == 1.0)
        ]
        if not bucket_idx:
            continue
        conf = sum(probs[i] for i in bucket_idx) / len(bucket_idx)
        acc = sum(labels[i] for i in bucket_idx) / len(bucket_idx)
        ece += (len(bucket_idx) / total) * abs(conf - acc)
    return ece


class RinkEvalSuite:
    """Evaluates curling sheet ranking slates while isolating empty/all-negative edge buckets."""

    def evaluate_case(self, case: EvalQueryCase, cutoff_k: int = 5) -> QueryEvalMetrics:
        if cutoff_k <= 0:
            raise EvalSuiteError(f"cutoff_k must be >= 1, got {cutoff_k}")

        rel_set = set(case.relevant_ids)
        top_preds = list(case.predicted_ids[:cutoff_k])
        ild = compute_intra_list_diversity(case.predicted_buckets, cutoff_k)

        if not rel_set:
            return QueryEvalMetrics(
                query_id=case.query_id,
                status_code="EMPTY_RELEVANT_SET",
                ndcg_at_k=None,
                mrr=None,
                recall_at_k=None,
                intra_list_diversity=ild,
                hit_count=0,
            )

        if not case.predicted_ids:
            return QueryEvalMetrics(
                query_id=case.query_id,
                status_code="EMPTY_PREDICTIONS",
                ndcg_at_k=0.0,
                mrr=0.0,
                recall_at_k=0.0,
                intra_list_diversity=0.0,
                hit_count=0,
            )

        hits = sum(1 for item in top_preds if item in rel_set)
        if hits == 0:
            full_mrr = compute_mrr(case.predicted_ids, rel_set)
            return QueryEvalMetrics(
                query_id=case.query_id,
                status_code="ALL_NEGATIVE_BUCKET",
                ndcg_at_k=0.0,
                mrr=full_mrr,
                recall_at_k=0.0,
                intra_list_diversity=ild,
                hit_count=0,
            )

        ndcg = compute_ndcg_at_k(case.predicted_ids, rel_set, cutoff_k)
        mrr = compute_mrr(case.predicted_ids, rel_set)
        recall = hits / len(rel_set)
        return QueryEvalMetrics(
            query_id=case.query_id,
            status_code="OK",
            ndcg_at_k=ndcg,
            mrr=mrr,
            recall_at_k=recall,
            intra_list_diversity=ild,
            hit_count=hits,
        )

    def evaluate_dataset(
        self,
        cases: Sequence[EvalQueryCase | dict[str, Any]],
        cutoff_k: int = 5,
    ) -> RinkEvalReport:
        if cutoff_k <= 0:
            raise EvalSuiteError(f"cutoff_k must be >= 1, got {cutoff_k}")

        parsed_cases = [
            c if isinstance(c, EvalQueryCase) else EvalQueryCase.from_dict(c) for c in cases
        ]
        per_query: list[QueryEvalMetrics] = []
        empty_rel = 0
        empty_pred = 0
        all_neg = 0
        ndcgs: list[float] = []
        mrrs: list[float] = []
        recalls: list[float] = []
        ilds: list[float] = []
        all_probs: list[float] = []
        all_labels: list[int] = []

        for case in parsed_cases:
            metrics = self.evaluate_case(case, cutoff_k=cutoff_k)
            per_query.append(metrics)
            ilds.append(metrics.intra_list_diversity)

            if metrics.status_code == "EMPTY_RELEVANT_SET":
                empty_rel += 1
            elif metrics.status_code == "EMPTY_PREDICTIONS":
                empty_pred += 1
                ndcgs.append(0.0)
                mrrs.append(0.0)
                recalls.append(0.0)
            elif metrics.status_code == "ALL_NEGATIVE_BUCKET":
                all_neg += 1
                ndcgs.append(0.0)
                mrrs.append(metrics.mrr or 0.0)
                recalls.append(0.0)
            else:
                ndcgs.append(metrics.ndcg_at_k or 0.0)
                mrrs.append(metrics.mrr or 0.0)
                recalls.append(metrics.recall_at_k or 0.0)

            if case.calibrated_probs and len(case.calibrated_probs) == len(case.binary_labels):
                all_probs.extend(case.calibrated_probs)
                all_labels.extend(case.binary_labels)

        scored_count = len(ndcgs)
        mean_ndcg = sum(ndcgs) / scored_count if scored_count > 0 else 0.0
        mean_mrr = sum(mrrs) / scored_count if scored_count > 0 else 0.0
        mean_recall = sum(recalls) / scored_count if scored_count > 0 else 0.0
        mean_ild = sum(ilds) / len(ilds) if ilds else 0.0
        ece = compute_calibration_ece(all_probs, all_labels)

        counts = BucketCounts(
            total_queries=len(parsed_cases),
            scored_queries=scored_count,
            empty_relevant_set=empty_rel,
            empty_predictions=empty_pred,
            all_negative_bucket=all_neg,
        )
        return RinkEvalReport(
            cutoff_k=cutoff_k,
            mean_ndcg_at_k=mean_ndcg,
            mean_mrr=mean_mrr,
            mean_recall_at_k=mean_recall,
            mean_intra_list_diversity=mean_ild,
            ece=ece,
            buckets=counts,
            per_query=tuple(per_query),
        )
