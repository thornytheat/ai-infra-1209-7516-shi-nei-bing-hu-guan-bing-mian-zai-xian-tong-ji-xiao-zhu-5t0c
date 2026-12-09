"""Contracts for safe offline NDCG@k, MRR, Recall@k, ILD, and edge-case accounting."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class EvalSuiteError(ValueError):
    """Raised when evaluation dataset schema or cutoff k is invalid."""


@dataclass(frozen=True)
class EvalQueryCase:
    query_id: str
    predicted_ids: tuple[str, ...]
    predicted_buckets: tuple[str, ...]
    relevant_ids: tuple[str, ...]
    calibrated_probs: tuple[float, ...] = ()
    binary_labels: tuple[int, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> EvalQueryCase:
        qid = str(raw.get("query_id") or "").strip()
        if not qid:
            raise EvalSuiteError("Evaluation query_id cannot be empty")
        preds = tuple(str(x) for x in (raw.get("predicted_ids") or ()))
        buckets = tuple(str(x) for x in (raw.get("predicted_buckets") or ()))
        rels = tuple(str(x) for x in (raw.get("relevant_ids") or ()))
        probs = tuple(float(x) for x in (raw.get("calibrated_probs") or ()))
        labels = tuple(int(x) for x in (raw.get("binary_labels") or ()))
        return cls(
            query_id=qid,
            predicted_ids=preds,
            predicted_buckets=buckets,
            relevant_ids=rels,
            calibrated_probs=probs,
            binary_labels=labels,
        )


@dataclass(frozen=True)
class QueryEvalMetrics:
    query_id: str
    status_code: str
    ndcg_at_k: float | None
    mrr: float | None
    recall_at_k: float | None
    intra_list_diversity: float
    hit_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "status_code": self.status_code,
            "ndcg_at_k": None if self.ndcg_at_k is None else round(self.ndcg_at_k, 6),
            "mrr": None if self.mrr is None else round(self.mrr, 6),
            "recall_at_k": None if self.recall_at_k is None else round(self.recall_at_k, 6),
            "intra_list_diversity": round(self.intra_list_diversity, 6),
            "hit_count": self.hit_count,
        }


@dataclass(frozen=True)
class BucketCounts:
    total_queries: int
    scored_queries: int
    empty_relevant_set: int
    empty_predictions: int
    all_negative_bucket: int

    def to_dict(self) -> dict[str, int]:
        return {
            "total_queries": self.total_queries,
            "scored_queries": self.scored_queries,
            "EMPTY_RELEVANT_SET": self.empty_relevant_set,
            "EMPTY_PREDICTIONS": self.empty_predictions,
            "ALL_NEGATIVE_BUCKET": self.all_negative_bucket,
        }


@dataclass(frozen=True)
class RinkEvalReport:
    cutoff_k: int
    mean_ndcg_at_k: float
    mean_mrr: float
    mean_recall_at_k: float
    mean_intra_list_diversity: float
    ece: float | None
    buckets: BucketCounts
    per_query: tuple[QueryEvalMetrics, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutoff_k": self.cutoff_k,
            "mean_ndcg_at_k": round(self.mean_ndcg_at_k, 6),
            "mean_mrr": round(self.mean_mrr, 6),
            "mean_recall_at_k": round(self.mean_recall_at_k, 6),
            "mean_intra_list_diversity": round(self.mean_intra_list_diversity, 6),
            "ece": None if self.ece is None else round(self.ece, 6),
            "buckets": self.buckets.to_dict(),
            "per_query": [q.to_dict() for q in self.per_query],
        }
