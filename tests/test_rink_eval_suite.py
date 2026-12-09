from __future__ import annotations

import math
import unittest

from curling_sheet_rank.rink_eval_suite import (
    EvalQueryCase,
    EvalSuiteError,
    RinkEvalSuite,
)


class TestRinkEvalSuite(unittest.TestCase):
    def setUp(self) -> None:
        self.suite = RinkEvalSuite()

    def test_ndcg_mrr_recall_and_ild_on_ideal_ranked_slate(self) -> None:
        case = EvalQueryCase(
            query_id="q-ideal",
            predicted_ids=("S1", "S2", "S3", "S4"),
            predicted_buckets=("swing_fast", "balanced_med", "straight_fast", "heavy_drag"),
            relevant_ids=("S1", "S3"),
            calibrated_probs=(0.8, 0.2, 0.7, 0.1),
            binary_labels=(1, 0, 1, 0),
        )
        metrics = self.suite.evaluate_case(case, cutoff_k=4)
        self.assertEqual(metrics.status_code, "OK")
        self.assertEqual(metrics.mrr, 1.0)
        self.assertEqual(metrics.recall_at_k, 1.0)
        self.assertEqual(metrics.intra_list_diversity, 1.0)
        expected_dcg = 1.0 + 1.0 / math.log2(4)
        expected_idcg = 1.0 + 1.0 / math.log2(3)
        self.assertAlmostEqual(metrics.ndcg_at_k or 0.0, expected_dcg / expected_idcg, places=6)

    def test_empty_relevant_set_isolated_without_zero_division(self) -> None:
        report = self.suite.evaluate_dataset(
            [
                {
                    "query_id": "q-no-rel",
                    "predicted_ids": ["S1", "S2"],
                    "predicted_buckets": ["swing_fast", "swing_fast"],
                    "relevant_ids": [],
                }
            ],
            cutoff_k=3,
        )
        self.assertEqual(report.buckets.empty_relevant_set, 1)
        self.assertEqual(report.buckets.scored_queries, 0)
        self.assertEqual(report.mean_ndcg_at_k, 0.0)
        self.assertEqual(report.per_query[0].status_code, "EMPTY_RELEVANT_SET")
        self.assertIsNone(report.per_query[0].ndcg_at_k)

    def test_empty_predictions_and_all_negative_bucket_accounting(self) -> None:
        report = self.suite.evaluate_dataset(
            [
                {
                    "query_id": "q-empty-pred",
                    "predicted_ids": [],
                    "predicted_buckets": [],
                    "relevant_ids": ["S1"],
                },
                {
                    "query_id": "q-all-neg",
                    "predicted_ids": ["S8", "S9"],
                    "predicted_buckets": ["heavy_drag", "straight_fast"],
                    "relevant_ids": ["S1", "S2"],
                },
            ],
            cutoff_k=2,
        )
        self.assertEqual(report.buckets.empty_predictions, 1)
        self.assertEqual(report.buckets.all_negative_bucket, 1)
        self.assertEqual(report.buckets.scored_queries, 2)
        self.assertEqual(report.mean_ndcg_at_k, 0.0)
        self.assertEqual(report.mean_recall_at_k, 0.0)
        self.assertEqual(report.mean_mrr, 0.0)

    def test_mixed_dataset_excludes_empty_relevant_from_mean_denominator(self) -> None:
        report = self.suite.evaluate_dataset(
            [
                {
                    "query_id": "q-hit",
                    "predicted_ids": ["S1", "S2"],
                    "predicted_buckets": ["swing_fast", "balanced_med"],
                    "relevant_ids": ["S1"],
                    "calibrated_probs": [0.9, 0.1],
                    "binary_labels": [1, 0],
                },
                {
                    "query_id": "q-empty-rel",
                    "predicted_ids": ["S2", "S3"],
                    "predicted_buckets": ["balanced_med", "straight_fast"],
                    "relevant_ids": [],
                    "calibrated_probs": [0.2, 0.2],
                    "binary_labels": [0, 0],
                },
            ],
            cutoff_k=2,
        )
        self.assertEqual(report.buckets.scored_queries, 1)
        self.assertEqual(report.mean_ndcg_at_k, 1.0)
        self.assertEqual(report.mean_mrr, 1.0)
        self.assertEqual(report.mean_recall_at_k, 1.0)
        self.assertIsNotNone(report.ece)

    def test_ild_zero_for_homogeneous_slate_or_single_item(self) -> None:
        m_homog = self.suite.evaluate_case(
            EvalQueryCase("q-h", ("S1", "S2", "S3"), ("swing_fast", "swing_fast", "swing_fast"), ("S1",)),
            cutoff_k=3,
        )
        self.assertEqual(m_homog.intra_list_diversity, 0.0)

        m_single = self.suite.evaluate_case(
            EvalQueryCase("q-1", ("S1",), ("swing_fast",), ("S1",)),
            cutoff_k=3,
        )
        self.assertEqual(m_single.intra_list_diversity, 0.0)

    def test_rejects_non_positive_cutoff_or_blank_query_id(self) -> None:
        with self.assertRaises(EvalSuiteError):
            self.suite.evaluate_dataset([], cutoff_k=0)
        with self.assertRaises(EvalSuiteError):
            EvalQueryCase.from_dict({"query_id": "  ", "predicted_ids": [], "relevant_ids": []})


if __name__ == "__main__":
    unittest.main()
