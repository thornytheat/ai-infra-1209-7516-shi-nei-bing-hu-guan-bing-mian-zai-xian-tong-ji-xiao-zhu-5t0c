"""Randomized adversarial equivalence fuzzing for shuffled chunks with empty slots."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..pipeline import CurlingSheetOrchestrator
from .chunking import (
    build_chunked_stream,
    compare_order_results,
)
from .contracts import OrderEquivalenceReport
from .replay import ChunkReplayEngine


@dataclass
class FuzzReport:
    rounds: int = 0
    orders_checked: int = 0
    chunk_layouts: int = 0
    mismatches: list[dict[str, Any]] = field(default_factory=list)
    passed: bool = True
    seed_base: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "rounds": self.rounds,
            "orders_checked": self.orders_checked,
            "chunk_layouts": self.chunk_layouts,
            "mismatch_count": len(self.mismatches),
            "mismatches": self.mismatches[:50],
            "passed": self.passed,
            "seed_base": self.seed_base,
        }


def equivalence_for_orders(
    orchestrator: CurlingSheetOrchestrator,
    orders: list[dict[str, Any]],
    chunks: list[Any],
    *,
    persist: bool = False,
) -> FuzzReport:
    """Run one chunk layout and compare every reassembled order to a single-run reference."""
    report = FuzzReport(rounds=1, orders_checked=len(orders), chunk_layouts=1)
    engine = ChunkReplayEngine(orchestrator, cache_enabled=True)
    replay_report = engine.replay_chunks(chunks, persist=persist, keep_results=True)
    retained = replay_report.results

    for order in orders:
        request = order.get("request") or order.get("default_request") or {}
        order_id = str(request.get("request_id") or order.get("order_id"))
        actual = retained.get(order_id)
        if actual is None:
            report.passed = False
            report.mismatches.append({"order_id": order_id, "kind": "missing_replay_result"})
            continue
        reference = orchestrator.rank_sheets(request, list(order.get("sheets") or []), persist_ledger=False)
        eq: OrderEquivalenceReport = compare_order_results(order_id, actual, reference)
        if not eq.matched:
            report.passed = False
            report.mismatches.append({"order_id": order_id, "equivalence": eq.to_dict()})
    return report


def run_equivalence_fuzz(
    *,
    rounds: int = 100,
    seed_base: int = 20261209,
    db_path: str | Path | None = None,
    sheets: list[dict[str, Any]] | None = None,
    template_request: dict[str, Any] | None = None,
) -> FuzzReport:
    """Generate random orders and random乱序切批/夹空槽 layouts; assert single-run equivalence."""
    import tempfile

    if sheets is None or template_request is None:
        seed_path = Path(__file__).resolve().parents[3] / "configs" / "ice_sheets_seed.json"
        import json

        seed = json.loads(seed_path.read_text(encoding="utf-8"))
        sheets = seed["sheets"]
        template_request = seed["default_request"]

    own_tmp = None
    if db_path is None:
        own_tmp = tempfile.TemporaryDirectory(prefix="curling_fuzz_")
        db_path = Path(own_tmp.name) / "fuzz.sqlite"
    orch = CurlingSheetOrchestrator(db_path=db_path)

    report = FuzzReport(rounds=rounds, seed_base=seed_base)
    try:
        for round_idx in range(int(rounds)):
            rng = random.Random(seed_base + round_idx * 7919)
            n_orders = rng.randint(1, 3)
            orders: list[dict[str, Any]] = []
            for order_idx in range(n_orders):
                pool_size = rng.randint(3, len(sheets))
                chosen = rng.sample(sheets, pool_size)
                request = dict(template_request)
                request["request_id"] = f"fuzz-{round_idx:04d}-{order_idx:02d}"
                request["target_slots"] = rng.randint(1, max(1, min(8, pool_size)))
                orders.append({"request": request, "sheets": chosen})

            chunk_size = rng.choice([1, 2, 3, 4, 5, 8, 100])
            shuffle_chunks = rng.choice([True, True, False])
            empty_slots = rng.randint(0, 6)
            empty_per_chunk = rng.choice([0, 0, 1])
            layout_seed = rng.randrange(1 << 30)

            chunks = build_chunked_stream(
                orders,
                chunk_size=chunk_size,
                shuffle_chunks=shuffle_chunks,
                empty_slots=empty_slots,
                empty_per_chunk=empty_per_chunk,
                seed=layout_seed,
            )
            layout_report = equivalence_for_orders(orch, orders, chunks, persist=False)
            report.orders_checked += len(orders)
            report.chunk_layouts += 1
            if not layout_report.passed:
                report.passed = False
                for mismatch in layout_report.mismatches:
                    mismatch["round"] = round_idx
                    mismatch["layout"] = {
                        "chunk_size": chunk_size,
                        "shuffle_chunks": shuffle_chunks,
                        "empty_slots": empty_slots,
                        "empty_per_chunk": empty_per_chunk,
                        "seed": layout_seed,
                    }
                    report.mismatches.append(mismatch)
    finally:
        if own_tmp is not None:
            own_tmp.cleanup()
    return report
