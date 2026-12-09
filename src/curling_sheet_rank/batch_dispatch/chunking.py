"""乱序切批、夹空槽的分块构造与按单重组，以及单跑等价性比对。

The chunk layer is transport-only: chunks may be cut arbitrarily, arrive in any order,
and carry explicit empty padding slots.  The :class:`ChunkAssembler` regroups every
candidate sheet by ``order_id`` and restores original candidate ordering when index
tags are available; the scoring/ranking pipeline then runs exactly once per complete
order, so per-order scores and positions are identical to a single-run call.
"""

from __future__ import annotations

import json
from pathlib import Path
import random
from typing import Any, Iterable, Sequence

from ..skip_ctx_prep.contracts import sanitize_dirty_text
from .contracts import (
    AssembledOrder,
    ChunkAssemblyError,
    ChunkSlot,
    OrderEquivalenceReport,
    ReplayChunk,
    canonical_json,
)


def order_identity(order: dict[str, Any]) -> str:
    """Resolve the stable order id from an order payload (normalizing dirty text)."""
    request = order.get("request") if isinstance(order, dict) else None
    if request is None and isinstance(order, dict):
        default_request = order.get("default_request")
        if isinstance(default_request, dict):
            request = default_request
    if isinstance(request, dict) and request.get("request_id") is not None:
        cleaned = sanitize_dirty_text(request.get("request_id"))
        if cleaned:
            return cleaned
    if isinstance(order, dict) and order.get("order_id") is not None:
        cleaned = sanitize_dirty_text(order.get("order_id"))
        if cleaned:
            return cleaned
    raise ChunkAssemblyError("<unknown>", "order payload requires request.request_id or order_id")


def build_order_chunks(
    order: dict[str, Any],
    chunk_size: int = 4,
    *,
    rng: random.Random | None = None,
    shuffle_chunk_order: bool = False,
    empty_slots: int = 0,
    empty_per_chunk: int = 0,
    seed: int | None = None,
    chunk_prefix: str = "chunk",
) -> list[ReplayChunk]:
    """Split one order's candidate sheets into chunks, optionally shuffling chunks and padding empty slots."""
    rng = rng or random.Random(seed)
    order_id = order_identity(order)
    request = order.get("request") if isinstance(order.get("request"), dict) else order.get("default_request")
    sheets = list(order.get("sheets") or [])

    if chunk_size is None or chunk_size <= 0:
        chunk_size = max(1, len(sheets))

    slices: list[tuple[int, list[dict[str, Any]], list[int]]] = []
    for start in range(0, max(1, len(sheets)), chunk_size):
        end = min(len(sheets), start + chunk_size)
        if start >= len(sheets):
            break
        slices.append((start, sheets[start:end], list(range(start, end))))
    if not slices:
        slices = [(0, [], [])]

    chunks: list[ReplayChunk] = []
    for idx, (start, part, indices) in enumerate(slices):
        slot = ChunkSlot(
            order_id=order_id,
            sheets=part,
            request=request if idx == 0 else None,
            sheet_indices=indices,
            slot_index=0,
        )
        slots = [slot]
        for pad_idx in range(max(0, empty_per_chunk)):
            slots.append(ChunkSlot(order_id=None, sheets=[], request=None, slot_index=pad_idx + 1))
        chunks.append(
            ReplayChunk(
                chunk_id=f"{chunk_prefix}-{order_id}-c{idx}",
                slots=slots,
                source_index=idx,
            )
        )

    # Distribute total explicit empty slots across random chunks (夹空槽).
    for pad_idx in range(max(0, empty_slots)):
        target = rng.randrange(len(chunks))
        chunks[target].slots.append(
            ChunkSlot(
                order_id=None,
                sheets=[],
                request=None,
                slot_index=1000 + pad_idx,
            )
        )

    if shuffle_chunk_order:
        rng.shuffle(chunks)
        for new_index, chunk in enumerate(chunks):
            chunk.source_index = new_index
    return chunks


def build_chunked_stream(
    orders: Sequence[dict[str, Any]],
    chunk_size: int = 4,
    *,
    shuffle_chunks: bool = True,
    empty_slots: int = 0,
    empty_per_chunk: int = 0,
    seed: int | None = 20261209,
) -> list[ReplayChunk]:
    """Build a flattened, optionally globally shuffled chunk stream for many orders."""
    rng = random.Random(seed)
    chunks: list[ReplayChunk] = []
    per_order_empty = max(0, int(empty_slots)) // max(1, len(orders))
    remainder = max(0, int(empty_slots)) % max(1, len(orders))
    for idx, order in enumerate(orders):
        order_pads = per_order_empty + (1 if idx < remainder else 0)
        chunks.extend(
            build_order_chunks(
                order,
                chunk_size=chunk_size,
                rng=rng,
                shuffle_chunk_order=False,
                empty_slots=order_pads,
                empty_per_chunk=empty_per_chunk,
            )
        )
    if shuffle_chunks:
        rng.shuffle(chunks)
        for new_index, chunk in enumerate(chunks):
            chunk.source_index = new_index
    return chunks


class ChunkAssembler:
    """Regroup shuffled/padded chunks into complete :class:`AssembledOrder` objects."""

    def __init__(self) -> None:
        self._orders: dict[str, dict[str, Any]] = {}
        self._ingest_seq = 0
        self.total_slots = 0
        self.empty_slots = 0

    def add_slot(self, slot: ChunkSlot) -> None:
        self.total_slots += 1
        if slot.is_empty or slot.order_id is None:
            self.empty_slots += 1
            return
        order_id = str(slot.order_id)
        rec = self._orders.setdefault(
            order_id,
            {"order_id": order_id, "request": None, "refs": []},
        )
        if slot.request is not None:
            incoming = dict(slot.request)
            if rec["request"] is None:
                rec["request"] = incoming
            elif canonical_json(rec["request"]) != canonical_json(incoming):
                raise ChunkAssemblyError(
                    order_id,
                    "conflicting request payloads arrived in different chunks",
                )
        for i, sheet in enumerate(slot.sheets):
            tagged_index = slot.sheet_indices[i] if i < len(slot.sheet_indices) else None
            rec["refs"].append((tagged_index, self._ingest_seq, sheet))
            self._ingest_seq += 1

    def add_chunk(self, chunk: ReplayChunk) -> None:
        for slot in chunk.slots:
            self.add_slot(slot)

    def add_chunks(self, chunks: Iterable[ReplayChunk]) -> "ChunkAssembler":
        for chunk in chunks:
            self.add_chunk(chunk)
        return self

    def assemble(self) -> dict[str, AssembledOrder]:
        assembled: dict[str, AssembledOrder] = {}
        for order_id, rec in self._orders.items():
            refs = sorted(
                rec["refs"],
                key=lambda ref: (ref[0] is None, ref[0] if ref[0] is not None else ref[1], ref[1]),
            )
            request = rec["request"] or {"request_id": order_id}
            assembled[order_id] = AssembledOrder(
                order_id=order_id,
                request=request,
                sheets=[sheet for _, _, sheet in refs],
            )
        return assembled


def assemble_chunks(chunks: Sequence[ReplayChunk]) -> dict[str, AssembledOrder]:
    return ChunkAssembler().add_chunks(chunks).assemble()


def load_replay_input(path: str | Path) -> tuple[list[dict[str, Any]], list[ReplayChunk]]:
    """Load a replay input file.

    Supported shapes:
      * JSON object ``{"orders": [{"request": ..., "sheets": [...]}]}``
      * JSON object ``{"chunks": [ReplayChunk.to_dict() ...]}``
      * a bare JSON order object ``{"request"/"default_request": ..., "sheets": [...]}``
      * a JSON array of order objects
      * JSONL with one order object (or chunk record) per line
    """
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = None
    if data is not None:
        return _parse_replay_document(data)
    # JSONL fallback: one order object or chunk record per line
    orders: list[dict[str, Any]] = []
    chunks: list[ReplayChunk] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        if isinstance(record, dict) and "slots" in record:
            chunks.append(chunk_from_dict(record))
        elif isinstance(record, dict):
            orders.append(record)
    return orders, chunks


def _parse_replay_document(data: Any) -> tuple[list[dict[str, Any]], list[ReplayChunk]]:
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)], []
    if not isinstance(data, dict):
        raise ValueError("Replay input must be a JSON object, array, or JSONL stream")
    if isinstance(data.get("chunks"), list):
        return [], [chunk_from_dict(item) for item in data["chunks"] if isinstance(item, dict)]
    if isinstance(data.get("orders"), list):
        return [item for item in data["orders"] if isinstance(item, dict)], []
    if "sheets" in data:
        return [data], []
    raise ValueError("Replay input must contain 'orders', 'chunks', or a single order with 'sheets'")


def chunk_from_dict(raw: dict[str, Any]) -> ReplayChunk:
    slots: list[ChunkSlot] = []
    for idx, raw_slot in enumerate(raw.get("slots") or []):
        if raw_slot is None:
            slots.append(ChunkSlot(order_id=None, slot_index=idx))
            continue
        slots.append(
            ChunkSlot(
                order_id=raw_slot.get("order_id"),
                sheets=list(raw_slot.get("sheets") or []),
                request=raw_slot.get("request") if isinstance(raw_slot.get("request"), dict) else None,
                sheet_indices=[int(i) for i in raw_slot.get("sheet_indices") or []],
                slot_index=int(raw_slot.get("slot_index", idx)),
            )
        )
    return ReplayChunk(
        chunk_id=str(raw.get("chunk_id") or f"chunk-{id(raw)}"),
        slots=slots,
        source_index=int(raw.get("source_index", 0)),
    )


def slate_fingerprint(result: dict[str, Any]) -> tuple[list[tuple[Any, ...]], str]:
    """Compact (position, sheet_id, rounded score) representation of a final slate."""
    triples: list[tuple[Any, ...]] = []
    for item in result.get("slate", []):
        triples.append(
            (
                int(item.get("position", 0)),
                str(item.get("sheet_id")),
                round(float(item.get("final_score", 0.0)), 6),
            )
        )
    return triples, canonical_json(triples)


def compare_order_results(
    order_id: str,
    actual: dict[str, Any],
    expected: dict[str, Any],
    *,
    score_tolerance: float = 1e-9,
) -> OrderEquivalenceReport:
    """Compare a chunk-replay result against the single-run reference result."""
    act_triples, act_fp = slate_fingerprint(actual)
    exp_triples, exp_fp = slate_fingerprint(expected)

    mismatches: list[dict[str, Any]] = []
    ids_match = [t[1] for t in act_triples] == [t[1] for t in exp_triples]
    positions_match = [t[0] for t in act_triples] == [t[0] for t in exp_triples]

    max_diff = 0.0
    scores_match = len(act_triples) == len(exp_triples)
    for act_t, exp_t in zip(act_triples, exp_triples):
        if act_t[1] != exp_t[1]:
            mismatches.append(
                {
                    "kind": "sheet_id",
                    "position": exp_t[0],
                    "expected": exp_t[1],
                    "actual": act_t[1],
                }
            )
            scores_match = False
            continue
        diff = abs(act_t[2] - exp_t[2])
        max_diff = max(max_diff, diff)
        if diff > score_tolerance:
            scores_match = False
            mismatches.append(
                {
                    "kind": "score",
                    "sheet_id": act_t[1],
                    "expected_score": exp_t[2],
                    "actual_score": act_t[2],
                    "abs_diff": diff,
                }
            )
        if act_t[0] != exp_t[0]:
            mismatches.append(
                {
                    "kind": "position",
                    "sheet_id": act_t[1],
                    "expected": exp_t[0],
                    "actual": act_t[0],
                }
            )

    if str(actual.get("config_hash")) != str(expected.get("config_hash")):
        mismatches.append(
            {
                "kind": "config_hash",
                "expected": expected.get("config_hash"),
                "actual": actual.get("config_hash"),
            }
        )

    matched = ids_match and positions_match and scores_match and not mismatches
    return OrderEquivalenceReport(
        order_id=order_id,
        matched=matched,
        slate_ids_match=ids_match,
        positions_match=positions_match,
        scores_match=scores_match,
        max_score_diff=max_diff,
        expected_fingerprint=exp_fp,
        actual_fingerprint=act_fp,
        mismatches=mismatches,
    )
