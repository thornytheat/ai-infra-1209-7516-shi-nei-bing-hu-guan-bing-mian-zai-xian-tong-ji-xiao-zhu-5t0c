"""Streaming chunk replay engine: per-order single-run equivalence with batched ledger commit.

Performance design for the thousand-order replay target:

* the effective policy pin is resolved once and one isolated component bundle is reused
  for every order (no per-order SQLite policy/baseline round-trips);
* scoring caches are disabled for the replay bundle so per-order digests cannot grow
  unbounded resident state;
* ledger hash-chain entries are appended in one transaction per commit batch through
  :meth:`RinkWalStore.append_ledger_entries_batch` (same hash preimage as single append);
* results are streamed to an optional JSONL sink and only compact summaries are retained,
  keeping peak memory bounded by chunk/batch size rather than dataset size.
"""

from __future__ import annotations

import json
import time
import tracemalloc
from pathlib import Path
from typing import Any, Callable, Sequence

from ..rink_wal_store import utc_now_iso
from .chunking import (
    ChunkAssembler,
    ChunkAssembler as _Assembler,  # noqa: F401  (re-exported convenience)
    compare_order_results,
    load_replay_input,
)
from .contracts import (
    AssembledOrder,
    BenchmarkReport,
    OrderEquivalenceReport,
    ReplayReport,
    PolicyPin,
)


def generate_bench_orders(
    n: int,
    *,
    sheets: list[dict[str, Any]],
    template_request: dict[str, Any],
    id_prefix: str = "bench-order",
) -> list[dict[str, Any]]:
    """Generate ``n`` deterministic orders sharing one candidate sheet set (no sheet copies)."""
    orders: list[dict[str, Any]] = []
    for i in range(int(n)):
        request = dict(template_request)
        request["request_id"] = f"{id_prefix}-{i:05d}"
        orders.append({"request": request, "sheets": sheets})
    return orders


class ChunkReplayEngine:
    """Replays assembled/chunked orders through the production pipeline with batch persistence."""

    def __init__(
        self,
        orchestrator: Any,
        *,
        commit_batch_size: int = 64,
        output_path: str | Path | None = None,
        cache_enabled: bool = False,
    ) -> None:
        self.orch = orchestrator
        self.store = orchestrator.store
        self.ledger = orchestrator.ledger
        self.commit_batch_size = max(1, int(commit_batch_size))
        self.output_path = Path(output_path) if output_path else None
        self.cache_enabled = cache_enabled

    # ------------------------------------------------------------------ inputs
    def replay_file(
        self,
        path: str | Path,
        *,
        pin: PolicyPin | None = None,
        persist: bool = True,
        check_equivalence: bool = False,
        reference_orchestrator: Any | None = None,
        keep_results: bool = False,
        chunk_size: int = 0,
        shuffle_chunks: bool = False,
        seed: int | None = None,
        empty_slots: int = 0,
        verify_chain: bool = True,
    ) -> ReplayReport:
        orders, chunks = load_replay_input(path)
        if chunks:
            return self.replay_chunks(
                chunks,
                pin=pin,
                persist=persist,
                check_equivalence=check_equivalence,
                reference_orchestrator=reference_orchestrator,
                keep_results=keep_results,
                verify_chain=verify_chain,
            )
        if chunk_size and chunk_size > 0:
            from .chunking import build_chunked_stream

            stream = build_chunked_stream(
                orders,
                chunk_size=chunk_size,
                shuffle_chunks=shuffle_chunks,
                empty_slots=empty_slots,
                seed=seed,
            )
            return self.replay_chunks(
                stream,
                pin=pin,
                persist=persist,
                check_equivalence=check_equivalence,
                reference_orchestrator=reference_orchestrator,
                keep_results=keep_results,
                verify_chain=verify_chain,
            )
        return self.replay_orders(
            orders,
            pin=pin,
            persist=persist,
            check_equivalence=check_equivalence,
            reference_orchestrator=reference_orchestrator,
            keep_results=keep_results,
            verify_chain=verify_chain,
        )

    def replay_chunks(
        self,
        chunks: Sequence[Any],
        *,
        pin: PolicyPin | None = None,
        persist: bool = True,
        check_equivalence: bool = False,
        reference_orchestrator: Any | None = None,
        keep_results: bool = False,
        verify_chain: bool = True,
    ) -> ReplayReport:
        assembler = ChunkAssembler()
        for chunk in chunks:
            assembler.add_chunk(chunk)
        assembled = list(assembler.assemble().values())
        report = self.replay_assembled(
            assembled,
            pin=pin,
            persist=persist,
            check_equivalence=check_equivalence,
            reference_orchestrator=reference_orchestrator,
            keep_results=keep_results,
            verify_chain=verify_chain,
        )
        report.total_chunks = len(list(chunks))
        report.total_slots = assembler.total_slots
        report.empty_slots = assembler.empty_slots
        return report

    def replay_orders(
        self,
        orders: Sequence[dict[str, Any]],
        *,
        pin: PolicyPin | None = None,
        persist: bool = True,
        check_equivalence: bool = False,
        reference_orchestrator: Any | None = None,
        keep_results: bool = False,
        verify_chain: bool = False,
    ) -> ReplayReport:
        assembled: list[AssembledOrder] = []
        for order in orders:
            request = order.get("request") if isinstance(order.get("request"), dict) else order.get("default_request")
            order_id = str((request or {}).get("request_id") or order.get("order_id") or f"order-{len(assembled)}")
            assembled.append(
                AssembledOrder(
                    order_id=order_id,
                    request=dict(request or {"request_id": order_id}),
                    sheets=list(order.get("sheets") or []),
                )
            )
        return self.replay_assembled(
            assembled,
            pin=pin,
            persist=persist,
            check_equivalence=check_equivalence,
            reference_orchestrator=reference_orchestrator,
            keep_results=keep_results,
            verify_chain=verify_chain,
        )

    # ------------------------------------------------------------------ core
    def replay_assembled(
        self,
        orders: Sequence[AssembledOrder],
        *,
        pin: PolicyPin | None = None,
        persist: bool = True,
        check_equivalence: bool = False,
        reference_orchestrator: Any | None = None,
        keep_results: bool = False,
        verify_chain: bool = False,
    ) -> ReplayReport:
        started = time.perf_counter()
        active_pin = pin or PolicyPin.from_snapshot(self.orch.vault.get_active_policy())
        components = self.orch.build_pinned_components(active_pin, cache_enabled=self.cache_enabled)

        report = ReplayReport(
            total_orders=len(orders),
            chunk_commit_batch_size=self.commit_batch_size,
            output_path=str(self.output_path) if self.output_path else None,
        )
        sink = self._open_sink()
        pending_records: list[dict[str, Any]] = []
        seq_start: int | None = None
        seq_end: int | None = None
        ref_orch = reference_orchestrator or self.orch

        try:
            for order in orders:
                try:
                    execution = self.orch._execute_pipeline(
                        order.request,
                        order.sheets,
                        components,
                        policy_version=active_pin.version,
                        config_hash=active_pin.config_hash,
                    )
                    result = execution.payload
                    request_id = str(result["request"]["request_id"])
                    result["ledger_entry_hash"] = None

                    if sink is not None:
                        sink.write(
                            json.dumps(
                                {"order_id": order.order_id, "result": result},
                                sort_keys=True,
                                ensure_ascii=False,
                            )
                            + "\n"
                        )

                    if keep_results:
                        report.results[order.order_id] = result

                    summary = {
                        "order_id": order.order_id,
                        "request_id": request_id,
                        "policy_version": result["policy_version"],
                        "config_hash": result["config_hash"],
                        "slate_ids": [item["sheet_id"] for item in result["slate"]],
                        "slate_size": len(result["slate"]),
                        "excluded_count": len(result["excluded"]),
                    }

                    if persist:
                        pending_records.append(
                            {
                                "request_id": request_id,
                                "config_hash": active_pin.config_hash,
                                "slate": result["slate"],
                                "excluded": result["excluded"],
                                "diagnostics": result["diagnostics"],
                            }
                        )
                        if len(pending_records) >= self.commit_batch_size:
                            entries = self._flush_batch(pending_records)
                            pending_records.clear()
                            if entries:
                                seq_start = seq_start if seq_start is not None else entries[0]["seq"]
                                seq_end = entries[-1]["seq"]
                                report.ledger_entries_written += len(entries)
                                summary["ledger_seq"] = entries[-1]["seq"]
                                summary["ledger_entry_hash"] = entries[-1]["entry_hash"]
                                result["ledger_entry_hash"] = entries[-1]["entry_hash"]
                    report.order_summaries.append(summary)
                    report.processed_orders += 1

                    if check_equivalence:
                        reference = ref_orch.rank_sheets(
                            order.request,
                            order.sheets,
                            persist_ledger=False,
                        )
                        eq = compare_order_results(order.order_id, result, reference)
                        report.equivalence.append(eq)
                        if not eq.matched:
                            report.failures.append(
                                {"order_id": order.order_id, "equivalence_mismatch": eq.to_dict()}
                            )
                except Exception as exc:  # noqa: BLE001 - replay isolates per-order failures
                    report.failed_orders += 1
                    report.failures.append(
                        {
                            "order_id": order.order_id,
                            "error_code": getattr(exc, "code", type(exc).__name__),
                            "detail": str(exc),
                        }
                    )

            if persist and pending_records:
                entries = self._flush_batch(pending_records)
                pending_records.clear()
                if entries:
                    seq_start = seq_start if seq_start is not None else entries[0]["seq"]
                    seq_end = entries[-1]["seq"]
                    report.ledger_entries_written += len(entries)

            report.ledger_seq_start = seq_start
            report.ledger_seq_end = seq_end
            if persist and verify_chain:
                chain = self.ledger.verify_chain_streaming()
                report.ledger_intact = bool(chain.intact)
                report.chain_verified = True
        finally:
            if sink is not None:
                sink.flush()
                sink.close()

        elapsed = time.perf_counter() - started
        report.elapsed_seconds = elapsed
        report.throughput_orders_per_sec = (
            report.processed_orders / elapsed if elapsed > 0 else float(report.processed_orders)
        )
        return report

    def _flush_batch(self, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return self.store.append_ledger_entries_batch(records)

    def _open_sink(self):
        if self.output_path is None:
            return None
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        return self.output_path.open("w", encoding="utf-8")


# --------------------------------------------------------------------------- #
# Benchmark
# --------------------------------------------------------------------------- #


def _measure_traced_peak(fn: Callable[[], Any]) -> tuple[Any, int]:
    tracemalloc.start(1)
    try:
        outcome = fn()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return outcome, int(peak)


def benchmark_throughput(
    *,
    n: int = 1000,
    sheets: list[dict[str, Any]] | None = None,
    template_request: dict[str, Any] | None = None,
    commit_batch_size: int = 64,
    workdir: str | Path | None = None,
    check_equivalence: bool = True,
    equivalence_orders: int = 12,
) -> BenchmarkReport:
    """Compare thousand-order chunk replay against one-by-one ``rank_sheets`` runs.

    Wall times are measured in untraced passes; peak Python allocation is measured in
    separate tracemalloc sessions so profiling overhead does not bias the speed ratio.
    """
    import tempfile

    from ..pipeline import CurlingSheetOrchestrator

    if sheets is None or template_request is None:
        seed_path = Path(__file__).resolve().parents[3] / "configs" / "ice_sheets_seed.json"
        seed = json.loads(seed_path.read_text(encoding="utf-8"))
        sheets = seed["sheets"]
        template_request = seed["default_request"]

    orders = generate_bench_orders(n, sheets=sheets, template_request=template_request)
    tmp_ctx = tempfile.TemporaryDirectory(dir=str(workdir) if workdir else None)
    tmp_dir = Path(tmp_ctx.name)
    try:
        # ---- untraced timing: naive per-order single-run path ----------------
        single_db = tmp_dir / "single.sqlite"
        single_orch = CurlingSheetOrchestrator(db_path=single_db)
        # one warm-up order so first-run baseline initialization is excluded symmetrically
        single_orch.rank_sheets(orders[0]["request"], orders[0]["sheets"])
        t0 = time.perf_counter()
        for order in orders:
            single_orch.rank_sheets(order["request"], order["sheets"])
        baseline_elapsed = time.perf_counter() - t0

        # ---- untraced timing: pinned streaming batch replay ------------------
        replay_db = tmp_dir / "replay.sqlite"
        replay_orch = CurlingSheetOrchestrator(db_path=replay_db)
        replay_engine = ChunkReplayEngine(
            replay_orch,
            commit_batch_size=commit_batch_size,
            cache_enabled=False,
        )
        replay_engine.replay_orders(orders[:1], persist=True)  # warm-up
        t0 = time.perf_counter()
        replay_report = replay_engine.replay_orders(orders, persist=True)
        replay_elapsed = replay_report.elapsed_seconds

        # ---- memory peaks in isolated tracing sessions -----------------------
        def _single_memory_pass() -> None:
            mem_orch = CurlingSheetOrchestrator(db_path=tmp_dir / "single_mem.sqlite")
            compact: list[tuple[str, str]] = []
            for order in orders:
                res = mem_orch.rank_sheets(order["request"], order["sheets"])
                compact.append((res["request"]["request_id"], str(res["ledger_entry_hash"])))
            assert len(compact) == n

        _, baseline_peak = _measure_traced_peak(_single_memory_pass)

        def _replay_memory_pass() -> None:
            mem_orch = CurlingSheetOrchestrator(db_path=tmp_dir / "replay_mem.sqlite")
            engine = ChunkReplayEngine(
                mem_orch,
                commit_batch_size=commit_batch_size,
                cache_enabled=False,
            )
            report = engine.replay_orders(orders, persist=True)
            assert report.processed_orders == n

        _, replay_peak = _measure_traced_peak(_replay_memory_pass)

        # ---- equivalence spot check (chunked shuffled layouts vs single run) -
        equivalence_passed = True
        if check_equivalence and equivalence_orders > 0:
            from .chunking import build_chunked_stream
            from .fuzzing import equivalence_for_orders

            eq_orch = CurlingSheetOrchestrator(db_path=tmp_dir / "equiv.sqlite")
            sample = orders[: min(equivalence_orders, n)]
            stream = build_chunked_stream(
                sample,
                chunk_size=3,
                shuffle_chunks=True,
                empty_slots=4,
                seed=20261209,
            )
            eq_report = equivalence_for_orders(eq_orch, sample, stream, persist=False)
            equivalence_passed = eq_report.passed
    finally:
        tmp_ctx.cleanup()

    speedup = baseline_elapsed / replay_elapsed if replay_elapsed > 0 else float("inf")
    saved_pct = (1.0 - replay_elapsed / baseline_elapsed) * 100.0 if baseline_elapsed > 0 else 0.0
    mem_reduction = (1.0 - replay_peak / baseline_peak) * 100.0 if baseline_peak > 0 else None
    target_speed = speedup >= 1.10
    target_memory = replay_peak < baseline_peak
    return BenchmarkReport(
        orders=n,
        baseline_elapsed_seconds=baseline_elapsed,
        replay_elapsed_seconds=replay_elapsed,
        speedup_ratio=speedup,
        time_saved_percent=saved_pct,
        baseline_throughput_orders_per_sec=n / baseline_elapsed,
        replay_throughput_orders_per_sec=n / replay_elapsed,
        baseline_peak_memory_bytes=baseline_peak,
        replay_peak_memory_bytes=replay_peak,
        memory_reduction_percent=mem_reduction if mem_reduction is not None else 0.0,
        target_speedup_10pct=target_speed,
        target_lower_memory=target_memory,
        targets_met=target_speed and target_memory and equivalence_passed,
        equivalence_passed=equivalence_passed,
        commit_batch_size=commit_batch_size,
        generated_utc=utc_now_iso(),
    )
