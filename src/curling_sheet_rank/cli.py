"""Structured CLI entry point for curling_sheet_rank."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any, Sequence

from .pipeline import CurlingSheetOrchestrator, DEFAULT_SAMPLE_DIR, DEFAULT_SEED_FILE
from .rink_policy_vault import PolicySpecError
from .rink_wal_store import PolicyTargetMissingError, PolicyVersionConflictError
from .skip_ctx_prep import SkipCtxValidationError


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="curling_sheet_rank",
        description="Indoor curling rink sheet ranking, diversity scattering, and scrape reranking CLI.",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("CURLING_DB_PATH", "/tmp/curling_sheet_rank/rink_state.sqlite"),
        help="Path to SQLite WAL state database.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run standard curling sheet ranking demo on seed arena data.")
    sub.add_parser("degraded", help="Run dirty-intake, OOD, and maintenance-overlap degraded scenario.")

    rerank_p = sub.add_parser("rerank", help="Rank and scatter candidate sheets for a skip request JSON.")
    rerank_p.add_argument("--input", help="Path to JSON containing {request, sheets} or default seed.")
    rerank_p.add_argument("--slots", type=int, help="Override target_slots.")
    rerank_p.add_argument("--session-start", help="Override session_start UTC/ISO-8601 timestamp.")
    rerank_p.add_argument("--session-end", help="Override session_end UTC/ISO-8601 timestamp.")

    policy_p = sub.add_parser("policy", help="Inspect, publish, or rollback rink policy versions.")
    policy_sub = policy_p.add_subparsers(dest="policy_action", required=True)
    policy_sub.add_parser("get", help="Show active policy version and config_hash.")
    pub_p = policy_sub.add_parser("publish", help="Publish a new policy payload JSON.")
    pub_p.add_argument("--expected-version", type=int, required=True)
    pub_p.add_argument("--payload-file", required=True)
    pub_p.add_argument("--note", default="cli_publish")
    rb_p = policy_sub.add_parser("rollback", help="Rollback to a prior policy version.")
    rb_p.add_argument("--expected-version", type=int, required=True)
    rb_p.add_argument("--target-version", type=int, required=True)
    rb_p.add_argument("--note", default="cli_rollback")

    eval_p = sub.add_parser("eval", help="Run offline ranking & diversity evaluation suite.")
    eval_p.add_argument("--input", default=str(DEFAULT_SAMPLE_DIR / "curling_eval_bench.json"))
    eval_p.add_argument("--k", type=int, help="Override cutoff k.")

    run_p = sub.add_parser(
        "run",
        help="Chunked batch replay of orders from JSON/JSONL (shuffled chunks + empty slots supported).",
    )
    run_p.add_argument("--input", help="Path to JSON/JSONL with {orders|chunks} or a single order; defaults to seed demo.")
    run_p.add_argument("--chunk-size", type=int, default=0, help="Split each order's sheets into chunks of N (0 = no split).")
    run_p.add_argument("--shuffle", action="store_true", help="Shuffle chunk order deterministically.")
    run_p.add_argument("--seed", type=int, default=20261209, help="RNG seed for chunk shuffling / empty-slot placement.")
    run_p.add_argument("--empty-slots", type=int, default=0, help="Number of explicit empty padding slots to inject.")
    run_p.add_argument("--empty-per-chunk", type=int, default=0, help="Empty slots appended to every chunk.")
    run_p.add_argument("--commit-batch-size", type=int, default=64, help="Ledger chain entries per batched transaction.")
    run_p.add_argument("--output", help="Optional JSONL sink for per-order results.")
    run_p.add_argument("--no-ledger", action="store_true", help="Compute only; do not append ledger entries.")
    run_p.add_argument("--check-equivalence", action="store_true", help="Compare every order against a single-run reference.")

    bench_p = sub.add_parser("bench", help="Benchmark 1000-order replay vs per-order run (time + peak memory).")
    bench_p.add_argument("--orders", type=int, default=1000, help="Number of synthetic orders (default 1000).")
    bench_p.add_argument("--commit-batch-size", type=int, default=64)
    bench_p.add_argument("--no-equivalence", action="store_true", help="Skip the chunked equivalence spot check.")
    bench_p.add_argument("--strict", action="store_true", help="Exit non-zero if the 10%% speed / lower-memory targets miss.")

    fuzz_p = sub.add_parser("fuzz", help="Randomized shuffled-chunk / empty-slot single-run equivalence fuzz.")
    fuzz_p.add_argument("--rounds", type=int, default=100)
    fuzz_p.add_argument("--seed-base", type=int, default=20261209)

    fault_p = sub.add_parser(
        "fault-replay",
        help="Concurrent same-order retries + policy switch/rollback + pending roster adjudication scenario.",
    )
    fault_p.add_argument("--threads", type=int, default=16, help="Concurrent retry threads for one order.")
    fault_p.add_argument("--concurrent-orders", type=int, default=12, help="Distinct dispatches racing the policy churn.")
    fault_p.add_argument("--no-churn", action="store_true", help="Skip the policy publish/rollback race phase.")
    fault_p.add_argument("--no-pending", action="store_true", help="Skip the pending-roster adjudication phase.")

    return parser


def _read_json_file(path_str: str) -> dict[str, Any]:
    path = Path(path_str)
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def dispatch_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, Any]]:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    orch = CurlingSheetOrchestrator(db_path=args.db_path)

    try:
        if args.command == "demo":
            return 0, orch.run_demo()

        if args.command == "degraded":
            return 0, orch.run_degraded_demo()

        if args.command == "rerank":
            source = _read_json_file(args.input) if args.input else _read_json_file(str(DEFAULT_SEED_FILE))
            req = dict(source.get("request") or source.get("default_request") or {})
            sheets = list(source.get("sheets") or [])
            if args.slots is not None:
                req["target_slots"] = args.slots
            if args.session_start:
                req["session_start"] = args.session_start
            if args.session_end:
                req["session_end"] = args.session_end
            return 0, orch.rank_sheets(req, sheets)

        if args.command == "policy":
            if args.policy_action == "get":
                active = orch.vault.get_active_policy()
                return 0, {
                    "active_policy": active.to_dict() if active else None,
                    "history_count": len(orch.vault.list_history()),
                    "cache_epochs": orch.store.list_cache_epochs(),
                }
            if args.policy_action == "publish":
                payload = _read_json_file(args.payload_file)
                receipt = orch.vault.publish_policy(
                    expected_version=args.expected_version,
                    new_payload=payload,
                    note=args.note,
                )
                return 0, receipt.to_dict()
            if args.policy_action == "rollback":
                receipt = orch.vault.rollback_policy(
                    expected_version=args.expected_version,
                    target_version=args.target_version,
                    note=args.note,
                )
                return 0, receipt.to_dict()

        if args.command == "eval":
            bench = _read_json_file(args.input)
            if args.k is not None:
                bench["k"] = args.k
            return 0, orch.evaluate_benchmark(bench)

        if args.command == "run":
            from .batch_dispatch import ChunkReplayEngine

            source_path = args.input or str(DEFAULT_SEED_FILE)
            engine = ChunkReplayEngine(
                orch,
                commit_batch_size=args.commit_batch_size,
                output_path=args.output,
                cache_enabled=False,
            )
            report = engine.replay_file(
                source_path,
                persist=not args.no_ledger,
                check_equivalence=args.check_equivalence,
                chunk_size=args.chunk_size,
                shuffle_chunks=args.shuffle,
                seed=args.seed,
                empty_slots=args.empty_slots,
                verify_chain=True,
            )
            payload = report.to_dict()
            payload["command"] = "run"
            payload["input"] = source_path
            return (0 if report.failed_orders == 0 else 1), payload

        if args.command == "bench":
            from .batch_dispatch import benchmark_throughput

            report = benchmark_throughput(
                n=args.orders,
                commit_batch_size=args.commit_batch_size,
                check_equivalence=not args.no_equivalence,
            )
            payload = report.to_dict()
            payload["command"] = "bench"
            code = 1 if args.strict and not report.targets_met else 0
            return code, payload

        if args.command == "fuzz":
            from .batch_dispatch import run_equivalence_fuzz

            report = run_equivalence_fuzz(
                rounds=args.rounds,
                seed_base=args.seed_base,
                db_path=args.db_path,
            )
            payload = report.to_dict()
            payload["command"] = "fuzz"
            return (0 if report.passed else 1), payload

        if args.command == "fault-replay":
            from .batch_dispatch import run_fault_replay

            report = run_fault_replay(
                db_path=args.db_path,
                retry_threads=args.threads,
                concurrent_orders=args.concurrent_orders,
                run_policy_churn=not args.no_churn,
                run_pending_scenario=not args.no_pending,
            )
            report["command"] = "fault-replay"
            return (0 if report.get("ok") else 1), report

    except (
        SkipCtxValidationError,
        PolicySpecError,
        PolicyVersionConflictError,
        PolicyTargetMissingError,
        ValueError,
        OSError,
    ) as exc:
        return 1, {"error": str(exc), "error_type": type(exc).__name__}

    return 1, {"error": f"Unknown command: {args.command}"}


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = dispatch_cli(argv)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.exit(main())
