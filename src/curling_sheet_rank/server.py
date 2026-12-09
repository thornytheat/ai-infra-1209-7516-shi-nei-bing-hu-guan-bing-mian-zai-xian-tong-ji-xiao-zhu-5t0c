"""Standard-library ThreadingHTTPServer exposing curling sheet ranking endpoints."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .curl_div_mixer import CurlCandidateItem, QuotaPolicyError
from .curling_rank_ledger import LedgerError
from .batch_dispatch import BatchDispatchCoordinator, ChunkReplayEngine
from .pebble_welford_norm import FeatureNormalizerError
from .pipeline import CurlingSheetOrchestrator
from .rink_eval_suite import EvalSuiteError
from .rink_policy_vault import PolicySpecError
from .rink_wal_store import PolicyTargetMissingError, PolicyVersionConflictError
from .scrape_maint_rerank import MaintenanceRerankError, RerankCandidate, ScrapeWindow
from .sheet_safety_ranker import CandidateScorePacket, SheetRankerError
from .skip_ctx_prep import SkipCtxValidationError


ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness, storage status, and active policy hash"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {"method": "POST", "path": "/api/v1/prep/normalize", "summary": "Normalize skip booking context & raw sheets"},
    {"method": "POST", "path": "/api/v1/pebble/normalize", "summary": "Fit/transform telemetry via Welford normalizer"},
    {"method": "POST", "path": "/api/v1/rank/score", "summary": "Batch-invariant sheet scoring and OOD guard"},
    {"method": "POST", "path": "/api/v1/mix/allocate", "summary": "Hamilton quota & sliding-window curl mixing"},
    {"method": "POST", "path": "/api/v1/rerank", "summary": "End-to-end ranking + UTC scrape window rerank"},
    {"method": "GET", "path": "/api/v1/policy", "summary": "Fetch active policy version and history count"},
    {"method": "POST", "path": "/api/v1/policy/publish", "summary": "Publish new policy with optimistic lock"},
    {"method": "POST", "path": "/api/v1/policy/rollback", "summary": "Rollback policy to prior version"},
    {"method": "GET", "path": "/api/v1/ledger/entries", "summary": "Read hash-chained ledger entries and integrity"},
    {"method": "POST", "path": "/api/v1/ledger/export", "summary": "Atomically fsync & export ledger JSON"},
    {"method": "POST", "path": "/api/v1/eval/metrics", "summary": "Run offline NDCG/MRR/Recall/ILD evaluation"},
    {"method": "POST", "path": "/api/v1/dispatch", "summary": "Version-pinned idempotent order dispatch (same key retries commit once)"},
    {"method": "POST", "path": "/api/v1/replay", "summary": "Chunked shuffled/empty-slot batch replay with single-run equivalence"},
    {"method": "POST", "path": "/api/v1/dispatch/plan", "summary": "Stage an un-ledgered pending roster under a policy pin"},
    {"method": "POST", "path": "/api/v1/dispatch/adjudicate", "summary": "Adjudicate pending rosters against the current effective policy"},
    {"method": "POST", "path": "/api/v1/dispatch/release", "summary": "Release an adjudicated roster to the hash-chained ledger"},
    {"method": "GET", "path": "/api/v1/dispatch/reconcile", "summary": "Cross-check ledger, idempotency, pending rosters, and policy versions"},
]


class CurlingRankHttpServer(ThreadingHTTPServer):
    """HTTP server holding a shared CurlingSheetOrchestrator instance."""

    def __init__(
        self,
        server_address: tuple[str, int],
        orchestrator: CurlingSheetOrchestrator,
        export_dir: str | Path = "/tmp/curling_sheet_rank/exports",
    ) -> None:
        self.orchestrator = orchestrator
        self.export_dir = Path(export_dir)
        # One coordinator per server so same-key concurrent HTTP retries share the
        # process-local single-flight locks; the SQLite key transaction is the backstop.
        self.coordinator = BatchDispatchCoordinator(orchestrator)
        self.replay_engine = ChunkReplayEngine(orchestrator, commit_batch_size=64, cache_enabled=False)
        super().__init__(server_address, RinkHttpHandler)


class RinkHttpHandler(BaseHTTPRequestHandler):
    """JSON request handler for curling sheet ranking endpoints."""

    server: CurlingRankHttpServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        orch = self.server.orchestrator

        if path == "/healthz":
            active = orch.vault.get_active_policy()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "curling_sheet_rank",
                    "policy_version": active.version if active else 0,
                    "config_hash": active.config_hash if active else "none",
                    "degraded_storage": orch.store.degraded_storage,
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
            return

        if path == "/api/v1/policy":
            active = orch.vault.get_active_policy()
            self._send_json(
                HTTPStatus.OK,
                {
                    "active_policy": active.to_dict() if active else None,
                    "history": [h.to_dict() for h in orch.vault.list_history()],
                    "cache_epochs": orch.store.list_cache_epochs(),
                },
            )
            return

        if path == "/api/v1/ledger/entries":
            entries = orch.ledger.list_entries()
            verification = orch.ledger.verify_chain(entries)
            summary = orch.ledger.get_summary()
            self._send_json(
                HTTPStatus.OK,
                {
                    "verification": verification.to_dict(),
                    "summary": summary.to_dict(),
                    "entries": entries,
                },
            )
            return

        if path == "/api/v1/dispatch/reconcile":
            report = self.server.coordinator.reconcile()
            self._send_json(HTTPStatus.OK, report.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown GET path: {path}"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path
        orch = self.server.orchestrator

        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc), "code": "INVALID_JSON"})
            return

        try:
            if path == "/api/v1/prep/normalize":
                req = body.get("request")
                sheets = body.get("sheets")
                if not isinstance(req, dict) or not isinstance(sheets, list):
                    raise SkipCtxValidationError("MISSING_PAYLOAD_FIELDS", "Body requires 'request' object and 'sheets' list")
                outcome = orch.preparer.prepare(req, sheets)
                self._send_json(HTTPStatus.OK, outcome.to_dict())
                return

            if path == "/api/v1/pebble/normalize":
                rows = body.get("rows")
                mask = body.get("valid_mask")
                if not isinstance(rows, list) or not rows:
                    raise FeatureNormalizerError("Body requires non-empty 'rows' list")
                if body.get("fit", False):
                    snap, norm_rows = orch.normalizer.fit_transform(rows, valid_mask=mask)
                    self._send_json(
                        HTTPStatus.OK,
                        {"snapshot": snap.to_dict(), "rows": [r.to_dict() for r in norm_rows]},
                    )
                else:
                    norm_rows = orch.normalizer.transform_batch(rows, valid_mask=mask)
                    self._send_json(HTTPStatus.OK, {"rows": [r.to_dict() for r in norm_rows]})
                return

            if path == "/api/v1/rank/score":
                req_id = str(body.get("request_id") or "").strip()
                raw_packets = body.get("packets")
                if not req_id or not isinstance(raw_packets, list):
                    raise SheetRankerError("Body requires 'request_id' and 'packets' list")
                packets = [
                    CandidateScorePacket(
                        sheet_id=str(p["sheet_id"]),
                        curl_bucket=str(p.get("curl_bucket", "balanced_med")),
                        pebble_density_grade=str(p.get("pebble_density_grade", "balanced")),
                        prior_rating=float(p.get("prior_rating", 1.0)),
                        clipped_z_features={str(k): float(v) for k, v in (p.get("clipped_z_features") or {}).items()},
                        z_l2_norm=float(p.get("z_l2_norm", 0.0)),
                        preference_bonus=float(p.get("preference_bonus", 0.0)),
                        pebble_age_min=float(p.get("pebble_age_min", 45.0)),
                        valid=bool(p.get("valid", True)),
                        explicit_logit=None if p.get("explicit_logit") is None else float(p["explicit_logit"]),
                    )
                    for p in raw_packets
                ]
                res = orch.ranker.score_single_request(req_id, packets)
                self._send_json(HTTPStatus.OK, res.to_dict())
                return

            if path == "/api/v1/mix/allocate":
                raw_items = body.get("candidates")
                target_slots = int(body.get("target_slots", 0))
                if not isinstance(raw_items, list):
                    raise QuotaPolicyError("Body requires 'candidates' list")
                items = [
                    CurlCandidateItem(
                        sheet_id=str(c["sheet_id"]),
                        curl_bucket=str(c["curl_bucket"]),
                        pebble_density_grade=str(c.get("pebble_density_grade", "balanced")),
                        score=float(c.get("score", 0.0)),
                        pebble_age_min=float(c.get("pebble_age_min", 45.0)),
                    )
                    for c in raw_items
                ]
                mixed = orch.mixer.mix(items, target_slots=target_slots)
                self._send_json(HTTPStatus.OK, mixed.to_dict())
                return

            if path == "/api/v1/rerank":
                if "candidates" in body and "session_start_utc" in body and "session_end_utc" in body:
                    candidates = [
                        RerankCandidate(
                            sheet_id=str(c["sheet_id"]),
                            curl_bucket=str(c.get("curl_bucket", "balanced_med")),
                            pebble_density_grade=str(c.get("pebble_density_grade", "balanced")),
                            base_score=float(c.get("base_score", 0.0)),
                            pebble_age_min=float(c.get("pebble_age_min", 45.0)),
                            scrape_windows=tuple(
                                ScrapeWindow.from_raw(str(c["sheet_id"]), w, index=i)
                                for i, w in enumerate(c.get("scrape_windows") or ())
                            ),
                        )
                        for c in body["candidates"]
                    ]
                    outcome = orch.reranker.rerank(
                        candidates=candidates,
                        session_start_utc=int(body["session_start_utc"]),
                        session_end_utc=int(body["session_end_utc"]),
                        prefer_fresh_pebble=bool(body.get("prefer_fresh_pebble", True)),
                    )
                    self._send_json(HTTPStatus.OK, outcome.to_dict())
                    return

                req = body.get("request")
                sheets = body.get("sheets")
                if not isinstance(req, dict) or not isinstance(sheets, list):
                    raise SkipCtxValidationError("MISSING_RERANK_INPUT", "Body requires 'request' and 'sheets'")
                res = orch.rank_sheets(req, sheets)
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/v1/policy/publish":
                if "expected_version" not in body or not isinstance(body.get("payload"), dict):
                    raise PolicySpecError("Body requires integer 'expected_version' and object 'payload'")
                receipt = orch.vault.publish_policy(
                    expected_version=int(body["expected_version"]),
                    new_payload=body["payload"],
                    note=str(body.get("note", "http_publish")),
                )
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/v1/policy/rollback":
                if "expected_version" not in body or "target_version" not in body:
                    raise PolicySpecError("Body requires 'expected_version' and 'target_version'")
                receipt = orch.vault.rollback_policy(
                    expected_version=int(body["expected_version"]),
                    target_version=int(body["target_version"]),
                    note=str(body.get("note", "http_rollback")),
                )
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/v1/ledger/export":
                filename = Path(str(body.get("filename", "ledger_export.json"))).name
                dest = self.server.export_dir / filename
                receipt = orch.ledger.export_atomic_json(dest)
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/v1/eval/metrics":
                if not isinstance(body.get("queries"), list):
                    raise EvalSuiteError("Body requires 'queries' list")
                res = orch.evaluate_benchmark(body)
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/v1/dispatch":
                req = body.get("request")
                sheets = body.get("sheets")
                if not isinstance(req, dict) or not isinstance(sheets, list):
                    raise SkipCtxValidationError(
                        "MISSING_DISPATCH_FIELDS", "Body requires 'request' object and 'sheets' list"
                    )
                receipt = self.server.coordinator.dispatch(
                    req,
                    sheets,
                    idempotency_key=body.get("idempotency_key") or body.get("key"),
                    persist=not bool(body.get("dry_run", False)),
                )
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            if path == "/api/v1/replay":
                dry_run = bool(body.get("dry_run", False))
                keep_results = bool(body.get("keep_results", False))
                if isinstance(body.get("chunks"), list):
                    from .batch_dispatch.chunking import chunk_from_dict

                    chunks = [chunk_from_dict(item) for item in body["chunks"] if isinstance(item, dict)]
                    report = self.server.replay_engine.replay_chunks(
                        chunks,
                        persist=not dry_run,
                        keep_results=keep_results,
                        verify_chain=True,
                    )
                elif isinstance(body.get("orders"), list):
                    report = self.server.replay_engine.replay_orders(
                        body["orders"],
                        persist=not dry_run,
                        keep_results=keep_results,
                        verify_chain=bool(body.get("verify_chain", False)),
                    )
                else:
                    raise ValueError("Replay body requires an 'orders' or 'chunks' list")
                self._send_json(HTTPStatus.OK, report.to_dict())
                return

            if path == "/api/v1/dispatch/plan":
                req = body.get("request")
                sheets = body.get("sheets")
                if not isinstance(req, dict) or not isinstance(sheets, list):
                    raise SkipCtxValidationError(
                        "MISSING_PLAN_FIELDS", "Body requires 'request' object and 'sheets' list"
                    )
                pending = self.server.coordinator.plan_roster(
                    req,
                    sheets,
                    roster_id=body.get("roster_id"),
                    idempotency_key=body.get("idempotency_key") or body.get("key"),
                )
                self._send_json(HTTPStatus.OK, pending.to_dict())
                return

            if path == "/api/v1/dispatch/adjudicate":
                roster_ids = body.get("roster_ids")
                if roster_ids is not None and not isinstance(roster_ids, list):
                    raise ValueError("'roster_ids' must be a list or omitted")
                decisions = self.server.coordinator.adjudicate(roster_ids)
                self._send_json(
                    HTTPStatus.OK,
                    {"decisions": [decision.to_dict() for decision in decisions]},
                )
                return

            if path == "/api/v1/dispatch/release":
                roster_id = body.get("roster_id")
                mode = str(body.get("mode", "as_planned"))
                if body.get("adjudicate_first") or not roster_id:
                    report = self.server.coordinator.release_dispatchable(
                        [roster_id] if roster_id else None,
                        mode=mode,
                    )
                    self._send_json(HTTPStatus.OK, report)
                    return
                receipt = self.server.coordinator.release_roster(roster_id, mode=mode)
                self._send_json(HTTPStatus.OK, receipt.to_dict())
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown POST path: {path}"})

        except PolicyVersionConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {"error": str(exc), "code": "STALE_POLICY_VERSION", "actual_version": exc.actual_version},
            )
        except (
            SkipCtxValidationError,
            FeatureNormalizerError,
            SheetRankerError,
            QuotaPolicyError,
            MaintenanceRerankError,
            PolicySpecError,
            PolicyTargetMissingError,
            LedgerError,
            EvalSuiteError,
            KeyError,
            TypeError,
            ValueError,
        ) as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": str(exc), "code": getattr(exc, "code", type(exc).__name__)},
            )

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            raise ValueError("Missing Content-Length header")
        length = int(raw_len)
        if length <= 0:
            raise ValueError("Request body cannot be empty")
        raw_bytes = self.rfile.read(length)
        decoded = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("JSON body must be an object")
        return decoded

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def create_server(
    host: str | None = None,
    port: int | None = None,
    db_path: str | Path | None = None,
    export_dir: str | Path | None = None,
) -> CurlingRankHttpServer:
    resolved_host = host or os.environ.get("CURLING_HOST", "0.0.0.0")
    resolved_port = port if port is not None else int(os.environ.get("CURLING_PORT", "8000"))
    resolved_db = db_path or os.environ.get("CURLING_DB_PATH", "/tmp/curling_sheet_rank/rink_state.sqlite")
    resolved_export = export_dir or os.environ.get("CURLING_EXPORT_DIR", "/tmp/curling_sheet_rank/exports")
    orch = CurlingSheetOrchestrator(db_path=resolved_db)
    return CurlingRankHttpServer((resolved_host, resolved_port), orchestrator=orch, export_dir=resolved_export)


def main() -> None:
    srv = create_server()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
