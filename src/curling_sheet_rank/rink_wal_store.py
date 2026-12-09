"""SQLite WAL state persistence for policy revisions, baselines, and hash-chained ledger."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any


class RinkStorageError(RuntimeError):
    """Base exception for curling rink SQLite persistence failures."""


class PolicyVersionConflictError(RinkStorageError):
    """Raised when expected_version does not match the active policy revision."""

    def __init__(self, expected_version: int, actual_version: int) -> None:
        super().__init__(
            f"Stale expected_version={expected_version}; active policy version is {actual_version}"
        )
        self.expected_version = expected_version
        self.actual_version = actual_version


class PolicyTargetMissingError(RinkStorageError):
    """Raised when a rollback target version does not exist."""


def compute_policy_digest(payload: dict[str, Any]) -> str:
    """Compute a canonical SHA-256 hex digest for a policy configuration mapping."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def utc_now_iso() -> str:
    """Return current UTC ISO-8601 timestamp with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ledger_entry_hash(
    *,
    seq: int,
    request_id: str,
    config_hash: str,
    prev_hash: str,
    slate: list[dict[str, Any]],
    excluded: list[dict[str, Any]],
    diagnostics: dict[str, Any],
    created_utc: str,
) -> str:
    """Canonical SHA-256 hash preimage shared by single and batched ledger appends."""
    slate_json = json.dumps(slate, sort_keys=True, ensure_ascii=False)
    excluded_json = json.dumps(excluded, sort_keys=True, ensure_ascii=False)
    diag_json = json.dumps(diagnostics, sort_keys=True, ensure_ascii=False)
    body = json.dumps(
        {
            "seq": seq,
            "request_id": request_id,
            "config_hash": config_hash,
            "prev_hash": prev_hash,
            "slate_json": slate_json,
            "excluded_json": excluded_json,
            "diagnostics_json": diag_json,
            "created_utc": created_utc,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class StoredPolicyRevision:
    version: int
    policy_id: str
    config_hash: str
    payload: dict[str, Any]
    is_active: bool
    note: str
    created_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "policy_id": self.policy_id,
            "config_hash": self.config_hash,
            "payload": self.payload,
            "is_active": self.is_active,
            "note": self.note,
            "created_utc": self.created_utc,
        }


class RinkWalStore:
    """SQLite WAL-backed store with blocker-file fallback and BEGIN IMMEDIATE locking."""

    def __init__(self, db_path: str | Path) -> None:
        requested = Path(db_path)
        self.requested_path = str(requested)
        self.degraded_storage = False
        self.fallback_reason: str | None = None
        self.active_path = self._resolve_writable_db_path(requested)
        self._init_schema()

    def _has_file_blocker(self, target: Path) -> str | None:
        probe = target.parent
        while probe != probe.parent:
            if probe.exists() and probe.is_file():
                return f"Ancestor path is a regular file: {probe}"
            probe = probe.parent
        if target.exists() and target.is_dir():
            return f"Target DB path is a directory: {target}"
        return None

    def _resolve_writable_db_path(self, requested: Path) -> str:
        blocker_msg = self._has_file_blocker(requested)
        if blocker_msg is None:
            try:
                requested.parent.mkdir(parents=True, exist_ok=True)
                probe_conn = sqlite3.connect(str(requested), timeout=5.0, isolation_level=None)
                probe_conn.execute("PRAGMA journal_mode=WAL;")
                probe_conn.close()
                return str(requested)
            except (OSError, sqlite3.Error) as exc:
                blocker_msg = f"{type(exc).__name__}: {exc}"

        self.degraded_storage = True
        self.fallback_reason = blocker_msg or "Requested SQLite path is not writable"
        fallback_dir = Path(tempfile.gettempdir()) / "curling_sheet_rank_fallback"
        try:
            fallback_dir.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha1(str(requested).encode("utf-8")).hexdigest()[:10]
            fallback_db = fallback_dir / f"rink_{os.getpid()}_{digest}.sqlite"
            probe_conn = sqlite3.connect(str(fallback_db), timeout=5.0, isolation_level=None)
            probe_conn.execute("PRAGMA journal_mode=WAL;")
            probe_conn.close()
            return str(fallback_db)
        except (OSError, sqlite3.Error):
            return ":memory:"

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.active_path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        conn = self._open_connection()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS policy_revisions (
                    version INTEGER PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0,
                    note TEXT NOT NULL,
                    created_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ledger_chain (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    entry_hash TEXT NOT NULL,
                    slate_json TEXT NOT NULL,
                    excluded_json TEXT NOT NULL,
                    diagnostics_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS telemetry_baselines (
                    baseline_key TEXT PRIMARY KEY,
                    config_hash TEXT NOT NULL,
                    stats_json TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cache_epochs (
                    cache_name TEXT PRIMARY KEY,
                    config_hash TEXT NOT NULL,
                    invalidation_count INTEGER NOT NULL DEFAULT 0,
                    updated_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS dispatch_idempotency (
                    scope TEXT NOT NULL,
                    idempotency_key TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    policy_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    ledger_seq INTEGER NOT NULL,
                    ledger_entry_hash TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    created_utc TEXT NOT NULL,
                    PRIMARY KEY (scope, idempotency_key)
                );
                CREATE TABLE IF NOT EXISTS pending_rosters (
                    roster_id TEXT PRIMARY KEY,
                    idempotency_key TEXT,
                    request_id TEXT NOT NULL,
                    policy_version INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    raw_request_json TEXT NOT NULL,
                    raw_sheets_json TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    adjudication_json TEXT,
                    ledger_seq INTEGER,
                    ledger_entry_hash TEXT,
                    created_utc TEXT NOT NULL,
                    updated_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_pending_rosters_status
                    ON pending_rosters(status);
                CREATE INDEX IF NOT EXISTS idx_pending_rosters_key
                    ON pending_rosters(idempotency_key);
                """
            )
        finally:
            conn.close()

    def ensure_seed_policy(self, payload: dict[str, Any], note: str = "seed_bootstrap") -> StoredPolicyRevision:
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT version, policy_id, config_hash, payload_json, is_active, note, created_utc "
                "FROM policy_revisions WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT;")
                return self._row_to_revision(row)
            policy_id = str(payload.get("policy_id", "rink-default-v1"))
            clean_payload = dict(payload)
            clean_payload["version"] = 1
            config_hash = compute_policy_digest(clean_payload)
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO policy_revisions (version, policy_id, config_hash, payload_json, is_active, note, created_utc) "
                "VALUES (?, ?, ?, ?, 1, ?, ?)",
                (1, policy_id, config_hash, json.dumps(clean_payload, sort_keys=True, ensure_ascii=False), note, now),
            )
            conn.execute("COMMIT;")
            return StoredPolicyRevision(
                version=1,
                policy_id=policy_id,
                config_hash=config_hash,
                payload=clean_payload,
                is_active=True,
                note=note,
                created_utc=now,
            )
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def fetch_active_policy(self) -> StoredPolicyRevision | None:
        conn = self._open_connection()
        try:
            row = conn.execute(
                "SELECT version, policy_id, config_hash, payload_json, is_active, note, created_utc "
                "FROM policy_revisions WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            return self._row_to_revision(row) if row is not None else None
        finally:
            conn.close()

    def list_policy_revisions(self) -> list[StoredPolicyRevision]:
        conn = self._open_connection()
        try:
            rows = conn.execute(
                "SELECT version, policy_id, config_hash, payload_json, is_active, note, created_utc "
                "FROM policy_revisions ORDER BY version ASC"
            ).fetchall()
            return [self._row_to_revision(r) for r in rows]
        finally:
            conn.close()

    def publish_policy(
        self,
        expected_version: int,
        payload: dict[str, Any],
        note: str = "policy_publish",
    ) -> StoredPolicyRevision:
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            active = conn.execute(
                "SELECT version FROM policy_revisions WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            current_version = int(active["version"]) if active is not None else 0
            if expected_version != current_version:
                conn.execute("ROLLBACK;")
                raise PolicyVersionConflictError(expected_version, current_version)
            max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS max_ver FROM policy_revisions").fetchone()
            next_version = int(max_row["max_ver"]) + 1
            clean_payload = dict(payload)
            clean_payload["version"] = next_version
            policy_id = str(clean_payload.get("policy_id", f"rink-policy-v{next_version}"))
            config_hash = compute_policy_digest(clean_payload)
            now = utc_now_iso()
            conn.execute("UPDATE policy_revisions SET is_active = 0 WHERE is_active = 1")
            conn.execute(
                "INSERT INTO policy_revisions (version, policy_id, config_hash, payload_json, is_active, note, created_utc) "
                "VALUES (?, ?, ?, ?, 1, ?, ?)",
                (
                    next_version,
                    policy_id,
                    config_hash,
                    json.dumps(clean_payload, sort_keys=True, ensure_ascii=False),
                    note,
                    now,
                ),
            )
            conn.execute("COMMIT;")
            return StoredPolicyRevision(
                version=next_version,
                policy_id=policy_id,
                config_hash=config_hash,
                payload=clean_payload,
                is_active=True,
                note=note,
                created_utc=now,
            )
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def rollback_policy(
        self,
        expected_version: int,
        target_version: int,
        note: str = "policy_rollback",
    ) -> StoredPolicyRevision:
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            active = conn.execute(
                "SELECT version FROM policy_revisions WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            current_version = int(active["version"]) if active is not None else 0
            if expected_version != current_version:
                conn.execute("ROLLBACK;")
                raise PolicyVersionConflictError(expected_version, current_version)
            target_row = conn.execute(
                "SELECT policy_id, payload_json FROM policy_revisions WHERE version = ?",
                (target_version,),
            ).fetchone()
            if target_row is None:
                conn.execute("ROLLBACK;")
                raise PolicyTargetMissingError(f"Target policy version {target_version} does not exist")
            max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS max_ver FROM policy_revisions").fetchone()
            next_version = int(max_row["max_ver"]) + 1
            target_payload = json.loads(target_row["payload_json"])
            target_payload["version"] = next_version
            target_payload["rolled_back_from"] = current_version
            target_payload["rolled_back_to"] = target_version
            config_hash = compute_policy_digest(target_payload)
            now = utc_now_iso()
            policy_id = str(target_row["policy_id"])
            conn.execute("UPDATE policy_revisions SET is_active = 0 WHERE is_active = 1")
            conn.execute(
                "INSERT INTO policy_revisions (version, policy_id, config_hash, payload_json, is_active, note, created_utc) "
                "VALUES (?, ?, ?, ?, 1, ?, ?)",
                (
                    next_version,
                    policy_id,
                    config_hash,
                    json.dumps(target_payload, sort_keys=True, ensure_ascii=False),
                    f"{note}:v{target_version}",
                    now,
                ),
            )
            conn.execute("COMMIT;")
            return StoredPolicyRevision(
                version=next_version,
                policy_id=policy_id,
                config_hash=config_hash,
                payload=target_payload,
                is_active=True,
                note=f"{note}:v{target_version}",
                created_utc=now,
            )
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def record_cache_epochs(self, cache_names: list[str], config_hash: str) -> dict[str, int]:
        conn = self._open_connection()
        now = utc_now_iso()
        counts: dict[str, int] = {}
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for name in cache_names:
                existing = conn.execute(
                    "SELECT invalidation_count FROM cache_epochs WHERE cache_name = ?",
                    (name,),
                ).fetchone()
                next_count = (int(existing["invalidation_count"]) if existing is not None else 0) + 1
                conn.execute(
                    """
                    INSERT INTO cache_epochs (cache_name, config_hash, invalidation_count, updated_utc)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(cache_name) DO UPDATE SET
                        config_hash = excluded.config_hash,
                        invalidation_count = excluded.invalidation_count,
                        updated_utc = excluded.updated_utc
                    """,
                    (name, config_hash, next_count, now),
                )
                counts[name] = next_count
            conn.execute("COMMIT;")
            return counts
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def list_cache_epochs(self) -> list[dict[str, Any]]:
        conn = self._open_connection()
        try:
            rows = conn.execute(
                "SELECT cache_name, config_hash, invalidation_count, updated_utc FROM cache_epochs ORDER BY cache_name"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def append_ledger_entry(
        self,
        request_id: str,
        config_hash: str,
        slate: list[dict[str, Any]],
        excluded: list[dict[str, Any]],
        diagnostics: dict[str, Any],
    ) -> dict[str, Any]:
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            last = conn.execute(
                "SELECT seq, entry_hash FROM ledger_chain ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            prev_hash = str(last["entry_hash"]) if last is not None else "0" * 64
            next_seq = (int(last["seq"]) if last is not None else 0) + 1
            now = utc_now_iso()
            entry_hash = ledger_entry_hash(
                seq=next_seq,
                request_id=request_id,
                config_hash=config_hash,
                prev_hash=prev_hash,
                slate=slate,
                excluded=excluded,
                diagnostics=diagnostics,
                created_utc=now,
            )
            slate_json = json.dumps(slate, sort_keys=True, ensure_ascii=False)
            excluded_json = json.dumps(excluded, sort_keys=True, ensure_ascii=False)
            diag_json = json.dumps(diagnostics, sort_keys=True, ensure_ascii=False)
            conn.execute(
                """
                INSERT INTO ledger_chain (
                    seq, request_id, config_hash, prev_hash, entry_hash,
                    slate_json, excluded_json, diagnostics_json, created_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (next_seq, request_id, config_hash, prev_hash, entry_hash, slate_json, excluded_json, diag_json, now),
            )
            conn.execute("COMMIT;")
            return {
                "seq": next_seq,
                "request_id": request_id,
                "config_hash": config_hash,
                "prev_hash": prev_hash,
                "entry_hash": entry_hash,
                "slate": slate,
                "excluded": excluded,
                "diagnostics": diagnostics,
                "created_utc": now,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def append_ledger_entries_batch(
        self,
        records: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Append many chain entries in one transaction/connection while keeping the hash chain contiguous.

        Each record must contain request_id, config_hash, slate, excluded, diagnostics.
        The hash preimage is identical to :meth:`append_ledger_entry`, so verification and
        single-run produced chains are mutually compatible.
        """
        if not records:
            return []
        conn = self._open_connection()
        appended: list[dict[str, Any]] = []
        try:
            conn.execute("BEGIN IMMEDIATE;")
            last = conn.execute(
                "SELECT seq, entry_hash FROM ledger_chain ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            prev_hash = str(last["entry_hash"]) if last is not None else "0" * 64
            next_seq = (int(last["seq"]) if last is not None else 0) + 1
            for record in records:
                request_id = str(record["request_id"])
                config_hash = str(record["config_hash"])
                slate = list(record.get("slate") or [])
                excluded = list(record.get("excluded") or [])
                diagnostics = dict(record.get("diagnostics") or {})
                now = utc_now_iso()
                entry_hash = ledger_entry_hash(
                    seq=next_seq,
                    request_id=request_id,
                    config_hash=config_hash,
                    prev_hash=prev_hash,
                    slate=slate,
                    excluded=excluded,
                    diagnostics=diagnostics,
                    created_utc=now,
                )
                conn.execute(
                    """
                    INSERT INTO ledger_chain (
                        seq, request_id, config_hash, prev_hash, entry_hash,
                        slate_json, excluded_json, diagnostics_json, created_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        next_seq,
                        request_id,
                        config_hash,
                        prev_hash,
                        entry_hash,
                        json.dumps(slate, sort_keys=True, ensure_ascii=False),
                        json.dumps(excluded, sort_keys=True, ensure_ascii=False),
                        json.dumps(diagnostics, sort_keys=True, ensure_ascii=False),
                        now,
                    ),
                )
                appended.append(
                    {
                        "seq": next_seq,
                        "request_id": request_id,
                        "config_hash": config_hash,
                        "prev_hash": prev_hash,
                        "entry_hash": entry_hash,
                        "slate": slate,
                        "excluded": excluded,
                        "diagnostics": diagnostics,
                        "created_utc": now,
                    }
                )
                prev_hash = entry_hash
                next_seq += 1
            conn.execute("COMMIT;")
            return appended
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def commit_idempotent_dispatch(
        self,
        *,
        scope: str,
        idempotency_key: str,
        request_id: str,
        policy_version: int,
        config_hash: str,
        slate: list[dict[str, Any]],
        excluded: list[dict[str, Any]],
        diagnostics: dict[str, Any],
        result_json: str,
    ) -> dict[str, Any]:
        """Atomically append the ledger chain entry and record the idempotency receipt.

        If the same ``(scope, idempotency_key)`` was already committed by a concurrent
        caller, no second ledger entry is written and the stored receipt is returned.
        """
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            existing = conn.execute(
                "SELECT ledger_seq, ledger_entry_hash, result_json FROM dispatch_idempotency "
                "WHERE scope = ? AND idempotency_key = ?",
                (scope, idempotency_key),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT;")
                return {
                    "already_committed": True,
                    "ledger_seq": int(existing["ledger_seq"]),
                    "ledger_entry_hash": str(existing["ledger_entry_hash"]),
                    "result": json.loads(existing["result_json"]),
                }

            last = conn.execute(
                "SELECT seq, entry_hash FROM ledger_chain ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            prev_hash = str(last["entry_hash"]) if last is not None else "0" * 64
            next_seq = (int(last["seq"]) if last is not None else 0) + 1
            now = utc_now_iso()
            entry_hash = ledger_entry_hash(
                seq=next_seq,
                request_id=request_id,
                config_hash=config_hash,
                prev_hash=prev_hash,
                slate=slate,
                excluded=excluded,
                diagnostics=diagnostics,
                created_utc=now,
            )
            conn.execute(
                """
                INSERT INTO ledger_chain (
                    seq, request_id, config_hash, prev_hash, entry_hash,
                    slate_json, excluded_json, diagnostics_json, created_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    next_seq,
                    request_id,
                    config_hash,
                    prev_hash,
                    entry_hash,
                    json.dumps(slate, sort_keys=True, ensure_ascii=False),
                    json.dumps(excluded, sort_keys=True, ensure_ascii=False),
                    json.dumps(diagnostics, sort_keys=True, ensure_ascii=False),
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO dispatch_idempotency (
                    scope, idempotency_key, request_id, policy_version, config_hash,
                    ledger_seq, ledger_entry_hash, result_json, created_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scope,
                    idempotency_key,
                    request_id,
                    int(policy_version),
                    config_hash,
                    next_seq,
                    entry_hash,
                    result_json,
                    now,
                ),
            )
            conn.execute("COMMIT;")
            return {
                "already_committed": False,
                "ledger_seq": next_seq,
                "ledger_entry_hash": entry_hash,
                "ledger": {
                    "seq": next_seq,
                    "request_id": request_id,
                    "config_hash": config_hash,
                    "prev_hash": prev_hash,
                    "entry_hash": entry_hash,
                    "created_utc": now,
                },
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def get_idempotency_record(self, scope: str, idempotency_key: str) -> dict[str, Any] | None:
        conn = self._open_connection()
        try:
            row = conn.execute(
                "SELECT scope, idempotency_key, request_id, policy_version, config_hash, "
                "ledger_seq, ledger_entry_hash, result_json, created_utc "
                "FROM dispatch_idempotency WHERE scope = ? AND idempotency_key = ?",
                (scope, idempotency_key),
            ).fetchone()
            if row is None:
                return None
            return {
                "scope": str(row["scope"]),
                "idempotency_key": str(row["idempotency_key"]),
                "request_id": str(row["request_id"]),
                "policy_version": int(row["policy_version"]),
                "config_hash": str(row["config_hash"]),
                "ledger_seq": int(row["ledger_seq"]),
                "ledger_entry_hash": str(row["ledger_entry_hash"]),
                "result": json.loads(row["result_json"]),
                "created_utc": str(row["created_utc"]),
            }
        finally:
            conn.close()

    def list_idempotency_records(self, scope: str | None = None) -> list[dict[str, Any]]:
        conn = self._open_connection()
        try:
            if scope is None:
                rows = conn.execute(
                    "SELECT scope, idempotency_key, request_id, policy_version, config_hash, "
                    "ledger_seq, ledger_entry_hash, created_utc FROM dispatch_idempotency "
                    "ORDER BY rowid ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT scope, idempotency_key, request_id, policy_version, config_hash, "
                    "ledger_seq, ledger_entry_hash, created_utc FROM dispatch_idempotency "
                    "WHERE scope = ? ORDER BY rowid ASC",
                    (scope,),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def save_pending_roster(
        self,
        *,
        roster_id: str,
        idempotency_key: str | None,
        request_id: str,
        policy_version: int,
        config_hash: str,
        raw_request: dict[str, Any],
        raw_sheets: list[dict[str, Any]],
        result: dict[str, Any],
        status: str = "pending",
    ) -> dict[str, Any]:
        conn = self._open_connection()
        now = utc_now_iso()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO pending_rosters (
                    roster_id, idempotency_key, request_id, policy_version, config_hash,
                    raw_request_json, raw_sheets_json, result_json, status,
                    adjudication_json, ledger_seq, ledger_entry_hash, created_utc, updated_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?)
                ON CONFLICT(roster_id) DO UPDATE SET
                    idempotency_key = excluded.idempotency_key,
                    request_id = excluded.request_id,
                    policy_version = excluded.policy_version,
                    config_hash = excluded.config_hash,
                    raw_request_json = excluded.raw_request_json,
                    raw_sheets_json = excluded.raw_sheets_json,
                    result_json = excluded.result_json,
                    status = excluded.status,
                    updated_utc = excluded.updated_utc
                """,
                (
                    roster_id,
                    idempotency_key,
                    request_id,
                    int(policy_version),
                    config_hash,
                    json.dumps(raw_request, sort_keys=True, ensure_ascii=False),
                    json.dumps(raw_sheets, sort_keys=True, ensure_ascii=False),
                    json.dumps(result, sort_keys=True, ensure_ascii=False),
                    status,
                    now,
                    now,
                ),
            )
            conn.execute("COMMIT;")
            return {"roster_id": roster_id, "status": status, "updated_utc": now}
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def get_pending_roster(self, roster_id: str) -> dict[str, Any] | None:
        conn = self._open_connection()
        try:
            row = conn.execute(
                "SELECT roster_id, idempotency_key, request_id, policy_version, config_hash, "
                "raw_request_json, raw_sheets_json, result_json, status, adjudication_json, "
                "ledger_seq, ledger_entry_hash, created_utc, updated_utc "
                "FROM pending_rosters WHERE roster_id = ?",
                (roster_id,),
            ).fetchone()
            return self._pending_row_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def get_pending_roster_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        conn = self._open_connection()
        try:
            row = conn.execute(
                "SELECT roster_id, idempotency_key, request_id, policy_version, config_hash, "
                "raw_request_json, raw_sheets_json, result_json, status, adjudication_json, "
                "ledger_seq, ledger_entry_hash, created_utc, updated_utc "
                "FROM pending_rosters WHERE idempotency_key = ? ORDER BY rowid DESC LIMIT 1",
                (idempotency_key,),
            ).fetchone()
            return self._pending_row_to_dict(row) if row is not None else None
        finally:
            conn.close()

    def list_pending_rosters(self, status: str | None = "pending") -> list[dict[str, Any]]:
        conn = self._open_connection()
        try:
            if status is None:
                rows = conn.execute(
                    "SELECT roster_id, idempotency_key, request_id, policy_version, config_hash, "
                    "raw_request_json, raw_sheets_json, result_json, status, adjudication_json, "
                    "ledger_seq, ledger_entry_hash, created_utc, updated_utc "
                    "FROM pending_rosters ORDER BY rowid ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT roster_id, idempotency_key, request_id, policy_version, config_hash, "
                    "raw_request_json, raw_sheets_json, result_json, status, adjudication_json, "
                    "ledger_seq, ledger_entry_hash, created_utc, updated_utc "
                    "FROM pending_rosters WHERE status = ? ORDER BY rowid ASC",
                    (status,),
                ).fetchall()
            return [self._pending_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def update_pending_roster_adjudication(
        self,
        roster_id: str,
        adjudication: dict[str, Any],
        status: str,
    ) -> None:
        conn = self._open_connection()
        now = utc_now_iso()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE pending_rosters SET adjudication_json = ?, status = ?, updated_utc = ? "
                "WHERE roster_id = ?",
                (json.dumps(adjudication, sort_keys=True, ensure_ascii=False), status, now, roster_id),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def mark_pending_roster_committed(
        self,
        roster_id: str,
        *,
        ledger_seq: int,
        ledger_entry_hash: str,
        result: dict[str, Any] | None = None,
    ) -> None:
        conn = self._open_connection()
        now = utc_now_iso()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            if result is not None:
                conn.execute(
                    "UPDATE pending_rosters SET status = 'committed', ledger_seq = ?, "
                    "ledger_entry_hash = ?, result_json = ?, updated_utc = ? WHERE roster_id = ?",
                    (
                        int(ledger_seq),
                        ledger_entry_hash,
                        json.dumps(result, sort_keys=True, ensure_ascii=False),
                        now,
                        roster_id,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE pending_rosters SET status = 'committed', ledger_seq = ?, "
                    "ledger_entry_hash = ?, updated_utc = ? WHERE roster_id = ?",
                    (int(ledger_seq), ledger_entry_hash, now, roster_id),
                )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    @staticmethod
    def _pending_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "roster_id": str(row["roster_id"]),
            "idempotency_key": row["idempotency_key"],
            "request_id": str(row["request_id"]),
            "policy_version": int(row["policy_version"]),
            "config_hash": str(row["config_hash"]),
            "raw_request": json.loads(row["raw_request_json"]),
            "raw_sheets": json.loads(row["raw_sheets_json"]),
            "result": json.loads(row["result_json"]),
            "status": str(row["status"]),
            "adjudication": json.loads(row["adjudication_json"]) if row["adjudication_json"] else None,
            "ledger_seq": int(row["ledger_seq"]) if row["ledger_seq"] is not None else None,
            "ledger_entry_hash": str(row["ledger_entry_hash"]) if row["ledger_entry_hash"] else None,
            "created_utc": str(row["created_utc"]),
            "updated_utc": str(row["updated_utc"]),
        }

    def read_ledger_entries(self, limit: int | None = None) -> list[dict[str, Any]]:
        conn = self._open_connection()
        try:
            sql = (
                "SELECT seq, request_id, config_hash, prev_hash, entry_hash, "
                "slate_json, excluded_json, diagnostics_json, created_utc "
                "FROM ledger_chain ORDER BY seq ASC"
            )
            if limit is not None and limit > 0:
                sql = f"{sql} LIMIT {int(limit)}"
            rows = conn.execute(sql).fetchall()
            return [self._ledger_row_to_dict(r) for r in rows]
        finally:
            conn.close()

    def iter_ledger_entries(self, batch_size: int = 256):
        """Stream ledger rows in bounded batches without materializing the whole chain."""
        conn = self._open_connection()
        try:
            cursor = conn.execute(
                "SELECT seq, request_id, config_hash, prev_hash, entry_hash, "
                "slate_json, excluded_json, diagnostics_json, created_utc "
                "FROM ledger_chain ORDER BY seq ASC"
            )
            while True:
                rows = cursor.fetchmany(max(1, int(batch_size)))
                if not rows:
                    break
                for row in rows:
                    yield self._ledger_row_to_dict(row)
        finally:
            conn.close()

    @staticmethod
    def _ledger_row_to_dict(r: sqlite3.Row) -> dict[str, Any]:
        return {
            "seq": int(r["seq"]),
            "request_id": str(r["request_id"]),
            "config_hash": str(r["config_hash"]),
            "prev_hash": str(r["prev_hash"]),
            "entry_hash": str(r["entry_hash"]),
            "slate": json.loads(r["slate_json"]),
            "excluded": json.loads(r["excluded_json"]),
            "diagnostics": json.loads(r["diagnostics_json"]),
            "created_utc": str(r["created_utc"]),
        }

    def save_baseline(self, baseline_key: str, config_hash: str, stats: dict[str, Any]) -> None:
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO telemetry_baselines (baseline_key, config_hash, stats_json, updated_utc)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(baseline_key) DO UPDATE SET
                    config_hash = excluded.config_hash,
                    stats_json = excluded.stats_json,
                    updated_utc = excluded.updated_utc
                """,
                (baseline_key, config_hash, json.dumps(stats, sort_keys=True, ensure_ascii=False), utc_now_iso()),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def load_baseline(self, baseline_key: str) -> dict[str, Any] | None:
        conn = self._open_connection()
        try:
            row = conn.execute(
                "SELECT baseline_key, config_hash, stats_json, updated_utc FROM telemetry_baselines WHERE baseline_key = ?",
                (baseline_key,),
            ).fetchone()
            if row is None:
                return None
            return {
                "baseline_key": str(row["baseline_key"]),
                "config_hash": str(row["config_hash"]),
                "stats": json.loads(row["stats_json"]),
                "updated_utc": str(row["updated_utc"]),
            }
        finally:
            conn.close()

    @staticmethod
    def _row_to_revision(row: sqlite3.Row) -> StoredPolicyRevision:
        return StoredPolicyRevision(
            version=int(row["version"]),
            policy_id=str(row["policy_id"]),
            config_hash=str(row["config_hash"]),
            payload=json.loads(row["payload_json"]),
            is_active=bool(row["is_active"]),
            note=str(row["note"]),
            created_utc=str(row["created_utc"]),
        )
