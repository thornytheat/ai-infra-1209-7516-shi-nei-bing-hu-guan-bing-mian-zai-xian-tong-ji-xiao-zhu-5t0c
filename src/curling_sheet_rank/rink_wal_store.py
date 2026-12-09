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
            slate_json = json.dumps(slate, sort_keys=True, ensure_ascii=False)
            excluded_json = json.dumps(excluded, sort_keys=True, ensure_ascii=False)
            diag_json = json.dumps(diagnostics, sort_keys=True, ensure_ascii=False)
            body = json.dumps(
                {
                    "seq": next_seq,
                    "request_id": request_id,
                    "config_hash": config_hash,
                    "prev_hash": prev_hash,
                    "slate_json": slate_json,
                    "excluded_json": excluded_json,
                    "diagnostics_json": diag_json,
                    "created_utc": now,
                },
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
            entry_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()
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
            out: list[dict[str, Any]] = []
            for r in rows:
                out.append(
                    {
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
                )
            return out
        finally:
            conn.close()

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
