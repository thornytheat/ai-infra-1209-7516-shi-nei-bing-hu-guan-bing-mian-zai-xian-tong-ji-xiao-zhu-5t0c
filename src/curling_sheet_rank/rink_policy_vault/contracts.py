"""Contracts and validation rules for curling rink quota & scrape-window policies."""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any


class PolicySpecError(ValueError):
    """Raised when a policy payload fails structural or numeric validation."""


def validate_policy_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalize a rink policy configuration dictionary."""
    if not isinstance(payload, dict):
        raise PolicySpecError("Policy payload must be a JSON object")

    cleaned = dict(payload)
    temperature = float(cleaned.get("temperature", 1.25))
    if not math.isfinite(temperature) or temperature <= 0.0:
        raise PolicySpecError(f"temperature must be positive finite, got {temperature}")
    cleaned["temperature"] = temperature

    ood_znorm = float(cleaned.get("ood_znorm_threshold", 4.8))
    if not math.isfinite(ood_znorm) or ood_znorm <= 0.0:
        raise PolicySpecError(f"ood_znorm_threshold must be positive finite, got {ood_znorm}")
    cleaned["ood_znorm_threshold"] = ood_znorm

    ood_energy = float(cleaned.get("ood_energy_threshold", 5.5))
    if not math.isfinite(ood_energy):
        raise PolicySpecError(f"ood_energy_threshold must be finite, got {ood_energy}")
    cleaned["ood_energy_threshold"] = ood_energy

    weights = cleaned.get("curl_bucket_weights")
    if not isinstance(weights, dict) or not weights:
        raise PolicySpecError("curl_bucket_weights must be a non-empty mapping")
    norm_weights: dict[str, float] = {}
    weight_sum = 0.0
    for bucket, val in weights.items():
        w = float(val)
        if not math.isfinite(w) or w < 0.0:
            raise PolicySpecError(f"Invalid curl_bucket_weights[{bucket!r}] = {val}")
        norm_weights[str(bucket)] = w
        weight_sum += w
    if weight_sum <= 0.0:
        raise PolicySpecError("Sum of curl_bucket_weights must be positive")
    cleaned["curl_bucket_weights"] = norm_weights

    win_size = int(cleaned.get("sliding_window_size", 3))
    if win_size < 1:
        raise PolicySpecError(f"sliding_window_size must be >= 1, got {win_size}")
    cleaned["sliding_window_size"] = win_size

    max_consec = int(cleaned.get("max_consecutive_same_curl", 1))
    if max_consec < 1:
        raise PolicySpecError(f"max_consecutive_same_curl must be >= 1, got {max_consec}")
    cleaned["max_consecutive_same_curl"] = max_consec

    buf_sec = int(cleaned.get("scrape_buffer_seconds", 900))
    if buf_sec < 0:
        raise PolicySpecError(f"scrape_buffer_seconds must be >= 0, got {buf_sec}")
    cleaned["scrape_buffer_seconds"] = buf_sec

    fresh_age = float(cleaned.get("fresh_pebble_max_age_min", 90.0))
    if not math.isfinite(fresh_age) or fresh_age <= 0.0:
        raise PolicySpecError(f"fresh_pebble_max_age_min must be positive, got {fresh_age}")
    cleaned["fresh_pebble_max_age_min"] = fresh_age

    cleaned["fresh_pebble_bonus"] = float(cleaned.get("fresh_pebble_bonus", 0.45))
    cleaned["near_scrape_penalty"] = float(cleaned.get("near_scrape_penalty", 0.65))
    if "policy_id" not in cleaned or not str(cleaned["policy_id"]).strip():
        cleaned["policy_id"] = "rink-policy"
    return cleaned


@dataclass(frozen=True)
class RinkPolicySnapshot:
    version: int
    policy_id: str
    config_hash: str
    payload: dict[str, Any]
    note: str
    created_utc: str
    degraded_storage: bool
    fallback_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "policy_id": self.policy_id,
            "config_hash": self.config_hash,
            "payload": self.payload,
            "note": self.note,
            "created_utc": self.created_utc,
            "degraded_storage": self.degraded_storage,
            "fallback_reason": self.fallback_reason,
        }


@dataclass(frozen=True)
class PolicyMutationReceipt:
    action: str
    previous_version: int
    active_snapshot: RinkPolicySnapshot
    invalidated_caches: tuple[str, ...]
    epoch_counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "previous_version": self.previous_version,
            "active_snapshot": self.active_snapshot.to_dict(),
            "invalidated_caches": list(self.invalidated_caches),
            "epoch_counts": dict(self.epoch_counts),
        }
