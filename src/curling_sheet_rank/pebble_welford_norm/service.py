"""Single-pass Welford telemetry normalizer for curling sheet features."""

from __future__ import annotations

import math
from typing import Any, Sequence

from .contracts import (
    FeatureNormalizerError,
    IceFeatureSpec,
    IceStatsSnapshot,
    NormalizedIceRow,
    WelfordChannelState,
)


class PebbleWelfordNormalizer:
    """Computes locked single-pass Welford statistics and masked z-scores."""

    def __init__(self, spec: IceFeatureSpec | None = None) -> None:
        self.spec = spec or IceFeatureSpec()
        self._states: dict[str, WelfordChannelState] = {
            ch: WelfordChannelState(channel=ch) for ch in self.spec.channels
        }
        self._locked_snapshot: IceStatsSnapshot | None = None

    @property
    def is_fitted(self) -> bool:
        return self._locked_snapshot is not None

    @property
    def snapshot(self) -> IceStatsSnapshot:
        if self._locked_snapshot is None:
            raise FeatureNormalizerError("Normalizer has not been fitted yet")
        return self._locked_snapshot

    def load_snapshot(self, snapshot: IceStatsSnapshot) -> None:
        if tuple(snapshot.channels) != self.spec.channels:
            raise FeatureNormalizerError(
                f"Snapshot channels {snapshot.channels} mismatch spec {self.spec.channels}"
            )
        self._locked_snapshot = snapshot

    def reset(self) -> None:
        self._states = {ch: WelfordChannelState(channel=ch) for ch in self.spec.channels}
        self._locked_snapshot = None

    def fit(
        self,
        rows: Sequence[dict[str, Any]],
        valid_mask: Sequence[bool] | None = None,
    ) -> IceStatsSnapshot:
        if valid_mask is not None and len(valid_mask) != len(rows):
            raise FeatureNormalizerError("valid_mask length must match rows length")
        self.reset()
        valid_count = 0
        for idx, row in enumerate(rows):
            if valid_mask is not None and not valid_mask[idx]:
                continue
            valid_count += 1
            for ch in self.spec.channels:
                raw_val = self._extract_channel_value(row, ch)
                self._states[ch].update(raw_val)

        if valid_count == 0:
            raise FeatureNormalizerError("Cannot fit Welford normalizer with zero valid telemetry rows")

        means: dict[str, float] = {}
        variances: dict[str, float] = {}
        stds: dict[str, float] = {}
        for ch in self.spec.channels:
            st = self._states[ch]
            var = st.variance(population=self.spec.use_population_var)
            means[ch] = st.mean
            variances[ch] = var
            stds[ch] = math.sqrt(var + self.spec.eps)

        self._locked_snapshot = IceStatsSnapshot(
            channels=self.spec.channels,
            means=means,
            variances=variances,
            stds=stds,
            sample_count=valid_count,
            eps=self.spec.eps,
        )
        return self._locked_snapshot

    def transform_row(
        self,
        row: dict[str, Any],
        row_id: str | None = None,
        valid: bool = True,
    ) -> NormalizedIceRow:
        snap = self.snapshot
        resolved_id = str(row_id or row.get("sheet_id", "unknown"))
        if not valid:
            zeros = {ch: 0.0 for ch in self.spec.channels}
            return NormalizedIceRow(
                row_id=resolved_id,
                valid=False,
                z_features=zeros,
                clipped_z_features=dict(zeros),
                z_l2_norm=0.0,
            )

        z_map: dict[str, float] = {}
        clipped_map: dict[str, float] = {}
        sq_sum = 0.0
        for ch in self.spec.channels:
            raw_val = self._extract_channel_value(row, ch)
            mu = snap.means[ch]
            sigma = snap.stds[ch]
            z = (raw_val - mu) / sigma
            if not math.isfinite(z):
                raise FeatureNormalizerError(f"Non-finite z-score computed for {ch}")
            z_map[ch] = z
            clipped = max(-self.spec.z_clip, min(self.spec.z_clip, z))
            clipped_map[ch] = clipped
            sq_sum += z * z

        return NormalizedIceRow(
            row_id=resolved_id,
            valid=True,
            z_features=z_map,
            clipped_z_features=clipped_map,
            z_l2_norm=math.sqrt(sq_sum),
        )

    def transform_batch(
        self,
        rows: Sequence[dict[str, Any]],
        valid_mask: Sequence[bool] | None = None,
    ) -> list[NormalizedIceRow]:
        if valid_mask is not None and len(valid_mask) != len(rows):
            raise FeatureNormalizerError("valid_mask length must match rows length")
        out: list[NormalizedIceRow] = []
        for idx, row in enumerate(rows):
            is_valid = True if valid_mask is None else bool(valid_mask[idx])
            row_id = str(row.get("sheet_id", f"row-{idx}")) if isinstance(row, dict) else f"row-{idx}"
            out.append(self.transform_row(row, row_id=row_id, valid=is_valid))
        return out

    def fit_transform(
        self,
        rows: Sequence[dict[str, Any]],
        valid_mask: Sequence[bool] | None = None,
    ) -> tuple[IceStatsSnapshot, list[NormalizedIceRow]]:
        snap = self.fit(rows, valid_mask=valid_mask)
        transformed = self.transform_batch(rows, valid_mask=valid_mask)
        return snap, transformed

    @staticmethod
    def _extract_channel_value(row: dict[str, Any], channel: str) -> float:
        if channel not in row:
            raise FeatureNormalizerError(f"Missing telemetry channel: {channel}")
        val = float(row[channel])
        if not math.isfinite(val):
            raise FeatureNormalizerError(f"Non-finite value for channel {channel}: {row[channel]}")
        return val
