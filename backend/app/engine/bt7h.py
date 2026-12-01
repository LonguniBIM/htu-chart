"""Pure causal BT_7H 405m zone state machine and overlay projection (ARCH-001, R05)."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from app.engine.instruments import infer_root_symbol
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds

BT7H_CALCULATION_VERSION = "bt7h_v1"
BT7H_DEFAULT_COLOR = "#a855f7"


def compute_bt7h_zone_id(
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    calculation_version: str,
    kind: Literal["HIGH", "LOW"],
    bar1_time_utc: int,
    bar2_time_utc: int,
) -> str:
    """Compute a deterministic zone_id from source identity, version, kind, and bar anchors."""
    if not isinstance(live_mode, bool):
        raise ValueError(f"live_mode must be a bool, got {type(live_mode).__name__}")
    if kind not in {"HIGH", "LOW"}:
        raise ValueError(f"kind must be 'HIGH' or 'LOW', got {kind!r}")
    if isinstance(bar1_time_utc, bool) or not isinstance(bar1_time_utc, int):
        raise ValueError("bar1_time_utc must be an integer Unix timestamp")
    if isinstance(bar2_time_utc, bool) or not isinstance(bar2_time_utc, int):
        raise ValueError("bar2_time_utc must be an integer Unix timestamp")

    payload = json.dumps(
        [
            provider.strip().lower(),
            live_mode,
            contract_id.strip().upper(),
            calculation_version.strip(),
            kind,
            bar1_time_utc,
            bar2_time_utc,
        ],
        separators=(",", ":"),
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return f"bt7h-{digest[:16]}"


@dataclass(frozen=True)
class BT7HZone:
    """Causal 405m BT_7H zone with separate close-time lifecycle and visual bar-open anchors."""

    zone_id: str
    kind: Literal["HIGH", "LOW"]
    provider: str
    live_mode: bool
    contract_id: str
    calculation_version: str
    bar1_time_utc: int
    bar2_time_utc: int
    activated_at_close_utc: int
    invalidated_at_close_utc: int | None
    closed_by_bar_time_utc: int | None
    bot: float
    mid: float
    top: float
    status: Literal["ACTIVE", "CLOSED"]


@dataclass(frozen=True)
class BT7HState:
    """Checkpoint-serializable forward state for the 405m BT_7H state machine."""

    active_high: BT7HZone | None = None
    active_low: BT7HZone | None = None
    prev_closed_bar: OHLCVBar | None = None
    last_bar_time_utc: int | None = None
    bars_processed: int = 0
    history_truncated: bool = False


def _validate_bar(bar: OHLCVBar, *, label: str = "bar", prev_time: int | None = None) -> int:
    if not isinstance(bar, OHLCVBar):
        raise ValueError(f"{label} must be an OHLCVBar")
    if isinstance(bar.time, bool) or not isinstance(bar.time, int):
        raise ValueError(f"{label}.time must be an int")
    if prev_time is not None and bar.time <= prev_time:
        raise ValueError(
            f"{label} timestamps must be strictly increasing: {bar.time} <= {prev_time}"
        )
    for fname in ("open", "high", "low", "close"):
        val = getattr(bar, fname)
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise ValueError(f"{label}.{fname} must be numeric")
        fval = float(val)
        if not math.isfinite(fval) or fval <= 0.0:
            raise ValueError(f"{label}.{fname} must be finite and > 0")
    vol = bar.volume
    if isinstance(vol, bool) or not isinstance(vol, (int, float)):
        raise ValueError(f"{label}.volume must be numeric")
    fvol = float(vol)
    if not math.isfinite(fvol) or fvol < 0.0:
        raise ValueError(f"{label}.volume must be finite and >= 0")
    if float(bar.low) > float(bar.high):
        raise ValueError(f"{label} has low > high")
    return bar.time


def _resolve_effective_root_symbol(
    contract_id: str,
    root_symbol: str | None,
) -> str | None:
    if root_symbol is not None and root_symbol.strip():
        return root_symbol.strip().upper()
    if contract_id.strip():
        return infer_root_symbol(contract_id)
    return None


def step_bt7h_state(
    state: BT7HState | None,
    bar: OHLCVBar,
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
    contract_id: str = "",
    root_symbol: str | None = None,
    calculation_version: str = BT7H_CALCULATION_VERSION,
    history_truncated: bool | None = None,
) -> tuple[BT7HState, list[BT7HZone]]:
    """Advance the BT_7H state machine by one closed 405m bar without mutating prior state."""
    if not isinstance(live_mode, bool):
        raise ValueError(f"live_mode must be a bool, got {type(live_mode).__name__}")
    cur = BT7HState() if state is None else state
    if not isinstance(cur, BT7HState):
        raise ValueError("state must be BT7HState or None")

    eff_truncated = cur.history_truncated or bool(history_truncated)
    if not isinstance(bar, OHLCVBar):
        raise ValueError("bar must be an OHLCVBar")

    if not bar.is_closed:
        _validate_bar(bar, label="bar", prev_time=None)
        if eff_truncated != cur.history_truncated:
            return replace(cur, history_truncated=eff_truncated), []
        return cur, []

    _validate_bar(bar, label="bar", prev_time=cur.last_bar_time_utc)

    norm_provider = provider.strip().lower()
    norm_contract = contract_id.strip().upper()
    norm_version = calculation_version.strip() or BT7H_CALCULATION_VERSION
    eff_root = _resolve_effective_root_symbol(norm_contract, root_symbol)
    _, curr_close_end_utc = bucket_bounds(bar.time, "405m", root_symbol=eff_root)

    closed_now: list[BT7HZone] = []
    next_low = cur.active_low
    next_high = cur.active_high
    curr_close = float(bar.close)

    # 1. Invalidation check first on closed 405m bar.
    if next_low is not None and curr_close < next_low.mid:
        closed_low = replace(
            next_low,
            status="CLOSED",
            invalidated_at_close_utc=curr_close_end_utc,
            closed_by_bar_time_utc=bar.time,
        )
        closed_now.append(closed_low)
        next_low = None

    if next_high is not None and curr_close > next_high.mid:
        closed_high = replace(
            next_high,
            status="CLOSED",
            invalidated_at_close_utc=curr_close_end_utc,
            closed_by_bar_time_utc=bar.time,
        )
        closed_now.append(closed_high)
        next_high = None

    # 2. Creation check second on [prev, curr].
    prev = cur.prev_closed_bar
    if prev is not None:
        prev_is_green = float(prev.close) >= float(prev.open)
        curr_is_green = curr_close >= float(bar.open)

        if next_low is None and (not prev_is_green) and curr_is_green:
            bot = min(float(prev.close), float(bar.open))
            top = curr_close
            mid = (bot + top) / 2.0
            next_low = BT7HZone(
                zone_id=compute_bt7h_zone_id(
                    provider=norm_provider,
                    live_mode=live_mode,
                    contract_id=norm_contract,
                    calculation_version=norm_version,
                    kind="LOW",
                    bar1_time_utc=prev.time,
                    bar2_time_utc=bar.time,
                ),
                kind="LOW",
                provider=norm_provider,
                live_mode=live_mode,
                contract_id=norm_contract,
                calculation_version=norm_version,
                bar1_time_utc=prev.time,
                bar2_time_utc=bar.time,
                activated_at_close_utc=curr_close_end_utc,
                invalidated_at_close_utc=None,
                closed_by_bar_time_utc=None,
                bot=bot,
                mid=mid,
                top=top,
                status="ACTIVE",
            )

        if next_high is None and prev_is_green and (not curr_is_green):
            top = max(float(prev.close), float(bar.open))
            bot = curr_close
            mid = (bot + top) / 2.0
            next_high = BT7HZone(
                zone_id=compute_bt7h_zone_id(
                    provider=norm_provider,
                    live_mode=live_mode,
                    contract_id=norm_contract,
                    calculation_version=norm_version,
                    kind="HIGH",
                    bar1_time_utc=prev.time,
                    bar2_time_utc=bar.time,
                ),
                kind="HIGH",
                provider=norm_provider,
                live_mode=live_mode,
                contract_id=norm_contract,
                calculation_version=norm_version,
                bar1_time_utc=prev.time,
                bar2_time_utc=bar.time,
                activated_at_close_utc=curr_close_end_utc,
                invalidated_at_close_utc=None,
                closed_by_bar_time_utc=None,
                bot=bot,
                mid=mid,
                top=top,
                status="ACTIVE",
            )

    next_state = BT7HState(
        active_high=next_high,
        active_low=next_low,
        prev_closed_bar=bar,
        last_bar_time_utc=bar.time,
        bars_processed=cur.bars_processed + 1,
        history_truncated=eff_truncated,
    )
    return next_state, closed_now


def compute_bt7h_zones(
    bars_405m: Sequence[OHLCVBar],
    *,
    provider: str = "topstepx",
    live_mode: bool = False,
    contract_id: str = "",
    root_symbol: str | None = None,
    calculation_version: str = BT7H_CALCULATION_VERSION,
    history_truncated: bool = False,
    initial_state: BT7HState | None = None,
) -> list[BT7HZone]:
    """Evaluate all closed 405m bars causally and return deterministic BT_7H zones."""
    prev_time = initial_state.last_bar_time_utc if initial_state is not None else None
    for idx, bar in enumerate(bars_405m):
        prev_time = _validate_bar(bar, label=f"bars_405m[{idx}]", prev_time=prev_time)

    zones: list[BT7HZone] = []
    state = initial_state
    for bar in bars_405m:
        if not bar.is_closed:
            continue
        state, closed_now = step_bt7h_state(
            state,
            bar,
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            root_symbol=root_symbol,
            calculation_version=calculation_version,
            history_truncated=history_truncated,
        )
        zones.extend(closed_now)

    if state is not None:
        if state.active_high is not None:
            zones.append(state.active_high)
        if state.active_low is not None:
            zones.append(state.active_low)

    zones.sort(key=lambda z: (z.activated_at_close_utc, 0 if z.kind == "HIGH" else 1))
    return zones


def active_bt7h_zones_at(
    zones: Sequence[BT7HZone],
    ts_utc: int,
) -> tuple[BT7HZone | None, BT7HZone | None]:
    """Return (active_high, active_low) at close timestamp ts_utc under [activated, invalidated)."""
    if isinstance(ts_utc, bool) or not isinstance(ts_utc, int):
        raise ValueError("ts_utc must be an integer Unix timestamp")

    active_high: BT7HZone | None = None
    active_low: BT7HZone | None = None
    for zone in zones:
        if zone.activated_at_close_utc > ts_utc:
            continue
        if zone.invalidated_at_close_utc is not None and ts_utc >= zone.invalidated_at_close_utc:
            continue
        if zone.kind == "HIGH":
            if (
                active_high is None
                or zone.activated_at_close_utc > active_high.activated_at_close_utc
            ):
                active_high = zone
        else:
            if (
                active_low is None
                or zone.activated_at_close_utc > active_low.activated_at_close_utc
            ):
                active_low = zone
    return active_high, active_low


def bt7h_zones_to_overlay_boxes(
    zones: Sequence[BT7HZone],
    *,
    right_edge_time_utc: int,
    color: str = BT7H_DEFAULT_COLOR,
    include_midpoint: bool = True,
    show_closed: bool = True,
    history_truncated: bool = False,
) -> list[dict[str, Any]]:
    """Project BT7HZone instances into AgentIndicatorBox-compatible overlay dictionaries."""
    if isinstance(right_edge_time_utc, bool) or not isinstance(right_edge_time_utc, int):
        raise ValueError("right_edge_time_utc must be an integer Unix timestamp")

    boxes: list[dict[str, Any]] = []
    for zone in zones:
        if not show_closed and zone.status == "CLOSED":
            continue
        is_closed = zone.status == "CLOSED"
        end_time = (
            zone.closed_by_bar_time_utc
            if is_closed and zone.closed_by_bar_time_utc is not None
            else max(zone.bar2_time_utc, right_edge_time_utc)
        )
        boxes.append(
            {
                "kind": "bt7h_high" if zone.kind == "HIGH" else "bt7h_low",
                "direction": "bearish" if zone.kind == "HIGH" else "bullish",
                "top": zone.top,
                "bottom": zone.bot,
                "midpoint": zone.mid if include_midpoint else None,
                "start_time": zone.bar2_time_utc,
                "end_time": end_time,
                "detected_at_time": zone.activated_at_close_utc,
                "invalidated_at_close_utc": zone.invalidated_at_close_utc,
                "source_bar_refs": [zone.bar1_time_utc, zone.bar2_time_utc],
                "invalidated": is_closed,
                "mitigated": False,
                "history_truncated": bool(history_truncated),
                "label": "BT_7H_HIGH" if zone.kind == "HIGH" else "BT_7H_LOW",
                "color": color,
            }
        )
    return boxes
