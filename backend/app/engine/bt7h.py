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

BT7H_CALCULATION_VERSION = "bt7h_v2"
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
class BT7HPendingZone:
    """In-progress 405m BT_7H reversal waiting for >50% anchor mid-body confirmation."""

    kind: Literal["HIGH", "LOW"]
    anchor_mid_body: float
    first_bar_open: float
    first_bar_time_utc: int
    prev_close: float


@dataclass(frozen=True)
class BT7HState:
    """Checkpoint-serializable forward state for the 405m BT_7H v2 state machine."""

    active_highs: tuple[BT7HZone, ...] = ()
    active_lows: tuple[BT7HZone, ...] = ()
    pending_zone: BT7HPendingZone | None = None
    prev_closed_bar: OHLCVBar | None = None
    last_bar_time_utc: int | None = None
    bars_processed: int = 0
    history_truncated: bool = False

    @property
    def active_high(self) -> BT7HZone | None:
        """Return newest active HIGH zone for legacy callers."""
        return self.active_highs[-1] if self.active_highs else None

    @property
    def active_low(self) -> BT7HZone | None:
        """Return newest active LOW zone for legacy callers."""
        return self.active_lows[-1] if self.active_lows else None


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


def _mid_body(bar: OHLCVBar) -> float:
    return (float(bar.open) + float(bar.close)) / 2.0


def _is_green(bar: OHLCVBar) -> bool:
    return float(bar.close) >= float(bar.open)


def _build_bt7h_zone(
    *,
    kind: Literal["HIGH", "LOW"],
    provider: str,
    live_mode: bool,
    contract_id: str,
    calculation_version: str,
    bar1_time_utc: int,
    bar2_time_utc: int,
    activated_at_close_utc: int,
    bot: float,
    top: float,
    status: Literal["ACTIVE", "CLOSED"] = "ACTIVE",
    invalidated_at_close_utc: int | None = None,
    closed_by_bar_time_utc: int | None = None,
) -> BT7HZone:
    return BT7HZone(
        zone_id=compute_bt7h_zone_id(
            provider=provider,
            live_mode=live_mode,
            contract_id=contract_id,
            calculation_version=calculation_version,
            kind=kind,
            bar1_time_utc=bar1_time_utc,
            bar2_time_utc=bar2_time_utc,
        ),
        kind=kind,
        provider=provider,
        live_mode=live_mode,
        contract_id=contract_id,
        calculation_version=calculation_version,
        bar1_time_utc=bar1_time_utc,
        bar2_time_utc=bar2_time_utc,
        activated_at_close_utc=activated_at_close_utc,
        invalidated_at_close_utc=invalidated_at_close_utc,
        closed_by_bar_time_utc=closed_by_bar_time_utc,
        bot=bot,
        mid=(bot + top) / 2.0,
        top=top,
        status=status,
    )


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
    """Advance the BT_7H v2 state machine by one closed 405m bar without mutating prior state."""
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
    next_lows: list[BT7HZone] = []
    next_highs: list[BT7HZone] = []
    curr_close = float(bar.close)
    curr_open = float(bar.open)
    curr_is_green = _is_green(bar)

    # 1. Independent invalidation of ALL currently active zones on closed 405m bar.
    for zone in cur.active_lows:
        if curr_close < zone.mid:
            closed_now.append(
                replace(
                    zone,
                    status="CLOSED",
                    invalidated_at_close_utc=curr_close_end_utc,
                    closed_by_bar_time_utc=bar.time,
                )
            )
        else:
            next_lows.append(zone)

    for zone in cur.active_highs:
        if curr_close > zone.mid:
            closed_now.append(
                replace(
                    zone,
                    status="CLOSED",
                    invalidated_at_close_utc=curr_close_end_utc,
                    closed_by_bar_time_utc=bar.time,
                )
            )
        else:
            next_highs.append(zone)

    # 2. Creation / Pending Resolution (stacked zones allowed).
    pending = cur.pending_zone
    next_pending: BT7HPendingZone | None = None
    resolved_via_gap = False
    cancelled_pending = False

    if pending is not None:
        if pending.kind == "LOW":
            if curr_open > pending.anchor_mid_body:
                zone = _build_bt7h_zone(
                    kind="LOW",
                    provider=norm_provider,
                    live_mode=live_mode,
                    contract_id=norm_contract,
                    calculation_version=norm_version,
                    bar1_time_utc=pending.first_bar_time_utc,
                    bar2_time_utc=bar.time,
                    activated_at_close_utc=curr_close_end_utc,
                    bot=pending.first_bar_open,
                    top=curr_open,
                )
                resolved_via_gap = True
                if curr_close < zone.mid:
                    closed_now.append(
                        replace(
                            zone,
                            status="CLOSED",
                            invalidated_at_close_utc=curr_close_end_utc,
                            closed_by_bar_time_utc=bar.time,
                        )
                    )
                else:
                    next_lows.append(zone)
            elif curr_is_green:
                if curr_close > pending.anchor_mid_body:
                    next_lows.append(
                        _build_bt7h_zone(
                            kind="LOW",
                            provider=norm_provider,
                            live_mode=live_mode,
                            contract_id=norm_contract,
                            calculation_version=norm_version,
                            bar1_time_utc=pending.first_bar_time_utc,
                            bar2_time_utc=bar.time,
                            activated_at_close_utc=curr_close_end_utc,
                            bot=pending.first_bar_open,
                            top=curr_close,
                        )
                    )
                else:
                    next_pending = replace(pending, prev_close=curr_close)
            else:
                cancelled_pending = True
        else:
            if curr_open < pending.anchor_mid_body:
                zone = _build_bt7h_zone(
                    kind="HIGH",
                    provider=norm_provider,
                    live_mode=live_mode,
                    contract_id=norm_contract,
                    calculation_version=norm_version,
                    bar1_time_utc=pending.first_bar_time_utc,
                    bar2_time_utc=bar.time,
                    activated_at_close_utc=curr_close_end_utc,
                    bot=curr_open,
                    top=pending.first_bar_open,
                )
                resolved_via_gap = True
                if curr_close > zone.mid:
                    closed_now.append(
                        replace(
                            zone,
                            status="CLOSED",
                            invalidated_at_close_utc=curr_close_end_utc,
                            closed_by_bar_time_utc=bar.time,
                        )
                    )
                else:
                    next_highs.append(zone)
            elif not curr_is_green:
                if curr_close < pending.anchor_mid_body:
                    next_highs.append(
                        _build_bt7h_zone(
                            kind="HIGH",
                            provider=norm_provider,
                            live_mode=live_mode,
                            contract_id=norm_contract,
                            calculation_version=norm_version,
                            bar1_time_utc=pending.first_bar_time_utc,
                            bar2_time_utc=bar.time,
                            activated_at_close_utc=curr_close_end_utc,
                            bot=curr_close,
                            top=pending.first_bar_open,
                        )
                    )
                else:
                    next_pending = replace(pending, prev_close=curr_close)
            else:
                cancelled_pending = True

    if (pending is None or cancelled_pending) and not resolved_via_gap:
        prev = cur.prev_closed_bar
        if prev is not None:
            prev_is_green = _is_green(prev)
            prev_mid_body = _mid_body(prev)

            if (not prev_is_green) and curr_is_green:
                if curr_close > prev_mid_body:
                    next_lows.append(
                        _build_bt7h_zone(
                            kind="LOW",
                            provider=norm_provider,
                            live_mode=live_mode,
                            contract_id=norm_contract,
                            calculation_version=norm_version,
                            bar1_time_utc=bar.time,
                            bar2_time_utc=bar.time,
                            activated_at_close_utc=curr_close_end_utc,
                            bot=curr_open,
                            top=curr_close,
                        )
                    )
                else:
                    next_pending = BT7HPendingZone(
                        kind="LOW",
                        anchor_mid_body=prev_mid_body,
                        first_bar_open=curr_open,
                        first_bar_time_utc=bar.time,
                        prev_close=curr_close,
                    )

            if prev_is_green and (not curr_is_green):
                if curr_close < prev_mid_body:
                    next_highs.append(
                        _build_bt7h_zone(
                            kind="HIGH",
                            provider=norm_provider,
                            live_mode=live_mode,
                            contract_id=norm_contract,
                            calculation_version=norm_version,
                            bar1_time_utc=bar.time,
                            bar2_time_utc=bar.time,
                            activated_at_close_utc=curr_close_end_utc,
                            bot=curr_close,
                            top=curr_open,
                        )
                    )
                else:
                    next_pending = BT7HPendingZone(
                        kind="HIGH",
                        anchor_mid_body=prev_mid_body,
                        first_bar_open=curr_open,
                        first_bar_time_utc=bar.time,
                        prev_close=curr_close,
                    )

    next_state = BT7HState(
        active_highs=tuple(next_highs),
        active_lows=tuple(next_lows),
        pending_zone=next_pending,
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
        zones.extend(state.active_highs)
        zones.extend(state.active_lows)

    zones.sort(key=lambda z: (z.activated_at_close_utc, 0 if z.kind == "HIGH" else 1, z.zone_id))
    return zones


def all_active_bt7h_zones_at(
    zones: Sequence[BT7HZone],
    ts_utc: int,
) -> tuple[list[BT7HZone], list[BT7HZone]]:
    """Return all (active_highs, active_lows) valid at ts_utc in [activated, invalidated)."""
    if isinstance(ts_utc, bool) or not isinstance(ts_utc, int):
        raise ValueError("ts_utc must be an integer Unix timestamp")

    active_highs: list[BT7HZone] = []
    active_lows: list[BT7HZone] = []
    for zone in zones:
        if zone.activated_at_close_utc > ts_utc:
            continue
        if zone.invalidated_at_close_utc is not None and ts_utc >= zone.invalidated_at_close_utc:
            continue
        if zone.kind == "HIGH":
            active_highs.append(zone)
        else:
            active_lows.append(zone)

    active_highs.sort(key=lambda z: (z.activated_at_close_utc, z.zone_id))
    active_lows.sort(key=lambda z: (z.activated_at_close_utc, z.zone_id))
    return active_highs, active_lows


def active_bt7h_zones_at(
    zones: Sequence[BT7HZone],
    ts_utc: int,
) -> tuple[BT7HZone | None, BT7HZone | None]:
    """Return newest (active_high, active_low) valid at ts_utc in [activated, invalidated)."""
    active_highs, active_lows = all_active_bt7h_zones_at(zones, ts_utc)
    return (
        active_highs[-1] if active_highs else None,
        active_lows[-1] if active_lows else None,
    )


def eligible_bt7h_zones_for_ltf_bar(
    zones: Sequence[BT7HZone],
    *,
    bar_open_utc: int,
    bar_close_utc: int,
) -> tuple[list[BT7HZone], list[BT7HZone]]:
    """Return (active_highs, active_lows) eligible for LTF bar [bar_open_utc, bar_close_utc)."""
    if isinstance(bar_open_utc, bool) or not isinstance(bar_open_utc, int):
        raise ValueError("bar_open_utc must be an integer Unix timestamp")
    if isinstance(bar_close_utc, bool) or not isinstance(bar_close_utc, int):
        raise ValueError("bar_close_utc must be an integer Unix timestamp")
    if bar_open_utc >= bar_close_utc:
        raise ValueError(
            f"bar_open_utc ({bar_open_utc}) must be strictly < bar_close_utc ({bar_close_utc})"
        )

    active_highs: list[BT7HZone] = []
    active_lows: list[BT7HZone] = []
    for zone in zones:
        if zone.activated_at_close_utc > bar_open_utc:
            continue
        if (
            zone.invalidated_at_close_utc is not None
            and bar_close_utc >= zone.invalidated_at_close_utc
        ):
            continue
        if zone.kind == "HIGH":
            active_highs.append(zone)
        else:
            active_lows.append(zone)

    active_highs.sort(key=lambda z: (z.activated_at_close_utc, z.zone_id))
    active_lows.sort(key=lambda z: (z.activated_at_close_utc, z.zone_id))
    return active_highs, active_lows


def eligible_bt7h_break_zones_for_ltf_bar(
    zones: Sequence[BT7HZone],
    *,
    prev_bar_close_utc: int,
    bar_open_utc: int,
    bar_close_utc: int,
) -> tuple[
    list[tuple[BT7HZone, Literal["POST_BREAK", "CLOSE_BREAK"]]],
    list[tuple[BT7HZone, Literal["POST_BREAK", "CLOSE_BREAK"]]],
]:
    """Return break zones freshly invalidated at prev_bar_close_utc or bar_close_utc."""
    if isinstance(prev_bar_close_utc, bool) or not isinstance(prev_bar_close_utc, int):
        raise ValueError("prev_bar_close_utc must be an integer Unix timestamp")
    if isinstance(bar_open_utc, bool) or not isinstance(bar_open_utc, int):
        raise ValueError("bar_open_utc must be an integer Unix timestamp")
    if isinstance(bar_close_utc, bool) or not isinstance(bar_close_utc, int):
        raise ValueError("bar_close_utc must be an integer Unix timestamp")
    if not (prev_bar_close_utc <= bar_open_utc < bar_close_utc):
        raise ValueError(
            "Timestamps must satisfy prev_bar_close_utc <= bar_open_utc < bar_close_utc: "
            f"{prev_bar_close_utc}, {bar_open_utc}, {bar_close_utc}"
        )

    break_highs: list[tuple[BT7HZone, Literal["POST_BREAK", "CLOSE_BREAK"]]] = []
    break_lows: list[tuple[BT7HZone, Literal["POST_BREAK", "CLOSE_BREAK"]]] = []
    for zone in zones:
        if zone.activated_at_close_utc > bar_open_utc:
            continue
        inv = zone.invalidated_at_close_utc
        if (
            inv is None
            or zone.closed_by_bar_time_utc is None
            or zone.activated_at_close_utc >= inv
        ):
            continue
        if inv == prev_bar_close_utc:
            timing: Literal["POST_BREAK", "CLOSE_BREAK"] = "POST_BREAK"
        elif inv == bar_close_utc:
            timing = "CLOSE_BREAK"
        else:
            continue
        if zone.kind == "HIGH":
            break_highs.append((zone, timing))
        else:
            break_lows.append((zone, timing))

    break_highs.sort(key=lambda item: (item[0].activated_at_close_utc, item[0].zone_id))
    break_lows.sort(key=lambda item: (item[0].activated_at_close_utc, item[0].zone_id))
    return break_highs, break_lows


def _select_active_zones_for_side(
    side_zones: Sequence[BT7HZone],
    *,
    kind: Literal["HIGH", "LOW"],
    reference_price: float | None,
    max_active_per_side: int | None,
) -> list[BT7HZone]:
    if max_active_per_side is None:
        return list(side_zones)
    if reference_price is None:
        return sorted(
            side_zones,
            key=lambda z: (-z.activated_at_close_utc, z.zone_id),
        )[:max_active_per_side]

    containing = sorted(
        (z for z in side_zones if z.bot <= reference_price <= z.top),
        key=lambda z: (abs(z.mid - reference_price), -z.activated_at_close_utc, z.zone_id),
    )
    if kind == "HIGH":
        primary = sorted(
            (z for z in side_zones if z.bot > reference_price),
            key=lambda z: (z.mid - reference_price, -z.activated_at_close_utc, z.zone_id),
        )
        fallback = sorted(
            (z for z in side_zones if z.top < reference_price),
            key=lambda z: (reference_price - z.mid, -z.activated_at_close_utc, z.zone_id),
        )
    else:
        primary = sorted(
            (z for z in side_zones if z.top < reference_price),
            key=lambda z: (reference_price - z.mid, -z.activated_at_close_utc, z.zone_id),
        )
        fallback = sorted(
            (z for z in side_zones if z.bot > reference_price),
            key=lambda z: (z.mid - reference_price, -z.activated_at_close_utc, z.zone_id),
        )
    return (containing + primary + fallback)[:max_active_per_side]


def bt7h_zones_to_overlay_boxes(
    zones: Sequence[BT7HZone],
    *,
    right_edge_time_utc: int,
    color: str = BT7H_DEFAULT_COLOR,
    include_midpoint: bool = True,
    show_closed: bool = False,
    history_truncated: bool = False,
    reference_price: float | None = None,
    max_active_per_side: int | None = 2,
) -> list[dict[str, Any]]:
    """Project BT7HZone instances into AgentIndicatorBox-compatible overlay dictionaries."""
    if isinstance(right_edge_time_utc, bool) or not isinstance(right_edge_time_utc, int):
        raise ValueError("right_edge_time_utc must be an integer Unix timestamp")
    if max_active_per_side is not None and (
        isinstance(max_active_per_side, bool)
        or not isinstance(max_active_per_side, int)
        or max_active_per_side < 0
    ):
        raise ValueError("max_active_per_side must be a non-negative integer or None")

    eff_ref_price: float | None = None
    if reference_price is not None:
        if isinstance(reference_price, bool) or not isinstance(reference_price, (int, float)):
            raise ValueError("reference_price must be a finite number or None")
        f_ref = float(reference_price)
        if math.isfinite(f_ref):
            eff_ref_price = f_ref

    active_highs = [z for z in zones if z.status == "ACTIVE" and z.kind == "HIGH"]
    active_lows = [z for z in zones if z.status == "ACTIVE" and z.kind == "LOW"]
    selected_highs = _select_active_zones_for_side(
        active_highs,
        kind="HIGH",
        reference_price=eff_ref_price,
        max_active_per_side=max_active_per_side,
    )
    selected_lows = _select_active_zones_for_side(
        active_lows,
        kind="LOW",
        reference_price=eff_ref_price,
        max_active_per_side=max_active_per_side,
    )
    selected_zones: list[BT7HZone] = [*selected_highs, *selected_lows]
    if show_closed:
        selected_zones.extend(z for z in zones if z.status == "CLOSED")
    selected_zones.sort(
        key=lambda z: (z.activated_at_close_utc, 0 if z.kind == "HIGH" else 1, z.zone_id)
    )

    boxes: list[dict[str, Any]] = []
    for zone in selected_zones:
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
                "start_time": zone.bar1_time_utc,
                "end_time": end_time,
                "detected_at_time": zone.activated_at_close_utc,
                "invalidated_at_close_utc": zone.invalidated_at_close_utc,
                "source_bar_refs": [zone.bar1_time_utc, zone.bar2_time_utc],
                "invalidated": is_closed,
                "mitigated": False,
                "history_truncated": bool(history_truncated),
                "label": "BT7H_H" if zone.kind == "HIGH" else "BT7H_L",
                "color": color,
            }
        )
    return boxes
