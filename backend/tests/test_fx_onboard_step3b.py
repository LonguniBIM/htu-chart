"""Acceptance tests for Step 3B FX onboarding (6E, 6B, 6A, TopstepX aliases, 7-symbol scanner)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone
from app.engine.bt7h_signals import (
    BT7H_SESSION_BUCKET_VERSION,
    BT7HMtfSnapshot,
    BT7HTfSnapshot,
    classify_bt7h_135m_case,
    format_bt7h_telegram_message,
)
from app.engine.instruments import (
    ALL_ROOT_SYMBOLS,
    INSTRUMENTS,
    ROOT_SYMBOL_ALIASES,
    get_instrument_spec,
    infer_asset_class,
    infer_root_symbol,
    validate_root_symbol,
)
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import NY_TZ
from app.main import create_app
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster, build_market_clock
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.errors import AmbiguousContractError, ContractNotFoundError
from app.topstep.rest_client import TopstepRestClient, resolve_contract


def _et_ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).astimezone(UTC).timestamp())


class _DummyWsTransport:
    async def send_json(self, data: Any) -> Any:
        return data

    async def close(self, code: int = 1000, reason: str | None = None) -> Any:
        return (code, reason)


def _fx_snapshot(tm_405_dir: Literal["BULL", "BEAR"]) -> BT7HMtfSnapshot:
    tf_map = {
        tf: BT7HTfSnapshot(
            timeframe=tf,
            tm_value=1.1000,
            tm_dir=tm_405_dir if tf == "405m" else "BULL",
            tm_dist_ticks=10.0,
            tm_bars_since_flip=2,
            cci_20=80.0 if tm_405_dir == "BULL" else -80.0,
            atr_5=0.0012,
            volume=150.0,
            vol_sma20=100.0,
            vol_ratio=1.5,
            bar_dir="BULL",
            source_bar_close_utc=_et_ts(2026, 11, 10, 14, 15),
            tm_age=2 if tf == "405m" else None,
            age_certainty="exact" if tf == "405m" else "unavailable",
            gate_cci=80.0 if (tf == "405m" and tm_405_dir == "BULL") else -80.0,
            gate_tm_dir=("bull" if tm_405_dir == "BULL" else "bear") if tf == "405m" else None,
        )
        for tf in ("15m", "45m", "135m", "405m")
    }
    return BT7HMtfSnapshot(
        by_timeframe=tf_map,
        zone_width_ticks=40.0,
        sweep_depth_ticks=2.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags={},
        quality_flags_json="{}",
    )


def test_fx_instrument_specs_and_alias_mapping() -> None:
    """Contract: 6E/6B/6A FX specs and EU6/BP6/DA6 TopstepX aliases map canonically.

    Defect caught: Missing FX specs or alias lookups causing FX contract/gate misclassification.
    """
    assert ALL_ROOT_SYMBOLS == ("MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A")
    assert ROOT_SYMBOL_ALIASES == {"EU6": "6E", "BP6": "6B", "DA6": "6A"}
    assert set(INSTRUMENTS.keys()) == set(ALL_ROOT_SYMBOLS)

    expected = {
        "6E": ("Euro FX", "CME", 0.00005, 6.25, "EU6", "CON.F.US.EU6.H26"),
        "6B": ("British Pound", "CME", 0.0001, 6.25, "BP6", "CON.F.US.BP6.M26"),
        "6A": ("Australian Dollar", "CME", 0.00005, 5.00, "DA6", "CON.F.US.DA6.U26"),
    }
    for root, (name, exchange, tick_size, tick_value, alias, cid) in expected.items():
        spec = get_instrument_spec(root)
        assert spec.root_symbol == root
        assert spec.name == name
        assert spec.exchange == exchange
        assert spec.tick_size == tick_size
        assert spec.tick_value == tick_value
        assert spec.asset_class == "FX"

        assert get_instrument_spec(alias) == spec
        assert get_instrument_spec(alias.lower()) == spec
        assert infer_root_symbol(cid) == root
        assert infer_root_symbol(f"F.US.{alias}") == root
        assert infer_root_symbol(f"CON.F.US.{root}.H26") == root
        assert infer_asset_class(root) == "FX"
        assert infer_asset_class(alias) == "FX"
        assert infer_asset_class(None, cid) == "FX"
        assert validate_root_symbol(cid, root) == root
        assert validate_root_symbol(cid, alias) == root
        assert validate_root_symbol(cid, None, stored_root_symbol=alias) == root

    with pytest.raises(ValueError, match="conflicts with contract_id"):
        validate_root_symbol("CON.F.US.EU6.H26", "6B")

    with pytest.raises(ValueError, match="conflicts with contract_id"):
        validate_root_symbol("CON.F.US.BP6.M26", "DA6")


async def test_resolve_symbol_fx_alias_fallback_and_strict_matching() -> None:
    """Contract: resolve_symbol falls back from 6E/6B/6A to EU6/BP6/DA6 with strict matching.

    Defect caught: Empty search for canonical FX symbols failing or falling back to unrelated IDs.
    """
    alias_contracts = {
        "EU6": {"id": "CON.F.US.EU6.H26", "symbolId": "F.US.EU6", "activeContract": True},
        "BP6": {"id": "CON.F.US.BP6.M26", "symbolId": "F.US.BP6", "activeContract": True},
        "DA6": {"id": "CON.F.US.DA6.U26", "symbolId": "F.US.DA6", "activeContract": True},
    }
    search_calls: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-fx"})
        if request.url.path == "/api/Contract/search":
            payload = json.loads(request.content.decode("utf-8"))
            text = str(payload.get("searchText", "")).upper()
            search_calls.append(text)
            if text in alias_contracts:
                return httpx.Response(200, json={"contracts": [alias_contracts[text]]})
            if text == "6E":
                return httpx.Response(200, json={"contracts": []})
            return httpx.Response(
                200,
                json={
                    "contracts": [
                        {
                            "id": "CON.F.US.MES.Z26",
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ]
                },
            )
        return httpx.Response(404)

    settings = Settings(app_env="development")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-fx", live=False)
        rest = TopstepRestClient(settings, auth, client)

        res_6e = await rest.resolve_symbol("6E", live=False)
        res_6b = await rest.resolve_symbol("6B", live=False)
        res_6a = await rest.resolve_symbol("6A", live=False)
        assert res_6e["id"] == "CON.F.US.EU6.H26"
        assert res_6b["id"] == "CON.F.US.BP6.M26"
        assert res_6a["id"] == "CON.F.US.DA6.U26"
        assert search_calls == ["6E", "EU6", "6B", "BP6", "6A", "DA6"]

    # Unrelated responses must never match even after alias fallback
    async def unrelated_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-fx"})
        return httpx.Response(
            200,
            json={
                "contracts": [
                    {"id": "CON.F.US.MES.Z26", "symbolId": "F.US.MES", "activeContract": True},
                    {"id": "CON.F.US.MGC.Z26", "symbolId": "F.US.MGC", "activeContract": True},
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(unrelated_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-fx", live=False)
        rest = TopstepRestClient(settings, auth, client)
        with pytest.raises(ContractNotFoundError):
            await rest.resolve_symbol("6E", live=False)

    # Substring collision and multiple active alias contracts remain strictly guarded
    with pytest.raises(ContractNotFoundError):
        resolve_contract("EU", [alias_contracts["EU6"]])
    with pytest.raises(AmbiguousContractError):
        resolve_contract(
            "6E",
            [
                {"id": "CON.F.US.EU6.H26", "symbolId": "F.US.EU6", "activeContract": True},
                {"id": "CON.F.US.EU6.M26", "symbolId": "F.US.EU6", "activeContract": True},
            ],
        )


def test_ws_broadcaster_accepts_fx_alias_contracts() -> None:
    """Contract: WsBroadcaster accepts FX alias contract IDs and computes Globex clocks.

    Defect caught: Hardcoded 4-symbol WS checks rejecting EU6/BP6/DA6 or mutating state on error.
    """
    broadcaster = WsBroadcaster()
    session = broadcaster.register(
        _DummyWsTransport(),
        client_id="client-fx",
        defer_sender_start=True,
    )
    for cid in ("CON.F.US.EU6.H26", "CON.F.US.BP6.M26", "CON.F.US.DA6.U26"):
        norm_cid, norm_tf = broadcaster.check_can_subscribe(
            session.client_id,
            cid,
            "135m",
            require_registered=True,
        )
        assert (norm_cid, norm_tf) == (cid, "135m")
        broadcaster.subscribe(session.client_id, norm_cid, norm_tf)

    before = set(session.subscriptions)
    with pytest.raises(ValueError, match="Unsupported contract_id"):
        broadcaster.check_can_subscribe(
            session.client_id,
            "CON.F.US.XYZ.H26",
            "135m",
            require_registered=True,
        )
    assert session.subscriptions == before

    sample_ms = _et_ts(2026, 11, 10, 10, 30) * 1000
    clock_alias = build_market_clock("135m", root_symbol="EU6", now_ms=sample_ms)
    clock_canon = build_market_clock("135m", root_symbol="6E", now_ms=sample_ms)
    assert clock_alias == clock_canon
    assert clock_alias["market_open"] is True
    assert clock_alias["active_bar_open_utc"] is not None
    assert clock_alias["active_bar_close_utc"] is not None


async def test_live_feed_default_scanner_subscribes_all_7_symbols_and_fx_gate(
    tmp_path: Path,
) -> None:
    """Contract: Default scanner resolves all 7 symbols independently; FX 405m Gate formats cleanly.

    Defect caught: Scanner missing FX symbols, failing the batch, or emitting CASE_4 on FX.
    """
    settings = Settings(app_env="development", data_dir=tmp_path)
    contracts_by_search: dict[str, list[dict[str, Any]]] = {
        "MES": [{"id": "CON.F.US.MES.Z26", "symbolId": "F.US.MES", "activeContract": True}],
        "MNQ": [{"id": "CON.F.US.MNQ.Z26", "symbolId": "F.US.MNQ", "activeContract": True}],
        "MYM": [],  # Simulate transient failure on 1 symbol
        "MGC": [{"id": "CON.F.US.MGC.Z26", "symbolId": "F.US.MGC", "activeContract": True}],
        "6E": [],
        "EU6": [{"id": "CON.F.US.EU6.H26", "symbolId": "F.US.EU6", "activeContract": True}],
        "6B": [],
        "BP6": [{"id": "CON.F.US.BP6.M26", "symbolId": "F.US.BP6", "activeContract": True}],
        "6A": [],
        "DA6": [{"id": "CON.F.US.DA6.U26", "symbolId": "F.US.DA6", "activeContract": True}],
    }

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-7"})
        if request.url.path == "/api/Contract/search":
            payload = json.loads(request.content.decode("utf-8"))
            text = str(payload.get("searchText", "")).upper()
            return httpx.Response(200, json={"contracts": contracts_by_search.get(text, [])})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-7", live=False)
        rest = TopstepRestClient(settings, auth, client)
        service = LiveFeedService(
            settings=settings,
            auth_service=auth,
            rest_client=rest,
            parquet_store=ParquetStore(tmp_path / "parquet"),
            sqlite_store=SqliteStore(tmp_path / "app.db"),
        )
        assert set(service._scanner_symbols) == {"MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"}
        resolved, errors = await service._resolve_scanner_contracts_map(False)
        assert resolved == {
            "CON.F.US.MES.Z26": "MES",
            "CON.F.US.MNQ.Z26": "MNQ",
            "CON.F.US.MGC.Z26": "MGC",
            "CON.F.US.EU6.H26": "6E",
            "CON.F.US.BP6.M26": "6B",
            "CON.F.US.DA6.U26": "6A",
        }
        assert "MYM" in errors
        assert len(errors) == 1

    # /api/contracts default symbols returns all 7 instruments via alias-aware resolve_symbol
    pw = "test-pw-7"
    pw_hash = PasswordHasher().hash(pw)
    app_settings = Settings(app_env="development", app_password_hash=pw_hash, data_dir=tmp_path)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
        app = create_app(settings=app_settings, http_client=upstream)
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as api_client:
                login_resp = await api_client.post("/api/auth/login", json={"password": pw})
                csrf = login_resp.json()["csrf_token"]
                await api_client.post(
                    "/api/connect",
                    json={"userName": "alice", "apiKey": "key-7"},
                    headers={"X-CSRF-Token": csrf},
                )
                res = await api_client.get("/api/contracts")
                assert res.status_code == 200
                contracts = res.json()["contracts"]
                assert set(contracts.keys()) == {"MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"}
                assert contracts["6E"]["selected"]["id"] == "CON.F.US.EU6.H26"
                assert contracts["6B"]["selected"]["id"] == "CON.F.US.BP6.M26"
                assert contracts["6A"]["selected"]["id"] == "CON.F.US.DA6.U26"
                assert contracts["MYM"]["error_type"] == "ContractNotFoundError"

    # FX 405m Gate messaging & CASE_4 suppression
    zone = BT7HZone(
        zone_id="z-fx-6e",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.EU6.H26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=_et_ts(2026, 11, 9, 18, 0),
        bar2_time_utc=_et_ts(2026, 11, 10, 0, 45),
        activated_at_close_utc=_et_ts(2026, 11, 10, 7, 30),
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=1.0980,
        mid=1.1000,
        top=1.1020,
        status="ACTIVE",
    )
    prev_bar = OHLCVBar(
        time=_et_ts(2026, 11, 10, 9, 45),
        open=1.0990,
        high=1.0998,
        low=1.0985,
        close=1.0992,
        volume=100.0,
        is_closed=True,
    )
    weak_rev_bar = OHLCVBar(
        time=_et_ts(2026, 11, 10, 12, 0),
        open=1.0990,
        high=1.0999,
        low=1.0988,
        close=1.0996,
        volume=120.0,
        is_closed=True,
    )
    assert classify_bt7h_135m_case(zone, prev_bar, weak_rev_bar, asset_class="FUT") == (
        "CASE_4_WEAK_REVERSE"
    )
    assert classify_bt7h_135m_case(zone, prev_bar, weak_rev_bar, asset_class="FX") is None

    trigger_close = _et_ts(2026, 11, 10, 14, 15)
    aligned_msg = format_bt7h_telegram_message(
        event_id="evt-fx-aligned",
        symbol="6E",
        contract_id="CON.F.US.EU6.H26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=weak_rev_bar,
        trigger_close_utc=trigger_close,
        snapshot=_fx_snapshot("BULL"),
    )
    counter_msg = format_bt7h_telegram_message(
        event_id="evt-fx-counter",
        symbol="6E",
        contract_id="CON.F.US.EU6.H26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=weak_rev_bar,
        trigger_close_utc=trigger_close,
        snapshot=_fx_snapshot("BEAR"),
    )
    assert "🟢 OK (Aligned TM405)" in aligned_msg
    assert "🔴 COUNTER-TM405 — Avoid" in counter_msg


def test_bt7h_telegram_format_preserves_5_decimal_fx_tick_prices() -> None:
    """Contract: Telegram price formatting keeps 5th-decimal FX ticks distinct (6E/6A 0.00005).

    Defect caught: .4f rounding collapsing 1.10010 and 1.10015 into identical '1.1001' text.
    """
    zone = BT7HZone(
        zone_id="z-fx-precision",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.EU6.H26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=_et_ts(2026, 11, 9, 18, 0),
        bar2_time_utc=_et_ts(2026, 11, 10, 0, 45),
        activated_at_close_utc=_et_ts(2026, 11, 10, 7, 30),
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=1.10005,
        mid=1.10010,
        top=1.10015,
        status="ACTIVE",
    )
    bar_even = OHLCVBar(
        time=_et_ts(2026, 11, 10, 12, 0),
        open=1.10005,
        high=1.10020,
        low=1.10000,
        close=1.10010,
        volume=100.0,
        is_closed=True,
    )
    bar_half_pip = OHLCVBar(
        time=_et_ts(2026, 11, 10, 12, 0),
        open=1.10005,
        high=1.10020,
        low=1.10000,
        close=1.10015,
        volume=100.0,
        is_closed=True,
    )
    trigger_close = _et_ts(2026, 11, 10, 14, 15)
    msg_even = format_bt7h_telegram_message(
        event_id="evt-fx-p0",
        symbol="6E",
        contract_id="CON.F.US.EU6.H26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=bar_even,
        trigger_close_utc=trigger_close,
        snapshot=_fx_snapshot("BULL"),
    )
    msg_half = format_bt7h_telegram_message(
        event_id="evt-fx-p5",
        symbol="6E",
        contract_id="CON.F.US.EU6.H26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=bar_half_pip,
        trigger_close_utc=trigger_close,
        snapshot=_fx_snapshot("BULL"),
    )
    assert "135m Close: 1.1001)" in msg_even
    assert "135m Close: 1.10015)" in msg_half
    assert "1.10005" in msg_even
    assert "1.10015" in msg_even


def test_resolve_contract_rejects_contradictory_symbol_and_id() -> None:
    """Contract: resolve_contract rejects records whose id and symbolId name different roots.

    Defect caught: OR-matching resolving CON.F.US.BP6.H26 when symbolId is F.US.EU6.
    """
    contradictory_fx = [
        {"id": "CON.F.US.BP6.H26", "symbolId": "F.US.EU6", "activeContract": True},
    ]
    with pytest.raises(ContractNotFoundError):
        resolve_contract("6E", contradictory_fx)
    with pytest.raises(ContractNotFoundError):
        resolve_contract("6B", contradictory_fx)

    contradictory_cross = [
        {"id": "CON.F.US.EU6.H26", "symbolId": "F.US.MES", "activeContract": True},
    ]
    with pytest.raises(ContractNotFoundError):
        resolve_contract("6E", contradictory_cross)
    with pytest.raises(ContractNotFoundError):
        resolve_contract("MES", contradictory_cross)

    id_only_fx = [
        {"id": "CON.F.US.EU6.H26", "symbolId": "CME.LEGACY", "activeContract": True},
    ]
    assert resolve_contract("6E", id_only_fx)["id"] == "CON.F.US.EU6.H26"

    symbol_id_only_fx = [
        {"id": "CUSTOM-FX-1", "symbolId": "F.US.EU6", "activeContract": True},
    ]
    assert resolve_contract("6E", symbol_id_only_fx)["id"] == "CUSTOM-FX-1"
