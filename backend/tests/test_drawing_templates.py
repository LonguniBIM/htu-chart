"""Value-first tests for named drawing templates SQLite persistence and API routes."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.main import create_app

TEST_PASSWORD = "drawing-templates-test-password-123"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)


@asynccontextmanager
async def _async_client(tmp_path: Path):
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        signalr_enabled=False,
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(404, json={}))
    )
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(settings=settings, http_client=upstream, telegram_http_client=tg_client)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                yield client
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def _login(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/auth/login", json={"password": TEST_PASSWORD})
    assert resp.status_code == 200
    return {"X-CSRF-Token": str(resp.json()["csrf_token"])}


@pytest.mark.asyncio
async def test_drawing_templates_auth_csrf_crud_and_symbol_route_isolation(
    tmp_path: Path,
) -> None:
    """
    Contract: /api/drawings/templates requires session + CSRF, supports create/upsert by
    (drawing_type, name), filters by drawing_type, deletes cleanly, and does not collide with
    GET /api/drawings/{symbol}.
    Defect caught: Missing auth/CSRF guard, /{symbol} shadowing /templates, or duplicate
    template rows.
    """
    async with _async_client(tmp_path) as client:
        unauth = await client.get("/api/drawings/templates")
        assert unauth.status_code == 401

        csrf_headers = await _login(client)

        no_csrf = await client.post(
            "/api/drawings/templates",
            json={
                "name": "OB_H4",
                "drawing_type": "order_block",
                "style": {"color": "#22c55e"},
                "metadata": {"extend_right": True},
            },
        )
        assert no_csrf.status_code == 403

        create_ob = await client.post(
            "/api/drawings/templates",
            headers=csrf_headers,
            json={
                "name": "OB_H4",
                "drawing_type": "order_block",
                "style": {"color": "#22c55e", "lineWidth": 2},
                "metadata": {"label": "OB H4", "extend_right": True},
            },
        )
        assert create_ob.status_code == 200
        tpl_ob = create_ob.json()["template"]
        assert tpl_ob["name"] == "OB_H4"
        assert tpl_ob["drawing_type"] == "order_block"

        # Upsert same (drawing_type, name) updates in place preserving ID
        upsert_ob = await client.post(
            "/api/drawings/templates",
            headers=csrf_headers,
            json={
                "name": "OB_H4",
                "drawing_type": "order_block",
                "style": {"color": "#ef4444", "lineWidth": 3},
                "metadata": {"label": "OB H4 Bear", "extend_right": False},
            },
        )
        assert upsert_ob.status_code == 200
        tpl_ob_updated = upsert_ob.json()["template"]
        assert tpl_ob_updated["id"] == tpl_ob["id"]
        assert tpl_ob_updated["style"]["color"] == "#ef4444"

        create_tl = await client.post(
            "/api/drawings/templates",
            headers=csrf_headers,
            json={
                "name": "PSH_D",
                "drawing_type": "trendline",
                "style": {"color": "#38bdf8", "lineStyle": "dashed"},
                "metadata": {"label": "PSH_D"},
            },
        )
        assert create_tl.status_code == 200
        tpl_tl = create_tl.json()["template"]

        all_resp = await client.get("/api/drawings/templates")
        assert all_resp.status_code == 200
        assert len(all_resp.json()["templates"]) == 2

        filtered_resp = await client.get("/api/drawings/templates?drawing_type=trendline")
        assert filtered_resp.status_code == 200
        assert [t["name"] for t in filtered_resp.json()["templates"]] == ["PSH_D"]

        # Verify GET /api/drawings/MES still routes to drawings scope cleanly
        scope_resp = await client.get(
            "/api/drawings/MES?contract_id=CON.F.US.MES.Z26&pane_id=pane-1"
        )
        assert scope_resp.status_code == 200
        assert scope_resp.json()["symbol"] == "MES"

        del_ok = await client.delete(
            f"/api/drawings/templates/{tpl_tl['id']}",
            headers=csrf_headers,
        )
        assert del_ok.status_code == 200
        assert del_ok.json() == {"deleted": True, "template_id": tpl_tl["id"]}

        del_missing = await client.delete(
            f"/api/drawings/templates/{tpl_tl['id']}",
            headers=csrf_headers,
        )
        assert del_missing.status_code == 404

        # Verify rectangle drawing creation + rectangle template persistence
        rect_create = await client.post(
            "/api/drawings/MES",
            headers=csrf_headers,
            json={
                "action": "create",
                "expected_revision": 0,
                "contract_id": "CON.F.US.MES.Z26",
                "pane_id": "pane-1",
                "drawing": {
                    "id": "rect-test-1",
                    "type": "rectangle",
                    "coordinates": {
                        "anchors": [
                            {"role": "start", "time": 1700000000, "price": 5000.0},
                            {"role": "end", "time": 1700000300, "price": 5010.0},
                        ]
                    },
                    "style": {
                        "color": "#a855f7",
                        "fillColor": "#a855f7",
                        "fillOpacity": 0.2,
                        "showMiddleLine": True,
                        "middleLineStyle": "dashed",
                    },
                    "metadata": {"extend": "none", "label": "Supply Zone"},
                },
            },
        )
        assert rect_create.status_code == 200
        assert rect_create.json()["drawings"][0]["type"] == "rectangle"

        rect_tpl = await client.post(
            "/api/drawings/templates",
            headers=csrf_headers,
            json={
                "name": "RectSupply",
                "drawing_type": "rectangle",
                "style": {"showMiddleLine": True, "fillOpacity": 0.25},
                "metadata": {"extend": "right"},
            },
        )
        assert rect_tpl.status_code == 200
        assert rect_tpl.json()["template"]["drawing_type"] == "rectangle"
