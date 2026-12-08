"""Value-first tests for named drawing templates SQLite persistence and API routes."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.main import create_app
from app.storage.sqlite_store import SqliteStore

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
        assert rect_tpl.json()["template"]["is_default"] is False


@pytest.mark.asyncio
async def test_set_default_drawing_template_atomicity_cross_type_unset_overwrite_and_errors(
    tmp_path: Path,
) -> None:
    """
    Contract:
    - POST /api/drawings/templates/{id}/default requires session + CSRF, rejects extra fields (422),
      and returns 404 template_not_found for unknown IDs.
    - Setting a second template of the same drawing_type atomically unsets the previous default
      while preserving defaults on other drawing_types.
    - Unsetting with {"is_default": false} clears default; omitting body defaults to True.
    - Overwriting an active default via POST /api/drawings/templates preserves is_default=True.
    - Deleting an active default template leaves the drawing_type with no default.
    Defect caught: Multiple defaults per drawing_type, cross-type clobbering, upsert resetting
    is_default=False, or missing auth/CSRF/404 validation.
    """
    async with _async_client(tmp_path) as client:
        # Unauthenticated check
        unauth = await client.post("/api/drawings/templates/tpl-missing/default")
        assert unauth.status_code == 401

        csrf_headers = await _login(client)

        # Missing CSRF check
        no_csrf = await client.post("/api/drawings/templates/tpl-missing/default")
        assert no_csrf.status_code == 403

        # Missing template -> 404 template_not_found
        not_found = await client.post(
            "/api/drawings/templates/tpl-missing/default",
            headers=csrf_headers,
        )
        assert not_found.status_code == 404
        assert not_found.json()["detail"]["code"] == "template_not_found"

        # Create vline A, vline B, and trendline C
        vline_a = (
            await client.post(
                "/api/drawings/templates",
                headers=csrf_headers,
                json={
                    "name": "VLine_A",
                    "drawing_type": "vline",
                    "style": {"color": "#38bdf8", "lineWidth": 2},
                    "metadata": {"label": "NY Open"},
                },
            )
        ).json()["template"]
        vline_b = (
            await client.post(
                "/api/drawings/templates",
                headers=csrf_headers,
                json={
                    "name": "VLine_B",
                    "drawing_type": "vline",
                    "style": {"color": "#f59e0b", "lineStyle": "dashed"},
                    "metadata": {"label": "London Open"},
                },
            )
        ).json()["template"]
        tl_c = (
            await client.post(
                "/api/drawings/templates",
                headers=csrf_headers,
                json={
                    "name": "TL_C",
                    "drawing_type": "trendline",
                    "style": {"color": "#22c55e"},
                    "metadata": {"label": "Trend C"},
                },
            )
        ).json()["template"]

        # Reject extra fields (ConfigDict(extra="forbid"))
        extra_resp = await client.post(
            f"/api/drawings/templates/{vline_a['id']}/default",
            headers=csrf_headers,
            json={"is_default": True, "unexpected": 1},
        )
        assert extra_resp.status_code == 422

        # Set vline A (no body -> defaults to is_default=True) and trendline C as defaults
        set_a = await client.post(
            f"/api/drawings/templates/{vline_a['id']}/default",
            headers=csrf_headers,
        )
        assert set_a.status_code == 200
        assert set_a.json()["template"]["is_default"] is True

        set_c = await client.post(
            f"/api/drawings/templates/{tl_c['id']}/default",
            headers=csrf_headers,
            json={"is_default": True},
        )
        assert set_c.status_code == 200
        assert set_c.json()["template"]["is_default"] is True

        # Replace vline A -> B; trendline C must remain default
        set_b = await client.post(
            f"/api/drawings/templates/{vline_b['id']}/default",
            headers=csrf_headers,
            json={"is_default": True},
        )
        assert set_b.status_code == 200
        assert set_b.json()["template"]["is_default"] is True

        listed = (await client.get("/api/drawings/templates")).json()["templates"]
        by_id = {item["id"]: item for item in listed}
        assert by_id[vline_a["id"]]["is_default"] is False
        assert by_id[vline_b["id"]]["is_default"] is True
        assert by_id[tl_c["id"]]["is_default"] is True
        vline_defaults = [
            item for item in listed if item["drawing_type"] == "vline" and item["is_default"]
        ]
        assert len(vline_defaults) == 1

        # Overwrite active default vline B -> preserves is_default=True
        overwritten_b = await client.post(
            "/api/drawings/templates",
            headers=csrf_headers,
            json={
                "name": "VLine_B",
                "drawing_type": "vline",
                "style": {"color": "#a855f7", "lineWidth": 3},
                "metadata": {"label": "London Open v2"},
            },
        )
        assert overwritten_b.status_code == 200
        assert overwritten_b.json()["template"]["id"] == vline_b["id"]
        assert overwritten_b.json()["template"]["is_default"] is True
        assert overwritten_b.json()["template"]["style"]["color"] == "#a855f7"

        # Unset vline B -> is_default=False
        unset_b = await client.post(
            f"/api/drawings/templates/{vline_b['id']}/default",
            headers=csrf_headers,
            json={"is_default": False},
        )
        assert unset_b.status_code == 200
        assert unset_b.json()["template"]["is_default"] is False

        listed_after_unset = (
            await client.get("/api/drawings/templates?drawing_type=vline")
        ).json()["templates"]
        assert len(listed_after_unset) == 2
        assert {item["id"]: item["is_default"] for item in listed_after_unset} == {
            vline_a["id"]: False,
            vline_b["id"]: False,
        }

        # Delete active default trendline C -> cleanly removed, zero defaults left
        del_c = await client.delete(
            f"/api/drawings/templates/{tl_c['id']}",
            headers=csrf_headers,
        )
        assert del_c.status_code == 200
        listed_tl = (
            await client.get("/api/drawings/templates?drawing_type=trendline")
        ).json()["templates"]
        assert listed_tl == []


@pytest.mark.asyncio
async def test_legacy_drawing_templates_migration_and_partial_unique_index(
    tmp_path: Path,
) -> None:
    """
    Contract: Legacy SQLite DBs created before is_default are idempotently migrated with
    is_default INTEGER NOT NULL DEFAULT 0 and partial unique index
    idx_drawing_templates_single_default, preserving existing rows and enforcing at most one
    default per drawing_type at the storage layer (with rollback on SQLite error).
    Defect caught: Missing ALTER TABLE migration, non-idempotent startup crash, or missing
    storage-level single-default constraint.
    """
    db_path = tmp_path / "legacy_templates.sqlite3"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            """
            CREATE TABLE drawing_templates (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                drawing_type TEXT NOT NULL,
                style_json TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE(drawing_type, name)
            );
            INSERT INTO drawing_templates (
                id, name, drawing_type, style_json, metadata_json, created_at_utc, updated_at_utc
            ) VALUES (
                'tpl-legacy-1', 'LegacyHLine', 'hline', '{"color":"#38bdf8"}', '{"label":"Legacy"}',
                1700000000, 1700000000
            );
            """
        )
        conn.commit()
    finally:
        conn.close()

    store = SqliteStore(db_path)
    try:
        # First startup migrates column + index and preserves legacy row with is_default=False
        store.initialize()
        templates = await store.list_drawing_templates()
        assert len(templates) == 1
        assert templates[0].id == "tpl-legacy-1"
        assert templates[0].name == "LegacyHLine"
        assert templates[0].is_default is False

        second = await store.upsert_drawing_template(
            name="SecondHLine",
            drawing_type="hline",
            style={"color": "#22c55e"},
            metadata={},
        )
        marked = await store.set_default_drawing_template("tpl-legacy-1", is_default=True)
        assert marked is not None and marked.is_default is True
    finally:
        store.close()

    # Storage-layer partial unique index prevents 2 defaults of same drawing_type
    raw_conn = sqlite3.connect(str(db_path))
    try:
        with pytest.raises(sqlite3.IntegrityError):
            raw_conn.execute(
                "UPDATE drawing_templates SET is_default = 1 WHERE id = ?",
                (second.id,),
            )
        raw_conn.rollback()

        # Simulate SQLite failure on the second UPDATE inside set_default_drawing_template
        raw_conn.execute(
            """
            CREATE TRIGGER fail_second_default
            BEFORE UPDATE ON drawing_templates
            WHEN NEW.id != 'tpl-legacy-1' AND NEW.is_default = 1
            BEGIN
                SELECT RAISE(ABORT, 'simulated failure');
            END;
            """
        )
        raw_conn.commit()
    finally:
        raw_conn.close()

    # Rollback on failure must keep tpl-legacy-1 as default (not unset both!)
    store_rollback = SqliteStore(db_path)
    try:
        store_rollback.initialize()
        with pytest.raises(sqlite3.DatabaseError, match="simulated failure"):
            await store_rollback.set_default_drawing_template(second.id, is_default=True)
        after_fail = {t.id: t for t in await store_rollback.list_drawing_templates()}
        assert after_fail["tpl-legacy-1"].is_default is True
        assert after_fail[second.id].is_default is False
    finally:
        store_rollback.close()

    # Rollback when target row disappears before target UPDATE (cur.rowcount == 0)
    # and when deserialization fails before commit (_row_to_drawing_template raises)
    raw_conn2 = sqlite3.connect(str(db_path))
    try:
        raw_conn2.execute("DROP TRIGGER IF EXISTS fail_second_default")
        raw_conn2.execute(
            """
            CREATE TRIGGER vanish_before_target_update
            BEFORE UPDATE ON drawing_templates
            WHEN NEW.id != 'tpl-legacy-1' AND NEW.is_default = 1
            BEGIN
                DELETE FROM drawing_templates WHERE id = OLD.id;
            END;
            """
        )
        raw_conn2.commit()
    finally:
        raw_conn2.close()

    store_edge = SqliteStore(db_path)
    try:
        store_edge.initialize()
        vanished_res = await store_edge.set_default_drawing_template(second.id, is_default=True)
        assert vanished_res is None
        after_vanish = {t.id: t for t in await store_edge.list_drawing_templates()}
        assert after_vanish["tpl-legacy-1"].is_default is True
        assert after_vanish[second.id].is_default is False
    finally:
        store_edge.close()

    # Corrupt style_json on second so _row_to_drawing_template fails after UPDATE, before commit
    raw_conn3 = sqlite3.connect(str(db_path))
    try:
        raw_conn3.execute("DROP TRIGGER IF EXISTS vanish_before_target_update")
        raw_conn3.execute(
            "UPDATE drawing_templates SET style_json = '{bad-json' WHERE id = ?",
            (second.id,),
        )
        raw_conn3.commit()
    finally:
        raw_conn3.close()

    store_corrupt = SqliteStore(db_path)
    try:
        store_corrupt.initialize()
        with pytest.raises(json.JSONDecodeError):
            await store_corrupt.set_default_drawing_template(second.id, is_default=True)
    finally:
        store_corrupt.close()

    # Restore valid JSON on second and verify tpl-legacy-1 stayed default (rolled back!)
    raw_conn4 = sqlite3.connect(str(db_path))
    try:
        row_legacy = raw_conn4.execute(
            "SELECT is_default FROM drawing_templates WHERE id = 'tpl-legacy-1'"
        ).fetchone()
        row_second = raw_conn4.execute(
            "SELECT is_default FROM drawing_templates WHERE id = ?",
            (second.id,),
        ).fetchone()
        assert row_legacy is not None and int(row_legacy[0]) == 1
        assert row_second is not None and int(row_second[0]) == 0
        raw_conn4.execute(
            "UPDATE drawing_templates SET style_json = ? WHERE id = ?",
            ('{"color":"#22c55e"}', second.id),
        )
        raw_conn4.commit()
    finally:
        raw_conn4.close()

    # Repeated startup on already-migrated DB is idempotent
    reopened = SqliteStore(db_path)
    try:
        reopened.initialize()
        reloaded = await reopened.list_drawing_templates()
        by_id = {item.id: item for item in reloaded}
        assert by_id["tpl-legacy-1"].is_default is True
        assert by_id[second.id].is_default is False
    finally:
        reopened.close()


@pytest.mark.asyncio
async def test_concurrent_legacy_drawing_templates_migration(tmp_path: Path) -> None:
    """
    Contract: Concurrent SqliteStore initialization on a legacy DB missing is_default
    succeeds cleanly under BEGIN IMMEDIATE without OperationalError: duplicate column name.
    Defect caught: Two writers racing between PRAGMA table_info and ALTER TABLE ADD COLUMN.
    """
    db_path = tmp_path / "concurrent_legacy_templates.sqlite3"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            """
            CREATE TABLE drawing_templates (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                drawing_type TEXT NOT NULL,
                style_json TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE(drawing_type, name)
            );
            INSERT INTO drawing_templates (
                id, name, drawing_type, style_json, metadata_json, created_at_utc, updated_at_utc
            ) VALUES (
                'tpl-conc-1', 'ConcHLine', 'hline', '{"color":"#38bdf8"}', '{"label":"Conc"}',
                1700000000, 1700000000
            );
            """
        )
        conn.commit()
    finally:
        conn.close()

    store_a = SqliteStore(db_path)
    store_b = SqliteStore(db_path)
    try:
        res_a, res_b = await asyncio.gather(
            store_a.list_drawing_templates(),
            store_b.list_drawing_templates(),
        )
        assert len(res_a) == 1 and res_a[0].id == "tpl-conc-1" and res_a[0].is_default is False
        assert len(res_b) == 1 and res_b[0].id == "tpl-conc-1" and res_b[0].is_default is False
    finally:
        store_a.close()
        store_b.close()
