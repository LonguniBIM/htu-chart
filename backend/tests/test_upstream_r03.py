"""Value-first tests for R03 timeouts, deadlines, bounded concurrency, retries, and startup."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.main import create_app
from app.topstep.auth import TopstepAuthService, build_httpx_timeout
from app.topstep.errors import TopstepAuthError, UpstreamHTTPError, UpstreamTimeoutError
from app.topstep.rest_client import TopstepRestClient


class _StallingBodyStream(httpx.AsyncByteStream):
    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield b'{"contracts": ['
        await asyncio.sleep(5.0)
        yield b"]}"


def test_r03_httpx_timeout_uses_explicit_settings_values() -> None:
    """Contract: build_httpx_timeout applies explicit connect/read/write/pool bounds.

    Defect caught: Falling back to unbounded or default httpx timeouts.
    """
    settings = Settings(
        upstream_connect_timeout_sec=3.5,
        upstream_read_timeout_sec=12.0,
        upstream_write_timeout_sec=8.0,
        upstream_pool_timeout_sec=4.0,
    )
    timeout = build_httpx_timeout(settings)
    assert timeout.connect == 3.5
    assert timeout.read == 12.0
    assert timeout.write == 8.0
    assert timeout.pool == 4.0


async def test_r03_stalled_response_body_raises_upstream_timeout_within_deadline() -> None:
    """Contract: Total operation deadline aborts stalled response body reads promptly.

    Defect caught: Hung body reads stalling FastAPI handlers indefinitely.
    """

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-ok"})
        return httpx.Response(200, stream=_StallingBodyStream())

    settings = Settings(
        upstream_total_timeout_sec=0.15,
        upstream_max_retries=2,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client)

        started = time.monotonic()
        with pytest.raises(UpstreamTimeoutError):
            await rest.search_contracts("MES")
        elapsed = time.monotonic() - started
        assert elapsed < 0.6


async def test_r03_semaphore_bounds_concurrency_and_retries_transient_503_only() -> None:
    """Contract: Semaphore caps concurrent upstream calls; 503 retries while 400 fails fast.

    Defect caught: Unbounded upstream fan-out or retrying permanent 4xx errors.
    """
    active = 0
    peak_active = 0
    search_attempts = 0
    bad_req_attempts = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active, peak_active, search_attempts, bad_req_attempts
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-ok"})

        body = request.content.decode("utf-8")
        if '"RETRY_TEST"' in body:
            search_attempts += 1
            if search_attempts == 1:
                return httpx.Response(503, json={"errorMessage": "Service busy"})
            return httpx.Response(200, json={"contracts": []})

        if '"BAD_REQ"' in body:
            bad_req_attempts += 1
            return httpx.Response(400, json={"errorMessage": "Invalid searchText"})

        active += 1
        peak_active = max(peak_active, active)
        try:
            await asyncio.sleep(0.05)
            return httpx.Response(200, json={"contracts": []})
        finally:
            active -= 1

    settings = Settings(
        upstream_max_concurrency=2,
        upstream_max_retries=2,
        upstream_total_timeout_sec=5.0,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client)

        await asyncio.gather(*(rest.search_contracts(f"SYM{i}") for i in range(8)))
        assert peak_active <= 2

        retried = await rest.search_contracts("RETRY_TEST")
        assert retried == []
        assert search_attempts == 2

        with pytest.raises(UpstreamHTTPError) as exc_info:
            await rest.search_contracts("BAD_REQ")
        assert exc_info.value.status_code == 400
        assert bad_req_attempts == 1


async def test_r03_truncated_400_error_body_redacts_unterminated_quoted_token() -> None:
    """Contract: 4xx error slicing at 300 chars still masks truncated quoted token secrets.

    Defect caught: Unterminated quoted token leaked when HTTP error detail is sliced at 300 chars.
    """
    long_secret = "very-sensitive-jwt-" + ("x" * 350)
    long_body = f'{{"error": "rejected", "token": "{long_secret}"}}'

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-ok"})
        return httpx.Response(400, text=long_body)

    settings = Settings(upstream_max_retries=0, upstream_total_timeout_sec=5.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client)

        with pytest.raises(UpstreamHTTPError) as exc_info:
            await rest.search_contracts("MES")
        assert exc_info.value.status_code == 400
        assert "very-sensitive-jwt-" not in str(exc_info.value)
        assert "***REDACTED***" in str(exc_info.value)


async def test_r03_redacts_unlabeled_long_jwt_before_slicing_and_sends_expected_wire_auth() -> None:
    """Contract: Redact full upstream text before 300-char slicing; verify login/REST wire auth.

    Defect caught: Slicing before exact JWT replacement leaking prefix of unlabeled >300-char JWT.
    """
    pw = "wire-check-pw"
    pw_hash = PasswordHasher().hash(pw)
    long_jwt = "eyJ-unlabeled-secret-jwt-" + ("a" * 340)
    captured_login_json: dict[str, object] = {}
    captured_auth_header: str | None = None

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal captured_auth_header
        if request.url.path == "/api/Auth/loginKey":
            import json as _json

            captured_login_json.update(_json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"success": True, "token": long_jwt})
        captured_auth_header = request.headers.get("Authorization")
        return httpx.Response(400, text=f"Rejected credential {long_jwt}")

    settings = Settings(app_env="development", app_password_hash=pw_hash, upstream_max_retries=0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
        auth = TopstepAuthService(settings, upstream)
        await auth.login("alice", "wire-api-key")
        assert captured_login_json == {"userName": "alice", "apiKey": "wire-api-key"}

        rest = TopstepRestClient(settings, auth, upstream)
        with pytest.raises(UpstreamHTTPError) as exc_info:
            await rest.search_contracts("MES")
        assert captured_auth_header == f"Bearer {long_jwt}"
        assert "eyJ-unlabeled-secret-jwt-" not in str(exc_info.value)
        assert "***REDACTED***" in str(exc_info.value)

        app = create_app(settings=settings, http_client=upstream)
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                login_resp = await client.post("/api/auth/login", json={"password": pw})
                csrf = login_resp.json()["csrf_token"]
                conn = await client.post(
                    "/api/connect",
                    json={"userName": "alice", "apiKey": "wire-api-key"},
                    headers={"X-CSRF-Token": csrf},
                )
                assert conn.status_code == 200
                contracts_resp = await client.get("/api/contracts?symbols=MES")
                assert contracts_resp.status_code == 200
                assert "eyJ-unlabeled-secret-jwt-" not in contracts_resp.text
                assert "***REDACTED***" in contracts_resp.text


async def test_r03_non_blocking_lifespan_starts_disconnected_when_login_hangs() -> None:
    """Contract: Hanging TopstepX auto-connect does not delay startup and leaves DISCONNECTED state.

    Defect caught: Blocking uvicorn startup on hung upstream loginKey calls.
    """
    pw = "startup-test-pw"
    pw_hash = PasswordHasher().hash(pw)
    login_started = asyncio.Event()
    release_login = asyncio.Event()

    async def hanging_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            login_started.set()
            await release_login.wait()
            return httpx.Response(200, json={"success": True, "token": "late-jwt"})
        return httpx.Response(404)

    settings = Settings(
        app_password_hash=pw_hash,
        topstepx_username="alice",
        topstepx_api_key="key-123456",
        upstream_total_timeout_sec=10.0,
    )

    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(hanging_handler)) as upstream:
            app = create_app(settings=settings, http_client=upstream)
            started = time.monotonic()
            async with app.router.lifespan_context(app):
                startup_elapsed = time.monotonic() - started
                assert startup_elapsed < 0.5

                await asyncio.sleep(0)
                asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
                async with httpx.AsyncClient(
                    transport=asgi, base_url="http://127.0.0.1:8000"
                ) as client:
                    login_resp = await client.post("/api/auth/login", json={"password": pw})
                    assert login_resp.status_code == 200
                    status_resp = await client.get("/api/status")
                    assert status_resp.status_code == 200
                    body = status_resp.json()
                    assert body["connected"] is False
                    assert body["connection_state"] == "DISCONNECTED"
                    assert login_started.is_set()
    finally:
        release_login.set()


async def test_r03_login_retries_transient_503_and_fails_fast_on_401() -> None:
    """Contract: TopstepAuthService.login retries transient 5xx/timeouts, not 401/403.

    Defect caught: Permanent DISCONNECTED startup on transient 503 or retrying bad credentials.
    """
    mode = "retry_then_ok"
    attempts = 0

    async def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if mode == "retry_then_ok":
            if attempts == 1:
                return httpx.Response(503, json={"errorMessage": "Upstream busy"})
            return httpx.Response(200, json={"success": True, "token": "jwt-recovered"})
        if mode == "always_401":
            return httpx.Response(401, json={"errorMessage": "Invalid key"})
        if mode == "always_503":
            return httpx.Response(503, json={"errorMessage": "Still down"})
        raise httpx.ReadTimeout("socket read timed out")

    settings = Settings(upstream_max_retries=2, upstream_total_timeout_sec=5.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        assert attempts == 2
        assert auth.is_connected is True

        mode = "always_401"
        attempts = 0
        with pytest.raises(TopstepAuthError):
            await auth.login("alice", "bad-key")
        assert attempts == 1
        assert auth.is_connected is False

        mode = "always_503"
        attempts = 0
        with pytest.raises(UpstreamHTTPError):
            await auth.login("alice", "key-1")
        assert attempts == 3
        assert auth.is_connected is False

        mode = "always_timeout"
        attempts = 0
        with pytest.raises(UpstreamTimeoutError):
            await auth.login("alice", "key-1")
        assert attempts == 3
        assert auth.is_connected is False


async def test_r03_total_deadline_includes_semaphore_wait_for_queued_calls() -> None:
    """Contract: Total operation deadline caps queued semaphore waiting plus HTTP execution.

    Defect caught: Queued calls bypassing upstream_total_timeout_sec while waiting on semaphore.
    """

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-ok"})
        await asyncio.sleep(0.18)
        return httpx.Response(200, json={"contracts": []})

    settings = Settings(
        upstream_max_concurrency=1,
        upstream_total_timeout_sec=0.35,
        upstream_max_retries=0,
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client)

        started = time.monotonic()
        results = await asyncio.gather(
            *(rest.search_contracts(f"SYM{i}") for i in range(4)),
            return_exceptions=True,
        )
        elapsed = time.monotonic() - started

        assert elapsed < 0.70
        successes = [r for r in results if isinstance(r, list)]
        timeouts = [r for r in results if isinstance(r, UpstreamTimeoutError)]
        assert len(successes) == 1
        assert len(timeouts) == 3


async def test_r03_lifespan_shutdown_cancels_auth_task_and_closes_owned_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Lifespan shutdown cancels pending auto-connect task and closes owned AsyncClient.

    Defect caught: Leaked background tasks or unclosed httpx connection pools on app shutdown.
    """
    release_login = asyncio.Event()

    async def hanging_handler(_request: httpx.Request) -> httpx.Response:
        await release_login.wait()
        return httpx.Response(200, json={"success": True, "token": "late"})

    created_clients: list[httpx.AsyncClient] = []
    orig_async_client = httpx.AsyncClient

    def fake_async_client(*args: object, **kwargs: object) -> httpx.AsyncClient:
        client = orig_async_client(transport=httpx.MockTransport(hanging_handler))
        created_clients.append(client)
        return client

    monkeypatch.setattr("app.main.httpx.AsyncClient", fake_async_client)

    settings = Settings(
        topstepx_username="alice",
        topstepx_api_key="key-123456",
        upstream_total_timeout_sec=10.0,
    )
    app = create_app(settings=settings)
    try:
        async with app.router.lifespan_context(app):
            await asyncio.sleep(0)
            task = app.state.auto_connect_task
            assert task is not None and not task.done()
            assert len(created_clients) == 1
            assert created_clients[0].is_closed is False
        assert task.done()
        assert task.cancelled()
        assert created_clients[0].is_closed is True
    finally:
        release_login.set()


async def test_r03_concurrent_login_calls_enforce_single_total_deadline() -> None:
    """Contract: Concurrent login() calls include _lock wait in upstream_total_timeout_sec.

    Defect caught: Queued login() callers waiting linearly for multiples of total timeout.
    """

    async def stalled_login(_request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5.0)
        return httpx.Response(200, json={"success": True, "token": "late"})

    settings = Settings(upstream_total_timeout_sec=0.25, upstream_max_retries=0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(stalled_login)) as client:
        auth = TopstepAuthService(settings, client)
        started = time.monotonic()
        results = await asyncio.gather(
            *(auth.login("alice", "key-1") for _ in range(3)),
            return_exceptions=True,
        )
        elapsed = time.monotonic() - started

        assert elapsed < 0.45
        assert isinstance(results[0], UpstreamTimeoutError)
        assert isinstance(results[2], UpstreamTimeoutError)
        assert isinstance(results[1], UpstreamTimeoutError) or (
            isinstance(results[1], TopstepAuthError)
            and "superseded by newer auth epoch" in str(results[1])
        )
        assert auth.is_connected is False


async def test_r03_auth_handles_non_dict_json_responses_without_attribute_error() -> None:
    """Contract: Non-dict JSON payloads (503 [] -> 200 ok, or 200 []) never raise AttributeError.

    Defect caught: Calling data.get(...) on JSON list [] bypassing retries and state cleanup.
    """
    calls = 0

    async def retry_list_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, json=[])
        return httpx.Response(200, json={"success": True, "token": "jwt-after-503-list"})

    settings = Settings(upstream_max_retries=2, upstream_total_timeout_sec=5.0)
    async with httpx.AsyncClient(transport=httpx.MockTransport(retry_list_handler)) as client:
        auth = TopstepAuthService(settings, client)
        await auth.login("alice", "key-1")
        assert calls == 2
        assert auth.is_connected is True

    async def ok_list_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_list_handler)) as client:
        auth = TopstepAuthService(settings, client)
        with pytest.raises(TopstepAuthError):
            await auth.login("alice", "key-1")
        assert auth.is_connected is False
        assert auth.get_status()["connection_state"] == "DISCONNECTED"


async def test_r03_shared_semaphore_caps_overlapping_auth_and_rest_requests() -> None:
    """Contract: TopstepAuthService and TopstepRestClient share one upstream concurrency semaphore.

    Defect caught: Overlapping loginKey and Contract/search exceeding upstream_max_concurrency.
    """
    active = 0
    peak_active = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active, peak_active
        active += 1
        peak_active = max(peak_active, active)
        try:
            await asyncio.sleep(0.05)
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-shared"})
            return httpx.Response(200, json={"contracts": []})
        finally:
            active -= 1

    settings = Settings(
        upstream_max_concurrency=1,
        upstream_total_timeout_sec=5.0,
        upstream_max_retries=0,
    )
    shared_sem = asyncio.Semaphore(settings.upstream_max_concurrency)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        auth = TopstepAuthService(settings, client, semaphore=shared_sem)
        await auth.login("alice", "key-1")
        rest = TopstepRestClient(settings, auth, client, semaphore=shared_sem)

        peak_active = 0
        await asyncio.gather(
            auth.login("alice", "key-1"),
            rest.search_contracts("MES"),
            rest.search_contracts("MNQ"),
        )
        assert peak_active <= 1

    wired_app = create_app(settings=Settings())
    async with wired_app.router.lifespan_context(wired_app):
        assert wired_app.state.topstep_auth._semaphore is wired_app.state.rest_client._semaphore
