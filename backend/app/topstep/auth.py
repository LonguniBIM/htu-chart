"""Read-only TopstepX authentication, JWT auto-refresh, and key rotation tracking (F02, R03)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import httpx

from app.config import Settings
from app.security import redact_secrets
from app.topstep.errors import (
    AuthBackoffError,
    KeyRotationRequiredError,
    TopstepAuthError,
    UpstreamHTTPError,
    UpstreamTimeoutError,
    extract_retry_after_header,
    parse_retry_after_header,
)

ConnectionState = Literal["DISCONNECTED", "CONNECTED"]


class CredentialRedactionScope:
    """Request-scoped credential collector used solely for internal redaction."""

    def __init__(self, initial_secrets: Iterable[str] = ()) -> None:
        self._secrets: set[str] = {s for s in initial_secrets if s}

    def record(self, *values: str | None) -> None:
        """Record additional non-empty credentials observed while the scope is active."""
        for value in values:
            if value:
                self._secrets.add(value)

    def secrets(self) -> tuple[str, ...]:
        """Return captured secrets ordered longest-first to avoid partial prefix masking."""
        return tuple(sorted(self._secrets, key=len, reverse=True))

    def clear(self) -> None:
        """Erase captured secrets when the owning request exits."""
        self._secrets.clear()

    def __repr__(self) -> str:
        return "CredentialRedactionScope(<redacted>)"

    __str__ = __repr__


@dataclass(frozen=True)
class KeyRotationStatus:
    """Computed key age and rotation enforcement status."""

    key_age_days: int | None
    key_rotation_due: bool
    key_rotation_enforced: bool


def build_httpx_timeout(settings: Settings) -> httpx.Timeout:
    """Construct explicit connect/read/write/pool timeouts from Settings (R03)."""
    return httpx.Timeout(
        connect=settings.upstream_connect_timeout_sec,
        read=settings.upstream_read_timeout_sec,
        write=settings.upstream_write_timeout_sec,
        pool=settings.upstream_pool_timeout_sec,
    )


class TopstepAuthService:
    """Manages server-side TopstepX JWT lifecycle and key rotation policy."""

    LOGIN_ENDPOINT = "/api/Auth/loginKey"

    def __init__(
        self,
        settings: Settings,
        client: httpx.AsyncClient,
        semaphore: asyncio.Semaphore | None = None,
        *,
        monotonic_clock: Callable[[], float] | None = None,
    ) -> None:
        self._settings = settings
        self._client = client
        self._semaphore = semaphore or asyncio.Semaphore(settings.upstream_max_concurrency)
        self._mono_clock = monotonic_clock or time.monotonic
        self._lock = asyncio.Lock()
        self._token: str | None = None
        self._session_tokens: deque[str] = deque(maxlen=8)
        self._active_scopes: set[CredentialRedactionScope] = set()
        self._username: str | None = None
        self._api_key: str | None = None
        self._live: bool = settings.topstepx_live
        self._connected_at: datetime | None = None
        self._token_acquired_at: datetime | None = None
        self._token_generation: int = 0
        self._auth_epoch: int = 0
        self._reauth_allowed: bool = False
        self._reauth_explicitly_disabled: bool = False
        self._in_flight_reauth_task: asyncio.Task[str] | None = None
        self._in_flight_reauth_epoch: int | None = None
        self._login_in_progress: int = 0
        self._login_idle_event = asyncio.Event()
        self._login_idle_event.set()
        self._auth_backoff_until_mono: float | None = None
        self._connection_state: ConnectionState = "DISCONNECTED"
        self._last_error: str | None = None

    @property
    def is_connected(self) -> bool:
        """Return whether an active TopstepX JWT is held in memory."""
        return self._token is not None

    @property
    def auth_epoch(self) -> int:
        """Monotonic epoch incremented on disconnect() and new login()."""
        return self._auth_epoch

    @property
    def reauth_allowed(self) -> bool:
        """Return True iff session credentials are authorized for automatic recovery."""
        return self._reauth_allowed

    @property
    def can_retry_login(self) -> bool:
        """Return True when cached session credentials remain eligible for transient re-auth."""
        return self._is_reauth_eligible() and bool(self._username and self._api_key)

    def _is_reauth_eligible(self) -> bool:
        if self._reauth_allowed:
            return True
        return (
            not self._reauth_explicitly_disabled
            and self._auth_epoch == 0
            and self._token_generation == 0
            and bool(self._username and self._api_key)
        )

    def _on_reauth_task_done(self, task: asyncio.Task[str]) -> None:
        if not task.cancelled():
            with contextlib.suppress(BaseException):
                task.exception()
        if self._in_flight_reauth_task is task:
            self._in_flight_reauth_task = None
            self._in_flight_reauth_epoch = None

    async def _retire_in_flight_reauth(self) -> None:
        task = self._in_flight_reauth_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        if self._in_flight_reauth_task is task:
            self._in_flight_reauth_task = None
            self._in_flight_reauth_epoch = None

    def invalidate_token(
        self,
        *,
        expected_digest: str | None = None,
        expected_epoch: int | None = None,
        reason: str = "TopstepX JWT invalidated",
    ) -> bool:
        """Digest- and epoch-fenced JWT invalidation without altering _reauth_allowed."""
        if expected_epoch is not None and expected_epoch != self._auth_epoch:
            return False
        if self._token is None:
            return False
        if expected_digest is not None and self.current_token_digest != expected_digest:
            return False
        safe_reason = redact_secrets(reason, self.active_redaction_secrets())[:300]
        self._clear_session_state(safe_reason, clear_credentials=False)
        return True

    async def recover_session(
        self,
        *,
        now: datetime | None = None,
        failed_token_digest: str | None = None,
        expected_epoch: int | None = None,
        force_refresh: bool = False,
        expected_token_digest: str | None = None,
    ) -> str:
        """Single-flight JWT recovery shared across Hub, Watchdog, scheduled refresh, and REST."""
        self._enforce_key_rotation(now=now)
        if expected_epoch is not None and expected_epoch != self._auth_epoch:
            raise TopstepAuthError("Authentication epoch changed during recovery")
        if self._login_in_progress > 0:
            entry_epoch = self._auth_epoch
            try:
                await asyncio.wait_for(
                    self._login_idle_event.wait(),
                    timeout=self._settings.upstream_total_timeout_sec,
                )
            except TimeoutError as exc:
                raise UpstreamTimeoutError("TopstepX login timed out") from exc
            if expected_epoch is not None and expected_epoch != self._auth_epoch:
                raise TopstepAuthError("Authentication epoch changed during recovery")
            if self._auth_epoch != entry_epoch:
                if self._token is not None and self._is_reauth_eligible():
                    self._notify_active_scopes(self._token, self._api_key)
                    return self._token
                raise TopstepAuthError("TopstepX auth session changed during concurrent login")
        if expected_epoch is not None and expected_epoch != self._auth_epoch:
            raise TopstepAuthError("Authentication epoch changed during recovery")
        if not self._is_reauth_eligible() or not self._username or not self._api_key:
            raise TopstepAuthError("Cannot recover TopstepX session without active credentials")

        if (
            failed_token_digest is not None
            and self._token is not None
            and self.current_token_digest == failed_token_digest
        ):
            self.invalidate_token(
                expected_digest=failed_token_digest,
                expected_epoch=expected_epoch,
                reason="TopstepX JWT rejected or logged out",
            )

        if (
            self._token is not None
            and expected_token_digest is not None
            and self.current_token_digest != expected_token_digest
        ):
            self._notify_active_scopes(self._token, self._api_key)
            return self._token

        if self._token is not None and not force_refresh and not self.needs_refresh(now=now):
            if failed_token_digest is None or self.current_token_digest != failed_token_digest:
                self._notify_active_scopes(self._token, self._api_key)
                return self._token

        if self._auth_backoff_until_mono is not None:
            remaining = self._auth_backoff_until_mono - self._mono_clock()
            if remaining > 0.0:
                raise AuthBackoffError(retry_after_sec=remaining)
            self._auth_backoff_until_mono = None

        start_epoch = self._auth_epoch
        task = self._in_flight_reauth_task
        if task is None or task.done() or self._in_flight_reauth_epoch != start_epoch:
            task = asyncio.create_task(
                self._run_single_flight_reauth(
                    start_epoch=start_epoch,
                    now=now,
                    force_refresh=force_refresh,
                    expected_token_digest=expected_token_digest,
                ),
                name=f"topstep-reauth-epoch-{start_epoch}",
            )
            task.add_done_callback(self._on_reauth_task_done)
            self._in_flight_reauth_task = task
            self._in_flight_reauth_epoch = start_epoch

        try:
            return await asyncio.wait_for(
                asyncio.shield(task),
                timeout=self._settings.upstream_total_timeout_sec,
            )
        except TimeoutError as exc:
            raise UpstreamTimeoutError("TopstepX session recovery timed out") from exc
        except asyncio.CancelledError:
            cur_task = asyncio.current_task()
            if cur_task is not None and cur_task.cancelling() > 0:
                raise
            if not self._is_reauth_eligible() or (
                expected_epoch is not None and self._auth_epoch != expected_epoch
            ):
                raise TopstepAuthError("TopstepX auth recovery was preempted") from None
            async with self._lock:
                if self._token is not None and self._is_reauth_eligible():
                    return self._token
            raise TopstepAuthError("TopstepX auth recovery was preempted") from None

    async def _run_single_flight_reauth(
        self,
        *,
        start_epoch: int,
        now: datetime | None = None,
        force_refresh: bool = False,
        expected_token_digest: str | None = None,
    ) -> str:
        owner_timeout = max(0.01, self._settings.upstream_total_timeout_sec * 0.9)
        try:
            async with asyncio.timeout(owner_timeout):
                async with self._lock:
                    if not self._is_reauth_eligible() or self._auth_epoch != start_epoch:
                        raise TopstepAuthError("TopstepX auth recovery preempted")
                    if (
                        self._token is not None
                        and expected_token_digest is not None
                        and self.current_token_digest != expected_token_digest
                    ):
                        self._notify_active_scopes(self._token, self._api_key)
                        return self._token
                    if (
                        not force_refresh
                        and self._token is not None
                        and not self.needs_refresh(now=now)
                    ):
                        self._notify_active_scopes(self._token, self._api_key)
                        return self._token
                    if not self._username or not self._api_key:
                        raise TopstepAuthError(
                            "Cannot retry login without active session credentials"
                        )
                    await self._login_locked(
                        username=self._username,
                        api_key=self._api_key,
                        live=self._live,
                        now=now,
                        expected_epoch=start_epoch,
                    )
                    if self._token is None:
                        raise TopstepAuthError("TopstepX login did not establish a session token")
                    return self._token
        except TimeoutError as exc:
            raise UpstreamTimeoutError("TopstepX session recovery timed out") from exc

    async def retry_login(self, now: datetime | None = None) -> str:
        """Re-authenticate using held in-memory credentials via single-flight recovery."""
        return await self.recover_session(now=now)

    @property
    def token_generation(self) -> int:
        """Monotonic counter incremented each time a TopstepX JWT is acquired or refreshed."""
        return self._token_generation

    @property
    def current_token_digest(self) -> str | None:
        """One-way SHA-256 hex digest of the active in-memory JWT (never raw secret)."""
        if self._token is None:
            return None
        return hashlib.sha256(self._token.encode("utf-8")).hexdigest()

    @property
    def connection_state(self) -> ConnectionState:
        """Return current upstream connection state."""
        return self._connection_state

    @property
    def live(self) -> bool:
        """Return active TopstepX live/sim mode."""
        return self._live

    def compute_key_rotation(self, now: datetime | None = None) -> KeyRotationStatus:
        """Evaluate TOPSTEPX_KEY_UPDATED_AT age against KEY_ROTATION_DAYS."""
        updated_raw = self._settings.topstepx_key_updated_at
        if not updated_raw:
            return KeyRotationStatus(
                key_age_days=None,
                key_rotation_due=False,
                key_rotation_enforced=self._settings.key_rotation_enforce,
            )
        updated_date = date.fromisoformat(updated_raw)
        current_utc_date = (now or datetime.now(UTC)).date()
        age_days = max(0, (current_utc_date - updated_date).days)
        due = age_days >= self._settings.key_rotation_days
        return KeyRotationStatus(
            key_age_days=age_days,
            key_rotation_due=due,
            key_rotation_enforced=self._settings.key_rotation_enforce,
        )

    def _notify_active_scopes(self, *values: str | None) -> None:
        for scope in tuple(self._active_scopes):
            scope.record(*values)

    @contextmanager
    def redaction_scope(self) -> Iterator[CredentialRedactionScope]:
        """Snapshot active credentials at entry and track credentials rotated during the block."""
        scope = CredentialRedactionScope(self.active_redaction_secrets())
        self._active_scopes.add(scope)
        try:
            yield scope
        finally:
            self._active_scopes.discard(scope)
            scope.clear()

    def _clear_session_state(
        self,
        error_msg: str | None = None,
        *,
        clear_credentials: bool = False,
    ) -> None:
        self._notify_active_scopes(*self._session_tokens, self._token, self._api_key)
        self._token = None
        self._token_acquired_at = None
        self._connected_at = None
        self._connection_state = "DISCONNECTED"
        self._last_error = error_msg
        if clear_credentials:
            self._session_tokens.clear()
            self._username = None
            self._api_key = None

    def _enforce_key_rotation(self, now: datetime | None = None) -> None:
        rotation = self.compute_key_rotation(now=now)
        if rotation.key_rotation_enforced and rotation.key_age_days is None:
            msg = "TOPSTEPX_KEY_UPDATED_AT must be configured when KEY_ROTATION_ENFORCE=true"
            self._auth_epoch += 1
            self._reauth_allowed = False
            self._reauth_explicitly_disabled = True
            self._clear_session_state(msg)
            raise KeyRotationRequiredError(msg)
        if rotation.key_rotation_enforced and rotation.key_rotation_due:
            self._auth_epoch += 1
            self._reauth_allowed = False
            self._reauth_explicitly_disabled = True
            self._clear_session_state("TopstepX API key rotation is due and enforced")
            raise KeyRotationRequiredError(
                f"TopstepX API key age ({rotation.key_age_days}d) meets or exceeds "
                f"KEY_ROTATION_DAYS ({self._settings.key_rotation_days}d); "
                "rotate key before connecting."
            )

    def needs_refresh(self, now: datetime | None = None) -> bool:
        """Return True when the cached JWT is older than jwt_refresh_hours."""
        if self._token is None or self._token_acquired_at is None:
            return False
        current = now or datetime.now(UTC)
        return (current - self._token_acquired_at) >= timedelta(
            hours=self._settings.jwt_refresh_hours
        )

    async def login(
        self,
        username: str,
        api_key: str,
        live: bool | None = None,
        now: datetime | None = None,
    ) -> None:
        """Authenticate with TopstepX /api/Auth/loginKey under total deadline."""
        self._auth_epoch += 1
        target_epoch = self._auth_epoch
        self._login_in_progress += 1
        self._login_idle_event.clear()
        try:
            await self._retire_in_flight_reauth()
            await asyncio.wait_for(
                self._acquire_and_login(
                    username=username,
                    api_key=api_key,
                    live=live,
                    now=now,
                    expected_epoch=target_epoch,
                ),
                timeout=self._settings.upstream_total_timeout_sec,
            )
        except TimeoutError as exc:
            raise UpstreamTimeoutError("TopstepX login timed out") from exc
        finally:
            self._login_in_progress -= 1
            if self._login_in_progress == 0:
                self._login_idle_event.set()

    async def _acquire_and_login(
        self,
        username: str,
        api_key: str,
        live: bool | None = None,
        now: datetime | None = None,
        expected_epoch: int | None = None,
    ) -> None:
        async with self._lock:
            await self._login_locked(
                username=username,
                api_key=api_key,
                live=live,
                now=now,
                expected_epoch=expected_epoch,
            )

    async def _login_locked(
        self,
        username: str,
        api_key: str,
        live: bool | None = None,
        now: datetime | None = None,
        expected_epoch: int | None = None,
    ) -> None:
        if expected_epoch is not None and expected_epoch != self._auth_epoch:
            raise TopstepAuthError("TopstepX login superseded by newer auth epoch")
        self._enforce_key_rotation(now=now)
        cleaned_user = username.strip()
        cleaned_key = api_key.strip()
        self._notify_active_scopes(cleaned_key)
        if not cleaned_user or not cleaned_key:
            self._reauth_allowed = False
            self._reauth_explicitly_disabled = True
            self._clear_session_state("TopstepX username and API key are required")
            raise TopstepAuthError("TopstepX username and API key are required")

        target_live = self._settings.topstepx_live if live is None else bool(live)
        url = f"{self._settings.topstepx_base_url.rstrip('/')}{self.LOGIN_ENDPOINT}"

        try:
            data = await self._post_login_with_retries(url, cleaned_user, cleaned_key)
        except asyncio.CancelledError:
            self._clear_session_state("TopstepX login timed out")
            raise
        except TimeoutError as exc:
            self._clear_session_state("TopstepX login timed out")
            raise UpstreamTimeoutError("TopstepX login timed out") from exc
        except UpstreamTimeoutError as exc:
            self._clear_session_state(redact_secrets(str(exc), (cleaned_key, cleaned_user)))
            raise
        except TopstepAuthError as exc:
            safe_msg = redact_secrets(str(exc), (cleaned_key, cleaned_user))
            self._reauth_allowed = False
            self._reauth_explicitly_disabled = True
            self._clear_session_state(safe_msg, clear_credentials=True)
            raise
        except AuthBackoffError as exc:
            safe_msg = redact_secrets(str(exc), (cleaned_key, cleaned_user))
            if exc.retry_after_sec > 0.0:
                deadline = self._mono_clock() + exc.retry_after_sec
                self._auth_backoff_until_mono = max(
                    self._auth_backoff_until_mono or 0.0,
                    deadline,
                )
            self._clear_session_state(safe_msg, clear_credentials=False)
            raise
        except UpstreamHTTPError as exc:
            safe_msg = redact_secrets(str(exc), (cleaned_key, cleaned_user))
            is_transient = (
                exc.status_code is None
                or exc.status_code == 429
                or exc.status_code >= 500
            )
            if not is_transient:
                self._reauth_allowed = False
                self._reauth_explicitly_disabled = True
            self._clear_session_state(safe_msg, clear_credentials=not is_transient)
            raise

        if expected_epoch is not None and expected_epoch != self._auth_epoch:
            raise TopstepAuthError("TopstepX login superseded by newer auth epoch")
        self._enforce_key_rotation(now=now)

        token = data.get("token")
        if not token or not isinstance(token, str):
            err_msg = redact_secrets(
                str(data.get("errorMessage") or "TopstepX login did not return a token"),
                (cleaned_key, cleaned_user),
            )
            self._reauth_allowed = False
            self._reauth_explicitly_disabled = True
            self._clear_session_state(err_msg, clear_credentials=True)
            raise TopstepAuthError(err_msg)

        acquired = now or datetime.now(UTC)
        self._token = token
        self._token_generation += 1
        self._reauth_allowed = True
        self._reauth_explicitly_disabled = False
        self._auth_backoff_until_mono = None
        if token not in self._session_tokens:
            self._session_tokens.append(token)
        self._notify_active_scopes(token, cleaned_key)
        self._username = cleaned_user
        self._api_key = cleaned_key
        self._live = target_live
        self._connected_at = self._connected_at or acquired
        self._token_acquired_at = acquired
        self._connection_state = "CONNECTED"
        self._last_error = None

    async def _post_login_with_retries(
        self,
        url: str,
        username: str,
        api_key: str,
    ) -> dict[str, Any]:
        max_attempts = self._settings.upstream_max_retries + 1
        last_exc: Exception | None = None

        for attempt in range(max_attempts):
            try:
                return await self._post_login(url, username, api_key)
            except TopstepAuthError:
                raise
            except UpstreamHTTPError as exc:
                if exc.status_code is not None and 400 <= exc.status_code < 500:
                    raise
                last_exc = exc
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(0.05 * (2**attempt))
                    continue
                raise
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt + 1 < max_attempts:
                    await asyncio.sleep(0.05 * (2**attempt))
                    continue
                if isinstance(exc, httpx.TimeoutException):
                    raise UpstreamTimeoutError("TopstepX login timed out") from exc
                safe_msg = redact_secrets(str(exc), (api_key, username))
                raise UpstreamHTTPError(f"TopstepX login transport error: {safe_msg}") from exc

        if isinstance(last_exc, UpstreamHTTPError):
            raise last_exc
        raise UpstreamTimeoutError("TopstepX login failed after bounded retries")

    async def _post_login(self, url: str, username: str, api_key: str) -> dict[str, Any]:
        async with (
            self._semaphore,
            self._client.stream(
                "POST",
                url,
                json={"userName": username, "apiKey": api_key},
                headers={
                    "Accept": "application/json, text/plain",
                    "Content-Type": "application/json",
                },
            ) as resp,
        ):
            raw_body = await resp.aread()
        text = raw_body.decode("utf-8", errors="replace")
        if resp.status_code == 429:
            _, server_delay = parse_retry_after_header(extract_retry_after_header(resp.headers))
            eff_delay = (
                server_delay
                if server_delay is not None and server_delay > 0.0
                else float(self._settings.signalr_429_cooldown_sec)
            )
            err_detail = redact_secrets(text or "HTTP 429", (api_key, username))[:300]
            raise AuthBackoffError(err_detail, retry_after_sec=eff_delay)
        try:
            data = json.loads(text) if text else {}
        except json.JSONDecodeError as exc:
            raise UpstreamHTTPError(
                f"Invalid JSON from TopstepX auth (HTTP {resp.status_code})",
                status_code=resp.status_code,
            ) from exc

        if resp.status_code >= 500:
            err_msg = (
                (data.get("errorMessage") or data.get("message"))
                if isinstance(data, dict)
                else None
            )
            msg = err_msg or f"HTTP {resp.status_code}"
            raise UpstreamHTTPError(
                redact_secrets(str(msg), (api_key, username))[:300],
                status_code=resp.status_code,
            )

        if not isinstance(data, dict):
            if resp.status_code >= 400:
                raise TopstepAuthError(f"HTTP {resp.status_code}")
            raise TopstepAuthError("TopstepX auth returned unexpected non-object JSON payload")

        if resp.status_code >= 400:
            msg = data.get("errorMessage") or data.get("message") or f"HTTP {resp.status_code}"
            if resp.status_code in {401, 403}:
                raise TopstepAuthError(redact_secrets(str(msg), (api_key, username))[:300])
            if resp.status_code == 429:
                _, server_delay = parse_retry_after_header(
                    extract_retry_after_header(resp.headers)
                )
                eff_delay = (
                    server_delay
                    if server_delay is not None and server_delay > 0.0
                    else float(self._settings.signalr_429_cooldown_sec)
                )
                raise AuthBackoffError(
                    redact_secrets(str(msg), (api_key, username))[:300],
                    retry_after_sec=eff_delay,
                )
            raise UpstreamHTTPError(
                redact_secrets(str(msg), (api_key, username))[:300],
                status_code=resp.status_code,
            )

        if data.get("success") is False:
            msg = data.get("errorMessage") or f"TopstepX errorCode={data.get('errorCode')}"
            raise TopstepAuthError(redact_secrets(str(msg), (api_key, username))[:300])
        return data

    async def ensure_token(self, now: datetime | None = None) -> str:
        """Return a valid JWT, recovering or refreshing via single-flight recovery."""
        self._enforce_key_rotation(now=now)
        if self._token is None:
            if self._is_reauth_eligible() and self._username and self._api_key:
                return await self.recover_session(now=now)
            raise TopstepAuthError("Not connected to TopstepX")
        if self.needs_refresh(now=now):
            return await self.recover_session(
                now=now,
                force_refresh=True,
                expected_token_digest=self.current_token_digest,
            )
        self._notify_active_scopes(self._token, self._api_key)
        return self._token

    async def disconnect(self) -> None:
        """Clear in-memory TopstepX credentials, retire recovery, and mark DISCONNECTED."""
        self._auth_epoch += 1
        self._reauth_allowed = False
        self._reauth_explicitly_disabled = True
        self._auth_backoff_until_mono = None
        await self._retire_in_flight_reauth()
        async with self._lock:
            self._clear_session_state(error_msg=None, clear_credentials=True)

    def active_redaction_secrets(self) -> tuple[str, ...]:
        """Return active in-memory credentials for internal redaction only."""
        return tuple(
            sorted(
                dict.fromkeys(
                    s for s in (*self._session_tokens, self._token, self._api_key) if s
                ),
                key=len,
                reverse=True,
            )
        )

    def get_status(self, now: datetime | None = None) -> dict[str, Any]:
        """Return strictly redacted connection and key-rotation status."""
        rotation = self.compute_key_rotation(now=now)
        return {
            "connected": self._token is not None,
            "connection_state": self._connection_state,
            "live": self._live,
            "connected_at": self._connected_at.isoformat() if self._connected_at else None,
            "key_age_days": rotation.key_age_days,
            "key_rotation_due": rotation.key_rotation_due,
            "key_rotation_enforced": rotation.key_rotation_enforced,
            "has_env_credentials": bool(
                self._settings.topstepx_username.strip()
                and self._settings.topstepx_api_key.strip()
            ),
            "last_error": self._last_error,
        }
