"""FastAPI entrypoint, non-blocking lifespan, and security wiring (F01, F02, R03)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.agent.context_service import ChartContextService
from app.agent.sandbox import ContainerExecutor, SandboxRunner
from app.api import (
    routes_agent,
    routes_alerts,
    routes_backtest,
    routes_bt7h,
    routes_chart_settings,
    routes_drawings,
    routes_layout,
    routes_market,
    routes_research,
    routes_status,
)
from app.config import Settings, load_settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import BarAggregator
from app.mcp.server import McpLocalBridge, McpServer
from app.notify.telegram import TelegramClient, build_telegram_httpx_timeout
from app.security import (
    HostOriginMiddleware,
    LoginGuard,
    SessionManager,
    install_global_log_redaction,
    redact_secrets,
)
from app.services.alert_service import AlertService
from app.services.backtest_service import BacktestService
from app.services.bt7h_dataset_service import Bt7hDatasetService
from app.services.command_service import CommandService
from app.services.history_service import HistoryBackfillService
from app.services.live_feed_service import LiveFeedService
from app.services.research_service import ResearchStatusService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.executor_arbiter import (
    ExecutorOverloadError,
    _SharedExecutorArbiter,
    compute_default_executor_size,
)
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService, build_httpx_timeout
from app.topstep.errors import TopstepError, UpstreamHTTPError, UpstreamTimeoutError
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import SignalRMarketHub, WsConnectFactory

logger = logging.getLogger("topstep_chart")


def _install_redaction_filter(settings: Settings) -> None:
    extra = (
        settings.topstepx_api_key,
        settings.app_password_hash,
        settings.app_session_secret,
        settings.telegram_bot_token,
        settings.telegram_chat_id,
    )
    install_global_log_redaction(extra_secrets=extra)


async def _background_auto_connect(
    auth_service: TopstepAuthService,
    settings: Settings,
    live_feed_service: LiveFeedService | None = None,
) -> None:
    delay = max(0.05, float(settings.signalr_reconnect_initial_delay_sec))
    max_delay = max(delay, float(settings.signalr_reconnect_max_delay_sec))
    while not auth_service.is_connected:
        try:
            await auth_service.login(
                username=settings.topstepx_username,
                api_key=settings.topstepx_api_key,
                live=settings.topstepx_live,
            )
            logger.info(
                "TopstepX background auto-connect succeeded (live=%s)",
                settings.topstepx_live,
            )
            if live_feed_service is not None:
                await live_feed_service.on_auth_connected()
            return
        except asyncio.CancelledError:
            raise
        except UpstreamTimeoutError as exc:
            logger.warning(
                "TopstepX background auto-connect transient timeout: %s",
                redact_secrets(str(exc)),
            )
        except UpstreamHTTPError as exc:
            is_transient = (
                exc.status_code is None
                or exc.status_code == 429
                or exc.status_code >= 500
            )
            logger.warning(
                "TopstepX background auto-connect HTTP error: %s",
                redact_secrets(str(exc)),
            )
            if not is_transient:
                return
        except TopstepError as exc:
            logger.warning("TopstepX background auto-connect failed: %s", redact_secrets(str(exc)))
            return
        except Exception as exc:
            logger.warning(
                "TopstepX background auto-connect unexpected error: %s",
                redact_secrets(str(exc)),
            )
            return

        await asyncio.sleep(delay)
        delay = min(max_delay, delay * 2.0)


def _resolve_frontend_dist_dir(settings: Settings) -> Path | None:
    """Resolve optional built SPA distribution directory if it contains index.html."""
    candidate = (
        settings.frontend_dist_dir
        if settings.frontend_dist_dir is not None
        else Path(__file__).resolve().parents[2] / "frontend" / "dist"
    )
    resolved = candidate.resolve()
    if resolved.is_dir() and (resolved / "index.html").is_file():
        return resolved
    return None


def create_app(
    settings: Settings | None = None,
    http_client: httpx.AsyncClient | None = None,
    signalr_ws_factory: WsConnectFactory | None = None,
    clock: Callable[[], int] | None = None,
    telegram_http_client: httpx.AsyncClient | None = None,
    backtest_worker_fn: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    sandbox_container_executor: ContainerExecutor | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    resolved_settings = settings or load_settings()
    _install_redaction_filter(resolved_settings)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        loop = asyncio.get_running_loop()
        prev_default_executor = getattr(loop, "_default_executor", None)
        worker_count = compute_default_executor_size()
        shared_executor = ThreadPoolExecutor(
            max_workers=worker_count,
            thread_name_prefix="topstep-worker",
        )
        loop.set_default_executor(shared_executor)
        storage_coordinator = _StoragePublicationCoordinator()
        executor_arbiter = _SharedExecutorArbiter(
            pool_size=worker_count,
            executor=shared_executor,
        )

        owns_client = http_client is None
        client = http_client or httpx.AsyncClient(timeout=build_httpx_timeout(resolved_settings))
        telegram_configured = bool(
            resolved_settings.telegram_bot_token.strip()
            and resolved_settings.telegram_chat_id.strip()
        )
        owns_telegram_client = telegram_http_client is None and telegram_configured
        tg_client = telegram_http_client
        if tg_client is None and telegram_configured:
            tg_client = httpx.AsyncClient(
                timeout=build_telegram_httpx_timeout(resolved_settings)
            )
        upstream_semaphore = asyncio.Semaphore(resolved_settings.upstream_max_concurrency)
        telegram_semaphore = asyncio.Semaphore(resolved_settings.telegram_max_concurrency)
        auth_service = TopstepAuthService(
            resolved_settings,
            client,
            semaphore=upstream_semaphore,
        )
        rest_client = TopstepRestClient(
            resolved_settings,
            auth_service,
            client,
            semaphore=upstream_semaphore,
        )
        sqlite_store = SqliteStore(
            resolved_settings.data_dir / "metadata.db",
            coordinator=storage_coordinator,
            arbiter=executor_arbiter,
        )
        sqlite_store.initialize()
        parquet_store = ParquetStore(
            resolved_settings.data_dir,
            sqlite_store=sqlite_store,
            coordinator=storage_coordinator,
            arbiter=executor_arbiter,
        )
        history_service = HistoryBackfillService(
            resolved_settings,
            rest_client,
            parquet_store,
            sqlite_store,
            arbiter=executor_arbiter,
        )
        session_manager = SessionManager(
            password_hash=resolved_settings.app_password_hash,
            ttl_seconds=resolved_settings.session_ttl_seconds,
        )
        login_guard = LoginGuard(
            max_attempts=resolved_settings.login_rate_limit_attempts,
            window_seconds=resolved_settings.login_rate_limit_window_sec,
            max_concurrency=resolved_settings.login_max_concurrency,
        )
        bar_aggregator = BarAggregator(
            late_tick_grace_sec=resolved_settings.late_tick_grace_sec,
        )
        ws_broadcaster = WsBroadcaster(
            client_queue_maxsize=resolved_settings.ws_client_queue_maxsize,
            send_timeout_sec=resolved_settings.ws_send_timeout_sec,
            supported_timeframes=bar_aggregator.timeframes,
            max_clients=resolved_settings.ws_max_clients,
        )
        command_service = CommandService(sqlite_store, broadcaster=ws_broadcaster)
        signalr_hub = SignalRMarketHub(
            resolved_settings,
            auth_service=auth_service,
            ws_factory=signalr_ws_factory,
        )
        alert_engine = AlertEngine(scanner_enabled=resolved_settings.alert_scanner_enabled)
        telegram_notifier = TelegramClient(
            resolved_settings,
            tg_client,
            semaphore=telegram_semaphore,
        )
        alert_service = AlertService(
            resolved_settings,
            alert_engine,
            sqlite_store,
            telegram_notifier,
            auth_service,
            parquet_store=parquet_store,
            clock=clock,
        )
        live_feed_service = LiveFeedService(
            resolved_settings,
            auth_service,
            rest_client,
            parquet_store,
            sqlite_store,
            aggregator=bar_aggregator,
            broadcaster=ws_broadcaster,
            signalr_hub=signalr_hub,
            on_bar_signal=alert_service.handle_bar_signal,
            clock=clock,
            history_service=history_service,
            late_tick_grace_sec=resolved_settings.late_tick_grace_sec,
            arbiter=executor_arbiter,
            coordinator=storage_coordinator,
        )
        parquet_store.set_mutation_blocked_provider(
            lambda: live_feed_service.is_parquet_mutations_blocked
        )
        alert_service.set_on_scanner_toggled(live_feed_service.set_scanner_enabled)
        alert_service.set_live_alerts_check(
            lambda cid: live_feed_service.is_contract_live_alerts_enabled(cid)
        )
        backtest_service = BacktestService(
            resolved_settings,
            parquet_store,
            sqlite_store=sqlite_store,
            clock=clock,
            worker_fn=backtest_worker_fn,
        )
        bt7h_dataset_service = Bt7hDatasetService(
            resolved_settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            history_service=history_service,
            clock=clock,
            arbiter=executor_arbiter,
        )
        research_service = ResearchStatusService(
            resolved_settings,
            clock=clock,
            arbiter=executor_arbiter,
        )
        sandbox_runner = SandboxRunner(
            resolved_settings,
            container_executor=sandbox_container_executor,
        )
        chart_context_service = ChartContextService(
            resolved_settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            command_service=command_service,
            sandbox_runner=sandbox_runner,
            broadcaster=ws_broadcaster,
            clock=clock,
            open_bar_provider=bar_aggregator.get_open_bar,
            coordinator=storage_coordinator,
            arbiter=executor_arbiter,
            forming_snapshot_provider=live_feed_service.capture_forming_snapshot,
            forming_rev_provider=live_feed_service.get_forming_rev,
            storage_unhealthy_provider=lambda: live_feed_service.is_storage_unhealthy,
            journal_fence_state_provider=live_feed_service.get_journal_fence_state,
        )
        mcp_server = McpServer(resolved_settings, chart_context_service)
        mcp_bridge = McpLocalBridge(mcp_server, resolved_settings.data_dir)
        install_global_log_redaction(extra_secrets=(mcp_bridge._token,))
        await mcp_bridge.start()

        app_instance.state.settings = resolved_settings
        app_instance.state.http_client = client
        app_instance.state.telegram_http_client = tg_client
        app_instance.state.upstream_semaphore = upstream_semaphore
        app_instance.state.telegram_semaphore = telegram_semaphore
        app_instance.state.topstep_auth = auth_service
        app_instance.state.rest_client = rest_client
        app_instance.state.sqlite_store = sqlite_store
        app_instance.state.parquet_store = parquet_store
        app_instance.state.history_service = history_service
        app_instance.state.session_manager = session_manager
        app_instance.state.login_guard = login_guard
        app_instance.state.bar_aggregator = bar_aggregator
        app_instance.state.ws_broadcaster = ws_broadcaster
        app_instance.state.command_service = command_service
        app_instance.state.signalr_hub = signalr_hub
        app_instance.state.alert_engine = alert_engine
        app_instance.state.telegram_client = telegram_notifier
        app_instance.state.alert_service = alert_service
        app_instance.state.live_feed_service = live_feed_service
        app_instance.state.backtest_service = backtest_service
        app_instance.state.bt7h_dataset_service = bt7h_dataset_service
        app_instance.state.research_service = research_service
        app_instance.state.sandbox_runner = sandbox_runner
        app_instance.state.chart_context_service = chart_context_service
        app_instance.state.mcp_server = mcp_server
        app_instance.state.mcp_bridge = mcp_bridge
        app_instance.state.storage_coordinator = storage_coordinator
        app_instance.state.executor_arbiter = executor_arbiter

        await alert_service.start()
        await live_feed_service.start()
        await backtest_service.start()
        await bt7h_dataset_service.start()

        auth_task: asyncio.Task[None] | None = None
        has_creds = bool(
            resolved_settings.topstepx_username.strip()
            and resolved_settings.topstepx_api_key.strip()
        )
        if has_creds:
            auth_task = asyncio.create_task(
                _background_auto_connect(auth_service, resolved_settings, live_feed_service)
            )
        app_instance.state.auto_connect_task = auth_task

        try:
            yield
        finally:
            if auth_task is not None and not auth_task.done():
                auth_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await auth_task
            await mcp_bridge.stop()
            await sandbox_runner.stop()
            await bt7h_dataset_service.stop()
            await backtest_service.stop()
            executor_arbiter.begin_drain()
            drain_deadline = time.monotonic() + 5.0
            live_stop_timed_out = False
            live_stop_task = asyncio.create_task(
                live_feed_service.stop(write_clean_marker=False)
            )

            def _swallow_late_live_stop_exc(done_task: asyncio.Task[Any]) -> None:
                if not done_task.cancelled():
                    done_task.exception()
                if live_stop_timed_out:
                    live_feed_service.discard_shutdown_authority_receipt()

            live_stop_task.add_done_callback(_swallow_late_live_stop_exc)
            done_live, _ = await asyncio.wait(
                {live_stop_task},
                timeout=max(0.0, drain_deadline - time.monotonic()),
            )
            if not done_live:
                live_stop_timed_out = True
                logger.warning(
                    "LiveFeedService.stop() exceeded shared 5.0s shutdown deadline; "
                    "continuing to arbiter drain"
                )
                live_stop_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait({live_stop_task}, timeout=0.05)
            live_stop_completed = (
                live_stop_task in done_live
                and not live_stop_task.cancelled()
                and live_stop_task.exception() is None
            )
            await alert_service.stop()
            await ws_broadcaster.close_all()
            drain_res = await executor_arbiter.shutdown(
                timeout_sec=max(0.0, drain_deadline - time.monotonic())
            )
            if prev_default_executor is not None and not getattr(
                prev_default_executor, "_shutdown", False
            ):
                loop.set_default_executor(prev_default_executor)
            else:
                loop._default_executor = None  # allow loop reuse in tests
            if drain_res.status == "QUIESCED_CLEAN":
                shared_executor.shutdown(wait=False, cancel_futures=False)
                if live_stop_completed:
                    await live_feed_service.finalize_clean_shutdown_marker()
                else:
                    live_feed_service.discard_shutdown_authority_receipt()
                    logger.warning(
                        "Skipping clean_shutdown.marker because LiveFeedService.stop() "
                        "did not complete cleanly (done=%s, cancelled=%s)",
                        live_stop_task in done_live,
                        live_stop_task.cancelled() if live_stop_task in done_live else False,
                    )
                sqlite_store.close()
            else:
                live_feed_service.discard_shutdown_authority_receipt()
                logger.error(
                    "Executor drain timeout (%s); skipping blocking sqlite_store.close() "
                    "and preserving ownership fences: remaining=%s",
                    drain_res.status,
                    drain_res.remaining_workers,
                )
                shared_executor.shutdown(wait=False, cancel_futures=False)
            if owns_telegram_client and tg_client is not None:
                await tg_client.aclose()
            if owns_client:
                await client.aclose()

    application = FastAPI(
        title="TopstepX Futures Terminal API",
        version="0.1.0",
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.add_middleware(HostOriginMiddleware, settings=resolved_settings)

    @application.exception_handler(ExecutorOverloadError)
    async def _executor_overload_exception_handler(
        _request: Request, exc: ExecutorOverloadError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": str(exc)},
        )

    @application.exception_handler(RequestValidationError)
    async def _validation_exception_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        extra = (
            resolved_settings.topstepx_api_key,
            resolved_settings.app_password_hash,
            resolved_settings.app_session_secret,
            resolved_settings.telegram_bot_token,
            resolved_settings.telegram_chat_id,
        )
        sanitized: list[dict[str, Any]] = []
        for err in exc.errors():
            sanitized.append(
                {
                    "type": err.get("type"),
                    "loc": err.get("loc"),
                    "msg": redact_secrets(str(err.get("msg", "Validation error")), extra),
                }
            )
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": sanitized},
        )

    @application.exception_handler(Exception)
    async def _redacted_exception_handler(_request: Request, exc: Exception) -> JSONResponse:
        logger.error("Unhandled server error: %s", redact_secrets(str(exc)))
        return JSONResponse(status_code=500, content={"detail": "Internal Server Error"})

    application.include_router(routes_status.router)
    application.include_router(routes_agent.router)
    application.include_router(routes_alerts.router)
    application.include_router(routes_backtest.router)
    application.include_router(routes_bt7h.router)
    application.include_router(routes_chart_settings.router)
    application.include_router(routes_drawings.router)
    application.include_router(routes_layout.router)
    application.include_router(routes_market.router)
    application.include_router(routes_market.ws_router)
    application.include_router(routes_research.router)

    dist_dir = _resolve_frontend_dist_dir(resolved_settings)
    if dist_dir is not None:
        assets_dir = dist_dir / "assets"
        if assets_dir.is_dir():
            application.mount(
                "/assets",
                StaticFiles(directory=str(assets_dir)),
                name="spa-assets",
            )

        @application.get("/{full_path:path}", include_in_schema=False)
        async def _serve_spa(full_path: str) -> FileResponse:
            cleaned = full_path.lstrip("/")
            if (
                cleaned == "api"
                or cleaned.startswith("api/")
                or cleaned == "ws"
                or cleaned.startswith("ws/")
            ):
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Not Found",
                )
            if ".." in cleaned.replace("\\", "/").split("/"):
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Not Found",
                )
            dist_root = dist_dir.resolve()
            if cleaned:
                candidate = (dist_root / cleaned).resolve()
                if not candidate.is_relative_to(dist_root):
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail="Not Found",
                    )
                if candidate.is_file():
                    return FileResponse(candidate)
            index_path = dist_root / "index.html"
            if not index_path.is_file():
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Not Found",
                )
            return FileResponse(index_path)

    return application


app = create_app()


if __name__ == "__main__":
    cfg = load_settings()
    uvicorn.run(
        "app.main:app",
        host=cfg.app_bind_host,
        port=cfg.app_port,
        workers=1,
    )
