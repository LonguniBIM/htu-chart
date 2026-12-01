"""Authenticated BT_7H zones, signal events query/export, and historical scan routes (F01)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, StrictBool, StrictInt

from app.engine.ohlcv import validate_query_timestamp
from app.security import SessionData, require_csrf, require_session
from app.services.bt7h_dataset_service import (
    Bt7hDatasetService,
    Bt7hScanJobNotFoundError,
    Bt7hScanQueueFullError,
)
from app.storage.sqlite_store import BT7H_EXPORT_MAX_LIMIT

router = APIRouter(prefix="/api/bt7h", tags=["bt7h"])

_JSON_MAX_LIMIT = 1000


class Bt7hScanRequest(BaseModel):
    """Validated request body for POST /api/bt7h/scan."""

    model_config = ConfigDict(extra="forbid")

    contract_id: str
    live_mode: StrictBool = False
    start_ts: StrictInt
    end_ts: StrictInt
    symbol: str | None = None
    backfill: StrictBool = False


def _get_bt7h_dataset_service(request: Request) -> Bt7hDatasetService:
    return request.app.state.bt7h_dataset_service


def _parse_opt_timestamp(raw: str | None, field_name: str) -> int | None:
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"{field_name} cannot be empty")
    if cleaned.lstrip("+-").isdigit():
        return validate_query_timestamp(int(cleaned), field_name)
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name}: {raw!r}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{field_name} ISO string must include timezone offset")
    return validate_query_timestamp(int(dt.timestamp()), field_name)


@router.get("/zones")
async def get_bt7h_zones(
    _session: Annotated[SessionData, Depends(require_session)],
    dataset_service: Annotated[Bt7hDatasetService, Depends(_get_bt7h_dataset_service)],
    contract_id: Annotated[str | None, Query()] = None,
    contract_id_camel: Annotated[str | None, Query(alias="contractId")] = None,
    live_mode: Annotated[bool | None, Query()] = None,
    live: Annotated[bool | None, Query()] = None,
    symbol: Annotated[str | None, Query()] = None,
    as_of_ts: Annotated[str | None, Query()] = None,
    zone_status: Annotated[str | None, Query(alias="status")] = None,
) -> dict[str, Any]:
    """Return canonical 405m BT_7H zones for a contract up to optional as_of_ts."""
    eff_contract = contract_id if contract_id is not None else contract_id_camel
    eff_live = live_mode if live_mode is not None else (live if live is not None else False)
    try:
        parsed_as_of = _parse_opt_timestamp(as_of_ts, "as_of_ts")
        return await dataset_service.get_zones(
            contract_id=eff_contract or "",
            live_mode=bool(eff_live),
            symbol=symbol,
            as_of_ts=parsed_as_of,
            status_filter=zone_status,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except TimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=str(exc),
        ) from exc


@router.get("/events")
async def get_bt7h_events(
    _session: Annotated[SessionData, Depends(require_session)],
    dataset_service: Annotated[Bt7hDatasetService, Depends(_get_bt7h_dataset_service)],
    export_format: Annotated[str, Query(alias="format")] = "json",
    symbol: Annotated[str | None, Query()] = None,
    contract_id: Annotated[str | None, Query()] = None,
    live_mode: Annotated[bool | None, Query()] = None,
    case_type: Annotated[str | None, Query()] = None,
    zone_kind: Annotated[str | None, Query()] = None,
    zone_id: Annotated[str | None, Query()] = None,
    start_ts: Annotated[str | None, Query()] = None,
    end_ts: Annotated[str | None, Query()] = None,
    observed_live: Annotated[bool | None, Query()] = None,
    observed_historical: Annotated[bool | None, Query()] = None,
    limit: Annotated[int | None, Query(ge=1, le=BT7H_EXPORT_MAX_LIMIT)] = None,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> Any:
    """Query paginated bt7h_signal_events (JSON) or download bounded formula-safe CSV."""
    norm_fmt = export_format.strip().lower()
    if norm_fmt not in {"json", "csv"}:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Unsupported format: {export_format!r}. Expected 'json' or 'csv'.",
        )

    if norm_fmt == "json":
        eff_limit = 200 if limit is None else limit
        if eff_limit > _JSON_MAX_LIMIT:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"JSON pagination limit must be <= {_JSON_MAX_LIMIT}",
            )
    else:
        eff_limit = BT7H_EXPORT_MAX_LIMIT if limit is None else limit

    try:
        parsed_start = _parse_opt_timestamp(start_ts, "start_ts")
        parsed_end = _parse_opt_timestamp(end_ts, "end_ts")
        payload, page = await dataset_service.export_events(
            export_format=norm_fmt,
            symbol=symbol,
            contract_id=contract_id,
            live_mode=live_mode,
            case_type=case_type,
            zone_kind=zone_kind,
            zone_id=zone_id,
            start_ts=parsed_start,
            end_ts=parsed_end,
            observed_live=observed_live,
            observed_historical=observed_historical,
            limit=eff_limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except TimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=str(exc),
        ) from exc

    if norm_fmt == "csv":
        csv_text = payload if isinstance(payload, str) else ""
        return StreamingResponse(
            iter([csv_text]),
            media_type="text/csv; charset=utf-8",
            headers={
                "Content-Disposition": 'attachment; filename="bt7h_signal_events.csv"',
                "X-Total-Count": str(page.total_count),
                "X-Export-Truncated": "true" if page.has_more else "false",
            },
        )
    return payload


@router.post("/scan", status_code=status.HTTP_202_ACCEPTED)
async def submit_bt7h_scan(
    body: Bt7hScanRequest,
    _session: Annotated[SessionData, Depends(require_csrf)],
    dataset_service: Annotated[Bt7hDatasetService, Depends(_get_bt7h_dataset_service)],
) -> dict[str, Any]:
    """Validate bounds and enqueue a bounded async BT_7H historical backfill scan."""
    try:
        job = dataset_service.submit_scan_job(
            contract_id=body.contract_id,
            live_mode=body.live_mode,
            start_ts=body.start_ts,
            end_ts=body.end_ts,
            symbol=body.symbol,
            backfill=body.backfill,
        )
    except Bt7hScanQueueFullError as exc:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=str(exc),
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except TimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=str(exc),
        ) from exc
    return job.to_dict()


@router.get("/scan/{job_id}")
async def get_bt7h_scan_status(
    job_id: str,
    _session: Annotated[SessionData, Depends(require_session)],
    dataset_service: Annotated[Bt7hDatasetService, Depends(_get_bt7h_dataset_service)],
) -> dict[str, Any]:
    """Return status and counters for a BT_7H historical scan job."""
    try:
        job = dataset_service.get_scan_job(job_id)
    except Bt7hScanJobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    return job.to_dict()
