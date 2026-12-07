"""Authenticated read-only Research & ML monitor route (F01, SEC-001, SEC-002)."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request

from app.security import SessionData, require_session
from app.services.research_service import ResearchStatusService

router = APIRouter(prefix="/api/research", tags=["research"])


def _get_research_service(request: Request) -> ResearchStatusService:
    return request.app.state.research_service


@router.get("/status")
async def get_research_status(
    _session: Annotated[SessionData, Depends(require_session)],
    research_service: Annotated[ResearchStatusService, Depends(_get_research_service)],
    refresh: Annotated[bool, Query()] = False,
) -> dict[str, Any]:
    """Return read-only, TTL-cached research warehouse, campaign, policy, and evaluation status."""
    return await research_service.get_status(force_refresh=bool(refresh))
