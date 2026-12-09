"""Typed TopstepX domain and transport exceptions."""

from __future__ import annotations

import math
import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

_RETRY_AFTER_INT_RE = re.compile(r"^[+-]?\d+$")


def parse_retry_after_header(
    header_value: str | None,
    *,
    now_utc: datetime | None = None,
) -> tuple[bool, float | None]:
    """Parse RFC 9110 Retry-After (delay-seconds or HTTP-date).

    Returns ``(is_valid, delay_seconds)`` where invalid, negative, malformed, or past
    values return ``(False, None)`` so callers can fall back to local backoff.
    """
    if header_value is None:
        return False, None
    raw = header_value.strip()
    if not raw:
        return False, None

    if _RETRY_AFTER_INT_RE.fullmatch(raw):
        try:
            seconds = int(raw)
        except ValueError:
            return False, None
        if seconds < 0:
            return False, None
        return True, float(seconds)

    try:
        parsed_dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        return False, None
    if parsed_dt is None:
        return False, None
    if parsed_dt.tzinfo is None or parsed_dt.utcoffset() is None:
        parsed_dt = parsed_dt.replace(tzinfo=UTC)
    ref = now_utc or datetime.now(UTC)
    delta = (parsed_dt - ref).total_seconds()
    if not math.isfinite(delta) or delta < 0.0:
        return False, None
    return True, delta


class TopstepError(Exception):
    """Base error for TopstepX transport and contract resolution."""


class TopstepAuthError(TopstepError):
    """Raised when TopstepX authentication is missing or rejected."""


class KeyRotationRequiredError(TopstepAuthError):
    """Raised when KEY_ROTATION_ENFORCE=true and the API key age exceeds KEY_ROTATION_DAYS."""


class ContractNotFoundError(TopstepError):
    """Raised when no exact contract matches the requested root symbol."""


class AmbiguousContractError(TopstepError):
    """Raised when multiple matching contracts cannot be uniquely resolved."""


class UpstreamTimeoutError(TopstepError):
    """Raised when an upstream HTTP operation exceeds its deadline."""


class UpstreamHTTPError(TopstepError):
    """Raised on non-success HTTP or TopstepX application responses."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class AuthBackoffError(UpstreamHTTPError):
    """Raised when TopstepX authentication recovery is temporarily in backoff."""

    def __init__(
        self,
        message_or_retry: str | float = "TopstepX authentication is in backoff",
        *,
        retry_after_sec: float | None = None,
    ) -> None:
        if isinstance(message_or_retry, (int, float)) and not isinstance(message_or_retry, bool):
            eff_retry = max(0.0, float(message_or_retry))
            msg = f"TopstepX authentication is in backoff (retry_after={eff_retry:.1f}s)"
        else:
            eff_retry = max(0.0, float(retry_after_sec)) if retry_after_sec is not None else 0.0
            msg = str(message_or_retry)
        super().__init__(msg, status_code=429)
        self.retry_after_sec = eff_retry
