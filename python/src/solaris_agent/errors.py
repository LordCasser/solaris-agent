"""Structured public service and model protocol exception contracts."""

from dataclasses import dataclass
from typing import Any

from .util.codes import status_for
from .util.json_copy import freeze_readonly_value


@dataclass(frozen=True, slots=True)
class UpstreamRawError:
    """Bounded, read-only passthrough snapshot of raw upstream HTTP/SSE/transport failure data."""

    http_status: int | None = None
    content_type: str | None = None
    retry_after: str | None = None
    request_id: str | None = None
    body: str | None = None
    truncated: bool = False
    json: Any = None
    cause: str | None = None

    def __post_init__(self) -> None:
        if self.json is not None:
            object.__setattr__(self, "json", freeze_readonly_value(self.json))


class ServiceError(Exception):
    """Stable public service error carrying an HTTP-neutral status hint and optional details."""

    def __init__(self, code: str, status: int | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(code)
        if details is not None and not isinstance(details, dict):
            raise TypeError("details must be a JSON object")
        self.code = code
        self.status = status_for(code) if status is None else status
        self.details = details


class ModelError(Exception):
    """Model protocol failure classification; attempt streaming lives in llm/attempt and retry policy in runtime/execution."""

    def __init__(
        self,
        code: str,
        retryable: bool = False,
        retry_after_ms: int = 0,
        *,
        details: dict[str, Any] | None = None,
        raw: UpstreamRawError | None = None,
    ) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.details = details
        self.raw = raw


__all__ = ["ModelError", "ServiceError", "UpstreamRawError"]
