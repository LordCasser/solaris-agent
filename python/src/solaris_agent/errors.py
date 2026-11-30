"""Structured public service and model protocol exception contracts."""

from typing import Any

from .util.codes import status_for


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
    ) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.details = details


__all__ = ["ModelError", "ServiceError"]
