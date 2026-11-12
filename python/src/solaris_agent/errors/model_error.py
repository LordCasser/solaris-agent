"""Model protocol failure classification; retry policy is decided by core/model."""

from typing import Any


class ModelError(Exception):
    def __init__(self, code: str, retryable: bool = False, retry_after_ms: int = 0,
                 *, details: dict[str, Any] | None = None):
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        # Wire-derived diagnostic of the failure this code already names; it
        # never carries the response body and never changes the code above.
        self.details = details
