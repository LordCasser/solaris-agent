"""Stable public service error with an HTTP-neutral status hint."""

from ..util.codes import status_for


class ServiceError(Exception):
    def __init__(self, code: str, status: int | None = None, details: dict | None = None):
        super().__init__(code)
        if details is not None and not isinstance(details, dict):
            raise TypeError("details must be a JSON object")
        self.code = code
        self.status = status_for(code) if status is None else status
        self.details = details
