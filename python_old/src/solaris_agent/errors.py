class ServiceError(Exception):
    def __init__(self, code: str, status: int = 400, details: dict | None = None):
        super().__init__(code)
        if details is not None and not isinstance(details, dict):
            raise TypeError("details must be a JSON object")
        self.code = code
        self.status = status
        self.details = details


class ModelError(Exception):
    def __init__(self, code: str, retryable: bool = False, retry_after_ms: int = 0):
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
