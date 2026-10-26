class ServiceError(Exception):
    def __init__(self, code: str, status: int = 400):
        super().__init__(code)
        self.code = code
        self.status = status


class ModelError(Exception):
    def __init__(self, code: str, retryable: bool = False, retry_after_ms: int = 0):
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
