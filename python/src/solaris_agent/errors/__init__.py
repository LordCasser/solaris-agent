"""Error contract of the package: public ServiceError and protocol ModelError."""

from .model_error import ModelError
from .service_error import ServiceError

__all__ = ["ModelError", "ServiceError"]
