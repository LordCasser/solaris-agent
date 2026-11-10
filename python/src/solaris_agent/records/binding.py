"""Binding record: the session's implementation-binding snapshots.

One journal key holds the whole binding history as append-only revisions: the
initial batch records the hash the session was created under, and every
accepted rebind appends the newly accepted deployment binding. `Journal`
exposes the latest revision through `records` (what a cold replay reads) and
keeps every earlier revision addressable through `versions()`, so the initial
record survives each rebind.
"""

from ..errors import ServiceError

BINDING_KEY = "binding"


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def record(available_hash, at) -> dict:
    """One binding snapshot: the accepted bound hash and what was deployed."""
    return {"boundHash": available_hash, "availableHash": available_hash,
            "boundAt": at}


def checked_binding(value) -> dict:
    """Validate one replayed binding record; deviations are corruption."""
    if not isinstance(value, dict):
        raise _corrupt()
    for field in ("boundHash", "availableHash", "boundAt"):
        if not isinstance(value.get(field), str) or not value[field]:
            raise _corrupt()
    return value
