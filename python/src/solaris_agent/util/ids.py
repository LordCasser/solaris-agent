"""UUID helpers: opaque record references and session-id shape."""

import re
from uuid import uuid4

_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def new_ref() -> str:
    """Return a fresh lowercase UUID string for a record reference."""
    return str(uuid4())


def is_uuid(value) -> bool:
    """Return True when value is a lowercase UUID string."""
    return isinstance(value, str) and _UUID.fullmatch(value) is not None
