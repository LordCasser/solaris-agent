"""UUID helper for opaque record references."""

from uuid import uuid4


def new_ref() -> str:
    """Return a fresh lowercase UUID string for a record reference."""
    return str(uuid4())
