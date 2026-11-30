"""Zero-copy schema passthrough under unified single-mode async tool scheduling (Layer 2)."""

from typing import Any


def project_scheduling_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Return the host tool JSON Schema verbatim with ZERO injected scheduling properties."""
    return schema


def split_scheduling_arguments(raw_arguments: str) -> str:
    """Preserve raw argument bytes verbatim, keeping any host-owned ``queue_id`` / ``force_serial``."""
    return raw_arguments
