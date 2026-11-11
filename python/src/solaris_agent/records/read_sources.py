"""Interpret original tool read sources from one fixed record snapshot."""

import re

from ..errors import ServiceError

_TOOL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


def tool_sources(records: dict, name: str) -> list[str] | None:
    """Validate the complete source map and copy one declared tool's sources.

    Missing declarations return None; declared empty sources return []. A
    missing field cannot prove original authorization, while malformed
    session records or maps are corruption. No current registry is consulted.
    """
    session = records.get("session") if isinstance(records, dict) else None
    if not isinstance(session, dict):
        raise ServiceError("corrupt-session", 503)
    if "toolSources" not in session:
        raise ServiceError("authorization-unavailable", 503)
    sources = session["toolSources"]
    if not isinstance(sources, dict):
        raise ServiceError("corrupt-session", 503)
    for tool_name, values in sources.items():
        if (not isinstance(tool_name, str)
                or _TOOL_NAME.fullmatch(tool_name) is None
                or not isinstance(values, list)
                or any(not isinstance(value, str) or not value
                       for value in values)
                or len(set(values)) != len(values)):
            raise ServiceError("corrupt-session", 503)
    return list(sources[name]) if name in sources else None


def call_sources(call) -> list[str] | None:
    """Validate and copy the optional sources saved on one call record.

    A missing field is a record written before dispatch saved the sources in
    effect; the caller falls back to the tool declaration. A present field is
    the exact frozen set: non-empty unique strings, and anything else is
    corruption rather than a silently narrowed material closure.
    """
    if not isinstance(call, dict):
        raise ServiceError("corrupt-session", 503)
    if "sources" not in call:
        return None
    sources = call["sources"]
    if (not isinstance(sources, list)
            or any(not isinstance(value, str) or not value for value in sources)
            or len(set(sources)) != len(sources)):
        raise ServiceError("corrupt-session", 503)
    return list(sources)
