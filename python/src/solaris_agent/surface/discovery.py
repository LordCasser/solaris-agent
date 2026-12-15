"""Ranking, selection, and initial disclosure of on-demand capabilities."""

from collections import Counter
from collections.abc import Iterable, Sequence
from typing import Any

from ..definitions.tool import DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND, ToolDefinition
from ..errors import ServiceError
from ..util.json_copy import utf8_codepoint_prefix

DEFAULT_SEARCH_TOOLS_LIMIT = 10
MAX_SEARCH_TOOLS_LIMIT = 20
_TOOL_CATALOG_BYTES = 6144
_TOOL_SUMMARY_BYTES = 256
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
_TOOL_SEARCH_GUIDANCE = (
    "Use search_tools({ query, group?, limit? }) to discover deferred tools, "
    "or search_tools({ names }) to admit exact canonical names. "
    "Only exact names auto-admit; call active tools directly."
)


def _xml_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
    )


def _single_line_summary(text: str) -> str:
    single = text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")
    return utf8_codepoint_prefix(single, _TOOL_SUMMARY_BYTES)


def _format_bounded_groups_line(entries: Sequence[str], max_bytes: int) -> str:
    prefix = "Groups: "
    full = f"{prefix}{', '.join(entries)}"
    if len(full.encode("utf-8")) <= max_bytes:
        return full
    chosen: list[str] = []
    for idx, entry in enumerate(entries):
        remaining = len(entries) - (idx + 1)
        body = entry if not chosen else f"{', '.join(chosen)}, {entry}"
        suffix = f", ... and {remaining} more" if remaining > 0 else ""
        candidate = f"{prefix}{body}{suffix}"
        if len(candidate.encode("utf-8")) <= max_bytes:
            chosen.append(entry)
        else:
            break
    if not chosen:
        return f"{prefix}... and {len(entries)} more"
    omitted = len(entries) - len(chosen)
    if omitted == 0:
        return f"{prefix}{', '.join(chosen)}"
    return f"{prefix}{', '.join(chosen)}, ... and {omitted} more"


def rank_discovery(query: str, entries: Iterable[tuple[str, str, str]]) -> list[str]:
    """Rank eligible (canonical ID, short name, metadata) entries before pagination."""
    if query == "*":
        return sorted(item_id for item_id, _, _ in entries)

    folded_query = query.translate(_ASCII_LOWER)
    terms = set(folded_query.split())
    ranked = []
    for item_id, name, metadata in entries:
        canonical = item_id.translate(_ASCII_LOWER)
        short = name.translate(_ASCII_LOWER)
        metadata = metadata.translate(_ASCII_LOWER)
        name_hits = sum(term in canonical or term in short for term in terms)
        metadata_hits = sum(term in metadata for term in terms)
        if name_hits or metadata_hits:
            ranked.append((
                -(canonical == folded_query),
                -(short == folded_query),
                -(canonical.startswith(folded_query) or short.startswith(folded_query)),
                -name_hits,
                -metadata_hits,
                item_id,
            ))
    return [item[-1] for item in sorted(ranked)]


def _short_tool_name(name: str) -> str:
    prefix, _, namespaced = name.partition("__")
    if prefix == "mcp":
        server, _, short = namespaced.partition("__")
        if server and short:
            return short
    return name


def _tool_group(tool: ToolDefinition) -> str:
    return tool.group or DEFAULT_TOOL_GROUP


def search_deferred_tools(pool: Sequence[ToolDefinition], arguments: Any) -> dict[str, Any]:
    """Search eligible tools or select a validated batch of exact canonical names."""
    if not isinstance(arguments, dict):
        raise ServiceError("invalid-arguments", 400, {"field": "query"})

    if "names" in arguments:
        unexpected = sorted(k for k in arguments if k != "names")
        if unexpected:
            raise ServiceError(
                "invalid-arguments",
                400,
                {"field": "names", "reason": "mutually-exclusive", "unexpectedKeys": unexpected},
            )
        names = arguments["names"]
        if (
            not isinstance(names, list)
            or not 1 <= len(names) <= MAX_SEARCH_TOOLS_LIMIT
            or any(not isinstance(name, str) or not name.strip() for name in names)
        ):
            raise ServiceError("invalid-arguments", 400, {"field": "names"})
        tools = {tool.name: tool for tool in pool}
        page = list(dict.fromkeys(names))
        for name in page:
            if name not in tools:
                raise ServiceError("invalid-arguments", 400, {"field": "names", "name": name})
        admitted = page
        total = len(page)
    else:
        unexpected = sorted(k for k in arguments if k not in ("query", "group", "limit"))
        if unexpected:
            raise ServiceError(
                "invalid-arguments",
                400,
                {"reason": "unexpected-keys", "unexpectedKeys": unexpected},
            )
        query = arguments.get("query")
        group = arguments.get("group")
        limit = arguments.get("limit", DEFAULT_SEARCH_TOOLS_LIMIT)
        if not isinstance(query, str) or not query.strip():
            raise ServiceError("invalid-arguments", 400, {"field": "query"})
        if "group" in arguments and (not isinstance(group, str) or not group.strip()):
            raise ServiceError("invalid-arguments", 400, {"field": "group"})
        if type(limit) is not int or not 1 <= limit <= MAX_SEARCH_TOOLS_LIMIT:
            raise ServiceError("invalid-arguments", 400, {"field": "limit"})

        query = query.strip()
        tools = {tool.name: tool for tool in pool if group is None or _tool_group(tool) == group}
        short_names = {name: _short_tool_name(name) for name in tools}
        ranked = rank_discovery(query, (
            (name, short_names[name], f"{tool.description} {_tool_group(tool)} {tool.kind or DEFAULT_TOOL_KIND}")
            for name, tool in tools.items()
        ))
        if query in tools:
            admitted = [query]
        else:
            exact_short = [name for name, short in short_names.items() if query == short]
            admitted = exact_short if len(exact_short) == 1 else []
        if admitted:
            ranked.remove(admitted[0])
            ranked.insert(0, admitted[0])
        page = ranked[:limit]
        total = len(ranked)

    return {
        "tools": [
            {
                "name": name,
                "group": _tool_group(tools[name]),
                "kind": tools[name].kind or DEFAULT_TOOL_KIND,
                "description": utf8_codepoint_prefix(tools[name].description, _TOOL_SUMMARY_BYTES),
            }
            for name in page
        ],
        "admitted": admitted,
        "totalMatched": total,
    }


def render_deferred_tool_catalog(pool: Sequence[ToolDefinition], discovery: str) -> str | None:
    """Project a bounded auto catalog or stable always-mode guidance."""
    closing = f"{_TOOL_SEARCH_GUIDANCE}\n</deferred_tools>"
    if discovery == "always":
        return f"<deferred_tools>\n{closing}"
    if not pool:
        return None

    total = len(pool)
    inline = [f'<deferred_tools mode="inline" total="{total}">\n']
    inline_bytes = len(inline[0].encode("utf-8")) + len(closing.encode("utf-8"))
    for tool in sorted(pool, key=lambda tool: (_tool_group(tool), tool.name)):
        group = _xml_escape(_tool_group(tool))
        name = _xml_escape(tool.name)
        description = _xml_escape(_single_line_summary(tool.description))
        entry = f"- [{group}] {name}: {description}\n"
        inline_bytes += len(entry.encode("utf-8"))
        if inline_bytes > _TOOL_CATALOG_BYTES:
            break
        inline.append(entry)
    else:
        return "".join([*inline, closing])

    opening = f'<deferred_tools mode="search" total="{total}">\n'
    group_counts = Counter(_tool_group(tool) for tool in pool)
    entries = [f"{_xml_escape(group)} ({group_counts[group]})" for group in sorted(group_counts)]
    available = max(0, _TOOL_CATALOG_BYTES - len(f"{opening}\n{closing}".encode("utf-8")))
    groups_line = _format_bounded_groups_line(entries, available)
    return f"{opening}{groups_line}\n{closing}"
