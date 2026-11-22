"""System skill search and exact load. Identity is the frozen schema, not the name.

Both tools read the session snapshot. They do not scan the deployment
directory, follow links, or return a body for an id this request did not
freeze as loadable. The batch recognizes a deep-equal frozen declaration and
runs the read itself; `execute` is never the host, so a historical business
tool of the same name stays ordinary. Explicit recovery reuses the same
identity: only an already committed exact receipt pairs once, and a loss
without one stays result-unknown.
"""

import json
import math

from ...errors import ServiceError

#: Successful search and load receipts stay at or under this many UTF-8
#: bytes, JSON wrapper and escaping included.
RECEIPT_BYTES = 8192

# One search returns at most this many whole catalog entries.
SEARCH_MATCH_LIMIT = 5

# One trimmed query stays within this many UTF-8 bytes.
QUERY_BYTES = 256

#: Fixed hint for a catalog that does not fit in one listing. It never
#: carries a restricted entry, an id, or a statistic.
SEARCH_HINT = "可搜索本会话的参考手册，按返回的完整 ID 加载"

#: The system search tool. The batch runs it against the frozen disclosure.
SEARCH_SKILLS_SPEC = {
    "name": "search_skills",
    "description": "Search the session skill catalog. Accepts only "
                   "{query: string}. Returns {items: [{id, description, "
                   "whenToUse}]}.",
    "parameters": {
        "type": "object",
        "properties": {"query": {"type": "string"}},
        "required": ["query"],
        "additionalProperties": False,
    },
}

#: The system load tool. A successful receipt is the whole snapshot body.
LOAD_SKILL_SPEC = {
    "name": "load_skill",
    "description": "Load one skill by its exact id. Accepts only "
                   "{id: string}. Returns {id, body}.",
    "parameters": {
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "required": ["id"],
        "additionalProperties": False,
    },
}


def declares_skill_search(tools) -> bool:
    """Whether this frozen list carries the system search schema."""
    return _declares(tools, SEARCH_SKILLS_SPEC)


def declares_skill_load(tools) -> bool:
    """Whether this frozen list carries the system load schema."""
    return _declares(tools, LOAD_SKILL_SPEC)


def _declares(tools, spec) -> bool:
    if not isinstance(tools, list):
        return False
    declared = next((tool for tool in tools
                     if isinstance(tool, dict)
                     and tool.get("name") == spec["name"]), None)
    return declared is not None and declared == spec


def parse_query(value):
    """`{query}` only, trimmed, 1–256 UTF-8 bytes. Anything else is
    `invalid-arguments`. The constraint is the directory search's own: the
    only parameter name differs."""
    if (not isinstance(value, dict) or set(value) != {"query"}
            or not isinstance(value.get("query"), str)):
        _reject("$.query")
    query = value["query"].strip()
    size = len(query.encode("utf-8"))
    if size < 1 or size > QUERY_BYTES:
        _reject("$.query")
    return {"query": query}


def parse_load(value):
    """`{id}` only. Membership is the request's frozen loadable set, not
    this shape."""
    if (not isinstance(value, dict) or set(value) != {"id"}
            or not isinstance(value.get("id"), str) or not value["id"]):
        _reject("$.id")
    return {"id": value["id"]}


def _dump(value) -> str:
    """The receipt encoding. Compact JSON matches the byte ceiling."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def skill_search(disclosure, prepared, read) -> dict:
    """Search the frozen metadata. Denied entries drop out; an unknown read
    fails the call.

    Exact ids come first. Other literal matches keep host order. At most
    five whole items are returned, and only a prefix that fits the receipt
    byte cap and the catalog token budget. Before anything leaves, every
    delivered entry is re-checked: a denial fails the search instead of
    shrinking it.
    """
    if (not isinstance(prepared, dict)
            or not isinstance(prepared.get("query"), str)):
        raise ServiceError("internal-error", 500)
    visible = []
    for entry in disclosure["entries"]:
        decision = read(entry["id"])
        if decision is None:
            raise ServiceError("authorization-unavailable", 503)
        if decision is True:
            visible.append(entry)
    ranked = rank(prepared["query"], visible)[:SEARCH_MATCH_LIMIT]
    kept = []
    for item in ranked:
        candidate = [*kept, item]
        if not receipt_fits(_dump({"items": candidate}),
                            disclosure["catalogBudgetTokens"]):
            if not kept:
                raise ServiceError("skill-catalog-budget")
            break
        kept.append(item)
    for item in kept:
        decision = read(item["id"])
        if decision is not True:
            if decision is False:
                raise ServiceError("forbidden", 403)
            raise ServiceError("authorization-unavailable", 503)
    return {"content": _dump({"items": kept}),
            "sources": ["skill:" + item["id"] for item in kept],
            "hits": [{"id": item["id"], "description": item["description"],
                      "whenToUse": item["whenToUse"]} for item in kept]}


def skill_load(disclosure, prepared, body_of, read) -> dict:
    """Load one frozen id from the session snapshot. Out of range reveals
    nothing.

    The complete JSON receipt must fit the model tool-text cap. One byte
    over is `skill-too-large` and carries the source without a body.
    """
    if not isinstance(prepared, dict) or not isinstance(prepared.get("id"), str):
        raise ServiceError("internal-error", 500)
    skill_id = prepared["id"]
    if skill_id not in disclosure["loadable"]:
        raise ServiceError("invalid-arguments")
    decision = read(skill_id)
    if decision is None:
        raise ServiceError("authorization-unavailable", 503)
    if decision is not True:
        raise ServiceError("forbidden", 403)
    body = body_of(skill_id)
    if not isinstance(body, str):
        raise ServiceError("corrupt-session", 503)
    content = _dump({"id": skill_id, "body": body})
    if len(content.encode("utf-8")) > RECEIPT_BYTES:
        raise ServiceError("skill-too-large")
    return {"content": content, "sources": ["skill:" + skill_id]}


def parse_skill_hits(value, name, status) -> None:
    """A present skill-search hit list belongs only to a succeeded system
    search. A record older than the field keeps its original meaning; a
    present field that is not this exact shape is session damage."""
    if (name != SEARCH_SKILLS_SPEC["name"] or status != "succeeded"
            or not isinstance(value, list)):
        raise ServiceError("corrupt-session", 503)
    for item in value:
        if (not isinstance(item, dict)
                or set(item) != {"id", "description", "whenToUse"}
                or not isinstance(item.get("id"), str) or not item["id"]
                or not isinstance(item.get("description"), str)
                or not isinstance(item.get("whenToUse"), str)):
            raise ServiceError("corrupt-session", 503)


def turn_declares_system_skill(records, turn_id, request_id, name) -> bool:
    """Whether this input's frozen answer declared the system skill tool,
    not a historical namesake.

    The trusted facts are the frozen ``skillDisclosure`` and the exact
    schema. A matching name, a similar schema, or model arguments are not
    an identity.
    """
    if name == SEARCH_SKILLS_SPEC["name"]:
        kind = "search"
    elif name == LOAD_SKILL_SPEC["name"]:
        kind = "load"
    else:
        return False
    if not isinstance(turn_id, str) or not isinstance(request_id, str):
        return False
    for key, value in records.items():
        if (not isinstance(key, str) or not key.startswith("request:")
                or not isinstance(value, dict)):
            continue
        owner = value.get("owner")
        if (not isinstance(owner, dict) or owner.get("turnId") != turn_id
                or owner.get("submissionId") != request_id):
            continue
        disclosure = value.get("skillDisclosure")
        if not isinstance(disclosure, dict):
            continue
        tools = value.get("tools")
        if kind == "search":
            if (disclosure.get("mode") == "search"
                    and declares_skill_search(tools)):
                return True
            continue
        loadable = disclosure.get("loadable")
        if declares_skill_load(tools) and (
                disclosure.get("mode") == "list"
                or (isinstance(loadable, list) and bool(loadable))):
            return True
    return False


def saved_skill_receipt(record):
    """A running system skill call whose evidence is already the receipt
    body, or None.

    Recovery pairs that text once and does not search or load again. The
    evidence has to be the exact receipt: search ``{items}`` or load
    ``{id, body}``. Anything else, including a business tool of the same
    name, stays unpaired.
    """
    if not isinstance(record, dict) or record.get("status") != "running":
        return None
    evidence = record.get("evidence")
    body = evidence.get("value") if isinstance(evidence, dict) else None
    if not isinstance(body, dict):
        return None
    name = record.get("name")
    if name == SEARCH_SKILLS_SPEC["name"]:
        hits = search_receipt_items(body)
        if hits is None:
            return None
        kept = {key: value for key, value in record.items() if key != "error"}
        sources = list(dict.fromkeys("skill:" + item["id"] for item in hits))
        return {"record": {**kept, "status": "succeeded", "sources": sources,
                           "skillHits": hits},
                "content": _dump(body)}
    if name != LOAD_SKILL_SPEC["name"] or not load_receipt_shape(body):
        return None
    kept = {key: value for key, value in record.items() if key != "error"}
    return {"record": {**kept, "status": "succeeded",
                       "sources": ["skill:" + body["id"]]},
            "content": _dump(body)}


def search_receipt_items(body):
    """Exact search receipt items, or None when the committed value is not
    that receipt."""
    if set(body) != {"items"} or not isinstance(body["items"], list):
        return None
    hits = []
    for item in body["items"]:
        if (not isinstance(item, dict)
                or set(item) != {"id", "description", "whenToUse"}
                or not isinstance(item.get("id"), str) or not item["id"]
                or not isinstance(item.get("description"), str)
                or not isinstance(item.get("whenToUse"), str)):
            return None
        hits.append({"id": item["id"], "description": item["description"],
                     "whenToUse": item["whenToUse"]})
    return hits


def load_receipt_shape(body) -> bool:
    """Exact load receipt. A preview, a path, or an extra field is not
    committed evidence."""
    return (set(body) == {"id", "body"} and isinstance(body.get("id"), str)
            and bool(body["id"]) and isinstance(body.get("body"), str))


def rank(query: str, entries: list) -> list:
    """Exact id first; the other literal matches keep host order."""
    exact = [entry for entry in entries if entry["id"] == query]
    rest = [entry for entry in entries
            if entry["id"] != query
            and (query in entry["id"] or query in entry["description"]
                 or query in entry["whenToUse"])]
    return [*exact, *rest]


def receipt_fits(content: str, budget: int) -> bool:
    """The receipt's own JSON must fit the byte cap and the catalog token
    budget, measured with the same bytes-per-token estimate the provider
    input uses."""
    size = len(content.encode("utf-8"))
    return size <= RECEIPT_BYTES and math.ceil(size / 3) <= budget


def _reject(field) -> None:
    """The argument constraint, without the rejected value."""
    raise ServiceError("invalid-arguments", details={
        "constraint": "arguments", "field": field,
        "expected": "string"}) from None
