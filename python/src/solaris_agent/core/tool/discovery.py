"""Deferred-tool directory: presentation, bounded search, and candidate admission.

The host's ``deferredTools`` list only changes which ordinary schemas an
answer shows. Search reads one already published registry snapshot and the
current ``read`` decisions; it does not call a target, refresh a catalog, or
sample a model. A successful receipt replaces that turn's ordered candidates
in the same commit. The next ordinary answer admits whole schemas that still
match and still fit, and says what it left out.
"""

import hashlib
import json
import re

from ...errors import ServiceError
from ...storage.journal_index import canonical_json
from ...util.json_copy import clone
from . import dispatch

# Successful search receipts stay at or under this many UTF-8 bytes.
SEARCH_RECEIPT_BYTES = 2048

# One search returns at most this many directory entries.
SEARCH_MATCH_LIMIT = 5

# One trimmed query stays within this many UTF-8 bytes.
_QUERY_BYTES = 256

#: The system directory tool. Execution is the tool batch, not `execute`:
#: the batch recognizes the frozen declaration and runs the directory read.
SEARCH_SPEC = {
    "name": "search_tools",
    "description": "Search the deferred tool directory. Accepts only "
                   "{query: string}. Returns {status, matches}; each match "
                   "is {name, description}.",
    "parameters": {
        "type": "object",
        "properties": {"query": {"type": "string"}},
        "required": ["query"],
    },
}

_TOKEN_SPLIT = re.compile(r"[^A-Za-z0-9_-]+")

# Provider-visible status of one admission. Historical receipts are not this.
DISCOVERY_NOTE_PREFIX = "Deferred tools:"

_FINGERPRINT = re.compile(r"^[0-9a-f]{64}$")

# Definitions a freeze admitted, so a later refresh cannot retarget that
# request. Recovery has no pin and uses the published registry only when the
# fingerprint still matches.
_admission_pins: dict[str, dict] = {}


def search_schema() -> dict:
    """The model-visible schema of the system directory tool."""
    return dict(SEARCH_SPEC)


def declares_system_search(tools) -> bool:
    """Whether this frozen list carries the system schema, not a namesake."""
    if not isinstance(tools, list):
        return False
    declared = next((tool for tool in tools
                     if isinstance(tool, dict)
                     and tool.get("name") == SEARCH_SPEC["name"]), None)
    return declared is not None and declared == SEARCH_SPEC


def present_deferred(specs, deferred) -> tuple:
    """Hide deferred ordinary schemas and add the directory tool when any remain.

    System schemas stay. An empty list, an empty face, or a face whose
    deferred names the selection already dropped all leave the original
    specs untouched, including a tool-less ``None``.
    """
    if not specs or not deferred:
        return specs, []
    hidden = set(deferred)
    discoverable = []
    visible = []
    for spec in specs:
        name = spec.get("name")
        if name in hidden:
            discoverable.append(name)
        else:
            visible.append(spec)
    if not discoverable:
        return specs, []
    return [*visible, search_schema()], discoverable


def definition_fingerprint(tool) -> str:
    """Identity of one ordinary definition.

    Name, description, parameters, sources and replay. A later refresh that
    changes any of these is a different tool. The hash is not a provider
    field and is not a schema.
    """
    return hashlib.sha256(canonical_json({
        "name": tool.name,
        "description": tool.description,
        "parameters": tool.parameters,
        "sources": list(tool.sources),
        "replay": tool.replay,
    }).encode("utf-8")).hexdigest()


def search_discovery(request_ref: str, content: str, registry: dict) -> dict:
    """The ordered hits of one successful receipt, fingerprinted from the
    snapshot just read."""
    if not request_ref:
        raise ServiceError("internal-error", 500)
    try:
        parsed = json.loads(content)
    except (ValueError, TypeError):
        raise ServiceError("internal-error", 500) from None
    matches = parsed.get("matches") if isinstance(parsed, dict) else None
    if not isinstance(matches, list):
        raise ServiceError("internal-error", 500)
    candidates = []
    for match in matches:
        name = match.get("name") if isinstance(match, dict) else None
        tool = registry.get(name) if isinstance(name, str) else None
        if tool is None or _is_system(tool):
            raise ServiceError("internal-error", 500)
        candidates.append({"name": tool.name,
                           "fingerprint": definition_fingerprint(tool)})
    return {"requestRef": request_ref, "candidates": candidates}


def committed_discovery(records, history, owner) -> dict:
    """The latest committed directory replacement for one turn, or none.

    A success counts only after its receipt is paired, and only when the
    request that issued it still proves the system directory schema. An empty
    hit list is a replacement. A missing or unproved commit leaves the caller
    with no search.
    """
    best_index = -1
    best_call = None
    best = None
    turn_id = owner["turnId"]
    request_id = owner["requestId"]
    for key, value in records.items():
        if (not isinstance(key, str) or not key.startswith("call:")
                or not isinstance(value, dict)
                or value.get("callRef") != key[len("call:"):]):
            continue
        if (value.get("name") != SEARCH_SPEC["name"]
                or value.get("status") != "succeeded"
                or value.get("turnId") != turn_id
                or value.get("requestId") != request_id):
            continue
        discovery = _discovery_commit(value.get("discovery"))
        if discovery is None:
            continue
        request = records.get("request:" + discovery["requestRef"])
        if (not isinstance(request, dict)
                or not declares_system_search(request.get("tools"))):
            continue
        request_owner = request.get("owner")
        if (not isinstance(request_owner, dict)
                or request_owner.get("turnId") != turn_id
                or request_owner.get("submissionId") != request_id):
            continue
        receipt = next((message for message in history
                        if isinstance(message, dict)
                        and message.get("role") == "tool"
                        and message.get("callRef") == value.get("callRef")
                        and message.get("isError") is not True
                        and type(message.get("index")) is int), None)
        if receipt is None or receipt["index"] <= best_index:
            continue
        best_index = receipt["index"]
        best_call = key
        best = discovery["candidates"]
    if best is None or best_call is None:
        return {"searched": False, "candidates": []}
    # A later answer in this turn already chose what fit. Budget omissions
    # stay out until another successful search replaces this commit.
    hits = best
    narrowed = None
    after = False
    for key, value in records.items():
        if not after:
            if key == best_call:
                after = True
            continue
        admitted = _admission_of(value, owner)
        if admitted is not None:
            narrowed = [item for item in admitted
                        if any(hit["name"] == item["name"]
                               and hit["fingerprint"] == item["fingerprint"]
                               for hit in hits)]
    return {"searched": True, "candidates": hits if narrowed is None else narrowed}


def _is_system(tool) -> bool:
    """A definition with a system role is not an ordinary directory entry."""
    return getattr(tool, "system", None) is not None


def discovery_note(admitted, budget_omitted, drifted, unreadable) -> str:
    """The one sentence a freeze shows for this admission.

    Admitted names, schemas the budget skipped, and definitions that must
    be searched again. No search writes no note; this sentence is only
    built after a committed directory receipt.
    """
    parts = ["admitted " + ("none" if not admitted else ", ".join(admitted))]
    if budget_omitted:
        parts.append("budget omitted " + ", ".join(budget_omitted))
    if drifted:
        parts.append(
            "definition changed, search again for " + ", ".join(drifted))
    if unreadable:
        parts.append("not readable, search again for " + ", ".join(unreadable))
    return DISCOVERY_NOTE_PREFIX + " " + "; ".join(parts) + "."


def _discovery_commit(value):
    """A directory commit, or None when the field is absent or not that shape.

    Replay uses the strict `parse_discovery`. This read is the lenient one
    a later answer uses to find the latest successful replacement.
    """
    if (not isinstance(value, dict)
            or not isinstance(value.get("requestRef"), str)
            or not value["requestRef"]
            or not isinstance(value.get("candidates"), list)):
        return None
    candidates = []
    for item in value["candidates"]:
        if (not isinstance(item, dict)
                or not isinstance(item.get("name"), str) or not item["name"]
                or not isinstance(item.get("fingerprint"), str)
                or _FINGERPRINT.fullmatch(item["fingerprint"]) is None):
            return None
        candidates.append({"name": item["name"],
                           "fingerprint": item["fingerprint"]})
    return {"requestRef": value["requestRef"], "candidates": candidates}


def _admission_of(value, owner):
    """The admitted set a later answer of this turn already froze.

    None when this record is not an answer that carried the status sentence.
    A sentence with a missing or damaged `admittedTools` list narrows to
    empty: the budget omissions stay out until another successful search.
    """
    if not isinstance(value, dict) or value.get("purpose") != "answer":
        return None
    request_owner = value.get("owner")
    if (not isinstance(request_owner, dict)
            or request_owner.get("turnId") != owner["turnId"]
            or request_owner.get("submissionId") != owner["requestId"]):
        return None
    messages = value.get("messages")
    if not isinstance(messages, list) or not any(
            isinstance(message, dict) and message.get("role") == "system"
            and isinstance(message.get("content"), str)
            and message["content"].startswith(DISCOVERY_NOTE_PREFIX)
            for message in messages):
        return None
    admitted_tools = value.get("admittedTools")
    if not isinstance(admitted_tools, list):
        return []
    admitted = []
    for item in admitted_tools:
        if (not isinstance(item, dict)
                or not isinstance(item.get("name"), str) or not item["name"]
                or not isinstance(item.get("fingerprint"), str)
                or _FINGERPRINT.fullmatch(item["fingerprint"]) is None):
            return []
        admitted.append({"name": item["name"],
                         "fingerprint": item["fingerprint"]})
    return admitted


def pin_admission(request_ref: str, admitted, registry: dict) -> None:
    """Remember the definitions a freeze admitted.

    Recovery has no pin and uses the published registry only when the
    fingerprint still matches.
    """
    pinned = {}
    for item in admitted or ():
        tool = registry.get(item["name"])
        if (tool is not None and not _is_system(tool)
                and definition_fingerprint(tool) == item["fingerprint"]):
            pinned[item["name"]] = tool
    if not pinned:
        _admission_pins.pop(request_ref, None)
    else:
        _admission_pins[request_ref] = pinned


def pinned_tool(request_ref, replaces, name, fingerprint):
    """The definition frozen for this answer, or the one its replacement inherited."""
    for ref in (request_ref, replaces):
        if not isinstance(ref, str):
            continue
        tool = _admission_pins.get(ref, {}).get(name)
        if tool is not None and definition_fingerprint(tool) == fingerprint:
            return tool
    return None


def deferred_dispatch_face(captured, registry, answer, request_ref) -> list:
    """Ordinary tools one frozen answer may dispatch.

    Direct tools stay on the face captured for the turn. A deferred name is
    added only when this answer admitted it and the pinned definition, or
    the published one when recovery has no pin, still has that fingerprint.
    A guessed name, a drifted definition, or another request's selection is
    left out, so the batch rejects it as an ordinary unknown tool and does
    not execute it. System search and recall stay on the batch's schema
    check; this face does not give them an `execute`.
    """
    if not isinstance(answer, dict):
        return list(captured or ())
    hidden = set(answer.get("discoverableTools") or [])
    admitted = {}
    for item in answer.get("admittedTools") or []:
        if isinstance(item, dict) and isinstance(item.get("name"), str):
            admitted[item["name"]] = item.get("fingerprint")
    captured_by_name = {tool.name: tool for tool in captured or ()}
    face = []
    seen = set()
    for spec in answer.get("tools") or []:
        if not isinstance(spec, dict):
            continue
        name = spec.get("name")
        if not isinstance(name, str) or name in seen:
            continue
        fingerprint = admitted.get(name)
        if fingerprint is not None:
            current = pinned_tool(request_ref, answer.get("replaces"), name,
                                  fingerprint)
            if current is None and isinstance(registry, dict):
                current = registry.get(name)
            if (current is None or _is_system(current)
                    or definition_fingerprint(current) != fingerprint):
                continue
            face.append(current)
            seen.add(name)
            continue
        if name in hidden:
            continue
        defined = captured_by_name.get(name)
        if defined is not None:
            face.append(defined)
            seen.add(name)
    return face


def turn_declares_system_search(records, turn_id, request_id) -> bool:
    """Whether this turn's own frozen answer declared the system directory.

    A historical namesake does not count.
    """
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
        if declares_system_search(value.get("tools")):
            return True
    return False


def admit_deferred(fixed, discoverable, searched, candidates, registry, read,
                   estimate, budget) -> dict:
    """Admit whole schemas in hit order. A schema that does not fit is skipped.

    ``estimate`` is the provider projection of the fixed request plus these
    tools and this note. The comparison is the same ``P < B`` the send uses.
    The note names who was admitted, who the budget skipped, and whose
    definition changed. No search writes no note.
    """
    if not searched:
        return {"tools": fixed, "admitted": []}
    ceiling = set(discoverable)
    drifted = []
    unreadable = []
    eligible = []
    seen = set()
    for candidate in candidates:
        if candidate["name"] in seen:
            continue
        seen.add(candidate["name"])
        tool = registry.get(candidate["name"])
        if (candidate["name"] not in ceiling or tool is None
                or _is_system(tool)
                or definition_fingerprint(tool) != candidate["fingerprint"]):
            drifted.append(candidate["name"])
            continue
        decision = read(tool)
        if decision is None:
            raise ServiceError("authorization-unavailable", 503)
        if decision is not True:
            unreadable.append(candidate["name"])
            continue
        eligible.append({
            "candidate": candidate,
            "schema": {"name": tool.name, "description": tool.description,
                       "parameters": clone(tool.parameters)},
        })
    chosen = []
    for item in eligible:
        trial = [*chosen, item]
        kept = set(id(entry) for entry in trial)
        omitted = [entry["candidate"]["name"] for entry in eligible
                   if id(entry) not in kept]
        note = discovery_note(
            [entry["candidate"]["name"] for entry in trial], omitted,
            drifted, unreadable)
        projected = estimate(
            [*fixed, *(entry["schema"] for entry in trial)], note)
        if projected < budget:
            chosen.append(item)
    omitted = [item["candidate"]["name"] for item in eligible
               if item not in chosen]
    return {
        "tools": [*fixed, *(item["schema"] for item in chosen)],
        "admitted": [item["candidate"] for item in chosen],
        "note": discovery_note(
            [item["candidate"]["name"] for item in chosen], omitted,
            drifted, unreadable),
    }


def apply_deferred_admission(record, records, history, registry, read,
                             estimate, budget) -> None:
    """Put the admission result on one not-yet-persisted answer.

    The fixed schemas stay. A request without tools or a turn owner is left
    alone.
    """
    fixed = record.get("tools")
    owner = record.get("owner")
    turn_id = owner.get("turnId") if isinstance(owner, dict) else None
    if not isinstance(fixed, list) or not isinstance(turn_id, str):
        return
    found = committed_discovery(records, history, {
        "turnId": turn_id, "requestId": owner["submissionId"]})
    admitted = admit_deferred(
        fixed, record.get("discoverableTools") or [], found["searched"],
        found["candidates"], registry, read, estimate, budget)
    record["tools"] = admitted["tools"]
    if "note" in admitted:
        record["messages"] = [*record["messages"],
                              {"role": "system", "content": admitted["note"]}]
    if admitted["admitted"]:
        record["admittedTools"] = [
            {"name": item["name"], "fingerprint": item["fingerprint"]}
            for item in admitted["admitted"]]


def discovery_status_text(messages) -> str | None:
    """The status sentence already frozen on a request, if it has one."""
    if not isinstance(messages, list):
        return None
    for message in reversed(messages):
        content = message.get("content") if isinstance(message, dict) else None
        if (isinstance(message, dict) and message.get("role") == "system"
                and isinstance(content, str)
                and content.startswith(DISCOVERY_NOTE_PREFIX)):
            return content
    return None


def saved_directory_receipt(record):
    """A running directory call whose evidence is already the receipt body.

    Recovery pairs that text and does not search again. Nothing here invents
    hits from the live catalog; a commit that never wrote ``discovery`` stays
    without candidates.
    """
    if (not isinstance(record, dict) or record.get("name") != SEARCH_SPEC["name"]
            or record.get("status") != "running"):
        return None
    evidence = record.get("evidence")
    body = evidence.get("value") if isinstance(evidence, dict) else None
    matches = body.get("matches") if isinstance(body, dict) else None
    if (not isinstance(body, dict)
            or body.get("status") not in ("matches", "no_match")
            or not isinstance(matches, list)):
        return None
    for match in matches:
        if (not isinstance(match, dict) or not isinstance(match.get("name"), str)
                or not isinstance(match.get("description"), str)):
            return None
    kept = {key: value for key, value in record.items() if key != "error"}
    return {"record": {**kept, "status": "succeeded"},
            "content": json.dumps(body, ensure_ascii=False,
                                  separators=(",", ":"), allow_nan=False)}


def parse_discovery(value, name, status) -> None:
    """A present directory replacement belongs only to a succeeded system search.

    A record older than the field keeps its original meaning. A present field
    that is not this exact shape is ``corrupt-session``.
    """
    if (name != SEARCH_SPEC["name"] or status != "succeeded"
            or not isinstance(value, dict)):
        raise ServiceError("corrupt-session", 503)
    if set(value) != {"requestRef", "candidates"}:
        raise ServiceError("corrupt-session", 503)
    request_ref = value.get("requestRef")
    candidates = value.get("candidates")
    if (not isinstance(request_ref, str) or not request_ref
            or any(char.isspace() for char in request_ref)
            or not isinstance(candidates, list)):
        raise ServiceError("corrupt-session", 503)
    for item in candidates:
        if not isinstance(item, dict) or set(item) != {"name", "fingerprint"}:
            raise ServiceError("corrupt-session", 503)
        item_name = item.get("name")
        fingerprint = item.get("fingerprint")
        if (not isinstance(item_name, str) or not item_name
                or any(char.isspace() for char in item_name)
                or not isinstance(fingerprint, str)
                or _FINGERPRINT.fullmatch(fingerprint) is None):
            raise ServiceError("corrupt-session", 503)


def directory_sources(tool) -> list:
    """The directory identity of one registered tool, plus its declared sources.

    `tool-definition:<完整注册名>` lets the host authorize each directory
    entry separately, including local tools with no other source.
    """
    sources = ["tool-definition:" + tool.name]
    for source in tool.sources:
        if source not in sources:
            sources.append(source)
    return sources


def rank_directory(query: str, entries: list) -> list:
    """Rank readable entries. Exact registered names win; equal tiers use
    the registered name's UTF-8 bytes."""
    tokens = [token for token in _TOKEN_SPLIT.split(query)
              if token and token != query]
    ranked = []
    for entry in entries:
        exact = entry["name"] == query
        phrase = query in entry["name"] or query in entry["description"]
        token_hits = sum(1 for token in tokens
                         if token in entry["name"]
                         or token in entry["description"])
        if exact:
            tier = 0
        elif phrase:
            tier = 1
        elif token_hits > 0:
            tier = 2
        else:
            continue
        ranked.append((tier, -token_hits if tier == 2 else 0,
                       entry["name"].encode("utf-8"), entry))
    ranked.sort(key=lambda item: item[:3])
    return [item[3] for item in ranked]


def directory_receipt(entries: list) -> tuple:
    """The complete receipt JSON, shortened only in descriptions until it fits.

    Returns `(content, delivered)`: the model text and the entries whose
    identity and sources the receipt actually delivered. The caller keeps
    those sources for later re-reads of the receipt.
    """
    if not entries:
        content = _dump({"status": "no_match", "matches": []})
        return content, []
    delivered = [dict(entry) for entry in entries[:SEARCH_MATCH_LIMIT]]
    matches = [{"name": entry["name"], "description": entry["description"]}
               for entry in delivered]

    def encode() -> str:
        return _dump({"status": "matches", "matches": matches})

    for index in reversed(range(len(matches))):
        item = matches[index]
        low, high = 0, len(item["description"])
        while low < high:
            mid = (low + high + 1) // 2
            previous = item["description"]
            item["description"] = previous[:mid]
            try:
                fits = len(encode().encode("utf-8")) <= SEARCH_RECEIPT_BYTES
            except UnicodeEncodeError:
                # A prefix that cannot be encoded never fits; the search
                # clips the unencodable code point away like any overrun.
                fits = False
            item["description"] = previous
            if fits:
                low = mid
            else:
                high = mid - 1
        item["description"] = item["description"][:low]
        delivered[index]["description"] = item["description"]
    content = encode()
    if len(content.encode("utf-8")) > SEARCH_RECEIPT_BYTES:
        raise ServiceError("internal-error", 500)
    return content, delivered


def parse_query(value):
    """`{query}` only, trimmed, 1–256 UTF-8 bytes. Anything else is
    `invalid-arguments`."""
    if (not isinstance(value, dict) or set(value) != {"query"}
            or not isinstance(value.get("query"), str)):
        _reject()
    query = value["query"].strip()
    size = len(query.encode("utf-8"))
    if size < 1 or size > _QUERY_BYTES:
        _reject()
    return {"query": query}


def search_call(carrier, prepared, face, answer, registry=None) -> tuple:
    """One published snapshot of the frozen ceiling; `(content, sources)`.

    The ceiling is the frozen answer's private discoverable list, so item
    denial drops that entry while an unknown decision fails the whole search:
    a denied entry never becomes a miss, and a blocked search delivers
    nothing. The operation `read` already passed before this runs; it is
    asked again with the built receipt, and every delivered entry is
    re-checked before its sources leave this call. A denial or an unknown
    answer while the receipt is being committed fails the whole search; it
    does not drop that entry and save a smaller hit.
    """
    if not isinstance(answer, dict) or not declares_system_search(
            answer.get("tools")):
        raise ServiceError("internal-error", 500)
    published = (registry if isinstance(registry, dict)
                 else {tool.name: tool for tool in face})
    catalog = []
    for name in answer.get("discoverableTools") or []:
        tool = published.get(name)
        if tool is None:
            continue
        catalog.append({"name": tool.name, "description": tool.description,
                        "sources": directory_sources(tool)})
    visible = [entry for entry in catalog if _read_entry(carrier, entry)]
    ranked = rank_directory(prepared["query"], visible)
    content, delivered = directory_receipt(ranked)
    dispatch.authorize(carrier, "read",
                       {"name": SEARCH_SPEC["name"], "arguments": prepared}, [])
    sources = []
    for entry in delivered:
        if _read_entry(carrier, entry) is False:
            raise ServiceError("forbidden", 403)
        for source in entry["sources"]:
            if source not in sources:
                sources.append(source)
    return content, sources


def _read_entry(carrier, entry) -> bool:
    """The host's current `read` of one directory entry: denial drops it.

    An unavailable decision propagates as `authorization-unavailable` — it
    is never read as an empty directory.
    """
    try:
        dispatch.authorize(carrier, "read",
                           {"name": entry["name"],
                            "arguments": {"name": entry["name"]}},
                           entry["sources"])
    except ServiceError as error:
        if error.code == "forbidden":
            return False
        raise
    return True


def _dump(value) -> str:
    """The receipt encoding. Compact JSON matches the byte ceiling."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def _reject() -> None:
    """The query constraint, without the rejected value."""
    raise ServiceError("invalid-arguments", details={
        "constraint": "arguments", "field": "$.query",
        "expected": "string"}) from None
