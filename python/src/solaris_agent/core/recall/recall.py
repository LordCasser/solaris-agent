"""Deterministic compacted-history recall: arguments, refs, paging and search.

The session supplies one already selected adopted range. This module does
not read the journal, authorize, or sample. Offsets are UTF-8 byte offsets
into the original public body; JSON escaping does not move them.
"""

import hashlib
import json
import math
import unicodedata

from ...errors import ServiceError
from ...util.json_copy import clone
from ..context.messages import is_interrupt_note
from ..conversation import message_key
from ..model.request import parse_recall_link
from ..tool.read_artifact import SPEC as ARTIFACT_SPEC

# Successful recall receipts stay at or under this many UTF-8 bytes.
RECALL_RECEIPT_BYTES = 4096

# One query page inspects at most this many closed exchanges.
RECALL_PAGE_UNITS = 128

# One query page returns at most this many excerpts.
RECALL_EVIDENCE_LIMIT = 4

# Fixed usage note copied onto a newly adopted replacement block.
RECALL_HINT = "查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。"

_REF_VERSION = "recall-ref-v1"
_CURSOR_VERSION = "recall-cursor-v1"
_NOT_FOUND_HINT = "按问题检索已压缩历史"
_QUERY_KEYS = {"query", "cursor"}
_READ_KEYS = {"ref", "offset", "limit"}
_SAFE_INTEGER = 2**53 - 1

RECALL_SPEC = {
    "name": "recall",
    "description": "查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。"
                   "参数只接受 {query,cursor?} 或 {ref,offset?,limit?}。"
                   "查询返回证据坐标；精读返回该坐标的一页原文。",
    "parameters": {
        "type": "object",
        "properties": {
            "query": {"type": "string"},
            "cursor": {"type": "string"},
            "ref": {"type": "string"},
            "offset": {"type": "integer"},
            "limit": {"type": "integer"},
        },
    },
}


def _invalid():
    return ServiceError("invalid-arguments")


def _not_found():
    return ServiceError("recall-not-found", 404, {"hint": _NOT_FOUND_HINT})


def _dump(value) -> str:
    """The receipt encoding. Compact JSON matches the byte ceiling."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def _bytes(text: str) -> int:
    return len(text.encode("utf-8"))


def _utf16_len(text: str) -> int:
    """JavaScript string length: UTF-16 code units, not Unicode scalars."""
    return len(text.encode("utf-16-le")) // 2


def declares_system_recall(tools, schema=None) -> bool:
    """Whether this frozen list carries the system schema, not a namesake."""
    schema = RECALL_SPEC if schema is None else schema
    if not isinstance(tools, list):
        return False
    declared = next((tool for tool in tools
                     if isinstance(tool, dict) and tool.get("name") == schema["name"]),
                    None)
    return declared is not None and declared == schema


def with_recall_tools(tools, recall=None, artifact=None) -> list:
    """Append system recall and read_artifact when those names are absent.

    An existing name is kept verbatim, so a historical business tool that
    used the same name stays that tool.
    """
    recall = RECALL_SPEC if recall is None else recall
    artifact = ARTIFACT_SPEC if artifact is None else artifact
    copied = [] if not tools else [clone(item) for item in tools]
    have = {item.get("name") for item in copied if isinstance(item, dict)}
    for tool in (recall, artifact):
        if tool.get("name") not in have:
            copied.append(clone(tool))
            have.add(tool.get("name"))
    return copied


def adopted_answer_tools(tools, adopted: bool):
    """Conversation answers whose history already adopted a block carry recall.

    A request that has not adopted anything keeps its original tool list,
    including an empty one. Generation, summary and ask never call this.
    """
    if not adopted:
        return tools
    return with_recall_tools(tools, RECALL_SPEC)


def hint_replacement(messages, note: str) -> list:
    """Append the fixed hint to the one summary block, without rewriting others."""
    found = False
    hinted = []
    for message in messages:
        content = message.get("content") if isinstance(message, dict) else None
        if not found and isinstance(content, str) and content.startswith(note):
            hinted.append({**message, "content": content + "\n\n" + RECALL_HINT})
            found = True
        else:
            hinted.append(message)
    if not found:
        raise ServiceError("corrupt-session", 503)
    return hinted


def _integer(value, *, minimum, maximum) -> bool:
    return (type(value) is int and not isinstance(value, bool)
            and minimum <= value <= maximum)


def recall_arguments(value) -> dict:
    """Accept only the two exclusive object shapes."""
    if not isinstance(value, dict):
        raise _invalid()
    keys = set(value)
    if not keys:
        raise _invalid()
    query_shape = keys <= _QUERY_KEYS and "query" in keys
    read_shape = keys <= _READ_KEYS and "ref" in keys
    if query_shape == read_shape:
        raise _invalid()
    if query_shape:
        if not isinstance(value.get("query"), str):
            raise _invalid()
        query = value["query"].strip()
        if not 1 <= len(query) <= 256:
            raise _invalid()
        cursor = value.get("cursor")
        if "cursor" in value:
            if not isinstance(cursor, str) or not 1 <= _bytes(cursor) <= 512:
                raise _invalid()
            return {"kind": "query", "query": query, "cursor": cursor}
        return {"kind": "query", "query": query}
    ref = value.get("ref")
    if not isinstance(ref, str) or not 1 <= _bytes(ref) <= 512:
        raise _invalid()
    offset = 0 if "offset" not in value else value.get("offset")
    limit = 2048 if "limit" not in value else value.get("limit")
    if not _integer(offset, minimum=0, maximum=_SAFE_INTEGER):
        raise _invalid()
    if not _integer(limit, minimum=1, maximum=RECALL_RECEIPT_BYTES):
        raise _invalid()
    return {"kind": "read", "ref": ref, "offset": offset, "limit": limit}


def recall_ref(instance: str, branch: str, conversation: str, adoption: str,
               message_id: str) -> str:
    """Domain-separated digest of one message. The digest does not authorize."""
    material = "\0".join(
        (_REF_VERSION, instance, branch, conversation, adoption, message_id))
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:20]


def is_system_recall_call(message, call, records) -> bool:
    """Whether one assistant call is the system recall tool that produced it.

    A historical business tool that reused the name does not equal the frozen
    system schema, and a call whose producing request cannot be read is left
    in place. Neither is treated as system recall.
    """
    if records is None or not isinstance(call, dict):
        return False
    if call.get("name") != RECALL_SPEC["name"]:
        return False
    response_ref = message.get("responseRef") if isinstance(message, dict) else None
    if not isinstance(response_ref, str) or not response_ref:
        return False
    request = records.get("request:" + response_ref)
    tools = request.get("tools") if isinstance(request, dict) else None
    if not isinstance(tools, list):
        return False
    return declares_system_recall(tools, RECALL_SPEC)


def _check_pairing(messages) -> None:
    """Every assistant call in this list has exactly one later receipt."""
    open_refs = set()
    for message in messages:
        if not isinstance(message, dict):
            raise ServiceError("corrupt-session", 503)
        role = message.get("role")
        if role == "assistant":
            calls = message.get("toolCalls", [])
            if not isinstance(calls, list):
                raise ServiceError("corrupt-session", 503)
            for call in calls:
                ref = call.get("callRef") if isinstance(call, dict) else None
                if not isinstance(ref, str) or not ref:
                    raise ServiceError("corrupt-session", 503)
                open_refs.add(ref)
        elif role == "tool":
            ref = message.get("callRef")
            if not isinstance(ref, str) or ref not in open_refs:
                raise ServiceError("corrupt-session", 503)
            open_refs.remove(ref)
    if open_refs:
        raise ServiceError("corrupt-session", 503)


def omit_system_recall(messages, records) -> list:
    """Drop verified system recall calls and their receipts from one exchange.

    Ordinary calls in the same assistant decision stay, in order, with their
    receipts. An assistant decision that declared only system recall and has
    no independent text is removed entirely. Pairing is checked on the
    original call refs both before and after the deletion. The caller keeps
    the physical span; this does not move ``from`` or ``to``.
    """
    _check_pairing(messages)
    dropped = set()
    kept = []
    for message in messages:
        calls = message.get("toolCalls")
        if (message.get("role") == "assistant" and isinstance(calls, list)
                and calls):
            system = [call for call in calls
                      if is_system_recall_call(message, call, records)]
            if not system:
                kept.append(message)
                continue
            for call in system:
                dropped.add(call["callRef"])
            copy = clone(message)
            rest = [call for call in copy.get("toolCalls") or ()
                    if call.get("callRef") not in dropped]
            content = copy.get("content") or ""
            if not rest and content == "":
                continue
            if rest:
                copy["toolCalls"] = rest
            else:
                copy.pop("toolCalls", None)
            kept.append(copy)
            continue
        if message.get("role") == "tool" and message.get("callRef") in dropped:
            continue
        kept.append(message)
    _check_pairing(kept)
    return kept


def recall_candidate_messages(records, messages, call_ref, recall_request_ref):
    """Messages named by one successful recall receipt's saved candidate closure.

    Locators are matched on the supplied history. They do not authorize, and
    they do not include a recall page as its own evidence.
    """
    request = records.get("request:" + recall_request_ref) if records else None
    if not isinstance(request, dict) or request.get("purpose") != "recall":
        raise ServiceError("corrupt-session", 503)
    link = parse_recall_link(request.get("recallFor"))
    if link["callRef"] != call_ref:
        raise ServiceError("corrupt-session", 503)
    by_index = {}
    for message in messages:
        if isinstance(message, dict):
            by_index[message.get("index")] = message
    picked = []
    for candidate in link["candidates"]:
        message = by_index.get(candidate["index"])
        if not isinstance(message, dict) or message.get("role") != candidate["role"]:
            raise ServiceError("corrupt-session", 503)
        if ("callRef" in candidate
                and message.get("callRef") != candidate["callRef"]):
            raise ServiceError("corrupt-session", 503)
        if ("responseRef" in candidate
                and message.get("responseRef") != candidate["responseRef"]):
            raise ServiceError("corrupt-session", 503)
        if is_interrupt_note(message):
            raise ServiceError("corrupt-session", 503)
        picked.append(message)
    return picked


def recall_units(messages, span, identity, records=None) -> list:
    """Public bodies hidden by one adopted range, grouped into closed exchanges.

    Verbatim user inputs, system text, private reasoning, arguments, successful
    read_artifact pages, system recall pages and unpaired receipts are not
    items. ``records`` is what proves a recall call is the system tool; without
    it the corpus stays unfiltered so an unverifiable namesake is kept.
    """
    start = span["from"]
    end = span["to"]
    conversation = span["historyId"]
    ranged = [message for message in messages
              if isinstance(message, dict)
              and isinstance(message.get("index"), int)
              and start <= message["index"] < end
              and not is_interrupt_note(message)]
    if records is not None:
        ranged = omit_system_recall(ranged, records)
    units = []
    open_units = {}
    provider_of = {}
    for message in ranged:
        role = message.get("role")
        if role == "assistant":
            unit = {"items": []}
            content = message.get("content")
            if isinstance(content, str) and content != "":
                identifier = message_key(conversation, message["index"])
                unit["items"].append(_item(
                    identity, identifier, "assistant", message["index"],
                    content, [], message))
            for call in message.get("toolCalls") or ():
                if not isinstance(call, dict):
                    continue
                ref = call.get("callRef")
                if isinstance(ref, str) and ref:
                    open_units[ref] = unit
                    provider = call.get("id")
                    if isinstance(provider, str):
                        provider_of[ref] = provider
            units.append(unit)
            continue
        if role != "tool":
            continue
        call_ref = message.get("callRef")
        if not isinstance(call_ref, str) or not call_ref:
            continue
        if (message.get("name") == "read_artifact"
                and message.get("isError") is not True):
            continue
        unit = open_units.get(call_ref)
        content = message.get("content")
        if unit is None or not isinstance(content, str) or content == "":
            continue
        identifier = message_key(conversation, message["index"])
        provider = provider_of.get(call_ref)
        unit["items"].append(_item(
            identity, identifier, "tool", message["index"], content,
            [] if provider is None else [provider], message))
        del open_units[call_ref]
    return [unit for unit in units if unit["items"]]


def _item(identity, identifier, role, index, text, provider_ids, message) -> dict:
    return {
        "ref": recall_ref(identity["instance"], identity["branch"],
                          identity["conversation"], identity["adoption"],
                          identifier),
        "messageId": identifier,
        "role": role,
        "index": index,
        "text": text,
        "providerIds": provider_ids,
        "message": message,
    }


def recall_page(item, offset, limit, max_json_bytes):
    """One precise page.

    A start inside a code point, past EOF, or too small for the next code
    point fails. A page whose JSON cannot fit the remaining ceiling is
    `context-budget`.
    """
    data = item["text"].encode("utf-8")
    if (type(offset) is not int or isinstance(offset, bool)
            or offset < 0 or offset > len(data)):
        raise _invalid()
    if offset < len(data) and (data[offset] & 0xC0) == 0x80:
        raise _invalid()
    if offset == len(data):
        page, content = _encode_page(item, data, offset, offset)
        if _bytes(content) > max_json_bytes:
            raise ServiceError("context-budget")
        return page, content
    nxt = _code_point_end(data, offset)
    if nxt - offset > limit:
        raise _invalid()
    end = min(len(data), offset + limit)
    while end > offset and end < len(data) and (data[end] & 0xC0) == 0x80:
        end -= 1
    if end == offset:
        raise _invalid()
    page, content = _encode_page(item, data, offset, end)
    if _bytes(content) <= max_json_bytes:
        return page, content
    boundaries = [pos for pos in range(offset + 1, end + 1)
                  if pos == len(data) or (data[pos] & 0xC0) != 0x80]
    lo = 0
    hi = len(boundaries) - 1
    best = None
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = _encode_page(item, data, offset, boundaries[mid])
        if _bytes(candidate[1]) <= max_json_bytes and boundaries[mid] > offset:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    if best is None:
        raise ServiceError("context-budget")
    return best


def _code_point_end(data: bytes, offset: int) -> int:
    lead = data[offset]
    if (lead & 0x80) == 0:
        width = 1
    elif (lead & 0xE0) == 0xC0:
        width = 2
    elif (lead & 0xF0) == 0xE0:
        width = 3
    else:
        width = 4
    return min(len(data), offset + width)


def _encode_page(item, data: bytes, start: int, end: int):
    text = data[start:end].decode("utf-8")
    page = {"ref": item["ref"], "role": item["role"], "offset": start,
            "text": text, "nextOffset": end, "done": end >= len(data)}
    return page, _dump(page)


def _aliases(items) -> dict:
    found = {}

    def add(key, item) -> None:
        current = found.get(key, None)
        if key not in found:
            found[key] = item
        elif current is not item:
            found[key] = "many"

    for item in items:
        add(item["ref"], item)
        add(item["messageId"], item)
        for provider_id in item["providerIds"]:
            add(provider_id, item)
    return found


def recall_item(units, ref: str) -> dict:
    """Resolve one ref only when it names exactly one body in this range."""
    items = [item for unit in units for item in unit["items"]]
    found = _aliases(items).get(ref)
    if found is None or found == "many":
        raise _not_found()
    return found


def _base36(number: int) -> str:
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
    if number == 0:
        return "0"
    chars = []
    while number:
        number, rem = divmod(number, 36)
        chars.append(alphabet[rem])
    return "".join(reversed(chars))


def _cursor_token(scope: str, query: str, next_index: int) -> str:
    material = "\0".join(
        (_CURSOR_VERSION, scope, query, str(next_index)))
    digest = hashlib.sha256(material.encode("utf-8")).digest()
    mac = _base64url(digest)[:22]
    return mac + "." + _base36(next_index)


def _base64url(data: bytes) -> str:
    import base64
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _cursor_index(scope: str, query: str, cursor: str, limit: int) -> int:
    split = cursor.rfind(".")
    if split <= 0:
        raise _not_found()
    try:
        index = int(cursor[split + 1:], 36)
    except ValueError:
        raise _not_found() from None
    if index < 0 or index > limit or index > _SAFE_INTEGER:
        raise _not_found()
    if _cursor_token(scope, query, index) != cursor:
        raise _not_found()
    return index


def _is_han(char: str) -> bool:
    """Unicode Script=Han, including the supplementary ideograph planes."""
    code = ord(char)
    return (0x2E80 <= code <= 0x2E99
            or 0x2E9B <= code <= 0x2EF3
            or 0x2F00 <= code <= 0x2FD5
            or code in (0x3005, 0x3007)
            or 0x3021 <= code <= 0x3029
            or 0x3038 <= code <= 0x303B
            or 0x3400 <= code <= 0x4DBF
            or 0x4E00 <= code <= 0x9FFF
            or 0xF900 <= code <= 0xFA6D
            or 0xFA70 <= code <= 0xFAD9
            or 0x20000 <= code <= 0x2A6DF
            or 0x2A700 <= code <= 0x2EBEF
            or 0x2F800 <= code <= 0x2FA1D
            or 0x30000 <= code <= 0x323AF)


def _is_alnum(char: str) -> bool:
    return unicodedata.category(char)[:1] in ("L", "N")


def _query_terms(query: str) -> tuple[str, list]:
    lowered = query.lower()
    terms = []
    seen = set()

    def add(term: str) -> None:
        if term and term not in seen:
            seen.add(term)
            terms.append(term)

    part = []
    for char in lowered:
        if _is_alnum(char):
            part.append(char)
        else:
            add("".join(part))
            part = []
    add("".join(part))
    run = []
    for char in query:
        if _is_han(char):
            run.append(char)
            continue
        _add_han(run, add)
        run = []
    _add_han(run, add)
    return query, terms


def _add_han(run, add) -> None:
    if len(run) == 1:
        add(run[0])
    for index in range(len(run) - 1):
        add(run[index] + run[index + 1])


def _count_of(text: str, term: str) -> int:
    if term == "":
        return 0
    haystack = text.lower()
    needle = term.lower()
    count = 0
    start = 0
    while start <= len(haystack):
        at = haystack.find(needle, start)
        if at < 0:
            return count
        count += 1
        start = at + len(needle)
    return count


def search_recall(units, query, scope, cursor, authorize) -> dict:
    """Select one lexical page. The receipt encoding is separate.

    `authorize` runs after the page is selected and before any text affects
    a score, a neighbor, or a returned excerpt.
    """
    newest = list(reversed(units))
    if not newest:
        if cursor is not None:
            raise _not_found()
        authorize([])
        return {"status": "no-match", "selected": [], "phrase": query,
                "next": None}
    start = 0 if cursor is None else _cursor_index(
        scope, query, cursor, len(newest))
    if start >= len(newest):
        raise _not_found()
    scanned = newest[start:start + RECALL_PAGE_UNITS]
    if not scanned:
        raise _not_found()
    documents = [item for unit in scanned for item in unit["items"]]
    authorize(documents)
    reached = start + len(scanned) >= len(newest)
    phrase, terms = _query_terms(query)
    ranked = []
    for item in documents:
        score = _lexical_score(item["text"], phrase, terms, documents)
        if score > 0:
            ranked.append((item, score))
    ranked.sort(key=lambda pair: (-pair[1], pair[0]["index"]))
    selected = []
    selected_ids = set()
    for item, _score in ranked:
        if len(selected) == RECALL_EVIDENCE_LIMIT:
            break
        _take(selected, selected_ids, item)
    if selected:
        for unit in scanned:
            if not any(id(item) in selected_ids for item in unit["items"]):
                continue
            for item in unit["items"]:
                if len(selected) == RECALL_EVIDENCE_LIMIT:
                    break
                _take(selected, selected_ids, item)
    selected.sort(key=lambda item: item["index"])
    next_index = start + len(scanned)
    nxt = None if reached else {
        "query": query, "cursor": _cursor_token(scope, query, next_index)}
    if not reached:
        status = "partial"
    elif not selected:
        status = "no-match"
    else:
        status = "matches"
    return {"status": status, "selected": selected, "phrase": phrase,
            "next": nxt}


def recall_query(units, query, scope, cursor, max_json_bytes, authorize):
    """Newest-to-oldest lexical page. Scores stay internal."""
    search = search_recall(units, query, scope, cursor, authorize)
    evidence = _excerpts(search["selected"], search["phrase"], max_json_bytes,
                         search["next"], search["status"])
    result = _result(search["status"], evidence, search["next"])
    content = _dump(result)
    if _bytes(content) > max_json_bytes:
        raise ServiceError("context-budget")
    return result, content


def _take(selected, selected_ids, item) -> None:
    if id(item) in selected_ids:
        return
    selected.append(item)
    selected_ids.add(id(item))


def _result(status, evidence, nxt, synthesis="off", answer=None,
            citations=None) -> dict:
    return {"status": status, "evidence": evidence, "synthesis": synthesis,
            "answer": answer,
            "citations": [] if citations is None else citations, "next": nxt}


def _lexical_score(text, phrase, terms, documents) -> int:
    score = 0
    if phrase != "" and phrase.lower() in text.lower():
        score += 10000 + _utf16_len(phrase)
    total = len(documents)
    for term in terms:
        tf = _count_of(text, term)
        if tf == 0:
            continue
        df = sum(1 for item in documents if _count_of(item["text"], term) > 0)
        idf = math.floor(1000 * math.log(1 + (total + 1) / (df + 1)) + 0.5)
        score += tf * (idf + _utf16_len(term))
    return score


def _hit_offset(text: str, phrase: str) -> int:
    at = text.lower().find(phrase.lower())
    if at < 0:
        return 0
    return _bytes(text[:at])


def _excerpts(items, phrase, max_json_bytes, nxt, status,
              synthesis="off") -> list:
    def encoded(evidence) -> int:
        return _bytes(_dump(_result(status, evidence, nxt, synthesis)))

    if encoded([]) > max_json_bytes:
        raise ServiceError("context-budget")
    pages = []
    for item in items:
        size = _bytes(item["text"])
        offset = _hit_offset(item["text"], phrase)
        room = max_json_bytes - encoded(pages)
        if room < 48:
            break
        limit = min(RECALL_RECEIPT_BYTES, max(1, size - offset))
        page = _fit_excerpt(item, offset, limit, room)
        if page is not None and encoded([*pages, page]) <= max_json_bytes:
            pages.append(page)
    if items and not pages:
        raise ServiceError("context-budget")
    return pages


def _fit_excerpt(item, offset, limit, room):
    try:
        return recall_page(item, offset, limit, room)[0]
    except ServiceError as error:
        if error.code not in ("context-budget", "invalid-arguments"):
            raise
        if offset == 0:
            return None
        try:
            return recall_page(item, 0, min(limit, 256), room)[0]
        except ServiceError as again:
            if again.code != "context-budget":
                raise
            return None
