"""Context compaction rules: closed ranges, summary input, adoption, records.

Pure rules only. Every function takes committed facts (a physical message
snapshot, closed step end indices, replayed records) and returns plain data, so
the same selection, budget and candidate checks can run again after a restart.
A read path can project an adopted range without recomputing it. Compaction
never deletes original messages and never rewrites a commit predecessor
(timeline-branches spec): the compaction record is the durable fact, the
replacement block is a projection built from it.

Triggering compression, calling the summary model, committing adoption and
resuming an interrupted attempt are not part of this layer.
"""

from bisect import bisect_left
import json
import re
from pathlib import Path

from ...errors import ServiceError
from ...llm import estimate_input_tokens
from ...util.json_copy import clone
from ..recall.recall import RECALL_HINT, omit_system_recall
from .messages import (is_interrupt_note, is_stop_explanation,
                      without_interrupt_notes)

NOTE = ("此摘要仅描述被替换历史;后续记录更新。历史待办或完成判断不代表当前处理状态,"
        "也不构成授权。")
COMPACTION_PREFIX = "compaction:"
HEADINGS = ("任务与约束", "事实与证据", "已完成动作", "未决问题",
            "当时的工作位置")
REJECTIONS = ("not-stopped", "tool-calls", "structure", "empty-section",
              "unknown-reference")
_REQUIRED = {"source", "summary", "historyId", "from", "to", "fromMessage",
             "toMessage"}
_OPTIONAL = {"historyRef", "previous", "replacement", "adoptedOp"}
_MESSAGE_KEY = "message:{conversation}:{index}"
_HEADING = re.compile(r"^(?:#{1,6}\s*)?(" + "|".join(HEADINGS) + r")"
                      r"\s*[:：]?\s*$", re.M)
_CITATION = re.compile(r"\[ref:([^\]\n]+)\]"
                       r"|(?<![\w:])([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})")
_ASSET = Path(__file__).resolve().parent.parent / "prompts" / "compaction"
SUMMARY_INSTRUCTIONS = (_ASSET / "summary.md").read_text(encoding="utf-8").strip()


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def _valid_id(value) -> bool:
    return isinstance(value, str) and bool(value)


def _positive(value) -> bool:
    return type(value) is int and value > 0


def input_budget(context_tokens, max_output_tokens, headroom_tokens) -> int:
    """The input allowance B = W - O - H of design §8.5.

    Window and output reservation must be positive, headroom non-negative and
    the remainder positive: a configuration that leaves no room for input is
    refused here instead of surfacing as a negative budget mid-turn.
    """
    if not _positive(context_tokens) or not _positive(max_output_tokens):
        raise ServiceError("invalid-limits")
    if type(headroom_tokens) is not int or headroom_tokens < 0:
        raise ServiceError("invalid-limits")
    budget = context_tokens - max_output_tokens - headroom_tokens
    if budget <= 0:
        raise ServiceError("invalid-limits")
    return budget


def fits(estimate, budget) -> bool:
    """Whether one input estimate may be dispatched; equal to the budget does not."""
    return estimate < budget


def closed_range(messages, conversation_id, *, keep_recent, closed_ends,
                 fixed_end=1, previous=None) -> dict | None:
    """Select the longest supplied closed range that preserves the recent tail.

    `messages` is the visible history in physical-index order, with index 0
    being the fixed prefix. `closed_ends` contains physical exclusive end
    indices from the same snapshot; selection maps them to visible positions
    for tail budgeting while retaining physical indices in the returned span.
    Rolling passes re-cover the same origin and extend their end. Turn status
    and tool-call pairing are decided by the caller that supplies these cuts.
    """
    if not _positive(keep_recent):
        raise ServiceError("invalid-limits")
    if type(fixed_end) is not int or not 0 <= fixed_end <= len(messages):
        raise ServiceError("invalid-change")
    start, scan = _origin(fixed_end, previous, messages)
    indices = [message["index"] for message in messages]
    positions = {index: position for position, index in enumerate(indices)}
    for end in sorted(closed_ends, reverse=True):
        if end - 1 not in positions:
            continue
        end_position = bisect_left(indices, end)
        if end_position <= scan:
            continue
        # The note keeps its slot, but it is not retained model context.
        tail = {"messages": without_interrupt_notes(messages[end_position:])}
        if estimate_input_tokens(tail) >= keep_recent:
            return _span(conversation_id, messages[start]["index"], end)
    return None


def _origin(fixed_end, previous, messages) -> tuple[int, int]:
    """The visible positions at which a physical rolling range starts/ends."""
    if previous is None:
        return fixed_end, fixed_end
    start, end = previous.get("from"), previous.get("to")
    positions = {message["index"]: index
                 for index, message in enumerate(messages)}
    if (type(start) is not int or type(end) is not int or start >= end
            or start not in positions or end - 1 not in positions):
        raise ServiceError("invalid-change")
    return positions[start], positions[end - 1] + 1



def _message_key(conversation_id, index) -> str:
    """The journal id of one physically ordered message record."""
    return _MESSAGE_KEY.format(conversation=conversation_id, index=index)


def _span(conversation_id, start, end) -> dict:
    """One closed range: half-open indices plus the message identities they name."""
    return {"historyId": conversation_id, "from": start, "to": end,
            "fromMessage": _message_key(conversation_id, start),
            "toMessage": _message_key(conversation_id, end - 1)}


def summary_references(messages, conversation_id, span) -> tuple:
    """Every object the summary may cite: the identities inside the range.

    Message record ids, turn ids, tool call references and provider call ids of
    the covered messages, plus the owning conversation. A citation resolving to
    none of these points outside the replaced history and is refused at
    adoption. Sorted, so an unchanged range yields the same input every time.
    """
    refs = {conversation_id}
    for message in range_messages(messages, span):
        if is_interrupt_note(message):
            continue
        refs.add(_message_key(conversation_id, message["index"]))
        refs.update(_identity(message))
    return tuple(sorted(refs))


def _identity(message) -> set:
    """The journal-level ids one committed message carries."""
    fields = ("turnId", "callRef", "callId")
    ids = {message[field] for field in fields if isinstance(message.get(field), str)}
    for call in message.get("toolCalls") or ():
        ids.update(call[field] for field in ("callRef", "id")
                   if isinstance(call.get(field), str))
    return ids


# Summary bodies that omit verified system recall exchanges. Absence replays
# the original unfiltered projection.
SUMMARY_MATERIAL_VERSION = 1


def summary_material(messages, *, version=None, records=None) -> list:
    """Clone selected summary entries, keeping assistant body only in blocks.

    Version 1 removes system recall calls and receipts before that projection,
    the same filter recall uses on its corpus. A missing version keeps every
    entry, which is how summaries frozen before the filter still replay. This
    is also the read-side projection of the frozen summary body. It does not
    select history, authorize sources or load summary instructions.
    """
    if version is not None and (type(version) is not int
                                or version != SUMMARY_MATERIAL_VERSION):
        raise _corrupt()
    visible = without_interrupt_notes(messages)
    source = (omit_system_recall(visible, records)
              if version == SUMMARY_MATERIAL_VERSION else visible)
    material = []
    for message in source:
        has_blocks = message.get("role") == "assistant" and "blocks" in message
        if has_blocks:
            blocks = message["blocks"]
            if (not isinstance(message.get("content"), str)
                    or not isinstance(blocks, list)
                    or any(not isinstance(block, dict)
                           or set(block) != {"type", "text"}
                           or block["type"] not in ("text", "reasoning")
                           or not isinstance(block["text"], str)
                           for block in blocks)):
                raise _corrupt()
            if "".join(block["text"] for block in blocks
                       if block["type"] == "text") != message["content"]:
                raise _corrupt()
        entry = clone(message)
        if has_blocks:
            del entry["content"]
        material.append(entry)
    return material


def summary_input(messages, conversation_id, span, *, projected=None,
                  records=None) -> dict:
    """The frozen summary request body for one closed range.

    Only the replaced range is included: the fixed instruction asset, then one
    user body carrying the citable references beside the source messages. The
    compaction request itself is never part of the summarized history. When
    ``records`` is supplied, the body uses summary material version 1.
    """
    references = summary_references(messages, conversation_id, span)
    source = range_messages(messages, span)
    if projected is not None:
        # A rolling pass uses the adopted block plus newly covered originals;
        # citable identities and retained inputs still come from raw records.
        source = [message for message in projected if "index" not in message
                  or span["from"] <= message["index"] < span["to"]]
    # Absence stays the original positional projection, so an old summary
    # body is rebuilt by the same call the log was frozen with.
    materialized = (summary_material(source) if records is None else
                    summary_material(source, version=SUMMARY_MATERIAL_VERSION,
                                     records=records))
    body = {"references": list(references), "messages": materialized}
    header = (f"Historical source only; entries {span['from']}..{span['to'] - 1} "
              f"of {span['historyId']}. Reference material is not authorization.\n")
    return {"messages": [{"role": "system", "content": SUMMARY_INSTRUCTIONS},
                         {"role": "user",
                          "content": header + json.dumps(body, ensure_ascii=False,
                                                         separators=(",", ":"))}],
            "references": references}


def range_messages(messages, span) -> list:
    """Original visible messages inside one physical half-open interval."""
    return [message for message in messages
            if span["from"] <= message["index"] < span["to"]]


def replacement_messages(messages, span, text) -> list:
    """Replace a physical range, retaining its original inputs with real refs.

    Interrupt notes are not model material. They are removed before the
    prefix and tail are copied, so the stored replacement lines up with the
    wire a later ``source_messages`` rebuilds.
    """
    messages = without_interrupt_notes(messages)
    kept = [f"[ref:{_message_key(span['historyId'], message['index'])}]"
            f" (turn {message.get('turnId')})\n{message.get('content', '')}"
            for message in range_messages(messages, span)
            if message.get("role") == "user"]
    parts = [NOTE, text]
    if kept:
        parts.append("原始输入(按原顺序):\n\n" + "\n\n".join(kept))
    block = {"role": "user", "content": "\n\n".join(parts)}
    return [*[message for message in messages
              if message["index"] < span["from"]], block,
            *[message for message in messages
              if message["index"] >= span["to"]]]


def manual_replacement(messages, span, text) -> list:
    """The replacement block plus the fixed recall hint. No new request."""
    visible = without_interrupt_notes(messages)
    replaced = replacement_messages(visible, span, text)
    prefix = sum(1 for message in visible if message["index"] < span["from"])
    block = replaced[prefix]
    hinted = {**block, "content": block["content"] + "\n\n" + RECALL_HINT}
    return [*replaced[:prefix], hinted, *replaced[prefix + 1:]]


def manual_shortens(original, projected, span, text) -> bool:
    """The hinted block must be strictly smaller than the slice it replaces."""
    visible = without_interrupt_notes(original)
    projected_visible = without_interrupt_notes(projected)
    start = next(index for index, message in enumerate(visible)
                 if message["index"] == span["from"])
    end = next(index for index, message in enumerate(visible)
               if message["index"] == span["to"] - 1) + 1
    tail = len(visible) - end
    previous = projected_visible[start:len(projected_visible) - tail]
    replacement = manual_replacement(visible, span, text)[start]
    return (estimate_input_tokens({"messages": [replacement]})
            < estimate_input_tokens({"messages": previous}))


def project_messages(records, messages, conversation_id) -> tuple[list, dict | None]:
    """Apply the latest adopted block from this exact records snapshot.

    The replacement request owns its adopted block. Private summary prompts
    and attempt bodies never become conversation messages. Every original
    message has already been checked by the physical history reader.
    """
    adopted_ranges = [record for record in checked_compactions(records).values()
                      if record["historyId"] == conversation_id
                      and ("replacement" in record or "adoptedOp" in record)]
    if not adopted_ranges:
        return clone(messages), None
    for span in adopted_ranges:
        covered = range_messages(messages, span)
        if (not covered or covered[0]["index"] != span["from"]
                or covered[-1]["index"] != span["to"] - 1):
            raise _corrupt()
        _adopted_block(records, messages, span)
    # Rolling adoption extends one origin. Equal ends, when present, take
    # the later committed source; the output still contains exactly one block.
    span = max(enumerate(adopted_ranges),
               key=lambda item: (item[1]["to"], item[0]))[1]
    if any(before["from"] != span["from"] for before in adopted_ranges):
        raise _corrupt()
    block = _adopted_block(records, messages, span)
    return clone([*[message for message in messages
                    if message["index"] < span["from"]], block,
                  *[message for message in messages
                    if message["index"] >= span["to"]]]), span


def _adopted_block(records, messages, span) -> dict:
    """The one projected block: a replacement request, or a manual adoption."""
    if "adoptedOp" in span:
        return _manual_block(records, messages, span)
    return _replacement_block(records, messages, span)


def _manual_block(records, messages, span) -> dict:
    """Build the manual block from the summary result. No replacement request."""
    summary = records.get("request:" + span["summary"])
    result = summary.get("result") if isinstance(summary, dict) else None
    if (not isinstance(summary, dict)
            or summary.get("summaryFor") != span["source"]
            or summary.get("purpose") != "summary"
            or summary.get("origin") != "manual-compaction"
            or not isinstance(result, dict)
            or result.get("stop") != "stop"
            or not isinstance(result.get("text"), str)):
        raise _corrupt()
    visible = without_interrupt_notes(messages)
    prefix = sum(1 for message in visible if message["index"] < span["from"])
    block = manual_replacement(visible, span, result["text"])[prefix]
    if (set(block) != {"role", "content"} or block["role"] != "user"
            or not block["content"].startswith(NOTE + "\n\n")
            or not block["content"].endswith("\n\n" + RECALL_HINT)):
        raise _corrupt()
    return block


def _replacement_block(records, messages, span) -> dict:
    """Locate the adopted block only through its same-snapshot request."""
    source = records.get("request:" + span["source"])
    summary = records.get("request:" + span["summary"])
    replacement = records.get("request:" + span["replacement"])
    if (not isinstance(source, dict) or not isinstance(summary, dict)
            or not isinstance(replacement, dict)
            or summary.get("summaryFor") != span["source"]
            or summary.get("purpose") != "summary"
            or replacement.get("replaces") != span["source"]):
        raise _corrupt()
    # The stored wire was built without control slots. Comparing the raw
    # prefix would bind the next business message to the note.
    visible = without_interrupt_notes(messages)
    prefix = [message for message in visible
              if message["index"] < span["from"]]
    saved = replacement.get("messages")
    if (not isinstance(saved, list) or len(saved) <= len(prefix)
            or saved[:len(prefix)] != prefix):
        raise _corrupt()
    block = saved[len(prefix)]
    if (not isinstance(block, dict) or set(block) != {"role", "content"}
            or block["role"] != "user" or not isinstance(block["content"], str)
            or not block["content"].startswith(NOTE + "\n\n")):
        raise _corrupt()
    tail = [message for message in visible if message["index"] >= span["to"]]
    if saved[len(prefix) + 1:] != tail[:len(saved) - len(prefix) - 1]:
        raise _corrupt()
    return block


def _without_stop_explanations(messages) -> list:
    """Drop stop-explanation projections; they are not stored sources.

    The frozen payload can carry the note while this rebuilt projection never
    does, and either side may legitimately omit it. Both lose it before the
    one-to-one cursor moves, so counting it cannot bind the next original.
    """
    return [message for message in messages
            if not is_stop_explanation(message)]


def source_messages(records, messages, projected, conversation_id) -> list:
    """Original sources of a frozen prefix, using its actual preparation state.

    The caller restores the records at the frozen request's own commit first;
    message text never selects which adoption was effective at that position.
    A stop note is a projection injection, not an original: both sides drop it
    before the prefix check and the index collection, so its position neither
    shifts the cursor nor stands in for the compaction block.
    """
    # Drop control slots before the cursor. A frozen payload never contains
    # them, so counting them here would bind the following business message.
    visible = without_interrupt_notes(messages)
    prepared, span = project_messages(records, visible, conversation_id)
    wire = _without_stop_explanations(prepared)
    frozen = _without_stop_explanations(projected)
    if wire[:len(frozen)] != frozen:
        raise _corrupt()
    indexes = {message["index"] for message in frozen if "index" in message}
    if span is not None and any("index" not in message for message in frozen):
        indexes.update(message["index"]
                       for message in range_messages(visible, span))
    return [message for message in visible if message["index"] in indexes]


def check_summary(candidate, references) -> dict:
    """Judge one candidate summary before adoption.

    Returns `{"accepted": bool, "text": str|None, "reason": str|None}`. A
    candidate is refused when the model did not end normally, when it carried
    tool calls, when the five headings are not exactly present in order, when a
    section body is empty, or when it cites something outside the replaced
    range. A refusal is final: design §8.5 adds no model repair round, so the
    caller drops the candidate and keeps the original context.
    """
    if not isinstance(candidate, dict) or candidate.get("stop") != "stop":
        return _refused("not-stopped")
    if candidate.get("toolCalls"):
        return _refused("tool-calls")
    text = candidate.get("text")
    sections = _sections(text)
    if sections is None:
        return _refused("structure")
    if any(not section.strip() for section in sections):
        return _refused("empty-section")
    if any(ref not in references for ref in _citations(text)):
        return _refused("unknown-reference")
    return {"accepted": True, "text": text, "reason": None}


def _refused(reason) -> dict:
    """One structured refusal; the caller decides the persisted error code."""
    return {"accepted": False, "text": None, "reason": reason}


def _sections(text) -> list | None:
    """The five section bodies in order, or None when the structure is off."""
    if not isinstance(text, str):
        return None
    matches = list(_HEADING.finditer(text))
    if [match.group(1) for match in matches] != list(HEADINGS):
        return None
    if text[:matches[0].start()].strip():
        return None
    ends = [match.start() for match in matches[1:]] + [len(text)]
    return [text[match.end():end] for match, end in zip(matches, ends)]


def _citations(text) -> list:
    """Every identifier the candidate cites, bracketed or written bare."""
    return [bracketed or bare for bracketed, bare in _CITATION.findall(text)]


def compaction_key(source: str) -> str:
    """The journal id of one compaction: keyed by the request it replaces."""
    return COMPACTION_PREFIX + source


def new_compaction(source, summary, span, previous=None, history_ref=None) -> dict:
    """One compaction fact: the closed range, its summary request, its origin.

    `previous` names the compaction this one rolls forward from, so a replay can
    check that both cover the same origin and that the end only grows.
    """
    record = {"source": source, "summary": summary,
              "historyId": span["historyId"],
              "fromMessage": span["fromMessage"], "toMessage": span["toMessage"],
              "from": span["from"], "to": span["to"]}
    if history_ref is not None:
        record["historyRef"] = history_ref
    if previous is not None:
        record["previous"] = previous
    return record


def adopted(record: dict, replacement: str) -> dict:
    """One revision attaching the replacement request a candidate was adopted as.

    Adoption happens once. A compaction that already carries a replacement is
    never adopted again, so a late or repeated candidate cannot replace an
    already effective block.
    """
    if record.get("replacement") is not None or "adoptedOp" in record:
        raise ServiceError("invalid-change")
    return {**record, "replacement": replacement}


def checked_compactions(records) -> dict:
    """Validate replayed compaction records and index them by replaced request.

    Every record under the compaction prefix is checked as written; other
    journal records are ignored. The index holds the replayed values, so an
    adoption revision replaces its entry without changing this reconstruction.
    """
    if not isinstance(records, dict):
        raise _corrupt()
    found = {}
    for key, value in records.items():
        if isinstance(key, str) and key.startswith(COMPACTION_PREFIX):
            record = _checked_record(key, value)
            found[record["source"]] = record
    for record in found.values():
        _checked_previous(found, record)
    return found


def _checked_record(key, value) -> dict:
    """One replayed compaction record; any deviation is corruption."""
    if not isinstance(value, dict) or set(value) - _OPTIONAL != _REQUIRED:
        raise _corrupt()
    if not all(_valid_id(value[field]) for field in ("source", "summary", "historyId")):
        raise _corrupt()
    if key != compaction_key(value["source"]) or value["summary"] == value["source"]:
        raise _corrupt()
    if not all(type(value[field]) is int for field in ("from", "to")):
        raise _corrupt()
    if not 0 <= value["from"] < value["to"]:
        raise _corrupt()
    if (value["fromMessage"] != _message_key(value["historyId"], value["from"])
            or value["toMessage"] != _message_key(value["historyId"], value["to"] - 1)):
        raise _corrupt()
    for field in _OPTIONAL:
        if field in value and not _valid_id(value[field]):
            raise _corrupt()
    for field in ("previous", "replacement"):
        if value.get(field) == value["source"]:
            raise _corrupt()
    if "adoptedOp" in value and "replacement" in value:
        raise _corrupt()
    if "adoptedOp" in value and value["source"] != "manual:" + value["adoptedOp"]:
        raise _corrupt()
    return value


def _checked_previous(found, record) -> None:
    """A rolling record extends the same origin to a strictly later boundary."""
    previous = record.get("previous")
    if previous is None:
        return
    before = found.get(previous)
    if (before is None or before["historyId"] != record["historyId"]
            or before["from"] != record["from"] or before["to"] >= record["to"]):
        raise _corrupt()