"""Decide one answer's skill catalog from the input ceiling and the current read.

Preselected knowledge stays on the body list. A disclosed id is only a
source: it never expands ``SKILL.md``. A small catalog lists every eligible
entry once beside the exact load tool; a large catalog keeps the fixed search
hint and only a later answer — after a delivered hit — adds load. A
compaction replacement copies the frozen disclosure instead of measuring the
freed window again.
"""

from ...errors import ServiceError
from ..tool.skill_tools import (LOAD_SKILL_SPEC, SEARCH_HINT,
                                SEARCH_SKILLS_SPEC)
from .selection import skill_sources, unique_sources

_SKILL_PREFIX = "skill:"


def disclose_answer_skills(record, catalog, *, selection, records, messages,
                           turn_id, request_id, read, estimate, allowance):
    """Attach a catalog to one answer, or leave it unchanged when discovery
    is off.

    An unconfirmable read fails the disclosure before anything is attached.
    A catalog budget that cannot hold the search declaration fails with
    ``skill-catalog-budget``. An input that still exceeds its own window
    keeps the declaration and lets the existing compaction decide.
    """
    if not isinstance(catalog, dict):
        return
    entries = catalog.get("entries")
    budget = catalog.get("catalogBudgetTokens")
    if (not isinstance(entries, list) or not entries
            or isinstance(budget, bool) or not isinstance(budget, int)
            or budget < 1):
        return
    _apply(record, entries, budget, selection=selection, records=records,
           messages=messages, turn_id=turn_id, request_id=request_id,
           read=read, estimate=estimate, allowance=allowance)


def disclosure_prompt(disclosure) -> str:
    """The prompt a frozen disclosure shows. Search mode never lists entries."""
    if disclosure.get("mode") == "search":
        return SEARCH_HINT
    return list_prompt(disclosure["entries"])


def list_prompt(entries) -> str:
    """The prompt that lists every disclosed entry, in the frozen order."""
    lines = ["可加载的参考手册："]
    for entry in entries:
        lines.append("- id: " + entry["id"])
        lines.append("  description: " + entry["description"])
        lines.append("  whenToUse: " + entry["whenToUse"])
    lines.append("需要正文时调用 load_skill，参数为列出的完整 ID。")
    return "\n".join(lines)


def _apply(record, entries, budget, *, selection, records, messages, turn_id,
           request_id, read, estimate, allowance) -> None:
    ceiling = discoverable_selection(selection)
    if ceiling is None or len(ceiling) == 0:
        return
    preselected = set(knowledge_ids(selection))
    allowed = set(ceiling)
    eligible = []
    for entry in entries:
        if entry["id"] not in allowed or entry["id"] in preselected:
            continue
        decision = read(entry["id"])
        if decision is None:
            raise ServiceError("authorization-unavailable", 503)
        if decision is True:
            eligible.append({"id": entry["id"],
                             "description": entry["description"],
                             "whenToUse": entry["whenToUse"]})
    if not eligible:
        return
    base_messages = record.get("messages")
    base_tools = record.get("tools")
    base = estimate(base_messages, base_tools)
    list_tools = [*(base_tools or []), dict(LOAD_SKILL_SPEC)]
    list_note = list_prompt(eligible)
    listed = estimate([*base_messages,
                       {"role": "system", "content": list_note}], list_tools)
    if listed - base <= budget and listed < allowance:
        _publish(record,
                 {"mode": "list", "entries": eligible,
                  "loadable": [entry["id"] for entry in eligible],
                  "catalogBudgetTokens": budget},
                 list_note, list_tools, preselected, records, messages)
        return
    hits = [hit for hit in (latest_skill_hits(records, messages, turn_id,
                                              request_id) or [])
            if any(entry["id"] == hit["id"] for entry in eligible)]
    search_tools = [*(base_tools or []), dict(SEARCH_SKILLS_SPEC),
                    *([dict(LOAD_SKILL_SPEC)] if hits else [])]
    searched = estimate([*base_messages,
                         {"role": "system", "content": SEARCH_HINT}],
                        search_tools)
    if searched - base > budget:
        raise ServiceError("skill-catalog-budget")
    _publish(record,
             {"mode": "search", "entries": eligible,
              "loadable": [hit["id"] for hit in hits],
              "catalogBudgetTokens": budget},
             SEARCH_HINT, search_tools, preselected, records, messages)


def _publish(record, disclosure, note, tools, preselected, records,
             messages) -> None:
    record["messages"] = [*record.get("messages"),
                          {"role": "system", "content": note}]
    record["tools"] = tools
    record["skillDisclosure"] = disclosure
    disclosed = ([_SKILL_PREFIX + entry["id"]
                  for entry in disclosure["entries"]]
                 if disclosure["mode"] == "list" else [])
    consumed = [tag for tag in consumed_skill_tags(records, messages)
                if tag[len(_SKILL_PREFIX):] not in preselected]
    catalog = unique_sources([*disclosed, *consumed])
    if not catalog:
        return
    record["catalogSkills"] = catalog
    record["sources"] = unique_sources(
        [*(record.get("sources") or []), *catalog])


def knowledge_ids(selection) -> list:
    """Ids the input preselected. Discovery removes these from the catalog."""
    return [source[len(_SKILL_PREFIX):]
            for source in (skill_sources(selection) or [])]


def discoverable_selection(selection):
    """The input ceiling, or None when this input never froze discovery."""
    if not isinstance(selection, dict):
        return None
    inner = selection.get("selection")
    if not isinstance(inner, dict) or "discoverableSkills" not in inner:
        return None
    listed = inner["discoverableSkills"]
    if (not isinstance(listed, list)
            or any(not isinstance(item, str) or not item for item in listed)):
        raise ServiceError("corrupt-session", 503)
    return list(listed)


def consumed_skill_tags(records, messages) -> list:
    """Skill sources already delivered in this conversation, excluding a
    fresh listing.

    A tool receipt carries the ids its delivery read; an adopted assistant
    answer carries the catalog tags it disclosed. Both authorize a read and
    never expand a body.
    """
    found = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        if (message.get("role") == "tool"
                and isinstance(message.get("callRef"), str)):
            _push_skill_tags(records.get("call:" + message["callRef"]), found)
        if (message.get("role") == "assistant"
                and isinstance(message.get("responseRef"), str)):
            _push_skill_tags(records.get("request:" + message["responseRef"]),
                             found, catalog_only=True)
    return found


def _push_skill_tags(value, found, catalog_only=False) -> None:
    if not isinstance(value, dict):
        return
    listed = value.get("catalogSkills" if catalog_only else "sources")
    if not isinstance(listed, list):
        return
    for item in listed:
        if (isinstance(item, str) and item.startswith(_SKILL_PREFIX)
                and len(item) > len(_SKILL_PREFIX)):
            found.append(item)


def latest_skill_hits(records, messages, turn_id, request_id):
    """The last delivered system search in this input, branch, conversation
    and turn.

    An empty hit list is an empty list and clears older hits. None means
    this turn has no paired system search yet.
    """
    receipts = [message for message in messages
                if isinstance(message, dict)
                and message.get("role") == "tool"
                and message.get("name") == SEARCH_SKILLS_SPEC["name"]
                and isinstance(message.get("callRef"), str)
                and isinstance(message.get("index"), int)]
    receipts.sort(key=lambda message: message["index"])
    hits = None
    for receipt in receipts:
        saved = records.get("call:" + receipt["callRef"])
        if (not isinstance(saved, dict)
                or saved.get("status") != "succeeded"
                or saved.get("turnId") != turn_id
                or saved.get("requestId") != request_id):
            continue
        delivered = saved.get("skillHits")
        if not isinstance(delivered, list):
            continue
        parsed = []
        for item in delivered:
            if (not isinstance(item, dict)
                    or not isinstance(item.get("id"), str)
                    or not isinstance(item.get("description"), str)
                    or not isinstance(item.get("whenToUse"), str)):
                raise ServiceError("corrupt-session", 503)
            parsed.append({"id": item["id"],
                           "description": item["description"],
                           "whenToUse": item["whenToUse"]})
        hits = parsed
    return hits
