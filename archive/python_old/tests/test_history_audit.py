import json

import pytest

from solaris_agent.errors import ServiceError
from solaris_agent.core.context import read_payload, select_range, summary_payload, valid_summary


def base_records():
    history_id = "history"
    messages = [
        {"role": "user", "content": "first", "turnId": "turn-1", "messageId": "msg-1"},
        {"role": "assistant", "content": "done", "messageId": "msg-2"},
        {"role": "user", "content": "active", "turnId": "turn-2", "messageId": "msg-3"},
    ]
    return {
        "init": {"owner": {"id": "owner"}, "kind": "interactive"},
        "conversation:main": {"id": history_id, "key": "main"},
        **{f"message:{history_id}:{i}": message for i, message in enumerate(messages)},
        "input:one": {"turnId": "turn-1", "requestId": "req-1", "submissionId": "sub-1", "content": "first"},
    }, history_id


def test_compaction_projection_keeps_frozen_history_and_source_input():
    records, history_id = base_records()
    records["request:sum-1"] = {"result": {"text": "summary"}}
    records["compaction:compact-1"] = {
        "historyId": history_id, "from": 0, "to": 2, "summary": "sum-1", "replacement": "request:new"
    }
    frozen = read_payload(records, {"history": {"id": history_id, "count": 3}})
    records["init"]["kind"] = "workflow"
    projected = read_payload(records, {"history": {"id": history_id, "count": 3, "compaction": "compact-1"}})
    assert [m["content"] for m in frozen["messages"]] == ["first", "done", "active"]
    assert "Historical summary" in projected["messages"][0]["content"]
    assert "Initial task source: internal workflow investigation" in projected["messages"][0]["content"]
    assert "Historical accepted input" in projected["messages"][1]["content"]
    assert '"requestId": "req-1"' in projected["messages"][1]["content"]
    assert projected["messages"][-1]["content"] == "active"


def test_summary_references_are_limited_to_selected_prefix():
    records, history_id = base_records()
    payload = {"model": "m", "maxOutputTokens": 10, "history": {"id": history_id, "count": 3}}
    source = summary_payload(records, payload, {"from": 0, "to": 2})
    refs = json.loads(source["messages"][1]["content"].split("\n", 1)[1])["references"]
    assert {history_id, "message:history:0", "message:history:1", "turn-1", "msg-1", "msg-2", "req-1", "sub-1"} <= set(refs)
    assert "message:history:2" not in refs
    valid = "任务与约束\na\n事实与证据\nb\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne"
    assert valid_summary({"stop": "stop", "text": valid}, source)
    assert not valid_summary({"stop": "stop", "text": valid.replace("任务与约束", "#######任务与约束")}, source)
    assert not valid_summary({"stop": "stop", "text": valid.replace("任务与约束", "  任务与约束")}, source)
    assert not valid_summary({"stop": "stop", "text": valid.replace("任务与约束", "任务与约束::")}, source)
    summary = "任务与约束\na\n事实与证据\nb\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne [ref:message:history:2]"
    assert not valid_summary({"stop": "stop", "text": summary}, source)


def test_summary_refs_exclude_same_turn_calls_after_range_end():
    history_id = "history"
    turn_id = "same-turn"
    messages = [
        {"role": "user", "content": "query", "turnId": turn_id, "messageId": "user-message"},
        {"role": "assistant", "content": "", "turnId": turn_id, "toolCalls": [{"id": "provider-1"}]},
        {"role": "tool", "content": "first evidence", "turnId": turn_id, "callId": "provider-1"},
        {"role": "assistant", "content": "", "turnId": turn_id, "toolCalls": [{"id": "provider-2"}]},
        {"role": "tool", "content": "later evidence", "turnId": turn_id, "callId": "provider-2"},
    ]
    records = {
        "init": {"owner": {"id": "owner"}, "kind": "interactive"},
        "conversation:main": {"id": history_id, "key": "main"},
        "input:one": {"turnId": turn_id, "requestId": "req", "submissionId": "sub", "content": "query"},
        "call:one": {"callRef": "call-ref-1", "conversationKey": "main", "turnId": turn_id,
                     "providerCallId": "provider-1", "evidence": {"artifact": {"ref": "artifact-in-range"}}},
        "call:two": {"callRef": "call-ref-2", "conversationKey": "main", "turnId": turn_id,
                     "providerCallId": "provider-2", "evidence": {"artifact": {"ref": "artifact-after-range"}}},
        **{f"message:{history_id}:{index}": message for index, message in enumerate(messages)},
    }
    payload = {"model": "m", "maxOutputTokens": 10, "history": {"id": history_id, "count": len(messages)}}
    source = summary_payload(records, payload, {"from": 1, "to": 3})
    refs = json.loads(source["messages"][1]["content"].split("\n", 1)[1])["references"]
    assert {"call-ref-1", "artifact-in-range", "provider-1"} <= set(refs)
    assert "call-ref-2" not in refs
    assert "artifact-after-range" not in refs
    summary = "任务与约束\na\n事实与证据\nb [ref:artifact-after-range]\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne"
    assert not valid_summary({"stop": "stop", "text": summary}, source)


def test_summary_source_uses_history_offset_when_older_notes_exist():
    records, history_id = base_records()
    payload = {"model": "m", "maxOutputTokens": 10, "history": {"id": history_id, "count": 3, "notes": [{"before": 0, "content": "old note"}]}}
    source = summary_payload(records, payload, {"from": 2, "to": 3})
    material = json.loads(source["messages"][1]["content"].split("\n", 1)[1])
    assert [message["content"] for message in material["messages"]] == ["active"]


@pytest.mark.parametrize("message", [
    {"role": "assistant", "content": "calling", "toolCalls": [{"id": "call-1"}]},
    {"role": "tool", "callId": "unknown", "content": "orphan"},
])
def test_range_rejects_unclosed_or_unpaired_tool_batches(message):
    records, history_id = base_records()
    records[f"message:{history_id}:1"] = message
    payload = {"history": {"id": history_id, "count": 3}, "model": "m", "maxOutputTokens": 10}
    with pytest.raises(ServiceError) as exc:
        select_range(records, payload, 1, "turn-2", 0, lambda _payload: 0)
    assert exc.value.code in {"unclosed-tool-batch", "corrupt-session"}


def test_projection_rejects_out_of_bounds_compaction():
    records, history_id = base_records()
    records["compaction:bad"] = {"historyId": history_id, "from": 0, "to": 4, "summary": "missing", "replacement": "r"}
    with pytest.raises(ServiceError, match="corrupt-session"):
        read_payload(records, {"history": {"id": history_id, "count": 3, "compaction": "bad"}})
