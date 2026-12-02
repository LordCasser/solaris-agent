"""Comprehensive unit & real local HTTP SSE integration tests for Solaris Agent v0.11.1 (Python):

- ContentBlock(type="reasoning") storage allowlist + D1 (`reasoningId`) + `reasoningFormat` / `reasoningSummary`
- Lossless `openai-responses` inbound SSE decode (all reasoning events & fallbacks)
- Lossless `openai-responses` outbound wire encode (`reasoningFormat="content"` vs official OpenAI `store: false`)
- Layer 7 (`task_board_notice`, `tool_changes_notice`) & all `synthetic: True` tool-pair wire-only projection
- D2 (`effort == "none"` omits `summary` and `include`)
- Cross-model origin stripping across `provider_tool_receipt_messages`, `openai_responses`, and `anthropic_messages`
- D8 (`fold_tool_history_to_text` strips `type == "reasoning"` from folded assistant messages for `tools_mode="disabled"`)
"""

import asyncio
import base64
import json
from pathlib import Path
import struct
from typing import Any

from aiohttp import web
import pytest

from solaris_agent import (
    SESSION_SCHEMA_VERSION,
    ServiceError,
    ToolGroupUpdate,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.llm.anthropic_messages import _wire_input as anth_wire_input
from solaris_agent.llm.openai_responses import (
    OpenAIResponses,
    _wire_input as resp_wire_input,
)
from solaris_agent.runtime.context.messages import (
    fold_tool_history_to_text,
    provider_tool_receipt_messages,
)
from solaris_agent.storage.response import decode as resp_decode
from solaris_agent.storage.response import encode as resp_encode


def _sse_frame(data: dict[str, Any], event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    return (prefix + "data: " + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n\n").encode("utf-8")


def _make_png_b64(width: int = 32, height: int = 32) -> str:
    ihdr_data = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    ihdr = struct.pack(">I", 13) + b"IHDR" + ihdr_data + b"\x00\x00\x00\x00"
    idat = struct.pack(">I", 4) + b"IDAT" + b"\x00\x00\x00\x00" + b"\x00\x00\x00\x00"
    iend = struct.pack(">I", 0) + b"IEND" + b"\x00\x00\x00\x00"
    return base64.b64encode(b"\x89PNG\r\n\x1a\n" + ihdr + idat + iend).decode("ascii")


# ---------------------------------------------------------------------------
# 1. Storage response.py reasoning allowlist + D1 + format validation
# ---------------------------------------------------------------------------


def test_v0_11_1_storage_response_reasoning_allowlist_and_format_validation(tmp_path: Path):
    assert __version__ == "0.12.0"
    assert SESSION_SCHEMA_VERSION == 6

    journal_path = tmp_path / "journal.jsonl"
    artifacts_dir = tmp_path / "artifacts"

    # Valid reasoning blocks covering all 6 optional keys + both reasoningFormat values,
    # both inline (<= 8 KiB) and externalized (> 8 KiB)
    for tag, pad in (("inline", ""), ("external", "R" * 10000)):
        blocks = [
            {
                "type": "reasoning",
                "text": "DeepSeek chain of thought " + pad,
                "reasoningFormat": "content",
                "reasoningSummary": "Short summary",
                "reasoningId": "rs_ds_1",
                "encryptedContent": "enc_ds_1",
            },
            {
                "type": "reasoning",
                "text": "OpenAI summary text",
                "reasoningFormat": "summary",
                "reasoningId": "rs_oa_1",
                "encryptedContent": "enc_oa_1",
            },
            {
                "type": "reasoning",
                "text": "Anthropic thinking",
                "signature": "sig_anth_1",
            },
            {
                "type": "reasoning",
                "text": "",
                "redactedData": "red_anth_1",
            },
            {"type": "text", "text": "Final answer."},
        ]
        req_id = f"request:req_{tag}"
        changes = [{
            "id": req_id,
            "value": {
                "requestRef": f"req_{tag}",
                "owner": {"conversationId": "main", "turnId": "t1"},
                "result": {"text": "Final answer.", "blocks": blocks, "stop": "stop"},
            },
        }]
        physical = resp_encode(changes, {}, journal_path, artifacts_dir=artifacts_dir)
        if tag == "external":
            assert "resultBody" in physical[0]["value"]
        else:
            assert "resultBody" not in physical[0]["value"]
        logical = resp_decode(physical, {}, journal_path, artifacts_dir=artifacts_dir)
        assert logical[0]["value"]["result"]["blocks"] == blocks

    # Invalid reasoning blocks MUST be rejected with 503 corrupt-session
    bad_blocks: list[dict[str, Any]] = [
        {"type": "reasoning", "text": "x", "unknownKey": "nope"},
        {"type": "reasoning", "text": "x", "reasoningId": ""},
        {"type": "reasoning", "text": "x", "reasoningId": 123},
        {"type": "reasoning", "text": "x", "reasoningId": None},
        {"type": "reasoning", "text": "x", "reasoningFormat": ""},
        {"type": "reasoning", "text": "x", "reasoningFormat": "plain"},
        {"type": "reasoning", "text": "x", "reasoningFormat": "CONTENT"},
        {"type": "reasoning", "text": "x", "reasoningFormat": True},
        {"type": "reasoning", "text": "x", "reasoningSummary": ""},
        {"type": "reasoning", "text": "x", "reasoningSummary": ["a"]},
        {"type": "reasoning", "text": "x", "encryptedContent": ""},
        {"type": "reasoning", "text": "x", "signature": ""},
        {"type": "reasoning", "text": "x", "redactedData": ""},
    ]
    for idx, bad in enumerate(bad_blocks):
        req_change = [{
            "id": f"request:bad_{idx}",
            "value": {
                "requestRef": f"bad_{idx}",
                "owner": {"conversationId": "main", "turnId": "t1"},
                "result": {"text": "", "blocks": [bad], "stop": "stop"},
            },
        }]
        with pytest.raises(ServiceError) as exc_info:
            resp_encode(req_change, {}, journal_path, artifacts_dir=artifacts_dir)
        assert exc_info.value.code == "corrupt-session"
        assert exc_info.value.status == 503


# ---------------------------------------------------------------------------
# 2. Outbound wire encode: reasoningFormat="content", official OpenAI, D1, D2, cross-model stripping
# ---------------------------------------------------------------------------


def test_v0_11_1_openai_responses_wire_encode_reasoning_d1_d2_and_cross_model_stripping():
    # (a) DeepSeek reasoningFormat="content" WITHOUT encryptedContent -> omits `id` & `encrypted_content`
    w_ds_plain = resp_wire_input(
        {
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "Solve 2+2"},
                {
                    "role": "assistant",
                    "model": "ds/reasoner",
                    "content": "",
                    "blocks": [{
                        "type": "reasoning",
                        "text": "2+2 equals 4",
                        "reasoningFormat": "content",
                        "reasoningId": "rs_ds_plain",
                    }],
                    "toolCalls": [{"id": "c1", "name": "calc", "arguments": '{"expr":"2+2"}'}],
                },
                {"role": "tool", "callId": "c1", "content": "4"},
            ],
        },
        target_model_key="ds/reasoner",
    )
    r_items = [i for i in w_ds_plain["input"] if i["type"] == "reasoning"]
    assert r_items == [{
        "type": "reasoning",
        "summary": [],
        "content": [{"type": "reasoning_text", "text": "2+2 equals 4"}],
    }]
    assert "id" not in r_items[0]
    assert "encrypted_content" not in r_items[0]

    # (b) reasoningFormat="content" WITH encryptedContent + reasoningId + reasoningSummary
    w_ds_enc = resp_wire_input(
        {
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "model": "ds/reasoner",
                    "content": "done",
                    "blocks": [
                        {
                            "type": "reasoning",
                            "text": "full cot",
                            "reasoningFormat": "content",
                            "reasoningSummary": "brief sum",
                            "reasoningId": "rs_ds_enc",
                            "encryptedContent": "enc_payload_1",
                        },
                        {"type": "text", "text": "done"},
                    ],
                },
            ],
        },
        target_model_key="ds/reasoner",
    )
    r_enc = [i for i in w_ds_enc["input"] if i["type"] == "reasoning"]
    assert r_enc == [{
        "type": "reasoning",
        "id": "rs_ds_enc",
        "summary": [{"type": "summary_text", "text": "brief sum"}],
        "content": [{"type": "reasoning_text", "text": "full cot"}],
        "encrypted_content": "enc_payload_1",
    }]

    # (c) reasoningFormat="content" with empty text + encryptedContent -> emits encrypted_content + id without content
    #     reasoningFormat="content" with empty text + NO encryptedContent (even with reasoningSummary) -> omitted
    w_ds_edge = resp_wire_input(
        {
            "maxOutputTokens": 1024,
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "model": "ds/reasoner",
                    "content": "ok",
                    "blocks": [
                        {
                            "type": "reasoning",
                            "text": "",
                            "reasoningFormat": "content",
                            "reasoningId": "rs_enc_only",
                            "encryptedContent": "enc_only_blob",
                        },
                        {
                            "type": "reasoning",
                            "text": "",
                            "reasoningFormat": "content",
                            "reasoningSummary": "orphan summary",
                            "reasoningId": "rs_drop",
                        },
                    ],
                },
            ],
        },
        target_model_key="ds/reasoner",
    )
    assert [i for i in w_ds_edge["input"] if i["type"] == "reasoning"] == [{
        "type": "reasoning",
        "id": "rs_enc_only",
        "summary": [],
        "encrypted_content": "enc_only_blob",
    }]

    # (d) Official OpenAI (summary / omitted reasoningFormat): ONLY emit when encryptedContent present,
    #     include `id` when reasoningId non-empty (D1), NEVER emit `content`!
    w_oa = resp_wire_input(
        {
            "maxOutputTokens": 2048,
            "reasoningEffort": "high",
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "model": "oa/gpt-5",
                    "content": "ans",
                    "blocks": [
                        {
                            "type": "reasoning",
                            "text": "Encrypted summary",
                            "reasoningId": "rs_oa_1",
                            "encryptedContent": "enc_oa_1",
                        },
                        {
                            "type": "reasoning",
                            "text": "Explicit summary format",
                            "reasoningFormat": "summary",
                            "reasoningId": "rs_oa_2",
                            "encryptedContent": "enc_oa_2",
                        },
                        {
                            "type": "reasoning",
                            "text": "Unencrypted summary must NOT replay",
                            "reasoningId": "rs_oa_unenc",
                        },
                    ],
                },
            ],
        },
        target_model_key="oa/gpt-5",
    )
    assert w_oa["reasoning"] == {"effort": "high", "summary": "auto"}
    assert w_oa["include"] == ["reasoning.encrypted_content"]
    oa_r = [i for i in w_oa["input"] if i["type"] == "reasoning"]
    assert oa_r == [
        {
            "type": "reasoning",
            "id": "rs_oa_1",
            "summary": [{"type": "summary_text", "text": "Encrypted summary"}],
            "encrypted_content": "enc_oa_1",
        },
        {
            "type": "reasoning",
            "id": "rs_oa_2",
            "summary": [{"type": "summary_text", "text": "Explicit summary format"}],
            "encrypted_content": "enc_oa_2",
        },
    ]
    assert all("content" not in item for item in oa_r)

    # (e) D2: effort == "none" omits "summary" and "include"; effort is None omits both
    w_none = resp_wire_input(
        {
            "maxOutputTokens": 1024,
            "reasoningEffort": "none",
            "messages": [{"role": "user", "content": "fast"}],
        },
        target_model_key="oa/gpt-5",
    )
    assert w_none["reasoning"] == {"effort": "none"}
    assert "include" not in w_none

    w_unset = resp_wire_input(
        {"maxOutputTokens": 1024, "messages": [{"role": "user", "content": "plain"}]},
        target_model_key="oa/gpt-5",
    )
    assert "reasoning" not in w_unset
    assert "include" not in w_unset

    # (f) Cross-model origin stripping in provider_tool_receipt_messages AND direct wire adapters
    mixed_history = [
        {"role": "user", "content": "q"},
        {
            "role": "assistant",
            "model": "ds/reasoner",
            "content": "a",
            "blocks": [
                {
                    "type": "reasoning",
                    "text": "ds thought",
                    "reasoningFormat": "content",
                    "reasoningSummary": "ds sum",
                    "reasoningId": "rs_ds",
                    "encryptedContent": "enc_ds",
                    "signature": "sig_x",
                    "redactedData": "red_x",
                },
                {
                    "type": "reasoning",
                    "text": "",
                    "encryptedContent": "enc_empty_text",
                    "reasoningId": "rs_empty",
                },
                {"type": "text", "text": "a"},
            ],
        },
    ]
    projected_cross = provider_tool_receipt_messages(mixed_history, target_model_key="oa/gpt-5")
    assert projected_cross[1]["blocks"] == [
        {"type": "reasoning", "text": "ds thought"},
        {"type": "text", "text": "a"},
    ]
    # Same-origin keeps all fields intact
    projected_same = provider_tool_receipt_messages(mixed_history, target_model_key="ds/reasoner")
    assert projected_same[1]["blocks"] == mixed_history[1]["blocks"]

    # Direct wire calls with unstripped cross-model blocks still suppress reasoning items
    oa_cross = resp_wire_input(
        {"maxOutputTokens": 1024, "messages": mixed_history},
        target_model_key="oa/gpt-5",
    )
    assert [i for i in oa_cross["input"] if i["type"] == "reasoning"] == []

    anth_cross = anth_wire_input(
        {"maxOutputTokens": 4096, "reasoningEffort": "high", "messages": mixed_history},
        {"id": "claude", "maxOutputTokens": 4096},
        target_model_key="anth/claude",
    )
    for m in anth_cross["messages"]:
        if m["role"] == "assistant":
            assert all(b["type"] not in ("thinking", "redacted_thinking") for b in m["content"])


# ---------------------------------------------------------------------------
# 3. Layer 7 notice folding & non-Layer-7 synthetic: True wire-only projection
# ---------------------------------------------------------------------------


def test_v0_11_1_openai_responses_layer7_and_synthetic_projection_wire_only():
    png_b64 = _make_png_b64()

    # (a) Trailing Layer 7 notices merge into preceding `user` message in original order
    w_user_tail = resp_wire_input({
        "maxOutputTokens": 1024,
        "messages": [
            {"role": "system", "content": "System instructions."},
            {"role": "user", "content": "Start work"},
            {
                "role": "assistant",
                "synthetic": True,
                "content": "",
                "blocks": [],
                "toolCalls": [{"id": "l7_1", "name": "task_board_notice", "arguments": "{}"}],
            },
            {"role": "tool", "synthetic": True, "callId": "l7_1", "content": "<task_board>T1</task_board>"},
            {
                "role": "assistant",
                "synthetic": True,
                "content": "",
                "blocks": [],
                "toolCalls": [{"id": "l7_2", "name": "tool_changes_notice", "arguments": "{}"}],
            },
            {"role": "tool", "synthetic": True, "callId": "l7_2", "content": "<tool_changes>+gh</tool_changes>"},
        ],
    })
    assert w_user_tail["instructions"] == "System instructions."
    assert w_user_tail["input"] == [{
        "type": "message",
        "role": "user",
        "content": [
            {"type": "input_text", "text": "Start work"},
            {"type": "input_text", "text": "<task_board>T1</task_board>"},
            {"type": "input_text", "text": "<tool_changes>+gh</tool_changes>"},
        ],
    }]

    # (b) Trailing Layer 7 notices after `function_call_output` create a new user message after it
    w_fco_tail = resp_wire_input(
        {
            "maxOutputTokens": 1024,
            "messages": [
                {"role": "user", "content": "Run tool"},
                {
                    "role": "assistant",
                    "model": "ds/r1",
                    "content": "",
                    "blocks": [{"type": "reasoning", "text": "call echo", "reasoningFormat": "content"}],
                    "toolCalls": [{"id": "real_1", "name": "echo", "arguments": '{"v":1}'}],
                },
                {"role": "tool", "callId": "real_1", "content": '{"v":1}'},
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "l7_3", "name": "task_board_notice", "arguments": "{}"}],
                },
                {"role": "tool", "synthetic": True, "callId": "l7_3", "content": "<task_board>stale</task_board>"},
            ],
        },
        target_model_key="ds/r1",
    )
    assert [it["type"] for it in w_fco_tail["input"]] == [
        "message",
        "reasoning",
        "function_call",
        "function_call_output",
        "message",
    ]
    assert w_fco_tail["input"][-1] == {
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": "<task_board>stale</task_board>"}],
    }

    # (c) All non-Layer-7 synthetic: True pairs (compacted_context_anchor, inbox, consulted,
    #     settle_feedback, completion_output_required, multimodal tool_scheduling_results)
    w_syn = resp_wire_input(
        {
            "maxOutputTokens": 1024,
            "messages": [
                # compacted_context_anchor -> passes _encode_user_parts directly (no <runtime_event>)
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "cmp_1", "name": "compacted_context_anchor", "arguments": '{"summaryId":"c_1"}'}],
                },
                {"role": "tool", "synthetic": True, "callId": "cmp_1", "content": '{"summary":"Prior work"}'},
                # conversation_inbox_delivery (non-empty args) -> merges into user message
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [{"type": "reasoning", "text": "must not emit", "reasoningFormat": "content"}],
                    "toolCalls": [{"id": "inb_1", "name": "conversation_inbox_delivery", "arguments": '{"from":"worker"}'}],
                },
                {"role": "tool", "synthetic": True, "callId": "inb_1", "content": "Worker finished"},
                # conversation_consulted (empty {} args) -> compact <runtime_event name="...">content</runtime_event>
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "con_1", "name": "conversation_consulted", "arguments": "{}"}],
                },
                {"role": "tool", "synthetic": True, "callId": "con_1", "content": "Peer asked Q"},
                # Real assistant reply breaks user merging
                {"role": "assistant", "model": "ds/r1", "content": "Draft answer", "blocks": [{"type": "text", "text": "Draft answer"}]},
                # completion_settle_feedback
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "sf_1", "name": "completion_settle_feedback", "arguments": '{"bounce":1}'}],
                },
                {"role": "tool", "synthetic": True, "callId": "sf_1", "content": "Add citations"},
                # completion_output_required
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "cor_1", "name": "completion_output_required", "arguments": ""}],
                },
                {"role": "tool", "synthetic": True, "callId": "cor_1", "content": "Call submit_turn_output"},
                # multimodal tool_scheduling_results -> <runtime_event> + preserved input_image!
                {
                    "role": "assistant",
                    "synthetic": True,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "tsr_1", "name": "tool_scheduling_results", "arguments": '{"settledCount":1}'}],
                },
                {
                    "role": "tool",
                    "synthetic": True,
                    "callId": "tsr_1",
                    "content": "Screenshot ready",
                    "parts": [
                        {"type": "text", "text": "Screenshot ready"},
                        {"type": "image", "mediaType": "image/png", "data": png_b64},
                    ],
                },
            ],
        },
        target_model_key="ds/r1",
    )
    assert all(it["type"] not in ("function_call", "function_call_output", "reasoning") for it in w_syn["input"])
    assert len(w_syn["input"]) == 3
    first_user, mid_asst, second_user = w_syn["input"]
    assert first_user["role"] == "user"
    assert first_user["content"] == [
        {"type": "input_text", "text": '{"summary":"Prior work"}'},
        {
            "type": "input_text",
            "text": (
                '<runtime_event name="conversation_inbox_delivery">\n'
                '<arguments>{"from":"worker"}</arguments>\n'
                "<result>Worker finished</result>\n"
                "</runtime_event>"
            ),
        },
        {
            "type": "input_text",
            "text": '<runtime_event name="conversation_consulted">Peer asked Q</runtime_event>',
        },
    ]
    assert mid_asst == {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": "Draft answer"}],
    }
    assert second_user["role"] == "user"
    assert second_user["content"] == [
        {
            "type": "input_text",
            "text": (
                '<runtime_event name="completion_settle_feedback">\n'
                '<arguments>{"bounce":1}</arguments>\n'
                "<result>Add citations</result>\n"
                "</runtime_event>"
            ),
        },
        {
            "type": "input_text",
            "text": '<runtime_event name="completion_output_required">Call submit_turn_output</runtime_event>',
        },
        {
            "type": "input_text",
            "text": (
                '<runtime_event name="tool_scheduling_results">\n'
                '<arguments>{"settledCount":1}</arguments>\n'
                "<result>Screenshot ready</result>\n"
                "</runtime_event>"
            ),
        },
        {
            "type": "input_image",
            "image_url": f"data:image/png;base64,{png_b64}",
        },
    ]


# ---------------------------------------------------------------------------
# 4. Inbound SSE decode: all reasoning event variants, mixed summary+content, and fallbacks
# ---------------------------------------------------------------------------


def test_v0_11_1_openai_responses_sse_inbound_all_reasoning_variants_and_fallbacks():
    async def run():
        scenarios: dict[str, list[bytes]] = {
            # (a) DeepSeek reasoning_text.delta + redundant .done / output_item.done / response.completed
            "deepseek_stream": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "rs_ds_1", "type": "reasoning"},
                }),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Think "}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "step 1."}),
                _sse_frame({"type": "response.reasoning_text.done", "output_index": 0, "text": "Think step 1."}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_ds_1",
                        "type": "reasoning",
                        "summary": [],
                        "content": [{"type": "reasoning_text", "text": "Think step 1."}],
                    },
                }),
                _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "Answer"}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "rs_ds_1",
                                "type": "reasoning",
                                "summary": [],
                                "content": [{"type": "reasoning_text", "text": "Think step 1."}],
                            },
                        ],
                        "usage": {"input_tokens": 10, "output_tokens": 5},
                    },
                }),
            ],
            # (b) Mixed summary + content + encrypted_content + id
            "mixed_summary_content": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "rs_mix", "type": "reasoning", "encrypted_content": "enc_initial"},
                }),
                _sse_frame({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Short sum"}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Full CoT"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_mix",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "Short sum"}],
                        "content": [{"type": "reasoning_text", "text": "Full CoT"}],
                        "encrypted_content": "enc_final",
                    },
                }),
                _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "OK"}),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # (c) No deltas -> fallback from .done events only (NOT duplicated by output_item.done / completed)
            "done_event_fallback": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "rs_done_only", "type": "reasoning"},
                }),
                _sse_frame({"type": "response.reasoning_summary_text.done", "output_index": 0, "text": "Sum done"}),
                _sse_frame({"type": "response.reasoning_text.done", "output_index": 0, "text": "Content done"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_done_only",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "Sum done"}],
                        "content": [{"type": "reasoning_text", "text": "Content done"}],
                    },
                }),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{
                            "id": "rs_done_only",
                            "type": "reasoning",
                            "summary": [{"type": "summary_text", "text": "Sum done"}],
                            "content": [{"type": "reasoning_text", "text": "Content done"}],
                        }],
                    },
                }),
            ],
            # (d) No deltas / no .done -> fallback from response.output_item.done only
            "item_done_fallback": [
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_item_done",
                        "type": "reasoning",
                        "content": [{"type": "reasoning_text", "text": "From item.done"}],
                        "summary": [{"type": "summary_text", "text": "Sum item.done"}],
                    },
                }),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{
                            "id": "rs_item_done",
                            "type": "reasoning",
                            "content": [{"type": "reasoning_text", "text": "From item.done"}],
                            "summary": [{"type": "summary_text", "text": "Sum item.done"}],
                        }],
                    },
                }),
            ],
            # (e) Reconciled ONLY from response.completed.response.output
            "completed_only_fallback": [
                _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "Hi"}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "rs_comp_1",
                                "type": "reasoning",
                                "encrypted_content": "enc_comp_1",
                                "summary": [{"type": "summary_text", "text": "Comp sum"}],
                                "content": [{"type": "reasoning_text", "text": "Comp cot"}],
                            },
                        ],
                    },
                }),
            ],
            # (f) Official OpenAI summary_text + encrypted_content + id -> NO reasoningFormat/reasoningSummary
            "openai_summary_only": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "rs_oa_9", "type": "reasoning"},
                }),
                _sse_frame({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "OA sum"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_oa_9",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "OA sum"}],
                        "encrypted_content": "enc_oa_9",
                    },
                }),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # (g) Empty reasoning item dropped + response.incomplete reconciles reasoning
            "incomplete_and_empty": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "rs_empty", "type": "reasoning"},
                }),
                _sse_frame({
                    "type": "response.incomplete",
                    "response": {
                        "status": "incomplete",
                        "incomplete_details": {"reason": "max_output_tokens"},
                        "output": [
                            {"id": "rs_empty", "type": "reasoning", "summary": []},
                            {
                                "id": "rs_inc_1",
                                "type": "reasoning",
                                "content": [{"type": "reasoning_text", "text": "Partial thought"}],
                            },
                        ],
                    },
                }),
            ],
        }

        async def handle(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            scenario = body["input"][0]["content"][0]["text"]
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            for frame in scenarios[scenario]:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        adapter = OpenAIResponses()
        provider = {
            "id": "p",
            "type": "openai-responses",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 32000, "maxOutputTokens": 4096}],
        }

        async def collect(scenario: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            deltas: list[dict[str, Any]] = []
            res: dict[str, Any] = {}
            async for ev in adapter.stream({
                "provider": provider,
                "secret": "sk",
                "payload": {
                    "model": "m",
                    "maxOutputTokens": 1024,
                    "messages": [{"role": "user", "content": scenario}],
                },
            }):
                if ev["type"] == "delta":
                    deltas.append(ev)
                elif ev["type"] == "result":
                    res = ev
            return deltas, res

        try:
            # (a) DeepSeek stream
            d_ds, r_ds = await collect("deepseek_stream")
            assert [d["text"] for d in d_ds if d["kind"] == "reasoning"] == ["Think ", "step 1."]
            assert r_ds["blocks"] == [
                {
                    "type": "reasoning",
                    "text": "Think step 1.",
                    "reasoningFormat": "content",
                    "reasoningId": "rs_ds_1",
                },
                {"type": "text", "text": "Answer"},
            ]

            # (b) Mixed summary + content
            d_mix, r_mix = await collect("mixed_summary_content")
            assert [d["text"] for d in d_mix if d["kind"] == "reasoning"] == ["Short sum", "Full CoT"]
            assert r_mix["blocks"] == [
                {
                    "type": "reasoning",
                    "text": "Full CoT",
                    "reasoningFormat": "content",
                    "reasoningSummary": "Short sum",
                    "encryptedContent": "enc_final",
                    "reasoningId": "rs_mix",
                },
                {"type": "text", "text": "OK"},
            ]

            # (c) .done event fallback — emitted once, not duplicated
            d_done, r_done = await collect("done_event_fallback")
            assert [d["text"] for d in d_done if d["kind"] == "reasoning"] == ["Sum done", "Content done"]
            assert r_done["blocks"] == [{
                "type": "reasoning",
                "text": "Content done",
                "reasoningFormat": "content",
                "reasoningSummary": "Sum done",
                "reasoningId": "rs_done_only",
            }]

            # (d) output_item.done fallback — emitted once, not duplicated
            d_item, r_item = await collect("item_done_fallback")
            assert [d["text"] for d in d_item if d["kind"] == "reasoning"] == ["Sum item.done", "From item.done"]
            assert r_item["blocks"] == [{
                "type": "reasoning",
                "text": "From item.done",
                "reasoningFormat": "content",
                "reasoningSummary": "Sum item.done",
                "reasoningId": "rs_item_done",
            }]

            # (e) response.completed fallback
            d_comp, r_comp = await collect("completed_only_fallback")
            assert [d["text"] for d in d_comp if d["kind"] == "reasoning"] == ["Comp sum", "Comp cot"]
            assert r_comp["blocks"] == [
                {"type": "text", "text": "Hi"},
                {
                    "type": "reasoning",
                    "text": "Comp cot",
                    "reasoningFormat": "content",
                    "reasoningSummary": "Comp sum",
                    "encryptedContent": "enc_comp_1",
                    "reasoningId": "rs_comp_1",
                },
            ]

            # (f) Official OpenAI summary only
            d_oa, r_oa = await collect("openai_summary_only")
            assert [d["text"] for d in d_oa if d["kind"] == "reasoning"] == ["OA sum"]
            assert r_oa["blocks"] == [{
                "type": "reasoning",
                "text": "OA sum",
                "encryptedContent": "enc_oa_9",
                "reasoningId": "rs_oa_9",
            }]

            # (g) Empty reasoning item dropped + incomplete reconciled
            d_inc, r_inc = await collect("incomplete_and_empty")
            assert r_inc["stop"] == "length"
            assert [d["text"] for d in d_inc if d["kind"] == "reasoning"] == ["Partial thought"]
            assert r_inc["blocks"] == [{
                "type": "reasoning",
                "text": "Partial thought",
                "reasoningFormat": "content",
                "reasoningId": "rs_inc_1",
            }]
        finally:
            await adapter.close()
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. End-to-end strict DeepSeek /v1/responses HTTP SSE loop:
#    reasoning_text replay + Layer 7 notices + SettleGate synthetic bounce +
#    post_event inbox + D8 sideband(tools_mode="disabled") + cross-model switch + cold reopen
# ---------------------------------------------------------------------------


def test_v0_11_1_end_to_end_deepseek_reasoning_loop_layer7_synthetic_cold_reopen_and_d8_sideband(tmp_path: Path):
    async def run():
        seen_bodies: list[dict[str, Any]] = []
        synthetic_tool_names = {
            "task_board_notice",
            "tool_changes_notice",
            "completion_settle_feedback",
            "completion_output_required",
            "conversation_inbox_delivery",
            "conversation_consulted",
            "compacted_context_anchor",
            "tool_scheduling_results",
        }

        async def handle_strict_responses(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            seen_bodies.append(body)
            inp = body["input"]

            # Strict DeepSeek /v1/responses invariants -> reject with HTTP 400 on ANY violation!
            for idx, item in enumerate(inp):
                if item.get("type") == "function_call":
                    if item.get("name") in synthetic_tool_names:
                        return web.json_response(
                            {"error": {"type": "invalid_request_error", "message": f"synthetic fc leaked: {item['name']}"}},
                            status=400,
                        )
                    # On DeepSeek thinking model, every real function_call MUST be preceded by reasoning_text!
                    if body["model"] == "deepseek-reasoner":
                        prev_reasoning = None
                        for back in range(idx - 1, -1, -1):
                            t = inp[back].get("type")
                            if t == "reasoning":
                                prev_reasoning = inp[back]
                                break
                            if t in ("message", "function_call_output") and inp[back].get("role") == "user":
                                break
                        if prev_reasoning is None or not prev_reasoning.get("content"):
                            return web.json_response(
                                {"error": {"type": "invalid_request_error", "message": "Missing reasoning_text before function_call"}},
                                status=400,
                            )
                if item.get("type") == "reasoning" and "encrypted_content" not in item and "id" in item:
                    return web.json_response(
                        {"error": {"type": "invalid_request_error", "message": "Unencrypted reasoning item must not carry id"}},
                        status=400,
                    )

            # Sideband tools_mode="disabled" has no "tools" -> must have ZERO fc/fco items
            # AND ZERO orphaned reasoning items paired with folded `[tool_call ...]` messages!
            if "tools" not in body:
                if any(it.get("type") in ("function_call", "function_call_output") for it in inp):
                    return web.json_response(
                        {"error": {"type": "invalid_request_error", "message": "Tool item leaked in disabled mode"}},
                        status=400,
                    )
                for idx, it in enumerate(inp):
                    if it.get("type") == "reasoning":
                        nxt = inp[idx + 1] if idx + 1 < len(inp) else None
                        nxt_text = ""
                        if isinstance(nxt, dict) and nxt.get("role") == "assistant":
                            nxt_text = "".join(c.get("text", "") for c in (nxt.get("content") or ()))
                        if "[tool_call " in nxt_text:
                            return web.json_response(
                                {"error": {"type": "invalid_request_error", "message": "Orphaned reasoning before folded tool_call"}},
                                status=400,
                            )

            call_idx = len(seen_bodies)
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)

            if call_idx == 1:
                # Step 1: DeepSeek emits reasoning_text + calls lookup tool
                frames = [
                    _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_step1", "type": "reasoning"}}),
                    _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Step 1: call lookup."}),
                    _sse_frame({
                        "type": "response.output_item.done",
                        "output_index": 0,
                        "item": {
                            "id": "rs_step1",
                            "type": "reasoning",
                            "summary": [],
                            "content": [{"type": "reasoning_text", "text": "Step 1: call lookup."}],
                        },
                    }),
                    _sse_frame({
                        "type": "response.output_item.added",
                        "output_index": 1,
                        "item": {"id": "fc_1", "type": "function_call", "call_id": "call_lk_1", "name": "lookup", "arguments": '{"k":"alpha"}'},
                    }),
                    _sse_frame({
                        "type": "response.output_item.done",
                        "output_index": 1,
                        "item": {"id": "fc_1", "type": "function_call", "call_id": "call_lk_1", "name": "lookup", "arguments": '{"k":"alpha"}'},
                    }),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 50, "output_tokens": 20}}}),
                ]
            elif call_idx == 2:
                # Step 2: DeepSeek emits reasoning_text + draft answer (will be bounced by SettleGate!)
                frames = [
                    _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_step2", "type": "reasoning"}}),
                    _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Step 2: drafting answer."}),
                    _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "Draft v1"}),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 80, "output_tokens": 15}}}),
                ]
            elif call_idx == 3:
                # Step 3 (after completion_settle_feedback synthetic bounce!): emits final settled answer
                frames = [
                    _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_step3", "type": "reasoning"}}),
                    _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Step 3: finalizing after feedback."}),
                    _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "Final verified answer"}),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 110, "output_tokens": 18}}}),
                ]
            elif call_idx == 4:
                # Step 4: sideband(tools_mode="disabled") probe!
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "sideband-ok"}),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 90, "output_tokens": 6}}}),
                ]
            else:
                # Step 5: cross-model switch to oa/gpt-5 with effort="none" + post_event inbox
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "switched-oa-ok"}),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 95, "output_tokens": 6}}}),
                ]

            for frame in frames:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle_strict_responses)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        bounces = {"count": 0}

        def settle_hook(_ctx: Any) -> dict[str, Any]:
            if bounces["count"] == 0:
                bounces["count"] += 1
                return {"action": "continue", "feedback": "Please provide final verified answer."}
            return {"action": "settle"}

        try:
            lookup = define_tool(
                name="lookup",
                description="Lookup key",
                parameters={"type": "object", "required": ["k"], "properties": {"k": {"type": "string"}}},
                execute=lambda args, _ctx: {"found": args["k"]},
            )
            extra_dyn = define_tool(
                name="dyn_ping",
                kind="mcp",
                description="Dynamic ping",
                parameters={"type": "object", "properties": {}},
                execute=lambda _a, _c: {"pong": True},
            )
            providers = [
                {
                    "id": "ds",
                    "type": "openai-responses",
                    "baseUrl": f"http://127.0.0.1:{port}/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "ds-key"},
                    "models": [{
                        "id": "reasoner",
                        "wireModelId": "deepseek-reasoner",
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                        "reasoningEfforts": ["low", "high"],
                    }],
                },
                {
                    "id": "oa",
                    "type": "openai-responses",
                    "baseUrl": f"http://127.0.0.1:{port}/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "oa-key"},
                    "models": [{
                        "id": "gpt-5",
                        "wireModelId": "gpt-5",
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                        "reasoningEfforts": ["none", "high"],
                    }],
                },
            ]
            prof = define_profile(
                id="main",
                instructions="DeepSeek + OpenAI test profile.",
                models={"default": "ds/reasoner", "allowed": ["ds/reasoner", "oa/gpt-5"], "defaultEffort": "high"},
                tools=["lookup"],
                tool_pool={"mode": "dynamic", "groups": ["mcp:*"], "dynamicDelivery": "eager"},
                task_board={"requireCleanOnSettle": False},
                completion={"mode": "open", "onBeforeSettle": settle_hook},
            )
            srv = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=providers,
                registered_tools=[lookup],
                resolve_credential=lambda _ref: "sk-test",
            )
            try:
                sess = await srv.create_session(
                    session_id="ds-e2e",
                    profile_id="main",
                    initial_tasks=[{"id": "t1", "title": "Verify lookup", "status": "pending"}],
                )

                await sess.submit("Look up alpha")
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["status"] == "completed"
                assert sess.turns("main")[-1]["output"] == "Final verified answer"

                # Step 1: initial task_board_notice merged into first user message!
                r1_in = seen_bodies[0]["input"]
                assert len(r1_in) == 1 and r1_in[0]["role"] == "user"
                assert any("<task_board" in p["text"] for p in r1_in[0]["content"])

                # Step 2: DeepSeek reasoning_text replayed cleanly (no `id`) before function_call + function_call_output
                r2_in = seen_bodies[1]["input"]
                r2_reason = [i for i in r2_in if i["type"] == "reasoning"]
                assert r2_reason == [{
                    "type": "reasoning",
                    "summary": [],
                    "content": [{"type": "reasoning_text", "text": "Step 1: call lookup."}],
                }]

                # Step 3: SettleGate completion_settle_feedback projected as <runtime_event> on wire (zero synthetic fc!)
                r3_in = seen_bodies[2]["input"]
                assert any(
                    it.get("role") == "user"
                    and any('<runtime_event name="completion_settle_feedback">' in p.get("text", "") for p in it["content"])
                    for it in r3_in
                )

                # Step 4 (D8): sideband(tools_mode="disabled") succeeds with HTTP 200 (zero orphaned reasoning!)
                # Verify fold_tool_history_to_text stripped reasoning from folded tool-calling assistant Step 1
                probe = await sess.conversations.foreground().probe(prompt="Summarize status", tools_mode="disabled")
                assert probe["text"] == "sideband-ok"
                r4 = seen_bodies[3]
                assert "tools" not in r4 and "tool_choice" not in r4
                assert all(it.get("type") not in ("function_call", "function_call_output") for it in r4["input"])
                r4_reasoning_texts = [
                    c.get("text", "")
                    for it in r4["input"]
                    if it.get("type") == "reasoning"
                    for c in (it.get("content") or ())
                ]
                assert "Step 1: call lookup." not in r4_reasoning_texts

                # Step 5: live tool_changes_notice + post_event inbox + cross-model hot-switch to oa/gpt-5 with effort="none"
                upd = await srv.update_surface(
                    tool_groups={"mcp:ext": ToolGroupUpdate(tools=[extra_dyn], delivery="eager")},
                )
                await upd["retired"]
                await sess.post_event(
                    source="ci",
                    content="build green",
                    data={"status": "green"},
                    wake="never",
                )
                await sess.directive(
                    "followUp",
                    [
                        {"type": "model", "model": "oa/gpt-5"},
                        {"type": "effort", "effort": "none"},
                        {"type": "message", "content": "Confirm CI status"},
                    ],
                )
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["output"] == "switched-oa-ok"
                r5 = seen_bodies[4]
                assert r5["reasoning"] == {"effort": "none"}
                assert "include" not in r5
                assert [it for it in r5["input"] if it["type"] == "reasoning"] == []
                assert any(
                    it.get("role") == "user"
                    and any('<runtime_event name="conversation_inbox_delivery">' in p.get("text", "") for p in it["content"])
                    for it in r5["input"]
                )
                assert any(
                    it.get("role") == "user"
                    and any("<tool_changes" in p.get("text", "") for p in it["content"])
                    for it in r5["input"]
                )

                await sess.close()

                # Cold reopen: verify persistent journal STILL has intact synthetic pairs AND reasoningFormat/reasoningId!
                reopened = await srv.open_session("ds-e2e")
                try:
                    msgs = reopened.messages("main")
                    first_real_asst = next(
                        m for m in msgs
                        if m["role"] == "assistant" and m.get("synthetic") is not True
                    )
                    assert first_real_asst["model"] == "ds/reasoner"
                    assert first_real_asst["blocks"][0] == {
                        "type": "reasoning",
                        "text": "Step 1: call lookup.",
                        "reasoningFormat": "content",
                        "reasoningId": "rs_step1",
                    }
                    # Persistent journal was NEVER mutated by wire projection: synthetic pairs intact!
                    syn_names = {
                        tc["name"]
                        for m in msgs
                        if m["role"] == "assistant" and m.get("synthetic") is True
                        for tc in (m.get("toolCalls") or ())
                    }
                    assert "completion_settle_feedback" in syn_names
                    assert "conversation_inbox_delivery" in syn_names
                finally:
                    await reopened.close()
            finally:
                await srv.close()
        finally:
            await runner.cleanup()

    asyncio.run(run())


def test_v0_11_1_d8_fold_tool_history_strips_reasoning_on_folded_assistants():
    # Folded assistant (with toolCalls) MUST drop type=="reasoning" blocks so openai-responses never replays orphans;
    # non-folded assistant (no toolCalls) remains untouched.
    msgs = [
        {"role": "user", "content": "run"},
        {
            "role": "assistant",
            "model": "oa/gpt-5",
            "content": "Calling tool.",
            "blocks": [
                {
                    "type": "reasoning",
                    "text": "Plan tool call",
                    "reasoningId": "rs_1",
                    "encryptedContent": "enc_1",
                },
                {
                    "type": "reasoning",
                    "text": "DeepSeek cot",
                    "reasoningFormat": "content",
                },
            ],
            "toolCalls": [{"id": "c1", "name": "ping", "arguments": "{}"}],
        },
        {"role": "tool", "callId": "c1", "content": "pong"},
        {
            "role": "assistant",
            "model": "oa/gpt-5",
            "content": "All done.",
            "blocks": [
                {
                    "type": "reasoning",
                    "text": "Final check",
                    "reasoningId": "rs_2",
                    "encryptedContent": "enc_2",
                },
                {"type": "text", "text": "All done."},
            ],
        },
    ]
    folded = fold_tool_history_to_text(msgs)
    folded_asst = folded[1]
    assert "toolCalls" not in folded_asst
    assert all(b["type"] != "reasoning" for b in folded_asst["blocks"])
    assert folded_asst["blocks"] == [
        {"type": "text", "text": "Calling tool."},
        {"type": "text", "text": "[tool_call name=ping id=c1] {}"},
    ]
    # Pure text assistant without toolCalls keeps its paired reasoning block
    assert folded[3]["blocks"][0]["type"] == "reasoning"

    # Wire check: folded assistant emits ZERO reasoning/function_call/function_call_output items
    wire = resp_wire_input(
        {"maxOutputTokens": 1024, "messages": folded[:3]},
        target_model_key="oa/gpt-5",
    )
    assert all(it["type"] not in ("reasoning", "function_call", "function_call_output") for it in wire["input"])


def test_v0_11_1_openai_responses_semantic_limit_on_fallback_and_item_shapes():
    async def run():
        from solaris_agent import ModelError

        async def handle(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            mode = body["input"][0]["content"][0]["text"]
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            if mode == "string_parts":
                frames = [
                    _sse_frame({
                        "type": "response.output_item.done",
                        "output_index": 0,
                        "item": {
                            "id": "rs_str",
                            "type": "reasoning",
                            "summary": [{"text": "Plain summary"}],
                            "content": [{"text": "Plain reasoning"}],
                        },
                    }),
                    _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
                ]
            else:
                # Exceeds 1 MiB semantic limit floor via 4 fallback reasoning_text.done frames (each < 1 MiB frame cap)
                frames = [
                    _sse_frame({
                        "type": "response.reasoning_text.done",
                        "output_index": idx,
                        "text": "X" * 300_000,
                    })
                    for idx in range(4)
                ]
                frames.append(_sse_frame({"type": "response.completed", "response": {"status": "completed"}}))
            for frame in frames:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        adapter = OpenAIResponses()
        provider = {
            "id": "p",
            "type": "openai-responses",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 4096, "maxOutputTokens": 64}],
        }
        try:
            res: dict[str, Any] = {}
            async for ev in adapter.stream({
                "provider": provider,
                "secret": "sk",
                "payload": {
                    "model": "m",
                    "maxOutputTokens": 64,
                    "messages": [{"role": "user", "content": "string_parts"}],
                },
            }):
                if ev["type"] == "result":
                    res = ev
            assert res["blocks"] == [{
                "type": "reasoning",
                "text": "Plain reasoning",
                "reasoningFormat": "content",
                "reasoningSummary": "Plain summary",
                "reasoningId": "rs_str",
            }]

            with pytest.raises(ModelError) as exc_info:
                async for _ in adapter.stream({
                    "provider": provider,
                    "secret": "sk",
                    "payload": {
                        "model": "m",
                        "maxOutputTokens": 64,
                        "messages": [{"role": "user", "content": "overflow"}],
                    },
                }):
                    pass
            assert exc_info.value.code == "model-output-too-large"
        finally:
            await adapter.close()
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 8. Independent Review Regressions: P1-1, P1-2, P1-3, P2-1, P2-2 + Anthropic D6 guard
# ---------------------------------------------------------------------------


def test_v0_11_1_review_regressions_empty_deltas_interleaved_ids_fc_reconcile_message_fallback_and_origin():
    async def run():
        from solaris_agent import ModelError
        from solaris_agent.llm.anthropic_messages import AnthropicMessages

        seen_resp_bodies: list[dict[str, Any]] = []
        seen_anth_bodies: list[dict[str, Any]] = []

        resp_scenarios: dict[str, list[bytes]] = {
            # P1-1(a): empty reasoning_text.delta("") followed by .done fallback
            "empty_delta_then_done": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_e1", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": ""}),
                _sse_frame({"type": "response.reasoning_text.done", "output_index": 0, "text": "Recovered CoT"}),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # P1-1(b): empty reasoning_summary_text.delta("") followed by output_item.done fallback
            "empty_summary_delta_then_item_done": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_e2", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": ""}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_e2",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "Recovered summary"}],
                        "encrypted_content": "enc_e2",
                    },
                }),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # P1-1(c): empty reasoning_text.delta("") followed by response.completed fallback
            "empty_delta_then_completed": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_e3", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": ""}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{
                            "id": "rs_e3",
                            "type": "reasoning",
                            "content": [{"type": "reasoning_text", "text": "From completed"}],
                        }],
                    },
                }),
            ],
            # P1-1(d): empty reasoning_text.delta("") paired with non-empty reasoning_summary_text.delta
            # MUST NOT produce reasoningFormat="content" with empty text!
            "empty_content_delta_with_summary": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_oa_keep", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": ""}),
                _sse_frame({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Pure summary"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "id": "rs_oa_keep",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "Pure summary"}],
                        "encrypted_content": "enc_oa_keep",
                    },
                }),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # P1-2: two interleaved reasoning items (0 & 2) + high output_index (200);
            # output_item.done omits output_index and identifies item 2 solely via item.id
            "interleaved_reasoning_item_id": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_a", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "First item"}),
                _sse_frame({"type": "response.output_item.added", "output_index": 2, "item": {"id": "rs_b", "type": "reasoning"}}),
                _sse_frame({"type": "response.output_item.added", "output_index": 200, "item": {"id": "rs_high", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 200, "delta": "High index item"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "item": {
                        "id": "rs_b",
                        "type": "reasoning",
                        "content": [{"type": "reasoning_text", "text": "Second item via id"}],
                        "encrypted_content": "enc_b",
                    },
                }),
                _sse_frame({
                    "type": "response.output_item.done",
                    "item": {
                        "id": "rs_a",
                        "type": "reasoning",
                        "encrypted_content": "enc_a",
                    },
                }),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # P1-3(a): toolChoice == "none" rejects function_call in response.completed fallback
            "tool_choice_none_completed": [
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{
                            "type": "function_call",
                            "id": "fc_bad_1",
                            "call_id": "call_bad_1",
                            "name": "forbidden",
                            "arguments": "{}",
                        }],
                    },
                }),
            ],
            # P1-3(b): toolChoice == "none" rejects function_call in response.incomplete (finish == "length")
            "tool_choice_none_incomplete": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "fc_inc_1", "type": "function_call", "call_id": "call_inc_1", "name": "forbidden"},
                }),
                _sse_frame({"type": "response.function_call_arguments.delta", "output_index": 0, "delta": '{"x":'}),
                _sse_frame({
                    "type": "response.incomplete",
                    "response": {
                        "status": "incomplete",
                        "incomplete_details": {"reason": "max_output_tokens"},
                    },
                }),
            ],
            # P1-3(c): unindexed function_call streamed before response.completed [reasoning, function_call]
            "unindexed_fc_reconcile": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "item": {"type": "function_call", "call_id": "call_unidx_1", "name": "lookup"},
                }),
                _sse_frame({"type": "response.function_call_arguments.delta", "delta": '{"k":"v"}'}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "rs_unidx",
                                "type": "reasoning",
                                "content": [{"type": "reasoning_text", "text": "Look up v"}],
                            },
                            {
                                "id": "fc_unidx_item",
                                "type": "function_call",
                                "call_id": "call_unidx_1",
                                "name": "lookup",
                                "arguments": '{"k":"v"}',
                            },
                        ],
                    },
                }),
            ],
            # P1-3(d): > 64 function_calls via response.completed rejected cleanly
            "too_many_calls_completed": [
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "type": "function_call",
                                "id": f"fc_{i}",
                                "call_id": f"call_{i}",
                                "name": "f",
                                "arguments": "{}",
                            }
                            for i in range(65)
                        ],
                    },
                }),
            ],
            # P2-1(a): non-delta response.completed delivers message alongside reasoning
            "completed_message_and_reasoning": [
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "rs_m1",
                                "type": "reasoning",
                                "content": [{"type": "reasoning_text", "text": "Think first"}],
                            },
                            {
                                "id": "msg_m1",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "Hello from completed"}],
                            },
                        ],
                    },
                }),
            ],
            # P2-1(b): output_item.done message fallback emits delta once and is NOT duplicated by response.completed
            "item_done_message_not_duplicated": [
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 1,
                    "item": {
                        "id": "msg_m2",
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "Hello from item.done"}],
                    },
                }),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {"id": "rs_m2", "type": "reasoning", "summary": []},
                            {
                                "id": "msg_m2",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "Hello from item.done"}],
                            },
                        ],
                    },
                }),
            ],
            # P2-1(c): unindexed output_text.delta NOT duplicated by response.completed [reasoning, message]
            "unindexed_text_delta_not_duplicated": [
                _sse_frame({"type": "response.output_text.delta", "delta": "Streamed unindexed"}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {"id": "rs_m3", "type": "reasoning", "summary": []},
                            {
                                "id": "msg_m3",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "Streamed unindexed"}],
                            },
                        ],
                    },
                }),
            ],
            # P2-2: direct call with entry=None still derives target_model_key
            "origin_check": [
                _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "ok"}),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
        }

        async def handle_resp(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            seen_resp_bodies.append(body)
            scenario = body["input"][0]["content"][0]["text"]
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            for frame in resp_scenarios[scenario]:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        async def handle_anth(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            seen_anth_bodies.append(body)
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            frames = [
                _sse_frame({"type": "message_start", "message": {"id": "m1", "usage": {"input_tokens": 5}}}, event="message_start"),
                # D6 guard: empty redacted_thinking data="" must NEVER produce redactedData="" or empty reasoning block!
                _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "redacted_thinking", "data": ""}}, event="content_block_start"),
                _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                _sse_frame({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}, event="content_block_start"),
                _sse_frame({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "anth-ok"}}, event="content_block_delta"),
                _sse_frame({"type": "content_block_stop", "index": 1}, event="content_block_stop"),
                _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}, event="message_delta"),
                _sse_frame({"type": "message_stop"}, event="message_stop"),
            ]
            for frame in frames:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle_resp)
        app.router.add_post("/v1/messages", handle_anth)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        resp_adapter = OpenAIResponses()
        anth_adapter = AnthropicMessages()
        resp_provider = {
            "id": "p",
            "type": "openai-responses",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 32000, "maxOutputTokens": 4096}],
        }

        async def run_resp(
            scenario: str,
            *,
            extra_payload: dict[str, Any] | None = None,
            provider_override: dict[str, Any] | None = None,
        ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
            deltas: list[dict[str, Any]] = []
            res: dict[str, Any] = {}
            payload: dict[str, Any] = {
                "model": "m",
                "maxOutputTokens": 1024,
                "messages": [{"role": "user", "content": scenario}],
            }
            if extra_payload:
                payload.update(extra_payload)
            async for ev in resp_adapter.stream({
                "provider": provider_override or resp_provider,
                "secret": "sk",
                "payload": payload,
            }):
                if ev["type"] == "delta":
                    deltas.append(ev)
                elif ev["type"] == "result":
                    res = ev
            return deltas, res

        try:
            # P1-1(a)-(d)
            d1, r1 = await run_resp("empty_delta_then_done")
            assert [d["text"] for d in d1 if d["kind"] == "reasoning"] == ["Recovered CoT"]
            assert r1["blocks"] == [{
                "type": "reasoning",
                "text": "Recovered CoT",
                "reasoningFormat": "content",
                "reasoningId": "rs_e1",
            }]

            d2, r2 = await run_resp("empty_summary_delta_then_item_done")
            assert [d["text"] for d in d2 if d["kind"] == "reasoning"] == ["Recovered summary"]
            assert r2["blocks"] == [{
                "type": "reasoning",
                "text": "Recovered summary",
                "encryptedContent": "enc_e2",
                "reasoningId": "rs_e2",
            }]

            d3, r3 = await run_resp("empty_delta_then_completed")
            assert [d["text"] for d in d3 if d["kind"] == "reasoning"] == ["From completed"]
            assert r3["blocks"] == [{
                "type": "reasoning",
                "text": "From completed",
                "reasoningFormat": "content",
                "reasoningId": "rs_e3",
            }]

            d4, r4 = await run_resp("empty_content_delta_with_summary")
            assert [d["text"] for d in d4 if d["kind"] == "reasoning"] == ["Pure summary"]
            assert r4["blocks"] == [{
                "type": "reasoning",
                "text": "Pure summary",
                "encryptedContent": "enc_oa_keep",
                "reasoningId": "rs_oa_keep",
            }]
            assert "reasoningFormat" not in r4["blocks"][0]
            assert "reasoningSummary" not in r4["blocks"][0]

            # P1-2: interleaved reasoning items + high output_index >= 128
            _, r_int = await run_resp("interleaved_reasoning_item_id")
            assert r_int["blocks"] == [
                {
                    "type": "reasoning",
                    "text": "First item",
                    "reasoningFormat": "content",
                    "encryptedContent": "enc_a",
                    "reasoningId": "rs_a",
                },
                {
                    "type": "reasoning",
                    "text": "High index item",
                    "reasoningFormat": "content",
                    "reasoningId": "rs_high",
                },
                {
                    "type": "reasoning",
                    "text": "Second item via id",
                    "reasoningFormat": "content",
                    "encryptedContent": "enc_b",
                    "reasoningId": "rs_b",
                },
            ]

            # P1-3(a)-(b): toolChoice == "none" rejects function_call on BOTH completed AND incomplete!
            for sc in ("tool_choice_none_completed", "tool_choice_none_incomplete"):
                with pytest.raises(ModelError) as exc_tc:
                    await run_resp(sc, extra_payload={"toolChoice": "none"})
                assert exc_tc.value.code == "invalid-stream"

            # P1-3(c): unindexed function_call merges with response.completed [reasoning, function_call]
            _, r_unidx = await run_resp("unindexed_fc_reconcile")
            assert r_unidx["stop"] == "tools"
            assert r_unidx["toolCalls"] == [{"id": "call_unidx_1", "name": "lookup", "arguments": '{"k":"v"}'}]
            assert r_unidx["blocks"] == [{
                "type": "reasoning",
                "text": "Look up v",
                "reasoningFormat": "content",
                "reasoningId": "rs_unidx",
            }]

            # P1-3(d): > 64 calls rejected
            with pytest.raises(ModelError) as exc_cap:
                await run_resp("too_many_calls_completed")
            assert exc_cap.value.code == "invalid-stream"

            # P2-1(a)-(c): response.completed & output_item.done message fallbacks + unindexed delta dedup
            dm1, rm1 = await run_resp("completed_message_and_reasoning")
            assert [(d["kind"], d["text"]) for d in dm1] == [
                ("reasoning", "Think first"),
                ("text", "Hello from completed"),
            ]
            assert rm1["text"] == "Hello from completed"
            assert rm1["blocks"] == [
                {
                    "type": "reasoning",
                    "text": "Think first",
                    "reasoningFormat": "content",
                    "reasoningId": "rs_m1",
                },
                {"type": "text", "text": "Hello from completed"},
            ]

            dm2, rm2 = await run_resp("item_done_message_not_duplicated")
            assert [(d["kind"], d["text"]) for d in dm2] == [("text", "Hello from item.done")]
            assert rm2["text"] == "Hello from item.done"
            assert rm2["blocks"] == [{"type": "text", "text": "Hello from item.done"}]

            dm3, rm3 = await run_resp("unindexed_text_delta_not_duplicated")
            assert [(d["kind"], d["text"]) for d in dm3] == [("text", "Streamed unindexed")]
            assert rm3["text"] == "Streamed unindexed"
            assert rm3["blocks"] == [{"type": "text", "text": "Streamed unindexed"}]

            # P2-2: direct stream() with entry=None (unmatched catalog model) STILL enforces strict target_model_key!
            seen_resp_bodies.clear()
            unmatched_resp_prov = {
                "id": "oa",
                "type": "openai-responses",
                "baseUrl": f"http://127.0.0.1:{port}/v1",
                "auth": {"scheme": "bearer", "credentialRef": "k"},
                "models": [],  # entry resolves to None!
            }
            await run_resp(
                "origin_check",
                provider_override=unmatched_resp_prov,
                extra_payload={
                    "model": "gpt-5",
                    "messages": [
                        {"role": "user", "content": "origin_check"},
                        {
                            "role": "assistant",
                            "model": "other/model",
                            "content": "foreign",
                            "blocks": [
                                {"type": "reasoning", "text": "foreign", "encryptedContent": "enc_foreign", "reasoningId": "rs_f"},
                                {"type": "text", "text": "foreign"},
                            ],
                        },
                        {
                            "role": "assistant",
                            "model": "oa/gpt-5",
                            "content": "native",
                            "blocks": [
                                {"type": "reasoning", "text": "native", "encryptedContent": "enc_native", "reasoningId": "rs_n"},
                                {"type": "text", "text": "native"},
                            ],
                        },
                    ],
                },
            )
            assert [it for it in seen_resp_bodies[0]["input"] if it["type"] == "reasoning"] == [{
                "type": "reasoning",
                "id": "rs_n",
                "summary": [{"type": "summary_text", "text": "native"}],
                "encrypted_content": "enc_native",
            }]

            # P2-2 + D6 guard on AnthropicMessages (entry=None origin enforcement + empty redacted_thinking data="")
            unmatched_anth_prov = {
                "id": "anth",
                "type": "anthropic-messages",
                "baseUrl": f"http://127.0.0.1:{port}/v1",
                "auth": {"scheme": "x-api-key", "credentialRef": "k"},
                "models": [],  # entry resolves to None!
            }
            anth_res: dict[str, Any] = {}
            async for ev in anth_adapter.stream({
                "provider": unmatched_anth_prov,
                "secret": "sk",
                "payload": {
                    "model": "claude-sonnet",
                    "maxOutputTokens": 4096,
                    "messages": [
                        {"role": "user", "content": "hi"},
                        {
                            "role": "assistant",
                            "model": "other/claude",
                            "content": "foreign",
                            "blocks": [
                                {"type": "reasoning", "text": "foreign", "signature": "sig_foreign"},
                                {"type": "text", "text": "foreign"},
                            ],
                        },
                        {"role": "user", "content": "next"},
                        {
                            "role": "assistant",
                            "model": "anth/claude-sonnet",
                            "content": "native",
                            "blocks": [
                                {"type": "reasoning", "text": "native", "signature": "sig_native"},
                                {"type": "text", "text": "native"},
                            ],
                        },
                        {"role": "user", "content": "go"},
                    ],
                },
            }):
                if ev["type"] == "result":
                    anth_res = ev
            # Foreign thinking stripped; native anth/claude-sonnet thinking preserved despite entry=None!
            anth_asst_msgs = [m for m in seen_anth_bodies[0]["messages"] if m["role"] == "assistant"]
            assert all(b["type"] != "thinking" for b in anth_asst_msgs[0]["content"])
            assert anth_asst_msgs[1]["content"][0] == {
                "type": "thinking",
                "thinking": "native",
                "signature": "sig_native",
            }
            # D6 guard: empty redacted_thinking data="" never creates redactedData="" or empty reasoning block
            assert anth_res["blocks"] == [{"type": "text", "text": "anth-ok"}]
        finally:
            await resp_adapter.close()
            await anth_adapter.close()
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 9. Round-2 Review Regression (R2-P1-1): unindexed distinct item.ids,
#    response.completed slot collisions, and interleaved encrypted-only order
# ---------------------------------------------------------------------------


def test_v0_11_1_r2_p1_1_unindexed_distinct_ids_completed_slot_collisions_and_interleaved_encrypted():
    async def run():
        scenarios: dict[str, list[bytes]] = {
            # (1) Two unindexed reasoning items (rs_1, rs_2) + two unindexed function_calls (fc_1, fc_2)
            "unindexed_distinct_ids": [
                _sse_frame({"type": "response.output_item.added", "item": {"id": "rs_1", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "item_id": "rs_1", "delta": "Thought 1"}),
                _sse_frame({"type": "response.output_item.added", "item": {"id": "rs_2", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "item_id": "rs_2", "delta": "Thought 2"}),
                _sse_frame({
                    "type": "response.output_item.added",
                    "item": {"id": "fc_1", "type": "function_call", "call_id": "call_1", "name": "tool_a"},
                }),
                _sse_frame({"type": "response.function_call_arguments.delta", "item_id": "fc_1", "delta": '{"a":1}'}),
                _sse_frame({
                    "type": "response.output_item.added",
                    "item": {"id": "fc_2", "type": "function_call", "call_id": "call_2", "name": "tool_b"},
                }),
                _sse_frame({"type": "response.function_call_arguments.delta", "item_id": "fc_2", "delta": '{"b":2}'}),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
            # (2a) response.completed slot 0 collision: unstreamed reasoning at output[0] while slot 0 holds streamed fc
            "collide_reasoning_over_fc": [
                _sse_frame({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {"id": "fc_slot0", "type": "function_call", "call_id": "c_slot0", "name": "run"},
                }),
                _sse_frame({"type": "response.function_call_arguments.delta", "output_index": 0, "delta": '{"ok":true}'}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "rs_at_0",
                                "type": "reasoning",
                                "content": [{"type": "reasoning_text", "text": "Unstreamed reasoning at 0"}],
                            },
                            {
                                "id": "fc_slot0",
                                "type": "function_call",
                                "call_id": "c_slot0",
                                "name": "run",
                                "arguments": '{"ok":true}',
                            },
                        ],
                    },
                }),
            ],
            # (2b) response.completed slot 0 collision: unstreamed function_call at output[0] while slot 0 holds streamed reasoning
            "collide_fc_over_reasoning": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_slot0", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Streamed reasoning at 0"}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "fc_at_0",
                                "type": "function_call",
                                "call_id": "c_at_0",
                                "name": "fetch",
                                "arguments": '{"id":9}',
                            },
                        ],
                    },
                }),
            ],
            # (2c) response.completed slot 0 collision: unstreamed message at output[0] while slot 0 holds streamed reasoning,
            #      plus unindexed item_id text delta NOT falsely setting saw_unindexed_text_delta!
            "collide_message_over_reasoning_and_item_id_text": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_m0", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "Think m0"}),
                _sse_frame({"type": "response.output_text.delta", "item_id": "msg_streamed", "delta": "Part 1. "}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [
                            {
                                "id": "msg_unstreamed_at_0",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "Part 2."}],
                            },
                            {
                                "id": "msg_streamed",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "output_text", "text": "Part 1. "}],
                            },
                        ],
                    },
                }),
            ],
            # (2d) Anonymous reasoning delta at slot 0 reconciled with id + encrypted_content at response.completed[0] (NO false collision!)
            "anon_reasoning_reconciles_no_collision": [
                _sse_frame({"type": "response.reasoning_text.delta", "delta": "Anon CoT"}),
                _sse_frame({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "output": [{
                            "id": "rs_anon_resolved",
                            "type": "reasoning",
                            "encrypted_content": "enc_anon",
                            "content": [{"type": "reasoning_text", "text": "Anon CoT"}],
                        }],
                    },
                }),
            ],
            # (3) Interleaved encrypted-only [reasoning_0(summary:[], enc:"ENC_0"), message("Answer"), reasoning_2(summary:["Sum 2"], enc:"ENC_2")]
            "interleaved_encrypted_order": [
                _sse_frame({"type": "response.output_item.added", "output_index": 0, "item": {"id": "rs_0", "type": "reasoning"}}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {"id": "rs_0", "type": "reasoning", "summary": [], "encrypted_content": "ENC_0"},
                }),
                _sse_frame({"type": "response.output_text.delta", "output_index": 1, "delta": "Answer"}),
                _sse_frame({"type": "response.output_item.added", "output_index": 2, "item": {"id": "rs_2", "type": "reasoning"}}),
                _sse_frame({"type": "response.reasoning_summary_text.delta", "output_index": 2, "delta": "Sum 2"}),
                _sse_frame({
                    "type": "response.output_item.done",
                    "output_index": 2,
                    "item": {
                        "id": "rs_2",
                        "type": "reasoning",
                        "summary": [{"type": "summary_text", "text": "Sum 2"}],
                        "encrypted_content": "ENC_2",
                    },
                }),
                _sse_frame({"type": "response.completed", "response": {"status": "completed"}}),
            ],
        }

        async def handle(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            scenario = body["input"][0]["content"][0]["text"]
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            for frame in scenarios[scenario]:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        adapter = OpenAIResponses()
        provider = {
            "id": "p",
            "type": "openai-responses",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 32000, "maxOutputTokens": 4096}],
        }

        async def run_sc(scenario: str) -> dict[str, Any]:
            res: dict[str, Any] = {}
            async for ev in adapter.stream({
                "provider": provider,
                "secret": "sk",
                "payload": {
                    "model": "m",
                    "maxOutputTokens": 1024,
                    "messages": [{"role": "user", "content": scenario}],
                },
            }):
                if ev["type"] == "result":
                    res = ev
            return res

        try:
            # (1) Unindexed distinct reasoning + function_call ids preserved
            r1 = await run_sc("unindexed_distinct_ids")
            assert r1["blocks"] == [
                {"type": "reasoning", "text": "Thought 1", "reasoningFormat": "content", "reasoningId": "rs_1"},
                {"type": "reasoning", "text": "Thought 2", "reasoningFormat": "content", "reasoningId": "rs_2"},
            ]
            assert r1["toolCalls"] == [
                {"id": "call_1", "name": "tool_a", "arguments": '{"a":1}'},
                {"id": "call_2", "name": "tool_b", "arguments": '{"b":2}'},
            ]

            # (2a) Unstreamed reasoning at output[0] collides with streamed fc at slot 0 -> both preserved
            r2a = await run_sc("collide_reasoning_over_fc")
            assert r2a["blocks"] == [{
                "type": "reasoning",
                "text": "Unstreamed reasoning at 0",
                "reasoningFormat": "content",
                "reasoningId": "rs_at_0",
            }]
            assert r2a["toolCalls"] == [{"id": "c_slot0", "name": "run", "arguments": '{"ok":true}'}]

            # (2b) Unstreamed fc at output[0] collides with streamed reasoning at slot 0 -> both preserved
            r2b = await run_sc("collide_fc_over_reasoning")
            assert r2b["blocks"] == [{
                "type": "reasoning",
                "text": "Streamed reasoning at 0",
                "reasoningFormat": "content",
                "reasoningId": "rs_slot0",
            }]
            assert r2b["toolCalls"] == [{"id": "c_at_0", "name": "fetch", "arguments": '{"id":9}'}]

            # (2c) Unstreamed message at output[0] collides with streamed reasoning at slot 0,
            #      while item_id-keyed text delta does NOT suppress it or duplicate msg_streamed!
            r2c = await run_sc("collide_message_over_reasoning_and_item_id_text")
            assert r2c["text"] == "Part 1. Part 2."
            assert r2c["blocks"] == [
                {"type": "reasoning", "text": "Think m0", "reasoningFormat": "content", "reasoningId": "rs_m0"},
                {"type": "text", "text": "Part 1. Part 2."},
            ]

            # (2d) Anonymous reasoning delta reconciles cleanly into single block with id + encryptedContent
            r2d = await run_sc("anon_reasoning_reconciles_no_collision")
            assert r2d["blocks"] == [{
                "type": "reasoning",
                "text": "Anon CoT",
                "reasoningFormat": "content",
                "encryptedContent": "enc_anon",
                "reasoningId": "rs_anon_resolved",
            }]

            # (3) Interleaved encrypted-only reasoning + message + summary+encrypted reasoning exact block order
            r3 = await run_sc("interleaved_encrypted_order")
            assert r3["text"] == "Answer"
            assert r3["blocks"] == [
                {"type": "reasoning", "text": "", "encryptedContent": "ENC_0", "reasoningId": "rs_0"},
                {"type": "text", "text": "Answer"},
                {"type": "reasoning", "text": "Sum 2", "encryptedContent": "ENC_2", "reasoningId": "rs_2"},
            ]
        finally:
            await adapter.close()
            await runner.cleanup()

    asyncio.run(run())
