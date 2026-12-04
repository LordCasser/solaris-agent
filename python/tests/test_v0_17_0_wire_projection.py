"""v0.17.0 Pillar 1 wire projection tests updated for v0.19.0 Schema v7 native role:'event'."""

from __future__ import annotations

from typing import Any

from solaris_agent.llm.anthropic_messages import _wire_input as anthropic_wire_input
from solaris_agent.llm.chat_completions import _wire_input as chat_wire_input
from solaris_agent.llm.estimate import estimate_input_tokens
from solaris_agent.llm.openai_responses import _wire_input as responses_wire_input
from solaris_agent.llm.projection import (
    extract_assistant_text,
    has_live_image_part,
    live_image_part,
    project_runtime_event,
    strip_trailing_layer7_notices,
)


def _live_img(data: str = "aGVsbG8=", media: str = "image/png") -> dict[str, Any]:
    return {"type": "image", "mediaType": media, "data": data}


def _degraded_img() -> dict[str, Any]:
    return {"type": "image", "mediaType": "image/png", "artifactRef": "0" * 64, "bytes": 123}


# ==============================================================================
# 1. Shared L2 projection.py invariants
# ==============================================================================


def test_projection_live_image_part_and_extract_assistant_text() -> None:
    assert live_image_part(_live_img()) == ("image/png", "aGVsbG8=")
    assert has_live_image_part([{"type": "text", "text": "x"}, _live_img()]) is True

    # Degraded artifactRef-only stub, empty mediaType/data, or non-string fields are NOT live images.
    for bad in (
        _degraded_img(),
        {"type": "image", "mediaType": "", "data": "abc"},
        {"type": "image", "mediaType": "image/png", "data": ""},
        {"type": "image", "mediaType": None, "data": "abc"},
        {"type": "image", "mediaType": "image/png", "data": 123},
        {"type": "text", "text": "hello"},
        "not-a-dict",
    ):
        assert live_image_part(bad) is None
    assert has_live_image_part([{"type": "text", "text": "x"}, _degraded_img()]) is False
    assert has_live_image_part(None) is False

    # Empty {"type": "text", "text": ""} block MUST NOT mask fallback msg["content"]!
    assert (
        extract_assistant_text(
            {"role": "assistant", "content": "fallback-body", "blocks": [{"type": "text", "text": ""}]}
        )
        == "fallback-body"
    )
    assert (
        extract_assistant_text(
            {
                "role": "assistant",
                "content": "fallback-body",
                "blocks": [{"type": "text", "text": ""}, {"type": "text", "text": "real"}],
            }
        )
        == "real"
    )
    assert (
        extract_assistant_text(
            {
                "role": "assistant",
                "content": "only-content",
                "blocks": [{"type": "reasoning", "text": "thought"}],
            }
        )
        == "only-content"
    )


def test_projection_strip_trailing_layer7_notices_and_runtime_event_projection() -> None:
    msgs = [
        {"role": "user", "content": "hello"},
        {"role": "event", "event": "task_board_notice", "content": "board-state"},
        {"role": "event", "event": "tool_changes_notice", "content": "tools-delta"},
    ]
    main, notices = strip_trailing_layer7_notices(msgs)
    assert len(main) == 1 and main[0]["content"] == "hello"
    assert notices == ["board-state", "tools-delta"]

    # Real tool tail with matching Layer 7 name MUST NOT be stripped.
    real_tail = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "", "toolCalls": [{"id": "r1", "name": "task_board_notice", "arguments": "{}"}]},
        {"role": "tool", "callId": "r1", "name": "task_board_notice", "content": "real-tool"},
    ]
    main2, notices2 = strip_trailing_layer7_notices(real_tail)
    assert len(main2) == 3 and notices2 == []

    # project_runtime_event: compacted_context_anchor raw passthrough, all other events wrapped.
    proj_anchor = project_runtime_event(
        {"role": "event", "event": "compacted_context_anchor", "content": "## Summary"}
    )
    assert proj_anchor.text == "## Summary"
    assert proj_anchor.live_images == ()

    proj_inb = project_runtime_event(
        {
            "role": "event",
            "event": "conversation_inbox_delivery",
            "content": "inbox-body",
            "parts": [{"type": "text", "text": ""}, _live_img(), _degraded_img()],
        }
    )
    assert proj_inb.text == '<runtime_event name="conversation_inbox_delivery">inbox-body</runtime_event>'
    assert len(proj_inb.live_images) == 1

    proj_anon = project_runtime_event({"role": "event", "content": "payload"})
    assert proj_anon.text == '<runtime_event name="runtime_event">payload</runtime_event>'


# ==============================================================================
# 2. ChatCompletions wire projection & estimate_input_tokens alignment
# ==============================================================================


def test_chat_completions_runtime_event_projection_assistant_merge_and_token_estimate() -> None:
    payload = {
        "messages": [
            {"role": "system", "content": "sys"},
            # Compacted anchor (raw passthrough, NOT wrapped in <runtime_event>)
            {"role": "event", "event": "compacted_context_anchor", "content": "## Summary\nUnit 1..3"},
            # Runtime event inbox with live image + degraded image stub
            {
                "role": "event",
                "event": "conversation_inbox_delivery",
                "content": "see screenshot",
                "parts": [{"type": "text", "text": ""}, _live_img(), _degraded_img()],
            },
            # Consecutive no-tool_calls assistants (1st has reasoning_content, 2nd has None content)
            {
                "role": "assistant",
                "model": "chat/r1",
                "content": "step A",
                "blocks": [{"type": "reasoning", "text": "think A"}, {"type": "text", "text": "step A"}],
            },
            {
                "role": "assistant",
                "model": "chat/r1",
                "content": None,
                "blocks": [{"type": "reasoning", "text": "think B"}, {"type": "text", "text": ""}],
            },
            # Real tool call with live image receipt (P0-1 in-place degradation MUST stay intact!)
            {"role": "user", "content": "run img tool", "parts": [{"type": "text", "text": ""}, _degraded_img()]},
            {
                "role": "assistant",
                "content": "",
                "toolCalls": [{"id": "inb1", "name": "capture_screen", "arguments": "{}"}],
            },
            {
                "role": "tool",
                "callId": "inb1",
                "name": "capture_screen",
                "content": "captured",
                "parts": [_live_img()],
            },
            # Trailing Layer 7 notice
            {"role": "event", "event": "task_board_notice", "content": "1 open"},
        ],
        "tools": [{"name": "capture_screen", "description": "Screen", "parameters": {"type": "object"}}],
    }

    wire = chat_wire_input(payload, target_model_key="chat/r1")
    msgs = wire["messages"]

    # Index 0: system
    assert msgs[0] == {"role": "system", "content": "sys"}
    # Index 1: merged user (compacted anchor raw + inbox runtime_event + live image only, zero degraded stubs)
    assert msgs[1]["role"] == "user"
    assert isinstance(msgs[1]["content"], list)
    texts = [p["text"] for p in msgs[1]["content"] if p.get("type") == "text"]
    imgs = [p for p in msgs[1]["content"] if p.get("type") == "image_url"]
    assert any("## Summary\nUnit 1..3" in t and "<runtime_event" not in t for t in texts)
    assert any('<runtime_event name="conversation_inbox_delivery">see screenshot</runtime_event>' in t for t in texts)
    assert len(imgs) == 1 and imgs[0]["image_url"]["url"] == "data:image/png;base64,aGVsbG8="

    # Index 2: merged consecutive assistants (normalized content, combined reasoning)
    assert msgs[2]["role"] == "assistant"
    assert "tool_calls" not in msgs[2]
    assert msgs[2]["content"] == "step A"
    assert msgs[2]["reasoning_content"] == "think A\n\nthink B"

    # Index 3: user with empty text block + degraded image -> falls back to plain string msg["content"]!
    assert msgs[3] == {"role": "user", "content": "run img tool"}

    # Index 4 & 5: real tool call intact AND P0-1 degraded image in-place!
    assert msgs[4]["role"] == "assistant" and msgs[4]["tool_calls"][0]["id"] == "inb1"
    assert msgs[5]["role"] == "tool" and msgs[5]["tool_call_id"] == "inb1"
    assert "[Image omitted in chat-completions tool result: mediaType=image/png" in msgs[5]["content"]

    # Index 6: trailing Layer 7 notice folded onto tail user
    assert msgs[6]["role"] == "user"
    assert msgs[6]["content"] == "1 open"

    # Zero undeclared tool_calls anywhere!
    for m in msgs:
        if m.get("role") == "assistant" and m.get("tool_calls"):
            assert [tc["function"]["name"] for tc in m["tool_calls"]] == ["capture_screen"]

    # estimate_input_tokens: degraded image stub does NOT add +1000 image tiles; live image DOES!
    p_degraded = {
        "messages": [
            {"role": "user", "content": "same text", "parts": [{"type": "text", "text": "same text"}, _degraded_img()]}
        ]
    }
    p_live = {
        "messages": [
            {"role": "user", "content": "same text", "parts": [{"type": "text", "text": "same text"}, _live_img()]}
        ]
    }
    tok_deg = estimate_input_tokens(p_degraded)
    tok_live = estimate_input_tokens(p_live)
    assert tok_live - tok_deg >= 900  # live image counts ~1000 tile tokens; degraded stub counts 0!


# ==============================================================================
# 3. Anthropic Messages wire projection: unconditional L7 strip, shim offset, last_pure_user_idx
# ==============================================================================


def test_anthropic_sideband_unconditional_layer7_shim_offset_and_thinking_guards() -> None:
    sideband_payload = {
        "messages": [
            {
                "role": "assistant",
                "model": "anth/opus",
                "content": "prior signed answer",
                "blocks": [
                    {"type": "reasoning", "text": "sig-think", "signature": "sig_1"},
                    {"type": "text", "text": "prior signed answer"},
                ],
            },
            {"role": "user", "content": "Sideband audit prompt"},
            {"role": "event", "event": "task_board_notice", "content": "sb-board"},
        ],
        "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
        "toolChoice": "none",
        "reasoningEffort": "high",
        "maxOutputTokens": 4096,
    }
    wire_sb = anthropic_wire_input(sideband_payload, {"id": "claude-opus-4-6"}, target_model_key="anth/opus")
    assert wire_sb["messages"][0]["role"] == "user"
    assert wire_sb["messages"][0]["content"][0]["text"] == "[Conversation context]"
    assert wire_sb["messages"][1]["role"] == "assistant"
    assert "cache_control" not in wire_sb["messages"][0]["content"][-1]
    assert wire_sb["messages"][1]["content"][-1].get("cache_control") == {"type": "ephemeral"}
    assert wire_sb["messages"][2]["role"] == "user"
    tail_texts = [b["text"] for b in wire_sb["messages"][2]["content"] if b.get("type") == "text"]
    assert "Sideband audit prompt" in tail_texts
    assert "sb-board" in tail_texts
    assert wire_sb["thinking"] == {"type": "enabled", "budget_tokens": 3072}

    # B. Mixed tool_result + role:"event" user message does NOT count as pure user for last_pure_user_idx,
    #    AND trailing Layer 7 notice folded after thinking check MUST NOT falsely re-enable thinking!
    mixed_unsigned_payload = {
        "messages": [
            {"role": "user", "content": "start task"},
            {
                "role": "assistant",
                "content": "calling",
                "blocks": [{"type": "text", "text": "calling"}],
                "toolCalls": [{"id": "tc1", "name": "ping", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "tc1", "name": "ping", "content": "pong"},
            # Runtime event right after tool result -> merges into same Anthropic user message alongside tool_result
            {"role": "event", "event": "tool_scheduling_results", "content": "late-done"},
            # Trailing Layer 7 notice -> must NOT make last_pure_user_idx jump past the unsigned assistant!
            {"role": "event", "event": "tool_changes_notice", "content": "+1 tool"},
        ],
        "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
        "reasoningEffort": "high",
        "maxOutputTokens": 4096,
    }
    wire_mix = anthropic_wire_input(mixed_unsigned_payload, {"id": "claude-opus-4-6"})
    assert "thinking" not in wire_mix
    assert any(
        b.get("type") == "text" and "+1 tool" in b.get("text", "")
        for b in wire_mix["messages"][-1]["content"]
    )

    # C. Consecutive assistant merge strips incoming thinking/redacted_thinking & marks merged assistant unsigned -> omits thinking!
    consec_asst_payload = {
        "messages": [
            {"role": "user", "content": "go"},
            {
                "role": "assistant",
                "model": "anth/opus",
                "content": "part 1",
                "blocks": [
                    {"type": "reasoning", "text": "t1", "signature": "sig1"},
                    {"type": "text", "text": "part 1"},
                ],
            },
            {
                "role": "assistant",
                "model": "anth/opus",
                "content": "part 2",
                "blocks": [
                    {"type": "reasoning", "text": "t2", "signature": "sig2"},
                    {"type": "reasoning", "redactedData": "opaque"},
                    {"type": "text", "text": "part 2"},
                ],
            },
        ],
        "reasoningEffort": "high",
        "maxOutputTokens": 4096,
    }
    wire_consec = anthropic_wire_input(consec_asst_payload, {"id": "claude-opus-4-6"}, target_model_key="anth/opus")
    asst_blocks = wire_consec["messages"][1]["content"]
    assert [b["type"] for b in asst_blocks] == ["thinking", "text", "text"]
    assert "thinking" not in wire_consec

    # D. Empty text block fallback & degraded image filtering in Anthropic user & tool_result blocks
    fallback_payload = {
        "messages": [
            {"role": "user", "content": "user-fallback", "parts": [{"type": "text", "text": ""}, _degraded_img()]},
            {
                "role": "assistant",
                "content": "",
                "toolCalls": [{"id": "t_img", "name": "view", "arguments": "{}"}],
            },
            {
                "role": "tool",
                "callId": "t_img",
                "content": "tool-fallback",
                "parts": [{"type": "text", "text": ""}, _degraded_img()],
            },
        ],
        "tools": [{"name": "view", "description": "View", "parameters": {"type": "object"}}],
        "maxOutputTokens": 4096,
    }
    wire_fb = anthropic_wire_input(fallback_payload, {"id": "claude-sonnet-4-6"})
    assert wire_fb["messages"][0]["content"] == [{"type": "text", "text": "user-fallback"}]
    tr_block = wire_fb["messages"][2]["content"][0]
    assert tr_block["type"] == "tool_result"
    assert tr_block["content"] == "tool-fallback"


# ==============================================================================
# 4. OpenAI Responses wire projection: orphan encrypted_content guard & shared projection
# ==============================================================================


def test_openai_responses_orphan_encrypted_guard_on_both_formats_and_shared_projection() -> None:
    p_summary_orphan = {
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "model": "openai/o3",
                "content": "",
                "blocks": [{"type": "reasoning", "text": "summary", "encryptedContent": "enc_abc"}],
            },
            {"role": "user", "content": "next"},
        ]
    }
    wire_so = responses_wire_input(p_summary_orphan)
    assert not any(it.get("type") == "reasoning" for it in wire_so["input"])
    assert len(wire_so["input"]) == 1
    assert wire_so["input"][0]["role"] == "user"
    merged_texts = [p["text"] for p in wire_so["input"][0]["content"] if p.get("type") == "input_text"]
    assert merged_texts == ["hi", "next"]

    p_summary_with_text = {
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "model": "openai/o3",
                "content": "answer",
                "blocks": [
                    {"type": "reasoning", "text": "summary", "encryptedContent": "enc_keep"},
                    {"type": "text", "text": "answer"},
                ],
            },
        ]
    }
    wire_st = responses_wire_input(p_summary_with_text, target_model_key="openai/o3")
    assert any(it.get("type") == "reasoning" and it.get("encrypted_content") == "enc_keep" for it in wire_st["input"])

    p_content_orphan = {
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "model": "openai/o3",
                "content": "",
                "blocks": [
                    {
                        "type": "reasoning",
                        "reasoningFormat": "content",
                        "text": "thought",
                        "encryptedContent": "enc_content_orphan",
                    }
                ],
            },
            {"role": "user", "content": "follow up"},
        ]
    }
    wire_co = responses_wire_input(p_content_orphan)
    assert not any(it.get("type") == "reasoning" for it in wire_co["input"])

    p_deepseek = {
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "model": "deepseek/r1",
                "content": "",
                "blocks": [
                    {
                        "type": "reasoning",
                        "reasoningFormat": "content",
                        "text": "deepseek plain reasoning",
                    }
                ],
            },
            {"role": "user", "content": "continue"},
        ]
    }
    wire_ds = responses_wire_input(p_deepseek, target_model_key="deepseek/r1")
    ds_reasoning = [it for it in wire_ds["input"] if it.get("type") == "reasoning"]
    assert len(ds_reasoning) == 1
    assert ds_reasoning[0]["content"] == [{"type": "reasoning_text", "text": "deepseek plain reasoning"}]

    # E. Shared Layer 7 strip + role:"event" projection + live_image_part
    p_shared = {
        "messages": [
            {"role": "event", "event": "compacted_context_anchor", "content": "COMPACT_RAW"},
            {"role": "user", "content": "u-fallback", "parts": [{"type": "text", "text": ""}, _live_img(), _degraded_img()]},
            {
                "role": "assistant",
                "content": "",
                "toolCalls": [{"id": "c_col", "name": "real_fn", "arguments": "{}"}],
            },
            {
                "role": "tool",
                "callId": "c_col",
                "name": "real_fn",
                "content": "real-fallback",
                "parts": [{"type": "text", "text": ""}, _degraded_img()],
            },
            {"role": "event", "event": "task_board_notice", "content": "2 items"},
        ]
    }
    wire_sh = responses_wire_input(p_shared)
    assert wire_sh["input"][0]["role"] == "user"
    u0_parts = wire_sh["input"][0]["content"]
    assert [p["text"] for p in u0_parts if p.get("type") == "input_text"] == ["COMPACT_RAW", "u-fallback"]
    assert [p for p in u0_parts if p.get("type") == "input_image"] == [
        {"type": "input_image", "image_url": "data:image/png;base64,aGVsbG8="}
    ]
    assert wire_sh["input"][1]["type"] == "function_call" and wire_sh["input"][1]["call_id"] == "c_col"
    assert wire_sh["input"][2]["type"] == "function_call_output" and wire_sh["input"][2]["output"] == "real-fallback"
    assert wire_sh["input"][3]["role"] == "user"
    assert wire_sh["input"][3]["content"] == [
        {"type": "input_text", "text": "2 items"}
    ]
