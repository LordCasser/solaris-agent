"""v0.17.0 Pillar 1 adversarial tests: shared L2 llm/projection.py & 3-protocol wire projection."""

from __future__ import annotations

import json
from typing import Any

from solaris_agent.llm.anthropic_messages import _wire_input as anthropic_wire_input
from solaris_agent.llm.chat_completions import (
    _wire_input as chat_wire_input,
    estimate_input_tokens,
)
from solaris_agent.llm.openai_responses import _wire_input as responses_wire_input
from solaris_agent.llm.projection import (
    clear_real_tool_calls,
    extract_assistant_text,
    has_live_image_part,
    live_image_part,
    record_synthetic_calls,
    resolve_synthetic_tool_projection,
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


def test_projection_strip_trailing_layer7_notices_and_collision_anti_hijack() -> None:
    msgs = [
        {"role": "user", "content": "hello"},
        {
            "role": "assistant",
            "content": "",
            "synthetic": True,
            "toolCalls": [{"id": "l7_1", "name": "task_board_notice", "arguments": "{}"}],
        },
        {"role": "tool", "callId": "l7_1", "name": "task_board_notice", "content": "board-state", "synthetic": True},
        {
            "role": "assistant",
            "content": "",
            "synthetic": True,
            "toolCalls": [{"id": "l7_2", "name": "tool_changes_notice", "arguments": "{}"}],
        },
        {"role": "tool", "callId": "l7_2", "name": "tool_changes_notice", "content": "tools-delta", "synthetic": True},
    ]
    main, notices = strip_trailing_layer7_notices(msgs)
    assert len(main) == 1 and main[0]["content"] == "hello"
    assert notices == ["board-state", "tools-delta"]

    # Non-synthetic tail with matching Layer 7 name MUST NOT be stripped.
    non_syn = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "", "toolCalls": [{"id": "r1", "name": "task_board_notice", "arguments": "{}"}]},
        {"role": "tool", "callId": "r1", "name": "task_board_notice", "content": "real-tool"},
    ]
    main2, notices2 = strip_trailing_layer7_notices(non_syn)
    assert len(main2) == 3 and notices2 == []

    # Anti-hijacking: clear_real_tool_calls removes colliding real callId; resolve pops consumed callId.
    syn_calls: dict[str, tuple[str, str]] = {}
    record_synthetic_calls([{"id": "dup_1", "name": "conversation_consulted"}], syn_calls)
    record_synthetic_calls([{"id": "dup_2", "name": "conversation_inbox_delivery"}], syn_calls)
    # Real assistant reuses dup_1 -> MUST clear dup_1 from syn_calls!
    clear_real_tool_calls([{"id": "dup_1", "name": "real_echo"}], syn_calls)
    assert "dup_1" not in syn_calls
    assert resolve_synthetic_tool_projection({"role": "tool", "callId": "dup_1", "content": "real"}, syn_calls) is None

    # Synthetic tool consumes dup_2 -> pops dup_2 so a second non-synthetic tool with dup_2 is NOT hijacked!
    proj = resolve_synthetic_tool_projection(
        {"role": "tool", "callId": "dup_2", "content": "inbox-body", "synthetic": True}, syn_calls
    )
    assert proj is not None
    assert proj.text == '<runtime_event name="conversation_inbox_delivery">inbox-body</runtime_event>'
    assert "dup_2" not in syn_calls
    assert resolve_synthetic_tool_projection({"role": "tool", "callId": "dup_2", "content": "later-real"}, syn_calls) is None

    # Fallback name when synthetic=True tool has no entry in syn_calls.
    fallback_named = resolve_synthetic_tool_projection(
        {"role": "tool", "callId": "x", "name": "custom_evt", "content": "payload", "synthetic": True}, syn_calls
    )
    assert fallback_named is not None and fallback_named.text == '<runtime_event name="custom_evt">payload</runtime_event>'
    fallback_anon = resolve_synthetic_tool_projection(
        {"role": "tool", "callId": "y", "content": "payload", "synthetic": True}, syn_calls
    )
    assert fallback_anon is not None and fallback_anon.text == '<runtime_event name="runtime_event">payload</runtime_event>'


# ==============================================================================
# 2. ChatCompletions wire projection & estimate_input_tokens alignment
# ==============================================================================


def test_chat_completions_synthetic_projection_assistant_merge_and_token_estimate() -> None:
    payload = {
        "messages": [
            {"role": "system", "content": "sys"},
            # Compacted anchor (raw passthrough, NOT wrapped in <runtime_event>)
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "cmp1", "name": "compacted_context_anchor", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "cmp1", "content": "## Summary\nUnit 1..3", "synthetic": True},
            # Synthetic inbox with live image + degraded image stub
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "inb1", "name": "conversation_inbox_delivery", "arguments": "{}"}],
            },
            {
                "role": "tool",
                "callId": "inb1",
                "content": "see screenshot",
                "parts": [{"type": "text", "text": ""}, _live_img(), _degraded_img()],
                "synthetic": True,
            },
            # Consecutive no-tool_calls assistants (1st has reasoning_content, 2nd has None content, 3rd is synthetic)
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
            {
                "role": "assistant",
                "content": "synthetic tail note",
                "blocks": [{"type": "reasoning", "text": "MUST-NOT-EMIT"}],
                "synthetic": True,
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
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "l7_a", "name": "task_board_notice", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "l7_a", "name": "task_board_notice", "content": "1 open", "synthetic": True},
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

    # Index 2: merged consecutive assistants (normalized content, combined reasoning from non-synthetic only!)
    assert msgs[2]["role"] == "assistant"
    assert "tool_calls" not in msgs[2]
    assert msgs[2]["content"] == "step A\n\nsynthetic tail note"
    assert msgs[2]["reasoning_content"] == "think A\n\nthink B"
    assert "MUST-NOT-EMIT" not in msgs[2]["reasoning_content"]

    # Index 3: user with empty text block + degraded image -> falls back to plain string msg["content"]!
    assert msgs[3] == {"role": "user", "content": "run img tool"}

    # Index 4 & 5: real tool call reusing callId="inb1" was NOT hijacked as synthetic, AND P0-1 degraded image in-place!
    assert msgs[4]["role"] == "assistant" and msgs[4]["tool_calls"][0]["id"] == "inb1"
    assert msgs[5]["role"] == "tool" and msgs[5]["tool_call_id"] == "inb1"
    assert "[Image omitted in chat-completions tool result: mediaType=image/png" in msgs[5]["content"]

    # Index 6: trailing Layer 7 notice folded onto tail user
    assert msgs[6]["role"] == "user"
    assert msgs[6]["content"] == "1 open"

    # Zero undeclared synthetic tool_calls anywhere!
    for m in msgs:
        if m.get("role") == "assistant" and m.get("tool_calls"):
            assert [tc["function"]["name"] for tc in m["tool_calls"]] == ["capture_screen"]

    # Standalone synthetic assistant MUST NEVER emit reasoning_content even with reasoning block
    syn_only_wire = chat_wire_input({
        "messages": [
            {"role": "user", "content": "hi"},
            {
                "role": "assistant",
                "content": "synthetic msg",
                "blocks": [{"type": "reasoning", "text": "hidden"}],
                "synthetic": True,
            },
        ]
    })
    assert syn_only_wire["messages"][1] == {"role": "assistant", "content": "synthetic msg"}
    assert "reasoning_content" not in syn_only_wire["messages"][1]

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
    # A. Sideband call (toolChoice="none") starting with an assistant (forcing [Conversation context] shim)
    #    AND containing a trailing Layer 7 notice:
    #    - Layer 7 MUST be stripped unconditionally (no `if not is_sideband:` fork)
    #    - Shim MUST increment sideband_closed_anchor by +1 AND prepend True to emitted_asst_signed
    #    - BP2 lands on the closed prefix message (NOT shifted off by 1!)
    #    - Trailing Layer 7 notice folds onto tail user AFTER BP3 & thinking check.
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
            # Trailing Layer 7 notice right before sideband directive? Put it at the very end to test unconditional strip.
            {"role": "user", "content": "Sideband audit prompt"},
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "l7_sb", "name": "task_board_notice", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "l7_sb", "name": "task_board_notice", "content": "sb-board", "synthetic": True},
        ],
        "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
        "toolChoice": "none",
        "reasoningEffort": "high",
        "maxOutputTokens": 4096,
    }
    wire_sb = anthropic_wire_input(sideband_payload, {"id": "claude-opus-4-6"}, target_model_key="anth/opus")
    # messages[0] = [Conversation context] shim, messages[1] = signed assistant (BP2!), messages[2] = user + folded L7
    assert wire_sb["messages"][0]["role"] == "user"
    assert wire_sb["messages"][0]["content"][0]["text"] == "[Conversation context]"
    assert wire_sb["messages"][1]["role"] == "assistant"
    # BP2 cache_control landed on messages[1] (index 1 after +1 shim shift), NOT on shim!
    assert "cache_control" not in wire_sb["messages"][0]["content"][-1]
    assert wire_sb["messages"][1]["content"][-1].get("cache_control") == {"type": "ephemeral"}
    # Layer 7 notice folded onto messages[2] (tail user) AFTER thinking check; thinking stays ENABLED!
    assert wire_sb["messages"][2]["role"] == "user"
    tail_texts = [b["text"] for b in wire_sb["messages"][2]["content"] if b.get("type") == "text"]
    assert "Sideband audit prompt" in tail_texts
    assert "sb-board" in tail_texts
    assert wire_sb["thinking"] == {"type": "enabled", "budget_tokens": 3072}

    # B. Mixed tool_result + text user message does NOT count as pure user for last_pure_user_idx,
    #    AND trailing Layer 7 notice folded after thinking check MUST NOT falsely re-enable thinking!
    mixed_unsigned_payload = {
        "messages": [
            {"role": "user", "content": "start task"},
            # Unsigned assistant calling a real tool
            {
                "role": "assistant",
                "content": "calling",
                "blocks": [{"type": "text", "text": "calling"}],
                "toolCalls": [{"id": "tc1", "name": "ping", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "tc1", "name": "ping", "content": "pong"},
            # Synthetic notice right after tool result -> merges into same Anthropic user message alongside tool_result
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "syn1", "name": "tool_scheduling_results", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "syn1", "content": "late-done", "synthetic": True},
            # Trailing Layer 7 notice -> must NOT make last_pure_user_idx jump past the unsigned assistant!
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "l7_end", "name": "tool_changes_notice", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "l7_end", "content": "+1 tool", "synthetic": True},
        ],
        "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
        "reasoningEffort": "high",
        "maxOutputTokens": 4096,
    }
    wire_mix = anthropic_wire_input(mixed_unsigned_payload, {"id": "claude-opus-4-6"})
    # Unsigned assistant appeared after the only pure user (idx 0); tool_result+text msg is NOT pure user;
    # Layer 7 notice was folded AFTER thinking check -> thinking MUST be omitted!
    assert "thinking" not in wire_mix
    # Layer 7 notice IS present on tail user message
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
    # Only the leading thinking block from part 1 remains; incoming mid-message thinking/redacted_thinking stripped!
    assert [b["type"] for b in asst_blocks] == ["thinking", "text", "text"]
    # Merged assistant marked unsigned -> thinking omitted!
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
    # A. Official summary branch: orphan encrypted_content-only assistant (no text, no toolCalls) -> OMITTED!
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
    # Consecutive user messages merged via _push_user_parts!
    assert len(wire_so["input"]) == 1
    assert wire_so["input"][0]["role"] == "user"
    merged_texts = [p["text"] for p in wire_so["input"][0]["content"] if p.get("type") == "input_text"]
    assert merged_texts == ["hi", "next"]

    # B. Official summary branch: encrypted_content WITH text OR toolCalls -> PRESERVED!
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

    # C. reasoningFormat="content" branch: orphan encrypted_content-only assistant -> OMITTED!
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

    # D. DeepSeek reasoningFormat="content" WITHOUT encryptedContent -> STILL PRESERVED even with empty text!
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

    # E. Shared Layer 7 strip + synthetic projection + clear_real_tool_calls anti-hijack + live_image_part
    p_shared = {
        "messages": [
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "c_col", "name": "compacted_context_anchor", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "c_col", "content": "COMPACT_RAW", "synthetic": True},
            {"role": "user", "content": "u-fallback", "parts": [{"type": "text", "text": ""}, _live_img(), _degraded_img()]},
            # Real tool reusing c_col -> MUST emit real function_call + function_call_output!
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
            # Trailing Layer 7 notice
            {
                "role": "assistant",
                "content": "",
                "synthetic": True,
                "toolCalls": [{"id": "l7_r", "name": "task_board_notice", "arguments": "{}"}],
            },
            {"role": "tool", "callId": "l7_r", "content": "2 items", "synthetic": True},
        ]
    }
    wire_sh = responses_wire_input(p_shared)
    # Item 0: merged user (COMPACT_RAW + u-fallback + 1 live image; degraded stub omitted!)
    assert wire_sh["input"][0]["role"] == "user"
    u0_parts = wire_sh["input"][0]["content"]
    assert [p["text"] for p in u0_parts if p.get("type") == "input_text"] == ["COMPACT_RAW", "u-fallback"]
    assert [p for p in u0_parts if p.get("type") == "input_image"] == [
        {"type": "input_image", "image_url": "data:image/png;base64,aGVsbG8="}
    ]
    # Real tool call & output intact (not hijacked!)
    assert wire_sh["input"][1]["type"] == "function_call" and wire_sh["input"][1]["call_id"] == "c_col"
    assert wire_sh["input"][2]["type"] == "function_call_output" and wire_sh["input"][2]["output"] == "real-fallback"
    # Tail user holds folded Layer 7 notice
    assert wire_sh["input"][3]["role"] == "user"
    assert wire_sh["input"][3]["content"] == [
        {"type": "input_text", "text": "2 items"}
    ]
