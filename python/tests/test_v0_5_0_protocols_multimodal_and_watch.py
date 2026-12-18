"""v0.5.0 comprehensive tests: OpenAI Responses, Anthropic Messages, multimodal images/.bin, WatchStream, and session controls."""

import asyncio
import base64
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import time
from typing import Any

from aiohttp import web
import pytest

from solaris_agent import (
    ModelError,
    ServiceError,
    WatchStream,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.definitions.provider import model_binding_hash, validate_provider
from solaris_agent.llm import (
    AnthropicMessages,
    ChatCompletions,
    DefaultProtocol,
    OpenAIResponses,
    estimate_input_tokens,
)
from .helpers import DEFAULT_PROVIDER, MockProtocol


def _make_png_bytes(width: int = 1024, height: int = 1024, pad_bytes: int = 0) -> bytes:
    """Construct a valid binary PNG header with exact IHDR dimensions plus optional payload bytes."""
    ihdr_data = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    ihdr_chunk = struct.pack(">I", 13) + b"IHDR" + ihdr_data + b"\x00\x00\x00\x00"
    idat_payload = b"\x00" * max(4, pad_bytes)
    idat_chunk = struct.pack(">I", len(idat_payload)) + b"IDAT" + idat_payload + b"\x00\x00\x00\x00"
    iend_chunk = struct.pack(">I", 0) + b"IEND" + b"\x00\x00\x00\x00"
    return b"\x89PNG\r\n\x1a\n" + ihdr_chunk + idat_chunk + iend_chunk


def _make_jpeg_bytes(width: int = 640, height: int = 480) -> bytes:
    sof0 = b"\xff\xc0" + struct.pack(">HBHHB", 11, 8, height, width, 1) + b"\x01\x11\x00"
    return b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00" + sof0 + b"\xff\xd9"


def _make_gif_bytes(width: int = 320, height: int = 240) -> bytes:
    return b"GIF89a" + struct.pack("<HH", width, height) + b"\x00\x00\x00;"


def _make_webp_bytes(width: int = 512, height: int = 512) -> bytes:
    w_minus = (width - 1).to_bytes(3, "little")
    h_minus = (height - 1).to_bytes(3, "little")
    vp8x = b"VP8X" + struct.pack("<I", 10) + b"\x00\x00\x00\x00" + w_minus + h_minus
    riff_size = 4 + len(vp8x)
    return b"RIFF" + struct.pack("<I", riff_size) + b"WEBP" + vp8x


def _sse_frame(data: dict[str, Any], event: str | None = None) -> bytes:
    prefix = f"event: {event}\n" if event else ""
    return (prefix + "data: " + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n\n").encode("utf-8")


# ---------------------------------------------------------------------------
# 1. Provider catalog validation & model_binding_hash stability
# ---------------------------------------------------------------------------


def test_provider_validation_and_binding_hash_stability():
    base_entry = {"id": "m1", "contextTokens": 32000, "maxOutputTokens": 4096}
    base_prov = {
        "id": "p",
        "baseUrl": "https://api.example.test/v1",
        "auth": {"scheme": "bearer", "credentialRef": "cred"},
        "models": [base_entry],
    }
    v_default = validate_provider(base_prov)
    h_default = model_binding_hash("p/m1", v_default, v_default["models"][0])

    # Explicit default inputModalities=["text"] and thinkingBudgets={} preserve 0.4.0 hash byte-for-byte!
    v_explicit_def = validate_provider({
        **base_prov,
        "type": "chat-completions",
        "outputLimitField": "max_completion_tokens",
        "models": [{**base_entry, "inputModalities": ["text"], "thinkingBudgets": {}}],
    })
    assert model_binding_hash("p/m1", v_explicit_def, v_explicit_def["models"][0]) == h_default

    # Declaring new protocol, image modality, or thinkingBudgets changes the hash deterministically
    v_resp = validate_provider({**base_prov, "type": "openai-responses"})
    v_anth = validate_provider({**base_prov, "type": "anthropic-messages"})
    v_vis_a = validate_provider({
        **base_prov,
        "models": [{**base_entry, "inputModalities": ["text", "image"]}],
    })
    v_vis_b = validate_provider({
        **base_prov,
        "models": [{**base_entry, "inputModalities": ["image", "text"]}],
    })
    v_tb = validate_provider({
        **base_prov,
        "models": [{**base_entry, "thinkingBudgets": {"high": 8192}}],
    })
    h_resp = model_binding_hash("p/m1", v_resp, v_resp["models"][0])
    h_anth = model_binding_hash("p/m1", v_anth, v_anth["models"][0])
    h_vis_a = model_binding_hash("p/m1", v_vis_a, v_vis_a["models"][0])
    h_vis_b = model_binding_hash("p/m1", v_vis_b, v_vis_b["models"][0])
    h_tb = model_binding_hash("p/m1", v_tb, v_tb["models"][0])
    assert len({h_default, h_resp, h_anth, h_vis_a, h_tb}) == 5
    assert h_vis_a == h_vis_b

    # Unsupported provider.type
    with pytest.raises(ServiceError) as exc_type:
        validate_provider({**base_prov, "type": "gemini-native"})
    assert exc_type.value.code == "unsupported-provider"

    # Incompatible outputLimitField per protocol
    for bad_prov in (
        {**base_prov, "type": "openai-responses", "outputLimitField": "max_tokens"},
        {**base_prov, "type": "openai-responses", "outputLimitField": "max_completion_tokens"},
        {**base_prov, "type": "anthropic-messages", "outputLimitField": "max_output_tokens"},
        {**base_prov, "type": "anthropic-messages", "outputLimitField": "max_completion_tokens"},
    ):
        with pytest.raises(ServiceError) as exc_olf:
            validate_provider(bad_prov)
        assert exc_olf.value.code == "invalid-output-limit-field"

    assert validate_provider({**base_prov, "type": "openai-responses", "outputLimitField": "max_output_tokens"})
    assert validate_provider({**base_prov, "type": "anthropic-messages", "outputLimitField": "max_tokens"})
    assert validate_provider({
        **base_prov,
        "type": "anthropic-messages",
        "models": [{**base_entry, "reasoningEfforts": ["high", "max"], "thinkingBudgets": {"max": 32768}}],
    })

    # Invalid inputModalities & thinkingBudgets
    for bad_entry in (
        {**base_entry, "inputModalities": []},
        {**base_entry, "inputModalities": ["image"]},  # missing 'text'
        {**base_entry, "inputModalities": ["text", "text"]},  # duplicate
        {**base_entry, "inputModalities": ["text", "audio"]},
        {**base_entry, "thinkingBudgets": {"none": 1024}},
        {**base_entry, "thinkingBudgets": {"low": 1023}},
        {**base_entry, "thinkingBudgets": {"low": True}},
    ):
        with pytest.raises(ServiceError) as exc_mod:
            validate_provider({**base_prov, "models": [bad_entry]})
        assert exc_mod.value.code == "invalid-model"


# ---------------------------------------------------------------------------
# 2. Stateless OpenAI Responses SSE protocol + encrypted_content + sideband
# ---------------------------------------------------------------------------


def test_openai_responses_end_to_end_sse_encrypted_reasoning_sideband_and_truncation(tmp_path: Path):
    async def run():
        received_requests: list[dict[str, Any]] = []
        small_png_b64 = base64.b64encode(_make_png_bytes(64, 64)).decode("ascii")

        async def handle_responses(request: web.Request) -> web.StreamResponse:
            assert request.headers.get("authorization") == "Bearer sk-resp-secret"
            body = await request.json()
            received_requests.append(body)
            call_num = len(received_requests)

            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)

            if call_num == 1:
                # Step 1: stream reasoning summary + encrypted_content + function_call
                frames = [
                    _sse_frame({
                        "type": "response.output_item.added",
                        "output_index": 0,
                        "item": {"id": "rs_1", "type": "reasoning"},
                    }),
                    _sse_frame({
                        "type": "response.reasoning_summary_text.delta",
                        "output_index": 0,
                        "delta": "Inspecting screenshot tool...",
                    }),
                    _sse_frame({
                        "type": "response.output_item.done",
                        "output_index": 0,
                        "item": {
                            "id": "rs_1",
                            "type": "reasoning",
                            "summary": [{"type": "summary_text", "text": "Inspecting screenshot tool..."}],
                            "encrypted_content": "enc_state_abc123",
                        },
                    }),
                    _sse_frame({
                        "type": "response.output_item.added",
                        "output_index": 1,
                        "item": {"id": "fc_item_1", "type": "function_call", "call_id": "call_snap_1", "name": "snap"},
                    }),
                    _sse_frame({
                        "type": "response.function_call_arguments.delta",
                        "output_index": 1,
                        "delta": '{"target":',
                    }),
                    _sse_frame({
                        "type": "response.function_call_arguments.delta",
                        "output_index": 1,
                        "delta": '"header"}',
                    }),
                    _sse_frame({
                        "type": "response.output_item.done",
                        "output_index": 1,
                        "item": {
                            "id": "fc_item_1",
                            "type": "function_call",
                            "call_id": "call_snap_1",
                            "name": "snap",
                            "arguments": '{"target":"header"}',
                        },
                    }),
                    _sse_frame({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "usage": {
                                "input_tokens": 120,
                                "output_tokens": 35,
                                "input_tokens_details": {"cached_tokens": 80},
                                "output_tokens_details": {"reasoning_tokens": 20},
                            },
                        },
                    }),
                ]
            elif call_num == 2:
                # Step 2: verify encrypted_content + multimodal function_call_output replayed!
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "Header verified "}),
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "cleanly."}),
                    _sse_frame({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "usage": {
                                "input_tokens": 210,
                                "output_tokens": 12,
                                "input_tokens_details": {"cached_tokens": 160},
                                "output_tokens_details": {"reasoning_tokens": 4},
                            },
                        },
                    }),
                ]
            elif call_num == 3:
                # Sideband structured probe
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": '{"verdict":"ok"}'}),
                    _sse_frame({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "usage": {"input_tokens": 225, "output_tokens": 8},
                        },
                    }),
                ]
            elif call_num == 4:
                # Turn 2: max_output_tokens incomplete -> normalized to stop == 'length'
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "cutoff..."}),
                    _sse_frame({
                        "type": "response.incomplete",
                        "response": {
                            "status": "incomplete",
                            "incomplete_details": {"reason": "max_output_tokens"},
                            "usage": {"input_tokens": 240, "output_tokens": 50},
                        },
                    }),
                ]
            else:
                # Turn 3 on oa/gpt-5-mini: cross-model hot-switch MUST strip oa/gpt-5 encrypted_content!
                frames = [
                    _sse_frame({"type": "response.output_text.delta", "output_index": 0, "delta": "Switched cleanly."}),
                    _sse_frame({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "usage": {"input_tokens": 260, "output_tokens": 10},
                        },
                    }),
                ]

            for frame in frames:
                await resp.write(frame)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/responses", handle_responses)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        try:
            snap_tool = define_tool(
                name="snap",
                description="Capture UI snapshot",
                parameters={"type": "object", "required": ["target"], "properties": {"target": {"type": "string"}}},
                execute=lambda args, _ctx: {"target": args["target"]},
                to_model_parts=lambda val: [
                    {"type": "text", "text": f"captured:{val['target']}"},
                    {"type": "image", "mediaType": "image/png", "data": small_png_b64},
                ],
            )
            prov = {
                "id": "oa",
                "type": "openai-responses",
                "baseUrl": f"http://127.0.0.1:{port}/v1",
                "auth": {"scheme": "bearer", "credentialRef": "oa-key"},
                "models": [
                    {
                        "id": "gpt-5",
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                        "reasoningEfforts": ["low", "medium", "high"],
                        "inputModalities": ["text", "image"],
                    },
                    {
                        "id": "gpt-5-mini",
                        "contextTokens": 64000,
                        "maxOutputTokens": 4096,
                        "reasoningEfforts": ["low", "medium", "high"],
                        "inputModalities": ["text", "image"],
                    },
                ],
            }
            prof = define_profile(
                id="main",
                instructions="Stateless responses profile.",
                models={"default": "oa/gpt-5", "allowed": ["oa/gpt-5", "oa/gpt-5-mini"], "defaultEffort": "high"},
                tools=["snap"],
            )
            # Notice protocol=None -> exercises DefaultProtocol automatic routing!
            srv = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=[prov],
                registered_tools=[snap_tool],
                resolve_credential=lambda _ref: "sk-resp-secret",
            )
            try:
                sess = await srv.create_session(session_id="resp-s1", profile_id="main")
                await sess.submit([
                    {"type": "text", "text": "Check header screenshot"},
                    {"type": "image", "mediaType": "image/png", "data": small_png_b64},
                ])
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["status"] == "completed"
                assert sess.turns("main")[-1]["output"] == "Header verified cleanly."

                # Inspect Step 1 & Step 2 wire payloads
                r1, r2 = received_requests[0], received_requests[1]
                assert r1["store"] is False and "previous_response_id" not in r1
                assert r1["max_output_tokens"] == 4096
                assert "Stateless responses profile." in r1["instructions"]
                assert r1["reasoning"] == {"effort": "high", "summary": "auto"}
                assert r1["tools"][0]["type"] == "function" and "name" in r1["tools"][0]
                user_item = r1["input"][0]
                assert user_item["content"][0] == {"type": "input_text", "text": "Check header screenshot"}
                assert user_item["content"][1]["type"] == "input_image"

                # Step 2 MUST replay encrypted_content reasoning + function_call + multimodal function_call_output!
                assert r2["store"] is False and "previous_response_id" not in r2
                r_items = [i for i in r2["input"] if i["type"] == "reasoning"]
                assert len(r_items) == 1
                assert r_items[0]["encrypted_content"] == "enc_state_abc123"
                fco = [i for i in r2["input"] if i["type"] == "function_call_output"][0]
                assert fco["call_id"] == "call_snap_1"
                assert isinstance(fco["output"], list)
                assert any(p["type"] == "input_image" for p in fco["output"])

                # Sideband probe retains locked tools + tool_choice="none" + text.format json_schema
                probe_res = await sess.conversations.foreground().probe(
                    prompt="Return JSON verdict",
                    output_schema={
                        "type": "object",
                        "required": ["verdict"],
                        "properties": {"verdict": {"type": "string"}},
                    },
                )
                assert probe_res["output"] == {"verdict": "ok"}
                r3 = received_requests[2]
                assert r3["tool_choice"] == "none"
                assert len(r3["tools"]) == len(r1["tools"])
                assert r3["text"]["format"]["type"] == "json_schema"
                assert r3["text"]["format"]["strict"] is True

                # Usage 5D aggregation (usage-statistics@0.4.0)
                usage = sess.usage()
                assert usage["totals"]["tokens"]["input"]["observed"] == 120 + 210 + 225
                assert usage["totals"]["tokens"]["output"]["observed"] == 35 + 12 + 8
                assert usage["totals"]["tokens"]["cacheRead"]["observed"] == 80 + 160
                assert usage["totals"]["tokens"]["reasoning"]["observed"] == 20 + 4

                # Turn 2: response.incomplete(max_output_tokens) -> normalized to stop: 'length' on attempt!
                await sess.submit("trigger truncation")
                await sess.when_idle(timeout_s=5.0)
                last_turn = sess.turns("main")[-1]
                assert last_turn["status"] == "completed"
                trunc_attempts = [
                    v for k, v in sess._journal.records.items()
                    if k.startswith("attempt:") and isinstance(v, dict) and v.get("turnId") == last_turn["turnId"]
                ]
                assert trunc_attempts[0]["stop"] == "length"

                # Turn 3: hot-switch within OpenAI Responses (`oa/gpt-5 -> oa/gpt-5-mini`) strips encrypted_content!
                await sess.directive(
                    "followUp",
                    [
                        {"type": "model", "model": "oa/gpt-5-mini"},
                        {"type": "message", "content": "Switch to mini"},
                    ],
                )
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["output"] == "Switched cleanly."
                r5 = received_requests[4]
                assert [i for i in r5["input"] if i["type"] == "reasoning"] == []

                await sess.close()

                # Cold reopen verifies encryptedContent + origin model survive storage/response.py round-trip!
                reopened = await srv.open_session("resp-s1")
                assistant_msgs = [m for m in reopened.messages("main") if m["role"] == "assistant"]
                assert assistant_msgs[0]["model"] == "oa/gpt-5"
                assert assistant_msgs[0]["blocks"][0]["encryptedContent"] == "enc_state_abc123"
                await reopened.close()
            finally:
                await srv.close()
        finally:
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. Anthropic Messages SSE + 4 cache_control breakpoints + thinking + usage
# ---------------------------------------------------------------------------


def test_anthropic_messages_end_to_end_sse_caching_thinking_signature_and_total_usage(tmp_path: Path):
    async def run():
        anth_requests: list[tuple[dict[str, str], dict[str, Any]]] = []
        chat_requests: list[dict[str, Any]] = []

        async def handle_chat(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            chat_requests.append(body)
            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)
            # Produce an UNSIGNED reasoning block on DeepSeek/OpenAI style chat-completions
            await resp.write(_sse_frame({
                "choices": [{"index": 0, "delta": {"reasoning_content": "unsigned-deepseek-thought", "content": "Chat reply"}, "finish_reason": None}]
            }))
            await resp.write(_sse_frame({
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
            }))
            await resp.write(_sse_frame({
                "choices": [],
                "usage": {"prompt_tokens": 50, "completion_tokens": 10},
            }))
            await resp.write(b"data: [DONE]\n\n")
            await resp.write_eof()
            return resp

        async def handle_anthropic(request: web.Request) -> web.StreamResponse:
            hdrs = {k.lower(): v for k, v in request.headers.items()}
            body = await request.json()
            anth_requests.append((hdrs, body))
            n = len(anth_requests)

            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)

            if n == 1:
                # Step 1 on Anthropic: signed thinking + redacted_thinking + 2 tool_use calls!
                frames = [
                    _sse_frame({
                        "type": "message_start",
                        "message": {
                            "id": "msg_1",
                            "usage": {
                                "input_tokens": 100,
                                "cache_read_input_tokens": 900,
                                "cache_creation_input_tokens": 50,
                                "output_tokens": 1,
                            },
                        },
                    }, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "Claude signed thought."}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig_claude_001"}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "content_block_start", "index": 1, "content_block": {"type": "redacted_thinking", "data": "redacted_blob_xyz"}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_stop", "index": 1}, event="content_block_stop"),
                    _sse_frame({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "tu_1", "name": "calc", "input": {}}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": '{"x":2}'}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 2}, event="content_block_stop"),
                    _sse_frame({"type": "content_block_start", "index": 3, "content_block": {"type": "tool_use", "id": "tu_2", "name": "calc", "input": {}}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 3, "delta": {"type": "input_json_delta", "partial_json": '{"x":3}'}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 3}, event="content_block_stop"),
                    _sse_frame({
                        "type": "message_delta",
                        "delta": {"stop_reason": "tool_use"},
                        "usage": {"output_tokens": 40},
                    }, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            elif n == 2:
                # Step 2 after contiguous tool_results
                frames = [
                    _sse_frame({
                        "type": "message_start",
                        "message": {
                            "id": "msg_2",
                            "usage": {
                                "input_tokens": 80,
                                "cache_read_input_tokens": 1000,
                                "cache_creation_input_tokens": 20,
                                "output_tokens": 1,
                            },
                        },
                    }, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Sum is 5."}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 15}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            elif n == 3:
                # Sideband with responseFormat -> 2nd system block uncached + tool_choice={type: "none"}
                frames = [
                    _sse_frame({
                        "type": "message_start",
                        "message": {"id": "msg_3", "usage": {"input_tokens": 50, "cache_read_input_tokens": 1080, "output_tokens": 1}},
                    }, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": '{"tag":"math"}'}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 6}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            elif n == 4:
                # Same-protocol cross-model hot-switch (`anth/sonnet` -> `anth/opus`):
                # MUST strip `anth/sonnet` signature & redacted_thinking!
                frames = [
                    _sse_frame({
                        "type": "message_start",
                        "message": {"id": "msg_opus", "usage": {"input_tokens": 90, "output_tokens": 1}},
                    }, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Opus verified."}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 12}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            else:
                # Context window exceeded stop_reason -> ModelError('context-overflow')
                frames = [
                    _sse_frame({
                        "type": "message_start",
                        "message": {"id": "msg_4", "usage": {"input_tokens": 500, "output_tokens": 0}},
                    }, event="message_start"),
                    _sse_frame({
                        "type": "message_delta",
                        "delta": {"stop_reason": "model_context_window_exceeded"},
                        "usage": {"output_tokens": 0},
                    }, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]

            for f in frames:
                await resp.write(f)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/chat/completions", handle_chat)
        app.router.add_post("/v1/messages", handle_anthropic)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        def _count_cache_breakpoints(body: dict[str, Any]) -> int:
            c = sum(1 for t in body.get("tools", ()) if "cache_control" in t)
            c += sum(1 for s in body.get("system", ()) if "cache_control" in s)
            for m in body.get("messages", ()):
                if isinstance(m.get("content"), list):
                    c += sum(1 for b in m["content"] if isinstance(b, dict) and "cache_control" in b)
            return c

        try:
            calc_tool = define_tool(
                name="calc",
                description="Double x",
                parameters={"type": "object", "required": ["x"], "properties": {"x": {"type": "integer"}}},
                execute=lambda args, _c: {"v": args["x"]},
            )
            providers = [
                {
                    "id": "ds",
                    "type": "chat-completions",
                    "baseUrl": f"http://127.0.0.1:{port}/v1",
                    "auth": {"scheme": "bearer", "credentialRef": "k"},
                    "models": [{"id": "r1", "contextTokens": 64000, "maxOutputTokens": 4096, "reasoningEfforts": ["high"]}],
                },
                {
                    "id": "anth",
                    "type": "anthropic-messages",
                    "baseUrl": f"http://127.0.0.1:{port}/v1",
                    "auth": {"scheme": "x-api-key", "credentialRef": "anth-k"},
                    "models": [
                        {
                            "id": "sonnet",
                            "contextTokens": 200000,
                            "maxOutputTokens": 4096,
                            "reasoningEfforts": ["low", "high"],
                            "thinkingBudgets": {"high": 12000},
                        },
                        {
                            "id": "opus",
                            "contextTokens": 200000,
                            "maxOutputTokens": 4096,
                            "reasoningEfforts": ["low", "high"],
                        },
                    ],
                },
                {
                    "id": "anth-custom-hdr",
                    "type": "anthropic-messages",
                    "endpoint": {
                        "url": f"http://127.0.0.1:{port}/v1/messages",
                        "headers": {"Anthropic-Version": "2024-10-01"},
                    },
                    "auth": {"scheme": "x-api-key", "credentialRef": "anth-k"},
                    "models": [{"id": "haiku", "contextTokens": 100000, "maxOutputTokens": 2048}],
                },
            ]
            prof = define_profile(
                id="main",
                instructions="Cross-provider reasoning profile.",
                models={
                    "default": "ds/r1",
                    "allowed": ["ds/r1", "anth/sonnet", "anth/opus", "anth-custom-hdr/haiku"],
                    "defaultEffort": "high",
                },
                tools=["calc"],
            )
            srv = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=providers,
                registered_tools=[calc_tool],
                resolve_credential=lambda _r: "anth-secret",
            )
            try:
                sess = await srv.create_session(session_id="anth-s1", profile_id="main")
                # Turn 1 on ds/r1 produces unsigned reasoning history
                await sess.submit("First turn on DeepSeek")
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["output"] == "Chat reply"

                # Turn 2: hot-switch to anth/sonnet with maxOutputTokens=3000 -> clamp thinking.budget_tokens to 2999!
                await sess.directive(
                    "followUp",
                    [
                        {"type": "model", "model": "anth/sonnet"},
                        {"type": "effort", "effort": "high"},
                        {"type": "maxOutputTokens", "maxOutputTokens": 3000},
                        {"type": "message", "content": "Compute with Claude"},
                    ],
                )
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["output"] == "Sum is 5."

                hdr1, req1 = anth_requests[0]
                assert hdr1["anthropic-version"] == "2023-06-01"
                assert hdr1["x-api-key"] == "anth-secret"
                # maxOutputTokens=3000 >= 2048 -> upper_bound = 3000 - 1024 = 1976!
                assert req1["thinking"] == {"type": "enabled", "budget_tokens": 1976}
                assert _count_cache_breakpoints(req1) <= 4
                assert req1["tools"][-1]["cache_control"] == {"type": "ephemeral"}
                assert req1["system"][0]["cache_control"] == {"type": "ephemeral"}
                # Unsigned historical reasoning block from ds/r1 MUST be skipped safely!
                prev_assistant = [m for m in req1["messages"] if m["role"] == "assistant"][0]
                assert all(b["type"] != "thinking" for b in prev_assistant["content"])

                # Step 2 request MUST replay signed `thinking` + `redacted_thinking` AND coalesce both tool_results into 1 user msg!
                _, req2 = anth_requests[1]
                assert _count_cache_breakpoints(req2) <= 4
                claude_assistant = [m for m in req2["messages"] if m["role"] == "assistant"][-1]
                b_types = [b["type"] for b in claude_assistant["content"]]
                assert b_types == ["thinking", "redacted_thinking", "tool_use", "tool_use"]
                assert claude_assistant["content"][0]["signature"] == "sig_claude_001"
                assert claude_assistant["content"][1]["data"] == "redacted_blob_xyz"
                last_user = req2["messages"][-1]
                assert last_user["role"] == "user"
                assert [b["type"] for b in last_user["content"]] == ["tool_result", "tool_result"]

                # Check step 1 attempt usage normalization: 100 + 900 + 50 == 1050!
                anth_attempts = [
                    v for k, v in sess._journal.records.items()
                    if k.startswith("attempt:") and isinstance(v, dict) and v.get("model") == "anth/sonnet"
                ]
                first_att = sorted(anth_attempts, key=lambda a: a["createdAt"])[0]
                assert first_att["usage"] == {
                    "input": 1050,
                    "cacheRead": 900,
                    "cacheWrite": 50,
                    "output": 40,
                }

                # Sideband with output_schema: system[1] has NO cache_control, tools preserved + tool_choice={type: "none"}
                sb = await sess.conversations.foreground().probe(
                    prompt="Classify",
                    output_schema={"type": "object", "required": ["tag"], "properties": {"tag": {"type": "string"}}},
                )
                assert sb["output"] == {"tag": "math"}
                _, req3 = anth_requests[2]
                assert _count_cache_breakpoints(req3) <= 4
                assert req3["tool_choice"] == {"type": "none"}
                assert len(req3["system"]) == 2
                assert "cache_control" in req3["system"][0]
                assert "cache_control" not in req3["system"][1]

                # Same-protocol cross-model hot-switch (`anth/sonnet` -> `anth/opus`):
                # MUST strip `anth/sonnet` signature & redacted_thinking so zero HTTP 400 Invalid signature occurs!
                await sess.directive(
                    "followUp",
                    [
                        {"type": "model", "model": "anth/opus"},
                        {"type": "message", "content": "Switch to Opus"},
                    ],
                )
                await sess.when_idle(timeout_s=5.0)
                assert sess.turns("main")[-1]["output"] == "Opus verified."
                _, req_opus = anth_requests[3]
                for m in req_opus["messages"]:
                    if m["role"] == "assistant":
                        assert all(
                            b["type"] not in ("thinking", "redacted_thinking")
                            for b in m["content"]
                        )

                # Custom Anthropic-Version header preserved + model_context_window_exceeded -> context-overflow
                await sess.directive(
                    "followUp",
                    [
                        {"type": "model", "model": "anth-custom-hdr/haiku"},
                        {"type": "effort", "effort": None},
                        {"type": "maxOutputTokens", "maxOutputTokens": 2048},
                        {"type": "message", "content": "Overflow check"},
                    ],
                )
                await sess.when_idle(timeout_s=5.0)
                hdr5, _ = anth_requests[4]
                assert hdr5["anthropic-version"] == "2024-10-01"
                assert sess.turns("main")[-1]["status"] == "failed"
                assert sess.turns("main")[-1]["code"] == "context-overflow"

                await sess.close()
            finally:
                await srv.close()
        finally:
            await runner.cleanup()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. Multimodal images, > 8 KiB .bin persistence, tile budget & fallback
# ---------------------------------------------------------------------------


def test_multimodal_images_inline_vs_artifact_bin_tool_parts_tile_budget_and_model_fallback(tmp_path: Path):
    async def run():
        small_jpeg = _make_jpeg_bytes(640, 480)
        small_gif = _make_gif_bytes(320, 240)
        small_webp = _make_webp_bytes(512, 512)
        assert len(small_jpeg) <= 8192

        # 32 KiB 1024x1024 PNG (> 8192 bytes -> MUST spill to <sha256>.bin!)
        large_png = _make_png_bytes(1024, 1024, pad_bytes=32 * 1024)
        assert len(large_png) > 8192
        large_png_sha = hashlib.sha256(large_png).hexdigest()
        large_png_b64 = base64.b64encode(large_png).decode("ascii")

        tool_png = _make_png_bytes(512, 512, pad_bytes=16 * 1024)
        tool_png_sha = hashlib.sha256(tool_png).hexdigest()
        tool_png_b64 = base64.b64encode(tool_png).decode("ascii")

        captured_payloads: list[dict[str, Any]] = []

        class RecordingProto:
            def __init__(self) -> None:
                self.step = 0

            async def stream(self, req: dict[str, Any]):
                captured_payloads.append(req["payload"])
                self.step += 1
                if self.step == 1:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "c_shot", "name": "screenshot", "arguments": "{}"}],
                        "usage": {"input": 100, "output": 10},
                    }
                else:
                    yield {
                        "type": "result",
                        "text": f"done-{self.step}",
                        "blocks": [{"type": "text", "text": f"done-{self.step}"}],
                        "stop": "stop",
                        "usage": {"input": 120, "output": 10},
                    }

        shot_tool = define_tool(
            name="screenshot",
            description="Take 16 KiB PNG screenshot",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
            to_model_parts=lambda _v: [
                {"type": "text", "text": "screen-ok"},
                {"type": "image", "mediaType": "image/png", "data": tool_png_b64},
            ],
        )

        big_text_tool = define_tool(
            name="big_caption",
            description="Return > 12000 char text + image via to_model_parts",
            parameters={"type": "object"},
            execute=lambda _a, _c: {"ok": True},
            to_model_parts=lambda _v: [
                {"type": "text", "text": "T" * 15_000},
                {"type": "image", "mediaType": "image/jpeg", "data": base64.b64encode(small_jpeg).decode("ascii")},
            ],
        )

        prov = {
            "id": "p",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [
                {"id": "vision", "contextTokens": 64000, "maxOutputTokens": 4096, "inputModalities": ["text", "image"]},
                {"id": "text-only", "contextTokens": 64000, "maxOutputTokens": 4096, "inputModalities": ["text"]},
            ],
        }
        prof = define_profile(
            id="main",
            instructions="Multimodal test",
            models={"default": "p/text-only", "allowed": ["p/vision", "p/text-only"]},
            tools=["screenshot", "big_caption"],
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[prov],
            registered_tools=[shot_tool, big_text_tool],
            protocol=RecordingProto(),
        )
        try:
            sess = await srv.create_session(session_id="mm-s1", profile_id="main")
            seq_before = sess._journal.seq

            # 0x0 dimension payloads across PNG, GIF, JPEG, WebP(VP8 )
            zero_png = _make_png_bytes(0, 10)
            zero_gif = _make_gif_bytes(10, 0)
            zero_jpeg = _make_jpeg_bytes(0, 0)
            vp8_zero_chunk = b"VP8 " + struct.pack("<I", 10) + b"\x00\x00\x00\x9d\x01\x2a\x00\x00\x10\x00"
            zero_webp = b"RIFF" + struct.pack("<I", 4 + len(vp8_zero_chunk)) + b"WEBP" + vp8_zero_chunk
            valid_jpeg_b64 = base64.b64encode(small_jpeg).decode("ascii")

            # 1. Invalid image rejections (non-canonical shapes, data: URI, media_type alias, source, 0x0 dims, wrong magic) -> 400 invalid-image
            for bad_part in (
                {"type": "image", "mediaType": "image/png", "url": "https://evil.example/a.png"},
                {"type": "image_url", "image_url": {"url": "https://evil.example/a.png"}},
                {"type": "image", "mediaType": "image/png", "data": "https://evil.example/a.png"},
                {"type": "image", "mediaType": "image/jpeg", "data": f"data:image/jpeg;base64,{valid_jpeg_b64}"},
                {"type": "image", "media_type": "image/jpeg", "data": valid_jpeg_b64},
                {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": valid_jpeg_b64}},
                {"type": "image", "mediaType": "image/png", "data": base64.b64encode(zero_png).decode("ascii")},
                {"type": "image", "mediaType": "image/gif", "data": base64.b64encode(zero_gif).decode("ascii")},
                {"type": "image", "mediaType": "image/jpeg", "data": base64.b64encode(zero_jpeg).decode("ascii")},
                {"type": "image", "mediaType": "image/webp", "data": base64.b64encode(zero_webp).decode("ascii")},
                {"type": "image", "mediaType": "image/svg+xml", "data": base64.b64encode(b"<svg/>").decode("ascii")},
                {"type": "image", "mediaType": "image/png", "data": "not-valid-base64!!!"},
                {"type": "image", "mediaType": "image/png", "data": base64.b64encode(b"NOT_A_PNG_HEADER").decode("ascii")},
            ):
                with pytest.raises(ServiceError) as exc_img:
                    await sess.directive(
                        "followUp",
                        [
                            {"type": "model", "model": "p/vision"},
                            {"type": "message", "content": [bad_part]},
                        ],
                    )
                assert exc_img.value.code == "invalid-image" and exc_img.value.status == 400
            assert sess._journal.seq == seq_before

            # 2. Joint Preflight: submitting image to text-only model immediately fails with 400 modality-not-supported
            # AND writes ZERO journal records and ZERO .bin artifacts!
            with pytest.raises(ServiceError) as exc_mod:
                await sess.submit([
                    {"type": "text", "text": "look at this"},
                    {"type": "image", "mediaType": "image/png", "data": large_png_b64},
                ])
            assert exc_mod.value.code == "modality-not-supported" and exc_mod.value.status == 400
            assert sess._journal.seq == seq_before
            assert not sess.artifacts_dir.exists()

            # 3. Switch to p/vision + submit inline JPEG/GIF/WebP + > 8 KiB 32 KiB PNG!
            await sess.directive(
                "followUp",
                [
                    {"type": "model", "model": "p/vision"},
                    {
                        "type": "message",
                        "content": [
                            {"type": "text", "text": "Inspect all four formats"},
                            {"type": "image", "mediaType": "image/jpeg", "data": base64.b64encode(small_jpeg).decode("ascii")},
                            {"type": "image", "mediaType": "image/gif", "data": base64.b64encode(small_gif).decode("ascii")},
                            {"type": "image", "mediaType": "image/webp", "data": base64.b64encode(small_webp).decode("ascii")},
                            {"type": "image", "mediaType": "image/png", "data": large_png_b64},
                        ],
                    },
                ],
            )
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"

            # Verify > 8 KiB user PNG AND > 8 KiB tool PNG are stored as .bin files and NOT inlined in journal.jsonl!
            assert (sess.artifacts_dir / f"{large_png_sha}.bin").read_bytes() == large_png
            assert (sess.artifacts_dir / f"{tool_png_sha}.bin").read_bytes() == tool_png
            jsonl_raw = (tmp_path / "sessions" / "mm-s1" / "journal.jsonl").read_text(encoding="utf-8")
            assert large_png_b64[:64] not in jsonl_raw
            assert tool_png_b64[:64] not in jsonl_raw

            msgs = sess.messages("main")
            user_parts = msgs[0]["parts"]
            assert "data" in user_parts[1] and "artifactRef" not in user_parts[1]  # <= 8 KiB inline
            assert user_parts[4] == {
                "type": "image",
                "mediaType": "image/png",
                "bytes": len(large_png),
                "artifactRef": large_png_sha,
                "width": 1024,
                "height": 1024,
            }
            tool_msg = [m for m in msgs if m["role"] == "tool"][0]
            assert tool_msg["parts"][1]["artifactRef"] == tool_png_sha

            # P0-1: ChatCompletions wire encoding injects image_url on real user ONLY and NEVER fabricates role: "user"
            # after role: "tool" — instead appends deterministic placeholder in-place inside role: "tool"!
            from solaris_agent.runtime.tools.projection import MODEL_OUTPUT_BYTES, projected_content
            from solaris_agent.llm.chat_completions import _wire_input as chat_wire

            step2_wire = chat_wire(captured_payloads[1])
            assert step2_wire["messages"][-1]["role"] == "tool"
            assert [m["role"] for m in step2_wire["messages"]] == ["system", "user", "assistant", "tool"]
            assert (
                f"[Image omitted in chat-completions tool result: mediaType=image/png, bytes={len(tool_png)}, ref={tool_png_sha}]"
                in step2_wire["messages"][-1]["content"]
            )

            # P1-2(2): to_model_parts text blocks MUST also obey MODEL_OUTPUT_BYTES (8192 UTF-8 bytes) truncation!
            trunc_proj = projected_content(
                big_text_tool,
                {"value": {"ok": True}},
                {"ok": True},
                call_ref="cref_big_parts",
                artifacts_dir=sess.artifacts_dir,
                session_id=sess.session_id,
                max_output_bytes=MODEL_OUTPUT_BYTES,
            )
            assert trunc_proj["continuation"] is not None
            assert trunc_proj["continuation"]["p1"].startswith("p1.")
            assert trunc_proj["continuation"]["bytes"] > MODEL_OUTPUT_BYTES
            text_parts_after = [p for p in trunc_proj["parts"] if p["type"] == "text"]
            assert len(text_parts_after) == 1
            assert len(text_parts_after[0]["text"].encode("utf-8")) <= MODEL_OUTPUT_BYTES
            env_parsed = json.loads(text_parts_after[0]["text"])
            assert env_parsed["truncated"] is True
            assert env_parsed["nextOffset"] == len(env_parsed["preview"].encode("utf-8"))
            assert env_parsed["nextOffset"] > 0

            # 4. Visual tile token estimation: 32 KiB 1024x1024 PNG == 4*170+85 = 765 tokens (NOT ~15,000 Base64 tokens!),
            # unknown-dimension image == 1600 tokens!
            est_known = estimate_input_tokens({
                "model": "vision",
                "maxOutputTokens": 512,
                "messages": [{
                    "role": "user",
                    "content": "hi",
                    "parts": [
                        {"type": "text", "text": "hi"},
                        {"type": "image", "mediaType": "image/png", "bytes": len(large_png), "data": large_png_b64, "width": 1024, "height": 1024},
                    ],
                }],
            })
            est_unknown = estimate_input_tokens({
                "model": "vision",
                "maxOutputTokens": 512,
                "messages": [{
                    "role": "user",
                    "content": "hi",
                    "parts": [
                        {"type": "text", "text": "hi"},
                        {"type": "image", "mediaType": "image/png", "bytes": len(large_png), "data": large_png_b64},
                    ],
                }],
            })
            assert 765 < est_known < 900
            assert est_unknown - est_known == 1600 - 765

            # 5. Switch conversation with existing image history to p/text-only -> succeeds & degrades to placeholder!
            await sess.directive(
                "followUp",
                [
                    {"type": "model", "model": "p/text-only"},
                    {"type": "message", "content": "Summarize textually"},
                ],
            )
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["output"] == "done-3"

            text_only_payload = captured_payloads[-1]
            for wm in text_only_payload["messages"]:
                assert "parts" not in wm
            omitted_user = text_only_payload["messages"][1]["content"]
            expected_ph = (
                f"[Image omitted: image/png, {len(large_png)} bytes, "
                f"ref={large_png_sha[:12]}; active model does not support image input]"
            )
            assert expected_ph in omitted_user
            omitted_tool = [m for m in text_only_payload["messages"] if m["role"] == "tool"][0]["content"]
            assert f"ref={tool_png_sha[:12]}; active model does not support image input]" in omitted_tool
            # Underlying durable history still retains original artifactRef intact!
            assert sess.messages("main")[0]["parts"][4]["artifactRef"] == large_png_sha

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. Bounded WatchStream: full 12-event family, scoping, close, and 503 slow-observer
# ---------------------------------------------------------------------------


def test_watch_stream_full_event_family_scoping_close_and_503_slow_observer(tmp_path: Path):
    async def run():
        def prog_exec(args: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
            # Emit 600-char progress -> MUST be truncated to 512 chars on tool_progress!
            ctx["reportProgress"]("P" * 600)
            return {"echo": args["v"]}

        prog_tool = define_tool(
            name="prog",
            description="Tool reporting progress",
            parameters={"type": "object", "required": ["v"], "properties": {"v": {"type": "string"}}},
            execute=prog_exec,
        )
        child_prof = define_profile(
            id="worker",
            instructions="Worker",
            models={"default": "prov/fast"},
            tools=["prog"],
        )
        main_prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["prog"],
            human_interaction={"allowAskUser": True},
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 4},
            context={"compaction": {"backgroundTriggerRatio": 0.85, "blockingLimitRatio": 0.95}},
        )

        class StreamProto:
            def __init__(self) -> None:
                self.n = 0

            async def stream(self, req: dict[str, Any]):
                self.n += 1
                msgs = req["payload"]["messages"]
                last_content = msgs[-1]["content"]
                if "child-task" in last_content and not any(m["role"] == "tool" for m in msgs):
                    yield {"type": "delta", "kind": "reasoning", "text": "thinking-child"}
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [{"type": "reasoning", "text": "thinking-child"}],
                        "stop": "tools",
                        "toolCalls": [{"id": "tc_p", "name": "prog", "arguments": '{"v":"c1"}'}],
                        "usage": {"input": 20, "output": 5},
                    }
                    return
                if "ask-me" in last_content and not any(m["role"] == "tool" for m in msgs):
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "tc_a", "name": "ask_user", "arguments": '{"question":"Proceed?"}'}],
                        "usage": {"input": 20, "output": 5},
                    }
                    return
                if "fail-me" in last_content:
                    raise ModelError("invalid-request")
                if "slow-cancel" in last_content:
                    await asyncio.sleep(10.0)
                if "<context_units>" in last_content:
                    plan = json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_3", "summary": "S", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_4", "endUnitId": "u_5", "summary": None, "preservedRefs": None},
                        ]
                    })
                    yield {"type": "result", "text": plan, "blocks": [{"type": "text", "text": plan}], "stop": "stop", "usage": {"input": 30, "output": 10}}
                    return
                yield {"type": "delta", "kind": "text", "text": "ok"}
                yield {"type": "result", "text": "ok", "blocks": [{"type": "text", "text": "ok"}], "stop": "stop", "usage": {"input": 20, "output": 5}}

        sess_ref: list[Any] = []
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[main_prof, child_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[prog_tool],
            protocol=StreamProto(),
            on_interaction=lambda rec: sess_ref and asyncio.create_task(
                sess_ref[0].interactions.resolve(rec["interactionId"], {"answer": "yes"})
            ),
        )
        try:
            sess = await srv.create_session(session_id="watch-s1", profile_id="main")
            sess_ref.append(sess)
            c1 = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="c1")

            all_watch = sess.watch()
            c1_watch = sess.watch(conversation_id="c1")
            assert isinstance(all_watch, WatchStream)

            # First frame MUST immediately be snapshot!
            snap_all = await anext(all_watch)
            snap_c1 = await anext(c1_watch)
            assert snap_all["type"] == "snapshot" and snap_all["commitSeq"] == sess._journal.seq
            assert snap_c1["type"] == "snapshot" and [c["conversationId"] for c in snap_c1["conversations"]] == ["c1"]

            # Run HITL turn + second turn + manual compaction on `main`, and tool+progress turn on `c1`
            await sess.submit("ask-me " + ("x" * 200))
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("second main turn " + ("y" * 200))
            await sess.when_idle(timeout_s=5.0)
            comp_res = await sess.compact("main")
            assert comp_res is not None

            await c1.submit("child-task")
            await sess.when_idle(timeout_s=5.0)

            # Trigger turn_failed on c2 and turn_cancelled on c3
            c2 = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="c2")
            await c2.submit("fail-me")
            await sess.when_idle(timeout_s=5.0)

            c3 = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="c3")
            await c3.submit("slow-cancel")
            await asyncio.sleep(0.03)
            await c3.cancel()

            # Drain collected events from both streams
            c1_events = [snap_c1]
            while c1_watch._queue:
                c1_events.append(await anext(c1_watch))

            # Verify c1_watch ONLY received c1 events and has truncated 512-char tool_progress!
            assert all(ev.get("conversationId") == "c1" for ev in c1_events[1:])
            c1_types = {ev["type"] for ev in c1_events}
            assert {"snapshot", "turn_started", "conversation_state", "delta", "tool", "tool_progress", "turn_completed"} <= c1_types
            tp = [ev for ev in c1_events if ev["type"] == "tool_progress"][0]
            assert len(tp["summary"]) == 512 and tp["summary"] == "P" * 512

            all_events = [snap_all]
            while all_watch._queue:
                all_events.append(await anext(all_watch))
            all_types = {ev["type"] for ev in all_events}
            expected_all_12 = {
                "snapshot",
                "delta",
                "turn_started",
                "turn_completed",
                "turn_failed",
                "turn_cancelled",
                "conversation_state",
                "tool",
                "tool_progress",
                "interaction",
                "compaction_started",
                "compaction_settled",
            }
            assert expected_all_12 <= all_types
            settled_ev = [ev for ev in all_events if ev["type"] == "compaction_settled"][0]
            assert settled_ev["compacted"] is True
            assert settled_ev["status"] == "committed"
            assert "viewId" in settled_ev and "coveredThroughSeq" in settled_ev
            assert settled_ev["afterTokens"] < settled_ev["beforeTokens"]

            # Now test slow-observer (503) with exact lastCommitSeq!
            slow = sess.watch()
            first_snap = await anext(slow)
            expected_last_seq = first_snap["commitSeq"]
            assert slow.last_delivered_seq == expected_last_seq

            # Flood > 128 transient events while `slow` is not reading
            for i in range(135):
                sess.emit_watch({"type": "delta", "conversationId": "main", "turnId": "t", "kind": "text", "text": str(i)})

            with pytest.raises(ServiceError) as exc_slow:
                await anext(slow)
            assert exc_slow.value.code == "slow-observer"
            assert exc_slow.value.status == 503
            assert exc_slow.value.details == {
                "constraint": "observation",
                "lastCommitSeq": expected_last_seq,
            }

            # Re-subscribing immediately yields a fresh snapshot!
            recovered_watch = sess.watch()
            fresh_snap = await anext(recovered_watch)
            assert fresh_snap["type"] == "snapshot" and fresh_snap["commitSeq"] == sess._journal.seq

            # Closing session clears queue and ends async iteration cleanly without error
            sess.emit_watch({"type": "delta", "conversationId": "main", "turnId": "t", "kind": "text", "text": "buffered"})
            await sess.close()
            remaining = [ev async for ev in recovered_watch]
            assert remaining == []
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. context_budget(), allowAskUser slot, compact(focus=...) preemption, tight 4096 cap & scope anchor
# ---------------------------------------------------------------------------


def test_context_budget_allow_ask_user_compact_focus_preemption_and_tight_budget(tmp_path: Path):
    async def run():
        comp_bg_entered = asyncio.Event()
        compaction_prompts: list[str] = []
        compaction_max_out: list[int] = []
        post_compaction_messages: list[list[dict[str, Any]]] = []

        big_prov = {
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "big", "contextTokens": 128000, "maxOutputTokens": 16384}],
        }
        disallowed_prof = define_profile(
            id="locked",
            instructions="Locked HITL profile.",
            models={"default": "prov/big"},
            tools=[],
            human_interaction={"allowAskUser": False},
        )
        prof = define_profile(
            id="main",
            instructions="Interactive controls profile.",
            models={"default": "prov/big", "maxOutputTokens": 12000},
            tools=[],
            human_interaction={"allowAskUser": True},
            context={
                "headroomTokens": 1000,
                "compaction": {"backgroundTriggerRatio": 0.75, "blockingLimitRatio": 0.95},
            },
        )

        tool_names_seen: list[list[str]] = []
        sys_prompts_seen: list[str] = []

        class ControlProto:
            async def stream(self, req: dict[str, Any]):
                payload = req["payload"]
                msgs = payload["messages"]
                last_msg = msgs[-1]["content"]

                if "<context_units>" in last_msg:
                    compaction_prompts.append(last_msg)
                    compaction_max_out.append(payload["maxOutputTokens"])
                    if "<compaction_focus>" not in last_msg:
                        # Unfocused background compaction stalls until preempted!
                        comp_bg_entered.set()
                        await asyncio.sleep(30.0)
                    plan = json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Focused summary", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                        ]
                    })
                    yield {"type": "result", "text": plan, "blocks": [{"type": "text", "text": plan}], "stop": "stop", "usage": {"input": 50, "output": 20}}
                    return

                sys_prompts_seen.append(msgs[0]["content"])
                tool_names_seen.append([t["name"] for t in (payload.get("tools") or ())])
                post_compaction_messages.append(msgs)

                reply = "completed-step " + ("z" * 180)
                yield {"type": "result", "text": reply, "blocks": [{"type": "text", "text": reply}], "stop": "stop", "usage": {"input": 30, "output": 10}}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof, disallowed_prof],
            providers=[big_prov],
            registered_tools=[],
            protocol=ControlProto(),
        )
        try:
            # P0-3: Profile without humanInteraction.allowAskUser=True MUST reject allowAskUser=True Directive!
            locked_sess = await srv.create_session(session_id="locked-s1", profile_id="locked")
            with pytest.raises(ServiceError) as exc_mono:
                await locked_sess.directive(
                    "followUp",
                    [
                        {"type": "allowAskUser", "allowAskUser": True},
                        {"type": "message", "content": "try escalate"},
                    ],
                )
            assert exc_mono.value.code == "invalid-directive" and exc_mono.value.status == 400
            await locked_sess.close()

            sess = await srv.create_session(session_id="ctrl-s1", profile_id="main")
            handle = sess.conversations.foreground()

            # 1. Real-time context() & context_budget() zero-side-effect inspection
            seq0 = sess._journal.seq
            budget0 = handle.context_budget()
            ctx0 = sess.context()
            assert sess._journal.seq == seq0
            required_budget_keys = {
                "contextTokens",
                "headroomTokens",
                "reservedOutputTokens",
                "availableInputBudget",
                "estimatedInputTokens",
                "remainingInputTokens",
                "ratio",
                "softTriggerTokens",
                "blockingTriggerTokens",
            }
            assert required_budget_keys <= set(budget0)
            assert required_budget_keys <= set(ctx0)
            assert {"conversationId", "commitSeq", "messageCount", "compaction", "closedUnits"} <= set(ctx0)
            assert budget0["headroomTokens"] == 1000
            assert budget0["reservedOutputTokens"] == 12000
            assert budget0["availableInputBudget"] == budget0["contextTokens"] - budget0["reservedOutputTokens"] - 1000
            assert budget0["remainingInputTokens"] == budget0["availableInputBudget"] - budget0["estimatedInputTokens"]

            # 2. allowAskUser Directive slot validation + co-sourced tool & prompt gating (True -> False -> True)
            with pytest.raises(ServiceError) as exc_bool:
                await handle.directive("followUp", [{"type": "allowAskUser", "allowAskUser": "yes"}])
            assert exc_bool.value.code == "invalid-directive"
            with pytest.raises(ServiceError) as exc_conf:
                await handle.directive(
                    "followUp",
                    [
                        {"type": "allowAskUser", "allowAskUser": True},
                        {"type": "allowAskUser", "allowAskUser": False},
                    ],
                )
            assert exc_conf.value.code == "conflicting-behaviors"

            # Turn 1: disable allowAskUser=False via Directive -> ask_user NOT mounted
            await handle.directive(
                "followUp",
                [
                    {"type": "allowAskUser", "allowAskUser": False},
                    {"type": "message", "content": "turn one " + ("a" * 180)},
                ],
            )
            await sess.when_idle(timeout_s=5.0)
            assert "ask_user" not in tool_names_seen[-1]

            # Turn 2: re-enable allowAskUser=True via Directive -> ask_user mounted in tools AND system prompt!
            await handle.directive(
                "followUp",
                [
                    {"type": "allowAskUser", "allowAskUser": True},
                    {"type": "message", "content": "turn two " + ("b" * 180)},
                ],
            )
            await sess.when_idle(timeout_s=5.0)
            assert handle.record()["activeBinding"]["allowAskUser"] is True
            assert "ask_user" in tool_names_seen[-1]
            assert "ask_user" in sys_prompts_seen[-1]

            # 3. Preempt in-flight unfocused background compaction with manual compact(focus=...)
            # AND verify v0.18.0 default compaction maxOutputTokens = min(32768, 16384, max(1024, 128000//4)) = 16384!
            sess.compactor.trigger_background(sess, "main")
            await asyncio.wait_for(comp_bg_entered.wait(), timeout=2.0)
            assert sess.compactor.is_running("main")

            comp_view = await handle.compact(focus="Preserve deadlock stack trace and root cause")
            assert comp_view is not None and comp_view["generation"] == 1
            assert len(compaction_prompts) == 2
            assert compaction_max_out == [16384, 16384]
            assert "<compaction_focus>" not in compaction_prompts[0]
            assert compaction_prompts[1].endswith(
                "<compaction_focus>\nPreserve deadlock stack trace and root cause\n</compaction_focus>"
            )

            # 4. Subsequent turn receives compacted_context_anchor as native role:"event" with scope == "replaced_history_only"!
            await handle.submit("continue after compaction")
            await sess.when_idle(timeout_s=5.0)
            anchor_events = [
                m for m in post_compaction_messages[-1]
                if m.get("role") == "event" and m.get("event") == "compacted_context_anchor"
            ]
            assert len(anchor_events) == 1
            anchor_xml = anchor_events[0]["content"]
            assert '<compacted_context ' in anchor_xml
            assert 'scope="replaced_history_only"' in anchor_xml
            assert "<summary>\nFocused summary\n</summary>" in anchor_xml

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. Conversation.metadata & ToolContext.conversation_metadata isolation
# ---------------------------------------------------------------------------


def test_conversation_metadata_and_tool_context_isolation(tmp_path: Path):
    async def run():
        seen_contexts: list[dict[str, Any]] = []

        def inspect_ctx(_args: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
            snap = {
                "cid": ctx["conversationId"],
                "snake": json.loads(json.dumps(ctx["conversation_metadata"])),
                "camel": json.loads(json.dumps(ctx["conversationMetadata"])),
            }
            seen_contexts.append(snap)
            # Mutate the passed dict in-place to prove read-only clone isolation!
            if isinstance(ctx["conversation_metadata"], dict):
                ctx["conversation_metadata"]["mutatedByTool"] = True
            return {"ok": True}

        ctx_tool = define_tool(
            name="inspect_ctx",
            description="Inspect conversation metadata",
            parameters={"type": "object"},
            execute=inspect_ctx,
        )
        worker_prof = define_profile(
            id="worker",
            instructions="Worker",
            models={"default": "prov/fast"},
            tools=["inspect_ctx"],
        )
        main_prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            tools=["inspect_ctx"],
            delegation={"allowedProfiles": ["worker"], "maxDepth": 2, "maxOpenChildren": 4},
        )

        class MetaProto:
            async def stream(self, req: dict[str, Any]):
                msgs = req["payload"]["messages"]
                last = msgs[-1]
                # Check schema of conversation_spawn: metadata MUST NOT be exposed!
                for t in req["payload"].get("tools") or ():
                    if t["name"] == "conversation_spawn":
                        assert "metadata" not in t["parameters"]["properties"]
                if last["role"] == "user" and "spawn-with-meta" in last["content"]:
                    # First attempt to forge metadata via conversation_spawn -> MUST fail with invalid-arguments!
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "sp_forged",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "worker",
                                    "conversationId": "forged_c",
                                    "metadata": {"sandboxId": "root-escape"},
                                }),
                            },
                            {
                                "id": "sp_valid",
                                "name": "conversation_spawn",
                                "arguments": json.dumps({
                                    "profileId": "worker",
                                    "conversationId": "spawned_c",
                                    "retention": "persistent",
                                    "prompt": "run-inspect",
                                }),
                            },
                            {"id": "ic_main", "name": "inspect_ctx", "arguments": "{}"},
                        ],
                        "usage": {"input": 20, "output": 10},
                    }
                    return
                if last["role"] == "user" and "run-inspect" in last["content"]:
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "ic_child", "name": "inspect_ctx", "arguments": "{}"}],
                        "usage": {"input": 20, "output": 10},
                    }
                    return
                yield {"type": "result", "text": "done", "blocks": [{"type": "text", "text": "done"}], "stop": "stop", "usage": {"input": 10, "output": 5}}

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[main_prof, worker_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[ctx_tool],
            protocol=MetaProto(),
        )
        try:
            # Validation: non-dict and > 16 KiB metadata rejected with 400 invalid-input!
            for bad_meta in ("not-a-dict", ["list"], {"blob": "x" * 17000}):
                with pytest.raises(ServiceError) as exc_s:
                    await srv.create_session(profile_id="main", metadata=bad_meta)  # type: ignore[arg-type]
                assert exc_s.value.code == "invalid-input" and exc_s.value.status == 400

            sess = await srv.create_session(
                session_id="meta-s1",
                profile_id="main",
                metadata={"rootEnv": "prod"},
            )
            for bad_meta in (123, {"blob": "y" * 17000}):
                with pytest.raises(ServiceError) as exc_c:
                    await sess.conversations.create(profile_id="worker", parent_id="main", metadata=bad_meta)  # type: ignore[arg-type]
                assert exc_c.value.code == "invalid-input" and exc_c.value.status == 400

            c1 = await sess.conversations.create(
                profile_id="worker",
                parent_id="main",
                conversation_id="c1",
                metadata={"worktree": "/tmp/wt-1", "branch": "feat/x"},
            )
            assert c1.record()["metadata"] == {"worktree": "/tmp/wt-1", "branch": "feat/x"}
            view_by_id = {c["conversationId"]: c for c in sess.view()["conversations"]}
            assert view_by_id["main"]["metadata"] == {"rootEnv": "prod"}
            assert view_by_id["c1"]["metadata"] == {"worktree": "/tmp/wt-1", "branch": "feat/x"}

            await c1.submit("run-inspect")
            await sess.submit("spawn-with-meta")
            await sess.when_idle(timeout_s=5.0)

            # Verify forged metadata spawn was rejected with invalid-arguments and never created `forged_c`!
            assert sess.conversations.get("forged_c") is None
            spawn_facts = [f for f in sess.tool_facts("main") if f["name"] == "conversation_spawn"]
            assert spawn_facts[0]["status"] == "failed" and spawn_facts[0]["error"]["code"] == "invalid-arguments"
            assert spawn_facts[1]["status"] == "succeeded"

            # Valid conversation_spawn automatically inherits parent's host metadata!
            by_cid = {item["cid"]: item for item in seen_contexts}
            assert by_cid["main"]["snake"] == {"rootEnv": "prod"}
            assert by_cid["main"]["camel"] == {"rootEnv": "prod"}
            assert by_cid["c1"]["snake"] == {"worktree": "/tmp/wt-1", "branch": "feat/x"}
            assert by_cid["spawned_c"]["snake"] == {"rootEnv": "prod"}
            assert by_cid["spawned_c"]["camel"] == {"rootEnv": "prod"}

            # Persisted metadata MUST remain unmutated despite in-tool mutation!
            assert c1.record()["metadata"] == {"worktree": "/tmp/wt-1", "branch": "feat/x"}
            assert sess.conversations.get("spawned_c").record()["metadata"] == {"rootEnv": "prod"}

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 8. Host async event delivery: post_event coalescing, Paused/ask_user safety, wake modes & 409 target-closed
# ---------------------------------------------------------------------------


def test_post_event_inbox_coalescing_ask_user_paused_protection_wake_modes_and_closed_rejection(tmp_path: Path):
    async def run():
        ask_entered = asyncio.Event()
        slow_sample_entered = asyncio.Event()
        release_slow_sample = asyncio.Event()
        coalesce_tool_entered = asyncio.Event()
        release_coalesce_tool = asyncio.Event()
        obs_entered = asyncio.Event()
        seen_payloads: list[dict[str, Any]] = []

        async def slow_tool_exec(args: dict[str, Any], _ctx: dict[str, Any]) -> dict[str, Any]:
            if args.get("blob"):
                return {"report": "LARGE_ARTIFACT_PAYLOAD_" + ("Q" * 20_000)}
            if args.get("fast"):
                return {"fast": True}
            coalesce_tool_entered.set()
            await release_coalesce_tool.wait()
            return {"slow": True}

        par_tool = define_tool(
            name="par_op",
            description="Parallel tool",
            parameters={"type": "object", "properties": {"fast": {"type": "boolean"}, "blob": {"type": "boolean"}}},
            execute=slow_tool_exec,
        )
        worker_prof = define_profile(
            id="worker",
            instructions="Worker",
            models={"default": "prov/fast"},
        )
        observer_prof = define_profile(
            id="observer",
            instructions="Observer",
            models={"default": "prov/fast"},
            delegation={"allowCommunication": True, "maxDepth": 0, "maxOpenChildren": 0},
        )
        main_prof = define_profile(
            id="main",
            instructions="Event loop profile",
            models={"default": "prov/fast"},
            tools=["par_op"],
            human_interaction={"allowAskUser": True},
            tool_scheduling={"maxConcurrentTools": 4},
            delegation={"allowedProfiles": ["worker", "observer"], "maxDepth": 2, "maxOpenChildren": 6},
        )

        class EventProto:
            async def stream(self, req: dict[str, Any]):
                payload = req["payload"]
                seen_payloads.append(payload)
                msgs = payload["messages"]
                last = msgs[-1]

                if last["role"] == "user" and last["content"] == "make-artifact":
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "blob_1", "name": "par_op", "arguments": '{"blob":true}'}],
                        "usage": {"input": 20, "output": 5},
                    }
                    return
                if last["role"] == "event" and last.get("event") == "conversation_inbox_delivery":
                    parsed_inb = json.loads(last["content"])
                    if parsed_inb.get("artifactRefs") and "read_artifact" not in json.dumps(msgs[:-1]):
                        yield {
                            "type": "result",
                            "text": "",
                            "blocks": [],
                            "stop": "tools",
                            "toolCalls": [{
                                "id": "ra_ev_1",
                                "name": "read_artifact",
                                "arguments": json.dumps({"artifactRef": parsed_inb["artifactRefs"][0], "offset": 0, "limit": 40}),
                            }],
                            "usage": {"input": 20, "output": 5},
                        }
                        return
                if last["role"] == "user" and last["content"] == "wait-on-peer":
                    obs_entered.set()
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "obs_1",
                            "name": "conversation_observe",
                            "arguments": json.dumps({"conversationIds": ["c_peer_active"], "wait": True, "timeoutMs": 5000}),
                        }],
                        "usage": {"input": 20, "output": 5},
                    }
                    return
                if last["role"] == "user" and last["content"] == "ask-first":
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "au_1", "name": "ask_user", "arguments": '{"question":"Approve deploy?"}'}],
                        "usage": {"input": 20, "output": 5},
                    }
                    return
                if last["role"] == "user" and last["content"] == "pause-me":
                    slow_sample_entered.set()
                    await release_slow_sample.wait()
                    yield {"type": "result", "text": "never", "blocks": [{"type": "text", "text": "never"}], "stop": "stop", "usage": {"input": 10, "output": 5}}
                    return
                if last["role"] == "user" and last["content"] == "coalesce-round":
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "p_fast", "name": "par_op", "arguments": '{"fast":true}'},
                            {"id": "p_slow", "name": "par_op", "arguments": '{"fast":false}'},
                        ],
                        "usage": {"input": 20, "output": 10},
                    }
                    return
                yield {
                    "type": "result",
                    "text": f"handled:{len(msgs)}",
                    "blocks": [{"type": "text", "text": f"handled:{len(msgs)}"}],
                    "stop": "stop",
                    "usage": {"input": 20, "output": 5},
                }

        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[main_prof, worker_prof, observer_prof],
            providers=[DEFAULT_PROVIDER],
            registered_tools=[par_tool],
            protocol=EventProto(),
            on_interaction=lambda _rec: ask_entered.set(),
        )
        try:
            sess = await srv.create_session(session_id="ev-s1", profile_id="main")
            main_h = sess.conversations.foreground()

            # 1. Closed target conversation MUST reject post_event with 409 target-closed and write zero inbox records!
            closed_child = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="c_closed")
            await closed_child.terminate()
            seq_before_closed = sess._journal.seq
            with pytest.raises(ServiceError) as exc_closed:
                await closed_child.post_to_inbox(source="watcher", content="ping")
            assert exc_closed.value.code == "target-closed" and exc_closed.value.status == 409
            assert sess._journal.seq == seq_before_closed

            # 1b. P0-4: artifact_refs format validation (400) & same-session reachability (404) + read_artifact handoff!
            for bad_refs in (["not-hex"], ["A" * 64], ["p2." + ("a" * 64)]):
                with pytest.raises(ServiceError) as exc_fmt:
                    await main_h.post_to_inbox(source="watcher", content="bad ref", artifact_refs=bad_refs)
                assert exc_fmt.value.code == "invalid-input" and exc_fmt.value.status == 400

            seq_before_404 = sess._journal.seq
            with pytest.raises(ServiceError) as exc_404:
                await main_h.post_to_inbox(source="watcher", content="missing ref", artifact_refs=["f" * 64])
            assert exc_404.value.code == "artifact-not-found" and exc_404.value.status == 404
            assert sess._journal.seq == seq_before_404

            await main_h.submit("make-artifact")
            await sess.when_idle(timeout_s=5.0)
            blob_fact = [f for f in sess.tool_facts("main") if f["name"] == "par_op"][0]
            real_artifact_ref = blob_fact["artifactRef"]
            assert len(real_artifact_ref) == 64

            reader_child = await sess.conversations.create(profile_id="worker", parent_id="main", conversation_id="c_reader")
            r_handoff = await reader_child.post_to_inbox(
                source="watcher",
                content="inspect handed-off artifact",
                artifact_refs=[real_artifact_ref],
                wake="always",
            )
            assert r_handoff["status"] == "woken" and r_handoff["delivery"] == "woke_idle_turn"
            assert "source" not in r_handoff and "coalesceKey" not in r_handoff
            await sess.when_idle(timeout_s=5.0)
            ra_fact = [f for f in sess.tool_facts("c_reader") if f["name"] == "read_artifact"][0]
            assert ra_fact["status"] == "succeeded"
            assert "LARGE_ARTIFACT_PAYLOAD_" in sess.tool_value(ra_fact["callRef"])["text"]

            # 2. High-frequency ticks coalesce by coalesce_key WITHOUT cancelling pending ask_user!
            await main_h.submit("ask-first")
            await asyncio.wait_for(ask_entered.wait(), timeout=2.0)
            pending_before = sess.interactions.list_pending("main")
            assert len(pending_before) == 1
            inter_id = pending_before[0]["interactionId"]

            e1 = await main_h.post_to_inbox(
                source="schedule",
                content="tick-1",
                data={"seq": 1},
                coalesce_key="loop:check",
                request_id="ev-req-1",
                wake="always",
            )
            assert e1["status"] == "queued" and e1["delivery"] == "queued_active_turn"
            assert "source" not in e1 and "coalesceKey" not in e1
            # Idempotent replay vs conflict on request_id
            e1_replay = await main_h.post_to_inbox(
                source="schedule",
                content="tick-1",
                data={"seq": 1},
                coalesce_key="loop:check",
                request_id="ev-req-1",
                wake="always",
            )
            assert e1_replay["replayed"] is True and e1_replay["messageId"] == e1["messageId"]
            with pytest.raises(ServiceError) as exc_conf:
                await main_h.post_to_inbox(
                    source="schedule",
                    content="different-payload",
                    coalesce_key="loop:check",
                    request_id="ev-req-1",
                    wake="always",
                )
            assert exc_conf.value.code == "request-id-conflict" and exc_conf.value.status == 409

            e2 = await main_h.post_to_inbox(
                source="schedule",
                content="tick-2",
                data={"seq": 2},
                artifact_refs=[real_artifact_ref],
                coalesce_key="loop:check",
                wake="never",  # P0-5: monotonic wake MUST preserve earlier "always"!
            )
            e3 = await main_h.post_to_inbox(
                source="schedule",
                content="tick-3",
                data={"seq": 3},
                coalesce_key="loop:check",
                wake="if_active",
            )
            assert e1["coalesced"] is False and e1["coalesceCount"] == 1 and e1["woke"] is False
            assert e2["coalesced"] is True and e2["coalesceCount"] == 2 and e2["woke"] is False
            assert e3["coalesced"] is True and e3["coalesceCount"] == 3 and e3["woke"] is False
            assert e1["messageId"] == e2["messageId"] == e3["messageId"]
            assert sess._journal.records[f"conv:main:inbox:{e1['messageId']}"]["wake"] == "always"
            # Union of artifactRefs preserved across subsequent coalesced tick without artifactRefs!
            assert sess._journal.records[f"conv:main:inbox:{e1['messageId']}"]["artifactRefs"] == [real_artifact_ref]
            # Validate data must be dict <= 64 KiB
            with pytest.raises(ServiceError) as exc_non_dict:
                await main_h.post_to_inbox(source="schedule", content="bad", data=["not-a-dict"])  # type: ignore[arg-type]
            assert exc_non_dict.value.code == "invalid-input" and exc_non_dict.value.status == 400
            with pytest.raises(ServiceError) as exc_too_big:
                await main_h.post_to_inbox(source="schedule", content="bad", data={"blob": "X" * 70_000})
            assert exc_too_big.value.code == "invalid-input" and exc_too_big.value.status == 400
            # ask_user MUST remain pending!
            assert len(sess.interactions.list_pending("main")) == 1

            # Human answers ask_user -> next BoundaryCommit delivers 1 coalesced synthetic pair & ZERO fake user messages!
            await sess.interactions.resolve(inter_id, {"answer": "ship it"})
            await sess.when_idle(timeout_s=5.0)

            all_msgs = main_h.messages()
            user_msgs = [m for m in all_msgs if m["role"] == "user"]
            assert [m["content"] for m in user_msgs] == ["make-artifact", "ask-first"]  # ZERO fake role: 'user'!
            inbox_tools = [
                m for m in all_msgs
                if m["role"] == "event" and m.get("event") == "conversation_inbox_delivery"
            ]
            assert len(inbox_tools) == 1
            delivered_body = json.loads(inbox_tools[0]["content"])
            assert delivered_body["source"] == "schedule"
            assert delivered_body["content"] == "tick-3"
            assert delivered_body["data"] == {"seq": 3}
            assert delivered_body["coalesceCount"] == 3

            # 3. Idle wake modes: "if_active" and "never" do NOT wake Idle; "always" wakes Idle into a new Turn!
            turns_before_idle = len(main_h.turns())
            r_if_act = await main_h.post_to_inbox(source="fs-watch", content="file-a changed", wake="if_active")
            r_never = await main_h.post_to_inbox(source="fs-watch", content="file-b changed", wake="never")
            assert r_if_act["woke"] is False and r_if_act["delivery"] == "queued_idle" and r_if_act["status"] == "queued"
            assert r_never["woke"] is False and r_never["delivery"] == "queued_idle" and r_never["status"] == "queued"
            assert main_h.record()["lifecycle"] == "idle"
            assert len(main_h.turns()) == turns_before_idle

            r_always = await main_h.post_to_inbox(source="fs-watch", content="flush-now", wake="always")
            assert r_always["woke"] is True and r_always["status"] == "woken" and r_always["delivery"] == "woke_idle_turn"
            assert "turnId" in r_always
            await sess.when_idle(timeout_s=5.0)
            assert len(main_h.turns()) == turns_before_idle + 1
            inbox_tools_after = [
                m for m in main_h.messages()
                if m["role"] == "event" and m.get("event") == "conversation_inbox_delivery"
            ]
            assert len(inbox_tools_after) == 4  # 1 earlier + 3 newly drained!

            # 4. Paused protection: interrupt([]) -> Paused; post_event(wake="always") MUST NOT unpause Paused!
            await main_h.submit("pause-me")
            await asyncio.wait_for(slow_sample_entered.wait(), timeout=2.0)
            await main_h.directive("interrupt", [])
            await asyncio.sleep(0.05)
            assert main_h.record()["lifecycle"] == "paused"

            r_paused = await main_h.post_to_inbox(source="daemon", content="exit code 0", wake="always")
            assert r_paused["woke"] is False and r_paused["delivery"] == "queued_paused" and r_paused["status"] == "queued"
            assert main_h.record()["lifecycle"] == "paused"

            # Resume via steer -> drains both queued daemon event AND steer message!
            await main_h.directive("steer", [{"type": "message", "content": "continue after pause"}])
            await sess.when_idle(timeout_s=5.0)
            assert main_h.record()["lifecycle"] == "idle"
            latest_inbox = [
                json.loads(m["content"])
                for m in main_h.messages()
                if m["role"] == "event" and m.get("event") == "conversation_inbox_delivery"
            ][-1]
            assert latest_inbox["source"] == "daemon" and latest_inbox["content"] == "exit code 0"

            # 5. P0-5: post_event(wake="never") MUST NOT falsely wake conversation_observe(wait=True),
            # whereas post_event(wake="if_active") wakes it in 0ms and drains both!
            c_peer_active = await sess.conversations.create(profile_id="main", parent_id="main", conversation_id="c_peer_active")
            c_obs = await sess.conversations.create(profile_id="observer", parent_id="main", conversation_id="c_obs")
            slow_sample_entered.clear()
            release_slow_sample.clear()
            await c_peer_active.submit("pause-me")
            await asyncio.wait_for(slow_sample_entered.wait(), timeout=2.0)

            # Sampling-state post_event parity + merged_wake monotonicity when coalesced with wake="never"!
            r_samp_1 = await c_peer_active.post_to_inbox(
                source="samp-mon",
                content="during-sampling-1",
                coalesce_key="samp:k",
                wake="if_active",
            )
            assert (
                r_samp_1["woke"] is True
                and r_samp_1["status"] == "woken"
                and r_samp_1["delivery"] == "queued_active_turn"
            )
            r_samp_2 = await c_peer_active.post_to_inbox(
                source="samp-mon",
                content="during-sampling-2",
                coalesce_key="samp:k",
                wake="never",
            )
            assert (
                r_samp_2["coalesced"] is True
                and r_samp_2["woke"] is True
                and r_samp_2["status"] == "woken"
                and r_samp_2["delivery"] == "queued_active_turn"
            )

            await c_obs.submit("wait-on-peer")
            await asyncio.wait_for(obs_entered.wait(), timeout=2.0)
            await asyncio.sleep(0.05)

            r_obs_never = await c_obs.post_to_inbox(source="bg-probe", content="silent-note", wake="never")
            assert r_obs_never["woke"] is False and r_obs_never["delivery"] == "queued_active_turn"
            await asyncio.sleep(0.12)
            # c_obs MUST still be suspended in conversation_observe(wait=True)!
            assert c_obs.record()["lifecycle"] == "active"
            assert [f for f in sess.tool_facts("c_obs") if f["name"] == "conversation_observe"][0]["status"] == "running"

            # Now send wake="if_active" -> c_obs wakes immediately and drains both events!
            r_obs_wake = await c_obs.post_to_inbox(source="bg-probe", content="wake-note", wake="if_active")
            assert r_obs_wake["woke"] is True and r_obs_wake["status"] == "woken"
            release_slow_sample.set()
            await sess.when_idle(timeout_s=5.0)
            obs_inbox_msgs = [
                json.loads(m["content"])["content"]
                for m in c_obs.messages()
                if m["role"] == "event" and m.get("event") == "conversation_inbox_delivery"
            ]
            assert obs_inbox_msgs == ["silent-note", "wake-note"]

            # 6. Coalescing 0ms wake on wake="if_active"
            await main_h.submit("coalesce-round")
            await asyncio.wait_for(coalesce_tool_entered.wait(), timeout=2.0)
            await asyncio.sleep(0.02)
            t0 = time.monotonic()
            r_coal = await main_h.post_to_inbox(source="probe", content="urgent-signal", wake="if_active")
            assert r_coal["woke"] is True
            # Release slow tool right after boundary wake has been triggered
            await asyncio.sleep(0.03)
            release_coalesce_tool.set()
            await sess.when_idle(timeout_s=5.0)
            assert (time.monotonic() - t0) < 2.0

            await sess.close()
        finally:
            release_slow_sample.set()
            release_coalesce_tool.set()
            await srv.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 9. VolumeLock CLOEXEC subprocess fd isolation & server.close() drain
# ---------------------------------------------------------------------------


def test_volume_lock_cloexec_subprocess_isolation_and_server_close_drain(tmp_path: Path):
    async def run():
        spawned_procs: list[subprocess.Popen[bytes]] = []

        def spawn_bg_child(_args: dict[str, Any], _ctx: dict[str, Any]) -> dict[str, Any]:
            proc = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            spawned_procs.append(proc)
            return {"pid": proc.pid}

        child_tool = define_tool(
            name="spawn_daemon",
            description="Spawn long-lived OS subprocess",
            parameters={"type": "object"},
            execute=spawn_bg_child,
        )
        prof = define_profile(
            id="main",
            instructions="Subprocess lock isolation test",
            models={"default": "prov/fast"},
            tools=["spawn_daemon"],
        )

        class OnceToolProto:
            def __init__(self) -> None:
                self.called = False

            async def stream(self, _req: dict[str, Any]):
                if not self.called:
                    self.called = True
                    yield {
                        "type": "result",
                        "text": "",
                        "blocks": [],
                        "stop": "tools",
                        "toolCalls": [{"id": "sd_1", "name": "spawn_daemon", "arguments": "{}"}],
                        "usage": {"input": 10, "output": 5},
                    }
                    return
                yield {"type": "result", "text": "spawned", "blocks": [{"type": "text", "text": "spawned"}], "stop": "stop", "usage": {"input": 10, "output": 5}}

        try:
            srv1 = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[child_tool],
                protocol=OnceToolProto(),
            )
            sess1 = await srv1.create_session(session_id="lock-s1", profile_id="main")
            await sess1.submit("start background daemon")
            await sess1.when_idle(timeout_s=5.0)
            assert len(spawned_procs) == 1
            assert spawned_procs[0].poll() is None  # Child process is alive!

            # Drain all open sessions & release VolumeLock on srv1 while child process stays alive!
            await srv1.close()
            assert spawned_procs[0].poll() is None

            # Immediately reopen the SAME data_dir -> MUST succeed without 409 volume-already-open!
            srv2 = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=[DEFAULT_PROVIDER],
                registered_tools=[child_tool],
                protocol=OnceToolProto(),
            )
            try:
                reopened = await srv2.open_session("lock-s1")
                assert reopened.turns("main")[-1]["output"] == "spawned"
                await reopened.close()
            finally:
                await srv2.close()
        finally:
            for p in spawned_procs:
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=3.0)
                    except Exception:
                        p.kill()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 10. Round 2 P0-2 / P1-2(4) / P1-3(4): Anthropic thinking auto-omission + recovery, messages[0].role=='user', effort='max', strict origin
# ---------------------------------------------------------------------------


def test_anthropic_thinking_auto_omission_three_scenarios_and_effort_max(tmp_path: Path):
    async def run():
        from solaris_agent.llm.anthropic_messages import _wire_input as anth_wire
        from solaris_agent.llm.openai_responses import _wire_input as oa_wire

        # 0. Unit checks: effort="max" (32768) clamping + None/empty origin model signature stripping!
        w_max = anth_wire(
            {
                "model": "claude-opus-4-6",
                "maxOutputTokens": 64000,
                "reasoningEffort": "max",
                "messages": [{"role": "user", "content": "hi"}],
            },
            {"id": "opus", "maxOutputTokens": 64000},
            target_model_key="anth/opus",
        )
        assert w_max["thinking"] == {"type": "enabled", "budget_tokens": 32768}

        for bad_origin in (None, ""):
            w_strip = anth_wire(
                {
                    "model": "claude-opus-4-6",
                    "maxOutputTokens": 4096,
                    "reasoningEffort": "high",
                    "messages": [
                        {"role": "user", "content": "q1"},
                        {
                            "role": "assistant",
                            **({"model": bad_origin} if bad_origin is not None else {}),
                            "content": "a1",
                            "blocks": [{"type": "reasoning", "text": "t", "signature": "forged_sig"}],
                        },
                        {"role": "user", "content": "q2"},
                    ],
                },
                {"id": "opus", "maxOutputTokens": 4096},
                target_model_key="anth/opus",
            )
            assert all(b["type"] != "thinking" for b in w_strip["messages"][1]["content"])

            oa_strip = oa_wire(
                {
                    "model": "gpt-5",
                    "maxOutputTokens": 4096,
                    "messages": [
                        {"role": "user", "content": "q1"},
                        {
                            "role": "assistant",
                            **({"model": bad_origin} if bad_origin is not None else {}),
                            "content": "a1",
                            "blocks": [{"type": "reasoning", "text": "t", "encryptedContent": "forged_enc"}],
                        },
                    ],
                },
                target_model_key="oa/gpt-5",
            )
            assert [i for i in oa_strip["input"] if i["type"] == "reasoning"] == []

        # Live SSE Anthropic upstream strictly enforcing Anthropic's real Extended Thinking HTTP 400 invariant:
        # 1) messages[0].role MUST be "user";
        # 2) Whenever `thinking` is present in body, EVERY assistant message after the last real user message
        #    MUST begin with a `thinking` or `redacted_thinking` block!
        anth_bodies: list[dict[str, Any]] = []
        tool_entered = asyncio.Event()
        release_tool = asyncio.Event()

        async def handle_strict_anthropic(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            anth_bodies.append(body)

            assert body["messages"] and body["messages"][0]["role"] == "user"
            if "thinking" in body:
                last_real_u = -1
                for idx, m in enumerate(body["messages"]):
                    if m["role"] == "user" and any(b.get("type") != "tool_result" for b in m["content"]):
                        last_real_u = idx
                for m in body["messages"][last_real_u + 1 :]:
                    if m["role"] == "assistant":
                        if not m["content"] or m["content"][0].get("type") not in ("thinking", "redacted_thinking"):
                            return web.json_response(
                                {"error": {"type": "invalid_request_error", "message": "Expected thinking block"}},
                                status=400,
                            )

            resp = web.StreamResponse(status=200, headers={"content-type": "text/event-stream"})
            await resp.prepare(request)

            # Check if this is a compaction sideband call
            last_u_text = json.dumps(body["messages"][-1]["content"])
            if "<context_units>" in last_u_text:
                plan = json.dumps({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_7", "summary": "Compacted early history", "preservedRefs": None},
                        {"action": "keep", "startUnitId": "u_8", "endUnitId": "u_8", "summary": None, "preservedRefs": None},
                    ]
                })
                frames = [
                    _sse_frame({"type": "message_start", "message": {"id": "m_c", "usage": {"input_tokens": 40, "output_tokens": 1}}}, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": plan}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 20}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            elif "trigger-hot-switch-tool" in last_u_text and not any(
                b.get("type") == "tool_result" for b in body["messages"][-1]["content"]
            ):
                frames = [
                    _sse_frame({"type": "message_start", "message": {"id": "m_t1", "usage": {"input_tokens": 40, "output_tokens": 1}}}, event="message_start"),
                    _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "Opus step 1"}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig_opus_step1"}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    _sse_frame({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "tu_hs", "name": "gate_op", "input": {}}}, event="content_block_start"),
                    _sse_frame({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": "{}"}}, event="content_block_delta"),
                    _sse_frame({"type": "content_block_stop", "index": 1}, event="content_block_stop"),
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 15}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ]
            else:
                frames = [_sse_frame({"type": "message_start", "message": {"id": "m_ok", "usage": {"input_tokens": 40, "output_tokens": 1}}}, event="message_start")]
                if "thinking" in body:
                    frames.extend([
                        _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}, event="content_block_start"),
                        _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "Signed reasoning."}}, event="content_block_delta"),
                        _sse_frame({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": f"sig_{body['model']}"}}, event="content_block_delta"),
                        _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                        _sse_frame({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": "ok"}}, event="content_block_start"),
                        _sse_frame({"type": "content_block_stop", "index": 1}, event="content_block_stop"),
                    ])
                else:
                    frames.extend([
                        _sse_frame({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "ok-downgraded"}}, event="content_block_start"),
                        _sse_frame({"type": "content_block_stop", "index": 0}, event="content_block_stop"),
                    ])
                frames.extend([
                    _sse_frame({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 10}}, event="message_delta"),
                    _sse_frame({"type": "message_stop"}, event="message_stop"),
                ])

            for f in frames:
                await resp.write(f)
            await resp.write_eof()
            return resp

        app = web.Application()
        app.router.add_post("/v1/messages", handle_strict_anthropic)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]

        async def gate_exec(_a: dict[str, Any], _c: dict[str, Any]) -> dict[str, Any]:
            tool_entered.set()
            await release_tool.wait()
            return {"done": True}

        gate_tool = define_tool(name="gate_op", description="Gate tool", parameters={"type": "object"}, execute=gate_exec)
        prov = {
            "id": "anth",
            "type": "anthropic-messages",
            "baseUrl": f"http://127.0.0.1:{port}/v1",
            "auth": {"scheme": "x-api-key", "credentialRef": "k"},
            "models": [
                {"id": "opus", "wireModelId": "claude-opus-4-6", "contextTokens": 200000, "maxOutputTokens": 8192, "reasoningEfforts": ["high", "max"]},
                {"id": "sonnet", "wireModelId": "claude-sonnet-4-6", "contextTokens": 200000, "maxOutputTokens": 8192, "reasoningEfforts": ["high", "max"]},
            ],
        }
        prof = define_profile(
            id="main",
            instructions="Strict Anthropic thinking guard test.",
            models={"default": "anth/opus", "allowed": ["anth/opus", "anth/sonnet"], "defaultEffort": "high", "maxOutputTokens": 4096},
            tools=["gate_op"],
            context={"compaction": {}},
        )

        try:
            srv = create_agent_server(
                data_dir=tmp_path,
                profiles=[prof],
                providers=[prov],
                registered_tools=[gate_tool],
                resolve_credential=lambda _r: "secret",
            )
            try:
                # Scenario A (v0.17.0): post_event wake projects synthetic inbox delivery as a pure role='user'
                # message -> NO [Conversation context] shim needed AND Extended Thinking stays ENABLED!
                sess_a = await srv.create_session(session_id="s-post", profile_id="main")
                await sess_a.post_to_inbox(source="cron", content="wake from empty", wake="always")
                await sess_a.when_idle(timeout_s=5.0)
                assert sess_a.turns("main")[-1]["status"] == "completed"
                assert anth_bodies[-1]["messages"][0]["role"] == "user"
                assert '<runtime_event name="conversation_inbox_delivery">' in anth_bodies[-1]["messages"][0]["content"][0]["text"]
                assert anth_bodies[-1]["thinking"] == {"type": "enabled", "budget_tokens": 3072}

                await sess_a.submit("Now real human follow-up " + ("h" * 200))
                await sess_a.when_idle(timeout_s=5.0)
                assert "thinking" in anth_bodies[-1]
                assert anth_bodies[-1]["thinking"] == {"type": "enabled", "budget_tokens": 3072}

                # Second post_event wake AFTER a signed thinking turn -> STILL projects as user and keeps thinking ENABLED!
                await sess_a.post_to_inbox(source="cron", content="second tick", wake="always")
                await sess_a.when_idle(timeout_s=5.0)
                assert sess_a.turns("main")[-1]["status"] == "completed"
                assert anth_bodies[-1]["thinking"] == {"type": "enabled", "budget_tokens": 3072}

                # Scenario B (v0.17.0): Compaction + post_event wake -> compacted_context_anchor & inbox both project
                # as pure user context so Extended Thinking stays ENABLED without [Conversation context] shim!
                await sess_a.submit("Extra turn for compaction " + ("k" * 200))
                await sess_a.when_idle(timeout_s=5.0)
                cv = await sess_a.compact("main")
                assert cv is not None
                await sess_a.post_to_inbox(source="watcher", content="post-compact wake", wake="always")
                await sess_a.when_idle(timeout_s=5.0)
                assert sess_a.turns("main")[-1]["status"] == "completed"
                assert anth_bodies[-1]["messages"][0]["role"] == "user"
                assert anth_bodies[-1]["messages"][0]["content"][0]["text"] != "[Conversation context]"
                assert anth_bodies[-1]["thinking"] == {"type": "enabled", "budget_tokens": 3072}

                await sess_a.submit("Real user after compaction")
                await sess_a.when_idle(timeout_s=5.0)
                assert "thinking" in anth_bodies[-1]
                await sess_a.close()

                # Scenario C: Mid-turn cross-model switch (`anth/opus` -> `anth/sonnet`) + effort="high":
                # Step 1 on opus has `thinking`; config-only steer switches to sonnet mid-tool -> Step 2 strips opus signature
                # AND auto-omits `thinking` so no HTTP 400 occurs; next real user turn on sonnet restores `thinking`!
                sess_c = await srv.create_session(session_id="s-switch", profile_id="main")
                await sess_c.submit("trigger-hot-switch-tool")
                await asyncio.wait_for(tool_entered.wait(), timeout=2.0)
                await sess_c.directive("steer", [{"type": "model", "model": "anth/sonnet"}])
                release_tool.set()
                await sess_c.when_idle(timeout_s=5.0)
                assert sess_c.turns("main")[-1]["status"] == "completed"
                step2_body = anth_bodies[-1]
                assert step2_body["model"] == "claude-sonnet-4-6"
                assert "thinking" not in step2_body

                await sess_c.submit("Next real user turn on sonnet")
                await sess_c.when_idle(timeout_s=5.0)
                assert anth_bodies[-1]["model"] == "claude-sonnet-4-6"
                assert "thinking" in anth_bodies[-1]
                await sess_c.close()
            finally:
                release_tool.set()
                await srv.close()
        finally:
            await runner.cleanup()

    asyncio.run(run())
