"""Comprehensive verification suite for Solaris Agent v0.16.0 (Python):
Decoupled L2 streaming wire architecture (`sse` / `usage` / `wire`),
relay-tolerant SSE protocol decoding across `chat-completions` /
`openai-responses` / `anthropic-messages`, and closed 16-enum prose-free
`invalid-stream` diagnostics (`model-catalog@0.8.0` + `session-service@0.14.0`).
"""

import ast
import asyncio
import json
from pathlib import Path
import time
from typing import Any

import pytest

from solaris_agent import (
    DefaultProtocol,
    ModelError,
    SESSION_SCHEMA_VERSION,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.llm import (
    INVALID_STREAM_REASONS,
    AnthropicMessages,
    ChatCompletions,
    OpenAIResponses,
    invalid_stream_error,
    public_diagnostics,
    run_model_attempt,
)
from solaris_agent.llm.anthropic_messages import AnthropicStreamDecoder
from solaris_agent.llm.chat_completions import (
    ChatStreamDecoder,
    _TOKEN_CLASSES,
    _UNBOUND,
    _from_error_object,
    _response_error,
    _stream_error,
    _unique_wire_entry,
    _wire_input,
)
from solaris_agent.llm.estimate import estimate_input_tokens
from solaris_agent.llm.openai_responses import ResponsesStreamDecoder
from solaris_agent.llm.sse import (
    FRAME_LIMIT,
    SseEvent,
    SseFrameTooLargeError,
    SseInvalidUtf8Error,
    SseParser,
    SseStreamTooLargeError,
)
from solaris_agent.llm.usage import (
    MAX_SAFE_INT,
    AnthropicUsageAccumulator,
    UsageTally,
    normalize_chat_usage,
    normalize_responses_usage,
    optional_safe_count,
)
from solaris_agent.llm.wire import (
    DecoderIncompleteStream,
    DecoderStreamError,
    _non_sse_error,
    extract_error_object,
    has_sse_error_frame,
    merge_tool_identity,
    parse_json_object_frame,
    run_sse_stream,
    safe_non_negative_int,
)
from solaris_agent.storage.journal_index import INDEX_VERSION

EXPECTED_16_REASONS: frozenset[str] = frozenset({
    "malformed-json",
    "non-object-frame",
    "invalid-choices",
    "invalid-delta",
    "invalid-tool-call",
    "conflicting-tool-identity",
    "incomplete-tool-call",
    "duplicate-tool-id",
    "tool-call-limit",
    "disallowed-tool-call",
    "legacy-function-call",
    "invalid-content-block",
    "unexpected-post-terminal-output",
    "empty-tool-stop",
    "invalid-result-shape",
    "missing-response-body",
})


def _sse_ev(data: Any, event: str | None = None) -> SseEvent:
    raw = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return SseEvent(event=event, data=raw)


def _drive_decoder(decoder: Any, events: list[SseEvent]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    emitted: list[dict[str, Any]] = []
    for ev in events:
        emitted.extend(decoder.push(ev))
    result = decoder.finish()
    return emitted, result


async def _start_raw_http_server(
    handler_fn: Any,
) -> tuple[asyncio.AbstractServer, str]:
    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            clen = 0
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    clen = int(line.split(b":", 1)[1].strip())
            body = await reader.readexactly(clen) if clen else b""
            await handler_fn(head, body, reader, writer)
        except (asyncio.CancelledError, BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    server = await asyncio.start_server(_handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, f"http://127.0.0.1:{port}/v1"


def _make_provider(proto_kind: str, base_url: str) -> dict[str, Any]:
    return {
        "id": "prov",
        "type": proto_kind,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m", "contextTokens": 32_000, "maxOutputTokens": 1024}],
    }


def _make_request(
    proto_kind: str,
    base_url: str,
    *,
    tool_choice: str | None = None,
    tools: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "model": "m",
        "messages": [{"role": "user", "content": "hi"}],
        "maxOutputTokens": 256,
    }
    if tools is not None:
        payload["tools"] = tools
    if tool_choice is not None:
        payload["toolChoice"] = tool_choice
    return {
        "provider": _make_provider(proto_kind, base_url),
        "secret": "sk-test",
        "payload": payload,
    }


# ============================================================================
# 1. Version, Decoupled Architecture Purity, Compat Exports & 16-Enum Contract
# ============================================================================


def test_v0_16_0_version_decoupled_topology_and_sse_purity() -> None:
    assert __version__ == "2.0.1"
    assert SESSION_SCHEMA_VERSION == 8
    assert INDEX_VERSION == 10

    py_root = Path(__file__).resolve().parent.parent
    pyproject = (py_root / "pyproject.toml").read_text(encoding="utf-8")
    assert 'version = "2.0.1"' in pyproject
    assert "dependencies = []" in pyproject

    llm_dir = py_root / "src" / "solaris_agent" / "llm"

    # 1) sse.py MUST be 100% pure: ONLY stdlib codecs/dataclasses (zero internal/json/time/http imports)
    sse_tree = ast.parse((llm_dir / "sse.py").read_text(encoding="utf-8"))
    sse_imports: set[str] = set()
    for node in ast.walk(sse_tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                sse_imports.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"sse.py must have zero relative imports: {ast.dump(node)}"
            if node.module:
                sse_imports.add(node.module)
    assert sse_imports <= {"codecs", "dataclasses", "typing"}, f"unexpected sse.py imports: {sse_imports}"

    # 2) openai_responses.py, anthropic_messages.py, default_protocol.py have ZERO imports from chat_completions
    for mod_file in ("openai_responses.py", "anthropic_messages.py", "wire.py", "usage.py", "sse.py"):
        src = (llm_dir / mod_file).read_text(encoding="utf-8")
        tree = ast.parse(src, filename=mod_file)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and "chat_completions" in node.module:
                raise AssertionError(f"{mod_file} must not import chat_completions")
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert "chat_completions" not in alias.name

    # 3) Compat re-exports on chat_completions.py remain callable/intact
    assert callable(_from_error_object)
    assert callable(_response_error)
    assert callable(_stream_error)
    assert callable(_unique_wire_entry)
    assert callable(_wire_input)
    assert callable(estimate_input_tokens)
    assert _UNBOUND is not None
    assert any("model_context_window_exceeded" in toks for toks, code, _ in _TOKEN_CLASSES if code == "context-overflow")


def test_v0_16_0_invalid_stream_16_enum_and_disjoint_public_diagnostics() -> None:
    assert INVALID_STREAM_REASONS == EXPECTED_16_REASONS
    assert len(INVALID_STREAM_REASONS) == 16

    for reason in EXPECTED_16_REASONS:
        err = invalid_stream_error(reason)
        assert isinstance(err, ModelError)
        assert err.code == "invalid-stream"
        assert str(err) == "invalid-stream"
        assert err.retryable is False
        assert err.retry_after_ms == 0
        assert err.details == {"reason": reason}
        assert public_diagnostics("invalid-stream", {"reason": reason, "secret": "sk-LEAK"}) == {
            "reason": reason
        }

    with pytest.raises(ValueError):
        invalid_stream_error("not-a-real-reason")

    # Disjointness: 2xx status branch strips `reason`; invalid/prose reason stripped to None
    assert public_diagnostics("invalid-stream", {"status": 200, "reason": "invalid-delta"}) == {"status": 200}
    assert public_diagnostics(
        "invalid-stream", {"status": 201, "code": "rate_limit", "reason": "invalid-delta"}
    ) == {"status": 201, "code": "rate_limit"}
    assert public_diagnostics("invalid-stream", {"reason": "prose leaked sk-123"}) is None
    assert public_diagnostics("invalid-stream", {"status": 500, "reason": "malformed-json"}) == {
        "reason": "malformed-json"
    }
    assert public_diagnostics("invalid-stream", {"status": True, "reason": "malformed-json"}) == {
        "reason": "malformed-json"
    }


# ============================================================================
# 2. Pure SseParser: BOM, Strict UTF-8, Line Endings, Byte Frame Limits & EOF
# ============================================================================


def test_sse_parser_split_bom_and_midstream_ufeff() -> None:
    # Split 1+1+1 byte BOM at byte 0 is stripped
    p = SseParser(stream_limit=1024)
    assert p.push(b"\xef") == []
    assert p.push(b"\xbb") == []
    assert p.push(b"\xbf") == []
    evs = p.push(b"data: hello\n\n")
    assert evs == [SseEvent(event=None, data="hello")]
    assert p.finish().trailing_event is None

    # Double BOM: only first 3 bytes stripped; second U+FEFF stays in data
    p2 = SseParser(stream_limit=1024)
    evs2 = p2.push(b"\xef\xbb\xbfdata: \xef\xbb\xbfworld\n\n")
    assert evs2 == [SseEvent(event=None, data="\ufeffworld")]

    # Non-BOM EF BC 81 ('！') split across chunks is NOT stripped
    p3 = SseParser(stream_limit=1024)
    assert p3.push(b"\xef") == []
    assert p3.push(b"\xbc\x81:ignored\ndata: ok\n\n") == [SseEvent(event=None, data="ok")]

    # Non-BOM EF BB 80 (U+FEC0) split across chunks is preserved
    p4 = SseParser(stream_limit=1024)
    assert p4.push(b"\xef\xbb") == []
    assert p4.push(b"\x80\ndata: ok\n\n") == [SseEvent(event=None, data="ok")]

    # EOF after lone 0xEF or 0xEF 0xBB -> SseInvalidUtf8Error
    for bad_prefix in (b"\xef", b"\xef\xbb"):
        pb = SseParser(stream_limit=1024)
        assert pb.push(bad_prefix) == []
        with pytest.raises(SseInvalidUtf8Error):
            pb.finish()


def test_sse_parser_line_endings_bare_data_and_spaces() -> None:
    # Mix of \r\n, \n, bare \r, \r\r, \r\n\n, cross-chunk \r + \n
    p = SseParser(stream_limit=4096)
    out: list[SseEvent] = []
    chunks = [
        b"event: custom \r",
        b"\ndata: line1\r",
        b"data\r",  # bare `data` line without colon -> ""
        b"data:  two-spaces\r\n",  # strips only 1 leading 0x20
        b"data:\ttab\r",
        b"\n\r",  # blank line via \r (split before trailing \n)
        b"\n",  # trailing \n of previous \r\n blank line -> must NOT emit duplicate
        b"event: orphan\n\n",  # event without data -> cleared, no emit
        b"id: 99\nretry: 1000\ndata: after-orphan\r\n\n",
    ]
    for c in chunks:
        out.extend(p.push(c))
    assert out == [
        SseEvent(event="custom ", data="line1\n\n two-spaces\n\ttab"),
        SseEvent(event=None, data="after-orphan"),
    ]
    fin = p.finish()
    assert fin.trailing_event is None and fin.truncated_tail is False


def test_sse_parser_utf8_errors_and_byte_limits() -> None:
    # Invalid UTF-8 byte immediately raises SseInvalidUtf8Error
    p1 = SseParser(stream_limit=1024)
    with pytest.raises(SseInvalidUtf8Error):
        p1.push(b"data: \xff\n\n")

    # Truncated multi-byte UTF-8 at EOF raises SseInvalidUtf8Error
    p2 = SseParser(stream_limit=1024)
    assert p2.push(b"data: \xe4\xb8") == []
    with pytest.raises(SseInvalidUtf8Error):
        p2.finish()

    # Stream limit exceeded -> SseStreamTooLargeError
    p3 = SseParser(stream_limit=10)
    with pytest.raises(SseStreamTooLargeError):
        p3.push(b"data: 1234567890")

    # UTF-8 byte-based frame_limit (3-byte CJK chars < frame_limit codepoints, > frame_limit UTF-8 bytes)
    p4 = SseParser(stream_limit=10_000, frame_limit=100)
    with pytest.raises(SseFrameTooLargeError):
        # 40 CJK chars = 120 UTF-8 bytes > 100 frame_limit (even though len(str) == 46 < 100)
        p4.push(("data: " + "中" * 40 + "\n\n").encode("utf-8"))

    # Repeated `data:\n` EOL bytes inside one open frame trigger frame_limit
    p5 = SseParser(stream_limit=10_000, frame_limit=60)
    with pytest.raises(SseFrameTooLargeError):
        p5.push(b"data:\n" * 15)  # 15 * 6 = 90 bytes > 60

    # Standalone keepalive comments outside open frame reset frame_bytes (total > frame_limit succeeds)
    p6 = SseParser(stream_limit=10_000, frame_limit=64)
    for _ in range(20):
        assert p6.push(b": keepalive-comment\n") == []
    assert p6.push(b"data: ok\n\n") == [SseEvent(event=None, data="ok")]

    # Single comment line exceeding frame_limit STILL raises SseFrameTooLargeError
    p7 = SseParser(stream_limit=10_000, frame_limit=32)
    with pytest.raises(SseFrameTooLargeError):
        p7.push(b":" + b"x" * 40 + b"\n")

    # Comments inside an open frame DO count toward frame_limit
    p8 = SseParser(stream_limit=10_000, frame_limit=64)
    p8.push(b"event: open\n")
    with pytest.raises(SseFrameTooLargeError):
        p8.push(b": 1234567890\n" * 6)

    assert FRAME_LIMIT == 1_048_576


def test_sse_parser_eof_flush_vs_truncated_tail() -> None:
    # Whole-line event terminated by \n (no blank line) flushes cleanly
    p1 = SseParser(stream_limit=1024)
    assert p1.push(b"event: done\ndata: ok\n") == []
    fin1 = p1.finish()
    assert fin1.truncated_tail is False
    assert fin1.trailing_event == SseEvent(event="done", data="ok")

    # Mid-line EOF without trailing newline -> truncated_tail=True
    p2 = SseParser(stream_limit=1024)
    assert p2.push(b"data: partial") == []
    fin2 = p2.finish()
    assert fin2.trailing_event is None and fin2.truncated_tail is True

    # Standalone trailing comment without newline when !has_data -> NOT truncated
    p3 = SseParser(stream_limit=1024)
    assert p3.push(b": keepalive-no-nl") == []
    fin3 = p3.finish()
    assert fin3.trailing_event is None and fin3.truncated_tail is False

    # Trailing comment without newline AFTER open data line -> truncated_tail=True
    p4 = SseParser(stream_limit=1024)
    assert p4.push(b"data: partial\n: tail") == []
    fin4 = p4.finish()
    assert fin4.trailing_event is None and fin4.truncated_tail is True


# ============================================================================
# 3. Tolerant Usage Normalization (usage.py)
# ============================================================================


def test_usage_optional_safe_count_and_three_protocol_normalizers() -> None:
    assert optional_safe_count(None) is None
    assert optional_safe_count(0) == 0
    assert optional_safe_count(0.0) == 0
    assert optional_safe_count(12.0) == 12
    assert optional_safe_count(MAX_SAFE_INT) == MAX_SAFE_INT
    assert optional_safe_count(float(MAX_SAFE_INT)) == MAX_SAFE_INT

    for bad in (True, False, -1, -0.5, 1.5, float("nan"), float("inf"), float("-inf"), MAX_SAFE_INT + 1, "10", {}, []):
        with pytest.raises(ModelError) as exc_info:
            optional_safe_count(bad)
        assert exc_info.value.code == "invalid-usage"
        assert exc_info.value.retryable is False

    # Chat usage: x_groq fallback, DeepSeek/Anthropic cache aliases, nullable subfields, non-dict *_details ignored
    assert normalize_chat_usage({}) is None
    assert normalize_chat_usage({"usage": None, "x_groq": {"usage": {"prompt_tokens": 11.0, "completion_tokens": 5}}}) == {
        "input": 11,
        "output": 5,
    }
    assert normalize_chat_usage({
        "usage": {
            "prompt_tokens": 100,
            "completion_tokens": None,
            "prompt_tokens_details": "not-a-dict",
            "completion_tokens_details": 42,
            "prompt_cache_hit_tokens": 40,
            "cache_creation_input_tokens": 15,
        }
    }) == {"input": 100, "cacheRead": 40, "cacheWrite": 15}
    assert normalize_chat_usage({
        "usage": {
            "prompt_tokens": 100,
            "prompt_tokens_details": {"cached_tokens": None, "cache_creation_tokens": 25},
            "cache_read_input_tokens": 60,
            "completion_tokens_details": {"reasoning_tokens": 30},
        }
    }) == {"input": 100, "cacheRead": 60, "cacheWrite": 25, "reasoning": 30}
    assert normalize_chat_usage({"usage": {"prompt_tokens": None, "completion_tokens": None}}) == {}
    with pytest.raises(ModelError) as exc_u:
        normalize_chat_usage({"usage": "bad"})
    assert exc_u.value.code == "invalid-usage"

    # Responses usage: preserves cacheWrite (both aliases) & nullable subfields
    assert normalize_responses_usage(None) is None
    assert normalize_responses_usage({
        "input_tokens": 50.0,
        "output_tokens": 20,
        "input_tokens_details": {"cached_tokens": 10, "cache_creation_tokens": 8},
        "output_tokens_details": {"reasoning_tokens": 6},
    }) == {"input": 50, "output": 20, "cacheRead": 10, "cacheWrite": 8, "reasoning": 6}
    assert normalize_responses_usage({
        "input_tokens": 50,
        "input_tokens_details": {"cache_write_tokens": 9},
        "output_tokens_details": "ignored",
    }) == {"input": 50, "cacheWrite": 9}
    assert normalize_responses_usage({"input_tokens": None, "output_tokens": None}) == {}

    # AnthropicUsageAccumulator: presence-monotonic (no max()), thinking_tokens, overflow check
    acc = AnthropicUsageAccumulator()
    assert acc.update({"input_tokens": 100, "cache_read_input_tokens": 200, "output_tokens": 5}) == {
        "input": 300,
        "cacheRead": 200,
        "output": 5,
    }
    # Later null input_tokens keeps 100; later output_tokens=0 replaces 5 (NOT max(5,0)); thinking_tokens -> reasoning
    assert acc.update({
        "input_tokens": None,
        "cache_creation_input_tokens": 50,
        "output_tokens": 0,
        "output_tokens_details": {"thinking_tokens": 18},
    }) == {"input": 350, "cacheRead": 200, "cacheWrite": 50, "output": 0, "reasoning": 18}
    # All-null update returns empty dict (no redundant emit) while preserving snapshot
    assert acc.update({"output_tokens": None}) == {}
    assert acc.snapshot() == {"input": 350, "cacheRead": 200, "cacheWrite": 50, "output": 0, "reasoning": 18}

    acc_ovf = AnthropicUsageAccumulator()
    acc_ovf.update({"input_tokens": MAX_SAFE_INT})
    with pytest.raises(ModelError) as exc_ovf:
        acc_ovf.update({"cache_read_input_tokens": 1})
    assert exc_ovf.value.code == "invalid-usage"

    # UsageTally cumulative folding
    tally = UsageTally()
    assert tally.fold({"input": 100}, confirming=False) == []
    assert tally.fold({"output": 25}, confirming=True) == ["output"]
    assert tally.usage == {"input": 100, "output": 25}
    assert tally.final_fields_list() == ["output"]


# ============================================================================
# 4. Shared wire.py: Error Envelopes, Dual Field Precedence, Non-SSE & Sub-chunk
# ============================================================================


def test_wire_error_envelopes_token_precedence_and_zero_gemini_special_cases() -> None:
    started = time.monotonic()

    # extract_error_object shapes (NO Gemini top-level array support!)
    assert extract_error_object([{"error": {"code": "rate_limit_exceeded"}}], False) is None
    assert extract_error_object([{"error": {"code": "rate_limit_exceeded"}}], True) is None
    assert extract_error_object({"errors": [{"code": "rate_limit_exceeded"}]}, False) == (
        {"code": "rate_limit_exceeded"},
        False,
    )
    assert extract_error_object({"error": [{"code": "overloaded"}]}, False) == (
        {"code": "overloaded"},
        False,
    )
    assert extract_error_object({"type": "error", "code": "rate_limit_exceeded"}, False) == (
        {"type": "error", "code": "rate_limit_exceeded"},
        True,
    )
    assert extract_error_object({"error": []}, False) is None
    assert extract_error_object({"errors": []}, False) is None
    assert extract_error_object({"code": "x"}, False) is None
    assert extract_error_object({"code": "x"}, True) == ({"code": "x"}, False)

    # Zero Google gRPC status tokens (non-numeric code stays in upstream.code, never mapped to transport/rate-limit)
    for grpc_tok in ("RESOURCE_EXHAUSTED", "UNAVAILABLE", "DEADLINE_EXCEEDED", "UNAUTHENTICATED", "PERMISSION_DENIED"):
        se = _stream_error({"code": grpc_tok}, started, 10)
        assert se.code == "model-error"
        assert se.retryable is False
        assert se.details == {"upstream": {"code": grpc_tok}}

    # Separated tokenClass vs upstream.type precedence + TOKEN_SHAPE (no '/')
    e1 = _stream_error({"code": 400}, started, 10)
    assert e1.code == "model-error" and e1.details is None

    e2 = _stream_error({"type": "api_error", "code": "other"}, started, 10)
    assert e2.code == "model-error" and e2.details == {"upstream": {"type": "api_error", "code": "other"}}

    e3 = _stream_error({"type": "bad/token"}, started, 10)
    assert e3.code == "model-error" and e3.details is None

    e4 = _stream_error({"error_type": "custom_err"}, started, 10)
    assert e4.code == "model-error" and e4.details == {"upstream": {"type": "custom_err"}}

    # Flat envelope skips outer "error", checks error_type -> non-numeric code (and keeps bounded unredacted message)
    e5 = _stream_error({"type": "error", "code": "custom_code", "message": "sk-LEAK"}, started, 10, is_flat_envelope=True)
    assert e5.code == "model-error" and e5.details == {"upstream": {"type": "custom_code", "message": "sk-LEAK"}}

    e6 = _stream_error({"type": "error", "code": "400"}, started, 10, is_flat_envelope=True)
    assert e6.code == "model-error" and e6.details is None

    e7 = _stream_error({"type": "error", "error_type": "quota_err", "code": "other"}, started, 10, is_flat_envelope=True)
    assert e7.code == "model-error" and e7.details == {"upstream": {"type": "quota_err", "code": "other"}}

    e8 = _stream_error({"type": "error", "error_type": "rate_limit_exceeded"}, started, 10, is_flat_envelope=True)
    assert e8.code == "rate-limit" and e8.retryable is True

    # Non-object truthy `raw["error"]` on SSE -> model-error zero details; falsy/null ignored
    for truthy_val in ("text", [], 42, True):
        hit = has_sse_error_frame({"error": truthy_val})
        assert hit is not None
        err = _stream_error(hit[0], started, 10, is_flat_envelope=hit[1])
        assert err.code == "model-error" and err.retryable is False and err.details is None
    for ignored_frame in (
        {"error": None},
        {"error": False},
        {"error": 0},
        {"error": 0.0},
        {"error": ""},
        {"errors": None},
        {"errors": []},
    ):
        assert has_sse_error_frame(ignored_frame) is None

    # 2xx non-SSE strictness: byte-0 '{', Cloudflare envelope, no Gemini array, no non-streaming fallback
    cf_err = _non_sse_error(
        200,
        b'{"errors":[{"code":"rate_limit_exceeded","message":"sk-LEAK"}]}',
        False,
        started,
        64,
    )
    assert cf_err.code == "rate-limit" and cf_err.retryable is True
    assert cf_err.details == {"upstream": {"code": "rate_limit_exceeded", "message": "sk-LEAK"}}

    for bad_body in (
        b' {"error":{"code":"rate_limit_exceeded"}}',  # leading whitespace
        b'[{"error":{"code":"rate_limit_exceeded"}}]',  # Gemini array
        b'{"choices":[{"message":{"content":"hi"}}]}',  # normal non-streaming JSON
        b'{"error":[]}',
        b'{"errors":[]}',
    ):
        ns = _non_sse_error(200, bad_body, False, started, len(bad_body))
        assert ns.code == "invalid-stream" and ns.retryable is False and ns.details == {"status": 200}

    # parse_json_object_frame rejects NaN/Infinity & non-objects
    for bad_json in ("{bad", '{"a": NaN}', '{"a": Infinity}', '{"a": -Infinity}'):
        with pytest.raises(ModelError) as exc_j:
            parse_json_object_frame(bad_json)
        assert exc_j.value.code == "invalid-stream" and exc_j.value.details == {"reason": "malformed-json"}
    for non_obj in ("null", "[]", "42", '"hi"', "true"):
        with pytest.raises(ModelError) as exc_o:
            parse_json_object_frame(non_obj)
        assert exc_o.value.code == "invalid-stream" and exc_o.value.details == {"reason": "non-object-frame"}

    # safe_non_negative_int & merge_tool_identity
    assert safe_non_negative_int(0) == 0 and safe_non_negative_int(0.0) == 0 and safe_non_negative_int(2.0) == 2
    for bad_i in (None, True, False, -1, 1.5, float("inf"), "0", MAX_SAFE_INT + 1):
        assert safe_non_negative_int(bad_i) is None

    assert merge_tool_identity("", "call_1") == "call_1"
    assert merge_tool_identity("call_1", "call_1") == "call_1"
    assert merge_tool_identity("call_1", "") == "call_1"
    assert merge_tool_identity("call_1", None) == "call_1"
    with pytest.raises(ModelError) as exc_m:
        merge_tool_identity("call_1", "call_2")
    assert exc_m.value.details == {"reason": "conflicting-tool-identity"}


def test_wire_run_sse_stream_subchunk_usage_before_limit_and_deferred_result() -> None:
    async def run() -> None:
        # 1) Single huge TCP read: leading usage frame is emitted BEFORE trailing bytes hit stream_limit!
        usage_frame = (
            'data: {"choices":[],"usage":{"prompt_tokens":42,"completion_tokens":8}}\n\n'
        ).encode("utf-8")
        huge_chunk = usage_frame + (b": " + b"x" * 16_000 + b"\n")

        async def _chunks():
            yield huge_chunk

        dec = ChatStreamDecoder(semantic_limit=1_048_576)
        emitted: list[dict[str, Any]] = []
        with pytest.raises(ModelError) as exc_lim:
            async for ev in run_sse_stream(_chunks(), dec, stream_limit=10_000, started=time.monotonic()):
                emitted.append(ev)
        assert exc_lim.value.code == "model-stream-too-large"
        assert any(e["type"] == "usage" and e["usage"] == {"input": 42, "output": 8} for e in emitted)

        # 2) Deferred result: [DONE] followed by truncated mid-line tail fails incomplete-stream with ZERO leaked result
        async def _tail_chunks():
            yield (
                b'data: {"choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":"stop"}]}\n\n'
                b"data: [DONE]\n\n"
                b"data: truncated-no-newline"
            )

        dec2 = ChatStreamDecoder(semantic_limit=1_048_576)
        emitted2: list[dict[str, Any]] = []
        with pytest.raises(ModelError) as exc_inc:
            async for ev in run_sse_stream(_tail_chunks(), dec2, stream_limit=10_000, started=time.monotonic()):
                emitted2.append(ev)
        assert exc_inc.value.code == "incomplete-stream" and exc_inc.value.retryable is True
        assert all(e["type"] != "result" for e in emitted2)

    asyncio.run(run())


# ============================================================================
# 5. Pure Decoder Tests: ChatStreamDecoder
# ============================================================================


def test_chat_decoder_relay_quirks_and_deterministic_slots() -> None:
    dec = ChatStreamDecoder(semantic_limit=1_048_576)
    events = [
        _sse_ev(""),  # blank keepalive skipped
        _sse_ev("   "),  # whitespace keepalive skipped
        # Null optional fields, reasoning-before-text, content array parts, choice.message fallback,
        # non-zero choice index ignored, float index 0.0
        _sse_ev({
            "choices": [
                {"index": 1, "delta": {"content": "ignored-choice-1"}},
                {
                    "index": 0.0,
                    "delta": None,
                    "message": {
                        "reasoning_content": "step1 ",
                        "reasoning": {"structured_ignored": True},  # ignored because reasoning_content non-empty!
                        "content": [
                            {"type": "thinking", "thinking": [{"text": "step2"}]},
                            {"type": "reasoning", "thinking": None, "text": " step3"},
                            {"type": "text", "text": "Hello "},
                            {"type": "unknown_part", "foo": "bar"},
                        ],
                        "tool_calls": None,
                        "function_call": None,
                    },
                    "finish_reason": "",
                },
            ]
        }),
        # delta.reasoning fallback when reasoning_content is ""
        _sse_ev({
            "choices": [{
                "index": None,  # defaults to 0
                "delta": {"reasoning_content": "", "reasoning": " step4", "content": "world"},
            }]
        }),
        # Repeated tool_calls id/name with null fields & type: "" & omitted index
        _sse_ev({
            "choices": [{
                "index": 0,
                "delta": {
                    "tool_calls": [
                        {"id": "call_a", "type": "", "function": {"name": "read", "arguments": '{"p":'}},
                        {"id": "call_a", "type": None, "function": {"name": "read", "arguments": '"x"}'}},
                        {"id": "call_b", "type": "function", "function": {"name": "list", "arguments": None}},
                        {"function": {"name": None, "arguments": ""}},  # reuses last_slot (call_b)
                    ]
                },
                "finish_reason": "tool_use",  # alias -> tools
            }]
        }),
        # Post-terminal empty delta + idempotent finish_reason + x_groq.usage + omitted choices
        _sse_ev({
            "choices": [{
                "index": 0,
                "delta": {"content": "", "tool_calls": [], "function_call": None},
                "finish_reason": "tool_calls",
            }],
            "usage": {"prompt_tokens": 50},
        }),
        _sse_ev({
            "choices": None,
            "x_groq": {"usage": {"completion_tokens": 12, "prompt_tokens": None}},
        }),
        # EOF without [DONE]!
    ]
    emitted, result = _drive_decoder(dec, events)
    assert result["text"] == "Hello world"
    assert result["blocks"] == [
        {"type": "reasoning", "text": "step1 step2 step3"},
        {"type": "text", "text": "Hello "},
        {"type": "reasoning", "text": " step4"},
        {"type": "text", "text": "world"},
    ]
    assert result["stop"] == "tools"
    assert result["toolCalls"] == [
        {"id": "call_a", "name": "read", "arguments": '{"p":"x"}'},
        {"id": "call_b", "name": "list", "arguments": "{}"},
    ]
    # Cumulative tally preserves input=50 from earlier frame + output=12 from x_groq confirming frame
    assert result["usage"] == {"input": 50, "output": 12}
    assert result["finalFields"] == ["output"]
    assert any(e["type"] == "delta" and e["kind"] == "reasoning" for e in emitted)


def test_chat_decoder_strictness_and_closed_reasons() -> None:
    def _expect_reason(events: list[SseEvent], expected_reason: str, *, tool_choice: str | None = None) -> None:
        dec = ChatStreamDecoder(semantic_limit=1_048_576, tool_choice=tool_choice)
        with pytest.raises(ModelError) as exc:
            _drive_decoder(dec, events)
        assert exc.value.code == "invalid-stream"
        assert exc.value.retryable is False
        assert exc.value.details == {"reason": expected_reason}

    # choices validated BEFORE usage (no leaked usage event!)
    dec_bad_c = ChatStreamDecoder(semantic_limit=1_048_576)
    leaked: list[dict[str, Any]] = []
    with pytest.raises(ModelError) as exc_c:
        for ev in dec_bad_c.push(_sse_ev({"choices": "bad", "usage": {"prompt_tokens": 99}})):
            leaked.append(ev)
    assert exc_c.value.details == {"reason": "invalid-choices"}
    assert leaked == []

    _expect_reason([_sse_ev("{bad")], "malformed-json")
    _expect_reason([_sse_ev("[]")], "non-object-frame")
    _expect_reason([_sse_ev({"choices": [None]})], "invalid-choices")
    _expect_reason([_sse_ev({"choices": [{"index": -1, "delta": {}}]})], "invalid-choices")
    _expect_reason([_sse_ev({"choices": [{"index": 0, "delta": "bad"}]})], "invalid-delta")
    _expect_reason([_sse_ev({"choices": [{"index": 0, "delta": {"content": 42}}]})], "invalid-delta")
    _expect_reason([_sse_ev({"choices": [{"index": 0, "delta": {"reasoning": 42}}]})], "invalid-delta")
    _expect_reason([_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": "bad"}}]})], "invalid-tool-call")
    _expect_reason([_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "type": "weird"}]}}]})], "invalid-tool-call")
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [
            {"index": 0, "id": "c1", "function": {"name": "f"}},
            {"index": 0, "id": "c2", "function": {"name": "f"}},
        ]}}]})],
        "conflicting-tool-identity",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [{"index": 0, "id": "c1"}]}, "finish_reason": "tool_calls"}]})],
        "incomplete-tool-call",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [
            {"index": 0, "id": "dup", "function": {"name": "a"}},
            {"index": 1, "id": "dup", "function": {"name": "b"}},
        ]}, "finish_reason": "tool_calls"}]})],
        "duplicate-tool-id",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [
            {"index": i, "id": f"c{i}", "function": {"name": "f"}} for i in range(65)
        ]}}]})],
        "tool-call-limit",
    )
    # toolChoice == "none" rejects even on finish_reason == "length"
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"tool_calls": [
            {"index": 0, "id": "c1", "function": {"name": "f"}}
        ]}, "finish_reason": "length"}]})],
        "disallowed-tool-call",
        tool_choice="none",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"function_call": "bad"}}]})],
        "legacy-function-call",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {"function_call": {"name": "old"}}, "finish_reason": "stop"}]})],
        "legacy-function-call",
    )
    _expect_reason(
        [
            _sse_ev({"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]}),
            _sse_ev({"choices": [{"index": 0, "delta": {"content": "extra"}}]}),
        ],
        "unexpected-post-terminal-output",
    )
    _expect_reason(
        [
            _sse_ev({"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]}),
            _sse_ev("[DONE]"),
            _sse_ev("[DONE]"),
        ],
        "unexpected-post-terminal-output",
    )
    _expect_reason(
        [_sse_ev({"choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}]})],
        "empty-tool-stop",
    )

    # refusal -> model-error {upstream: {type: "refusal"}}; content_filter -> unsupported-finish-reason
    with pytest.raises(ModelError) as exc_ref:
        _drive_decoder(
            ChatStreamDecoder(semantic_limit=1_048_576),
            [_sse_ev({"choices": [{"index": 0, "delta": {}, "finish_reason": "refusal"}]})],
        )
    assert exc_ref.value.code == "model-error" and exc_ref.value.details == {"upstream": {"type": "refusal"}}

    with pytest.raises(ModelError) as exc_cf:
        _drive_decoder(
            ChatStreamDecoder(semantic_limit=1_048_576),
            [_sse_ev({"choices": [{"index": 0, "delta": {}, "finish_reason": "content_filter"}]})],
        )
    assert exc_cf.value.code == "unsupported-finish-reason"

    # [DONE] without finish_reason -> DecoderIncompleteStream
    with pytest.raises(DecoderIncompleteStream):
        _drive_decoder(
            ChatStreamDecoder(semantic_limit=1_048_576),
            [_sse_ev({"choices": [{"index": 0, "delta": {"content": "hi"}}]}), _sse_ev("[DONE]")],
        )


# ============================================================================
# 6. Pure Decoder Tests: ResponsesStreamDecoder
# ============================================================================


def test_responses_decoder_relay_quirks_dedup_summary_sep_and_ids() -> None:
    dec = ResponsesStreamDecoder(semantic_limit=1_048_576)
    events = [
        # Ignored null error & null item & null delta
        _sse_ev({"type": "response.output_item.added", "error": None, "item": None}),
        # Reasoning item with two summary parts separated via deferred "\n\n" + trailing empty part.added
        _sse_ev({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1"}}),
        _sse_ev({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": 0, "delta": "Part A"}),
        _sse_ev({"type": "response.reasoning_summary_part.added", "output_index": 0, "summary_index": 1}),
        _sse_ev({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": 1, "delta": None}),
        _sse_ev({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": 1, "delta": "Part B"}),
        # Trailing summary_part.added with no following text MUST NOT leave dangling "\n\n"
        _sse_ev({"type": "response.reasoning_summary_part.added", "output_index": 0, "summary_index": 2}),
        # Two-level text dedup: content_index 0 streamed via delta, content_index 1 via output_text.done
        _sse_ev({"type": "response.output_text.delta", "output_index": 1, "content_index": 0, "delta": "Hello "}),
        _sse_ev({"type": "response.output_text.done", "output_index": 1, "content_index": 0, "text": "Hello "}),  # deduped!
        _sse_ev({"type": "response.output_text.done", "output_index": 1, "content_index": 1, "text": "world"}),
        _sse_ev({"type": "response.content_part.done", "output_index": 1, "content_index": 1, "part": {"type": "output_text", "text": "world"}}),  # deduped!
        # Function call with independent item_id ("fc_1") and call_id ("call_1"), initial arguments preserved across empty delta ""
        _sse_ev({
            "type": "response.output_item.added",
            "output_index": 2,
            "item": {"type": "function_call", "id": "fc_1", "name": "lookup", "arguments": '{"k":1}'},
        }),
        _sse_ev({"type": "response.function_call_arguments.delta", "output_index": 2, "item_id": "fc_1", "delta": ""}),
        _sse_ev({
            "type": "response.output_item.done",
            "output_index": 2,
            "item": {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup"},
        }),
        # Second function call via function_call_arguments.done fallback
        _sse_ev({
            "type": "response.output_item.added",
            "output_index": 3,
            "item": {"type": "function_call", "id": "fc_2", "call_id": "call_2", "name": "ping"},
        }),
        _sse_ev({
            "type": "response.function_call_arguments.done",
            "output_index": 3,
            "item_id": "fc_2",
            "arguments": '{"ok":true}',
        }),
        _sse_ev({
            "type": "response.completed",
            "response": {
                "status": "completed",
                "usage": {
                    "input_tokens": 100,
                    "output_tokens": 30,
                    "input_tokens_details": {"cached_tokens": 20, "cache_write_tokens": 10},
                    "output_tokens_details": {"reasoning_tokens": 15},
                },
            },
        }),
        _sse_ev("[DONE]"),
    ]
    emitted, result = _drive_decoder(dec, events)
    assert result["text"] == "Hello world"
    assert result["stop"] == "tools"
    assert result["toolCalls"] == [
        {"id": "call_1", "name": "lookup", "arguments": '{"k":1}'},
        {"id": "call_2", "name": "ping", "arguments": '{"ok":true}'},
    ]
    # Summary separator emitted in BOTH delta stream and final block with no dangling newline
    reasoning_deltas = "".join(e["text"] for e in emitted if e["type"] == "delta" and e["kind"] == "reasoning")
    assert reasoning_deltas == "Part A\n\nPart B"
    assert result["blocks"][0]["text"] == "Part A\n\nPart B"
    assert result["usage"] == {
        "input": 100,
        "output": 30,
        "cacheRead": 20,
        "cacheWrite": 10,
        "reasoning": 15,
    }


def test_responses_decoder_failures_incomplete_and_strictness() -> None:
    # response.completed with status == "failed" yields usage first, then raises DecoderStreamError
    dec_fail = ResponsesStreamDecoder(semantic_limit=1_048_576)
    seen_usage: list[dict[str, Any]] = []
    with pytest.raises(DecoderStreamError) as exc_f:
        for ev in dec_fail.push(_sse_ev({
            "type": "response.completed",
            "response": {
                "status": "failed",
                "usage": {"input_tokens": 25},
                "error": {"code": "rate_limit_exceeded"},
            },
        })):
            seen_usage.append(ev)
    assert len(seen_usage) == 1 and seen_usage[0]["usage"] == {"input": 25}
    assert exc_f.value.value == {"code": "rate_limit_exceeded"}

    # Sparse response.failed without error object -> upstream_fallback == "response_failed"
    dec_sp = ResponsesStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(DecoderStreamError) as exc_sp:
        list(dec_sp.push(_sse_ev({"type": "response.failed", "response": {}})))
    assert exc_sp.value.value is None and exc_sp.value.upstream_fallback == "response_failed"

    # response.incomplete with missing incomplete_details -> stop: "length"
    dec_inc = ResponsesStreamDecoder(semantic_limit=1_048_576)
    _, res_inc = _drive_decoder(dec_inc, [_sse_ev({"type": "response.incomplete", "response": {"status": "incomplete"}})])
    assert res_inc["stop"] == "length"

    # response.completed with response: null falls back to raw
    dec_null = ResponsesStreamDecoder(semantic_limit=1_048_576)
    _, res_null = _drive_decoder(dec_null, [_sse_ev({"type": "response.completed", "response": None})])
    assert res_null["stop"] == "stop"

    # response.incomplete with toolChoice="none" and function_call -> disallowed-tool-call
    dec_dis = ResponsesStreamDecoder(semantic_limit=1_048_576, tool_choice="none")
    with pytest.raises(ModelError) as exc_d:
        _drive_decoder(dec_dis, [
            _sse_ev({"type": "response.output_item.added", "output_index": 0, "item": {"type": "function_call", "call_id": "c1", "name": "f"}}),
            _sse_ev({"type": "response.incomplete", "response": {"status": "incomplete"}}),
        ])
    assert exc_d.value.details == {"reason": "disallowed-tool-call"}

    # Conflicting call_id on same output_index -> conflicting-tool-identity
    dec_conf = ResponsesStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(ModelError) as exc_cf:
        _drive_decoder(dec_conf, [
            _sse_ev({"type": "response.output_item.added", "output_index": 0, "item": {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f"}}),
            _sse_ev({"type": "response.output_item.done", "output_index": 0, "item": {"type": "function_call", "id": "fc_1", "call_id": "c2", "name": "f"}}),
        ])
    assert exc_cf.value.details == {"reason": "conflicting-tool-identity"}

    # Post-terminal JSON frame -> unexpected-post-terminal-output
    dec_post = ResponsesStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(ModelError) as exc_p:
        _drive_decoder(dec_post, [
            _sse_ev({"type": "response.completed", "response": {"status": "completed"}}),
            _sse_ev({"type": "response.output_text.delta", "delta": "late"}),
        ])
    assert exc_p.value.details == {"reason": "unexpected-post-terminal-output"}


# ============================================================================
# 7. Pure Decoder Tests: AnthropicStreamDecoder
# ============================================================================


def test_anthropic_decoder_relay_quirks_unknown_blocks_unclosed_flush_and_64_cap() -> None:
    dec = AnthropicStreamDecoder(semantic_limit=1_048_576)
    events: list[SseEvent] = [
        _sse_ev({"type": "message_start", "error": None, "message": {"usage": {"input_tokens": 40, "cache_read_input_tokens": 60}}}),
        _sse_ev({"type": "ping"}),
        # Empty text block (cleaned up!) + unknown content_block.type + unknown delta.type
        _sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        _sse_ev({"type": "content_block_stop", "index": 0}),
        _sse_ev({"type": "content_block_start", "index": 1, "content_block": {"type": "server_tool_use", "id": "srv_1", "name": "web_search"}}),
        _sse_ev({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": '{"q":"x"}'}}),
        _sse_ev({"type": "content_block_stop", "index": 1}),
        # Empty redacted_thinking.data MUST NOT emit invalid empty redactedData block
        _sse_ev({"type": "content_block_start", "index": 2, "content_block": {"type": "redacted_thinking", "data": ""}}),
        _sse_ev({"type": "content_block_stop", "index": 2}),
        # 65 non-tool text blocks (indices 3..67) proving 64 cap applies ONLY to tool_use!
    ]
    for i in range(3, 68):
        events.append(_sse_ev({"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}}))
        events.append(_sse_ev({"type": "content_block_stop", "index": i}))
    # Thinking block left UNCLOSED before message_stop (signature still preserved!)
    events.extend([
        _sse_ev({"type": "content_block_start", "index": 68, "content_block": {"type": "thinking", "thinking": "hmm"}}),
        _sse_ev({"type": "content_block_delta", "index": 68, "delta": {"type": "signature_delta", "signature": "sig_1"}}),
        _sse_ev({"type": "content_block_delta", "index": 68, "delta": {"type": "citations_delta", "citation": {}}}),
        # tool_use at index 70 (> 64!) with initial input preserved across empty partial_json: "" AND left UNCLOSED before message_stop!
        _sse_ev({"type": "content_block_start", "index": 70, "content_block": {"type": "tool_use", "id": "tu_1", "name": "calc", "input": {"x": 7}}}),
        _sse_ev({"type": "content_block_delta", "index": 70, "delta": {"type": "input_json_delta", "partial_json": ""}}),
        _sse_ev({
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 19, "output_tokens_details": {"thinking_tokens": 8}},
        }),
        _sse_ev({"type": "message_stop"}),
        _sse_ev({"type": "ping"}),  # ping after message_stop ignored!
        _sse_ev("[DONE]"),  # [DONE] after message_stop ignored!
    ])

    _, result = _drive_decoder(dec, events)
    assert result["stop"] == "tools"  # stop promoted to tools!
    assert result["toolCalls"] == [{"id": "tu_1", "name": "calc", "arguments": '{"x":7}'}]
    assert result["blocks"] == [{"type": "reasoning", "text": "hmm", "signature": "sig_1"}]
    assert result["usage"] == {"input": 100, "cacheRead": 60, "output": 19, "reasoning": 8}
    assert set(result["finalFields"]) == {"input", "cacheRead", "output", "reasoning"}


def test_anthropic_decoder_strictness_and_closed_reasons() -> None:
    def _expect_reason(events: list[SseEvent], expected_reason: str, *, tool_choice: str | None = None) -> None:
        dec = AnthropicStreamDecoder(semantic_limit=1_048_576, tool_choice=tool_choice)
        with pytest.raises(ModelError) as exc:
            _drive_decoder(dec, events)
        assert exc.value.code == "invalid-stream" and exc.value.details == {"reason": expected_reason}

    # Unstarted slot delta -> invalid-content-block
    _expect_reason(
        [_sse_ev({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "hi"}})],
        "invalid-content-block",
    )
    # Closed slot delta -> invalid-content-block
    _expect_reason(
        [
            _sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "a"}}),
            _sse_ev({"type": "content_block_stop", "index": 0}),
            _sse_ev({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "b"}}),
        ],
        "invalid-content-block",
    )
    # 65 tool_use blocks -> tool-call-limit
    _expect_reason(
        [
            _sse_ev({"type": "content_block_start", "index": i, "content_block": {"type": "tool_use", "id": f"t{i}", "name": "f"}})
            for i in range(65)
        ],
        "tool-call-limit",
    )
    # toolChoice == "none" rejects tool_use even on max_tokens (length)!
    _expect_reason(
        [
            _sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t1", "name": "f"}}),
            _sse_ev({"type": "message_delta", "delta": {"stop_reason": "max_tokens"}}),
            _sse_ev({"type": "message_stop"}),
        ],
        "disallowed-tool-call",
        tool_choice="none",
    )
    # Non-ping frame after message_stop -> unexpected-post-terminal-output
    _expect_reason(
        [
            _sse_ev({"type": "message_stop"}),
            _sse_ev({"type": "message_delta", "delta": {"stop_reason": "end_turn"}}),
        ],
        "unexpected-post-terminal-output",
    )

    # max_tokens (length) with toolChoice != "none" clears toolCalls
    _, res_len = _drive_decoder(
        AnthropicStreamDecoder(semantic_limit=1_048_576),
        [
            _sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t1", "name": "f"}}),
            _sse_ev({"type": "message_delta", "delta": {"stop_reason": "max_tokens"}}),
            _sse_ev({"type": "message_stop"}),
        ],
    )
    assert res_len["stop"] == "length" and "toolCalls" not in res_len

    # model_context_window_exceeded -> context-overflow; refusal -> model-error {upstream:{type:"refusal"}}
    with pytest.raises(ModelError) as exc_ov:
        _drive_decoder(
            AnthropicStreamDecoder(semantic_limit=1_048_576),
            [_sse_ev({"type": "message_delta", "delta": {"stop_reason": "model_context_window_exceeded"}})],
        )
    assert exc_ov.value.code == "context-overflow"

    with pytest.raises(ModelError) as exc_rf:
        _drive_decoder(
            AnthropicStreamDecoder(semantic_limit=1_048_576),
            [_sse_ev({"type": "message_delta", "delta": {"stop_reason": "refusal"}})],
        )
    assert exc_rf.value.code == "model-error" and exc_rf.value.details == {"upstream": {"type": "refusal"}}

    # Signature & redacted_thinking count against semantic_limit
    with pytest.raises(ModelError) as exc_sig:
        _drive_decoder(
            AnthropicStreamDecoder(semantic_limit=16),
            [_sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "redacted_thinking", "data": "x" * 32}})],
        )
    assert exc_sig.value.code == "model-output-too-large"


# ============================================================================
# 8. L2 attempt.py Reasons + Real Local HTTP/SSE & Session.turns() Persistence
# ============================================================================


def test_attempt_invalid_stream_reasons() -> None:
    async def run() -> None:
        prov = _make_provider("chat-completions", "http://127.0.0.1:1/v1")
        payload = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64}

        async def _expect(events: list[Any], expected_reason: str) -> None:
            class _Proto:
                async def stream(self, _req: dict[str, Any]):
                    for ev in events:
                        yield ev

            with pytest.raises(ModelError) as exc:
                await run_model_attempt(
                    protocol=_Proto(),
                    provider=prov,
                    model_entry=prov["models"][0],
                    payload=payload,
                    secret="k",
                )
            assert exc.value.code == "invalid-stream"
            assert exc.value.details == {"reason": expected_reason}

        await _expect(["not-a-dict"], "invalid-result-shape")
        await _expect([{"type": "delta", "kind": "bad", "text": "hi"}], "invalid-result-shape")
        await _expect([{"type": "result", "stop": "bogus", "text": ""}], "invalid-result-shape")
        await _expect([{"type": "result", "stop": "stop", "text": 123}], "invalid-result-shape")
        await _expect([{"type": "result", "stop": "tools", "text": "", "toolCalls": []}], "empty-tool-stop")
        await _expect([{"type": "result", "stop": "stop", "text": "ok", "blocks": "not-a-list"}], "invalid-content-block")
        await _expect(
            [{"type": "result", "stop": "stop", "text": "", "blocks": [{"type": "reasoning", "text": "", "redactedData": ""}]}],
            "invalid-content-block",
        )

    asyncio.run(run())


@pytest.mark.parametrize("proto_kind", ["chat-completions", "openai-responses", "anthropic-messages"])
def test_real_http_529_retry_after_and_cloudflare_200_envelope(proto_kind: str) -> None:
    async def run() -> None:
        responses = [
            (
                b"HTTP/1.1 529 Overloaded\r\n"
                b"Content-Type: application/json\r\n"
                b"Retry-After: 4\r\n"
                b"Connection: close\r\n\r\n"
                b'{"error":{"type":"overloaded_error","message":"sk-LEAK-529"}}'
            ),
            (
                b"HTTP/1.1 529 Overloaded\r\n"
                b"Content-Type: application/json\r\n"
                b"Retry-After: 4\r\n"
                b"Connection: close\r\n\r\n"
                b'{"error":{"code":"model_context_window_exceeded"}}'
            ),
            (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n\r\n"
                b'{"errors":[{"code":"rate_limit_exceeded","message":"sk-LEAK-CF"}]}'
            ),
            (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                b"Connection: close\r\n\r\n"
                b'{"choices":[{"message":{"content":"no fallback"}}]}'
            ),
        ]
        idx = 0

        async def _handler(_head, _body, _reader, writer):
            nonlocal idx
            writer.write(responses[idx])
            idx += 1
            await writer.drain()

        server, base_url = await _start_raw_http_server(_handler)
        proto = (
            ChatCompletions()
            if proto_kind == "chat-completions"
            else OpenAIResponses()
            if proto_kind == "openai-responses"
            else AnthropicMessages()
        )
        try:
            # 1) HTTP 529 + Retry-After: 4 -> transport (status: 529, retry_after_ms=4000, bounded upstream)
            with pytest.raises(ModelError) as e1:
                async for _ in proto.stream(_make_request(proto_kind, base_url)):
                    pass
            assert e1.value.code == "transport" and e1.value.retryable is True
            assert e1.value.retry_after_ms == 4000
            assert e1.value.details["transport"]["source"] == "http-response-5xx"
            assert e1.value.details["transport"]["status"] == 529
            assert e1.value.details["upstream"] == {"type": "overloaded_error", "message": "sk-LEAK-529"}

            # 2) HTTP 529 + context-overflow override strips retry_after_ms & transport, keeps bounded upstream
            with pytest.raises(ModelError) as e2:
                async for _ in proto.stream(_make_request(proto_kind, base_url)):
                    pass
            assert e2.value.code == "context-overflow" and e2.value.retryable is False
            assert e2.value.retry_after_ms == 0
            assert e2.value.details == {"upstream": {"code": "model_context_window_exceeded"}}

            # 3) HTTP 200 non-SSE Cloudflare envelope -> retryable rate-limit with bounded upstream
            with pytest.raises(ModelError) as e3:
                async for _ in proto.stream(_make_request(proto_kind, base_url)):
                    pass
            assert e3.value.code == "rate-limit" and e3.value.retryable is True
            assert e3.value.details == {"upstream": {"code": "rate_limit_exceeded", "message": "sk-LEAK-CF"}}

            # 4) HTTP 200 non-streaming JSON -> invalid-stream {status: 200} (no fallback!)
            with pytest.raises(ModelError) as e4:
                async for _ in proto.stream(_make_request(proto_kind, base_url)):
                    pass
            assert e4.value.code == "invalid-stream" and e4.value.retryable is False
            assert e4.value.details == {"status": 200}
        finally:
            await proto.close()
            server.close()
            await server.wait_closed()

    asyncio.run(run())


def test_real_http_end_to_end_relay_stream_and_turns_invalid_stream_reason_persistence(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        # Request 1: Tolerant Chat relay stream (split UTF-8 BOM, \r\r + \r\n\n, null fields,
        # repeated tool id/name, x_groq.usage, EOF without [DONE]) -> tool call
        # Request 2: Final answer after tool result
        # Request 3 (second turn): Malformed delta -> invalid-stream {reason: "invalid-delta"} persisted!
        step = 0

        async def _handler(_head, _body, _reader, writer):
            nonlocal step
            step += 1
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/event-stream; charset=utf-8\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()
            if step == 1:
                pieces = [
                    b"\xef",
                    b"\xbb\xbf",
                    b'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c1","type":null,"function":{"name":"echo","arguments":"{\\"v\\":"}}],"function_call":null}}]}\r\r',
                    b'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c1","type":"","function":{"name":"echo","arguments":"\\"ok\\"}"}}]}}]}\r\n\n',
                    b'data: {"choices":[{"index":0,"delta":{"tool_calls":null},"finish_reason":"tool_calls"}]}\n\n',
                    b'data: {"choices":[],"x_groq":{"usage":{"prompt_tokens":30,"completion_tokens":10}}}\n',
                ]
                for piece in pieces:
                    writer.write(piece)
                    await writer.drain()
            elif step == 2:
                writer.write(
                    b'data: {"choices":[{"index":0,"delta":{"content":"done!"},"finish_reason":"stop"}]}\n\n'
                )
                await writer.drain()
            else:
                writer.write(
                    b'data: {"choices":[{"index":0,"delta":"sk-SECRET-PROSE-BAD-DELTA"}]}\n\n'
                )
                await writer.drain()

        server, base_url = await _start_raw_http_server(_handler)
        proto = DefaultProtocol()
        echo_tool = define_tool(
            name="echo",
            description="Echo value",
            usage_prompt="Echo",
            parameters={"type": "object", "properties": {"v": {"type": "string"}}},
            execute=lambda args, _ctx: {"echoed": args.get("v")},
        )
        prof = define_profile(
            id="main",
            instructions="Test",
            models={"default": "prov/m"},
            tools=["echo"],
            limits={"modelRetry": {"maxAttempts": 2}},
        )
        data_dir = tmp_path / "vol"
        srv = create_agent_server(
            data_dir=data_dir,
            profiles=[prof],
            providers=[_make_provider("chat-completions", base_url)],
            registered_tools=[echo_tool],
            protocol=proto,
            resolve_credential=lambda _ref: "sk-key",
        )
        try:
            sess = await srv.create_session(session_id="s-v16", profile_id="main")
            watch = sess.watch()
            await watch.__anext__()  # consume initial snapshot
            try:
                # Turn 1 succeeds across relay quirks
                await sess.submit("run echo")
                await sess.when_idle(timeout_s=5.0)
                t1 = sess.turns()[-1]
                assert t1["status"] == "completed"
                assert t1["output"] == "done!"

                # Turn 2 hits invalid-delta -> non-retryable invalid-stream with persisted details.reason
                await sess.submit("trigger bad delta")
                await sess.when_idle(timeout_s=5.0)

                # Verify turns() read-time projection across Session, ConversationHandle, and SessionInspector
                t2 = sess.turns()[-1]
                assert t2["status"] == "failed"
                assert t2["retryable"] is False
                assert t2["details"] == {"reason": "invalid-delta"}
                assert t2["error"] == {
                    "code": "invalid-stream",
                    "message": "invalid-stream",
                    "details": {"reason": "invalid-delta"},
                }
                assert step == 3, "non-retryable invalid-stream must not retry despite maxAttempts=2"
                assert "sk-SECRET-PROSE-BAD-DELTA" not in repr(t2)
                assert sess.conversations.foreground().turns()[-1] == t2

                insp = await srv.inspect_session("s-v16")
                try:
                    assert insp.turns()[-1] == t2
                finally:
                    insp.close()

                # Verify WatchStream turn_failed event carries sanitized details.reason
                watch_events: list[dict[str, Any]] = []
                while watch._queue:
                    watch_events.append(await watch.__anext__())
                tf = next(e for e in watch_events if e.get("type") == "turn_failed")
                assert tf["details"] == {"reason": "invalid-delta"}
                assert tf["error"]["details"] == {"reason": "invalid-delta"}
                assert "sk-SECRET-PROSE-BAD-DELTA" not in repr(watch_events)

                # Verify journal.jsonl persisted details.reason and did NOT persist `retryable` or prose
                j_text = (data_dir / "sessions" / "s-v16" / "journal.jsonl").read_text(encoding="utf-8")
                assert '"reason":"invalid-delta"' in j_text
                assert "sk-SECRET-PROSE-BAD-DELTA" not in j_text
                assert '"retryable"' not in j_text
            finally:
                await watch.aclose()
                await sess.close()
        finally:
            await srv.close()
            await proto.close()
            server.close()
            await server.wait_closed()

    asyncio.run(run())


def test_real_http_responses_and_anthropic_relay_quirks_and_407() -> None:
    async def run() -> None:
        # 1) OpenAI Responses over real HTTP: BOM + null error + output_text.done fallback + status:failed + 407
        resp_step = 0

        async def _resp_handler(_head, _body, _reader, writer):
            nonlocal resp_step
            resp_step += 1
            if resp_step == 1:
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                    b"\xef\xbb\xbf"
                    b'data: {"type":"response.output_item.added","error":null,"item":null}\r\n\r\n'
                    b'data: {"type":"response.output_text.done","output_index":0,"content_index":0,"text":"fallback-ok"}\r'
                    b'\r'
                    b'data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":12,"output_tokens":4}}}\n\n'
                    b"data: [DONE]\n\n"
                )
            elif resp_step == 2:
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                    b'data: {"type":"response.completed","response":{"status":"failed","error":{"code":"overloaded_error"}}}\n\n'
                )
            else:
                writer.write(
                    b"HTTP/1.1 407 Proxy Auth Required\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n"
                    b'{"error":{"code":"context_length_exceeded"}}'
                )
            await writer.drain()

        r_srv, r_url = await _start_raw_http_server(_resp_handler)
        r_proto = OpenAIResponses()
        try:
            evs = [ev async for ev in r_proto.stream(_make_request("openai-responses", r_url))]
            assert evs[-1]["type"] == "result"
            assert evs[-1]["text"] == "fallback-ok"
            assert evs[-1]["usage"] == {"input": 12, "output": 4}

            with pytest.raises(ModelError) as exc_rf:
                async for _ in r_proto.stream(_make_request("openai-responses", r_url)):
                    pass
            assert exc_rf.value.code == "transport" and exc_rf.value.retryable is True
            assert exc_rf.value.details["transport"]["source"] == "sse-error-token"

            with pytest.raises(ModelError) as exc_407:
                async for _ in r_proto.stream(_make_request("openai-responses", r_url)):
                    pass
            assert exc_407.value.code == "invalid-request" and exc_407.value.details is None
        finally:
            await r_proto.close()
            r_srv.close()
            await r_srv.wait_closed()

        # 2) Anthropic Messages over real HTTP: BOM + unknown block + unclosed tool_use + empty partial_json + [DONE]
        async def _anth_handler(_head, _body, _reader, writer):
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                b"\xef\xbb\xbf"
                b'event: message_start\ndata: {"type":"message_start","error":null,"message":{"usage":{"input_tokens":20,"cache_read_input_tokens":80}}}\n\n'
                b'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","name":"search"}}\n\n'
                b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}\n\n'
                b'event: content_block_start\ndata: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tu_9","name":"run","input":{"a":1}}}\n\n'
                b'event: content_block_delta\ndata: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":""}}\n\n'
                b'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":7}}\n\n'
                b'event: message_stop\ndata: {"type":"message_stop"}\n\n'
                b"data: [DONE]\n\n"
            )
            await writer.drain()

        a_srv, a_url = await _start_raw_http_server(_anth_handler)
        a_proto = AnthropicMessages()
        try:
            evs = [ev async for ev in a_proto.stream(_make_request("anthropic-messages", a_url))]
            res = evs[-1]
            assert res["type"] == "result"
            assert res["stop"] == "tools"
            assert res["toolCalls"] == [{"id": "tu_9", "name": "run", "arguments": '{"a":1}'}]
            assert res["usage"] == {"input": 100, "cacheRead": 80, "output": 7}
        finally:
            await a_proto.close()
            a_srv.close()
            await a_srv.wait_closed()

    asyncio.run(run())


# ============================================================================
# 9. Review Round-1 Regressions (P1-1..P1-5 & P2-1..P2-5)
# ============================================================================


def test_review_r1_p1_and_p2_regressions() -> None:
    started = time.monotonic()

    # P1-1: _status_number ASCII-only + bounded digits (no ValueError on '\u00b2' or '9'*5000,
    # and no Arabic-Indic '\u0665\u0660\u0663' -> 503)
    for bad_code in ("\u00b2", "9" * 5000, "\u0665\u0660\u0663", "000", "99", "600"):
        err = _stream_error({"code": bad_code}, started, 10)
        assert err.code == "model-error"
        assert err.retryable is False
        assert err.details is None
    padded = _stream_error({"code": "00000000503"}, started, 10)
    assert padded.code == "transport" and padded.retryable is True
    assert padded.details["transport"]["source"] == "sse-embedded-status"
    assert padded.details["transport"]["status"] == 503
    flat_sup = _stream_error({"type": "error", "code": "\u00b2"}, started, 10, is_flat_envelope=True)
    assert flat_sup.code == "model-error" and flat_sup.details is None

    # P1-2: Responses response.completed.output duplicate function_call entries MUST fail duplicate-tool-id
    # (a) without prior output_item.added
    dec_dup_a = ResponsesStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(ModelError) as exc_dup_a:
        _drive_decoder(dec_dup_a, [
            _sse_ev({
                "type": "response.completed",
                "response": {
                    "status": "completed",
                    "output": [
                        {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f", "arguments": "{}"},
                        {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f", "arguments": "{}"},
                    ],
                },
            })
        ])
    assert exc_dup_a.value.code == "invalid-stream"
    assert exc_dup_a.value.details == {"reason": "duplicate-tool-id"}

    # (b) with prior output_item.added followed by two entries with same id/call_id in response.completed.output
    dec_dup_b = ResponsesStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(ModelError) as exc_dup_b:
        _drive_decoder(dec_dup_b, [
            _sse_ev({
                "type": "response.output_item.added",
                "output_index": 0,
                "item": {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f"},
            }),
            _sse_ev({
                "type": "response.completed",
                "response": {
                    "status": "completed",
                    "output": [
                        {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f", "arguments": "{}"},
                        {"type": "function_call", "id": "fc_1", "call_id": "c1", "name": "f", "arguments": "{}"},
                    ],
                },
            }),
        ])
    assert exc_dup_b.value.code == "invalid-stream"
    assert exc_dup_b.value.details == {"reason": "duplicate-tool-id"}

    # P1-3: Non-list item.content (int/bool) in output_item.done & response.completed MUST NOT raise TypeError
    dec_nlist = ResponsesStreamDecoder(semantic_limit=1_048_576)
    _, res_nlist = _drive_decoder(dec_nlist, [
        _sse_ev({"type": "response.output_item.done", "output_index": 0, "item": {"type": "message", "content": 123}}),
        _sse_ev({
            "type": "response.completed",
            "response": {"status": "completed", "output": [{"type": "message", "content": True}]},
        }),
    ])
    assert res_nlist["stop"] == "stop" and res_nlist["text"] == ""

    # P1-4: 1e999 / -1e999 float overflow & RecursionError -> malformed-json (and safe non-SSE fallback)
    for bad_f in ('{"x": 1e999}', '{"x": -1e999}'):
        with pytest.raises(ModelError) as exc_pf:
            parse_json_object_frame(bad_f)
        assert exc_pf.value.code == "invalid-stream" and exc_pf.value.details == {"reason": "malformed-json"}

    from unittest.mock import patch
    with patch("solaris_agent.llm.wire.json.loads", side_effect=RecursionError("depth")):
        with pytest.raises(ModelError) as exc_rec:
            parse_json_object_frame('{"a":1}')
        assert exc_rec.value.code == "invalid-stream" and exc_rec.value.details == {"reason": "malformed-json"}

    ns_inf = _non_sse_error(200, b'{"error":{"code":"rate_limit_exceeded"},"x":1e999}', False, started, 50)
    assert ns_inf.code == "invalid-stream" and ns_inf.details == {"status": 200}
    with patch("solaris_agent.llm.wire.json.JSONDecoder.raw_decode", side_effect=RecursionError("depth")):
        ns_rec = _non_sse_error(200, b'{"a":1}', False, started, 7)
        assert ns_rec.code == "invalid-stream" and ns_rec.details == {"status": 200}

    # Anthropic tool_use input carrying overflow float fails malformed-json on frame parse
    dec_anth_inf = AnthropicStreamDecoder(semantic_limit=1_048_576)
    with pytest.raises(ModelError) as exc_ai:
        list(dec_anth_inf.push(SseEvent(
            event="content_block_start",
            data='{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"f","input":{"v":1e999}}}',
        )))
    assert exc_ai.value.code == "invalid-stream" and exc_ai.value.details == {"reason": "malformed-json"}

    # P1-5: python/uv.lock editable package version synced to 0.19.0
    uv_lock = (Path(__file__).resolve().parent.parent / "uv.lock").read_text(encoding="utf-8")
    assert 'name = "solaris-agent"\nversion = "2.0.1"' in uv_lock

    # P2-1: Anthropic duplicate content_block_start (open or closed) -> invalid-content-block,
    # AND eager semantic limit enforcement on tool_use.input at content_block_start
    dec_dup_open = AnthropicStreamDecoder(semantic_limit=1_048_576)
    list(dec_dup_open.push(_sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "a"}})))
    with pytest.raises(ModelError) as exc_do:
        list(dec_dup_open.push(_sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "b"}})))
    assert exc_do.value.details == {"reason": "invalid-content-block"}

    dec_dup_closed = AnthropicStreamDecoder(semantic_limit=1_048_576)
    list(dec_dup_closed.push(_sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "a"}})))
    list(dec_dup_closed.push(_sse_ev({"type": "content_block_stop", "index": 0})))
    with pytest.raises(ModelError) as exc_dc:
        list(dec_dup_closed.push(_sse_ev({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t1", "name": "f"}})))
    assert exc_dc.value.details == {"reason": "invalid-content-block"}

    dec_eager = AnthropicStreamDecoder(semantic_limit=16)
    with pytest.raises(ModelError) as exc_eg:
        list(dec_eager.push(_sse_ev({
            "type": "content_block_start",
            "index": 0,
            "content_block": {"type": "tool_use", "id": "t1", "name": "f", "input": {"blob": "x" * 64}},
        })))
    assert exc_eg.value.code == "model-output-too-large"

    # P2-2: Blank/whitespace raw["type"] falls back to event.event.strip() in both Responses & Anthropic
    dec_r_blank = ResponsesStreamDecoder(semantic_limit=1_048_576)
    _, res_r_blank = _drive_decoder(dec_r_blank, [
        _sse_ev({"type": "   ", "output_index": 0, "delta": "hi"}, event=" response.output_text.delta "),
        _sse_ev({"type": "", "response": {"status": "completed"}}, event=" response.completed "),
    ])
    assert res_r_blank["text"] == "hi" and res_r_blank["stop"] == "stop"

    dec_a_blank = AnthropicStreamDecoder(semantic_limit=1_048_576)
    _, res_a_blank = _drive_decoder(dec_a_blank, [
        _sse_ev({"type": " ", "index": 0, "content_block": {"type": "text", "text": "ok"}}, event=" content_block_start "),
        _sse_ev({"type": ""}, event=" message_stop "),
    ])
    assert res_a_blank["text"] == "ok" and res_a_blank["stop"] == "stop"

    # P2-3: Responses response.failed AND response.completed(status=="failed") emit confirming=False (finalFields == [])
    dec_rf_u = ResponsesStreamDecoder(semantic_limit=1_048_576)
    u_rf: list[dict[str, Any]] = []
    with pytest.raises(DecoderStreamError):
        for ev in dec_rf_u.push(_sse_ev({
            "type": "response.failed",
            "response": {"usage": {"input_tokens": 11, "output_tokens": 2}, "error": {"code": "server_error"}},
        })):
            u_rf.append(ev)
    assert u_rf == [{"type": "usage", "usage": {"input": 11, "output": 2}, "finalFields": []}]

    dec_rcf_u = ResponsesStreamDecoder(semantic_limit=1_048_576)
    u_rcf: list[dict[str, Any]] = []
    with pytest.raises(DecoderStreamError):
        for ev in dec_rcf_u.push(_sse_ev({
            "type": "response.completed",
            "response": {"status": "failed", "usage": {"input_tokens": 13}, "error": {"code": "server_error"}},
        })):
            u_rcf.append(ev)
    assert u_rcf == [{"type": "usage", "usage": {"input": 13}, "finalFields": []}]

    # P2-4: _response_error(407, ...) fast-returns non-retryable invalid-request with zero details
    e407_a = _response_error(407)
    e407_b = _response_error(407, "context_length_exceeded")
    for e407 in (e407_a, e407_b):
        assert e407.code == "invalid-request" and e407.retryable is False and e407.details is None

    # P2-5: AnthropicUsageAccumulator.update() atomicity on invalid subfield or total_input overflow
    acc = AnthropicUsageAccumulator()
    assert acc.update({"input_tokens": 50, "output_tokens": 10}) == {"input": 50, "output": 10}
    with pytest.raises(ModelError) as exc_atom1:
        acc.update({"input_tokens": 999, "output_tokens": "bad"})
    assert exc_atom1.value.code == "invalid-usage"
    assert acc.snapshot() == {"input": 50, "output": 10}

    with pytest.raises(ModelError) as exc_atom2:
        acc.update({"input_tokens": MAX_SAFE_INT, "cache_read_input_tokens": 1, "output_tokens": 77})
    assert exc_atom2.value.code == "invalid-usage"
    assert acc.snapshot() == {"input": 50, "output": 10}
