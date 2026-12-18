"""v2.0.0 clean recall, deterministic <unit_spine>, Schema v8 unification, and recall synthesis removal tests."""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import tomllib
from pathlib import Path
from typing import Any

import pytest

import solaris_agent
from solaris_agent import (
    DEFAULT_RECALL_MAX_PAGE_BYTES,
    DEFAULT_RECALL_SPINE_MAX_BYTES,
    MAX_RECALL_MAX_PAGE_BYTES,
    MAX_RECALL_SPINE_MAX_BYTES,
    MIN_RECALL_MAX_PAGE_BYTES,
    MODEL_ERROR_PURPOSES,
    SESSION_SCHEMA_VERSION,
    ServiceError,
    __version__,
    create_agent_server,
    define_profile,
    define_tool,
)
from solaris_agent.definitions import (
    DEFAULT_RECALL_MAX_PAGE_BYTES as DEF_DEFAULT_PAGE,
    DEFAULT_RECALL_SPINE_MAX_BYTES as DEF_DEFAULT_SPINE,
    MAX_RECALL_MAX_PAGE_BYTES as DEF_MAX_PAGE,
    MAX_RECALL_SPINE_MAX_BYTES as DEF_MAX_SPINE,
    MIN_RECALL_MAX_PAGE_BYTES as DEF_MIN_PAGE,
)
from solaris_agent.records.conversation import load_compaction_view, load_conversation_messages
from solaris_agent.records.runtime_event import (
    build_compaction_anchor_event,
    collapse_ascii_ws,
    format_compacted_context_anchor,
    truncate_utf8_with_ellipsis,
    xml_escape_attr,
    xml_escape_text,
)
from solaris_agent.runtime.context.compaction_plan import validate_and_materialize_compaction_plan
from solaris_agent.runtime.context.recall import (
    bm25_idf_1e4,
    compute_effective_recall_budget,
    compute_watermark_tag,
    decode_recall_cursor,
    encode_recall_cursor,
    ln_scaled_1e4,
    parse_recall_arguments,
    run_recall_message_slice,
    run_recall_range,
    run_recall_search,
    tokenize_text,
)
from solaris_agent.runtime.context.tool_assembly import build_recall_context_tool
from solaris_agent.runtime.sideband import run_sideband
from solaris_agent.storage.journal_index import INDEX_VERSION, VALIDATION_FAMILY
from solaris_agent.storage.layout import StorageOptions, session_paths_of
from solaris_agent.surface.implementation import (
    IMPLEMENTATION_DESCRIPTOR_VERSION,
    compute_session_implementation_hash,
)
from solaris_agent.surface.snapshot import build_surface_snapshot, surface_descriptors_equal
from solaris_agent.util.json_copy import serialized_inner_json_bytes

from .helpers import DEFAULT_PROVIDER, MockProtocol


# ==============================================================================
# 1. Version, Schema v8, Index v10, implementationHash v8, Constants, Profile.context.recall,
#    Zero Deps, Zero-Regex Recall Engine, L1 Purity, & 6-Layer AST DAG
# ==============================================================================


def test_v2_0_0_version_constants_profile_recall_hash_v8_and_ast_invariants(tmp_path: Path) -> None:
    assert __version__ == "2.0.0"
    assert SESSION_SCHEMA_VERSION == 8
    assert INDEX_VERSION == 10
    assert VALIDATION_FAMILY == "journal-v8-meta"
    assert IMPLEMENTATION_DESCRIPTOR_VERSION == 8
    assert MODEL_ERROR_PURPOSES == ("turn", "sideband", "probe", "compaction")
    assert "recall" not in MODEL_ERROR_PURPOSES

    # Exported Recall constants parity
    assert DEFAULT_RECALL_MAX_PAGE_BYTES == DEF_DEFAULT_PAGE == 16_384
    assert MIN_RECALL_MAX_PAGE_BYTES == DEF_MIN_PAGE == 2_048
    assert MAX_RECALL_MAX_PAGE_BYTES == DEF_MAX_PAGE == 65_536
    assert DEFAULT_RECALL_SPINE_MAX_BYTES == DEF_DEFAULT_SPINE == 2_048
    assert MAX_RECALL_SPINE_MAX_BYTES == DEF_MAX_SPINE == 8_192

    for sym in (
        "DEFAULT_RECALL_MAX_PAGE_BYTES",
        "MIN_RECALL_MAX_PAGE_BYTES",
        "MAX_RECALL_MAX_PAGE_BYTES",
        "DEFAULT_RECALL_SPINE_MAX_BYTES",
        "MAX_RECALL_SPINE_MAX_BYTES",
        "MODEL_ERROR_PURPOSES",
    ):
        assert sym in solaris_agent.__all__

    py_root = Path(__file__).resolve().parents[1]
    pyproject = tomllib.loads((py_root / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["version"] == "2.0.0"
    assert pyproject["project"]["dependencies"] == []
    uv_lock = (py_root / "uv.lock").read_text(encoding="utf-8")
    assert 'name = "solaris-agent"\nversion = "2.0.0"' in uv_lock

    # Zero regex imports & zero .isalnum() calls in runtime/context/recall.py
    recall_src = (py_root / "src" / "solaris_agent" / "runtime" / "context" / "recall.py").read_text(encoding="utf-8")
    recall_tree = ast.parse(recall_src)
    for node in ast.walk(recall_tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in ("re", "regex")
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            assert node.module.split(".")[0] not in ("re", "regex")
        elif isinstance(node, ast.Attribute):
            assert node.attr != "isalnum", "recall.py must use explicit scalar ranges, never str.isalnum()"

    # selective-plan.md includes anti-copy XML/<unit_spine> instruction
    prompt_md = (
        py_root / "src" / "solaris_agent" / "runtime" / "prompts" / "compaction" / "selective-plan.md"
    ).read_text(encoding="utf-8")
    assert (
        "Never copy <unit_spine> lines or <compacted_context> XML tags into summary; "
        "write concise factual prose/bullets only, as the runtime projects <unit_spine> automatically."
    ) in prompt_md

    # Profile.context.recall valid camelCase & snake_case + boundary normalization
    p_default = define_profile(id="p", instructions="I", models={"default": "prov/fast"})
    p_empty = define_profile(id="p", instructions="I", models={"default": "prov/fast"}, context={"recall": {}})
    p_explicit_def = define_profile(
        id="p",
        instructions="I",
        models={"default": "prov/fast"},
        context={"recall": {"maxPageBytes": 16_384, "spineMaxBytes": 2_048}},
    )
    p_camel = define_profile(
        id="p",
        instructions="I",
        models={"default": "prov/fast"},
        context={"recall": {"maxPageBytes": 2_048, "spineMaxBytes": 0}},
    )
    p_snake = define_profile(
        id="p",
        instructions="I",
        models={"default": "prov/fast"},
        context={"recall": {"max_page_bytes": 65_536, "spine_max_bytes": 8_192}},
    )
    assert p_camel.context["recall"] == {"maxPageBytes": 2_048, "spineMaxBytes": 0}
    assert p_snake.context["recall"] == {"maxPageBytes": 65_536, "spineMaxBytes": 8_192}

    # Invalid Profile.context.recall matrix -> 400 invalid-profile
    bad_recall_configs: list[Any] = [
        None,
        "invalid",
        123,
        [],
        {"synthesis": True},
        {"synthesis": False},
        {"unknownKey": 1},
        {"maxPageBytes": None},
        {"spineMaxBytes": None},
        {"maxPageBytes": True},
        {"maxPageBytes": False},
        {"spineMaxBytes": True},
        {"spineMaxBytes": False},
        {"maxPageBytes": 2_047},
        {"maxPageBytes": 65_537},
        {"maxPageBytes": 4096.0},
        {"spineMaxBytes": -1},
        {"spineMaxBytes": 8_193},
        {"maxPageBytes": 4_096, "max_page_bytes": 4_096},
        {"spineMaxBytes": 1_024, "spine_max_bytes": 1_024},
    ]
    for bad_cfg in bad_recall_configs:
        with pytest.raises(ServiceError) as exc:
            define_profile(
                id="bad",
                instructions="I",
                models={"default": "prov/fast"},
                context={"recall": bad_cfg},
            )
        assert exc.value.code == "invalid-profile" and exc.value.status == 400, f"failed on {bad_cfg!r}"

    # Canonical surface descriptor normalizes omitted / {} / explicit defaults identically,
    # detects custom recall changes, while implementationHash v8 excludes Profile.context.recall!
    s_def = build_surface_snapshot(generation=1, providers=[DEFAULT_PROVIDER], profiles=[p_default])
    s_emp = build_surface_snapshot(generation=1, providers=[DEFAULT_PROVIDER], profiles=[p_empty])
    s_exp = build_surface_snapshot(generation=1, providers=[DEFAULT_PROVIDER], profiles=[p_explicit_def])
    s_cus = build_surface_snapshot(generation=1, providers=[DEFAULT_PROVIDER], profiles=[p_camel])

    assert surface_descriptors_equal(s_def, s_emp) is True
    assert surface_descriptors_equal(s_def, s_exp) is True
    assert surface_descriptors_equal(s_def, s_cus) is False

    h_def = compute_session_implementation_hash(
        root_profile_id="p",
        profiles=s_def.profiles,
        providers=s_def.providers,
        registered_tools=s_def.core_tools,
        active_models=["prov/fast"],
    )
    h_cus = compute_session_implementation_hash(
        root_profile_id="p",
        profiles=s_cus.profiles,
        providers=s_cus.providers,
        registered_tools=s_cus.core_tools,
        active_models=["prov/fast"],
    )
    assert h_def == h_cus

    # Verify implementationHash v8 descriptor explicitly uses delegation.maxOpenChildren (not maxActiveChildren)
    impl_src = (py_root / "src" / "solaris_agent" / "surface" / "implementation.py").read_text(encoding="utf-8")
    assert '"maxOpenChildren"' in impl_src
    assert '"maxActiveChildren"' not in impl_src

    # Verify schema v7 rejection (409 session-schema-unsupported { found: 7, supported: 8 })
    async def check_schema_v7_and_sideband() -> None:
        srv = create_agent_server(
            data_dir=tmp_path / "schema_v7_chk",
            profiles=[p_default],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(lambda _r: {"text": "ok"}),
        )
        try:
            paths = session_paths_of(tmp_path / "schema_v7_chk", StorageOptions(), "legacy-v7")
            paths.journal_path.parent.mkdir(parents=True, exist_ok=True)
            paths.journal_path.write_text(
                json.dumps({
                    "seq": 1,
                    "changes": [{
                        "id": "session:meta",
                        "value": {
                            "sessionId": "legacy-v7",
                            "schemaVersion": 7,
                            "rootProfileId": "p",
                            "foregroundConversationId": "main",
                        },
                    }],
                }) + "\n",
                encoding="utf-8",
            )
            with pytest.raises(ServiceError) as exc_open:
                await srv.open_session("legacy-v7")
            assert exc_open.value.status == 409
            assert exc_open.value.code == "session-schema-unsupported"
            assert exc_open.value.details == {"found": 7, "supported": 8}

            # run_sideband rejects purpose="recall" with 400 invalid-sideband
            sess = await srv.create_session(profile_id="p")
            with pytest.raises(ServiceError) as exc_sb:
                await run_sideband(
                    host=sess,
                    conversation_id="main",
                    directive_prompt="no recall sideband",
                    purpose="recall",
                )
            assert exc_sb.value.status == 400 and exc_sb.value.code == "invalid-sideband"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(check_schema_v7_and_sideband())


# ==============================================================================
# 2. Pure-Integer BM25F Golden Vectors & Zero-Regex Codepoint Tokenizer
# ==============================================================================


def test_v2_0_0_bm25f_golden_vectors_and_zero_regex_tokenizer() -> None:
    # Exact cross-language integer ln_scaled_1e4 / bm25_idf_1e4 golden vectors
    assert bm25_idf_1e4(1, 1) == 2873
    assert bm25_idf_1e4(2, 1) == 6931
    assert bm25_idf_1e4(5, 1) == 13862
    assert bm25_idf_1e4(10, 2) == 14811
    assert bm25_idf_1e4(42, 1) == 33555
    assert bm25_idf_1e4(42, 20) == 7404
    assert bm25_idf_1e4(100, 1) == 42094

    assert ln_scaled_1e4(1, 1) == 0
    assert ln_scaled_1e4(1, 0) == 0
    assert ln_scaled_1e4(2, 1) == 6931

    # Exact cross-language golden tokenizer vectors
    assert tokenize_text("parse_HTTPResponse2") == [
        ("parse_httpresponse2", 1000),
        ("parse", 1000),
        ("http", 1000),
        ("response", 1000),
        ("2", 1000),
    ]
    assert tokenize_text("foo_foo") == [
        ("foo_foo", 1000),
        ("foo", 1000),
        ("foo", 1000),
    ]
    assert tokenize_text("死锁恢复") == [
        ("死锁", 1000),
        ("锁恢", 1000),
        ("恢复", 1000),
        ("死", 350),
        ("锁", 350),
        ("恢", 350),
        ("复", 350),
    ]
    assert tokenize_text("锁") == [("锁", 1000)]
    assert tokenize_text("café 🚀 ___") == [("café", 1000)]

    # CJK multi-char -> 2-grams at 1000 AND unigrams at 350
    cjk_toks = tokenize_text("分布式锁")
    assert ("分布", 1000) in cjk_toks
    assert ("布式", 1000) in cjk_toks
    assert ("式锁", 1000) in cjk_toks
    for ch in ("分", "布", "式", "锁"):
        assert (ch, 350) in cjk_toks

    # ASCII identifier splitting on _, camelCase, and letter/digit transitions + ASCII-only lower
    id_toks = [t for t, _ in tokenize_text("parseJSON_v2Error HTTPServer2")]
    for expected in ("parsejson_v2error", "parse", "json", "v", "2", "error", "httpserver2", "http", "server"):
        assert expected in id_toks

    # Non-ASCII Class B letters stay contiguous with ASCII-only lowercasing (zero stdlib casefold drift)
    assert tokenize_text("Δelta") == [("Δelta", 1000)]

    # Exact cross-language 5-part golden cursor & wmTag11 vectors
    wm_msg = {
        "role": "assistant",
        "createdAt": "2026-12-18T00:00:00.000Z",
        "turnId": "t_1",
        "content": "done",
    }
    assert compute_watermark_tag(wm_msg) == "XkVpuNpSv34"
    golden_cursor = encode_recall_cursor("main", "XkVpuNpSv34", "deadlock_fix", 42, 8)
    assert golden_cursor == "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.8"
    assert decode_recall_cursor(golden_cursor, "main", "deadlock_fix") == ("XkVpuNpSv34", 42, 8)

    # Leading-zero base36 & malformed cursors rejected with 400 invalid-cursor
    for bad_cursor in (
        "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.016.8",
        "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.08",
        "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.00.0",
        "rc1.Rz11czeiLupTDk5MIfq52A.16.8",
        "rc1.Rz11czeiLupTDk5MIfq52!.XkVpuNpSv34.16.8",
    ):
        with pytest.raises(ServiceError) as exc_bad_cur:
            decode_recall_cursor(bad_cursor, "main", "deadlock_fix")
        assert exc_bad_cur.value.status == 400
        assert exc_bad_cur.value.code == "invalid-arguments"
        assert exc_bad_cur.value.details == {"field": "cursor", "reason": "invalid-cursor"}

    # Exact cross-language golden 3-doc BM25F corpus assertions
    g_raw: list[dict[str, Any]] = [
        {"index": 0, "role": "user", "content": "investigate parse_HTTPResponse2 deadlock"},
        {
            "index": 1,
            "role": "assistant",
            "content": "checking logs",
            "toolCalls": [
                {
                    "id": "call_1",
                    "callRef": "cref_1",
                    "name": "grep_logs",
                    "arguments": '{"pattern":"deadlock"}',
                }
            ],
        },
        {
            "index": 2,
            "role": "tool",
            "callId": "call_1",
            "callRef": "cref_1",
            "name": "grep_logs",
            "isError": False,
            "content": "found HTTPResponse2 timeout in worker",
        },
        {
            "index": 3,
            "role": "event",
            "event": "delegation_settled",
            "content": "child finished café check",
        },
    ]
    g_view: dict[str, Any] = {
        "generation": 1,
        "snapshotSeq": 10,
        "coveredThroughMsgIndex": 3,
        "nextUnitOrdinal": 4,
        "nextSummaryOrdinal": 2,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_3",
                "startMsgIndex": 0,
                "endMsgIndex": 3,
                "summary": "Golden corpus",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 2},
                    {"unitId": "u_3", "startMsgIndex": 3, "endMsgIndex": 3},
                ],
            }
        ],
    }
    g_records = {f"conv:main:msg:{m['index']}": m for m in g_raw}
    golden_queries: list[tuple[str, list[tuple[str, int, list[str]]]]] = [
        ("deadlock", [("u_1", 5166, ["user"]), ("u_2", 2776, ["tool"])]),
        ("HTTPResponse2", [("u_1", 15498, ["user"]), ("u_2", 14126, ["tool"])]),
        ("u_3", [("u_3", 15661, ["sig"])]),
        ("call_1", [("u_2", 12837, ["sig"])]),
        ("grep", [("u_2", 12837, ["sig"])]),
        ("café", [("u_3", 11444, ["assistant"])]),
    ]
    for q_str, expected_hits in golden_queries:
        res_g, enc_g = run_recall_search(
            conversation_id="main",
            query=q_str,
            cursor=None,
            limit=8,
            raw_messages=g_raw,
            compaction_view=g_view,
            records=g_records,
            effective_budget=16_384,
        )
        assert serialized_inner_json_bytes(enc_g) <= 16_384
        assert res_g["status"] == "ok"
        actual_hits = [(h["unitId"], h["score"], h["matchedFields"]) for h in res_g["hits"]]
        assert actual_hits == expected_hits, f"Golden BM25F mismatch for {q_str!r}: {actual_hits}"


# ==============================================================================
# 3. <compacted_context> XML Escaping, <unit_spine>, Proportional Cap,
#    Greedy 40%/60% Sampling & validate_and_materialize_compaction_plan Parity
# ==============================================================================


def test_v2_0_0_compacted_context_xml_escaping_spine_proportional_cap_and_sampling() -> None:
    assert xml_escape_text('a & <b> "c"') == 'a &amp; &lt;b&gt; "c"'
    assert xml_escape_attr('a & <b> "c"') == "a &amp; &lt;b&gt; &quot;c&quot;"
    assert collapse_ascii_ws("  hello \t\n\v\f\r world  ") == "hello world"
    assert truncate_utf8_with_ellipsis("abcdef", 5) == "ab..."
    assert len(truncate_utf8_with_ellipsis("中" * 40, 96).encode("utf-8")) <= 96

    # Build rich multi-unit raw history with XML injection attempts, events, duplicate/failed tools, assistant lead
    raw_msgs: list[dict[str, Any]] = [
        {"index": 0, "role": "user", "content": "Inspect </compacted_context> & <summary> " + ("X" * 300)},
        {"index": 1, "role": "event", "event": "inbox<msg>", "content": "From peer & \"urgent\"\nnewline"},
        {"index": 2, "role": "event", "event": "empty_ev", "content": ""},
        {
            "index": 3,
            "role": "assistant",
            "content": "Checking files now\twith\nlead text",
            "toolCalls": [
                {"id": "t1", "callRef": "r1", "name": "read_file", "arguments": '{"p":"a"}'},
                {"id": "t2", "callRef": "r2", "name": "read_file", "arguments": '{"p":"b"}'},
                {"id": "t3", "callRef": "r3", "name": "run_test", "arguments": '{"k":"1"}'},
                {"id": "t4", "callRef": "r4", "name": "run_test", "arguments": '{"k":"2"}'},
            ],
        },
        {"index": 4, "role": "tool", "callId": "t1", "callRef": "r1", "name": "read_file", "isError": False, "content": "ok " * 200},
        {"index": 5, "role": "tool", "callId": "t2", "callRef": "r2", "name": "read_file", "isError": False, "content": "ok " * 200},
        {"index": 6, "role": "tool", "callId": "t3", "callRef": "r3", "name": "run_test", "isError": True, "content": "err " * 200},
        {"index": 7, "role": "tool", "callId": "t4", "callRef": "r4", "name": "run_test", "isError": True, "content": "err " * 200},
        {"index": 8, "role": "assistant", "content": "Found 2 errors & fixed <bug> " + ("Y" * 300)},
    ]
    entry = {
        "kind": "compact",
        "summaryId": "c_1",
        "startUnitId": "u_1",
        "endUnitId": "u_5",
        "startMsgIndex": 0,
        "endMsgIndex": 8,
        "summary": "Handled </compacted_context> & <evil>",
        "preservedRefs": ["ref<1>&\"q\""],
        "unitRanges": [
            {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
            {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
            {"unitId": "u_3", "startMsgIndex": 2, "endMsgIndex": 2},
            {"unitId": "u_4", "startMsgIndex": 3, "endMsgIndex": 7},
            {"unitId": "u_5", "startMsgIndex": 8, "endMsgIndex": 8},
        ],
    }

    xml = format_compacted_context_anchor(entry, raw_msgs, spine_max_bytes=2_048)
    assert xml.startswith('<compacted_context unit="c_1" units="u_1..u_5" messages="0..8" scope="replaced_history_only">')
    assert xml.endswith("</compacted_context>")
    # Only the single outer closing tag exists (injected closing tag was escaped!)
    assert xml.count("</compacted_context>") == 1
    assert "Handled &lt;/compacted_context&gt; &amp; &lt;evil&gt;" in xml
    assert '<preserved_refs>ref&lt;1&gt;&amp;"q"</preserved_refs>' in xml
    assert '<unit_spine count="5">' in xml
    assert 'u_1 [user] "Inspect &lt;/compacted_context&gt; &amp; &lt;summary&gt;' in xml
    assert 'u_2 [event:inbox&lt;msg&gt;] "From peer &amp; "urgent" newline"' in xml
    assert "\nu_3 [event:empty_ev]\n" in xml
    assert 'u_4 [tools: read_filex2, run_test(err)x2] "Checking files now with lead text"' in xml
    assert 'u_5 [assistant] "Found 2 errors &amp; fixed &lt;bug&gt;' in xml

    # spine_max_bytes == 0 omits <unit_spine>
    xml_no_spine = format_compacted_context_anchor(entry, raw_msgs, spine_max_bytes=0)
    assert "<unit_spine" not in xml_no_spine

    # Small span where proportional 30% net-savings cap < 160 B omits <unit_spine> cleanly
    tiny_msgs = [
        {"index": 0, "role": "user", "content": "hi"},
        {"index": 1, "role": "assistant", "content": "hello"},
    ]
    tiny_entry = {
        "kind": "compact",
        "summaryId": "c_1",
        "startUnitId": "u_1",
        "endUnitId": "u_2",
        "startMsgIndex": 0,
        "endMsgIndex": 1,
        "summary": "Greeted",
        "preservedRefs": [],
        "unitRanges": [
            {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
            {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
        ],
    }
    tiny_xml = format_compacted_context_anchor(tiny_entry, tiny_msgs, spine_max_bytes=2_048)
    assert "<preserved_refs>" not in tiny_xml
    assert "<unit_spine" not in tiny_xml

    # Greedy 40%/60% head/tail sampling when many units exceed spine_max_bytes
    many_msgs = [
        {"index": i, "role": "user" if i % 2 == 0 else "assistant", "content": f"Unit content #{i} " + ("W" * 500)}
        for i in range(40)
    ]
    many_entry = {
        "kind": "compact",
        "summaryId": "c_1",
        "startUnitId": "u_1",
        "endUnitId": "u_40",
        "startMsgIndex": 0,
        "endMsgIndex": 39,
        "summary": "Long conversation summary",
        "preservedRefs": [],
        "unitRanges": [{"unitId": f"u_{i + 1}", "startMsgIndex": i, "endMsgIndex": i} for i in range(40)],
    }
    sampled_xml = format_compacted_context_anchor(many_entry, many_msgs, spine_max_bytes=900)
    assert '<unit_spine count="40">' in sampled_xml
    assert "units omitted; use recall_context({ query }) to search) ..." in sampled_xml
    spine_start = sampled_xml.index("<unit_spine")
    spine_end = sampled_xml.index("</unit_spine>") + len("</unit_spine>\n")
    spine_block = sampled_xml[spine_start:spine_end]
    assert len(spine_block.encode("utf-8")) <= 900
    spine_lines = spine_block.splitlines()[1:-1]
    omit_pos = next(idx for idx, line in enumerate(spine_lines) if "units omitted" in line)
    head_lines = spine_lines[:omit_pos]
    tail_lines = spine_lines[omit_pos + 1 :]
    assert head_lines[0].startswith("u_1 ")
    assert tail_lines[-1].startswith("u_40 ")
    assert len(tail_lines) >= len(head_lines)  # 60% tail >= 40% head bias

    # validate_and_materialize_compaction_plan afterTokens reflects exact spine_max_bytes
    plan = {
        "spans": [
            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_38", "summary": "Summary", "preservedRefs": None},
            {"action": "keep", "startUnitId": "u_39", "endUnitId": "u_40", "summary": None, "preservedRefs": None},
        ]
    }
    v_zero, r0 = validate_and_materialize_compaction_plan(
        plan=plan,
        messages=many_msgs,
        existing_view=None,
        snapshot_seq=10,
        created_at="2026-01-01T00:00:00Z",
        spine_max_bytes=0,
    )
    v_full, rf = validate_and_materialize_compaction_plan(
        plan=plan,
        messages=many_msgs,
        existing_view=None,
        snapshot_seq=10,
        created_at="2026-01-01T00:00:00Z",
        spine_max_bytes=4_096,
    )
    assert v_zero is not None and r0 is None
    assert v_full is not None and rf is None
    assert v_full["afterTokens"] > v_zero["afterTokens"]
    assert v_full["afterTokens"] < v_full["beforeTokens"]


# ==============================================================================
# 4. Flat Tool Schema, Strict Argument Validation, & Layer 4a <recall_context>
# ==============================================================================


def test_v2_0_0_tool_schema_argument_validation_and_layer4a_guidance(tmp_path: Path) -> None:
    tool_def = build_recall_context_tool()
    params = tool_def.parameters
    assert params["type"] == "object"
    assert params["additionalProperties"] is False
    assert "oneOf" not in params and "anyOf" not in params
    assert set(params["properties"].keys()) == {
        "query",
        "cursor",
        "startUnitId",
        "endUnitId",
        "detail",
        "messageIndex",
        "callId",
        "offset",
        "limit",
    }
    assert "question" not in params["properties"]

    # Valid parses for all 3 modes
    assert parse_recall_arguments({"query": "  deadlock  "}) == {"mode": "search", "query": "deadlock", "limit": 8}
    assert parse_recall_arguments({"startUnitId": "u_3"}) == {
        "mode": "range",
        "startUnitId": "u_3",
        "endUnitId": "u_3",
        "detail": "compact",
        "limit": 8,
    }
    assert parse_recall_arguments({"messageIndex": 5, "callId": "tc1", "offset": 100, "limit": 512}) == {
        "mode": "message_slice",
        "messageIndex": 5,
        "callId": "tc1",
        "offset": 100,
        "limit": 512,
    }

    # Invalid arguments matrix (explicitly rejecting bools, high-escape >512B query, question, conflicts, missing mode)
    bad_args: list[tuple[Any, str]] = [
        ("not-a-dict", "arguments-must-be-object"),
        ({}, "missing-mode"),
        ({"startUnitId": "u_1", "question": "legacy"}, "unexpected-keys"),
        ({"query": "x", "foo": 1}, "unexpected-keys"),
        ({"query": "x", "startUnitId": "u_1"}, "conflicting-modes"),
        ({"query": "x", "messageIndex": 0}, "conflicting-modes"),
        ({"startUnitId": "u_1", "messageIndex": 0}, "conflicting-modes"),
        ({"query": "x", "detail": "full"}, "conflicting-fields"),
        ({"startUnitId": "u_1", "cursor": "rc1.abc"}, "conflicting-fields"),
        ({"messageIndex": 0, "endUnitId": "u_2"}, "conflicting-fields"),
        ({"messageIndex": True}, "invalid-message-index"),
        ({"messageIndex": False}, "invalid-message-index"),
        ({"messageIndex": -1}, "invalid-message-index"),
        ({"messageIndex": 0, "offset": True}, "invalid-offset"),
        ({"messageIndex": 0, "limit": True}, "invalid-limit"),
        ({"query": "x", "limit": True}, "invalid-limit"),
        ({"query": "   "}, "invalid-query"),
        ({"query": '"' * 260}, "invalid-query"),  # 260 raw chars -> 520 serialized JSON bytes > 512!
        ({"startUnitId": "u_1", "detail": "verbose"}, "invalid-detail"),
    ]
    for raw, expected_reason in bad_args:
        with pytest.raises(ServiceError) as exc:
            parse_recall_arguments(raw)
        assert exc.value.status == 400 and exc.value.code == "invalid-arguments"
        assert exc.value.details is not None and exc.value.details.get("reason") == expected_reason

    # Layer 4a <recall_context> guidance mounted iff has_compaction_view & omitted in tools_mode="disabled"
    async def check_layer4a() -> None:
        seen_sys: list[str] = []

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            seen_sys.append(msgs[0]["content"])
            if "<selective_compaction_instructions>" in str(msgs[-1]["content"]):
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Turn 1 archived", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            return {"text": "REPLY_" + ("P" * 600), "stop": "stop"}

        prof = define_profile(id="main", instructions="Base", models={"default": "prov/fast"}, context={"compaction": {}})
        srv = create_agent_server(
            data_dir=tmp_path / "layer4a",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("Turn 1 " + ("A" * 600))
            await sess.when_idle()
            await sess.submit("Turn 2")
            await sess.when_idle()
            # Before compaction: no <recall_context> block in System Prompt
            assert "<recall_context>" not in seen_sys[0]
            assert "<recall_context>" not in seen_sys[1]

            cv = await sess.compact("main")
            assert cv is not None

            # Post-compaction turns receive exact constant Layer 4a <recall_context> block
            pre_idx = len(seen_sys)
            await sess.submit("Turn 3")
            await sess.when_idle()
            await sess.submit("Turn 4")
            await sess.when_idle()
            assert "<recall_context>" in seen_sys[pre_idx]
            assert "1. Search compacted units by keywords/identifiers:" in seen_sys[pre_idx]
            assert "2. Read closed units in order:" in seen_sys[pre_idx]
            assert "3. Read any folded message or tool-call arguments losslessly by UTF-8 byte slice:" in seen_sys[pre_idx]
            assert seen_sys[pre_idx] == seen_sys[pre_idx + 1]  # KV-cache constant prefix!

            # Sideband with tools_mode="disabled" omits <recall_context>
            pre_sb = len(seen_sys)
            await sess.conversations.foreground().sideband(directive_prompt="check", tools_mode="disabled")
            assert "<recall_context>" not in seen_sys[pre_sb]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(check_layer4a())


# ==============================================================================
# 5. Search Mode: BM25F Weighting, CJK, Anti-Echo Mixed Batch, Wildcard,
#    Watermark Cursor Immunity to Concurrent Compaction & Rewind Stale-Cursor
# ==============================================================================


def test_v2_0_0_search_bm25f_cjk_anti_echo_watermark_cursor_and_rewind(tmp_path: Path) -> None:
    cid = "main"
    # Construct 6 compacted units covering user, sig, assistant, tool weighting + CJK + mixed anti-echo batch
    raw_messages: list[dict[str, Any]] = [
        {"index": 0, "role": "user", "content": "Unrelated prompt about weather"},
        {"index": 1, "role": "assistant", "content": "Normal reply"},
        # u_3: tool-only mention of "quasar_token"
        {
            "index": 2,
            "role": "assistant",
            "content": "Running helper",
            "toolCalls": [{"id": "c_tool", "callRef": "ref_tool", "name": "fetch_log", "arguments": '{"id":1}'}],
        },
        {"index": 3, "role": "tool", "callId": "c_tool", "callRef": "ref_tool", "name": "fetch_log", "isError": False, "content": "log mentions quasar_token once"},
        # u_4: user-field mention of "quasar_token" (highest weight 30 vs tool 10)
        {"index": 4, "role": "user", "content": "Investigate quasar_token failure immediately"},
        # u_5: CJK single-char & multi-char content
        {"index": 5, "role": "user", "content": "请检查分布式锁超时与单字锁竞争"},
        # u_6: Mixed parallel batch: recall_context + read_artifact (anti-echo skipped) + business tool search_db (indexed!)
        {
            "index": 6,
            "role": "assistant",
            "content": "Checking history and DB",
            "toolCalls": [
                {"id": "c_rc", "callRef": "ref_rc", "name": "recall_context", "arguments": '{"query":"echo_phantom_only"}'},
                {"id": "c_ra", "callRef": "ref_ra", "name": "read_artifact", "arguments": '{"artifactRef":"p1.x"}'},
                {"id": "c_db", "callRef": "ref_db", "name": "query_db", "arguments": '{"table":"orders_v9"}'},
            ],
        },
        {"index": 7, "role": "tool", "callId": "c_rc", "callRef": "ref_rc", "name": "recall_context", "isError": False, "content": "echo_phantom_only inside recall receipt"},
        {"index": 8, "role": "tool", "callId": "c_ra", "callRef": "ref_ra", "name": "read_artifact", "isError": False, "content": "echo_phantom_only inside artifact receipt"},
        {"index": 9, "role": "tool", "callId": "c_db", "callRef": "ref_db", "name": "query_db", "isError": False, "content": "business_sibling_hit_999"},
        # u_7: kept unit (not compacted initially)
        {"index": 10, "role": "user", "content": "Later turn mentioning quasar_token for Gen-2"},
    ]
    comp_v1: dict[str, Any] = {
        "generation": 1,
        "snapshotSeq": 10,
        "coveredThroughMsgIndex": 10,
        "nextUnitOrdinal": 8,
        "nextSummaryOrdinal": 2,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_6",
                "startMsgIndex": 0,
                "endMsgIndex": 9,
                "summary": "Gen 1",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
                    {"unitId": "u_3", "startMsgIndex": 2, "endMsgIndex": 3},
                    {"unitId": "u_4", "startMsgIndex": 4, "endMsgIndex": 4},
                    {"unitId": "u_5", "startMsgIndex": 5, "endMsgIndex": 5},
                    {"unitId": "u_6", "startMsgIndex": 6, "endMsgIndex": 9},
                ],
            },
            {
                "kind": "keep",
                "startUnitId": "u_7",
                "endUnitId": "u_7",
                "startMsgIndex": 10,
                "endMsgIndex": 10,
                "unitRanges": [{"unitId": "u_7", "startMsgIndex": 10, "endMsgIndex": 10}],
            },
        ],
    }
    records = {f"conv:{cid}:msg:{m['index']}": m for m in raw_messages}

    # 1) 4-field weighting: user(30) u_4 outranks tool(10) u_3
    res_q, enc_q = run_recall_search(
        conversation_id=cid,
        query="quasar_token",
        cursor=None,
        limit=8,
        raw_messages=raw_messages,
        compaction_view=comp_v1,
        records=records,
        effective_budget=16_384,
    )
    assert serialized_inner_json_bytes(enc_q) <= 16_384
    assert res_q["mode"] == "search" and res_q["status"] == "ok"
    assert [h["unitId"] for h in res_q["hits"]] == ["u_4", "u_3"]
    assert all(type(h["score"]) is int and h["score"] > 0 for h in res_q["hits"])
    assert res_q["hits"][0]["neighbors"]["prev"] == "u_3"
    assert res_q["hits"][0]["neighbors"]["next"] == "u_5"
    # hitOffset aligns with exact UTF-8 byte offset in message 4!
    mm0 = res_q["hits"][0]["matchedMessages"][0]
    assert mm0["messageIndex"] == 4
    raw4 = raw_messages[4]["content"].encode("utf-8")
    assert raw4[mm0["hitOffset"] :].startswith(b"quasar_token")

    # 2) Anti-echo: echo_phantom_only (only in recall_context/read_artifact) returns 0 hits,
    #    while sibling query_db in the SAME parallel batch IS indexed and returned!
    res_echo, _ = run_recall_search(
        conversation_id=cid,
        query="echo_phantom_only",
        cursor=None,
        limit=8,
        raw_messages=raw_messages,
        compaction_view=comp_v1,
        records=records,
        effective_budget=16_384,
    )
    assert res_echo["hits"] == [] and res_echo["totalMatched"] == 0

    res_sib, _ = run_recall_search(
        conversation_id=cid,
        query="business_sibling_hit_999",
        cursor=None,
        limit=8,
        raw_messages=raw_messages,
        compaction_view=comp_v1,
        records=records,
        effective_budget=16_384,
    )
    assert [h["unitId"] for h in res_sib["hits"]] == ["u_6"]

    # 3) CJK single-char & multi-char query recall
    for cjk_q in ("锁", "分布式锁"):
        res_cjk, _ = run_recall_search(
            conversation_id=cid,
            query=cjk_q,
            cursor=None,
            limit=8,
            raw_messages=raw_messages,
            compaction_view=comp_v1,
            records=records,
            effective_budget=16_384,
        )
        assert [h["unitId"] for h in res_cjk["hits"]] == ["u_5"], f"CJK search failed for {cjk_q}"

    # 4) Wildcard "*" + watermark cursor pagination immune to concurrent Gen-2 compaction!
    p1, _ = run_recall_search(
        conversation_id=cid,
        query="*",
        cursor=None,
        limit=3,
        raw_messages=raw_messages,
        compaction_view=comp_v1,
        records=records,
        effective_budget=16_384,
    )
    assert p1["hasMore"] is True and isinstance(p1.get("nextCursor"), str)
    assert p1["nextCursor"].startswith("rc1.")
    assert [h["unitId"] for h in p1["hits"]] == ["u_6", "u_5", "u_4"]

    # Concurrent compaction adds c_2 covering u_7 (msg 10) while paginating with p1["nextCursor"]!
    comp_v2 = {
        **comp_v1,
        "generation": 2,
        "entries": [
            comp_v1["entries"][0],
            {
                "kind": "compact",
                "summaryId": "c_2",
                "startUnitId": "u_7",
                "endUnitId": "u_7",
                "startMsgIndex": 10,
                "endMsgIndex": 10,
                "summary": "Gen 2 added c_2",
                "preservedRefs": [],
                "unitRanges": [{"unitId": "u_7", "startMsgIndex": 10, "endMsgIndex": 10}],
            },
        ],
    }
    p2, _ = run_recall_search(
        conversation_id=cid,
        query="*",
        cursor=p1["nextCursor"],
        limit=3,
        raw_messages=raw_messages,
        compaction_view=comp_v2,
        records=records,
        effective_budget=16_384,
    )
    assert p2["hasMore"] is False
    # Zero duplicates, zero shifted items, u_7 (msg 10 > watermark 9) excluded by watermark!
    assert [h["unitId"] for h in p2["hits"]] == ["u_3", "u_2", "u_1"]

    # 5) Tampered MAC / wrong query / wrong cid -> 400 invalid-cursor
    bad_cur = p1["nextCursor"][:-1] + ("0" if p1["nextCursor"][-1] != "0" else "1")
    with pytest.raises(ServiceError) as exc_mac:
        decode_recall_cursor(bad_cur, cid, "*")
    assert exc_mac.value.code == "invalid-arguments" and exc_mac.value.details["reason"] == "invalid-cursor"

    with pytest.raises(ServiceError) as exc_q:
        decode_recall_cursor(p1["nextCursor"], cid, "other_query")
    assert exc_q.value.code == "invalid-arguments" and exc_q.value.details["reason"] == "invalid-cursor"

    with pytest.raises(ServiceError) as exc_cid:
        decode_recall_cursor(p1["nextCursor"], "other_conv", "*")
    assert exc_cid.value.code == "invalid-arguments" and exc_cid.value.details["reason"] == "invalid-cursor"

    # 6) Stale cursor after rewind (watermark 9 > current compacted max 3) -> 400 stale-cursor
    rewound_view = {
        **comp_v1,
        "coveredThroughMsgIndex": 3,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_3",
                "startMsgIndex": 0,
                "endMsgIndex": 3,
                "summary": "Rewound",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
                    {"unitId": "u_3", "startMsgIndex": 2, "endMsgIndex": 3},
                ],
            }
        ],
    }
    with pytest.raises(ServiceError) as exc_stale:
        run_recall_search(
            conversation_id=cid,
            query="*",
            cursor=p1["nextCursor"],
            limit=3,
            raw_messages=raw_messages[:4],
            compaction_view=rewound_view,
            records=records,
            effective_budget=16_384,
        )
    assert exc_stale.value.code == "invalid-arguments" and exc_stale.value.details["reason"] == "stale-cursor"

    # 7) Rewind before watermark + new RawTail messages reaching watermark index (NOT in compact span!) -> stale-cursor
    raw_after_rewind_tail = [
        *raw_messages[:4],
        *[
            {"index": i, "role": "user", "createdAt": "2026-12-19T00:00:00Z", "turnId": f"new_t_{i}", "content": f"tail {i}"}
            for i in range(4, 11)
        ],
    ]
    with pytest.raises(ServiceError) as exc_stale_tail:
        run_recall_search(
            conversation_id=cid,
            query="*",
            cursor=p1["nextCursor"],
            limit=3,
            raw_messages=raw_after_rewind_tail,
            compaction_view=rewound_view,
            records={f"conv:{cid}:msg:{m['index']}": m for m in raw_after_rewind_tail},
            effective_budget=16_384,
        )
    assert exc_stale_tail.value.code == "invalid-arguments"
    assert exc_stale_tail.value.details == {"field": "cursor", "reason": "stale-cursor"}

    # 8) Rewind before watermark + new compaction past watermark index (different msg 9 lineage -> wmTag11 mismatch!) -> stale-cursor
    recompacted_view = {
        **comp_v1,
        "generation": 2,
        "coveredThroughMsgIndex": 10,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_2",
                "startUnitId": "u_1",
                "endUnitId": "u_8",
                "startMsgIndex": 0,
                "endMsgIndex": 10,
                "summary": "Rewound & recompacted",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 1},
                    {"unitId": "u_3", "startMsgIndex": 2, "endMsgIndex": 3},
                    *[
                        {"unitId": f"u_{i}", "startMsgIndex": i, "endMsgIndex": i}
                        for i in range(4, 11)
                    ],
                ],
            }
        ],
    }
    with pytest.raises(ServiceError) as exc_stale_recomp:
        run_recall_search(
            conversation_id=cid,
            query="*",
            cursor=p1["nextCursor"],
            limit=3,
            raw_messages=raw_after_rewind_tail,
            compaction_view=recompacted_view,
            records={f"conv:{cid}:msg:{m['index']}": m for m in raw_after_rewind_tail},
            effective_budget=16_384,
        )
    assert exc_stale_recomp.value.code == "invalid-arguments"
    assert exc_stale_recomp.value.details == {"field": "cursor", "reason": "stale-cursor"}

    # 9) Out-of-range start_rank > len(scored) -> 400 invalid-cursor
    wm9_tag = compute_watermark_tag(raw_messages[9])
    oob_rank_cursor = encode_recall_cursor(cid, wm9_tag, "*", 9, 99)
    with pytest.raises(ServiceError) as exc_oob_rank:
        run_recall_search(
            conversation_id=cid,
            query="*",
            cursor=oob_rank_cursor,
            limit=3,
            raw_messages=raw_messages,
            compaction_view=comp_v1,
            records=records,
            effective_budget=16_384,
        )
    assert exc_oob_rank.value.code == "invalid-arguments"
    assert exc_oob_rank.value.details == {"field": "cursor", "reason": "invalid-cursor"}

    # 10) Assistant with non-empty content + echo-only toolCalls preserves assistant prose in Search!
    echo_prose_msgs = [
        {
            "index": 0,
            "role": "assistant",
            "content": "preserving_assistant_prose_alpha while recalling",
            "toolCalls": [
                {"id": "ec1", "callRef": "eref1", "name": "recall_context", "arguments": '{"query":"echo_secret_zzz"}'},
            ],
        },
        {
            "index": 1,
            "role": "tool",
            "callId": "ec1",
            "callRef": "eref1",
            "name": "recall_context",
            "isError": False,
            "content": "echo_secret_zzz result payload",
        },
    ]
    echo_prose_view = {
        "generation": 1,
        "snapshotSeq": 5,
        "coveredThroughMsgIndex": 1,
        "nextUnitOrdinal": 2,
        "nextSummaryOrdinal": 2,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_1",
                "startMsgIndex": 0,
                "endMsgIndex": 1,
                "summary": "Echo prose unit",
                "preservedRefs": [],
                "unitRanges": [{"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 1}],
            }
        ],
    }
    ep_records = {f"conv:{cid}:msg:{m['index']}": m for m in echo_prose_msgs}
    res_ep_prose, _ = run_recall_search(
        conversation_id=cid,
        query="preserving_assistant_prose_alpha",
        cursor=None,
        limit=8,
        raw_messages=echo_prose_msgs,
        compaction_view=echo_prose_view,
        records=ep_records,
        effective_budget=16_384,
    )
    assert res_ep_prose["status"] == "ok"
    assert [h["unitId"] for h in res_ep_prose["hits"]] == ["u_1"]
    assert res_ep_prose["hits"][0]["matchedFields"] == ["assistant"]

    res_ep_echo, _ = run_recall_search(
        conversation_id=cid,
        query="echo_secret_zzz",
        cursor=None,
        limit=8,
        raw_messages=echo_prose_msgs,
        compaction_view=echo_prose_view,
        records=ep_records,
        effective_budget=16_384,
    )
    assert res_ep_echo["status"] == "no_matches" and res_ep_echo["hits"] == []

    # 11) Tight budget (effective_budget=80) raises 400 budget-too-small on all Search outcomes (zero over-budget return!)
    for q_tight, cv_tight in (
        ("quasar_token", None),          # no_compacted_history
        ("never_present_xyz", comp_v1),  # no_matches
        ("quasar_token", comp_v1),       # matching hits
    ):
        with pytest.raises(ServiceError) as exc_tb:
            run_recall_search(
                conversation_id=cid,
                query=q_tight,
                cursor=None,
                limit=8,
                raw_messages=raw_messages,
                compaction_view=cv_tight,
                records=records,
                effective_budget=80,
            )
        assert exc_tb.value.status == 400 and exc_tb.value.code == "invalid-arguments"
        assert exc_tb.value.details == {"reason": "budget-too-small"}


# ==============================================================================
# 6. Range Mode: Multi-Gen summaryRanges, in_active_context Stubs,
#    detail compact vs full, Batch Budget, & 4-Rung Escalation (Rung 4 Ultra-Wide)
# ==============================================================================


def test_v2_0_0_range_mode_stubs_multigen_budget_and_rung4_ultra_wide() -> None:
    # Budget formula unit verification
    b_single = compute_effective_recall_budget(
        configured_max=16_384,
        effective_tool_limit=65_536,
        batch_size=1,
        recall_batch_count=1,
        remaining_input_tokens=100_000,
    )
    assert b_single == 16_384

    # Tight remaining window shared across 4 parallel recall_context calls
    b_tight = compute_effective_recall_budget(
        configured_max=16_384,
        effective_tool_limit=65_536,
        batch_size=4,
        recall_batch_count=4,
        remaining_input_tokens=16_000,  # window_share = (16000 * 3) // 16 = 3000
    )
    assert b_tight == 3_000

    # Floor clamped at min(2048, hard_ceiling) even when remaining_input_tokens == 0
    b_floor = compute_effective_recall_budget(
        configured_max=16_384,
        effective_tool_limit=65_536,
        batch_size=1,
        recall_batch_count=1,
        remaining_input_tokens=0,
    )
    assert b_floor == 2_048

    # Interleaved compact + keep + ultra-wide 60-tool-call unit
    wide_tool_calls = [
        {"id": f"wc_{i}", "callRef": f"wref_{i}", "name": f"inspect_shard_{i}", "arguments": json.dumps({"shard": i, "payload": "P" * 40})}
        for i in range(60)
    ]
    wide_receipts = [
        {
            "index": 4 + i,
            "role": "tool",
            "callId": f"wc_{i}",
            "callRef": f"wref_{i}",
            "name": f"inspect_shard_{i}",
            "isError": (i == 5),
            "content": f"shard_{i}_result_" + ("R" * 120),
        }
        for i in range(60)
    ]
    big_tool_body = "TOOL_START_" + ("M" * 4_000) + "_TOOL_END"
    raw_msgs: list[dict[str, Any]] = [
        {"index": 0, "role": "user", "content": "Compact user message"},
        {"index": 1, "role": "assistant", "content": "Calling big tool", "toolCalls": [{"id": "tb1", "callRef": "rb1", "name": "dump_log", "arguments": '{"n":1}'}]},
        {"index": 2, "role": "tool", "callId": "tb1", "callRef": "rb1", "name": "dump_log", "isError": False, "content": big_tool_body},
        {"index": 3, "role": "assistant", "content": "Ultra wide batch", "toolCalls": wide_tool_calls},
        *wide_receipts,
        {"index": 64, "role": "user", "content": "Kept active message"},
        {"index": 65, "role": "assistant", "content": "RawTail active reply"},
    ]
    comp_view: dict[str, Any] = {
        "generation": 2,
        "snapshotSeq": 50,
        "coveredThroughMsgIndex": 64,
        "nextUnitOrdinal": 5,
        "nextSummaryOrdinal": 3,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_2",
                "startUnitId": "u_1",
                "endUnitId": "u_3",
                "startMsgIndex": 0,
                "endMsgIndex": 63,
                "summary": "Gen 2 absorbing c_1",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 2},
                    {"unitId": "u_3", "startMsgIndex": 3, "endMsgIndex": 63},
                ],
                "summaryRanges": [
                    {"unitId": "c_1", "startMsgIndex": 0, "endMsgIndex": 2},
                ],
            },
            {
                "kind": "keep",
                "startUnitId": "u_4",
                "endUnitId": "u_4",
                "startMsgIndex": 64,
                "endMsgIndex": 64,
                "unitRanges": [{"unitId": "u_4", "startMsgIndex": 64, "endMsgIndex": 64}],
            },
        ],
    }
    records = {f"conv:main:msg:{m['index']}": m for m in raw_msgs}

    # 1) Multi-gen c_1 (via summaryRanges) resolves u_1..u_2; compact detail folds large tool output with resumeOffset
    res_c1, enc_c1 = run_recall_range(
        start_unit_id="c_1",
        end_unit_id="c_1",
        detail="compact",
        limit=12,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=16_384,
    )
    assert serialized_inner_json_bytes(enc_c1) <= 16_384
    assert res_c1["mode"] == "range"
    assert res_c1["remainingUnits"] == 0
    assert "returnedRange" not in res_c1
    assert [u["unitId"] for u in res_c1["units"]] == ["u_1", "u_2"]
    tool_msg_view = res_c1["units"][1]["messages"][1]
    assert tool_msg_view["callId"] == "tb1" and tool_msg_view["callRef"] == "rb1"
    assert tool_msg_view["isError"] is False
    assert tool_msg_view["truncated"] is True
    assert tool_msg_view["resumeOffset"] == 896  # compact tool head/tail split 896/256
    assert tool_msg_view["totalBytes"] == len(big_tool_body.encode("utf-8"))

    # detail="full" returns full tool payload inline when budget allows
    res_full, enc_full = run_recall_range(
        start_unit_id="u_2",
        end_unit_id="u_2",
        detail="full",
        limit=12,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=16_384,
    )
    assert serialized_inner_json_bytes(enc_full) <= 16_384
    assert res_full["units"][0]["messages"][1]["content"] == big_tool_body
    assert not res_full["units"][0]["messages"][1].get("truncated")

    # 2) Interleaved keep (u_4) & RawTail (u_5) emit in_active_context stubs
    res_active, _ = run_recall_range(
        start_unit_id="u_4",
        end_unit_id="u_5",
        detail="compact",
        limit=12,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=16_384,
    )
    assert [u["unitId"] for u in res_active["units"]] == ["u_4", "u_5"]
    assert all(u["status"] == "in_active_context" for u in res_active["units"])
    assert all("messages" not in u for u in res_active["units"])

    # 3) Inverted range -> 400 invalid-arguments (inverted-unit-range); missing unit -> 404 recall-not-found
    with pytest.raises(ServiceError) as exc_inv:
        run_recall_range(
            start_unit_id="u_4",
            end_unit_id="u_1",
            detail="compact",
            limit=12,
            raw_messages=raw_msgs,
            compaction_view=comp_view,
            records=records,
            effective_budget=16_384,
        )
    assert exc_inv.value.status == 400 and exc_inv.value.details["reason"] == "inverted-unit-range"

    with pytest.raises(ServiceError) as exc_nf:
        run_recall_range(
            start_unit_id="u_999",
            end_unit_id="u_999",
            detail="compact",
            limit=12,
            raw_messages=raw_msgs,
            compaction_view=comp_view,
            records=records,
            effective_budget=16_384,
        )
    assert exc_nf.value.status == 404 and exc_nf.value.code == "recall-not-found"

    # 4) Rung 4 ultra-wide single-unit escalation under tight 2_048 B budget!
    res_r4, enc_r4 = run_recall_range(
        start_unit_id="u_3",
        end_unit_id="u_3",
        detail="compact",
        limit=12,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=2_048,
    )
    assert serialized_inner_json_bytes(enc_r4) <= 2_048
    assert res_r4["remainingUnits"] == 0
    assert "returnedRange" not in res_r4
    assert len(res_r4["units"]) == 1
    u3_view = res_r4["units"][0]
    assert u3_view["unitId"] == "u_3"
    assert u3_view["unitPartial"] is True
    assert "omittedToolCallsCount" not in u3_view
    assert isinstance(u3_view.get("omittedMessageRange"), dict)
    assert u3_view["omittedMessageRange"]["startMsgIndex"] <= u3_view["omittedMessageRange"]["endMsgIndex"]
    # Verify Rung 4 emits omittedToolCallsCount on the truncated assistant message inside messages[]!
    assert len(u3_view["messages"]) == 1
    assert u3_view["messages"][0]["role"] == "assistant"
    assert type(u3_view["messages"][0].get("omittedToolCallsCount")) is int
    assert u3_view["messages"][0]["omittedToolCallsCount"] > 0

    # 5) Tight budget (effective_budget=80) in Range mode -> 400 budget-too-small
    with pytest.raises(ServiceError) as exc_r_tb:
        run_recall_range(
            start_unit_id="u_3",
            end_unit_id="u_3",
            detail="compact",
            limit=12,
            raw_messages=raw_msgs,
            compaction_view=comp_view,
            records=records,
            effective_budget=80,
        )
    assert exc_r_tb.value.status == 400 and exc_r_tb.value.code == "invalid-arguments"
    assert exc_r_tb.value.details == {"reason": "budget-too-small"}


# ==============================================================================
# 7. Unified UTF-8 Coordinate Space Across Search/Range/MessageSlice:
#    Inline UTF-8, p1. Continuation (Zero Disk I/O in Search/Range, Hydrated in Slice),
#    Offloaded > 64 KiB callId rawArguments, Oversized callId, limit=1..3 Multi-Byte,
#    & 503 artifact-unavailable on Missing / Corrupt / Symlink Artifacts
# ==============================================================================


def test_v2_0_0_unified_utf8_slice_p1_continuation_offloaded_args_and_artifact_security(tmp_path: Path) -> None:
    artifacts_dir = tmp_path / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    cid = "main"

    # A) p1. continuation artifact (full payload 20 KiB on disk; envelope preview in message)
    full_tool_text = "PREFIX_NEEDLE_🔥_" + ("中" * 4_000) + "_TAIL_MARKER"
    full_tool_bytes = full_tool_text.encode("utf-8")
    p1_digest = hashlib.sha256(full_tool_bytes).hexdigest()
    p1_path = artifacts_dir / f"{p1_digest}.json"
    p1_path.write_bytes(full_tool_bytes)
    p1_ref = f"p1.{p1_digest[:16]}"
    preview_text = full_tool_text[:300]
    p1_envelope = json.dumps({
        "truncated": True,
        "artifactRef": p1_ref,
        "totalBytes": len(full_tool_bytes),
        "nextOffset": len(preview_text.encode("utf-8")),
        "preview": preview_text,
    }, ensure_ascii=False, separators=(",", ":"))

    # B) Offloaded > 64 KiB callId rawArguments artifact
    big_arg_str = json.dumps({"marker": "OFFLOADED_ARG_🎯", "blob": "B" * 70_000}, ensure_ascii=False, separators=(",", ":"))
    arg_wrapper_bytes = json.dumps({"raw": big_arg_str}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    arg_digest = hashlib.sha256(arg_wrapper_bytes).hexdigest()
    arg_path = artifacts_dir / f"{arg_digest}.json"
    arg_path.write_bytes(arg_wrapper_bytes)

    raw_msgs: list[dict[str, Any]] = [
        {"index": 0, "role": "user", "content": "🚀😀你好世界_emoji_and_cjk"},
        {
            "index": 1,
            "role": "assistant",
            "content": "Calling tools",
            "toolCalls": [
                {"id": "tc_p1", "callRef": "ref_p1", "name": "fetch_big", "arguments": '{"k":1}'},
                {
                    "id": "tc_off",
                    "callRef": "ref_off",
                    "name": "write_big",
                    "arguments": json.dumps({"_argumentsTruncated": True, "_totalBytes": len(big_arg_str.encode("utf-8")), "_artifactRef": arg_digest}),
                },
                {
                    "id": "tc_ov",
                    "callRef": "ref_ov",
                    "name": "huge_call",
                    "arguments": json.dumps({"_argumentsOversized": True, "_totalBytes": 2_000_000}),
                },
            ],
        },
        {"index": 2, "role": "tool", "callId": "tc_p1", "callRef": "ref_p1", "name": "fetch_big", "isError": False, "content": p1_envelope},
        {"index": 3, "role": "tool", "callId": "tc_off", "callRef": "ref_off", "name": "write_big", "isError": False, "content": '{"ok":true}'},
        {"index": 4, "role": "tool", "callId": "tc_ov", "callRef": "ref_ov", "name": "huge_call", "isError": True, "content": '{"error":{"code":"tool-arguments-too-large"}}'},
    ]
    comp_view: dict[str, Any] = {
        "generation": 1,
        "snapshotSeq": 10,
        "coveredThroughMsgIndex": 4,
        "nextUnitOrdinal": 3,
        "nextSummaryOrdinal": 2,
        "entries": [
            {
                "kind": "compact",
                "summaryId": "c_1",
                "startUnitId": "u_1",
                "endUnitId": "u_2",
                "startMsgIndex": 0,
                "endMsgIndex": 4,
                "summary": "Summary",
                "preservedRefs": [],
                "unitRanges": [
                    {"unitId": "u_1", "startMsgIndex": 0, "endMsgIndex": 0},
                    {"unitId": "u_2", "startMsgIndex": 1, "endMsgIndex": 4},
                ],
            }
        ],
    }
    records: dict[str, Any] = {
        **{f"conv:{cid}:msg:{m['index']}": m for m in raw_msgs},
        "call:ref_p1": {
            "callRef": "ref_p1",
            "callId": "tc_p1",
            "continuation": {"p1": p1_ref, "digest": p1_digest, "bytes": len(full_tool_bytes)},
        },
        "call:ref_off": {
            "callRef": "ref_off",
            "callId": "tc_off",
            "rawArguments": {"artifactRef": arg_digest, "bytes": len(arg_wrapper_bytes)},
        },
        "call:ref_ov": {
            "callRef": "ref_ov",
            "callId": "tc_ov",
            "rawArguments": None,
            "argumentsOversized": True,
            "argumentsBytes": 2_000_000,
        },
    }

    # 1) Search & Range extract envelope["preview"] with ZERO disk I/O and exact unified raw UTF-8 offsets!
    #    Temporarily verify Search/Range never even touch artifacts_dir (no artifacts_dir param accepted!)
    res_s, _ = run_recall_search(
        conversation_id=cid,
        query="PREFIX_NEEDLE",
        cursor=None,
        limit=8,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=16_384,
    )
    assert res_s["hits"][0]["unitId"] == "u_2"
    hit_mm = next(m for m in res_s["hits"][0]["matchedMessages"] if m["messageIndex"] == 2)
    assert hit_mm["hitOffset"] == 0  # Raw UTF-8 offset 0 of full_tool_text (NOT envelope JSON offset!)

    res_r, _ = run_recall_range(
        start_unit_id="u_2",
        end_unit_id="u_2",
        detail="compact",
        limit=12,
        raw_messages=raw_msgs,
        compaction_view=comp_view,
        records=records,
        effective_budget=16_384,
    )
    msg2_r = next(m for m in res_r["units"][0]["messages"] if m["index"] == 2)
    assert msg2_r["artifactRef"] == p1_ref
    assert msg2_r["totalBytes"] == len(full_tool_bytes)
    assert msg2_r["resumeOffset"] == len(preview_text.encode("utf-8"))
    assert msg2_r["content"].startswith(preview_text)
    assert f"resume at offset {msg2_r['resumeOffset']}" in msg2_r["content"]

    # 2) MessageSlice transparently hydrates p1. continuation from disk and reconstructs full payload byte-for-byte!
    chunks: list[str] = []
    off = 0
    while True:
        pg, enc = run_recall_message_slice(
            conversation_id=cid,
            message_index=2,
            call_id=None,
            offset=off,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=4_096,
        )
        assert serialized_inner_json_bytes(enc) <= 4_096
        assert pg["artifactRef"] == p1_ref
        assert pg["totalBytes"] == len(full_tool_bytes)
        chunks.append(pg["text"])
        if pg["done"]:
            break
        assert pg["nextOffset"] > off
        off = pg["nextOffset"]
    assert "".join(chunks) == full_tool_text

    # 3) MessageSlice on offloaded > 64 KiB callId rawArguments reconstructs verbatim JSON losslessly!
    arg_chunks: list[str] = []
    off = 0
    while True:
        pg, enc = run_recall_message_slice(
            conversation_id=cid,
            message_index=1,
            call_id="tc_off",
            offset=off,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=16_384,
        )
        assert serialized_inner_json_bytes(enc) <= 16_384
        assert pg["mode"] == "message_slice"
        assert pg["callId"] == "tc_off"
        assert pg["artifactRef"] == arg_digest
        assert "argumentsArtifactRef" not in pg
        arg_chunks.append(pg["text"])
        if pg["done"]:
            break
        assert pg["nextOffset"] > off
        off = pg["nextOffset"]
    assert "".join(arg_chunks) == big_arg_str

    # 3b) Errored role=="tool" MessageSlice carries mode=="message_slice" and isError: True!
    err_pg, err_enc = run_recall_message_slice(
        conversation_id=cid,
        message_index=4,
        call_id=None,
        offset=0,
        limit=None,
        records=records,
        artifacts_dir=artifacts_dir,
        effective_budget=4_096,
    )
    assert serialized_inner_json_bytes(err_enc) <= 4_096
    assert err_pg["mode"] == "message_slice"
    assert err_pg["isError"] is True
    assert err_pg["callId"] == "tc_ov" and err_pg["callRef"] == "ref_ov"

    # 4) Oversized callId -> { mode: "message_slice", oversized: True, text: "", done: True, totalBytes: 2_000_000 }
    ov_pg, _ = run_recall_message_slice(
        conversation_id=cid,
        message_index=1,
        call_id="tc_ov",
        offset=0,
        limit=None,
        records=records,
        artifacts_dir=artifacts_dir,
        effective_budget=4_096,
    )
    assert ov_pg["mode"] == "message_slice"
    assert ov_pg["oversized"] is True and ov_pg["text"] == "" and ov_pg["done"] is True
    assert ov_pg["totalBytes"] == 2_000_000

    # Tight budget (effective_budget=80) in MessageSlice (non-EOF, EOF, and oversized) -> 400 budget-too-small
    for m_idx, c_id, m_off in (
        (0, None, 0),                                           # non-EOF
        (0, None, len(raw_msgs[0]["content"].encode("utf-8"))), # EOF
        (1, "tc_ov", 0),                                        # argumentsOversized
    ):
        with pytest.raises(ServiceError) as exc_s_tb:
            run_recall_message_slice(
                conversation_id=cid,
                message_index=m_idx,
                call_id=c_id,
                offset=m_off,
                limit=None,
                records=records,
                artifacts_dir=artifacts_dir,
                effective_budget=80,
            )
        assert exc_s_tb.value.status == 400 and exc_s_tb.value.code == "invalid-arguments"
        assert exc_s_tb.value.details == {"reason": "budget-too-small"}

    # 5) Multi-byte UTF-8: limit=1..3 on 4-byte emoji advances >= 1 codepoint; mid-char offset aligns cleanly
    pg_lim1, _ = run_recall_message_slice(
        conversation_id=cid,
        message_index=0,
        call_id=None,
        offset=0,
        limit=1,
        records=records,
        artifacts_dir=artifacts_dir,
        effective_budget=4_096,
    )
    assert pg_lim1["text"] == "🚀"
    assert pg_lim1["nextOffset"] == 4
    assert pg_lim1["done"] is False

    # Mid-character offset 1 inside 4-byte 🚀 aligns forward to next character boundary (4 -> 😀)
    pg_mid, _ = run_recall_message_slice(
        conversation_id=cid,
        message_index=0,
        call_id=None,
        offset=1,
        limit=4,
        records=records,
        artifacts_dir=artifacts_dir,
        effective_budget=4_096,
    )
    assert pg_mid["text"] == "😀"
    assert pg_mid["offset"] == 4

    # 6) offset > totalBytes -> 400; missing/system message or unknown callId -> 404
    with pytest.raises(ServiceError) as exc_oob:
        run_recall_message_slice(
            conversation_id=cid,
            message_index=0,
            call_id=None,
            offset=9_999,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=4_096,
        )
    assert exc_oob.value.status == 400 and exc_oob.value.code == "invalid-arguments"

    records[f"conv:{cid}:msg:99"] = {"index": 99, "role": "system", "content": "secret"}
    for bad_idx, bad_cid in ((99, None), (1234, None), (1, "missing_call"), (0, "tc_p1")):
        with pytest.raises(ServiceError) as exc_404:
            run_recall_message_slice(
                conversation_id=cid,
                message_index=bad_idx,
                call_id=bad_cid,
                offset=0,
                limit=None,
                records=records,
                artifacts_dir=artifacts_dir,
                effective_budget=4_096,
            )
        assert exc_404.value.status == 404 and exc_404.value.code == "recall-not-found"

    # 7) Artifact security: tampered SHA-256, symlink, and missing file -> 503 artifact-unavailable
    orig_bytes = p1_path.read_bytes()
    p1_path.write_bytes(b"CORRUPT" + orig_bytes[7:])
    with pytest.raises(ServiceError) as exc_corrupt:
        run_recall_message_slice(
            conversation_id=cid,
            message_index=2,
            call_id=None,
            offset=0,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=4_096,
        )
    assert exc_corrupt.value.status == 503 and exc_corrupt.value.code == "artifact-unavailable"

    real_elsewhere = tmp_path / "outside.json"
    real_elsewhere.write_bytes(orig_bytes)
    p1_path.unlink()
    os.symlink(real_elsewhere, p1_path)
    with pytest.raises(ServiceError) as exc_sym:
        run_recall_message_slice(
            conversation_id=cid,
            message_index=2,
            call_id=None,
            offset=0,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=4_096,
        )
    assert exc_sym.value.status == 503 and exc_sym.value.code == "artifact-unavailable"

    p1_path.unlink()
    with pytest.raises(ServiceError) as exc_miss:
        run_recall_message_slice(
            conversation_id=cid,
            message_index=2,
            call_id=None,
            offset=0,
            limit=None,
            records=records,
            artifacts_dir=artifacts_dir,
            effective_budget=4_096,
        )
    assert exc_miss.value.status == 503 and exc_miss.value.code == "artifact-unavailable"


# ==============================================================================
# 8. End-to-End Session Flow: Compaction + <unit_spine> + Parallel recall_context
#    Batch (Search + Range + MessageSlice) with Zero Extra LLM Calls & Zero p1. Overflow
# ==============================================================================


def test_v2_0_0_end_to_end_session_spine_and_3mode_parallel_recall(tmp_path: Path) -> None:
    async def run() -> None:
        observed_requests: list[dict[str, Any]] = []
        big_fact = "UNIQUE_ORION_SECRET_42_" + ("Z" * 12_000)

        def script(req: dict[str, Any]) -> dict[str, Any]:
            observed_requests.append(req)
            msgs = req["payload"]["messages"]
            last = str(msgs[-1].get("content") or "")
            if "<selective_compaction_instructions>" in last:
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Discussed Orion secret", "preservedRefs": ["ORION-42"]},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            if last == "RUN_3MODE_BATCH":
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "rc_s", "name": "recall_context", "arguments": json.dumps({"query": "UNIQUE_ORION_SECRET_42"})},
                        {"id": "rc_r", "name": "recall_context", "arguments": json.dumps({"startUnitId": "u_1", "endUnitId": "u_2"})},
                        {"id": "rc_m", "name": "recall_context", "arguments": json.dumps({"messageIndex": 0, "offset": 0, "limit": 64})},
                    ],
                }
            if msgs[-1].get("role") == "tool":
                return {"text": "all-3-modes-ok", "stop": "stop"}
            return {"text": "ACK_" + ("K" * 1_500), "stop": "stop"}

        prof = define_profile(
            id="main",
            instructions="E2E recall v2",
            models={"default": "prov/fast"},
            context={
                "compaction": {},
                "recall": {"maxPageBytes": 4_096, "spineMaxBytes": 2_048},
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path / "e2e",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit(big_fact)
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("Keep recent turn")
            await sess.when_idle(timeout_s=5.0)

            cv = await sess.compact("main")
            assert cv is not None
            assert isinstance(cv["entries"][0]["unitRanges"], list)
            assert [u["unitId"] for u in cv["entries"][0]["unitRanges"]] == ["u_1", "u_2"]

            # Execute parallel 3-mode recall_context batch
            pre_reqs = len(observed_requests)
            await sess.submit("RUN_3MODE_BATCH")
            await sess.when_idle(timeout_s=5.0)
            assert sess.turns("main")[-1]["status"] == "completed"
            assert sess.turns("main")[-1]["output"] == "all-3-modes-ok"

            # Strictly 2 turn LLM requests (tool batch + final answer); ZERO recall synthesis calls!
            batch_reqs = observed_requests[pre_reqs:]
            assert len(batch_reqs) == 2

            # First request carries XML <compacted_context> with <unit_spine count="2"> AND Layer 4a <recall_context>
            sys0 = batch_reqs[0]["payload"]["messages"][0]["content"]
            assert "<recall_context>" in sys0
            anchor = next(
                m for m in batch_reqs[0]["payload"]["messages"]
                if m.get("role") == "event" and m.get("event") == "compacted_context_anchor"
            )
            assert '<compacted_context unit="c_1" units="u_1..u_2" messages="0..1" scope="replaced_history_only">' in anchor["content"]
            assert '<unit_spine count="2">' in anchor["content"]
            assert "<preserved_refs>ORION-42</preserved_refs>" in anchor["content"]

            # All 3 tool receipts succeeded, <= 4_096 B configured maxPageBytes, zero p1. continuation!
            rc_facts = [f for f in sess.tool_facts("main") if f["name"] == "recall_context"]
            assert len(rc_facts) == 3
            assert all(f["status"] == "succeeded" for f in rc_facts)
            assert all(f.get("continuation") is None for f in rc_facts)

            rc_msgs = [m for m in sess.messages("main") if m.get("role") == "tool" and m.get("name") == "recall_context"]
            assert len(rc_msgs) == 3
            for tm in rc_msgs:
                assert serialized_inner_json_bytes(tm["content"]) <= 4_096

            p_search = json.loads(rc_msgs[0]["content"])
            p_range = json.loads(rc_msgs[1]["content"])
            p_slice = json.loads(rc_msgs[2]["content"])
            assert p_search["mode"] == "search" and p_search["status"] == "ok" and p_search["hits"][0]["unitId"] == "u_1"
            assert (
                p_range["mode"] == "range"
                and p_range["hasMore"] is True
                and p_range["nextStartUnitId"] == "u_2"
                and p_range["remainingUnits"] == 1
                and "returnedRange" not in p_range
                and p_range["units"][0]["unitId"] == "u_1"
            )
            assert p_slice["mode"] == "message_slice" and p_slice["text"].startswith("UNIQUE_ORION_SECRET_42_")
            assert p_slice["totalBytes"] == len(big_fact.encode("utf-8"))

            # Verify live context() projection agrees with schema v8 & spine
            ctx = sess.context("main")
            assert ctx["compaction"]["generation"] == 1
            assert ctx["closedUnits"][0]["unitId"] == "c_1"

            # Verify update_surface detects recall changes vs normalized defaults
            p_def_eq = define_profile(
                id="main",
                instructions="E2E recall v2",
                models={"default": "prov/fast"},
                context={"compaction": {}, "recall": {"maxPageBytes": 4_096, "spineMaxBytes": 2_048}},
            )
            res_same = await srv.update_surface(profiles=[p_def_eq])
            assert res_same["changed"] is False

            p_changed = define_profile(
                id="main",
                instructions="E2E recall v2",
                models={"default": "prov/fast"},
                context={"compaction": {}, "recall": {"maxPageBytes": 8_192, "spineMaxBytes": 2_048}},
            )
            res_diff = await srv.update_surface(profiles=[p_changed])
            assert res_diff["changed"] is True

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_v2_0_0_end_to_end_session_rewind_and_recompact_stale_cursor(tmp_path: Path) -> None:
    """Real Session timeline rewind before watermark (+ RawTail AND + recompact past watermark) -> stale-cursor."""
    async def run() -> None:
        captured: dict[str, Any] = {"cursor": None}

        def script(req: dict[str, Any]) -> dict[str, Any]:
            msgs = req["payload"]["messages"]
            last = str(msgs[-1].get("content") or "")
            if "<selective_compaction_instructions>" in last:
                # Compact u_1..u_4 and keep u_5..u_6 so watermark = msg 3
                return {
                    "text": json.dumps({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_4", "summary": "Archived branch history", "preservedRefs": None},
                            {"action": "keep", "startUnitId": "u_5", "endUnitId": "u_6", "summary": None, "preservedRefs": None},
                        ]
                    }),
                    "stop": "stop",
                }
            if last == "GET_CURSOR":
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "c_p1", "name": "recall_context", "arguments": json.dumps({"query": "*", "limit": 1})},
                    ],
                }
            if last.startswith("USE_STALE_CURSOR"):
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": f"c_st_{last}", "name": "recall_context", "arguments": json.dumps({"query": "*", "cursor": captured["cursor"], "limit": 1})},
                    ],
                }
            if msgs[-1].get("role") == "tool":
                return {"text": "tool-done", "stop": "stop"}
            return {"text": "REPLY_" + last + "_" + ("R" * 800), "stop": "stop"}

        prof = define_profile(id="main", instructions="Rewind cursor test", models={"default": "prov/fast"}, context={"compaction": {}})
        srv = create_agent_server(
            data_dir=tmp_path / "rw_stale",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol(script),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            # Turn 1 (msgs 0..1)
            await sess.submit("BRANCH_A_T1 " + ("A" * 800))
            await sess.when_idle(timeout_s=5.0)
            pt_after_t1 = sess.list_safe_points()["items"][-1]["pointId"]

            # Turn 2 (msgs 2..3) & Turn 3 (msgs 4..5)
            await sess.submit("BRANCH_A_T2 " + ("B" * 800))
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("BRANCH_A_T3")
            await sess.when_idle(timeout_s=5.0)

            cv1 = await sess.compact("main")
            assert cv1 is not None and cv1["entries"][0]["endMsgIndex"] == 3

            # Capture 5-part watermark cursor pinned to Branch A msg 3 (wmTag11 of BRANCH_A_T2 reply)
            await sess.submit("GET_CURSOR")
            await sess.when_idle(timeout_s=5.0)
            rc_p1 = [m for m in sess.messages("main") if m.get("role") == "tool" and m.get("name") == "recall_context"][-1]
            p1_obj = json.loads(rc_p1["content"])
            assert p1_obj["status"] == "ok" and p1_obj["hasMore"] is True
            captured["cursor"] = p1_obj["nextCursor"]
            assert len(captured["cursor"].split(".")) == 5

            # Rewind BEFORE watermark (back to after Turn 1, msgs 0..1)
            await sess.rewind(point_id=pt_after_t1)

            # New Branch B turns replacing msgs 2..5 (NO compaction yet -> watermark 3 is in RawTail!)
            await sess.submit("BRANCH_B_T2 " + ("X" * 800))
            await sess.when_idle(timeout_s=5.0)
            await sess.submit("BRANCH_B_T3")
            await sess.when_idle(timeout_s=5.0)

            # Direct check on Branch B (uncompacted RawTail past watermark 3) -> stale-cursor!
            raw_b_tail = sess.messages("main")
            with pytest.raises(ServiceError) as exc_b_tail:
                run_recall_search(
                    conversation_id="main",
                    query="*",
                    cursor=captured["cursor"],
                    limit=1,
                    raw_messages=raw_b_tail,
                    compaction_view=None,
                    records={f"conv:main:msg:{m['index']}": m for m in raw_b_tail},
                    effective_budget=16_384,
                )
            assert exc_b_tail.value.status == 400
            assert exc_b_tail.value.details == {"field": "cursor", "reason": "stale-cursor"}

            # Now compact Branch B so msg 3 IS covered by a compact entry, but with DIFFERENT wmTag11 lineage!
            cv_b = await sess.compact("main")
            assert cv_b is not None and cv_b["entries"][0]["endMsgIndex"] == 3

            # End-to-end tool call through Session with old cursor on recompacted Branch B -> 400 stale-cursor!
            await sess.submit("USE_STALE_CURSOR_B")
            await sess.when_idle(timeout_s=5.0)
            stale_fact = [f for f in sess.tool_facts("main") if f["name"] == "recall_context"][-1]
            assert stale_fact["status"] == "failed"
            assert stale_fact["error"]["code"] == "invalid-arguments"
            assert stale_fact["error"]["details"] == {"field": "cursor", "reason": "stale-cursor"}

            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())
