"""v1.2.0 (session-service@1.2.0) WatchStream decoupling, causal-barrier delta coalescing, and bounded configuration tests.

Covers all 14 cross-language verification scenarios:
  1. Public exports, constants, frozen dataclasses, and 1.1.x backward-compatible defaults.
  2. create_agent_server(..., watch=...) validation matrix and zero disk/lock/SkillLoader side effects.
  3. Session.watch & ConversationHandle.watch validation matrix and 503 -> 400 -> 404 check order.
  4. Uniform snapshot filtering (skips project_watch_snapshot) and 404 conversation-not-found invariant.
  5. Background orchestrator exclude_types=["delta"] under 4-conversation streaming storm + mid-stream retry hadDelta invariance.
  6. Lock-free active_type_mask refcounts, zero-allocation delta/commit fast-path, and single lazy _event_bytes computation.
  7. Two-level precedence (subscription ?? serverDefault ?? sdkDefault) & explicit coalesce_deltas=False override.
  8. Lossless per-conversation-stream causal-barrier delta coalescing across 4 concurrent interleaved sub-agents.
  9. Coalescing 6-tuple strictness, per-conversation & session-wide barrier invalidation, delivered immutability, and ineligible deltas.
 10. Exact O(chunk) UTF-8 JSON byte accounting (ASCII/escapes/CJK/emoji/sequence digit crossings) & pre-mutation maxQueueBytes overflow.
 11. Frame-0 snapshot unconditional enqueue & uniform lastCommitSeq delivery invariance.
 12. Latched 503 slow-observer survives subsequent Session.close() / WatchHub.close() + clean re-subscription.
 13. ConversationHandle.watch(...) scope isolation, filtering, coalescing, and closed-session handling.
 14. Zero persistence / implementationHash v7 drift across watch config changes & unaffected by update_surface.
"""

from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError
import json
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

import solaris_agent
from solaris_agent import (
    DEFAULT_WATCH_QUEUE_BYTES,
    DEFAULT_WATCH_QUEUE_ITEMS,
    MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    MIN_WATCH_QUEUE_BYTES,
    MIN_WATCH_QUEUE_ITEMS,
    WATCH_EVENT_TYPES,
    ModelError,
    ServiceError,
    WatchOptions,
    WatchServerOptions,
    WatchStream,
    create_agent_server,
    create_skill_loader,
    define_profile,
    define_tool,
)
import solaris_agent.observation as obs_mod
import solaris_agent.observation.watch as watch_mod
import solaris_agent.session.session as session_mod
from solaris_agent.observation.watch import (
    MAX_WATCH_QUEUE_BYTES,
    MAX_WATCH_QUEUE_ITEMS,
    WatchHub,
    _event_bytes,
)

from .helpers import DEFAULT_PROVIDER, MockProtocol


async def _drain_buffered(stream: WatchStream) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    while stream._queue:
        out.append(await stream.__anext__())
    return out


def _make_delta(
    cid: str,
    text: str,
    seq: int,
    *,
    turn_id: Any = "t1",
    request_ref: str = "req-1",
    attempt: Any = 1,
    kind: str = "text",
    block_index: Any = 0,
    include_turn_id: bool = True,
    include_sequence: bool = True,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    ev: dict[str, Any] = {
        "type": "delta",
        "conversationId": cid,
        "requestRef": request_ref,
        "attempt": attempt,
        "kind": kind,
        "blockIndex": block_index,
        "text": text,
    }
    if include_turn_id:
        ev["turnId"] = turn_id
    if include_sequence:
        ev["sequence"] = seq
    if extra:
        ev.update(extra)
    return ev


def _materialized_queue_bytes(stream: WatchStream) -> int:
    total = 0
    for item in stream._queue:
        ev = dict(item.event)
        if item.text_chunks is not None:
            ev["text"] = "".join(item.text_chunks)
        total += _event_bytes(ev)
    return total


# ==============================================================================
# Scenario 1: Public Exports, Constants, Frozen Dataclasses & 1.1.x Defaults
# ==============================================================================


def test_s01_public_exports_constants_dataclasses_and_defaults(tmp_path: Path) -> None:
    expected_types = (
        "snapshot",
        "activity",
        "delta",
        "turn_started",
        "turn_completed",
        "turn_failed",
        "turn_cancelled",
        "conversation_state",
        "conversation_binding",
        "tool",
        "usage",
        "attempt_retry",
        "tool_progress",
        "interaction",
        "task_board",
        "compaction_started",
        "compaction_settled",
        "tools_changed",
        "skills_changed",
    )
    assert WATCH_EVENT_TYPES == expected_types
    assert len(WATCH_EVENT_TYPES) == 19
    assert len(set(WATCH_EVENT_TYPES)) == 19

    assert DEFAULT_WATCH_QUEUE_ITEMS == 128
    assert MIN_WATCH_QUEUE_ITEMS == 1
    assert MAX_CONFIGURED_WATCH_QUEUE_ITEMS == 16_384
    assert DEFAULT_WATCH_QUEUE_BYTES == 1_048_576
    assert MIN_WATCH_QUEUE_BYTES == 1_024
    assert MAX_CONFIGURED_WATCH_QUEUE_BYTES == 67_108_864
    assert MAX_WATCH_QUEUE_ITEMS == 128
    assert MAX_WATCH_QUEUE_BYTES == 1_048_576

    for sym in (
        "WATCH_EVENT_TYPES",
        "DEFAULT_WATCH_QUEUE_ITEMS",
        "MIN_WATCH_QUEUE_ITEMS",
        "MAX_CONFIGURED_WATCH_QUEUE_ITEMS",
        "DEFAULT_WATCH_QUEUE_BYTES",
        "MIN_WATCH_QUEUE_BYTES",
        "MAX_CONFIGURED_WATCH_QUEUE_BYTES",
        "WatchServerOptions",
        "WatchOptions",
        "WatchStream",
    ):
        assert sym in solaris_agent.__all__
        assert hasattr(solaris_agent, sym)
        assert hasattr(obs_mod, sym)
        assert getattr(solaris_agent, sym) is getattr(obs_mod, sym)

    srv_opts = WatchServerOptions()
    assert srv_opts.max_queue_items == 128
    assert srv_opts.max_queue_bytes == 1_048_576
    assert srv_opts.coalesce_deltas is False
    with pytest.raises(FrozenInstanceError):
        srv_opts.max_queue_items = 64  # type: ignore[misc]

    sub_opts = WatchOptions()
    assert sub_opts.conversation_id is None
    assert sub_opts.include_types is None
    assert sub_opts.exclude_types is None
    assert sub_opts.max_queue_items is None
    assert sub_opts.max_queue_bytes is None
    assert sub_opts.coalesce_deltas is None
    with pytest.raises(FrozenInstanceError):
        sub_opts.coalesce_deltas = True  # type: ignore[misc]

    async def run() -> None:
        prof = define_profile(id="main", instructions="s1", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "hi", "stop": "stop"}]),
        )
        try:
            assert srv.watch == WatchServerOptions()
            sess = await srv.create_session(profile_id="main")
            try:
                w_all = sess.watch()
                w_main = sess.watch(conversation_id="main")
                assert isinstance(w_all, WatchStream)
                assert isinstance(w_main, WatchStream)
                assert w_all._max_items == 128
                assert w_all._max_bytes == 1_048_576
                assert w_all._coalesce_deltas is False
                assert w_main.conversation_id == "main"
                snap_all = await anext(w_all)
                snap_main = await anext(w_main)
                assert snap_all["type"] == "snapshot"
                assert snap_main["type"] == "snapshot"
                assert [c["conversationId"] for c in snap_main["conversations"]] == ["main"]
                await w_all.aclose()
                await w_main.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 2: Server-Level Watch Config Validation & Zero Disk/Lock/Loader Side Effects
# ==============================================================================


def test_s02_server_watch_config_validation_and_zero_side_effects(tmp_path: Path) -> None:
    prof = define_profile(id="main", instructions="s2", models={"default": "prov/fast"})
    loader = create_skill_loader(roots=[])

    bad_cases: list[tuple[Any, dict[str, Any]]] = [
        (123, {"field": "watch"}),
        ("fast", {"field": "watch"}),
        ([], {"field": "watch"}),
        ({"includeTypes": ["delta"]}, {"field": "watch", "unknownFields": ["includeTypes"]}),
        ({"excludeTypes": ["delta"]}, {"field": "watch", "unknownFields": ["excludeTypes"]}),
        ({"conversationId": "main"}, {"field": "watch", "unknownFields": ["conversationId"]}),
        ({"foo": 1, "bar": 2}, {"field": "watch", "unknownFields": ["bar", "foo"]}),
        ({"maxQueueItems": 10, "max_queue_items": 10}, {"field": "watch.maxQueueItems"}),
        ({"maxQueueBytes": 2048, "max_queue_bytes": 2048}, {"field": "watch.maxQueueBytes"}),
        ({"coalesceDeltas": True, "coalesce_deltas": True}, {"field": "watch.coalesceDeltas"}),
        ({"maxQueueItems": 0}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": -5}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": 16_385}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": True}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": False}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": 1.5}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": "128"}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ({"maxQueueItems": None}, {"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        (
            WatchServerOptions(max_queue_items=True),  # type: ignore[arg-type]
            {"field": "watch.maxQueueItems", "min": 1, "max": 16_384},
        ),
        ({"maxQueueBytes": 1_023}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"maxQueueBytes": 0}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"maxQueueBytes": 67_108_865}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"maxQueueBytes": True}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"maxQueueBytes": 2048.0}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"maxQueueBytes": None}, {"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ({"coalesceDeltas": 1}, {"field": "watch.coalesceDeltas"}),
        ({"coalesceDeltas": 0}, {"field": "watch.coalesceDeltas"}),
        ({"coalesceDeltas": "true"}, {"field": "watch.coalesceDeltas"}),
        ({"coalesceDeltas": None}, {"field": "watch.coalesceDeltas"}),
        (WatchServerOptions(coalesce_deltas=1), {"field": "watch.coalesceDeltas"}),  # type: ignore[arg-type]
    ]

    untouched_dir = tmp_path / "never_created"
    for bad_watch, expected_details in bad_cases:
        with pytest.raises(ServiceError) as exc:
            create_agent_server(
                data_dir=untouched_dir,
                profiles=[prof],
                providers=[DEFAULT_PROVIDER],
                skill_loader=loader,
                watch=bad_watch,
            )
        assert exc.value.code == "invalid-server-config", f"failed for {bad_watch!r}"
        assert exc.value.status == 400
        assert exc.value.details == expected_details, f"mismatch for {bad_watch!r}: {exc.value.details}"
        assert not untouched_dir.exists(), f"disk touched for invalid watch={bad_watch!r}"

    # SkillLoader must still be unbound and usable on valid boundary configurations!
    async def run_valid() -> None:
        s_min = create_agent_server(
            data_dir=tmp_path / "min_cfg",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            skill_loader=loader,
            watch={"maxQueueItems": 1, "maxQueueBytes": 1_024, "coalesceDeltas": True},
        )
        try:
            assert s_min.watch == WatchServerOptions(
                max_queue_items=1, max_queue_bytes=1_024, coalesce_deltas=True
            )
        finally:
            await s_min.close()

        s_max = create_agent_server(
            data_dir=tmp_path / "max_cfg",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            watch={"max_queue_items": 16_384, "max_queue_bytes": 67_108_864, "coalesce_deltas": False},
        )
        try:
            assert s_max.watch == WatchServerOptions(
                max_queue_items=16_384, max_queue_bytes=67_108_864, coalesce_deltas=False
            )
        finally:
            await s_max.close()

        s_empty = create_agent_server(
            data_dir=tmp_path / "empty_cfg",
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            watch={},
        )
        try:
            assert s_empty.watch == WatchServerOptions()
        finally:
            await s_empty.close()

        await loader.close()

    asyncio.run(run_valid())


# ==============================================================================
# Scenario 3: Per-Subscription Validation Matrix & 503 -> 400 -> 404 Check Order
# ==============================================================================


def test_s03_subscription_validation_matrix_and_check_order(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="s3", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            main_handle = sess.conversations.foreground()

            # Invalid options type
            for bad_opt in (123, "delta", ["delta"], True):
                with pytest.raises(ServiceError) as exc:
                    sess.watch(bad_opt)  # type: ignore[arg-type]
                assert exc.value.code == "invalid-input" and exc.value.status == 400
                assert exc.value.details == {"field": "options"}

            # Unknown keys
            with pytest.raises(ServiceError) as exc:
                sess.watch({"unknownA": 1, "unknownB": 2})
            assert exc.value.code == "invalid-input" and exc.value.status == 400
            assert exc.value.details == {"unknownFields": ["unknownA", "unknownB"]}

            # Duplicate snake/camel pairs
            for snake, camel, val in (
                ("conversation_id", "conversationId", "main"),
                ("include_types", "includeTypes", ["delta"]),
                ("exclude_types", "excludeTypes", ["delta"]),
                ("max_queue_items", "maxQueueItems", 16),
                ("max_queue_bytes", "maxQueueBytes", 4096),
                ("coalesce_deltas", "coalesceDeltas", True),
            ):
                with pytest.raises(ServiceError) as exc:
                    sess.watch({snake: val, camel: val})
                assert exc.value.code == "invalid-input" and exc.value.details == {"field": camel}

            # Reject bare str / bytes / bytearray / dict / int for include_types & exclude_types
            for bad_seq in ("delta", b"delta", bytearray(b"delta"), {"delta": True}, 42):
                with pytest.raises(ServiceError) as exc_i:
                    sess.watch(include_types=bad_seq)  # type: ignore[arg-type]
                assert exc_i.value.code == "invalid-input" and exc_i.value.details == {"field": "includeTypes"}
                with pytest.raises(ServiceError) as exc_e:
                    sess.watch(exclude_types=bad_seq)  # type: ignore[arg-type]
                assert exc_e.value.code == "invalid-input" and exc_e.value.details == {"field": "excludeTypes"}

            # Empty include_types
            with pytest.raises(ServiceError) as exc:
                sess.watch(include_types=[])
            assert exc.value.code == "invalid-input"
            assert exc.value.details == {"field": "includeTypes", "reason": "empty"}

            # Mutual exclusion (same dict, WatchOptions, kwargs, and split options + kwarg)
            for call in (
                lambda: sess.watch({"includeTypes": ["delta"], "excludeTypes": ["tool"]}),
                lambda: sess.watch(WatchOptions(include_types=["delta"], exclude_types=["tool"])),
                lambda: sess.watch(include_types=["delta"], exclude_types=["tool"]),
                lambda: sess.watch(WatchOptions(include_types=["delta"]), exclude_types=["tool"]),
                lambda: sess.watch({"excludeTypes": ["tool"]}, include_types=["delta"]),
            ):
                with pytest.raises(ServiceError) as exc:
                    call()
                assert exc.value.code == "invalid-input"
                assert exc.value.details == {
                    "field": "includeTypes",
                    "reason": "mutually-exclusive-with-excludeTypes",
                }

            # Unknown event types (including non-str entries)
            for bad_type in ("not_a_type", "", "DELTA", 99, None):
                with pytest.raises(ServiceError) as exc_i:
                    sess.watch(include_types=[bad_type])  # type: ignore[list-item]
                assert exc_i.value.code == "invalid-input"
                assert exc_i.value.details == {"field": "includeTypes", "eventType": bad_type}
                with pytest.raises(ServiceError) as exc_e:
                    sess.watch(exclude_types=[bad_type])  # type: ignore[list-item]
                assert exc_e.value.code == "invalid-input"
                assert exc_e.value.details == {"field": "excludeTypes", "eventType": bad_type}

            # Exclude all 19 types (with duplicates)
            with pytest.raises(ServiceError) as exc:
                sess.watch(exclude_types=[*WATCH_EVENT_TYPES, "delta", "activity"])
            assert exc.value.code == "invalid-input"
            assert exc.value.details == {"field": "excludeTypes", "reason": "excludes-all-types"}

            # Empty exclude_types=[] is valid; "activity" alone is valid; duplicates deduplicated
            w_empty_exc = sess.watch(exclude_types=[])
            assert w_empty_exc._type_mask == (1 << 19) - 1
            await w_empty_exc.aclose()

            w_act_only = sess.watch(exclude_types=[t for t in WATCH_EVENT_TYPES if t != "activity"])
            assert w_act_only._type_mask == (1 << WATCH_EVENT_TYPES.index("activity"))
            await w_act_only.aclose()

            w_dedup = sess.watch(include_types=["activity", "delta", "delta", "activity"])
            assert w_dedup._type_mask == (
                (1 << WATCH_EVENT_TYPES.index("activity"))
                | (1 << WATCH_EVENT_TYPES.index("delta"))
            )
            await w_dedup.aclose()

            # Strict int / bool bounds on WatchOptions
            for bad_items in (0, -1, 16_385, True, False, 1.5, "10"):
                with pytest.raises(ServiceError) as exc:
                    sess.watch(max_queue_items=bad_items)  # type: ignore[arg-type]
                assert exc.value.code == "invalid-input"
                assert exc.value.details == {"field": "maxQueueItems", "min": 1, "max": 16_384}

            for bad_bytes in (1_023, 0, -1, 67_108_865, True, False, 1024.0, "2048"):
                with pytest.raises(ServiceError) as exc:
                    sess.watch(max_queue_bytes=bad_bytes)  # type: ignore[arg-type]
                assert exc.value.code == "invalid-input"
                assert exc.value.details == {"field": "maxQueueBytes", "min": 1_024, "max": 67_108_864}

            for bad_coal in (1, 0, "true", []):
                with pytest.raises(ServiceError) as exc:
                    sess.watch(coalesce_deltas=bad_coal)  # type: ignore[arg-type]
                assert exc.value.code == "invalid-input"
                assert exc.value.details == {"field": "coalesceDeltas"}

            # Non-string conversation_id -> 400 invalid-input before 404
            for bad_cid in (123, True, []):
                with pytest.raises(ServiceError) as exc:
                    sess.watch(conversation_id=bad_cid)  # type: ignore[arg-type]
                assert exc.value.code == "invalid-input"
                assert exc.value.details == {"field": "conversationId"}

            # Preserve 1.1.x parity (matches TS/Rust): conversation_id="" -> 404 conversation-not-found
            # (both with snapshot enabled and with snapshot excluded)
            for empty_call in (
                lambda: sess.watch(conversation_id=""),
                lambda: sess.watch({"conversationId": ""}),
                lambda: sess.watch(WatchOptions(conversation_id="")),
                lambda: sess.watch(conversation_id="", exclude_types=["snapshot"]),
            ):
                with pytest.raises(ServiceError) as exc:
                    empty_call()
                assert exc.value.code == "conversation-not-found" and exc.value.status == 404
                assert exc.value.details == {"conversationId": ""}

            # Invalid options + nonexistent conversation_id -> 400 BEFORE 404!
            with pytest.raises(ServiceError) as exc:
                sess.watch(conversation_id="missing", include_types=[])
            assert exc.value.code == "invalid-input"

            # ConversationHandle.watch rejects explicit conversationId / conversation_id in dict or WatchOptions
            with pytest.raises(ServiceError) as exc:
                main_handle.watch({"conversationId": "other"})
            assert exc.value.code == "invalid-input"
            assert exc.value.details == {"unknownFields": ["conversationId"]}

            with pytest.raises(ServiceError) as exc:
                main_handle.watch({"conversation_id": "main"})
            assert exc.value.code == "invalid-input"
            assert exc.value.details == {"unknownFields": ["conversation_id"]}

            with pytest.raises(ServiceError) as exc:
                main_handle.watch(WatchOptions(conversation_id="main"))
            assert exc.value.code == "invalid-input"
            assert exc.value.details == {"field": "conversationId"}

            # Closed session -> 503 session-closed BEFORE 400 invalid-input!
            await sess.close()
            with pytest.raises(ServiceError) as exc:
                sess.watch(include_types=[])
            assert exc.value.code == "session-closed" and exc.value.status == 503

            with pytest.raises(ServiceError) as exc:
                main_handle.watch({"conversationId": "other"})
            assert exc.value.code == "session-closed" and exc.value.status == 503
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 4: Uniform snapshot Filtering & 404 conversation-not-found Invariant
# ==============================================================================


def test_s04_uniform_snapshot_filtering_and_404_invariant(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="s4", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "done", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                with mock.patch.object(
                    session_mod,
                    "project_watch_snapshot",
                    wraps=session_mod.project_watch_snapshot,
                ) as snap_spy:
                    # 1) exclude_types=["snapshot"] skips snapshot projection & frame 0
                    w_no_snap = sess.watch(exclude_types=["snapshot"])
                    assert snap_spy.call_count == 0
                    assert len(w_no_snap._queue) == 0

                    # 2) include_types=["turn_completed"] skips snapshot projection & frame 0
                    w_only_done = sess.watch(include_types=["turn_completed"])
                    assert snap_spy.call_count == 0
                    assert len(w_only_done._queue) == 0

                    # 3) Explicit missing conversation_id STILL raises 404 while skipping snapshot projection!
                    with pytest.raises(ServiceError) as exc:
                        sess.watch(conversation_id="does-not-exist", exclude_types=["snapshot"])
                    assert exc.value.code == "conversation-not-found" and exc.value.status == 404
                    assert exc.value.details == {"conversationId": "does-not-exist"}
                    assert snap_spy.call_count == 0

                    # 4) Subscribing with snapshot allowed DOES project snapshot
                    w_with_snap = sess.watch(include_types=["snapshot", "turn_completed"])
                    assert snap_spy.call_count == 1
                    assert len(w_with_snap._queue) == 1

                await sess.submit("hello")
                await sess.when_idle(timeout_s=5.0)

                evs_no_snap = await _drain_buffered(w_no_snap)
                evs_only_done = await _drain_buffered(w_only_done)
                evs_with_snap = await _drain_buffered(w_with_snap)

                assert all(e["type"] != "snapshot" for e in evs_no_snap)
                assert any(e["type"] == "turn_completed" for e in evs_no_snap)
                assert [e["type"] for e in evs_only_done] == ["turn_completed"]
                assert [e["type"] for e in evs_with_snap] == ["snapshot", "turn_completed"]

                await w_no_snap.aclose()
                await w_only_done.aclose()
                await w_with_snap.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 5: Exclude delta Under Multi-Sub-Agent Storm + Mid-Stream Retry hadDelta Invariance
# ==============================================================================


def test_s05_exclude_delta_multi_subagent_storm_and_had_delta_invariance(tmp_path: Path) -> None:
    class StormAndRetryProtocol:
        def __init__(self, *, chunks_per_conv: int = 220) -> None:
            self._chunks = chunks_per_conv
            self._calls: dict[str, int] = {}

        async def stream(self, req: dict[str, Any]):
            # Identify conversation from the user message text
            user_text = ""
            for m in req["payload"]["messages"]:
                if m.get("role") == "user":
                    c = m.get("content")
                    user_text = c if isinstance(c, str) else str(c)
            n = self._calls.get(user_text, 0) + 1
            self._calls[user_text] = n

            if user_text == "retry-target" and n == 1:
                for i in range(50):
                    yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": f"p{i}"}
                yield {"type": "usage", "usage": {"input": 10}, "finalFields": ["input"]}
                raise ModelError(
                    "transport",
                    retryable=True,
                    details={"transport": {"source": "stream-read-exception", "elapsedMs": 5, "bytes": 64}},
                )

            out_parts: list[str] = []
            for i in range(self._chunks):
                chunk = f"{user_text}:{i}|"
                out_parts.append(chunk)
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": chunk}
                if i % 40 == 0:
                    await asyncio.sleep(0)
            full = "".join(out_parts)
            yield {
                "type": "result",
                "text": full,
                "blocks": [{"type": "text", "text": full}],
                "stop": "stop",
                "usage": {"input": 25, "output": 15},
                "finalFields": ["input", "output"],
            }

    async def run() -> None:
        # Part A: retryOnMidStream=True with exclude_types=["delta"] across 4 concurrent conversations
        prof_retry = define_profile(
            id="orch",
            instructions="orchestrator",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["orch"], "maxDepth": 2, "maxOpenChildren": 8},
            limits={
                "modelRetry": {
                    "maxAttempts": 2,
                    "initialDelayMs": 0,
                    "maxDelayMs": 0,
                    "retryOnMidStream": True,
                }
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path / "part_a",
            profiles=[prof_retry],
            providers=[DEFAULT_PROVIDER],
            protocol=StormAndRetryProtocol(chunks_per_conv=220),
        )
        try:
            sess = await srv.create_session(profile_id="orch")
            try:
                c1 = await sess.create_conversation(profile_id="orch", parent_id="main", conversation_id="sub1")
                c2 = await sess.create_conversation(profile_id="orch", parent_id="main", conversation_id="sub2")
                c3 = await sess.create_conversation(profile_id="orch", parent_id="main", conversation_id="sub3")

                # Default 128-item queue, excluding delta — 930+ deltas generated across 4 conversations!
                w_orch = sess.watch(exclude_types=["delta"])
                assert not sess.has_watch_subscribers_for("delta")

                await asyncio.gather(
                    sess.submit("retry-target"),
                    c1.submit("worker-1"),
                    c2.submit("worker-2"),
                    c3.submit("worker-3"),
                )
                await sess.when_idle(timeout_s=10.0)

                evs = await _drain_buffered(w_orch)
                await w_orch.aclose()

                assert evs[0]["type"] == "snapshot"
                assert not any(e["type"] == "delta" for e in evs)
                retry_evs = [e for e in evs if e["type"] == "attempt_retry"]
                assert len(retry_evs) == 1
                assert retry_evs[0]["conversationId"] == "main"
                assert retry_evs[0]["hadDelta"] is True
                assert retry_evs[0]["failedAttempt"] == 1
                assert retry_evs[0]["nextAttempt"] == 2

                completed_cids = {e["conversationId"] for e in evs if e["type"] == "turn_completed"}
                assert completed_cids == {"main", "sub1", "sub2", "sub3"}
                assert len([e for e in evs if e["type"] == "usage"]) >= 5
            finally:
                await sess.close()
        finally:
            await srv.close()

        # Part B: retryOnMidStream=False with ZERO watch subscribers STILL respects had_delta=True (no retry!)
        prof_no_mid = define_profile(
            id="nomid",
            instructions="no mid-stream retry",
            models={"default": "prov/fast"},
            limits={
                "modelRetry": {
                    "maxAttempts": 3,
                    "initialDelayMs": 0,
                    "maxDelayMs": 0,
                    "retryOnMidStream": False,
                }
            },
        )
        proto_b = StormAndRetryProtocol(chunks_per_conv=5)
        srv_b = create_agent_server(
            data_dir=tmp_path / "part_b",
            profiles=[prof_no_mid],
            providers=[DEFAULT_PROVIDER],
            protocol=proto_b,
        )
        try:
            sess_b = await srv_b.create_session(profile_id="nomid")
            try:
                assert not sess_b.has_watch_subscribers()
                await sess_b.submit("retry-target")
                await sess_b.when_idle(timeout_s=5.0)
                turn = sess_b.turns("main")[-1]
                assert turn["status"] == "failed"
                assert turn["code"] == "transport"
                assert proto_b._calls["retry-target"] == 1
            finally:
                await sess_b.close()
        finally:
            await srv_b.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 6: Lock-Free active_type_mask Refcounts, Fast-Path & Single _event_bytes
# ==============================================================================


def test_s06_active_type_mask_refcounts_fast_path_and_single_event_bytes(tmp_path: Path) -> None:
    async def run() -> None:
        # Part A: Unit-level WatchHub refcounts, overflow decrement, double-close safety, lazy _event_bytes
        hub = WatchHub()
        assert not hub.has_subscribers()
        assert hub.active_type_mask == 0
        assert not hub.has_subscribers_for("delta")

        delta_bit = 1 << WATCH_EVENT_TYPES.index("delta")
        tool_bit = 1 << WATCH_EVENT_TYPES.index("tool")
        done_bit = 1 << WATCH_EVENT_TYPES.index("turn_completed")

        s1 = hub.subscribe(None, type_mask=delta_bit | done_bit, max_items=2)
        s2 = hub.subscribe(None, type_mask=tool_bit | done_bit, max_items=10)
        s3 = hub.subscribe(None, type_mask=done_bit, max_items=10, conversation_id="c1")
        s4 = hub.subscribe(None, type_mask=done_bit, max_items=10, conversation_id="c2")
        s_coal = hub.subscribe(None, type_mask=delta_bit, max_items=10, coalesce_deltas=True)

        assert hub.has_subscribers()
        assert hub.has_subscribers_for("delta")
        assert hub.has_subscribers_for("tool")
        assert hub.has_subscribers_for("turn_completed")
        assert not hub.has_subscribers_for("usage")

        with mock.patch.object(watch_mod, "_event_bytes", wraps=_event_bytes) as size_spy:
            # Unsubscribed type -> 0 _event_bytes calls
            hub.emit({"type": "usage", "conversationId": "c1", "commitSeq": 1})
            assert size_spy.call_count == 0

            # Event matching 3 non-coalescing streams (s1, s2, s3) and skipped by s4/s_coal -> EXACTLY 1 _event_bytes call!
            hub.emit({"type": "turn_completed", "conversationId": "c1", "commitSeq": 2, "turnId": "t1"})
            assert size_spy.call_count == 1

            # Matching 0 streams due to conversation_id mismatch -> 0 _event_bytes calls!
            size_spy.reset_mock()
            s3_only = WatchHub()
            st_c1 = s3_only.subscribe(None, type_mask=done_bit, conversation_id="c1")
            s3_only.emit({"type": "turn_completed", "conversationId": "c2", "commitSeq": 3})
            assert size_spy.call_count == 0
            st_c1.close()

            # Coalesced delta hit -> 0 _event_bytes calls on s_coal!
            s_coal_hub = WatchHub()
            sc = s_coal_hub.subscribe(None, type_mask=delta_bit, coalesce_deltas=True)
            size_spy.reset_mock()
            s_coal_hub.emit(_make_delta("c1", "a", 1))
            assert size_spy.call_count == 1
            s_coal_hub.emit(_make_delta("c1", "b", 2))
            assert size_spy.call_count == 1  # ZERO extra _event_bytes on coalesced hit!
            s_coal_hub.emit(_make_delta("c1", "c", 3))
            assert size_spy.call_count == 1
            sc.close()

        # Overflow s1 (max_items=2, already has 1 item): push 2 more matching items
        hub.emit(_make_delta("c1", "x", 1))
        hub.emit(_make_delta("c1", "y", 2))
        assert s1._closed and s1._error is not None and s1._error.code == "slow-observer"
        # s1 was removed on overflow, s_coal still wants delta
        assert hub.has_subscribers_for("delta")
        s_coal.close()
        s_coal.close()  # double close MUST NOT underflow!
        assert not hub.has_subscribers_for("delta")
        assert hub.has_subscribers_for("tool")
        assert hub.has_subscribers_for("turn_completed")

        await s2.aclose()
        assert not hub.has_subscribers_for("tool")
        assert hub.has_subscribers_for("turn_completed")

        hub.close()
        assert not hub.has_subscribers()
        assert hub.active_type_mask == 0
        assert all(c == 0 for c in hub._type_refcounts)

        # Part B: End-to-end sampling skips delta dict construction when no subscriber wants delta,
        # and commit path skips emit_commit_watch_events when zero subscribers exist.
        class DeltaProto:
            async def stream(self, _req: dict[str, Any]):
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "hello "}
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": "world"}
                yield {
                    "type": "result",
                    "text": "hello world",
                    "blocks": [{"type": "text", "text": "hello world"}],
                    "stop": "stop",
                    "usage": {"input": 5, "output": 2},
                    "finalFields": ["input", "output"],
                }

        prof = define_profile(id="main", instructions="s6", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=DeltaProto(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                # 0 subscribers -> emit_commit_watch_events NOT called, emit_watch NOT called!
                with (
                    mock.patch.object(sess, "emit_watch", wraps=sess.emit_watch) as emit_spy,
                    mock.patch.object(
                        session_mod,
                        "emit_commit_watch_events",
                        wraps=session_mod.emit_commit_watch_events,
                    ) as proj_spy,
                ):
                    await sess.submit("zero subs")
                    await sess.when_idle(timeout_s=5.0)
                    assert emit_spy.call_count == 0
                    assert proj_spy.call_count == 0

                # Subscriber excluding delta -> emit_watch NEVER called with type=="delta"!
                w_nodelta = sess.watch(exclude_types=["delta"])
                with mock.patch.object(sess, "emit_watch", wraps=sess.emit_watch) as emit_spy:
                    await sess.submit("no delta sub")
                    await sess.when_idle(timeout_s=5.0)
                    emitted_types = [call.args[0]["type"] for call in emit_spy.call_args_list]
                    assert "delta" not in emitted_types
                    assert "turn_completed" in emitted_types
                await w_nodelta.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 7: Two-Level Config Precedence & Explicit coalesce_deltas=False Override
# ==============================================================================


def test_s07_two_level_precedence_and_explicit_false_override(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="s7", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            watch={"maxQueueItems": 512, "maxQueueBytes": 4_194_304, "coalesceDeltas": True},
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                # 1) Inherit all server defaults
                w_inherit = sess.watch()
                assert w_inherit._max_items == 512
                assert w_inherit._max_bytes == 4_194_304
                assert w_inherit._coalesce_deltas is True

                # 2) Explicit False overrides server True; partial override inherits rest
                w_override_false = sess.watch(WatchOptions(max_queue_items=4, coalesce_deltas=False))
                assert w_override_false._max_items == 4
                assert w_override_false._max_bytes == 4_194_304
                assert w_override_false._coalesce_deltas is False

                # 3) Dict + kwarg merge (kwarg wins)
                w_kw_win = sess.watch(
                    {"maxQueueItems": 64, "coalesceDeltas": True},
                    max_queue_items=32,
                    coalesce_deltas=False,
                )
                assert w_kw_win._max_items == 32
                assert w_kw_win._max_bytes == 4_194_304
                assert w_kw_win._coalesce_deltas is False

                # Behavioral check: push 10 coalescable deltas -> w_inherit coalesces into 1 slot,
                # while w_override_false (max_items=4, coalesce=False) trips slow-observer!
                await anext(w_inherit)
                await anext(w_override_false)
                for i in range(1, 11):
                    sess.emit_watch(_make_delta("main", f"c{i}", i))

                inh_evs = await _drain_buffered(w_inherit)
                assert len(inh_evs) == 1
                assert inh_evs[0]["text"] == "".join(f"c{i}" for i in range(1, 11))
                assert inh_evs[0]["sequence"] == 10

                with pytest.raises(ServiceError) as exc:
                    await anext(w_override_false)
                assert exc.value.code == "slow-observer" and exc.value.status == 503

                await w_inherit.aclose()
                await w_kw_win.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 8: Lossless Coalescing Across 4 Concurrent Interleaved Sub-Agents
# ==============================================================================


def test_s08_lossless_coalescing_4_concurrent_interleaved_subagents(tmp_path: Path) -> None:
    class InterleavedMultiAgentProto:
        def __init__(self) -> None:
            self._attempts: dict[str, int] = {}

        async def stream(self, req: dict[str, Any]):
            tag = ""
            for m in req["payload"]["messages"]:
                if m.get("role") == "user":
                    tag = str(m.get("content", ""))
            att = self._attempts.get(tag, 0) + 1
            self._attempts[tag] = att

            if tag == "agent-0" and att == 1:
                for i in range(15):
                    yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": f"fail{i} "}
                    await asyncio.sleep(0)
                yield {"type": "usage", "usage": {"input": 7}, "finalFields": ["input"]}
                raise ModelError("transport", retryable=True)

            reasoning_chunks = [f"思考({tag})#{i}\n" for i in range(25)]
            text_chunks = [f"回复\"{tag}\"\\{i}🚀" for i in range(40)]
            for ch in reasoning_chunks:
                yield {"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": ch}
                await asyncio.sleep(0)
            for ch in text_chunks:
                yield {"type": "delta", "kind": "text", "blockIndex": 1, "text": ch}
                await asyncio.sleep(0)
            full_text = "".join(text_chunks)
            yield {
                "type": "result",
                "text": full_text,
                "blocks": [
                    {"type": "reasoning", "text": "".join(reasoning_chunks)},
                    {"type": "text", "text": full_text},
                ],
                "stop": "stop",
                "usage": {"input": 30, "output": 20},
                "finalFields": ["input", "output"],
            }

    async def run() -> None:
        prof = define_profile(
            id="main",
            instructions="s8",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["main"], "maxDepth": 2, "maxOpenChildren": 8},
            limits={
                "modelRetry": {
                    "maxAttempts": 2,
                    "initialDelayMs": 0,
                    "maxDelayMs": 0,
                    "retryOnMidStream": True,
                }
            },
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=InterleavedMultiAgentProto(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                c1 = await sess.create_conversation(profile_id="main", parent_id="main", conversation_id="sub1")
                c2 = await sess.create_conversation(profile_id="main", parent_id="main", conversation_id="sub2")
                c3 = await sess.create_conversation(profile_id="main", parent_id="main", conversation_id="sub3")

                # Very tight queue (36 slots) while 4 agents emit ~275 deltas + lifecycle events concurrently!
                # Pause consumption entirely until all 4 agents complete!
                w = sess.watch(
                    include_types=[
                        "snapshot",
                        "delta",
                        "usage",
                        "attempt_retry",
                        "turn_started",
                        "turn_completed",
                    ],
                    max_queue_items=36,
                    coalesce_deltas=True,
                )

                await asyncio.gather(
                    sess.submit("agent-0"),
                    c1.submit("agent-1"),
                    c2.submit("agent-2"),
                    c3.submit("agent-3"),
                )
                await sess.when_idle(timeout_s=10.0)

                evs = await _drain_buffered(w)
                await w.aclose()

                assert evs[0]["type"] == "snapshot"
                # Check per-conversation lossless concatenation and exact causal order!
                for cid, tag in (("main", "agent-0"), ("sub1", "agent-1"), ("sub2", "agent-2"), ("sub3", "agent-3")):
                    cevs = [e for e in evs if e.get("conversationId") == cid]
                    types = [e["type"] for e in cevs]
                    if cid == "main":
                        # Causal order: turn_started -> delta(att=1) -> usage(att=1) -> attempt_retry
                        #   -> delta(att=2, reasoning) -> delta(att=2, text) -> usage(att=2) -> turn_completed
                        assert types == [
                            "turn_started",
                            "delta",
                            "usage",
                            "attempt_retry",
                            "delta",
                            "delta",
                            "usage",
                            "turn_completed",
                        ]
                        d_att1 = cevs[1]
                        assert d_att1["attempt"] == 1
                        assert d_att1["text"] == "".join(f"fail{i} " for i in range(15))
                        assert d_att1["sequence"] == 15
                        assert cevs[3]["hadDelta"] is True
                        d_reason, d_text = cevs[4], cevs[5]
                        assert d_reason["attempt"] == 2 and d_text["attempt"] == 2
                    else:
                        assert types == [
                            "turn_started",
                            "delta",
                            "delta",
                            "usage",
                            "turn_completed",
                        ]
                        d_reason, d_text = cevs[1], cevs[2]

                    assert d_reason["kind"] == "reasoning" and d_reason["blockIndex"] == 0
                    assert d_reason["text"] == "".join(f"思考({tag})#{i}\n" for i in range(25))
                    assert d_reason["sequence"] == 25

                    assert d_text["kind"] == "text" and d_text["blockIndex"] == 1
                    assert d_text["text"] == "".join(f"回复\"{tag}\"\\{i}🚀" for i in range(40))
                    assert d_text["sequence"] == 65

                # Also verify coalescing check runs BEFORE max_queue_items (max_queue_items=1, 500 deltas -> 1 slot!)
                w1 = sess.watch(exclude_types=["snapshot"], max_queue_items=1, coalesce_deltas=True)
                for i in range(1, 501):
                    sess.emit_watch(_make_delta("main", "x", i))
                out1 = await _drain_buffered(w1)
                assert len(out1) == 1
                assert out1[0]["text"] == "x" * 500
                assert out1[0]["sequence"] == 500
                await w1.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 9: 6-Tuple Strictness, Causal Barriers, Delivered Immutability & Ineligible Deltas
# ==============================================================================


def test_s09_coalesce_6tuple_strictness_barriers_immutability_and_ineligible() -> None:
    async def run() -> None:
        hub = WatchHub()
        w = hub.subscribe(None, coalesce_deltas=True, max_items=64)

        # 1) Strict 6-tuple mismatches: 3-state turnId (absent vs None vs "" vs "t1"), requestRef, attempt, kind, blockIndex
        hub.emit(_make_delta("c1", "abs1", 1, include_turn_id=False))
        hub.emit(_make_delta("c1", "abs2", 2, include_turn_id=False))  # absent coalesces with absent!
        hub.emit(_make_delta("c1", "n1", 3, turn_id=None))  # explicit None != absent -> new slot!
        hub.emit(_make_delta("c1", "n2", 4, turn_id=None))  # explicit None coalesces with explicit None!
        hub.emit(_make_delta("c1", "e1", 5, turn_id=""))  # "" != None -> new slot!
        hub.emit(_make_delta("c1", "e2", 6, turn_id=""))  # "" coalesces with ""!
        hub.emit(_make_delta("c1", "t1a", 7, turn_id="t1"))  # "t1" != "" -> new slot!
        hub.emit(_make_delta("c1", "t1b", 8, turn_id="t1"))  # "t1" coalesces with "t1"!
        hub.emit(_make_delta("c1", "r2", 9, turn_id="t1", request_ref="req-2"))  # diff requestRef -> new slot
        hub.emit(_make_delta("c1", "a2", 10, turn_id="t1", request_ref="req-2", attempt=2))  # diff attempt -> new slot
        hub.emit(_make_delta("c1", "reas", 11, turn_id="t1", request_ref="req-2", attempt=2, kind="reasoning"))
        hub.emit(_make_delta("c1", "b1", 12, turn_id="t1", request_ref="req-2", attempt=2, kind="reasoning", block_index=1))

        evs = await _drain_buffered(w)
        assert [e["text"] for e in evs] == ["abs1abs2", "n1n2", "e1e2", "t1at1b", "r2", "a2", "reas", "b1"]
        assert "turnId" not in evs[0] and evs[0]["sequence"] == 2
        assert "turnId" in evs[1] and evs[1]["turnId"] is None and evs[1]["sequence"] == 4
        assert evs[2]["turnId"] == "" and evs[2]["sequence"] == 6
        assert evs[3]["turnId"] == "t1" and evs[3]["sequence"] == 8

        # 2) Popped/delivered event is NEVER mutated by subsequent matching delta!
        hub.emit(_make_delta("c1", "first", 1))
        delivered = await anext(w)
        assert delivered["text"] == "first" and delivered["sequence"] == 1
        hub.emit(_make_delta("c1", "second", 2))
        assert delivered["text"] == "first" and delivered["sequence"] == 1  # untouched!
        nxt = await anext(w)
        assert nxt["text"] == "second" and nxt["sequence"] == 2

        # 3) Per-conversation non-coalesced event clears ONLY that conversation's barrier (not sibling c2!)
        hub.emit(_make_delta("c1", "A1", 1))
        hub.emit(_make_delta("c2", "B1", 1))
        hub.emit({"type": "usage", "conversationId": "c1", "commitSeq": 5})
        hub.emit(_make_delta("c1", "A2", 2))  # MUST NOT coalesce backwards across c1 usage!
        hub.emit(_make_delta("c2", "B2", 2))  # MUST still coalesce into c2's pending delta!

        evs2 = await _drain_buffered(w)
        assert [(e["type"], e.get("conversationId"), e.get("text")) for e in evs2] == [
            ("delta", "c1", "A1"),
            ("delta", "c2", "B1B2"),
            ("usage", "c1", None),
            ("delta", "c1", "A2"),
        ]

        # 4) Session-wide event (absent / None / empty conversationId) clears ALL conversation barriers!
        for sw_ev in (
            {"type": "activity"},
            {"type": "activity", "conversationId": None},
            {"type": "activity", "conversationId": ""},
        ):
            hub.emit(_make_delta("c1", "X1", 1))
            hub.emit(_make_delta("c2", "Y1", 1))
            hub.emit(sw_ev)
            hub.emit(_make_delta("c1", "X2", 2))
            hub.emit(_make_delta("c2", "Y2", 2))
            sw_evs = await _drain_buffered(w)
            assert [(e["type"], e.get("text")) for e in sw_evs] == [
                ("delta", "X1"),
                ("delta", "Y1"),
                ("activity", None),
                ("delta", "X2"),
                ("delta", "Y2"),
            ]

        # 5) Ineligible deltas (commitSeq int or None, bool attempt, attempt=0, bool blockIndex, blockIndex=-1, empty requestRef, non-str turnId)
        ineligible = [
            _make_delta("c1", "bad1", 2, extra={"commitSeq": 9}),
            _make_delta("c1", "bad1b", 2, extra={"commitSeq": None}),
            _make_delta("c1", "bad2", 2, attempt=True),
            _make_delta("c1", "bad3", 2, attempt=0),
            _make_delta("c1", "bad4", 2, block_index=True),
            _make_delta("c1", "bad5", 2, block_index=-1),
            _make_delta("c1", "bad6", 2, request_ref=""),
            _make_delta("c1", "bad7", 2, turn_id=123),
        ]
        for bad_ev in ineligible:
            hub.emit(_make_delta("c1", "good1", 1))
            hub.emit(bad_ev)
            hub.emit(_make_delta("c1", "good2", 3))
            got = await _drain_buffered(w)
            assert [e["text"] for e in got] == ["good1", bad_ev["text"], "good2"]

        await w.aclose()
        hub.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 10: Exact UTF-8 JSON Byte Accounting & Pre-Mutation maxQueueBytes Overflow
# ==============================================================================


def test_s10_exact_utf8_json_byte_accounting_and_pre_mutation_overflow() -> None:
    async def run() -> None:
        hub = WatchHub()
        w = hub.subscribe(None, coalesce_deltas=True, max_items=16, max_bytes=65_536)

        chunks = [
            ("ascii", 1),
            ('quote"slash\\nl\ntab\tctrl\x00', 2),
            ("中文汉字测试", 9),
            ("cross-10🚀🔥", 10),
            ("more\r\b\f", 99),
            ("cross-100✨", 100),
            ("cross-1000", 1000),
        ]
        for text, seq in chunks:
            hub.emit(_make_delta("c1", text, seq))
            assert len(w._queue) == 1
            assert w._queued_bytes == _materialized_queue_bytes(w)

        ev = await anext(w)
        assert w._queued_bytes == 0
        assert ev["text"] == "".join(t for t, _ in chunks)
        assert ev["sequence"] == 1000
        await w.aclose()

        # Pre-mutation exact maxQueueBytes boundary test
        base_ev = _make_delta("c1", "A" * 800, 1)
        base_size = _event_bytes(base_ev)
        # Allow exactly 50 more bytes of text (plus 0 seq digits: 1 -> 2)
        cap = max(MIN_WATCH_QUEUE_BYTES, base_size + 50)
        rem_to_fill = cap - base_size

        w_cap = hub.subscribe(
            {"type": "snapshot", "commitSeq": 42, "conversations": []},
            coalesce_deltas=True,
            max_items=16,
            max_bytes=cap,
        )
        snap = await anext(w_cap)
        assert snap["commitSeq"] == 42 and w_cap.last_delivered_seq == 42

        hub.emit(base_ev)
        assert w_cap._queued_bytes == base_size
        # Fill to EXACT cap (queued_bytes + added_bytes == max_bytes) -> MUST SUCCEED!
        hub.emit(_make_delta("c1", "B" * rem_to_fill, 2))
        assert w_cap._queued_bytes == cap
        assert len(w_cap._queue) == 1
        queued_item_ref = w_cap._queue[0]
        chunks_snapshot_before = list(queued_item_ref.text_chunks or [])
        seq_before = queued_item_ref.event["sequence"]

        # 1 more byte -> MUST overflow BEFORE mutating queued_item_ref!
        hub.emit(_make_delta("c1", "Z", 3))
        assert queued_item_ref.text_chunks == chunks_snapshot_before
        assert queued_item_ref.event["sequence"] == seq_before
        assert len(w_cap._queue) == 0
        assert w_cap._queued_bytes == 0
        assert w_cap._pending_delta_by_conv == {}
        assert w_cap not in hub._streams
        assert not hub.has_subscribers()

        with pytest.raises(ServiceError) as exc:
            await anext(w_cap)
        assert exc.value.code == "slow-observer" and exc.value.status == 503
        assert exc.value.details == {"constraint": "observation", "lastCommitSeq": 42}

        hub.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 11: Frame-0 snapshot Unconditional Enqueue & Uniform lastCommitSeq Invariance
# ==============================================================================


def test_s11_snapshot_unconditional_enqueue_and_last_commit_seq_invariance(tmp_path: Path) -> None:
    async def run() -> None:
        hub = WatchHub()
        big_snap = {
            "type": "snapshot",
            "sessionId": "s11",
            "commitSeq": 15,
            "conversations": [{"conversationId": f"c{i}", "headline": "H" * 120} for i in range(15)],
            "pendingInteractionCount": 0,
        }
        assert _event_bytes(big_snap) > 1_024

        # 1) Unconditional enqueue even when snapshot > max_bytes (1024 B)
        w_unread = hub.subscribe(big_snap, max_items=16, max_bytes=1_024)
        assert len(w_unread._queue) == 1
        assert w_unread.last_delivered_seq == 0  # Unread snapshot MUST NOT advance last_delivered_seq!

        # Pushing ANY subsequent event while >1024 B snapshot is unread -> 503 slow-observer with lastCommitSeq=0!
        hub.emit({"type": "turn_started", "conversationId": "c0", "commitSeq": 16})
        with pytest.raises(ServiceError) as exc:
            await anext(w_unread)
        assert exc.value.code == "slow-observer" and exc.value.status == 503
        assert exc.value.details == {"constraint": "observation", "lastCommitSeq": 0}

        # 2) Same when max_items=1 and snapshot is unread vs read first
        w_read_first = hub.subscribe(big_snap, max_items=1, max_bytes=1_024)
        s0 = await anext(w_read_first)
        assert s0["commitSeq"] == 15
        assert w_read_first.last_delivered_seq == 15
        assert w_read_first._queued_bytes == 0
        hub.emit({"type": "turn_started", "conversationId": "c0", "commitSeq": 16})
        t0 = await anext(w_read_first)
        assert t0["commitSeq"] == 16 and w_read_first.last_delivered_seq == 16
        # Now enqueue 1 unread committed event (commitSeq=17), then overflow with commitSeq=18 -> lastCommitSeq=16!
        hub.emit({"type": "turn_completed", "conversationId": "c0", "commitSeq": 17})
        hub.emit({"type": "turn_completed", "conversationId": "c0", "commitSeq": 18})
        with pytest.raises(ServiceError) as exc2:
            await anext(w_read_first)
        assert exc2.value.code == "slow-observer"
        assert exc2.value.details == {"constraint": "observation", "lastCommitSeq": 16}

        # 3) Filtered-out committed events NEVER advance lastCommitSeq!
        delta_bit = 1 << WATCH_EVENT_TYPES.index("delta")
        w_delta_only = hub.subscribe(None, type_mask=delta_bit, max_items=1)
        hub.emit({"type": "turn_completed", "conversationId": "c0", "commitSeq": 99})
        hub.emit({"type": "usage", "conversationId": "c0", "commitSeq": 100})
        assert w_delta_only.last_delivered_seq == 0
        hub.emit(_make_delta("c0", "a", 1))
        hub.emit(_make_delta("c0", "b", 2))
        with pytest.raises(ServiceError) as exc3:
            await anext(w_delta_only)
        assert exc3.value.code == "slow-observer"
        assert exc3.value.details == {"constraint": "observation", "lastCommitSeq": 0}

        hub.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 12: Latched 503 slow-observer Survives Session.close() / WatchHub.close() + Re-Subscribe
# ==============================================================================


def test_s12_latched_slow_observer_survives_session_and_hub_close_and_resubscribe(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="s12", models={"default": "prov/fast"})
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "ok", "stop": "stop"}]),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            w_slow = sess.watch(max_queue_items=2)
            snap = await anext(w_slow)
            delivered_seq = snap["commitSeq"]
            assert delivered_seq >= 1

            # Trigger overflow on w_slow
            for i in range(1, 5):
                sess.emit_watch(_make_delta("main", f"x{i}", i))
            assert w_slow not in sess.watch_hub._streams

            # Re-subscribe on live session works cleanly
            w_fresh = sess.watch()
            fresh_snap = await anext(w_fresh)
            assert fresh_snap["type"] == "snapshot" and fresh_snap["commitSeq"] == sess._journal.seq

            # Now close the session BEFORE consumer reads w_slow!
            await sess.close()

            # w_slow MUST STILL surface 503 slow-observer (NOT StopAsyncIteration)!
            with pytest.raises(ServiceError) as exc:
                await anext(w_slow)
            assert exc.value.code == "slow-observer" and exc.value.status == 503
            assert exc.value.details == {"constraint": "observation", "lastCommitSeq": delivered_seq}

            # Next iteration ends cleanly with StopAsyncIteration
            with pytest.raises(StopAsyncIteration):
                await anext(w_slow)

            # Non-overflowed w_fresh ends cleanly without error
            with pytest.raises(StopAsyncIteration):
                await anext(w_fresh)
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 13: ConversationHandle.watch(...) Scope Isolation, Filtering & Coalescing
# ==============================================================================


def test_s13_conversation_handle_watch_isolation_filtering_and_coalescing(tmp_path: Path) -> None:
    class ScopedProto:
        async def stream(self, req: dict[str, Any]):
            tag = ""
            for m in req["payload"]["messages"]:
                if m.get("role") == "user":
                    tag = str(m.get("content", ""))
            for i in range(1, 31):
                yield {"type": "delta", "kind": "text", "blockIndex": 0, "text": f"{tag}-{i}|"}
                await asyncio.sleep(0)
            full = "".join(f"{tag}-{i}|" for i in range(1, 31))
            yield {
                "type": "result",
                "text": full,
                "blocks": [{"type": "text", "text": full}],
                "stop": "stop",
                "usage": {"input": 8, "output": 4},
                "finalFields": ["input", "output"],
            }

    async def run() -> None:
        prof = define_profile(
            id="main",
            instructions="s13",
            models={"default": "prov/fast"},
            delegation={"allowedProfiles": ["main"], "maxDepth": 2, "maxOpenChildren": 4},
        )
        srv = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=ScopedProto(),
        )
        try:
            sess = await srv.create_session(profile_id="main")
            try:
                h_a = await sess.create_conversation(profile_id="main", parent_id="main", conversation_id="child_a")
                h_b = await sess.create_conversation(profile_id="main", parent_id="main", conversation_id="child_b")

                w_a = h_a.watch(exclude_types=["delta"])
                w_b = h_b.watch(WatchOptions(coalesce_deltas=True, max_queue_items=16))
                w_b_raw = h_b.watch(WatchOptions(coalesce_deltas=False, max_queue_items=16))
                w_a_nosnap = h_a.watch({"includeTypes": ["turn_completed"]})

                await asyncio.gather(
                    sess.submit("root"),
                    h_a.submit("A"),
                    h_b.submit("B"),
                )
                await sess.when_idle(timeout_s=5.0)

                evs_a = await _drain_buffered(w_a)
                evs_b = await _drain_buffered(w_b)
                evs_a_nosnap = await _drain_buffered(w_a_nosnap)

                assert evs_a[0]["type"] == "snapshot"
                assert [c["conversationId"] for c in evs_a[0]["conversations"]] == ["child_a"]
                assert all(e.get("conversationId") == "child_a" for e in evs_a[1:])
                assert not any(e["type"] == "delta" for e in evs_a)
                assert any(e["type"] == "turn_completed" for e in evs_a)

                assert evs_b[0]["type"] == "snapshot"
                assert [c["conversationId"] for c in evs_b[0]["conversations"]] == ["child_b"]
                assert all(e.get("conversationId") == "child_b" for e in evs_b[1:])
                b_deltas = [e for e in evs_b if e["type"] == "delta"]
                assert len(b_deltas) == 1
                assert b_deltas[0]["text"] == "".join(f"B-{i}|" for i in range(1, 31))
                assert b_deltas[0]["sequence"] == 30

                # Discriminating control: same 30 deltas with coalesce_deltas=False overflows max_queue_items=16!
                with pytest.raises(ServiceError) as exc_raw:
                    await anext(w_b_raw)
                assert exc_raw.value.code == "slow-observer" and exc_raw.value.status == 503
                assert exc_raw.value.details == {"constraint": "observation", "lastCommitSeq": 0}

                assert len(evs_a_nosnap) == 1
                assert evs_a_nosnap[0]["type"] == "turn_completed"
                assert evs_a_nosnap[0]["conversationId"] == "child_a"

                await w_a.aclose()
                await w_b.aclose()
                await w_a_nosnap.aclose()
            finally:
                await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


# ==============================================================================
# Scenario 14: Zero Persistence / implementationHash v7 Drift & Unaffected by update_surface
# ==============================================================================


def test_s14_zero_persistence_hash_drift_and_update_surface_isolation(tmp_path: Path) -> None:
    async def run() -> None:
        prof = define_profile(id="main", instructions="s14", models={"default": "prov/fast"})
        srv_a = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "turn1", "stop": "stop"}]),
        )
        try:
            s_a = await srv_a.create_session(session_id="S14", profile_id="main")
            await s_a.submit("first")
            await s_a.when_idle(timeout_s=5.0)
            impl_a = s_a.implementation_info()
            assert impl_a["compatible"] is True
            await s_a.close()
        finally:
            await srv_a.close()

        # Verify journal.jsonl never persists watch config keys
        journal_text = (tmp_path / "sessions" / "S14" / "journal.jsonl").read_text(encoding="utf-8")
        for forbidden in ("coalesceDeltas", "coalesce_deltas", "maxQueueItems", "maxQueueBytes"):
            assert forbidden not in journal_text

        # Reopen with completely different WatchServerOptions -> compatible=True and bit-identical hash!
        custom_watch = WatchServerOptions(
            max_queue_items=4_096,
            max_queue_bytes=8_388_608,
            coalesce_deltas=True,
        )
        srv_b = create_agent_server(
            data_dir=tmp_path,
            profiles=[prof],
            providers=[DEFAULT_PROVIDER],
            protocol=MockProtocol([{"text": "turn2", "stop": "stop"}]),
            watch=custom_watch,
        )
        try:
            s_b = await srv_b.open_session("S14")
            try:
                impl_b = s_b.implementation_info()
                assert impl_b["compatible"] is True
                assert impl_b["boundHash"] == impl_a["boundHash"]
                assert impl_b["availableHash"] == impl_a["availableHash"]

                # update_surface does NOT accept or mutate watch defaults
                with pytest.raises(ServiceError) as exc:
                    await srv_b.update_surface({"watch": {"maxQueueItems": 32}})
                assert exc.value.code == "invalid-configuration" and exc.value.status == 400

                upd = await srv_b.update_surface(workspace_instructions="v1.2.0 ws")
                assert upd["changed"] is True
                assert srv_b.watch == custom_watch

                w = s_b.watch()
                assert w._max_items == 4_096
                assert w._max_bytes == 8_388_608
                assert w._coalesce_deltas is True
                await w.aclose()
            finally:
                await s_b.close()
        finally:
            await srv_b.close()

    asyncio.run(run())
