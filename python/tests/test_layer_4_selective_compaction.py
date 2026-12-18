"""Layer 4 Selective Unit Compaction, Multi-Gen c_<N>/u_<N> IDs, Physical-Order Recall & Rewind tests."""

import asyncio
import json
import re
from pathlib import Path

from solaris_agent import create_agent_server, define_profile, define_tool
from .helpers import DEFAULT_PROVIDER, MockProtocol


def _extract_unit_ids(directive_text: str) -> list[str]:
    return re.findall(r"^- ([uc]_\d+) \[", directive_text, flags=re.MULTILINE)


def test_p0_10_p0_b_p2_1_two_generation_compaction_zero_system_and_exact_recall(tmp_path: Path):
    async def run():
        compaction_calls = 0

        def script(req):
            nonlocal compaction_calls
            msgs = req["payload"]["messages"]
            last = msgs[-1]["content"]
            if "<selective_compaction_instructions>" in last:
                compaction_calls += 1
                ids = _extract_unit_ids(last)
                assert len(ids) >= 3
                # Compact all but the last unit!
                plan = {
                    "spans": [
                        {
                            "action": "compact",
                            "startUnitId": ids[0],
                            "endUnitId": ids[-2],
                            "summary": f"Gen {compaction_calls} compact summary",
                            "preservedRefs": ["ref-1"],
                        },
                        {
                            "action": "keep",
                            "startUnitId": ids[-1],
                            "endUnitId": ids[-1],
                            "summary": None,
                            "preservedRefs": None,
                        },
                    ]
                }
                return {"text": json.dumps(plan), "stop": "stop"}
            if last.startswith("recall:"):
                _, s_id, e_id = last.split(":")
                return {
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "rc1", "name": "recall_context", "arguments": json.dumps({"startUnitId": s_id, "endUnitId": e_id})}],
                }
            # Produce bulky text so net token reduction is strictly positive!
            return {"text": ("VERBOSE_HISTORY_PAYLOAD_" + last + " ") * 40, "stop": "stop"}

        prof = define_profile(
            id="main",
            instructions="Main",
            models={"default": "prov/fast"},
            context={"compaction": {"backgroundTriggerRatio": 0.75, "blockingLimitRatio": 0.95}},
        )
        proto = MockProtocol(script)
        srv = create_agent_server(data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=proto)
        try:
            sess = await srv.create_session(profile_id="main")
            await sess.submit("ALPHA_FACT_111 " + ("pad " * 80))
            await sess.when_idle()
            await sess.submit("BETA_FACT_222 " + ("pad " * 80))
            await sess.when_idle()

            # Generation 1 compaction -> produces summary anchor `c_1`!
            v1 = await sess.compact("main")
            assert v1 is not None
            assert v1["generation"] == 1
            assert v1["entries"][0]["kind"] == "compact"
            assert v1["entries"][0]["summaryId"] == "c_1"
            assert isinstance(v1["entries"][0]["unitRanges"], list)
            assert any(r["unitId"] == "u_1" for r in v1["entries"][0]["unitRanges"])
            assert "summaryRanges" not in v1["entries"][0]
            assert v1["afterTokens"] < v1["beforeTokens"]

            # Add more turns and run Generation 2 progressive compaction!
            await sess.submit("GAMMA_FACT_333 " + ("pad " * 80))
            await sess.when_idle()
            await sess.submit("DELTA_FACT_444 " + ("pad " * 80))
            await sess.when_idle()

            v2 = await sess.compact("main")
            assert v2 is not None
            assert v2["generation"] == 2
            # P0-B: Separate monotonic c_<N> namespace -> c_2, NEVER collides with u_<N>!
            assert v2["entries"][0]["summaryId"] == "c_2"
            assert any(r["unitId"] == "c_1" for r in v2["entries"][0].get("summaryRanges", []))
            assert any(r["unitId"] == "u_1" for r in v2["entries"][0]["unitRanges"])
            assert all(r["unitId"].startswith("u_") for r in v2["entries"][0]["unitRanges"])

            # P2-1: Next model call MUST contain ZERO mid-history role: 'system' messages!
            reqs_before_recall = len(proto.requests)
            await sess.submit("recall:u_1:u_2")
            await sess.when_idle()
            sent_msgs = proto.requests[reqs_before_recall]["payload"]["messages"]
            mid_systems = [m for m in sent_msgs[1:] if m["role"] == "system"]
            assert mid_systems == [], "Compaction anchors MUST be native role:event, NEVER mid-history role:system!"
            assert any(
                m.get("role") == "event"
                and m.get("event") == "compacted_context_anchor"
                and '<compacted_context unit="c_2"' in m.get("content", "")
                for m in sent_msgs
            )

            # P0-B: recall_context(u_1..u_2) resolves exact sub-unit range with 0 extra LLM calls (pure local Range mode)!
            rc_fact = next(f for f in sess.tool_facts("main") if f["name"] == "recall_context")
            assert rc_fact["status"] == "succeeded"
            rc_val = sess.tool_value(rc_fact["callRef"])
            assert rc_val["mode"] == "range"
            assert "ALPHA_FACT_111" in json.dumps(rc_val["units"])

            # Cross-namespace physical-order recall (c_1 .. u_5) works cleanly without numeric-suffix rejection!
            await sess.submit("recall:c_1:u_5")
            await sess.when_idle()
            rc_facts = [f for f in sess.tool_facts("main") if f["name"] == "recall_context"]
            assert rc_facts[-1]["status"] == "succeeded"

            # Rewind inherits & trims CompactionView cleanly!
            pts = sess.safe_points()
            await sess.rewind(point_id=pts[1]["pointId"])
            # After rewinding to Turn 1 (before compaction covered Turn 2), trimmed compaction view has no dangling msg indices!
            ctx_after = sess.conversations.foreground().context()
            if ctx_after["compaction"] is not None:
                assert ctx_after["compaction"]["coveredThroughMsgIndex"] < ctx_after["messageCount"]
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())


def test_background_compaction_fault_isolation_and_blocking_graceful_degradation(tmp_path: Path):
    async def run():
        def failing_comp_script(req):
            last = req["payload"]["messages"][-1]["content"]
            if "<selective_compaction_instructions>" in last:
                # Return malformed non-JSON to force compaction failure!
                return {"text": "NOT VALID JSON!!!", "stop": "stop"}
            return {"text": "answer-" + ("Z" * 1000), "stop": "stop"}

        # prov/tiny has contextTokens=1200, maxOutputTokens=200 -> available=1000 -> blockingTrigger=800!
        prof = define_profile(
            id="tiny",
            instructions="Tiny",
            models={"default": "prov/tiny"},
            context={"compaction": {"backgroundTriggerRatio": 0.50, "blockingLimitRatio": 0.80}},
        )
        srv = create_agent_server(
            data_dir=tmp_path, profiles=[prof], providers=[DEFAULT_PROVIDER], protocol=MockProtocol(failing_comp_script)
        )
        try:
            sess = await srv.create_session(profile_id="tiny")
            await sess.submit("turn 1 " + ("A" * 600))
            await sess.when_idle()
            assert sess.turns("main")[-1]["status"] == "completed"

            # Turn 2 hits BlockingCompact (~850 tokens in [800, 1000]), compaction fails ->
            # MUST degrade gracefully without failing Turn while still within physical window!
            await sess.submit("turn 2 " + ("B" * 600))
            await sess.when_idle()
            assert sess.turns("main")[-1]["status"] == "completed"
            await sess.close()
        finally:
            await srv.close()

    asyncio.run(run())
