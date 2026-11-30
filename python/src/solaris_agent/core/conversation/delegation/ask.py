"""Built-in ``conversation_ask`` tool built atop ``conversation.sideband`` with synthetic dual-end trail."""

from typing import Any, Callable, Coroutine

from ....errors import ServiceError
from ....records.synthetic import SYNTHETIC_CONSULTED_TOOL, build_synthetic_exchange


def parse_ask_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    question = raw.get("question")
    if not isinstance(target_id, str) or not target_id:
        raise ServiceError("invalid-arguments")
    if not isinstance(question, str) or not question.strip():
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {"targetId": target_id, "question": question.strip()}
    if "model" in raw and raw["model"] is not None:
        if not isinstance(raw["model"], str) or not raw["model"]:
            raise ServiceError("invalid-arguments")
        out["model"] = raw["model"]
    if "effort" in raw and raw["effort"] is not None:
        if not isinstance(raw["effort"], str) or not raw["effort"]:
            raise ServiceError("invalid-arguments")
        out["effort"] = raw["effort"]
    return out


async def run_conversation_ask(
    args: dict[str, Any],
    *,
    caller_id: str,
    get_conversation: Callable[[str], dict[str, Any] | None],
    run_peer_sideband: Callable[[str, dict[str, Any]], Coroutine[Any, Any, dict[str, Any]]],
) -> dict[str, Any]:
    """Query ``targetId`` via non-intrusive sideband; writeback ``conversation_consulted`` if open."""
    target_id = args["targetId"]
    if target_id == caller_id:
        raise ServiceError("self-target-forbidden", 400, {"conversationId": caller_id})
    target = get_conversation(target_id)
    if target is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})

    question = args["question"]
    directive_prompt = (
        f"[Cross-conversation consultation from '{caller_id}']\n"
        f"Answer the following question concisely based strictly on your closed context:\n{question}"
    )
    target_is_closed = target.get("lifecycle") == "closed"

    def _on_complete(result: dict[str, Any], commit: Any) -> None:
        if target_is_closed:
            # P0-9: Closed target allows read-only ask with ZERO writeback!
            return
        commit.record_synthetic_exchange(
            build_synthetic_exchange(
                tool_name=SYNTHETIC_CONSULTED_TOOL,
                arguments={"fromConversationId": caller_id, "question": question},
                result={"answer": result["text"], "answeredBy": target_id},
            )
        )

    spec: dict[str, Any] = {
        "directivePrompt": directive_prompt,
        "purpose": "sideband",
        "toolsMode": "inherit",
        "onComplete": _on_complete,
    }
    if "model" in args:
        spec["model"] = args["model"]
    if "effort" in args:
        spec["effort"] = args["effort"]

    res = await run_peer_sideband(target_id, spec)
    return {
        "targetId": target_id,
        "answer": res["text"],
        "snapshotSeq": res["snapshotSeq"],
        "targetClosed": target_is_closed,
    }
