"""Built-in ``conversation_send`` durable inbox delivery + zero-drop target wake (Layer 3)."""

from typing import Any, Callable

from ....errors import ServiceError
from ....records.conversation import inbox_change
from ...tool.evidence import can_conversation_access_artifact
from ..inbox import build_inbox_record


def parse_send_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    content = raw.get("content")
    if not isinstance(target_id, str) or not target_id:
        raise ServiceError("invalid-arguments")
    if not isinstance(content, str) or not content.strip():
        raise ServiceError("invalid-arguments")
    out: dict[str, Any] = {
        "targetId": target_id,
        "content": content,
        "autoWake": True,
        "wakeMode": "followUp",
    }
    if "autoWake" in raw and raw["autoWake"] is not None:
        if type(raw["autoWake"]) is not bool:
            raise ServiceError("invalid-arguments")
        out["autoWake"] = raw["autoWake"]
    if "wakeMode" in raw and raw["wakeMode"] is not None:
        if raw["wakeMode"] not in ("followUp", "steer"):
            raise ServiceError("invalid-arguments")
        out["wakeMode"] = raw["wakeMode"]
    if "artifactRefs" in raw and raw["artifactRefs"] is not None:
        refs = raw["artifactRefs"]
        if not isinstance(refs, list) or any(not isinstance(r, str) or not r for r in refs):
            raise ServiceError("invalid-arguments")
        out["artifactRefs"] = list(dict.fromkeys(refs))
    return out


def _find_call_for_artifact_ref(records: dict[str, Any], ref: str) -> dict[str, Any] | None:
    direct = records.get(f"call:{ref}")
    if isinstance(direct, dict):
        return direct
    for key, val in records.items():
        if not key.startswith("call:") or not isinstance(val, dict):
            continue
        ev = val.get("evidence")
        if isinstance(ev, dict) and ev.get("artifactRef") == ref:
            return val
    return None


def run_conversation_send_locked(
    args: dict[str, Any],
    *,
    caller_id: str,
    call_ref: str,
    records: dict[str, Any],
    get_conversation: Callable[[str], dict[str, Any] | None],
    commit_changes: Callable[[list[dict[str, Any]]], int],
    wake_target: Callable[[str, str], bool],
) -> dict[str, Any]:
    """Persist inbox delivery & trigger peer wake atomically inside ``commit_lock`` (P0-7, P0-9)."""
    target_id = args["targetId"]
    if target_id == caller_id:
        raise ServiceError("self-target-forbidden", 400, {"conversationId": caller_id})
    target = get_conversation(target_id)
    if target is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
    if target.get("lifecycle") == "closed":
        raise ServiceError("target-closed", 409, {"conversationId": target_id})

    # P0-7: Sender MUST hold access to EVERY handed-off artifactRef!
    artifact_refs = args.get("artifactRefs") or []
    for ref in artifact_refs:
        call_rec = _find_call_for_artifact_ref(records, ref)
        if call_rec is None or not can_conversation_access_artifact(records, caller_id, call_rec):
            raise ServiceError("artifact-not-found", 404, {"artifactRef": ref})

    rec = build_inbox_record(
        sender_id=caller_id,
        target_id=target_id,
        content=args["content"],
        artifact_refs=artifact_refs or None,
        call_ref=call_ref,
    )
    commit_changes([inbox_change(target_id, rec)])

    woke = False
    if args.get("autoWake", True):
        woke = bool(wake_target(target_id, args.get("wakeMode", "followUp")))

    return {
        "targetId": target_id,
        "messageId": rec["messageId"],
        "status": "queued",
        "woke": woke,
    }
