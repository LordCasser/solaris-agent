"""Built-in ``conversation_send`` durable inbox delivery, p1./sha256 artifact handoff, and peer wake (Layer 4)."""

from typing import Any, Callable

from ...errors import ServiceError
from ...records.conversation import inbox_change
from ..tools.evidence import ARTIFACT_REF_RE, validate_and_resolve_transferred_artifacts
from .inbox import build_inbox_record

_ALLOWED_SEND_KEYS = frozenset({"targetId", "content", "autoWake", "artifactRefs"})


def parse_send_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict) or (set(raw) - _ALLOWED_SEND_KEYS):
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
    }
    if "autoWake" in raw and raw["autoWake"] is not None:
        if type(raw["autoWake"]) is not bool:
            raise ServiceError("invalid-arguments")
        out["autoWake"] = raw["autoWake"]
    if "artifactRefs" in raw and raw["artifactRefs"] is not None:
        refs = raw["artifactRefs"]
        if not isinstance(refs, list):
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
        cleaned: list[str] = []
        for r in refs:
            if not isinstance(r, str):
                raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
            s = r.strip()
            if ARTIFACT_REF_RE.fullmatch(s) is None:
                raise ServiceError("invalid-input", 400, {"field": "artifactRefs", "artifactRef": r})
            cleaned.append(s)
        out["artifactRefs"] = list(dict.fromkeys(cleaned))
    return out


def run_conversation_send_locked(
    args: dict[str, Any],
    *,
    caller_id: str,
    call_ref: str,
    records: dict[str, Any],
    get_conversation: Callable[[str], dict[str, Any] | None],
    commit_changes: Callable[[list[dict[str, Any]]], int],
    wake_target: Callable[[str, str], bool],
    is_target_closing: Callable[[str], bool] | None = None,
) -> dict[str, Any]:
    """Persist inbox delivery & trigger peer wake atomically inside ``commit_lock``."""
    target_id = args["targetId"]
    if target_id == caller_id:
        raise ServiceError("self-target-forbidden", 400, {"conversationId": caller_id})
    target = get_conversation(target_id)
    if target is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
    if target.get("lifecycle") == "closed" or (
        is_target_closing is not None and is_target_closing(target_id)
    ):
        details: dict[str, Any] = {
            "conversationId": target_id,
            "retention": target.get("retention", "persistent"),
            "canAsk": True,
        }
        closed_at = target.get("closedAt")
        if isinstance(closed_at, str) and closed_at:
            details["closedAt"] = closed_at
        raise ServiceError("target-closed", 409, details)

    # Sender MUST hold access to EVERY handed-off artifactRef (p1.<sha256> or <sha256>).
    artifact_refs = args.get("artifactRefs") or []
    artifact_producers = validate_and_resolve_transferred_artifacts(records, caller_id, artifact_refs)

    auto_wake = bool(args.get("autoWake", True))
    rec = build_inbox_record(
        sender_id=caller_id,
        target_id=target_id,
        content=args["content"],
        auto_wake=auto_wake,
        artifact_refs=artifact_refs or None,
        artifact_producers=artifact_producers or None,
        call_ref=call_ref,
    )
    commit_changes([inbox_change(target_id, rec)])

    woke = False
    if auto_wake:
        woke = bool(wake_target(target_id, "followUp"))

    return {
        "targetId": target_id,
        "messageId": rec["messageId"],
        "status": "queued",
        "woke": woke,
    }
