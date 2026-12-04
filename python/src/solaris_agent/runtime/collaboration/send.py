"""Built-in ``conversation_send`` durable inbox delivery, p1./sha256 artifact handoff, and peer wake (Layer 3)."""

from typing import Any, Callable

from ...errors import ServiceError
from ...records.conversation import inbox_change
from ..tools.evidence import ARTIFACT_REF_RE, find_accessible_call_for_artifact_ref
from .inbox import build_inbox_record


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


def _original_producer_call_ref(
    records: dict[str, Any],
    caller_id: str,
    ref: str,
    matched_call: dict[str, Any],
) -> str:
    """Preserve original producer's ``callRef`` across multi-hop inbox forwarding."""
    if matched_call.get("conversationId") != caller_id:
        journal = getattr(records, "_journal", None)
        sec = getattr(journal, "secondary_meta", None) if journal is not None else None
        if sec is not None:
            imap = sec.active_inboxes.get(caller_id) or {}
            for key, (_seq, meta) in imap.items():
                if meta.get("status") != "delivered" or not meta.get("hasArtifactRefs"):
                    continue
                val = records.get(key)
                if not isinstance(val, dict) or val.get("status") != "delivered":
                    continue
                producers = val.get("artifactProducers")
                if isinstance(producers, dict) and isinstance(producers.get(ref), str) and producers[ref]:
                    return producers[ref]
            return str(matched_call.get("callRef") or "")

        prefix = f"conv:{caller_id}:inbox:"
        for key in records:
            if not key.startswith(prefix):
                continue
            val = records.get(key)
            if not isinstance(val, dict) or val.get("status") != "delivered":
                continue
            producers = val.get("artifactProducers")
            if isinstance(producers, dict) and isinstance(producers.get(ref), str) and producers[ref]:
                return producers[ref]
    return str(matched_call.get("callRef") or "")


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
    """Persist inbox delivery & trigger peer wake atomically inside ``commit_lock`` (P0-7, P0-9)."""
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
    artifact_producers: dict[str, str] = {}
    for ref in artifact_refs:
        if ARTIFACT_REF_RE.fullmatch(ref) is None:
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs", "artifactRef": ref})
        call_rec, _digest = find_accessible_call_for_artifact_ref(records, caller_id, ref)
        if call_rec is None:
            raise ServiceError("artifact-not-found", 404, {"artifactRef": ref})
        prod_ref = _original_producer_call_ref(records, caller_id, ref, call_rec)
        if prod_ref:
            artifact_producers[ref] = prod_ref

    rec = build_inbox_record(
        sender_id=caller_id,
        target_id=target_id,
        content=args["content"],
        artifact_refs=artifact_refs or None,
        artifact_producers=artifact_producers or None,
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
