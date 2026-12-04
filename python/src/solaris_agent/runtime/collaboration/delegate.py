"""Built-in ``conversation_delegate`` tool: ``1 delegation = 1 dedicated Turn`` with wait-graph cycle guard."""

from typing import Any

from ...errors import ServiceError
from ...records.conversation import (
    conversation_change,
    load_pending_directives,
    message_change,
    pending_directive_change,
    turn_change,
)
from ...records.delegation import build_delegation_record, delegation_change
from ...records.interaction import load_interactions
from ...records.runtime_event import build_delegation_assigned_event, materialize_runtime_event
from ...util.ids import new_ref
from ...util.json_copy import clone
from ...util.time import now
from ..tools.evidence import ARTIFACT_REF_RE, validate_and_resolve_transferred_artifacts

_ALLOWED_DELEGATE_KEYS = frozenset({"targetId", "prompt", "artifactRefs"})


def parse_delegate_arguments(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict) or (set(raw) - _ALLOWED_DELEGATE_KEYS):
        raise ServiceError("invalid-arguments")
    target_id = raw.get("targetId")
    prompt = raw.get("prompt")
    if not isinstance(target_id, str) or not target_id:
        raise ServiceError("invalid-arguments", 400, {"field": "targetId"})
    if not isinstance(prompt, str) or not prompt.strip():
        raise ServiceError("invalid-arguments", 400, {"field": "prompt"})
    out: dict[str, Any] = {
        "targetId": target_id,
        "prompt": prompt,
    }
    if "artifactRefs" in raw and raw["artifactRefs"] is not None:
        out["artifactRefs"] = raw["artifactRefs"]
    return out


def _validate_artifact_refs(raw_refs: Any) -> list[str]:
    if raw_refs is None:
        return []
    if not isinstance(raw_refs, list):
        raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
    cleaned: list[str] = []
    for r in raw_refs:
        if not isinstance(r, str):
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
        s = r.strip()
        if ARTIFACT_REF_RE.fullmatch(s) is None:
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs", "artifactRef": r})
        cleaned.append(s)
    return list(dict.fromkeys(cleaned))


def run_conversation_delegate_locked(
    args: dict[str, Any],
    *,
    session: Any,
    caller_id: str,
    caller_turn_id: str,
    call_ref: str,
) -> dict[str, Any]:
    """Validate and atomically dispatch or queue one formal delegation inside ``commit_lock``.

    Fixed lock order: caller already holds ``commit_lock`` before acquiring ``session.wait_graph``.
    Validation order:
      1. ``400 self-target-forbidden``
      2. ``404 conversation-not-found``
      3. ``409 target-closed``
      4. ``409 target-paused``
      5. ``artifactRefs`` format/access/producer resolution
      6. ``wait_graph`` cycle check on ``explicit ∪ activeDelegation`` (``409 deadlock-detected``)
    """
    target_id = args["targetId"]
    if target_id == caller_id:
        raise ServiceError("self-target-forbidden", 400, {"conversationId": caller_id})
    target = session.get_conversation(target_id)
    if target is None:
        raise ServiceError("conversation-not-found", 404, {"conversationId": target_id})
    if target.get("lifecycle") == "closed" or session.is_closing(target_id):
        details: dict[str, Any] = {
            "conversationId": target_id,
            "retention": target.get("retention", "persistent"),
            "canAsk": True,
        }
        closed_at = target.get("closedAt")
        if isinstance(closed_at, str) and closed_at:
            details["closedAt"] = closed_at
        raise ServiceError("target-closed", 409, details)
    if target.get("lifecycle") == "paused":
        raise ServiceError(
            "target-paused",
            409,
            {
                "conversationId": target_id,
                "pauseReason": target.get("pauseReason"),
            },
        )

    artifact_refs = _validate_artifact_refs(args.get("artifactRefs"))
    producer_call_refs = validate_and_resolve_transferred_artifacts(
        session._journal.records, caller_id, artifact_refs
    )

    # Atomic cycle check & mirror edge insertion under commit_lock -> wait_graph.
    session.wait_graph.try_register_delegation(caller_id, target_id, call_ref)
    stamp = now()
    prompt = args["prompt"]

    try:
        pending_q = load_pending_directives(session._journal.records, target_id, only_queued=True)
        has_pending_ask_user = any(
            r.get("kind") == "ask_user"
            for r in load_interactions(session._journal.records, conversation_id=target_id, status="pending")
        )
        target_drv = session._driver_for(target_id)
        can_start_now = (
            target.get("lifecycle") == "idle"
            and not target_drv.is_running
            and not pending_q
            and not has_pending_ask_user
        )

        if can_start_now:
            child_turn_id = new_ref()
            child_req_id = f"del_{call_ref[:12]}"
            upd_target = clone(target)
            cursor = int(upd_target.get("messageCount", 0))
            ev_spec = build_delegation_assigned_event(
                delegation_ref=call_ref,
                from_conversation_id=caller_id,
                from_turn_id=caller_turn_id,
                prompt=prompt,
                artifact_refs=artifact_refs or None,
                created_at=stamp,
            )
            ev_msg = materialize_runtime_event(
                ev_spec,
                index=cursor,
                turn_id=child_turn_id,
                request_id=child_req_id,
            )
            upd_target["lifecycle"] = "active"
            upd_target["activeTurnId"] = child_turn_id
            upd_target["messageCount"] = cursor + 1
            upd_target["updatedAt"] = stamp
            upd_target.pop("pauseReason", None)
            upd_target.pop("pauseNote", None)

            del_rec = build_delegation_record(
                delegation_ref=call_ref,
                delegator_conversation_id=caller_id,
                delegator_turn_id=caller_turn_id,
                target_conversation_id=target_id,
                kind="delegate",
                status="running",
                target_turn_id=child_turn_id,
                artifact_refs=artifact_refs or None,
                producer_call_refs=producer_call_refs or None,
                created_at=stamp,
            )
            changes = [
                message_change(target_id, ev_msg),
                turn_change({
                    "turnId": child_turn_id,
                    "conversationId": target_id,
                    "requestId": child_req_id,
                    "delegationRef": call_ref,
                    "status": "running",
                    "createdAt": stamp,
                }),
                conversation_change(upd_target),
                delegation_change(del_rec),
            ]
            session.commit_changes(changes)
            target_drv.start_turn(turn_id=child_turn_id, request_id=child_req_id, fresh_turn=True)
            return {
                "delegationRef": call_ref,
                "targetConversationId": target_id,
                "status": "running",
                "turnId": child_turn_id,
            }

        # Queued dedicated-turn delegation (FIFO pending-directive item; NEVER inbox:*).
        if pending_q:
            max_seq = max(int(d.get("sequence", 0)) for d in pending_q)
            if session._pending_directive_seq < max_seq:
                session._pending_directive_seq = max_seq
        session._pending_directive_seq += 1

        del_rec = build_delegation_record(
            delegation_ref=call_ref,
            delegator_conversation_id=caller_id,
            delegator_turn_id=caller_turn_id,
            target_conversation_id=target_id,
            kind="delegate",
            status="queued",
            target_turn_id=None,
            artifact_refs=artifact_refs or None,
            producer_call_refs=producer_call_refs or None,
            created_at=stamp,
        )
        pd_rec: dict[str, Any] = {
            "conversationId": target_id,
            "requestId": f"del_{call_ref}",
            "kind": "delegation",
            "control": "followUp",
            "behaviors": [],
            "options": {"cancelRunningTools": False, "cascadeChildren": True},
            "hasMessage": True,
            "delegationRef": call_ref,
            "fromConversationId": caller_id,
            "fromTurnId": caller_turn_id,
            "prompt": prompt,
            "status": "queued",
            "sequence": session._pending_directive_seq,
            "createdAt": stamp,
        }
        if artifact_refs:
            pd_rec["artifactRefs"] = list(artifact_refs)

        session.commit_changes([
            delegation_change(del_rec),
            pending_directive_change(pd_rec),
        ])
        return {
            "delegationRef": call_ref,
            "targetConversationId": target_id,
            "status": "queued",
        }
    except BaseException:
        session.wait_graph.remove_delegation(call_ref)
        raise
