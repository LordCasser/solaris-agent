"""Host async inbox delivery (post_to_inbox) with durable Inbox coalescing and 3-state wake."""

import hashlib
import json
import re
from typing import Any

from ..errors import ServiceError
from ..records.conversation import (
    conversation_change,
    inbox_change,
    post_event_change,
    post_event_key,
    turn_change,
)
from ..records.interaction import load_interactions
from ..runtime.collaboration.inbox import load_queued_inbox
from ..util.ids import new_ref
from ..util.json_copy import clone
from ..util.time import now

_POST_EVENT_ARTIFACT_REF_RE = re.compile(r"^(?:[0-9a-f]{64}|p1\.[0-9a-f]{64})$")
_WAKE_RANK: dict[str, int] = {"never": 0, "if_active": 1, "always": 2}


def _merge_wake_mode(existing: Any, incoming: str) -> str:
    if isinstance(existing, str) and existing in _WAKE_RANK:
        return existing if _WAKE_RANK[existing] >= _WAKE_RANK[incoming] else incoming
    return incoming


def _is_session_artifact_reachable(records: dict[str, Any], ref: str) -> bool:
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        for _seq, c_meta in sec.active_calls.values():
            if c_meta.get("status") not in ("succeeded", "backgrounded"):
                continue
            if (
                c_meta.get("evidenceArtifactRef") == ref
                or c_meta.get("p1") == ref
                or c_meta.get("continuationDigest") == ref
                or c_meta.get("continuationArtifactRef") == ref
            ):
                return True
            rrefs = c_meta.get("receiptImageRefs")
            if rrefs and ref in rrefs:
                return True
        for conv_map in sec.active_conv_messages.values():
            for _seq, m_meta in conv_map.values():
                irefs = m_meta.get("imageArtifactRefs")
                if irefs and ref in irefs:
                    return True
        return False

    for key in records:
        if key.startswith("call:"):
            val = records.get(key)
            if not isinstance(val, dict):
                continue
            if val.get("status") not in ("succeeded", "backgrounded"):
                continue
            ev = val.get("evidence")
            if isinstance(ev, dict) and ev.get("artifactRef") == ref:
                return True
            cont = val.get("continuation")
            if isinstance(cont, dict) and ref in (
                cont.get("p1"),
                cont.get("digest"),
                cont.get("artifactRef"),
            ):
                return True
            rparts = val.get("receiptParts")
            if isinstance(rparts, list) and any(
                isinstance(p, dict) and "data" not in p and p.get("artifactRef") == ref
                for p in rparts
            ):
                return True
        elif key.startswith("conv:") and ":msg:" in key:
            val = records.get(key)
            if not isinstance(val, dict):
                continue
            parts = val.get("parts")
            if isinstance(parts, list) and any(
                isinstance(p, dict) and "data" not in p and p.get("artifactRef") == ref
                for p in parts
            ):
                return True
    return False


async def post_session_inbox(
    session: Any,
    *,
    source: str,
    content: str,
    conversation_id: str | None = None,
    data: Any = None,
    artifact_refs: list[str] | None = None,
    coalesce_key: str | None = None,
    request_id: str | None = None,
    wake: str = "always",
) -> dict[str, Any]:
    """Enqueue a non-human async host message into durable Inbox with optional coalescing and safe wake."""
    session.ensure_compatible()
    if not isinstance(source, str) or not source.strip():
        raise ServiceError("invalid-input", 400, {"field": "source"})
    if not isinstance(content, str) or not content.strip():
        raise ServiceError("invalid-input", 400, {"field": "content"})
    if wake not in ("always", "if_active", "never"):
        raise ServiceError("invalid-input", 400, {"field": "wake"})
    if coalesce_key is not None and (not isinstance(coalesce_key, str) or not coalesce_key.strip()):
        raise ServiceError("invalid-input", 400, {"field": "coalesceKey"})
    if request_id is not None and (not isinstance(request_id, str) or not request_id.strip()):
        raise ServiceError("invalid-input", 400, {"field": "requestId"})

    norm_refs: list[str] | None = None
    if artifact_refs is not None:
        if not isinstance(artifact_refs, list):
            raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
        cleaned_refs: list[str] = []
        for r in artifact_refs:
            if not isinstance(r, str):
                raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
            s = r.strip()
            if _POST_EVENT_ARTIFACT_REF_RE.fullmatch(s) is None:
                raise ServiceError("invalid-input", 400, {"field": "artifactRefs"})
            cleaned_refs.append(s)
        norm_refs = list(dict.fromkeys(cleaned_refs))

    norm_data: dict[str, Any] | None = None
    if data is not None:
        if not isinstance(data, dict):
            raise ServiceError("invalid-input", 400, {"field": "data"})
        try:
            encoded_data = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        except (TypeError, ValueError):
            raise ServiceError("invalid-input", 400, {"field": "data"}) from None
        if len(encoded_data.encode("utf-8")) > 65_536:
            raise ServiceError("invalid-input", 400, {"field": "data", "maxBytes": 65_536})
        norm_data = clone(data)

    cid = conversation_id or session.conversations.foreground().id
    fp_obj = {
        "conversationId": cid,
        "source": source,
        "content": content,
        "data": norm_data,
        "artifactRefs": norm_refs,
        "coalesceKey": coalesce_key,
        "wake": wake,
    }
    fp = hashlib.sha256(
        json.dumps(fp_obj, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    launch_turn: dict[str, str] | None = None
    notify_active_driver = False

    def _commit() -> dict[str, Any]:
        nonlocal launch_turn, notify_active_driver
        conv = session.get_conversation(cid)
        if conv is None:
            raise ServiceError("conversation-not-found", 404, {"conversationId": cid})

        if request_id is not None:
            prior = session._journal.records.get(post_event_key(cid, request_id))
            if isinstance(prior, dict):
                if prior.get("fingerprint") != fp:
                    raise ServiceError("request-id-conflict", 409, {"requestId": request_id})
                return {**clone(prior["receipt"]), "replayed": True}

        if conv.get("lifecycle") == "closed" or session.is_closing(cid):
            raise ServiceError("target-closed", 409, {"conversationId": cid})

        if norm_refs:
            for ref in norm_refs:
                if not _is_session_artifact_reachable(session._journal.records, ref):
                    raise ServiceError("artifact-not-found", 404, {"artifactRef": ref})

        stamp = now()
        queued = load_queued_inbox(session._journal.records, cid)
        existing_inbox = (
            next((m for m in queued if m.get("coalesceKey") == coalesce_key), None)
            if coalesce_key is not None
            else None
        )

        if existing_inbox is not None:
            coalesced = True
            coalesce_count = int(existing_inbox.get("coalesceCount", 1)) + 1
            merged_wake = _merge_wake_mode(existing_inbox.get("wake", "never"), wake)
            inbox_rec = dict(existing_inbox)
            inbox_rec["kind"] = "event"
            inbox_rec["source"] = source
            inbox_rec["content"] = content
            inbox_rec["wake"] = merged_wake
            inbox_rec.pop("wakeOnIdle", None)
            if data is not None:
                inbox_rec["data"] = clone(norm_data)
            else:
                inbox_rec.pop("data", None)
            merged_refs = list(
                dict.fromkeys([*(existing_inbox.get("artifactRefs") or []), *(norm_refs or [])])
            )
            if merged_refs:
                inbox_rec["artifactRefs"] = merged_refs
            else:
                inbox_rec.pop("artifactRefs", None)
            inbox_rec["coalesceCount"] = coalesce_count
            inbox_rec["updatedAt"] = stamp
        else:
            coalesced = False
            coalesce_count = 1
            merged_wake = wake
            inbox_rec = {
                "messageId": new_ref(),
                "kind": "event",
                "source": source,
                "targetId": cid,
                "content": content,
                "status": "queued",
                "wake": merged_wake,
                "coalesceCount": 1,
                "createdAt": stamp,
                "updatedAt": stamp,
            }
            if coalesce_key is not None:
                inbox_rec["coalesceKey"] = coalesce_key
            if data is not None:
                inbox_rec["data"] = clone(norm_data)
            if norm_refs:
                inbox_rec["artifactRefs"] = list(norm_refs)

        changes: list[dict[str, Any]] = [inbox_change(cid, inbox_rec)]

        has_pending_ask_user = any(
            r.get("kind") == "ask_user"
            for r in load_interactions(session._journal.records, conversation_id=cid, status="pending")
        )
        lifecycle = conv.get("lifecycle")
        is_paused = lifecycle == "paused"
        drv = session._driver_for(cid)
        woke = False

        if not is_paused and not has_pending_ask_user:
            if merged_wake == "always":
                if lifecycle == "idle" and not drv.is_running:
                    turn_id = new_ref()
                    turn_req_id = request_id or f"event_{inbox_rec['messageId'][:12]}"
                    upd_conv = clone(conv)
                    upd_conv["lifecycle"] = "active"
                    upd_conv["activeTurnId"] = turn_id
                    upd_conv["updatedAt"] = stamp
                    changes.append(
                        turn_change({
                            "turnId": turn_id,
                            "conversationId": cid,
                            "requestId": turn_req_id,
                            "status": "running",
                            "createdAt": stamp,
                        })
                    )
                    changes.append(conversation_change(upd_conv))
                    launch_turn = {"turn_id": turn_id, "request_id": turn_req_id}
                    woke = True
                elif drv.is_running:
                    drv._inbox_wake_pending = True
                    notify_active_driver = True
                    woke = True
            elif merged_wake == "if_active":
                if drv.is_running:
                    drv._inbox_wake_pending = True
                    notify_active_driver = True
                    woke = True

        if is_paused:
            delivery = "queued_paused"
        elif launch_turn is not None:
            delivery = "woke_idle_turn"
        elif lifecycle == "idle" and not drv.is_running:
            delivery = "queued_idle"
        else:
            delivery = "queued_active_turn"

        next_seq = session._journal.seq + 1
        receipt: dict[str, Any] = {
            "conversationId": cid,
            "messageId": inbox_rec["messageId"],
            "status": "woken" if woke else "queued",
            "delivery": delivery,
            "woke": woke,
            "coalesced": coalesced,
            "coalesceCount": coalesce_count,
            "commitSeq": next_seq,
            "replayed": False,
        }
        if request_id is not None:
            receipt["requestId"] = request_id
        if launch_turn is not None:
            receipt["turnId"] = launch_turn["turn_id"]

        if request_id is not None:
            changes.append(
                post_event_change({
                    "conversationId": cid,
                    "requestId": request_id,
                    "fingerprint": fp,
                    "receipt": clone(receipt),
                    "createdAt": stamp,
                })
            )

        seq = session.commit_changes(changes)
        receipt["commitSeq"] = seq
        if launch_turn is not None:
            drv.start_turn(
                turn_id=launch_turn["turn_id"],
                request_id=launch_turn["request_id"],
                fresh_turn=True,
            )
        return receipt

    res = await session.run_with_commit_lock(_commit)
    if launch_turn is not None:
        session.notify_state_change()
    elif notify_active_driver:
        session._driver_for(cid)._notify_boundary()
        session.notify_state_change()
    return res
