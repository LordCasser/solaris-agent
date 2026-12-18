"""Shared L1 neutral record constants, Unicode preview/contentBytes extraction, batch metadata, and zero-copy overlays.

Strictly Layer 1: depends ONLY on stdlib, Layer 0 (errors/util), and sibling ``records/`` modules.
"""

from collections.abc import Iterator, Mapping
import hashlib
import json
import math
import re
from typing import Any

from .attempt import ATTEMPT_PREFIX, MAX_SAFE_INT, parse_attempt_key
from .binding import BINDING_KEY
from .conversation import (
    CONVERSATION_PREFIX,
    SESSION_META_KEY,
    parse_inbox_key,
    parse_message_key,
    parse_pending_directive_key,
    parse_turn_key,
)
from .delegation import DELEGATION_PREFIX
from .interaction import INTERACTION_PREFIX
from . import timeline as timeline_rec

MAX_PREVIEW_CHARS = 512
DEFAULT_PREVIEW_CHARS = 160

CALL_PREFIX = "call:"
REQUEST_PREFIX = "request:"
REWIND_PREFIX = "rewind:"
REWIND_OP_PREFIX = "rewind-op:"
SIDEBAND_PREFIX = "sideband:"
SESSION_PREFIX = "session:"

VALID_MESSAGE_ROLES: frozenset[str] = frozenset({"user", "assistant", "tool", "event", "system"})
VALID_ATTEMPT_STATUSES: frozenset[str] = frozenset({"pending", "succeeded", "failed", "cancelled"})
USAGE_FIELDS: tuple[str, ...] = ("input", "output", "cacheRead", "cacheWrite", "reasoning")
_USAGE_FIELD_SET: frozenset[str] = frozenset(USAGE_FIELDS)
READABLE_CALL_STATUSES: frozenset[str] = frozenset({"succeeded", "backgrounded"})
TERMINAL_SIDEBAND_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_INLINE_ARGUMENT_BYTES = 64 * 1024


def _extract_artifact_ref_stub(
    value: Any,
    *,
    alt_key: str | None = None,
    min_bytes: int = 0,
) -> str | None:
    """Return 64-hex digest ONLY for genuine offloaded ``{refKey, bytes}`` stubs (never inline user args)."""
    if not isinstance(value, dict):
        return None
    keys = set(value)
    if keys == {"artifactRef", "bytes"}:
        ref_key = "artifactRef"
    elif alt_key is not None and keys == {alt_key, "bytes"}:
        ref_key = alt_key
    else:
        return None
    ref = value.get(ref_key)
    nbytes = value.get("bytes")
    if (
        isinstance(ref, str)
        and _HEX64_RE.fullmatch(ref) is not None
        and type(nbytes) is int
        and (nbytes > min_bytes if min_bytes > 0 else nbytes >= 0)
    ):
        return ref
    return None


def _extract_external_image_ref(part: Any) -> str | None:
    """Return externalized image ``artifactRef`` ONLY (NEVER inline ``<= 8 KiB`` image ``sha256``)."""
    if not isinstance(part, dict) or "data" in part:
        return None
    ref = part.get("artifactRef")
    if isinstance(ref, str) and _HEX64_RE.fullmatch(ref) is not None:
        return ref
    return None


def extract_physical_request_result_body_refs(raw_changes: list[dict[str, Any]]) -> dict[str, str]:
    """Capture ``request:<ref> -> resultBody.artifactRef`` BEFORE ``response.decode`` strips ``resultBody``."""
    refs: dict[str, str] = {}
    for ch in raw_changes:
        if not isinstance(ch, dict):
            continue
        key = ch.get("id")
        val = ch.get("value")
        if isinstance(key, str) and key.startswith(REQUEST_PREFIX) and isinstance(val, dict):
            rb_ref = _extract_artifact_ref_stub(val.get("resultBody"))
            if rb_ref is not None:
                refs[key[len(REQUEST_PREFIX):]] = rb_ref
    return refs


def is_timeline_key(key: str) -> bool:
    return (
        key == timeline_rec.CURRENT_KEY
        or key.startswith(timeline_rec.NODE_PREFIX)
        or key.startswith(timeline_rec.BRANCH_PREFIX)
        or key.startswith(timeline_rec.POINT_PREFIX)
    )


class OverlayRecords(Mapping[str, Any]):
    """Zero-copy read-only Mapping overlaying pending changes atop a base record map.

    Iterating keys never forces materialization of lazy values in ``base``.
    """

    __slots__ = ("_base", "_overlay")

    def __init__(self, base: Mapping[str, Any], overlay: dict[str, Any]) -> None:
        self._base = base
        self._overlay = overlay

    def __getitem__(self, key: str) -> Any:
        if key in self._overlay:
            return self._overlay[key]
        return self._base[key]

    def get(self, key: str, default: Any = None) -> Any:
        if key in self._overlay:
            return self._overlay[key]
        return self._base.get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self._overlay or key in self._base

    def __iter__(self) -> Iterator[str]:
        yield from self._base
        for key in self._overlay:
            if key not in self._base:
                yield key

    def __len__(self) -> int:
        extra = sum(1 for key in self._overlay if key not in self._base)
        return len(self._base) + extra


class MutableOverlay:
    """Lightweight mutable candidate overlay avoiding O(N) ``dict(records)`` cloning in codec paths."""

    __slots__ = ("_base", "_overlay")

    def __init__(self, base: Mapping[str, Any]) -> None:
        self._base = base
        self._overlay: dict[str, Any] = {}

    def get(self, key: str, default: Any = None) -> Any:
        if key in self._overlay:
            return self._overlay[key]
        return self._base.get(key, default)

    def __getitem__(self, key: str) -> Any:
        if key in self._overlay:
            return self._overlay[key]
        return self._base[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self._overlay[key] = value

    def __contains__(self, key: object) -> bool:
        return key in self._overlay or key in self._base

    def update_pairs(self, pairs: Any) -> None:
        for key, value in pairs:
            self._overlay[key] = value


def truncate_preview(preview: str, max_preview_chars: int) -> str:
    """Truncate ``preview`` to at most ``max_preview_chars`` Unicode scalar code points."""
    if max_preview_chars <= 0 or not preview:
        return ""
    return preview[:max_preview_chars]


def extract_message_text_and_preview(
    msg: dict[str, Any],
    max_preview_chars: int = MAX_PREVIEW_CHARS,
) -> tuple[int, str, list[str]]:
    """Compute ``(content_bytes, preview, image_artifact_refs)`` from a logical post-hydration message.

    Cross-language rules:
    - Real text is ``msg["content"]`` if non-empty str; else ``"\\n"``-joined non-empty text segments
      from ``msg["parts"]``; else ``""``.
    - ``contentBytes`` is strictly ``len(real_text.encode("utf-8"))`` (``0`` for image-only messages).
    - ``previewSource`` is ``real_text`` if non-empty, else ``"[image]"`` if ``parts`` contains at
      least one ``type == "image"`` part, else ``""``.
    - ``preview`` truncates ``previewSource`` to ``max_preview_chars`` Unicode scalar code points.
    """
    content = msg.get("content")
    parts = msg.get("parts")
    real_text = ""
    if isinstance(content, str) and len(content) > 0:
        real_text = content
    elif isinstance(parts, list) and len(parts) > 0:
        segments = [
            p["text"]
            for p in parts
            if isinstance(p, dict)
            and p.get("type") == "text"
            and isinstance(p.get("text"), str)
            and len(p["text"]) > 0
        ]
        if segments:
            real_text = "\n".join(segments)

    content_bytes = len(real_text.encode("utf-8"))
    has_image = isinstance(parts, list) and any(
        isinstance(p, dict) and p.get("type") == "image"
        for p in parts
    )
    if len(real_text) > 0:
        preview_source = real_text
    elif has_image:
        preview_source = "[image]"
    else:
        preview_source = ""
    preview = truncate_preview(preview_source, max_preview_chars)

    image_refs: list[str] = []
    if isinstance(parts, list):
        seen: set[str] = set()
        for part in parts:
            ref = _extract_external_image_ref(part)
            if ref is not None and ref not in seen:
                seen.add(ref)
                image_refs.append(ref)

    return content_bytes, preview, image_refs


def _safe_nonneg_int(val: Any) -> int | None:
    """Validate one JSON non-negative safe integer (accepting whole floats, rejecting bool/None/NaN/Inf)."""
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if 0 <= val <= MAX_SAFE_INT else None
    if isinstance(val, float):
        if math.isfinite(val) and 0 <= val <= MAX_SAFE_INT and val == math.floor(val):
            return int(val)
        return None
    return None


def _attempt_digest(val: dict[str, Any]) -> str:
    try:
        raw = json.dumps(val, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        raw = repr(val)
    return hashlib.sha256(raw.encode("utf-8", errors="replace")).hexdigest()


def extract_message_meta(cid: str, index: int, val: dict[str, Any]) -> dict[str, Any]:
    """Extract logical secondary metadata for one ``conv:<cid>:msg:<index>`` record (post-hydration)."""
    role = val.get("role") if isinstance(val.get("role"), str) else ""
    content_bytes, preview, image_refs = extract_message_text_and_preview(val, MAX_PREVIEW_CHARS)
    raw_tool_calls = val.get("toolCalls")
    tool_calls = raw_tool_calls if isinstance(raw_tool_calls, list) else []
    stored_created = val.get("createdAt") if isinstance(val.get("createdAt"), str) else None
    public_created = None if role == "tool" else stored_created

    entry: dict[str, Any] = {
        "cid": cid,
        "index": index,
        "role": role,
        "turnId": val.get("turnId") if isinstance(val.get("turnId"), str) else None,
        "createdAt": public_created,
        "hasToolCalls": len(tool_calls) > 0,
        "toolCallCount": len(tool_calls),
        "contentBytes": content_bytes,
        "preview": preview,
    }
    if role == "event":
        ev_name = val.get("event")
        if isinstance(ev_name, str) and ev_name:
            entry["event"] = ev_name
    if stored_created is not None and stored_created != public_created:
        entry["storedCreatedAt"] = stored_created
    if image_refs:
        entry["imageArtifactRefs"] = image_refs
    if role == "tool":
        call_ref = val.get("callRef")
        if isinstance(call_ref, str) and call_ref:
            entry["callRef"] = call_ref
        call_id = val.get("callId")
        if isinstance(call_id, str) and call_id and "callRef" not in entry:
            entry["callId"] = call_id
        if isinstance(val.get("name"), str):
            entry["name"] = val["name"]
        entry["isError"] = bool(val.get("isError", False))
    elif role == "assistant":
        if tool_calls:
            refs: list[str] = []
            for tc in tool_calls:
                if isinstance(tc, dict):
                    ref = tc.get("callRef") or tc.get("id")
                    if isinstance(ref, str) and ref:
                        refs.append(ref)
            if refs:
                entry["assistantToolCallRefs"] = refs
        resp_ref = val.get("responseRef")
        if isinstance(resp_ref, str) and resp_ref:
            entry["responseRef"] = resp_ref
    return entry


def extract_attempt_meta(key: str, val: dict[str, Any]) -> dict[str, Any]:
    """Extract logical secondary metadata for one ``attempt:<ref>[:<n>]`` record."""
    malformed = False
    parsed = parse_attempt_key(key)
    if parsed is None:
        malformed = True
        key_req_ref = key[len(ATTEMPT_PREFIX):]
        key_num = None
    else:
        key_req_ref, key_num = parsed

    raw_req_ref = val.get("requestRef")
    if raw_req_ref is not None and (not isinstance(raw_req_ref, str) or raw_req_ref != key_req_ref):
        malformed = True
    req_ref = key_req_ref

    raw_num = val.get("number")
    num_int = _safe_nonneg_int(raw_num)
    if num_int is None or num_int < 1:
        malformed = True
        number = key_num if key_num is not None else 0
    else:
        number = num_int
        if key_num is not None and key_num != number:
            malformed = True

    status = val.get("status")
    if not isinstance(status, str) or status not in VALID_ATTEMPT_STATUSES:
        malformed = True
        status_str = status if isinstance(status, str) else ""
    else:
        status_str = status

    usage_out: dict[str, int] | None = None
    if "usage" in val and val["usage"] is not None:
        raw_usage = val["usage"]
        if not isinstance(raw_usage, dict):
            malformed = True
        else:
            parsed_usage: dict[str, int] = {}
            for field in USAGE_FIELDS:
                if field not in raw_usage:
                    continue
                iv = _safe_nonneg_int(raw_usage[field])
                if iv is None:
                    malformed = True
                else:
                    parsed_usage[field] = iv
            if parsed_usage:
                usage_out = parsed_usage

    final_out: list[str] | None = None
    if "finalFields" in val and val["finalFields"] is not None:
        raw_ff = val["finalFields"]
        if not isinstance(raw_ff, list):
            malformed = True
        else:
            seen_ff: set[str] = set()
            ff_list: list[str] = []
            for item in raw_ff:
                if (
                    not isinstance(item, str)
                    or item not in _USAGE_FIELD_SET
                    or usage_out is None
                    or item not in usage_out
                ):
                    malformed = True
                elif item not in seen_ff:
                    seen_ff.add(item)
                    ff_list.append(item)
            if ff_list:
                final_out = ff_list

    if usage_out is not None and final_out is not None:
        ff_set = set(final_out)
        if "input" in ff_set and "cacheRead" in ff_set and usage_out["cacheRead"] > usage_out["input"]:
            malformed = True
        if "input" in ff_set and "cacheWrite" in ff_set and usage_out["cacheWrite"] > usage_out["input"]:
            malformed = True
        if (
            "input" in ff_set
            and "cacheRead" in ff_set
            and "cacheWrite" in ff_set
            and usage_out["cacheRead"] + usage_out["cacheWrite"] > usage_out["input"]
        ):
            malformed = True
        if "output" in ff_set and "reasoning" in ff_set and usage_out["reasoning"] > usage_out["output"]:
            malformed = True

    return {
        "key": key,
        "ref": req_ref,
        "requestRef": req_ref,
        "number": number,
        "conversationId": val.get("conversationId") if isinstance(val.get("conversationId"), str) else None,
        "turnId": val.get("turnId") if isinstance(val.get("turnId"), str) else None,
        "model": val.get("model") if isinstance(val.get("model"), str) and val["model"] else None,
        "purpose": val.get("purpose") if isinstance(val.get("purpose"), str) and val["purpose"] else None,
        "status": status_str,
        "usage": usage_out,
        "finalFields": final_out,
        "malformed": malformed,
        "digest": _attempt_digest(val),
    }


def extract_delegation_meta(key: str, val: dict[str, Any]) -> dict[str, Any]:
    """Extract logical secondary metadata for one ``delegation:<callRef>`` record."""
    dref = (
        val.get("delegationRef")
        if isinstance(val.get("delegationRef"), str) and val["delegationRef"]
        else key[len(DELEGATION_PREFIX):]
    )
    entry: dict[str, Any] = {
        "key": key,
        "delegationRef": dref,
        "delegatorConversationId": (
            val.get("delegatorConversationId")
            if isinstance(val.get("delegatorConversationId"), str)
            else None
        ),
        "delegatorTurnId": val.get("delegatorTurnId") if isinstance(val.get("delegatorTurnId"), str) else None,
        "targetConversationId": (
            val.get("targetConversationId")
            if isinstance(val.get("targetConversationId"), str)
            else None
        ),
        "targetTurnId": val.get("targetTurnId") if isinstance(val.get("targetTurnId"), str) else None,
        "kind": val.get("kind") if isinstance(val.get("kind"), str) else None,
        "status": val.get("status") if isinstance(val.get("status"), str) else None,
        "deliveredToDelegator": bool(val.get("deliveredToDelegator", False)),
        "observedByDelegator": bool(val.get("observedByDelegator", False)),
        "hasArtifactRefs": bool(val.get("artifactRefs")),
    }
    raw_refs = val.get("artifactRefs")
    if isinstance(raw_refs, list):
        refs = [r for r in raw_refs if isinstance(r, str) and r]
        if refs:
            entry["artifactRefs"] = refs
    raw_prods = val.get("producerCallRefs")
    if isinstance(raw_prods, dict):
        prods = {k: v for k, v in raw_prods.items() if isinstance(k, str) and isinstance(v, str)}
        if prods:
            entry["producerCallRefs"] = prods
    return entry


def extract_search_tools_admitted(val: Mapping[str, Any]) -> list[str]:
    """Extract explicitly admitted deferred tool names from a succeeded ``search_tools`` call record.

    Prefers explicit ``admitted`` in ``evidence.value`` or ``receiptContent`` (honoring explicit ``[]``),
    falling back to ``discovery.admitted`` only when neither carries an explicit ``admitted`` list.
    """
    if val.get("name") != "search_tools" or val.get("status") != "succeeded":
        return []
    ev_obj = val.get("evidence")
    if isinstance(ev_obj, dict) and isinstance(ev_obj.get("value"), dict):
        raw_adm = ev_obj["value"].get("admitted")
        if isinstance(raw_adm, list):
            return [n for n in raw_adm if isinstance(n, str) and n]
    rc = val.get("receiptContent")
    if isinstance(rc, str) and rc:
        try:
            parsed = json.loads(rc)
        except Exception:
            parsed = None
        if isinstance(parsed, dict) and isinstance(parsed.get("admitted"), list):
            return [n for n in parsed["admitted"] if isinstance(n, str) and n]
    disc = val.get("discovery")
    if isinstance(disc, dict) and isinstance(disc.get("admitted"), list):
        return [n for n in disc["admitted"] if isinstance(n, str) and n]
    return []


def extract_call_meta(key: str, val: dict[str, Any], change_index: int) -> dict[str, Any]:
    """Extract logical secondary metadata for one ``call:<ref>`` record."""
    call_ref = val.get("callRef") if isinstance(val.get("callRef"), str) and val["callRef"] else key[len(CALL_PREFIX):]
    status = val.get("status") if isinstance(val.get("status"), str) else None
    name = val.get("name") if isinstance(val.get("name"), str) else None
    entry: dict[str, Any] = {
        "callRef": call_ref,
        "conversationId": val.get("conversationId") if isinstance(val.get("conversationId"), str) else None,
        "turnId": val.get("turnId") if isinstance(val.get("turnId"), str) else None,
        "name": name,
        "status": status,
        "dispatchStarted": bool(val.get("dispatchStarted", False)),
        "changeIndex": change_index,
    }
    if name == "search_tools" and status == "succeeded":
        names = extract_search_tools_admitted(val)
        if names:
            entry["isAdmittedSearchTools"] = True
            entry["admittedToolNames"] = names

    cont = val.get("continuation")
    p1: str | None = None
    cont_digest: str | None = None
    cont_art_ref: str | None = None
    if isinstance(cont, dict):
        if isinstance(cont.get("p1"), str) and cont["p1"]:
            p1 = cont["p1"]
            entry["p1"] = p1
        if isinstance(cont.get("digest"), str) and cont["digest"]:
            cont_digest = cont["digest"]
            entry["continuationDigest"] = cont_digest
        if isinstance(cont.get("artifactRef"), str) and cont["artifactRef"]:
            cont_art_ref = cont["artifactRef"]
            entry["continuationArtifactRef"] = cont_art_ref
        cont_bytes = _safe_nonneg_int(cont.get("bytes"))
        if cont_bytes is not None:
            entry["continuationBytes"] = cont_bytes

    ev = val.get("evidence")
    ev_art_ref: str | None = None
    if isinstance(ev, dict) and isinstance(ev.get("artifactRef"), str) and ev["artifactRef"]:
        ev_art_ref = ev["artifactRef"]
        entry["evidenceArtifactRef"] = ev_art_ref

    raw_args = val.get("rawArguments")
    if val.get("argumentsOversized") is True:
        entry["argumentsOversized"] = True
        ov_bytes = _safe_nonneg_int(val.get("argumentsBytes"))
        if ov_bytes is not None:
            entry["argumentsBytes"] = ov_bytes
    else:
        arg_ref = _extract_artifact_ref_stub(
            raw_args,
            alt_key="argumentsRef",
            min_bytes=_INLINE_ARGUMENT_BYTES,
        )
        if arg_ref is not None:
            entry["argsArtifactRef"] = arg_ref
            arg_bytes = _safe_nonneg_int(raw_args.get("bytes")) if isinstance(raw_args, dict) else None
            if arg_bytes is not None:
                entry["argumentsBytes"] = arg_bytes
        elif isinstance(raw_args, str):
            entry["argumentsBytes"] = len(raw_args.encode("utf-8"))

    prepared = val.get("prepared")
    prep_ref = _extract_artifact_ref_stub(
        prepared,
        alt_key="preparedRef",
        min_bytes=_INLINE_ARGUMENT_BYTES,
    )
    if prep_ref is not None:
        entry["preparedArtifactRef"] = prep_ref

    rparts = val.get("receiptParts")
    if isinstance(rparts, list):
        rrefs: list[str] = []
        seen_r: set[str] = set()
        for p in rparts:
            ref = _extract_external_image_ref(p)
            if ref is not None and ref not in seen_r:
                seen_r.add(ref)
                rrefs.append(ref)
        if rrefs:
            entry["receiptImageRefs"] = rrefs

    if status in READABLE_CALL_STATUSES and (p1 or cont_digest or ev_art_ref):
        entry["isOwnArtifact"] = True

    sched = val.get("schedule")
    if isinstance(sched, dict):
        if isinstance(sched.get("ack"), str):
            entry["scheduleAck"] = sched["ack"]
        if sched.get("delivered") is True:
            entry["scheduleDelivered"] = True
        if type(sched.get("terminalOrder")) is int:
            entry["scheduleTerminalOrder"] = sched["terminalOrder"]
    return entry


def extract_request_meta(
    key: str,
    val: dict[str, Any],
    *,
    result_body_artifact_ref: str | None = None,
) -> dict[str, Any]:
    """Extract logical secondary metadata for one ``request:<ref>`` record (omitting messages/result body)."""
    req_ref = key[len(REQUEST_PREFIX):]
    owner = val.get("owner") if isinstance(val.get("owner"), dict) else {}
    entry: dict[str, Any] = {
        "requestRef": req_ref,
        "conversationId": owner.get("conversationId") if isinstance(owner.get("conversationId"), str) else None,
        "model": val.get("model") if isinstance(val.get("model"), str) else None,
        "purpose": val.get("purpose") if isinstance(val.get("purpose"), str) else None,
        "hasResult": isinstance(val.get("result"), dict),
    }
    if isinstance(owner.get("turnId"), str):
        entry["turnId"] = owner["turnId"]
    if isinstance(val.get("announcedToolPool"), dict):
        entry["hasAnnouncedToolPool"] = True
    raw_est = val.get("estimatedInputTokens")
    if type(raw_est) is not int:
        b = val.get("budget")
        raw_est = b.get("estimatedInputTokens") if isinstance(b, dict) else None
    if type(raw_est) is int and raw_est >= 0:
        entry["estimatedInputTokens"] = raw_est
    mb_hash = val.get("modelBindingHash")
    if isinstance(mb_hash, str) and mb_hash:
        entry["modelBindingHash"] = mb_hash
    rb_ref = result_body_artifact_ref or _extract_artifact_ref_stub(val.get("resultBody"))
    if isinstance(rb_ref, str) and rb_ref:
        entry["resultBodyArtifactRef"] = rb_ref
    return entry


def extract_batch_meta(
    logical_changes: list[dict[str, Any]],
    *,
    request_result_body_refs: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Extract per-commit-row secondary metadata from post-hydration logical changes + pre-hydration resultBody refs."""
    messages: list[dict[str, Any]] = []
    attempts: list[dict[str, Any]] = []
    calls: list[dict[str, Any]] = []
    requests: list[dict[str, Any]] = []
    turns: list[dict[str, Any]] = []
    interactions: list[dict[str, Any]] = []
    inboxes: list[dict[str, Any]] = []
    pending_directives: list[dict[str, Any]] = []
    delegations: list[dict[str, Any]] = []
    sidebands: list[dict[str, Any]] = []
    timeline_entries: list[list[Any]] = []
    rewinds: list[dict[str, Any]] = []

    for change_index, ch in enumerate(logical_changes):
        key = ch.get("id")
        val = ch.get("value")
        if not isinstance(key, str) or not isinstance(val, dict):
            continue

        if is_timeline_key(key):
            timeline_entries.append([key, dict(val)])
            continue

        if key.startswith(CALL_PREFIX):
            calls.append(extract_call_meta(key, val, change_index))
            continue

        if key.startswith(ATTEMPT_PREFIX):
            attempts.append(extract_attempt_meta(key, val))
            continue

        if key.startswith(REQUEST_PREFIX):
            rref = key[len(REQUEST_PREFIX):]
            rb_ref = request_result_body_refs.get(rref) if request_result_body_refs else None
            requests.append(extract_request_meta(key, val, result_body_artifact_ref=rb_ref))
            continue

        if key.startswith(DELEGATION_PREFIX):
            delegations.append(extract_delegation_meta(key, val))
            continue

        if key.startswith(INTERACTION_PREFIX):
            interactions.append({
                "key": key,
                "conversationId": val.get("conversationId") if isinstance(val.get("conversationId"), str) else None,
                "status": val.get("status") if isinstance(val.get("status"), str) else None,
            })
            continue

        if key.startswith(SIDEBAND_PREFIX):
            sidebands.append({
                "key": key,
                "status": val.get("status") if isinstance(val.get("status"), str) else None,
            })
            continue

        if key.startswith(REWIND_PREFIX) or key.startswith(REWIND_OP_PREFIX):
            rw: dict[str, Any] = {"key": key}
            if isinstance(val.get("branchId"), str):
                rw["branchId"] = val["branchId"]
            if isinstance(val.get("createdAt"), str):
                rw["createdAt"] = val["createdAt"]
            rewinds.append(rw)
            continue

        if key.startswith("conv:"):
            parsed_msg = parse_message_key(key)
            if parsed_msg is not None:
                messages.append(extract_message_meta(parsed_msg[0], parsed_msg[1], val))
                continue
            parsed_turn = parse_turn_key(key)
            if parsed_turn is not None:
                t_entry: dict[str, Any] = {
                    "cid": parsed_turn[0],
                    "turnId": parsed_turn[1],
                    "status": val.get("status") if isinstance(val.get("status"), str) else None,
                    "createdAt": val.get("createdAt") if isinstance(val.get("createdAt"), str) else None,
                }
                if isinstance(val.get("finishedAt"), str):
                    t_entry["finishedAt"] = val["finishedAt"]
                if isinstance(val.get("completedAt"), str):
                    t_entry["completedAt"] = val["completedAt"]
                if isinstance(val.get("responseRef"), str) and val["responseRef"]:
                    t_entry["responseRef"] = val["responseRef"]
                turns.append(t_entry)
                continue
            parsed_inbox = parse_inbox_key(key)
            if parsed_inbox is not None:
                inboxes.append({
                    "key": key,
                    "cid": parsed_inbox[0],
                    "status": val.get("status") if isinstance(val.get("status"), str) else None,
                    "hasArtifactRefs": bool(val.get("artifactRefs")),
                })
                continue
            parsed_pd = parse_pending_directive_key(key)
            if parsed_pd is not None:
                pending_directives.append({
                    "key": key,
                    "cid": parsed_pd[0],
                    "status": val.get("status") if isinstance(val.get("status"), str) else None,
                })
                continue

    meta: dict[str, Any] = {
        "messages": messages,
        "attempts": attempts,
        "calls": calls,
        "requests": requests,
    }
    if turns:
        meta["turns"] = turns
    if interactions:
        meta["interactions"] = interactions
    if inboxes:
        meta["inboxes"] = inboxes
    if pending_directives:
        meta["pendingDirectives"] = pending_directives
    if delegations:
        meta["delegations"] = delegations
    if sidebands:
        meta["sidebands"] = sidebands
    if timeline_entries:
        meta["timeline"] = timeline_entries
    if rewinds:
        meta["rewinds"] = rewinds
    return meta


def max_iso_timestamp(*candidates: Any) -> str | None:
    """Return lexicographical maximum across non-empty ISO-8601 UTC timestamp strings."""
    best: str | None = None
    for cand in candidates:
        if isinstance(cand, str) and cand:
            if best is None or cand > best:
                best = cand
    return best


def extract_root_profile_id(
    meta: dict[str, Any] | None,
    root_conv: dict[str, Any] | None = None,
) -> str:
    """Cross-language unified rootProfileId: ``session:meta.rootProfileId ?? conversation:<root>.profileKey``."""
    if isinstance(meta, dict):
        rp = meta.get("rootProfileId")
        if isinstance(rp, str) and rp:
            return rp
    if isinstance(root_conv, dict):
        pk = root_conv.get("profileKey")
        if isinstance(pk, str) and pk:
            return pk
    return ""


def compute_summary_from_parts(
    *,
    meta: dict[str, Any] | None,
    binding: dict[str, Any] | None,
    conversations: dict[str, dict[str, Any]],
    active_messages_by_conv: Mapping[str, Mapping[int, tuple[int, dict[str, Any]]]],
    active_turns_by_conv: Mapping[str, Mapping[str, tuple[int, dict[str, Any]]]],
    active_branch: dict[str, Any] | None,
    rewinds: list[dict[str, Any]],
) -> dict[str, Any]:
    """Deterministically derive ``manifest.summary`` from active-branch working set + secondary metadata.

    Never reads filesystem ``mtime``; 100% identical across warm open, cold open, rewind, and fork.
    """
    meta_dict = meta if isinstance(meta, dict) else {}
    created_at = meta_dict.get("createdAt") if isinstance(meta_dict.get("createdAt"), str) else ""
    raw_root_cid = meta_dict.get("rootConversationId")
    root_cid = raw_root_cid if isinstance(raw_root_cid, str) and raw_root_cid else "main"
    fg_cid = (
        meta_dict.get("foregroundConversationId")
        if isinstance(meta_dict.get("foregroundConversationId"), str) and meta_dict["foregroundConversationId"]
        else root_cid
    )
    root_conv = conversations.get(root_cid) or (next(iter(conversations.values()), None) if conversations else None)
    root_profile_id = extract_root_profile_id(meta_dict, root_conv)

    conv_msg_counts: dict[str, int] = {}
    updated_at: str | None = max_iso_timestamp(
        created_at,
        meta_dict.get("updatedAt"),
        binding.get("boundAt") if isinstance(binding, dict) else None,
        active_branch.get("createdAt") if isinstance(active_branch, dict) else None,
    )

    active_branch_id = (
        active_branch.get("branchId") if isinstance(active_branch, dict) else None
    )
    if isinstance(active_branch_id, str) and active_branch_id:
        for rw in rewinds:
            if rw.get("branchId") == active_branch_id:
                updated_at = max_iso_timestamp(updated_at, rw.get("createdAt"))

    for cid in sorted(conversations):
        conv = conversations[cid]
        if not isinstance(conv, dict):
            continue
        updated_at = max_iso_timestamp(updated_at, conv.get("createdAt"), conv.get("updatedAt"))
        slots = active_messages_by_conv.get(cid)
        if slots is not None:
            conv_msg_counts[cid] = len(slots)
            for _seq, m_meta in slots.values():
                updated_at = max_iso_timestamp(
                    updated_at,
                    m_meta.get("storedCreatedAt") or m_meta.get("createdAt"),
                )
        else:
            mc = conv.get("messageCount")
            conv_msg_counts[cid] = mc if type(mc) is int and mc >= 0 else 0

        tmap = active_turns_by_conv.get(cid)
        if tmap is not None:
            for _seq, t_meta in tmap.values():
                updated_at = max_iso_timestamp(
                    updated_at,
                    t_meta.get("createdAt"),
                    t_meta.get("completedAt"),
                    t_meta.get("finishedAt"),
                )

    summary: dict[str, Any] = {
        "createdAt": created_at,
        "updatedAt": updated_at or created_at,
        "rootProfileId": root_profile_id,
        "foregroundConversationId": fg_cid,
        "conversationMessageCounts": conv_msg_counts,
    }
    if isinstance(meta_dict.get("metadata"), dict):
        summary["metadata"] = meta_dict["metadata"]
    return summary


__all__ = [
    "ATTEMPT_PREFIX",
    "BINDING_KEY",
    "CALL_PREFIX",
    "CONVERSATION_PREFIX",
    "DEFAULT_PREVIEW_CHARS",
    "DELEGATION_PREFIX",
    "MAX_PREVIEW_CHARS",
    "MutableOverlay",
    "OverlayRecords",
    "READABLE_CALL_STATUSES",
    "REQUEST_PREFIX",
    "REWIND_OP_PREFIX",
    "REWIND_PREFIX",
    "SESSION_META_KEY",
    "SESSION_PREFIX",
    "SIDEBAND_PREFIX",
    "TERMINAL_SIDEBAND_STATUSES",
    "USAGE_FIELDS",
    "VALID_ATTEMPT_STATUSES",
    "VALID_MESSAGE_ROLES",
    "compute_summary_from_parts",
    "extract_attempt_meta",
    "extract_batch_meta",
    "extract_call_meta",
    "extract_delegation_meta",
    "extract_message_meta",
    "extract_message_text_and_preview",
    "extract_physical_request_result_body_refs",
    "extract_request_meta",
    "extract_root_profile_id",
    "is_timeline_key",
    "max_iso_timestamp",
    "truncate_preview",
]
