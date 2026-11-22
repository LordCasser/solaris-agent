"""Public tool fact pages over an original input's fixed journal path."""

import base64
import binascii
import json
import re

from ..core.surface import fact_scope
from ..core.surface.facts import tool_facts
from ..core.tool.evidence import serialize
from ..errors import ServiceError
from ..records import checkpoint, timeline
from . import history, usage
from .fact_read import MaterialRead, with_undeclared_calls

_SAFE_INTEGER = 2**53 - 1
_CURSOR_FIELDS = {"kind", "sessionId", "channel", "requestId", "scope",
                  "branchId", "head", "untilCommit", "nextPosition"}
_CURSOR_TEXT = re.compile(r"[A-Za-z0-9_-]+")


def read(session, *, request_id, conversation_id=None, investigation_ref=None,
         until_commit=None, cursor=None, limit=50, max_bytes=65536) -> dict:
    """Capture before callbacks; authorize only the final bounded page."""
    scope = {"requestId": request_id}
    if conversation_id is not None:
        scope["conversationId"] = conversation_id
    if investigation_ref is not None:
        scope["investigationRef"] = investigation_ref
    fact_scope._check_scope(scope)
    if (type(limit) is not int or not 1 <= limit <= 100
            or type(max_bytes) is not int or not 256 <= max_bytes <= 65536):
        raise ServiceError("invalid-fact-range", 400)
    usage._metadata_open(session)
    physical_seq = session._journal.seq
    _check_commit(until_commit, physical_seq)
    binding = None if cursor is None else _decode(session, cursor, scope)
    if binding is not None and until_commit is not None and (
            until_commit != binding["untilCommit"]):
        raise ServiceError("invalid-cursor", 400)
    full = session._journal.snapshot(until_seq=physical_seq)
    owner = usage._metadata_owner(full)
    runtime = {"active_tool_calls": list(session._active_tool_calls)}
    location_error = None
    try:
        index = timeline.checked_timeline(full)
        origin, producer_scope = _origin(
            session, full, index, scope, physical_seq, set())
        upper = (binding["untilCommit"] if binding is not None
                 else until_commit)
        if upper is None:
            upper = origin.until_commit
        if binding is not None and upper > origin.until_commit:
            raise ServiceError("invalid-cursor", 400)
        _check_commit(upper, origin.until_commit)
        view = _path(session, index, origin.branch_id, upper)
        if binding is not None and (binding["branchId"] != view.branch_id
                                    or binding["head"] != view.head):
            raise ServiceError("invalid-cursor", 400)
        # A sibling named by the assistant and missing its call record is a
        # read-side fact. The journal snapshot underneath is left untouched.
        view = history.Snapshot(
            with_undeclared_calls(view.records), view.branch_id, view.head,
            view.until_commit, view.seqs)
        selected = fact_scope.selected_calls(view.records, producer_scope)
    except ServiceError as error:
        location_error = error
    usage._authorize_metadata_read(session, owner)
    if session.kind == "generation":
        raise ServiceError("unsupported-capability", 400)
    if location_error is not None:
        raise location_error
    position = 0 if binding is None else binding["nextPosition"]
    if binding is not None and not 0 < position < len(selected):
        raise ServiceError("invalid-cursor", 400)
    token = {"kind": "tool-facts", "sessionId": session.session_id,
             "channel": session.channel.name, "requestId": request_id,
             "scope": {key: value for key, value in scope.items()
                       if key != "requestId"},
             "branchId": view.branch_id, "head": view.head,
             "untilCommit": view.until_commit}
    page = _page(view, producer_scope, runtime, position, limit, max_bytes, token)
    material = MaterialRead(session, owner, full)
    producers = [(view, view.records["call:" + item["callRef"]],
                  item["conversationId"]) for item in page["items"]]
    material.authorize(producers)
    usage._authorize_metadata_read(session, owner)
    # The final walk checks the actual prepared closure again; cached pure
    # values never stand in for a current permission decision.
    material.authorize(producers)
    usage._metadata_open(session)
    usage._belongs(session, owner)
    return page


def _check_commit(value, upper) -> None:
    if value is not None and (type(value) is not int
                              or not 1 <= value <= min(upper, _SAFE_INTEGER)):
        raise ServiceError("invalid-commit", 400)


def _path(session, index, branch_id, upper, *, head=None,
          inherited_prefix=False) -> history.Snapshot:
    if branch_id is None:
        if index["branches"] or head is not None:
            raise ServiceError("corrupt-session", 503)
        return history.Snapshot(session._journal.snapshot(until_seq=upper),
                                None, None, upper, None)
    branch = index["branches"].get(branch_id)
    if branch is None:
        raise ServiceError("corrupt-session", 503)
    path = timeline.chain(index, branch["head"])
    if head is not None:
        if head not in path:
            raise ServiceError("corrupt-session", 503)
        path = path[:path.index(head) + 1]
    if not inherited_prefix and upper < branch["createdSeq"]:
        raise ServiceError("invalid-commit", 400)
    path = tuple(node for node in path if index["nodes"][node]["seq"] <= upper)
    if not path or head is not None and path[-1] != head:
        raise ServiceError("invalid-commit", 400)
    seqs = history.operation_seqs(
        session, index, path, branch_id, upper,
        {index["nodes"][node]["seq"] for node in path})
    return history.Snapshot(
        session._journal.snapshot(seqs=seqs, until_seq=upper),
        branch_id, path[-1], upper, seqs)


def _origin(session, full, index, scope, upper, seen):
    """Resolve explicit continuation edges without relabeling original owners."""
    request_id = scope["requestId"]
    if request_id in seen:
        raise ServiceError("corrupt-session", 503)
    seen.add(request_id)
    record = full.get("input:" + request_id)
    if record is None:
        raise ServiceError("investigation-forbidden", 403)
    if not isinstance(record, dict) or record.get("requestId") != request_id:
        raise ServiceError("corrupt-session", 503)
    branch_id = record.get("branchId")
    if index["branches"] and (not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("corrupt-session", 503)
    view = _path(session, index, branch_id, upper)
    try:
        fact_scope.selected_calls(view.records, scope)
        return view, scope
    except ServiceError as error:
        if error.code != "investigation-forbidden":
            raise
    continuation = record.get("continuation")
    if (full["session"].get("kind") != "workflow"
            or "investigationRef" not in scope or continuation is None):
        raise ServiceError("investigation-forbidden", 403)
    if (not isinstance(continuation, dict)
            or set(continuation) != {"requestId", "head"}
            or any(not isinstance(value, str) or not value
                   for value in continuation.values())):
        raise ServiceError("corrupt-session", 503)
    head = continuation["head"]
    node = index["nodes"].get(head)
    if node is None or node["seq"] > upper:
        raise ServiceError("corrupt-session", 503)
    prefix = _path(session, index, branch_id, node["seq"], head=head,
                   inherited_prefix=True)
    workflow = checkpoint.checked_workflow(prefix.records.get("workflow"))
    root = scope["investigationRef"]
    entries = [entry for entry in workflow["investigations"].values()
               if entry["conversationKey"] == root]
    if len(entries) != 1 or entries[0]["status"] != "completed":
        raise ServiceError("investigation-forbidden", 403)
    conversation = prefix.records.get(root)
    turn = (prefix.records.get("turn:" + conversation.get("turnId", ""))
            if isinstance(conversation, dict) else None)
    if (not isinstance(turn, dict) or turn.get("status") != "completed"
            or conversation.get("parent") is not None):
        raise ServiceError("corrupt-session", 503)
    source = continuation["requestId"]
    if "input:" + source not in prefix.records:
        raise ServiceError("corrupt-session", 503)
    return _origin(session, full, index, {**scope, "requestId": source},
                   node["seq"], seen)


def _page(view, scope, runtime, position, limit, max_bytes, binding):
    for force_refs in (False, True):
        projected = tool_facts(view.records, view.until_commit, scope=scope,
                               runtime=runtime, cursor=position, limit=limit,
                               force_refs=force_refs)
        items = projected["items"]
        while True:
            next_position = (position + len(items)
                             if projected["nextCursor"] is not None
                             or len(items) < len(projected["items"]) else None)
            page = {"untilCommit": view.until_commit, "items": items,
                    "nextCursor": (None if next_position is None else
                                   _encode({**binding,
                                            "nextPosition": next_position}))}
            if len(serialize(page)) <= max_bytes:
                return page
            if not force_refs:
                break
            if len(items) <= 1:
                raise ServiceError("fact-page-too-small", 400)
            items = items[:-1]


def _encode(binding) -> str:
    return base64.urlsafe_b64encode(serialize(binding)).rstrip(b"=").decode("ascii")


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate cursor key")
        result[key] = value
    return result


def _decode(session, cursor, scope):
    if not isinstance(cursor, str) or _CURSOR_TEXT.fullmatch(cursor) is None:
        raise ServiceError("invalid-cursor", 400)
    try:
        data = base64.b64decode(cursor + "=" * (-len(cursor) % 4),
                                altchars=b"-_", validate=True)
        binding = json.loads(data, object_pairs_hook=_unique)
        if base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii") != cursor:
            raise ValueError("noncanonical base64")
    except (ValueError, UnicodeError, binascii.Error):
        raise ServiceError("invalid-cursor", 400) from None
    if (not isinstance(binding, dict) or set(binding) != _CURSOR_FIELDS
            or binding["kind"] != "tool-facts"
            or binding["sessionId"] != session.session_id
            or binding["channel"] != session.channel.name
            or binding["requestId"] != scope["requestId"]
            or binding["scope"] != {key: value for key, value in scope.items()
                                     if key != "requestId"}
            or type(binding["untilCommit"]) is not int
            or not 1 <= binding["untilCommit"] <= _SAFE_INTEGER
            or type(binding["nextPosition"]) is not int
            or binding["nextPosition"] <= 0
            or any(value is not None and (not isinstance(value, str) or not value)
                   for value in (binding["branchId"], binding["head"]))
            or (binding["branchId"] is None) != (binding["head"] is None)):
        raise ServiceError("invalid-cursor", 400)
    return binding
