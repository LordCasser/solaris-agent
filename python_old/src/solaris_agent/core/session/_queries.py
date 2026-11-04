"""Session read queries: views, configuration, inputs, context, responses, messages and safe points."""
import base64
import json

from ...config import clone, identifier, model_key
from ...errors import ServiceError
from .._binding import binding_snapshot, execution_config as project_execution_config
from .._state import _after, _limit, _page
from ..context import physical_prefix_count, validate_blocks
from ..projection.usage import project as project_usage, request_by_ref
from ..storage.timeline import View, at, entries


async def session_view(session):
    stored = session._stored
    inputs = stored.branch_inputs()
    latest = stored.current()
    c = stored.records.get("conversation:main")
    interactive = stored.init["kind"] == "interactive"
    view = dict(sessionId=session.session_id, channel=stored.init["channel"], kind=stored.init["kind"], commitSeq=stored.journal.seq,
                capabilities=dict(queue=interactive, steer=False, interrupt=False, textStream=interactive, manualCompact=False, rewind=stored.init["kind"] in ("interactive", "workflow")),
                active=stored.active() is not None, cancelRequested=bool(latest and latest.get("stop", {}).get("status") == "cancelled"))
    if "metadata" in stored.init:
        view["metadata"] = clone(stored.init["metadata"])
    binding = stored.current_binding()
    available_hash = stored.server._implementation_hashes.get(stored.init["channel"])
    view["implementation"] = dict(boundHash=binding["implementationHash"], availableHash=available_hash,
                                  compatible=stored.binding_compatible(binding, available_hash))
    if stored.records.get("current"):
        view["branch"] = clone(stored.records["current"])
    if latest:
        view["latestInput"] = stored.input_view(latest)
    if interactive:
        view.update(conversationId=c["id"], queuedRequestIds=[i["requestId"] for i in inputs if i.get("delivery") == "queued"])
        if c.get("turn") and not c["turn"].get("terminal"):
            view["activeTurnId"] = c["turn"]["id"]
    if stored.init["kind"] == "loop":
        loop = stored.records["loop"]
        status = "stopping" if "stoppedAt" in loop and stored.active() else "stopped" if "stoppedAt" in loop else "blocked" if not stored.ready or loop.get("blocked") else "working" if stored.active() else "waiting" if loop.get("first") else "idle"
        view["loop"] = dict(status=status, intervalMs=stored.config["intervalMs"])
        view["cancelRequested"] = "stoppedAt" in loop
        if status == "waiting":
            view["loop"]["nextAt"] = loop["nextAt"]
        if status == "blocked":
            view["loop"]["reason"] = loop.get("blocked", stored.blocked)
    await stored._require(session._principal, "read")
    if latest:
        try:
            await stored._require(session._principal, "read", latest)
        except ServiceError as error:
            if error.code != "forbidden" or stored.init["kind"] != "loop":
                raise
            view.pop("latestInput", None)
    return view


async def session_find_input(session, request_id):
    identifier(request_id, "request")
    item = session._stored.input(request_id)
    view = session._stored.input_view(item) if item else None
    await session._stored._require(session._principal, "read", item)
    return view


def session__configuration_view(session, records=None):
    stored = session._stored
    declaration = stored.config.get("configuration", {})
    options = clone(declaration)
    for choices in options.get("conversations", {}).values():
        if "instructions" in choices:
            choices["instructions"] = {key: {"label": value.get("label", key)}
                                        for key, value in choices["instructions"].items()}
    if "knowledge" in options:
        options["knowledge"] = clone(options["knowledge"].get("ids", []))
    if records is None and stored.records.get("current"):
        records = stored.journal.records.indexes.view(stored.records["current"]["head"])
    values = (records or stored.records).get("configuration", {}).get("values", {})
    result = dict(sessionId=session.session_id, commitSeq=stored.journal.seq,
                  options=options, values=clone(values))
    current = stored.records.get("current")
    if current:
        result["branchId"] = current["branchId"]
    return result


async def session_configuration(session):
    stored = session._stored
    await stored._base_read(session._principal)
    current = stored.records.get("current")
    records = stored.journal.records.indexes.view(current["head"]) if current else stored.records
    return session._configuration_view(records)


async def session_list_inputs(session, *, limit=50, cursor=None):
    _limit(limit)
    stored = session._stored
    inputs = stored.inputs()
    start = _after([i["requestId"] for i in inputs], cursor)
    captured = [(item, stored.input_view(item)) for item in inputs[start:]]
    await stored._require(session._principal, "read")
    visible = []
    for item, view in captured:
        try:
            await stored._require(session._principal, "read", item)
            visible.append(view)
        except ServiceError as error:
            if error.code != "forbidden" or stored.init["kind"] != "loop":
                raise
        if len(visible) > limit:
            break
    return _page(visible, limit, "requestId")


async def session_usage(session, *, request_id=None, investigation_ref=None):
    stored = session._stored
    async with stored.storage:
        if stored.blocked == "session-closed":
            raise ServiceError("session-closed", 503)
        records, seq = stored.journal.records.copy(), stored.journal.seq
    await stored._base_read(session._principal)
    if stored.blocked == "session-closed":
        raise ServiceError("session-closed", 503)
    result = project_usage(records, seq, request_id, investigation_ref)
    await stored._base_read(session._principal)
    if stored.blocked == "session-closed":
        raise ServiceError("session-closed", 503)
    return result


def session__request_read_scope(session, request_ref, *, missing_code="request-not-found"):
    stored = session._stored
    records, seq = stored.records, stored.journal.seq
    request = request_by_ref(records, request_ref)
    if not request:
        raise ServiceError(missing_code, 404)
    submission_id = request.get("owner", {}).get("submissionId")
    input_record = next((item for key, item in records.items()
                         if key.startswith("input:") and item.get("submissionId") == submission_id), None)
    if input_record is None:
        raise ServiceError(missing_code, 404)
    auth_records = records
    head = request.get("payload", {}).get("history", {}).get("head")
    if head:
        version = records.indexes.versions.get(head)
        if version is None:
            raise ServiceError("corrupt-session", 503)
        auth_records = View(version.root, records.indexes)
    return records, seq, request, input_record, auth_records


async def session_context(session, request_ref):
    stored = session._stored
    if not isinstance(request_ref, str) or not request_ref:
        raise ServiceError("invalid-context-scope")
    # Establish basic session read before resolving the request ref.
    await stored._base_read(session._principal)
    records, seq, request, input_record, auth_records = session._request_read_scope(request_ref)
    binding = binding_snapshot(records, stored.init, input_record.get("bindingId", "initial"))
    execution = project_execution_config(binding["config"], stored.init["kind"], input_record)
    configuration_key = "generate" if stored.init["kind"] == "generation" else request.get("owner", {}).get("configurationKey")
    role = execution["configurations"].get(configuration_key)
    if role is None:
        raise ServiceError("corrupt-session", 503)
    provider_id, model_id = model_key(request["model"])
    provider = role.get("provider", {})
    if provider.get("id") != provider_id:
        raise ServiceError("corrupt-session", 503)
    catalog = next((model for model in provider.get("models", []) if model.get("id") == model_id), None)
    context_tokens = catalog.get("contextTokens") if catalog else None
    reserved_output = request.get("payload", {}).get("maxOutputTokens")
    estimated_input = request.get("estimatedInputTokens")
    headroom = role.get("context", {}).get("headroomTokens", execution["limits"].get("headroomTokens"))
    values = (context_tokens, estimated_input, reserved_output, headroom)
    remaining = (max(0, context_tokens - estimated_input - reserved_output - headroom)
                 if all(type(value) is int for value in values) else None)
    snapshot = dict(sessionId=session.session_id, requestRef=request_ref, commitSeq=seq, model=request["model"],
                    contextTokens=context_tokens if type(context_tokens) is int else None,
                    estimatedInputTokens=estimated_input if type(estimated_input) is int else None,
                    reservedOutputTokens=reserved_output if type(reserved_output) is int else None,
                    headroomTokens=headroom if type(headroom) is int else None,
                    remainingInputTokens=remaining)
    await stored._require(session._principal, "read", input_record, records=auth_records)
    return snapshot


async def session_response(session, request_ref):
    stored = session._stored
    if not isinstance(request_ref, str) or not request_ref:
        raise ServiceError("response-not-found", 404)
    # Establish basic session read before resolving the request ref.
    await stored._base_read(session._principal)
    records, seq, request, input_record, auth_records = session._request_read_scope(
        request_ref, missing_code="response-not-found")
    if not isinstance(request.get("result"), dict):
        raise ServiceError("response-not-found", 404)
    await stored._require(session._principal, "read", input_record, records=auth_records)
    result = request["result"]
    blocks = clone(result.get("blocks", [{"type": "text", "text": result.get("text", "")}] if result.get("text") else []))
    text = result.get("text", "")
    validate_blocks(blocks, text)
    return dict(sessionId=session.session_id, requestRef=request_ref, commitSeq=seq,
                model=request["model"], text=text, stop=result.get("stop"), blocks=blocks)


async def session_tool_facts(session, investigation_ref=None, *, request_id, conversation_id=None, until_commit=None, limit=50, max_bytes=65536, cursor=None):
    from ..projection.facts import tool_facts
    return await tool_facts(session._stored, session._principal, investigation_ref, request_id, until_commit,
                            limit, max_bytes, cursor, conversation_id)


async def session_read_tool_value(session, investigation_ref=None, call_ref=None, field=None, *, request_id, conversation_id=None, until_commit=None, offset=0, max_bytes=8192):
    from ..projection.facts import read_tool_value
    return await read_tool_value(session._stored, session._principal, investigation_ref, request_id,
                                 call_ref, field, until_commit, offset, max_bytes, conversation_id)


def session__branch_snapshot(session, branch_id=None, head=None, until_commit=None):
    stored = session._stored
    if stored.init["kind"] not in ("interactive", "workflow"):
        raise ServiceError("unsupported-capability")
    current = stored.records["current"]
    branch_id = current["branchId"] if branch_id is None else branch_id
    branch = stored.records.get("branch:" + branch_id) if isinstance(branch_id, str) else None
    if not branch:
        raise ServiceError("invalid-branch-id")
    boundary = stored.journal.seq if until_commit is None else until_commit
    if type(boundary) is not int or not branch["createdSeq"] <= boundary <= stored.journal.seq:
        raise ServiceError("invalid-commit")
    indexes = stored.journal.records.indexes
    path = indexes.versions[branch["head"]].path
    if head is None:
        lo, hi = 0, path.count
        while lo < hi:
            mid = (lo+hi)//2
            if stored.records["node:" + at(path, mid)]["seq"] <= boundary:
                lo = mid+1
            else:
                hi = mid
        if not lo:
            raise ServiceError("invalid-commit")
        head = at(path, lo-1)
    node = stored.records.get("node:" + head) if isinstance(head, str) else None
    if not node or node["depth"] > path.count or at(path, node["depth"]-1) != head:
        raise ServiceError("invalid-head")
    if node["seq"] > boundary:
        raise ServiceError("invalid-commit")
    return dict(branchId=branch_id, head=head), boundary, indexes.view(head)


def session__read_cursor(session, cursor, branch_id, head, until_commit, resource="messages"):
    if not cursor:
        return branch_id, head, until_commit, 0
    try:
        page = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        if page["session"] != session.session_id or page["channel"] != session._stored.init["channel"] or page["resource"] != resource or type(page["after"]) is not int or page["after"] < 0:
            raise ValueError
        if branch_id is not None and branch_id != page["branchId"] or head is not None and head != page["head"] or until_commit is not None and until_commit != page["untilCommit"]:
            raise ValueError
        return page["branchId"], page["head"], page["untilCommit"], page["after"]
    except Exception:
        raise ServiceError("invalid-cursor") from None


def session__cursor(session, branch, boundary, after, resource="messages"):
    return base64.urlsafe_b64encode(json.dumps(dict(session=session.session_id, channel=session._stored.init["channel"], resource=resource, **branch, untilCommit=boundary, after=after)).encode()).decode().rstrip("=")


async def session_messages(session, *, branch_id=None, head=None, until_commit=None, limit=50, cursor=None):
    _limit(limit)
    stored = session._stored
    if stored.init["kind"] != "interactive":
        raise ServiceError("unsupported-capability")
    branch_id, head, until_commit, after = session._read_cursor(cursor, branch_id, head, until_commit)
    branch, boundary, records = session._branch_snapshot(branch_id, head, until_commit)
    c = records["conversation:main"]
    from ..context import message_refs
    history = dict(id=c["id"], ref=c["historyRef"], count=c["messageCount"])
    lo = physical_prefix_count(records, history)
    count = history["count"] - lo
    if after > count:
        raise ServiceError("invalid-cursor")
    items = [stored.public_message(records[key]) for key in message_refs(records, history, lo+after, lo+after+limit)]
    result = dict(items=items, untilCommit=boundary, **branch)
    if after+len(items) < count:
        result["cursor"] = session._cursor(branch, boundary, after+len(items))
    await stored._require(session._principal, "read", records=records)
    return result


async def session_safe_points(session, *, branch_id=None, limit=50, cursor=None):
    _limit(limit)
    branch_id, head, boundary, after = session._read_cursor(cursor, branch_id, None, None, "safe-points")
    branch, boundary, records = session._branch_snapshot(branch_id, head, boundary)
    points = session._stored.journal.records.indexes.versions[branch["head"]].points
    count = points.count if points else 0
    if after > count:
        raise ServiceError("invalid-cursor")
    items = [{key: value for key, value in records[ref].items() if key in ("pointId", "branchId", "commitSeq", "kind", "requestId")} for ref in entries(points, after, after+limit)]
    result = dict(items=items, branch=branch, untilCommit=boundary)
    if after+len(items) < count:
        result["cursor"] = session._cursor(branch, boundary, after+len(items), "safe-points")
    await session._stored._require(session._principal, "read", records=records)
    return result
