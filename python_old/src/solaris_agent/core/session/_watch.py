"""Session observation: input watch streams, activity snapshots and submission wait."""
import asyncio

from ...config import clone
from ...errors import ServiceError
from ..projection.usage import request_by_ref


def session__activity_state(session, conversation_id=None):
    from ..projection.activity import project, snapshot_records, tool_events
    records, seq = snapshot_records(session._stored)
    return records, project(session._stored, records, seq, conversation_id), tool_events(
        session._stored, records, seq, conversation_id)


async def session_activity(session, *, conversation_id=None):
    stored = session._stored
    records, snapshot, _ = session._activity_state(conversation_id)
    partials = stored.partial_views(conversation_id=conversation_id)
    if partials:
        snapshot["partials"] = partials
    await stored._require(session._principal, "read", records=records)
    return snapshot


async def session_watch(session, *, request_id=None, conversation_id=None):
    if request_id is not None and conversation_id is not None:
        raise ServiceError("invalid-activity-scope")
    if request_id is None:
        async for event in session._watch_activity(conversation_id):
            yield event
        return
    stored = session._stored
    if await session.find_input(request_id) is None:
        raise ServiceError("input-not-found", 404)
    queue = asyncio.Queue(32)
    failure, ended = None, False
    def receive(error=None, messages=(), delta=None):
        nonlocal failure, ended
        if error:
            failure, ended = error, True
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait(None)
            return
        if ended:
            return
        item = stored.input(request_id)
        if item is None:
            return
        view = stored.input_view(item)
        events = []
        if delta:
            source = request_by_ref(stored.records, delta.get("requestRef"))
            owner = source.get("owner", {}) if source else {}
            if (source and owner.get("submissionId") == item.get("submissionId")
                    and owner.get("conversationKey") == "main" and delta.get("messageId")):
                input_delta = {key: clone(delta[key]) for key in
                               ("turnId", "requestRef", "attempt", "messageId", "text", "kind", "blockIndex", "sequence")}
                events.append(dict(type="delta", input=view, delta=input_delta))
        else:
            events.extend(dict(type="message", input=view, message=clone(m)) for m in messages if m["turnId"] == item.get("turnId"))
            interactive = stored.init["kind"] == "interactive"
            events.append(dict(type="snapshot" if interactive else "progress", input=view,
                               **({"partial": clone(stored.partial) if stored.partial and stored.partial.get("requestRef") in
                                  {preview["requestRef"] for preview in stored.partial_views(item["submissionId"])} else None} if interactive else {})))
            if item.get("terminal"):
                events.append(dict(type="result", input=view))
                ended = True
        if queue.qsize()+len(events) > 32:
            receive(ServiceError("slow-observer", 503))
            return
        for event in events:
            queue.put_nowait(event)
    try:
        stored.watchers.add(receive)
        receive()
        first = True
        while not ended or not queue.empty():
            event = await queue.get()
            if failure:
                raise failure
            await stored._require(session._principal, "read", stored.input(request_id))
            if failure:
                raise failure
            if first:
                event["type"] = "snapshot"
                first = False
            yield event
    finally:
        stored.watchers.discard(receive)


async def session__watch_activity(session, conversation_id):
    stored = session._stored
    queue = asyncio.Queue(32)
    ended, last_seq, previous_projection, previous_tools = False, -1, None, {}

    def receive(error=None, messages=(), delta=None):
        nonlocal ended, last_seq, previous_projection, previous_tools
        if error:
            ended = True
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait((error, None, None))
            return
        if ended:
            return
        if delta is not None:
            if conversation_id is None or delta.get("conversationId") == conversation_id:
                records = stored.records
                event = dict(type="delta", sessionId=stored.init["sessionId"], commitSeq=stored.journal.seq,
                             conversationId=delta.get("conversationId"), turnId=delta.get("turnId"),
                             delta={key: clone(delta[key]) for key in ("requestRef", "attempt", "kind", "blockIndex", "text", "sequence")})
                if queue.qsize() + 1 > 32:
                    ended = True
                    while not queue.empty():
                        queue.get_nowait()
                    queue.put_nowait((ServiceError("slow-observer", 503), None, None))
                    return
                queue.put_nowait((None, event, records))
            return
        try:
            records, snapshot, tools = session._activity_state(conversation_id)
        except Exception as error:
            ended = True
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait((error if isinstance(error, ServiceError) else ServiceError("observation-failed", 503), None, None))
            return
        partials = stored.partial_views(conversation_id=conversation_id)
        projection = ({key: value for key, value in snapshot.items() if key != "commitSeq"}, partials)
        tool_projection = {key: {k: v for k, v in value.items() if k != "commitSeq"}
                           for key, value in tools.items()}
        sequence_changed = snapshot["commitSeq"] > last_seq
        projection_changed = projection != previous_projection
        tools_changed = tool_projection != previous_tools
        if snapshot["commitSeq"] < last_seq or not (sequence_changed or projection_changed or tools_changed):
            return
        last_seq = max(last_seq, snapshot["commitSeq"])
        events = []
        if sequence_changed or projection_changed:
            activity_event = dict(type="activity", **snapshot)
            if partials:
                activity_event["partials"] = partials
            events.append((activity_event, records))
        if tools_changed:
            for call_ref, tool_event in tools.items():
                if previous_tools.get(call_ref) != {k: v for k, v in tool_event.items() if k != "commitSeq"}:
                    events.append((tool_event, records))
        previous_projection = projection
        previous_tools = tool_projection
        if queue.qsize() + len(events) > 32:
            ended = True
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait((ServiceError("slow-observer", 503), None, None))
            return
        for event in events:
            queue.put_nowait((None, event[0], event[1]))

    stored.watchers.add(receive)
    try:
        records, snapshot, tools = session._activity_state(conversation_id)
        partials = stored.partial_views(conversation_id=conversation_id)
        last_seq = snapshot["commitSeq"]
        previous_projection = ({key: value for key, value in snapshot.items() if key != "commitSeq"}, partials)
        previous_tools = {key: {k: v for k, v in value.items() if k != "commitSeq"}
                          for key, value in tools.items()}
        await stored._require(session._principal, "read", records=records)
        initial = dict(type="snapshot", **snapshot)
        if partials:
            initial["partials"] = partials
        yield initial
        for event in tools.values():
            await stored._require(session._principal, "read", records=records)
            yield event
        while not ended or not queue.empty():
            error, event, event_records = await queue.get()
            if error:
                raise error
            await stored._require(session._principal, "read", records=event_records)
            yield event
    finally:
        stored.watchers.discard(receive)


async def submission_wait(submission):
    async for event in submission.session.watch(request_id=submission.request_id):
        if event["type"] == "result":
            view = event["input"]
            return dict(status="completed", output=view["output"]) if view["status"] == "completed" else dict(status=view["status"], code=view["error"]["code"])
    raise ServiceError("observation-ended", 503)
