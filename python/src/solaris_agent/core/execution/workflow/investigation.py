"""Isolated investigation conversations: creation, carrier, and tool loop."""

from ....errors import ServiceError
from ....records import checkpoint
from ....util.json_copy import clone
from ....util.ids import new_ref
from ....util.time import expired
from ...context import init_message
from ...conversation import delegation
from ...conversation import (append_messages, closed_turn, message_key, new_turn,
                             read_messages)
from ...tool import batch as tool_batch
from ...tool import dispatch
from ...tool import end as tool_end
from ...tool import evidence as tool_evidence
from ...tool import model_projection
from ...tool import receipt
from ...tool import registry as tool_registry
from ..generation import fail_or_block, stop_text
from ..qualification import ConversationRun
from ..round import run_frozen_round, run_round
from ..tree_quota import take_model_call


class Investigation:
    """Carrier of one isolated investigation conversation.

    The class mirrors exactly the attributes the shared tool chain reads on
    the main-conversation `Session` (journal, conversation, history, calls,
    authorization, provider facts), so batches, receipts, and rounds commit
    against the investigation's own conversation and turn.
    """

    def __init__(self, session, key, record_key, configuration, entry, provider, tools,
                 turn_id, conversation, messages):
        self.session = session
        self.key = key
        self.record_key = record_key
        self.configuration = configuration
        self.entry = entry
        self.provider = provider
        self.tools = tools
        self.turn_id = turn_id
        self.generation = 0
        self.conversation = conversation
        self._messages = messages
        self.end_parameters = configuration.end or tool_end.SPEC["parameters"]
        self._journal = session._journal
        self.protocol = session.protocol
        self.channel = session.channel
        self.session_id = session.session_id
        self.principal = session.principal
        self.authorize = session.authorize
        self.resolve_credential = session.resolve_credential
        self._calls = session._calls
        self._append = session._append
        self._apply_batch = session._apply_batch
        self._check = session._check
        self._record_attempt = session._record_attempt
        self._observe_attempt = session._observe_attempt
        self._track_tool = session._track_tool

    def _history_context(self):
        """The current path's authorized projection of this conversation."""
        return self.session._history_context(self.record_key)

    def _history(self) -> list:
        """The model history of this isolated conversation on the selected path."""
        return self._history_context().messages


class InvestigationRun(ConversationRun):
    """One invocation's execution view of a stable investigation identity."""

    def __init__(self, carrier, qualify):
        super().__init__(carrier, qualify)
        self.key = carrier.key
        self.record_key = carrier.record_key


def prefix_text(configuration) -> str:
    """The frozen system prefix: guard fence, instructions, end obligation."""
    return init_message(configuration.instructions) + "\n\n" + tool_end.OBLIGATION


def create(session, record, key, name, material, *, qualify) -> Investigation:
    """Create one investigation conversation and register it in the checkpoint."""
    configuration, entry, provider, tools = session.configuration(name)
    if configuration.end is None:
        raise ServiceError("missing-end-schema")
    material = clone(material or "")
    turn_id, turn = new_turn(record["requestId"])
    qualify()
    conversation_id = new_ref()
    record_key = checkpoint.investigation_key(
        key, checkpoint.scope_of(session._workflow))
    conversation = {"conversationId": conversation_id, "messageCount": 2,
                    "key": record_key, "turnId": turn_id, "configuration": name}
    entry_value = {"conversationKey": record_key, "status": "active"}
    workflow = checkpoint.with_investigation(session._workflow, key, entry_value)
    batch = [
        {"id": "turn:" + turn_id, "value": turn},
        {"id": record_key, "value": conversation},
        {"id": message_key(conversation_id, 0),
         "value": {"index": 0, "role": "system", "content": prefix_text(configuration)}},
        {"id": message_key(conversation_id, 1),
         "value": {"index": 1, "role": "user", "content": material or "",
                   "turnId": turn_id}},
        {"id": checkpoint.WORKFLOW_KEY, "value": workflow},
    ]
    carrier = Investigation(session, key, record_key, configuration, entry, provider,
                            tools, turn_id, conversation, [])
    session._append(batch)
    session._investigations[record_key] = carrier
    session._apply_batch(batch)
    return carrier


def restore(session, key, record_key, conversation, configuration, entry, provider,
            tools) -> Investigation:
    """Rebuild one investigation carrier from its replayed conversation."""
    messages = read_messages(session._journal.records, conversation)
    return Investigation(session, key, record_key, configuration, entry, provider,
                         tools, conversation["turnId"], conversation, messages)


def commit_candidate(session, carrier, candidate, extra) -> bool | None:
    """Commit the end candidate, its turn close, and the checkpoint entry.

    A stop or failure that already closed this investigation keeps its own
    state: a late end never rewrites a cancelled entry to completed.

    A confirmed success asks what the messages it accepted can still do. A
    message the next boundary may deliver defers the candidate (`None`) with
    the end receipt already paired; a decided refusal leaves through the
    existing `conversation-forbidden` failure, and an unavailable decision
    raises `authorization-unavailable` so the caller's blocked checkpoint
    keeps both the entry and the message. The source check reenters the host,
    so the checkpoint entry, the turn, the input, the deadline and `_closing`
    are read again afterwards and win when they moved.
    """
    # The terminal clock can reenter the host. Read the active entry and
    # merge into the latest checkpoint only after that callback returned.
    dispatch.check_execution(carrier)
    turn = closed_turn(session._turns[carrier.turn_id], "completed")
    current = session._workflow["investigations"].get(carrier.key, {})
    if current.get("status") != "active":
        return False
    if session._turns[carrier.turn_id]["status"] != "running":
        return False
    # Only the confirmed successful terminal asks what it can still deliver:
    # a late end on a stopped or already closed investigation closes nothing
    # and reaches the host with no source check of its own.
    gate = delegation.message.completion_pending(session, carrier,
                                                 carrier.turn_id)
    # The source check reentered the host: stop, closure, deadline, a settled
    # input or a competing terminal saved during it wins over this candidate,
    # and a message accepted meanwhile is not bypassed by it.
    current = session._workflow["investigations"].get(carrier.key, {})
    live = session._turns.get(carrier.turn_id)
    request_id = live.get("requestId") if live is not None else None
    record = session._inputs.get(request_id) or {}
    if (current.get("status") != "active" or live is None
            or live["status"] != "running" or session._closing
            or session._input_settled(request_id)):
        return False
    if expired(record.get("deadlineAt")):
        raise ServiceError("deadline")
    if gate.consumable or delegation.message.unjudged_pending(
            session, carrier, carrier.turn_id, gate):
        _retain_extra(carrier, extra)
        return None
    error = delegation.message.completion_error(
        gate, carrier.conversation["conversationId"])
    if error is not None:
        if error.code == "conversation-forbidden":
            _discard_pending(session, carrier)
        raise error
    entry = {"conversationKey": carrier.record_key,
             "status": "completed", "candidate": candidate}
    workflow = checkpoint.with_investigation(session._workflow, carrier.key, entry)
    batch = [*extra, {"id": "turn:" + carrier.turn_id, "value": turn},
             {"id": checkpoint.WORKFLOW_KEY, "value": workflow}]
    session._append(batch)
    session._apply_batch(batch)
    delegation.wait_graph.notify(session)
    return True


def _retain_extra(carrier, extra) -> None:
    """Pair a deferred end receipt at the conversation's current count.

    The completion gate may already have claimed this conversation's pending
    messages into its history. The staged batch carries the message index and
    the conversation count it saw before that claim, so committing it as
    staged would overwrite the claimed entries and move the count back. Its
    receipt message is re-appended through the conversation's own append —
    one count owner — so it lands after the material it was deferred for
    while its end call stays paired.
    """
    if not extra:
        return
    conversation = carrier.conversation
    prefix = "message:" + conversation["conversationId"] + ":"
    batch = [change for change in extra
             if change["id"] != conversation["key"]
             and not change["id"].startswith(prefix)]
    messages = [change["value"] for change in extra
                if change["id"].startswith(prefix)]
    append_messages(batch, conversation, messages)
    carrier._append(batch)
    carrier._apply_batch(batch)


def _discard_pending(session, carrier) -> None:
    """Mark this investigation's pending messages explicitly unprocessed."""
    batch = []
    delegation.message.discard_pending(session, batch, carrier)
    if not batch:
        return
    session._append(batch)
    session._apply_batch(batch)


def remember_plain_text(carrier, result) -> None:
    """Keep one plain-text stop and feed the missing-end correction back."""
    text = stop_text(result)
    assistant = {"role": "assistant", "content": text,
                 "turnId": carrier.turn_id}
    if result.get("responseRef") is not None:
        assistant["blocks"] = clone(result["blocks"])
        assistant["responseRef"] = result["responseRef"]
    batch = []
    append_messages(batch, carrier.conversation, [
        assistant,
        {"role": "user", "content": tool_end.FEEDBACK, "turnId": carrier.turn_id}])
    carrier._append(batch)
    carrier._apply_batch(batch)


def _own_close_code(session, carrier) -> str | None:
    """The investigation's own terminal cause, or None while it is active.

    The checkpoint entry owns this conversation's verdict, so a late result
    reads that entry instead of inferring from the workflow input: an
    investigation can be closed in the same batch as its input, but the entry
    is the fact this carrier is gated on.
    """
    entry = session._workflow["investigations"].get(carrier.key, {})
    status = entry.get("status")
    if status in (None, "active"):
        return None
    return entry.get("code") or status


async def drive(session, submission, record, carrier, revoke, *,
                resume=None) -> dict:
    """Drive the investigation's tool loop until its validated end candidate.

    The channel's declared `limits.maxModelCalls` / `maxToolCalls` bound this
    loop: the missing-`end` correction cycle and a loop where `end` is never
    allowed both end as a failed investigation instead of running forever.

    `resume` is the `(request_ref, request)` pair a compaction adopted before
    the interruption. It is this investigation's next round on the same
    conversation and turn, so the drive continues it as frozen instead of
    rebuilding the checkpoint or sampling the answer again; only rounds after
    its result build new requests.
    """
    specs = tool_registry.request_specs(
        carrier.tools, tool_end.spec_for(carrier.end_parameters),
        system=delegation.state.specs_for(session))
    outcome = {}
    owner = {"turnId": carrier.turn_id, "requestId": record["requestId"]}

    def discard_late() -> bool:
        """Drop a late result after the input or this investigation closed."""
        receipt.close_late_result(
            carrier, carrier.turn_id, record["requestId"],
            _own_close_code(session, carrier)
            or session._settled_code(record["requestId"]))
        return False

    async def complete(output, extra):
        if session._input_settled(record["requestId"]):
            return discard_late()
        if not await delegation.wait_graph.ready_to_finish(
                session, carrier, carrier.turn_id, record):
            _retain_extra(carrier, extra)
            return True
        committed = commit_candidate(session, carrier, output, extra)
        if committed is None:
            # The accepted message is not judged yet: the next round does it.
            return True
        if not committed:
            return False
        outcome["candidate"] = output
        return False

    async def handle(result, *, request=None):
        if session._input_settled(record["requestId"]) \
                or _own_close_code(session, carrier) is not None:
            return discard_late()
        if not result.get("toolCalls"):
            remember_plain_text(carrier, result)
            return True
        return await tool_batch.run_batch(carrier, owner,
                                          tool_batch.adopted_calls(result), complete,
                                          response=result, answer=request)

    def fail(code, details=None):
        revoke()
        fail_or_block(session, submission, record, code, details)

    frozen = resume
    while not session._input_settled(record["requestId"]):
        carrier.qualify()
        try:
            await delegation.observe.before_round(session, carrier, carrier.turn_id, record)
        except ServiceError as error:
            fail(error.code, error.details)
            break
        take_model_call(carrier, record)
        if frozen is not None:
            request_ref, request = frozen
            frozen = None
            continued = await run_frozen_round(carrier, record, request_ref,
                                               request, handle, fail)
        else:
            continued = await run_round(carrier, carrier.configuration,
                                        carrier.entry, record, specs, handle,
                                        fail)
        if not continued:
            break
    if "candidate" not in outcome:
        raise ServiceError("invalid-workflow-call")
    return outcome["candidate"]


def evidence_value(session, evidence_record):
    """Read one committed call's full evidence value back."""
    return model_projection.value(evidence_record,
                                  tool_evidence.artifacts_dir(session))
