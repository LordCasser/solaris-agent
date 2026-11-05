"""Isolated investigation conversations: creation, carrier, and tool loop."""

from ....errors import ServiceError
from ....records import checkpoint
from ....util.ids import new_ref
from ...context import init_message
from ...conversation import delegation
from ...conversation import (append_messages, closed_turn, message_key, new_turn,
                             read_messages)
from ...tool import batch as tool_batch
from ...tool import end as tool_end
from ...tool import evidence as tool_evidence
from ...tool import model_projection
from ...tool import receipt
from ...tool import registry as tool_registry
from ..generation import fail_or_block, stop_text
from ..round import run_round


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
        self.end_validate = None
        self.journal = session.journal
        self.protocol = session.protocol
        self.channel = session.channel
        self.session_id = session.session_id
        self.principal = session.principal
        self.authorize = session.authorize
        self.resolve_credential = session.resolve_credential
        self._calls = session._calls
        self.append = session.append
        self.apply_batch = session.apply_batch
        self.check = session.check
        self.record_attempt = session.record_attempt

    def _history_context(self):
        """The current path's authorized projection of this conversation."""
        return self.session._history_context(self.record_key)

    def history(self) -> list:
        """The model history of this isolated conversation on the selected path."""
        return self._history_context().messages


def prefix_text(configuration) -> str:
    """The frozen system prefix: guard fence, instructions, end obligation."""
    return init_message(configuration.instructions) + "\n\n" + tool_end.OBLIGATION


def create(session, record, key, name, material) -> Investigation:
    """Create one investigation conversation and register it in the checkpoint."""
    configuration, entry, provider, tools = session.configuration(name)
    if configuration.end is None:
        raise ServiceError("missing-end-schema")
    turn_id, turn = new_turn(record["requestId"])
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
    session._investigations[record_key] = carrier
    session.append(batch)
    session.apply_batch(batch)
    return carrier


def restore(session, key, record_key, conversation, configuration, entry, provider,
            tools) -> Investigation:
    """Rebuild one investigation carrier from its replayed conversation."""
    messages = read_messages(session.journal.records, conversation)
    return Investigation(session, key, record_key, configuration, entry, provider,
                         tools, conversation["turnId"], conversation, messages)


def commit_candidate(session, carrier, candidate, extra) -> bool:
    """Commit the end candidate, its turn close, and the checkpoint entry.

    A stop or failure that already closed this investigation keeps its own
    state: a late end never rewrites a cancelled entry to completed.
    """
    current = session._workflow["investigations"].get(carrier.key, {})
    if current.get("status") != "active":
        return False
    entry = {"conversationKey": carrier.record_key,
             "status": "completed", "candidate": candidate}
    turn = closed_turn(session._turns[carrier.turn_id], "completed")
    workflow = checkpoint.with_investigation(session._workflow, carrier.key, entry)
    batch = [*extra, {"id": "turn:" + carrier.turn_id, "value": turn},
             {"id": checkpoint.WORKFLOW_KEY, "value": workflow}]
    session.append(batch)
    session.apply_batch(batch)
    delegation.wait_graph.notify(session)
    return True


def remember_plain_text(carrier, result) -> None:
    """Keep one plain-text stop and feed the missing-end correction back."""
    text = stop_text(result)
    batch = []
    append_messages(batch, carrier.conversation, [
        {"role": "assistant", "content": text, "turnId": carrier.turn_id},
        {"role": "user", "content": tool_end.FEEDBACK, "turnId": carrier.turn_id}])
    carrier.append(batch)
    carrier.apply_batch(batch)


async def drive(session, submission, record, carrier) -> dict:
    """Drive the investigation's tool loop until its validated end candidate.

    The channel's declared `limits.maxModelCalls` / `maxToolCalls` bound this
    loop: the missing-`end` correction cycle and a loop where `end` is never
    allowed both end as a failed investigation instead of running forever.
    """
    specs = tool_registry.request_specs(
        carrier.tools, tool_end.spec_for(carrier.end_parameters),
        system=delegation.state.specs_for(session))
    outcome = {}
    owner = {"turnId": carrier.turn_id, "requestId": record["requestId"]}

    def discard_late() -> bool:
        """Drop a late result after the input settled; close what committed."""
        receipt.close_late_result(
            carrier, carrier.turn_id, record["requestId"],
            session.settled_code(record["requestId"]))
        return False

    async def complete(output, extra):
        if session.input_settled(record["requestId"]):
            return discard_late()
        if not await delegation.wait_graph.ready_to_finish(
                session, carrier, carrier.turn_id, record):
            carrier.append(extra)
            carrier.apply_batch(extra)
            return True
        if not commit_candidate(session, carrier, output, extra):
            return False
        outcome["candidate"] = output
        return False

    async def handle(result):
        if session.input_settled(record["requestId"]):
            return discard_late()
        if not result.get("toolCalls"):
            remember_plain_text(carrier, result)
            return True
        return await tool_batch.run_batch(carrier, owner,
                                          tool_batch.adopted_calls(result), complete)

    def fail(code):
        fail_or_block(session, submission, record, code)

    while not session.input_settled(record["requestId"]):
        await delegation.observe.before_round(session, carrier, carrier.turn_id,
                                              record)
        take_model_call(carrier)
        if not await run_round(carrier, carrier.configuration, carrier.entry,
                               record, specs, handle, fail):
            break
    if "candidate" not in outcome:
        raise ServiceError("invalid-workflow-call")
    return outcome["candidate"]


def take_model_call(carrier) -> None:
    """Charge one model round against a declared `maxModelCalls` ceiling.

    Ordinary investigations count committed assistant messages. A continued
    investigation counts its original answer attempts across replacement
    recovery turns, including dispatched attempts whose outcome was lost.
    An undeclared ceiling stays unbounded; a declared one ends the missing-end
    correction loop when this logical investigation has spent its allowance.
    """
    ceiling = carrier.channel.limits.get("maxModelCalls")
    if ceiling is None:
        return
    record = carrier.session._inputs.get(
        carrier.session._turns[carrier.turn_id]["requestId"], {})
    if "continuation" in record:
        records = carrier.journal.records
        turns = checkpoint.investigation_turns(
            records, carrier.record_key, carrier.turn_id)
        requests = {key[len("request:"):] for key, request in records.items()
                    if key.startswith("request:")
                    and request.get("origin") == "investigation"
                    and request.get("purpose") == "answer"
                    and request.get("owner", {}).get("turnId") in turns}
        used = sum(1 for key in records if key.startswith("attempt:")
                   and key[len("attempt:"):].rsplit(":", 1)[0] in requests)
    else:
        used = sum(1 for message in carrier._messages
                   if message.get("role") == "assistant")
    if used >= ceiling:
        raise ServiceError("model-limit")


def evidence_value(session, evidence_record):
    """Read one committed call's full evidence value back."""
    return model_projection.value(evidence_record,
                                  tool_evidence.artifacts_dir(session))
