"""Current read qualification of a fixed fact's original material closure.

This reader consumes saved sources and prepared arguments. It does not resolve
executable definitions. `snapshot_tool_sources` is the shared log lookup:
History prefers a call's own frozen sources and falls back to it.
"""

import json

from ..core.context.compaction import source_messages
from ..core.conversation import message_key, read_messages
from ..core.surface.facts import _successful_receipt
from ..core.tool import evidence
from ..errors import ServiceError
from ..records.read_sources import tool_sources
from ..util.json_copy import clone
from . import history, usage


def _corrupt():
    return ServiceError("corrupt-session", 503)


def with_undeclared_calls(records) -> dict:
    """Copy in ``not-executed`` facts for declarations that have no call record.

    A serial batch can commit the assistant declaration before a sibling is
    dispatched, so a cold read finds the declaration and no ``call:`` record.
    The public fact page has to show that sibling as ``not-executed``. The
    copy stays on the read snapshot: nothing here is written back, and a call
    that already has a record — including one left ``running`` — is unchanged.
    The stand-in carries no prepared value, sources, or evidence, so material
    authorization treats it like any other undispatched call with nothing to
    read.
    """
    extra = {}
    for key, message in records.items():
        if not isinstance(key, str) or not key.startswith("message:"):
            continue
        if not isinstance(message, dict) or message.get("role") != "assistant":
            continue
        declared = message.get("toolCalls", [])
        if not declared:
            continue
        if not isinstance(declared, list):
            raise _corrupt()
        turn_id = message.get("turnId")
        turn = records.get("turn:" + turn_id) if isinstance(turn_id, str) else None
        request_id = turn.get("requestId") if isinstance(turn, dict) else None
        if (not isinstance(turn_id, str) or not turn_id
                or not isinstance(request_id, str) or not request_id):
            raise _corrupt()
        for entry in declared:
            if not isinstance(entry, dict):
                raise _corrupt()
            ref = entry.get("callRef")
            name = entry.get("name")
            if (not isinstance(ref, str) or not ref
                    or not isinstance(name, str) or not name):
                raise _corrupt()
            call_key = "call:" + ref
            if call_key in records:
                continue
            if call_key in extra:
                raise _corrupt()
            extra[call_key] = {"callRef": ref, "name": name,
                               "status": "not-executed", "turnId": turn_id,
                               "requestId": request_id}
    if not extra:
        return records
    projected = dict(records)
    projected.update(extra)
    return projected


def snapshot_tool_sources(records, name) -> list:
    """Copy one tool's sources from the session snapshot, not the live registry.

    A name the saved `toolSources` map never declared cannot prove the
    original grant. That is authorization-unavailable, not an empty list.
    Fact reads call this directly. History calls it only when the call
    record itself has no frozen `sources`.
    """
    sources = tool_sources(records, name)
    if sources is None:
        raise ServiceError("authorization-unavailable", 503)
    return sources


def _invalid_constant(_value):
    raise ValueError("non-JSON constant")


class MaterialRead:
    """One delivery's prepared values and dependencies, with no saved grants."""

    def __init__(self, session, owner, physical):
        self.session = session
        self.owner = owner
        self.physical = physical
        self.prepared = {}
        self.dependencies = {}
        self.artifact_data = {}

    def authorize(self, producers) -> None:
        done = set()
        for view, call, conversation_id in producers:
            self._visit(view, call, conversation_id, set(), done)

    def _visit(self, view, call, cid, visiting, done):
        ref = call.get("callRef")
        if not isinstance(ref, str) or not ref or ref in visiting:
            raise _corrupt()
        identity = (view.branch_id, view.head, view.until_commit, ref)
        if identity in done:
            return
        # The same original declaration/receipt identities apply to material
        # reached through a relay, even when it is outside the queried scope.
        _successful_receipt(view.records, call, cid)
        if call.get("prepared") is None and call.get("evidence") is None:
            # Unknown/parse-rejected declarations carry activity, not values.
            done.add(identity)
            return
        sources = snapshot_tool_sources(view.records, call.get("name"))
        if call.get("prepared") is None:
            raise _corrupt()
        if identity not in self.prepared:
            value = call["prepared"]
            if isinstance(value, dict) and set(value) == {"preparedRef", "bytes"}:
                # No arguments or tool body may be inspected before this grant.
                self._read(sources)
                value = self._artifact(value["preparedRef"], value["bytes"])
            self.prepared[identity] = value
        prepared = self.prepared[identity]
        self._read(sources, {"name": call["name"], "arguments": prepared})
        if identity not in self.dependencies:
            self.dependencies[identity] = self._dependencies(view, call, cid, prepared)
        visiting.add(ref)
        for dependency in self.dependencies[identity]:
            self._visit(*dependency, visiting, done)
        visiting.remove(ref)
        done.add(identity)

    def authorize_model(self, model) -> None:
        """Qualify the saved full model key, without a current catalog lookup."""
        self._read([], model=model)

    def _read(self, sources, tool=None, *, model=None):
        usage._metadata_open(self.session)
        usage._belongs(self.session, self.owner)
        access = {"action": "read", "channel": self.session.channel.name,
                  "sessionId": self.session.session_id,
                  "principal": clone(self.session.principal),
                  "sources": clone(sources)}
        if tool is not None:
            access["tool"] = clone(tool)
        if model is not None:
            access["model"] = model
        allowed = self.session.authorize(access)
        usage._metadata_open(self.session)
        usage._belongs(self.session, self.owner)
        if allowed is False:
            raise ServiceError("forbidden", 403)
        if allowed is not True:
            raise ServiceError("authorization-unavailable", 503)

    def value_bytes(self, call, field) -> bytes:
        """Original JSON bytes after the caller authorized this producer.

        Artifact data retained during prepared/closure recovery stays raw;
        decoding and re-encoding it would change its published value address.
        """
        saved = call["prepared" if field == "arguments" else "evidence"]
        if field == "arguments":
            if isinstance(saved, dict) and set(saved) == {"preparedRef", "bytes"}:
                return self._artifact_bytes(saved["preparedRef"], saved["bytes"])
            value = saved
        elif isinstance(saved, dict) and set(saved) == {"value"}:
            value = saved["value"]
        elif isinstance(saved, dict) and set(saved) == {"artifactRef", "bytes"}:
            return self._artifact_bytes(saved["artifactRef"], saved["bytes"])
        else:
            raise _corrupt()
        try:
            return evidence.serialize(value)
        except (ServiceError, UnicodeError):
            raise _corrupt() from None

    def _artifact_bytes(self, reference, size):
        if (not isinstance(reference, str) or type(size) is not int
                or size < 0):
            raise _corrupt()
        identity = (reference, size)
        if identity not in self.artifact_data:
            try:
                data = evidence.read(evidence.artifacts_dir(self.session), reference)
                if len(data) != size:
                    raise _corrupt()
                json.loads(data.decode("utf-8"), parse_constant=_invalid_constant)
            except (ServiceError, ValueError, UnicodeError):
                raise _corrupt() from None
            self.artifact_data[identity] = data
        return self.artifact_data[identity]

    def _artifact(self, reference, size):
        data = self._artifact_bytes(reference, size)
        return json.loads(data.decode("utf-8"), parse_constant=_invalid_constant)

    def _dependencies(self, view, call, cid, prepared):
        name = call["name"]
        if name == "read_artifact":
            return self._artifact_producer(view, call, cid, prepared)
        if call.get("evidence") is None:
            return []
        if name == "conversation_observe":
            value = self._evidence(call["evidence"])
            if not isinstance(value, dict) or not isinstance(value.get("items"), list):
                raise _corrupt()
            dependencies = []
            for item in value["items"]:
                if not isinstance(item, dict) or not isinstance(item.get("conversationId"), str):
                    raise _corrupt()
                target = item["conversationId"]
                original = self._messages(view, target)
                receipts = history._observed_receipts(original, item)
                dependencies.extend(self._message_producers(view, receipts, target))
            return dependencies
        if (name == "conversation_message" and isinstance(prepared, dict)
                and prepared.get("mode") == "ask"):
            _, request = history._ask_request(view.records, call)
            prepared_view = history._ask_snapshot(self.session, view, request)
            target = prepared.get("conversationId")
            original = self._messages(prepared_view, target)
            frozen = request.get("messages")
            if (not isinstance(frozen, list) or len(frozen) < 3
                    or frozen[-1] != {"role": "user", "content": prepared.get("content")}
                    or not isinstance(frozen[-2], dict)
                    or frozen[-2].get("role") != "system"):
                raise _corrupt()
            messages = source_messages(prepared_view.records, original,
                                       frozen[:-2], target)
            return self._message_producers(prepared_view, messages, target)
        return []

    def _evidence(self, saved):
        if not isinstance(saved, dict):
            raise _corrupt()
        if set(saved) == {"value"}:
            return saved["value"]
        if set(saved) == {"artifactRef", "bytes"}:
            return self._artifact(saved["artifactRef"], saved["bytes"])
        raise _corrupt()

    def _messages(self, view, cid):
        """Validate against the captured physical history, never a later mirror.

        A recovered logical root may have replaced its conversation record;
        its original message namespace still has a unique physical sequence.
        """
        if not isinstance(cid, str) or not cid:
            raise _corrupt()
        prefix = "message:" + cid + ":"
        physical = [value for key, value in self.physical.items()
                    if key.startswith(prefix)]
        if not physical:
            raise _corrupt()
        conversation = {"conversationId": cid, "messageCount": len(physical)}
        full = read_messages(self.physical, conversation)
        selected = []
        for key, message in view.records.items():
            if not key.startswith(prefix):
                continue
            index = message.get("index") if isinstance(message, dict) else None
            if (type(index) is not int or not 0 <= index < len(full)
                    or key != message_key(cid, index) or message != full[index]):
                raise _corrupt()
            selected.append(message)
        selected.sort(key=lambda message: message["index"])
        if not selected or selected[0]["index"] != 0:
            raise _corrupt()
        return selected

    def _message_producers(self, view, messages, cid):
        producers = []
        seen = set()
        for message in messages:
            declarations = message.get("toolCalls", [])
            if not isinstance(declarations, list):
                raise _corrupt()
            refs = [entry.get("callRef") for entry in declarations
                    if isinstance(entry, dict)]
            if len(refs) != len(declarations):
                raise _corrupt()
            if message.get("role") == "tool":
                refs.append(message.get("callRef"))
            for ref in refs:
                if not isinstance(ref, str) or not ref:
                    raise _corrupt()
                call = view.records.get("call:" + ref)
                if call is None and message.get("role") == "assistant":
                    continue
                if (not isinstance(call, dict) or call.get("callRef") != ref
                        or call.get("turnId") != message.get("turnId")):
                    raise _corrupt()
                if ref not in seen:
                    seen.add(ref)
                    producers.append((view, call, cid))
        return producers

    def _artifact_producer(self, view, call, cid, prepared):
        if not isinstance(prepared, dict) or not isinstance(prepared.get("artifactRef"), str):
            raise _corrupt()
        reference = prepared["artifactRef"]
        for message in self._messages(view, cid):
            for producer in self._message_producers(view, [message], cid):
                candidate = producer[1]
                if candidate["callRef"] == call["callRef"]:
                    # Only original, earlier producers can own this read. A
                    # failed lookup cannot acquire a later call's material.
                    if call.get("evidence") is None:
                        return []
                    raise _corrupt()
                if reference in evidence.owned_refs(candidate):
                    return [producer]
        raise _corrupt()
