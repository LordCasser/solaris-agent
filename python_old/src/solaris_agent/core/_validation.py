"""Referential validation of journal records; cold and hot paths share these rules."""
import hashlib
import json

from ..config import model_key, session_id, uuid_like, validate_provider
from ..errors import ServiceError
from .execution import _delegation as delegates
from ._binding import binding_snapshot, execution_config as project_execution_config
from ._state import _ABSENT, _principal
from .context import read_history, read_payload, validate_blocks
from .projection.usage import request_by_ref, validate_attempt
from .storage.response_storage import response_content_bytes
from .storage.timeline import at, View


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _validate_request_identity(record, before, init, records, requests, birth):
    if not isinstance(record, dict) or not isinstance(record.get("requestRef"), str) or not record["requestRef"]:
        raise ServiceError("corrupt-session", 503)
    provider_id, model_id = model_key(record.get("model"))
    owner = record.get("owner")
    if (not isinstance(owner, dict) or not isinstance(owner.get("submissionId"), str)
            or record.get("purpose") not in ("answer", "summary", "ask")
            or not any(value.get("submissionId") == owner["submissionId"] for key, value in records.items() if key.startswith("input:"))):
        raise ServiceError("corrupt-session", 503)
    if record["purpose"] == "ask":
        call = records["call:" + record["askCall"]]
        target = records["conversation:" + record["askTarget"]]
        if (call["name"] != "conversation_message" or owner.get("turnId") != call["turnId"]
                or call["submissionId"] != owner["submissionId"] or record["payload"].get("tools")
                or type(record.get("sourceCommit")) is not int or record["sourceCommit"] < 1
                or birth and (target.get("ownerSubmissionId") != owner["submissionId"] or delegates.root(records, target) != delegates.root(records, records["conversation:"+call["conversationKey"]]))):
            raise ServiceError("corrupt-session", 503)
        for ref in record.get("askSources", []):
            source = records["call:"+ref]
            reader = records["conversation:"+call["conversationKey"]]
            if (not source.get("outcome") or not source.get("evidence")
                    or source["name"] in delegates.SYSTEM_TOOLS or source["name"] == "end"):
                raise ServiceError("corrupt-session", 503)
    if record.get("result") and "blocks" in record["result"]:
        validate_blocks(record["result"]["blocks"], record["result"].get("text"))
    if record.get("result", {}).get("stop") is not None and (
            "text" not in record["result"] or "blocks" not in record["result"]):
        has_result_attempt = any(key.startswith("attempt:") and value.get("requestRef") == record["requestRef"]
                                 and value.get("outcome") == "result" for key, value in records.items())
        if has_result_attempt:
            raise ServiceError("corrupt-session", 503)
    body = record.get("resultBody")
    calls = record.get("result", {}).get("toolCalls")
    if calls and body is None:
        raise ServiceError("corrupt-session", 503)
    if calls is not None and (not isinstance(calls, list)
                              or len({call.get("id") for call in calls if isinstance(call, dict)}) != len(calls)
                              or any(not isinstance(call, dict) or not isinstance(call.get("id"), str)
                                     or not isinstance(call.get("name"), str)
                                     or not isinstance(call.get("arguments"), str) for call in calls)):
        raise ServiceError("corrupt-session", 503)
    if body is not None:
        try:
            uuid_like(body["ref"])
            encoded = response_content_bytes(record["result"])
            if (set(body) != {"ref", "bytes", "sha256"} or type(body["bytes"]) is not int
                    or body["bytes"] != len(encoded) or type(body["sha256"]) is not str
                    or body["sha256"] != hashlib.sha256(encoded).hexdigest()):
                raise ValueError
        except Exception:
            raise ServiceError("corrupt-session", 503) from None
    if before and before.get("result") and before.get("resultBody") != body:
        raise ServiceError("corrupt-session", 503)
    if record["purpose"] == "summary":
        source = requests(record.get("summaryFor"))
        if not source or any(owner.get(field) != source["owner"].get(field) for field in ("submissionId", "turnId")):
            raise ServiceError("corrupt-session", 503)
    if birth and owner.get("conversationKey"):
        conversation = records["conversation:" + owner["conversationKey"]]
        if conversation.get("ownerSubmissionId") != owner["submissionId"] or conversation["turn"]["id"] != owner.get("turnId"):
            raise ServiceError("corrupt-session", 503)
    config = init.get("config")
    if config:
        input_record = next((value for key, value in records.items()
                             if key.startswith("input:") and value.get("submissionId") == owner["submissionId"]), None)
        config = binding_snapshot(records, init, input_record.get("bindingId", "initial") if input_record else "initial")["config"]
        selected_config = project_execution_config(config, init["kind"], input_record or {})
        role_name = "generate" if init["kind"] == "generation" else owner.get("configurationKey")
        role = selected_config["configurations"]["generate"] if init["kind"] == "generation" else selected_config["configurations"].get(role_name)
        expected_model = role["model"] if role else None
        provider_snapshot = role.get("provider") if role else None
        catalog = next((item for item in provider_snapshot["models"] if item["id"] == model_id), None) if provider_snapshot else None
        expected_output = min(4096, role["sampling"]["maxOutputTokens"]) if role and record["purpose"] == "ask" else role["sampling"]["maxOutputTokens"] if role else None
        payload_output = record["payload"].get("maxOutputTokens")
        output_mismatch = (payload_output > expected_output if record["purpose"] == "summary" and type(payload_output) is int
                           else payload_output != expected_output)
        if (catalog is None or expected_model != record["model"] or provider_snapshot["id"] != provider_id
                or record["payload"]["model"] != catalog.get("wireModelId", catalog["id"])
                or ("configuration" in config and output_mismatch)):
            raise ServiceError("corrupt-session", 503)
    if before is not None and any(before.get(field) is not record.get(field) and digest(before.get(field)) != digest(record.get(field)) for field in ("model", "owner", "purpose", "requestRef", "summaryFor", "askCall", "askTarget", "askSources", "sourceCommit")):
        raise ServiceError("corrupt-session", 503)


def _validate_response_reference(records, reference, *, conversation_key, turn_id, submission_id,
                                 text=None, blocks=None, tool_calls=_ABSENT, output=None):
    request = request_by_ref(records, reference)
    if not request or not request.get("resultBody") or not isinstance(request.get("result"), dict):
        raise ServiceError("corrupt-session", 503)
    owner, result = request.get("owner", {}), request["result"]
    if (owner.get("conversationKey") != conversation_key or owner.get("turnId") != turn_id
            or owner.get("submissionId") != submission_id):
        raise ServiceError("corrupt-session", 503)
    if text is not None and text != result.get("text"):
        raise ServiceError("corrupt-session", 503)
    if blocks is not None and blocks != result.get("blocks"):
        raise ServiceError("corrupt-session", 503)
    if tool_calls is not _ABSENT and (
            ("toolCalls" in result) != (tool_calls is not _ABSENT)
            or "toolCalls" in result and tool_calls != result["toolCalls"]):
        raise ServiceError("corrupt-session", 503)
    if output is not None and output != result.get("text"):
        raise ServiceError("corrupt-session", 503)


def _validate_call_response(records, call):
    request = request_by_ref(records, call.get("responseRef"))
    owner = request.get("owner", {}) if request else {}
    matches = [item for item in request.get("result", {}).get("toolCalls", [])
               if item.get("id") == call.get("providerCallId")] if request else []
    conversation = records.get("conversation:" + call.get("conversationKey", ""))
    assistant = next((message for key, message in records.items()
                      if key.startswith("message:" + conversation["id"] + ":")
                      and message.get("responseRef") == call.get("responseRef")
                      and message.get("turnId") == call.get("turnId")), None) if conversation else None
    paired = [item for item in assistant.get("toolCalls", [])
              if item.get("id") == call.get("providerCallId")] if assistant else []
    if (not request or not conversation or owner.get("conversationKey") != call.get("conversationKey")
            or owner.get("turnId") != call.get("turnId")
            or owner.get("submissionId") != call.get("submissionId")
            or len(matches) != 1 or len(paired) != 1
            or matches[0].get("name") != call.get("name") or paired[0] != matches[0]
            or matches[0].get("arguments") != call.get("rawArguments")):
        raise ServiceError("corrupt-session", 503)


def _validate_compaction(record, before):
    if digest(before) == digest(record):
        return
    if (not isinstance(before, dict) or before.get("replacement") is not None
            or not isinstance(record, dict) or not isinstance(record.get("replacement"), str)
            or digest(record) != digest({**before, "replacement": record["replacement"]})):
        raise ServiceError("corrupt-session", 503)


def _validate(records, previous=None):
    """Validate referential invariants at every complete batch and on replay.

    Per-record rules run through _validate_record/_validate_timeline_record so
    cold and hot validation share one implementation; this full view adds the
    response-reference audits (the hot path proves those at encode time) and
    the whole-journal ownership passes.
    """
    if not records:
        return
    try:
        init = records["init"]
        if not (init["kind"] in ("generation", "workflow", "interactive", "loop")):
            raise ServiceError("corrupt-session", 503)
        session_id(init["sessionId"])
        _principal(init["owner"])
        if "metadata" in init and not isinstance(init["metadata"], dict):
            raise ServiceError("corrupt-session", 503)
        if previous and previous.get("init") != init:
            raise ServiceError("corrupt-session", 503)
        if init.get("config") is not None:
            roles = [init["config"]["configurations"]["generate"]] if init["kind"] == "generation" else init["config"]["configurations"].values()
            for role in roles:
                provider_id, catalog_id = model_key(role["model"])
                provider = validate_provider(role["provider"])
                if provider_id != provider["id"] or not any(model["id"] == catalog_id for model in provider["models"]):
                    raise ServiceError("corrupt-session", 503)
        for key, record in records.items():
            # Per-record rules are shared with the hot candidate validator.
            _validate_record(records, previous, key, record, init)
            # Response-reference links are the one per-record rule family the
            # hot path proves at write time in response_storage.encode_changes.
            if key.startswith("conversation:"):
                history = read_history(records, {"id": record["id"], "count": record["messageCount"], **({"ref": record["historyRef"]} if record.get("historyRef") else {})})
                for message in history:
                    if message.get("responseRef"):
                        request = request_by_ref(records, message["responseRef"])
                        owner = request.get("owner", {}) if request else {}
                        _validate_response_reference(
                            records, message["responseRef"], conversation_key=record["key"],
                            turn_id=message.get("turnId"), submission_id=owner.get("submissionId"),
                                text=message.get("content"), blocks=message.get("blocks"),
                                tool_calls=message.get("toolCalls", _ABSENT))
                terminal = record.get("turn", {}).get("terminal")
                if terminal and terminal.get("responseRef"):
                    _validate_response_reference(records, terminal["responseRef"],
                                                 conversation_key=record["key"],
                                                 turn_id=record["turn"]["id"],
                                                 submission_id=record.get("ownerSubmissionId"),
                                                 text=terminal.get("text"))
            elif key.startswith("input:") and record.get("terminal") and record["terminal"].get("responseRef"):
                _validate_response_reference(records, record["terminal"]["responseRef"],
                                             conversation_key="main", turn_id=record.get("turnId"),
                                             submission_id=record.get("submissionId"),
                                             output=record["terminal"].get("output"))
        referenced = set()
        for key, record in records.items():
            if key.startswith("history:"):
                if len(set(record["entries"])) != len(record["entries"]) or referenced.intersection(record["entries"]) or any(not entry.startswith("message:" + record["conversationId"] + ":") for entry in record["entries"]):
                    raise ServiceError("corrupt-session", 503)
                if record.get("parent") and records["history:" + record["parent"]]["conversationId"] != record["conversationId"]:
                    raise ServiceError("corrupt-session", 503)
                referenced.update(record["entries"])
            elif key.startswith("request:") and not record["payload"]["history"].get("ref"):
                h = record["payload"]["history"]
                referenced.update(f"message:{h['id']}:{i}" for i in range(h["count"]))
        if {key for key in records if key.startswith("message:")} != referenced:
            raise ServiceError("corrupt-session", 503)
        if init["kind"] in ("interactive", "workflow"):
            _validate_current(records)
            for key, node in records.items():
                _validate_timeline_record(records, previous, key, node, init)
    except (KeyError, TypeError, ValueError, ServiceError):
        raise ServiceError("corrupt-session", 503) from None


def _validate_record(records, previous, key, record, init):
    if key.startswith("binding:"):
        binding_id = key[len("binding:"):]
        if (not binding_id or record.get("id") != binding_id or set(record) != {"id", "implementationHash", "config"}
                or not isinstance(record.get("implementationHash"), str) or len(record["implementationHash"]) != 64
                or any(char not in "0123456789abcdef" for char in record["implementationHash"])
                or not isinstance(record.get("config"), dict)):
            raise ServiceError("corrupt-session", 503)
        roles = ([record["config"]["configurations"]["generate"]] if init["kind"] == "generation"
                 else record["config"]["configurations"].values())
        for role in roles:
            provider_id, catalog_id = model_key(role["model"])
            provider = validate_provider(role["provider"])
            if provider_id != provider["id"] or not any(model["id"] == catalog_id for model in provider["models"]):
                raise ServiceError("corrupt-session", 503)
        if previous and key in previous and previous[key] != record:
            raise ServiceError("corrupt-session", 503)
    elif key.startswith("attempt:"):
        validate_attempt(key, record, previous.get(key) if previous else None, lambda ref: request_by_ref(records, ref))
    if key.startswith("conversation:"):
        delegates.validate(records, previous, record, init)
        history = read_history(records, {"id": record["id"], "count": record["messageCount"], **({"ref": record["historyRef"]} if record.get("historyRef") else {})})
        pending = set()
        for message in history:
            if message["role"] == "tool":
                if not (message["callId"] in pending):
                    raise ServiceError("corrupt-session", 503)
                pending.remove(message["callId"])
            else:
                if not (not pending):
                    raise ServiceError("corrupt-session", 503)
                pending.update(c["id"] for c in message.get("toolCalls", []))
        terminal = record.get("turn", {}).get("terminal")
        if terminal and terminal["status"] == "completed" and (init["kind"] in ("workflow", "loop") or record.get("parent")) and "callRef" not in terminal:
            raise ServiceError("corrupt-session", 503)
        if terminal and "callRef" in terminal:
            end = records["call:" + terminal["callRef"]]
            if (init["kind"] not in ("workflow", "loop") and not record.get("parent") or terminal["status"] != "completed"
                    or end["name"] != "end" or end["conversationKey"] != record["key"]
                    or end["turnId"] != record["turn"]["id"] or end["submissionId"] != record["ownerSubmissionId"]
                    or end.get("outcome") != "completed" or end.get("factStatus") != "succeeded"
                    or not end.get("evidence") or end["evidence"]["isError"] is not False or record["turn"].get("batch")):
                raise ServiceError("corrupt-session", 503)
        if terminal:
            if not (not pending):
                raise ServiceError("corrupt-session", 503)
    elif key.startswith("inbox:"):
        delegates.validate_inbox(records, previous, key, record)
    elif key.startswith("call:"):
        if key != "call:" + record["callRef"]:
            raise ServiceError("corrupt-session", 503)
        if "details" in record and not isinstance(record["details"], dict):
            raise ServiceError("corrupt-session", 503)
        if "startedAt" in record and type(record["startedAt"]) is not int:
            raise ServiceError("corrupt-session", 503)
        c = records["conversation:" + record["conversationKey"]]
        if init["kind"] != "interactive" and record["turnId"] != c["turn"]["id"]:
            raise ServiceError("corrupt-session", 503)
        _validate_call_response(records, record)
        if record.get("outcome"):
            if type(record.get("commitSeq")) is not int or record["commitSeq"] < 1 or not record.get("terminalAt") or record.get("factStatus") not in ("succeeded", "failed", "not-executed", "cancelled", "unknown"):
                raise ServiceError("corrupt-session", 503)
            if record["outcome"] == "completed":
                if record["factStatus"] != "succeeded" or not record.get("evidence") or record["evidence"]["isError"] is not False or not ("prepared" in record or "preparedArtifact" in record):
                    raise ServiceError("corrupt-session", 503)
            elif record["factStatus"] == "succeeded":
                raise ServiceError("corrupt-session", 503)
        if previous and key in previous:
            before = previous[key]
            if before.get("outcome") and before != record:
                raise ServiceError("corrupt-session", 503)
            for field in ("callRef", "responseRef", "providerCallId", "name", "rawArguments", "turnId",
                          "conversationKey", "submissionId"):
                if before.get(field) != record.get(field):
                    raise ServiceError("corrupt-session", 503)
            for field in ("prepared", "preparedArtifact", "evidence"):
                if field in before and before[field] != record.get(field):
                    raise ServiceError("corrupt-session", 503)
            if "startedAt" in before and before["startedAt"] != record.get("startedAt"):
                raise ServiceError("corrupt-session", 503)
            if "startedAt" not in before and "startedAt" in record and (before["attempts"] != 0 or record["attempts"] != 1):
                raise ServiceError("corrupt-session", 503)
            if "details" in before and before["details"] != record.get("details"):
                raise ServiceError("corrupt-session", 503)
    elif key.startswith("request:"):
        _validate_request_identity(record, previous.get(key) if previous else None, init, records, lambda ref: request_by_ref(records, ref), previous is not None and key not in previous)
        read_payload(records, record["payload"])
        if previous and key in previous:
            if not (previous[key]["payload"] == record["payload"]):
                raise ServiceError("corrupt-session", 503)
            if not (not previous[key].get("result") or previous[key]["result"] == record.get("result")):
                raise ServiceError("corrupt-session", 503)
    elif key.startswith("input:"):
        if not (key == "input:" + record["requestId"]):
            raise ServiceError("corrupt-session", 503)
        if any("details" in state and not isinstance(state["details"], dict)
               for state in (record.get("stop", {}), record.get("terminal", {}))):
            raise ServiceError("corrupt-session", 503)
        if "bindingId" in record or init.get("config") is not None:
            binding_snapshot(records, init, record.get("bindingId", "initial"))
        if not (record["deadlineAt"] >= record["acceptedAt"]):
            raise ServiceError("corrupt-session", 503)
        if init["kind"] in ("interactive", "workflow"):
            origin = records["branch:" + record["branchId"]]
            version = records.candidate_versions.get(origin["head"]) or records.indexes.versions.get(origin["head"])
            node = records["node:" + record["historyHead"]]
            if version is None or node["depth"] > version.path.count or at(version.path, node["depth"]-1) != record["historyHead"]:
                raise ServiceError("corrupt-session", 503)
        if previous and key in previous:
            before = previous[key]
            if before.get("bindingId", "initial") != record.get("bindingId", "initial"):
                raise ServiceError("corrupt-session", 503)
            if before.get("stop") and before["stop"] != record.get("stop"):
                raise ServiceError("corrupt-session", 503)
            if before.get("turnId") and any(before.get(field) != record.get(field) for field in ("turnId", "requestId", "submissionId")):
                raise ServiceError("corrupt-session", 503)
            if before.get("terminal") and before != record:
                raise ServiceError("corrupt-session", 503)
        if record.get("terminal"):
            if not ("terminalAt" in record):
                raise ServiceError("corrupt-session", 503)
            if not (record["terminal"]["status"] == "completed" and not record.get("stop") or record.get("stop") == record["terminal"] or record["terminal"]["status"] == "discarded"):
                raise ServiceError("corrupt-session", 503)
    elif key.startswith("compaction:") and previous and key in previous:
        _validate_compaction(record, previous[key])
    elif key.startswith("message:") and previous and key in previous:
        if not (previous[key] == record):
            raise ServiceError("corrupt-session", 503)
        if "blocks" in record:
            validate_blocks(record["blocks"], record.get("content"))
    elif key.startswith("message:") and "blocks" in record:
        validate_blocks(record["blocks"], record.get("content"))


def _validate_timeline_record(records, previous, key, node, init):
    if key == "binding":
        if set(node) != {"id"} or not isinstance(node["id"], str):
            raise ServiceError("corrupt-session", 503)
        binding_snapshot(records, init, node["id"])
    elif key.startswith("node:"):
        if previous is not None and key not in previous and node["seq"] != records.commit_seq:
            raise ServiceError("corrupt-session", 503)
        parent = records.get("node:" + (node.get("parent") or ""))
        if node.get("parent") and (not parent or parent["seq"] >= node["seq"] or parent["depth"] + 1 != node["depth"]):
            raise ServiceError("corrupt-session", 503)
        if previous and key in previous and previous[key] != node:
            raise ServiceError("corrupt-session", 503)
    elif key.startswith("branch:"):
        if previous is not None and key not in previous and node["createdSeq"] != records.commit_seq:
            raise ServiceError("corrupt-session", 503)
        if key != "branch:" + node["branchId"] or type(node["createdSeq"]) is not int or node["createdSeq"] < 1:
            raise ServiceError("corrupt-session", 503)
        if "node:" + node["head"] not in records or "node:" + node["baseHead"] not in records or previous and previous.get(key, {}).get("frozen") and previous[key] != node:
            raise ServiceError("corrupt-session", 503)
    elif key.startswith("point:"):
        origin = records["node:" + node["head"]]
        if node["commitSeq"] != origin["seq"] or node["branchId"] != origin["branchId"]:
            raise ServiceError("corrupt-session", 503)
        version = records.candidate_versions.get(node["head"]) or records.indexes.versions.get(node["head"])
        state = View(version.root, records.indexes) if version else records
        if node["kind"] == "interactive-start":
            if init["kind"] != "interactive" or state["conversation:main"].get("turn"):
                raise ServiceError("corrupt-session", 503)
        elif node["kind"] == "interactive-turn":
            turn = state["conversation:main"]["turn"]
            if not turn.get("terminal") or turn.get("batch") or turn.get("request") or turn["requestId"] != node["requestId"] or not state["input:" + node["requestId"]].get("terminal"):
                raise ServiceError("corrupt-session", 503)
        elif node["kind"] in ("workflow-start", "workflow-checkpoint"):
            workflow = state[node["workflowKey"]]
            item = state["input:" + node["requestId"]]
            if init["kind"] != "workflow" or node["workflowKey"] != "workflow:" + item["submissionId"] or item["branchId"] != node["branchId"] or workflow.get("active") or "candidate" in workflow or (workflow["revision"] == 0) != (node["kind"] == "workflow-start"):
                raise ServiceError("corrupt-session", 503)
            for _, child in state.prefix("conversation:"):
                if child.get("ownerSubmissionId") == item["submissionId"] and (not child.get("turn", {}).get("terminal") or child["turn"].get("request") or child["turn"].get("batch")):
                    raise ServiceError("corrupt-session", 503)
            for _, request in state.prefix("request:"):
                owner = request.get("owner", {})
                if owner.get("submissionId") == item["submissionId"] and not owner.get("conversationKey") and not request.get("result") and not request.get("replacedBy"):
                    raise ServiceError("corrupt-session", 503)
        else:
            raise ServiceError("corrupt-session", 503)
        if previous and key in previous and previous[key] != node:
            raise ServiceError("corrupt-session", 503)
    elif key.startswith("rewind:"):
        if set(node) != {"operationId", "pointId", "from", "branch", "commitSeq"} or set(node["from"]) != {"branchId", "head"} or set(node["branch"]) != {"branchId", "head"} or key != "rewind:" + node["operationId"]:
            raise ServiceError("corrupt-session", 503)
        point = records["point:" + node["pointId"]]
        source = records["branch:" + node["from"]["branchId"]]
        created = records["branch:" + node["branch"]["branchId"]]
        if source.get("frozen") is not True or source["head"] != node["from"]["head"] or created["baseHead"] != point["head"] or node["branch"]["head"] != point["head"] or type(node["commitSeq"]) is not int or node["commitSeq"] != created["createdSeq"] or node["from"]["branchId"] == node["branch"]["branchId"]:
            raise ServiceError("corrupt-session", 503)
        if init["kind"] == "workflow" and created.get("seed") != {key: point[key] for key in ("head", "requestId", "workflowKey")}:
            raise ServiceError("corrupt-session", 503)
        if previous and key in previous and previous[key] != node:
            raise ServiceError("corrupt-session", 503)
    elif key.startswith("history:") and previous and key in previous and previous[key] != node:
        raise ServiceError("corrupt-session", 503)


def _validate_current(records):
    current = records["current"]
    branch = records["branch:" + current["branchId"]]
    if branch.get("frozen") or branch["head"] != current["head"] or "node:" + current["head"] not in records:
        raise ServiceError("corrupt-session", 503)
    current_version = records.candidate_versions.get(current["head"]) or records.indexes.versions.get(current["head"])
    if current_version:
        state = View(current_version.root, records.indexes)
        for _, conversation in state.prefix("conversation:"):
            h = dict(id=conversation["id"], ref=conversation["historyRef"], count=conversation["messageCount"])
            read_history(state, h)
            if conversation.get("compaction") and "compaction:" + conversation["compaction"] not in state:
                raise ServiceError("corrupt-session", 503)
