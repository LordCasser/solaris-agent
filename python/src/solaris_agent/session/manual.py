"""Idle manual compaction: one operation, one summary, no branch move.

Admission and the final append share one synchronous segment. The summary
itself is the only await. Adoption writes the compaction fact and the
receipt; it does not write a node, a point, a turn, or a replacement request.
"""

import asyncio
import json
from types import SimpleNamespace

from ..core.context.compaction import (
    checked_compactions, closed_range, compaction_key, fits, manual_shortens,
    new_compaction, project_messages, summary_input, summary_references,
    check_summary)
from ..core.conversation import RECORD_KEY
from ..core.execution.compaction import RETAIN_DIVISOR, SUMMARY_ATTEMPTS
from ..core.execution.generation import next_attempt_number, resolve_secret
from ..core.model.attempt import (
    failed_attempt, pending_attempt, run_attempt, stopped_unknown_attempt,
    succeeded_attempt)
from ..core.model.request import build_request, reestimate_budget
from ..core.model.route import model_binding_hash, route_persisted, route_selected
from ..core.model.selection import apply_selection, relayed_sources, skill_sources
from ..core.model.skill_text import authorize_request_read, authorize_skill_read
from ..core.surface import snapshot
from ..definitions.configuration import branch_explicit_id, project_values
from ..errors import ModelError, ServiceError
from ..records import closure, timeline
from ..util.time import deadline_after, expired, now
from . import branch_control, branches, history
from .session import attempt_key, stop_wait
from .submission import Submission
from .usage import _authorize_metadata_read, _belongs, _metadata_owner

_STATUSES = ("pending", "blocked", "noop", "adopted", "failed", "cancelled")
_OWNER_KEY = "conversation"
_SAFE = 2**53 - 1


def require_idle(session) -> None:
    """Reject a new business input while a manual compaction is unfinished."""
    if open_manual(session) is not None:
        raise ServiceError("compaction-busy", 409)


def get_manual(session, operation_id):
    """The stored operation, or None. A present but damaged record is corrupt."""
    value = session._journal.records.get("compaction-op:" + operation_id)
    if value is None:
        return None
    branch = value.get("branch") if isinstance(value, dict) else None
    expected = value.get("expectedHead") if isinstance(value, dict) else None
    if (not isinstance(value, dict) or value.get("operationId") != operation_id
            or not isinstance(expected, dict) or not isinstance(branch, dict)
            or set(expected) != {"branchId", "head"}
            or set(branch) != {"branchId", "head"}
            or expected.get("head") != branch.get("head")
            or expected.get("branchId") != branch.get("branchId")
            or not isinstance(expected.get("branchId"), str)
            or not expected["branchId"]
            or not isinstance(expected.get("head"), str) or not expected["head"]
            or type(value.get("untilCommit")) is not int
            or not 0 <= value["untilCommit"] <= _SAFE
            or type(value.get("commitSeq")) is not int
            or not 1 <= value["commitSeq"] <= _SAFE
            or not isinstance(value.get("model"), str) or not value["model"]
            or not isinstance(value.get("sources"), list)
            or value.get("status") not in _STATUSES
            or type(value.get("maxOutputTokens")) is not int
            or type(value.get("contextTokens")) is not int
            or not isinstance(value.get("modelBindingHash"), str)
            or value["modelBindingHash"] == ""
            or not (value.get("boundHash") is None
                    or isinstance(value.get("boundHash"), str))):
        raise ServiceError("corrupt-session", 503)
    return value


def open_manual(session):
    """The one unfinished manual operation, if this session has one."""
    for key in session._journal.records:
        if not isinstance(key, str) or not key.startswith("compaction-op:"):
            continue
        operation = get_manual(session, key[len("compaction-op:"):])
        if operation["status"] in ("pending", "blocked"):
            return operation
    return None


def recover(session) -> bool:
    """Resume one open manual operation, or refuse a drifted binding first."""
    operation = open_manual(session)
    if operation is None:
        return False
    if session._manual_driver is not None or session._closing:
        return False
    stop = session._journal.records.get("stop")
    named = isinstance(stop, dict) and stop.get("operationId") == operation["operationId"]
    if (not named and not expired(operation.get("deadlineAt"))
            and (session._implementation_drifted()
                 or session.bound_hash != operation.get("boundHash"))):
        raise ServiceError("implementation-incompatible", 409)
    if (session._closing or session._manual_driver is not None
            or (open_manual(session) or {}).get("operationId")
            != operation["operationId"]):
        return False
    drive(session, operation)
    return True


async def compact(session, request) -> dict:
    """Admit or replay one manual compaction, then wait for a new pending one."""
    receipt, task = _admit(session, request)
    if task is not None:
        await task
        receipt = _receipt(get_manual(session, receipt["operationId"]), True)
    return receipt


async def cancel_manual(session, operation, branch_id) -> dict:
    """Cancel the open operation. A turn id never reaches this path."""
    session._check("cancel")
    branch_control.require_current_branch(session, branch_id)
    current = get_manual(session, operation["operationId"])
    if current["status"] in ("pending", "blocked"):
        stop = {"status": "cancelled", "operationId": operation["operationId"],
                "requestedAt": now()}
        source = "manual:" + operation["operationId"]
        span = checked_compactions(session._journal.records).get(source)
        pending = ([] if span is None
                   else _pending_changes(session._journal.records, span["summary"]))
        driver = session._manual_driver
        _commit(session, {**current, "status": "cancelled", "reason": "cancelled"},
                [{"id": "stop", "value": stop}, *pending])
        session._stop = stop
        if driver is not None:
            driver._cancel()
            await driver._join(stop_wait(current))
    return {"sessionId": session.session_id, "status": "stopped",
            "cancelRequested": True}


def drive(session, operation) -> bool:
    """Start the one manual driver. A second start is a no-op."""
    if session._manual_driver is not None or session._closing:
        return False
    driver = Submission(operation["operationId"])
    session._manual_driver = driver
    task = asyncio.get_running_loop().create_task(
        _run(session, operation, driver))
    driver._attach(task)
    return True


async def _run(session, operation, driver) -> None:
    try:
        await _resume(session, operation, driver)
    finally:
        if session._manual_driver is driver:
            session._manual_driver = None


def _admit(session, request):
    """Validate and append without awaiting. Returns ``(receipt, task)``."""
    initial = session._journal.records.get("session")
    if (not isinstance(initial, dict) or initial.get("kind") != "interactive"
            or session.channel.kind != "interactive"):
        raise ServiceError("unsupported-capability")
    if (not isinstance(request, dict) or set(request) != {"operationId", "expectedHead"}):
        raise ServiceError("invalid-input")
    operation_id = request["operationId"]
    branches._operation(operation_id)
    branch_id, head = branches._expected(request["expectedHead"])
    branch = {"branchId": branch_id, "head": head}
    replay = _replay(session, operation_id, branch)
    if replay is not None:
        return replay, None
    _belongs(session, _metadata_owner(session._journal.records))
    session._check("configure")
    selection = _selection(session)
    source, entry, provider, _messages, _specs = apply_selection(
        session, {"selection": selection}, "main", session.channel,
        session.model_entry, [], provider=session.provider)
    timeout = _timeout(session, selection)
    session._check("execute", model=source.model)
    replay = _replay(session, operation_id, branch)
    if replay is not None:
        return replay, None
    _belongs(session, _metadata_owner(session._journal.records))
    current = session._journal.records.get("current")
    if (not isinstance(current, dict) or current.get("branchId") != branch_id
            or current.get("head") != head):
        raise ServiceError("stale-branch", 409)
    if session._implementation_drifted():
        raise ServiceError("implementation-incompatible", 409)
    if (branches.has_open_work(branches.open_work(session))
            or session._active_tool_calls):
        raise ServiceError("compaction-busy", 409)
    if not _same(selection, _selection(session)):
        return _admit(session, {"operationId": operation_id, "expectedHead": branch})
    output = source.sampling.get("maxOutputTokens")
    limit = entry["maxOutputTokens"]
    operation = {
        "operationId": operation_id, "branch": branch, "expectedHead": dict(branch),
        "untilCommit": session._journal.seq, "commitSeq": session._journal.seq + 1,
        "status": "pending", "model": source.model,
        "modelBindingHash": model_binding_hash(source.model, provider, entry),
        "boundHash": session.bound_hash,
        "maxOutputTokens": limit if output is None else min(output, limit),
        "contextTokens": entry["contextTokens"],
        "sources": list(skill_sources({"selection": selection}) or ()),
    }
    if timeout is not None:
        operation["timeoutMs"] = timeout
        operation["deadlineAt"] = deadline_after(timeout)
    if _history(session, operation)["span"] is None:
        operation = {**operation, "status": "noop", "reason": "nothing-to-compact"}
    stored = _commit(session, operation)
    task = None
    if stored["status"] == "pending":
        drive(session, stored)
        task = session._manual_driver._task
    return _receipt(stored, True), task


def _replay(session, operation_id, branch):
    operation = get_manual(session, operation_id)
    if operation is None:
        return None
    saved = operation["branch"]
    if saved["branchId"] != branch["branchId"] or saved["head"] != branch["head"]:
        raise ServiceError("compaction-id-conflict", 409)
    _authorize_metadata_read(session, _metadata_owner(session._journal.records))
    return _receipt(get_manual(session, operation_id), False)


def _selection(session) -> dict:
    _options, defaults = session._configuration_surface()
    return project_values(defaults, session._explicit_layer())


def _timeout(session, selection):
    limits = selection.get("limits") if isinstance(selection, dict) else None
    if isinstance(limits, dict) and "timeoutMs" in limits:
        return limits["timeoutMs"]
    declared = session.channel.limits
    if isinstance(declared, dict):
        return declared.get("timeoutMs")
    return getattr(declared, "timeoutMs", None)


def _history(session, operation) -> dict:
    """Closed range on the operation's fixed snapshot. No host callback."""
    branch = operation["branch"]
    view = history.snapshot(session, branch["branchId"], branch["head"],
                            operation["untilCommit"])
    original = history.conversation_messages(session, view, RECORD_KEY)
    conversation_id = view.records[RECORD_KEY]["conversationId"]
    projected, compaction = project_messages(view.records, original, conversation_id)
    if len(original) <= 1:
        span = None
    else:
        span = closed_range(
            original, conversation_id,
            keep_recent=max(1, (operation["contextTokens"]
                                - operation["maxOutputTokens"]) // RETAIN_DIVISOR),
            closed_ends=closure.closed_step_ends(view.records, RECORD_KEY, original),
            fixed_end=1, previous=compaction)
    return {"view": view, "original": original, "projected": projected,
            "compaction": compaction, "span": span, "conversationId": conversation_id}


def _commit(session, operation, changes=()):
    stored = {**operation, "commitSeq": session._journal.seq + 1}
    session._append_manual([*changes, {
        "id": "compaction-op:" + operation["operationId"], "value": stored}])
    return stored


def _receipt(operation, created) -> dict:
    body = {
        "operationId": operation["operationId"],
        "branch": {"branchId": operation["branch"]["branchId"],
                   "head": operation["branch"]["head"]},
        "commitSeq": operation["commitSeq"], "created": created,
        "status": operation["status"],
    }
    if "reason" in operation:
        body["reason"] = operation["reason"]
    if "compactionRef" in operation:
        body["compactionRef"] = operation["compactionRef"]
    covered = operation.get("coveredRange")
    if isinstance(covered, dict):
        body["coveredRange"] = {"from": covered["from"], "to": covered["to"]}
    return body


def _same(left, right) -> bool:
    return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)


def _settled(session, driver, operation) -> bool:
    if session._closing:
        return True
    task = driver._task
    if task is not None and task.cancelling():
        return True
    current = get_manual(session, operation["operationId"])
    return current["status"] not in ("pending", "blocked")


def _qualify(session, operation) -> None:
    if expired(operation.get("deadlineAt")):
        raise ServiceError("deadline")
    _belongs(session, _metadata_owner(session._journal.records))
    if (session._implementation_drifted()
            or operation.get("boundHash") != session.bound_hash):
        raise ServiceError("implementation-incompatible", 409)
    records = session._journal.records
    current = records.get("current")
    if (not isinstance(current, dict)
            or current.get("branchId") != operation["branch"]["branchId"]):
        raise ServiceError("stale-branch", 409)
    if current.get("head") == operation["branch"]["head"]:
        return
    index = timeline.checked_timeline(records)
    path = timeline.chain(index, current["head"])
    try:
        at = path.index(operation["branch"]["head"])
    except ValueError:
        raise ServiceError("stale-branch", 409) from None
    updates = {seq for seq, _value in session._journal.versions(
        branch_explicit_id(operation["branch"]["branchId"]))}
    if any(index["nodes"][node]["seq"] not in updates for node in path[at + 1:]):
        raise ServiceError("stale-branch", 409)


def _pending_changes(records, summary_ref) -> list:
    changes = []
    for attempt in snapshot.attempts(records).get(summary_ref, []):
        if attempt.get("status") != "pending":
            continue
        key = attempt_key(summary_ref, attempt)
        if key not in records:
            key = "attempt:" + summary_ref
        changes.append({"id": key, "value": stopped_unknown_attempt(attempt)})
    return changes


def _saved_candidate(records, summary_ref):
    succeeded = [attempt for attempt in snapshot.attempts(records).get(summary_ref, [])
                 if attempt.get("status") == "succeeded"]
    if succeeded:
        attempt = succeeded[-1]
        text = attempt.get("text")
        stop = ("tools" if attempt.get("toolCalls") or attempt.get("summaryHadToolCalls")
                else attempt.get("stop"))
        if not isinstance(text, str) or stop not in ("stop", "tools", "length"):
            raise ServiceError("corrupt-session", 503)
        candidate = {"text": text, "stop": stop}
        if attempt.get("toolCalls"):
            candidate["toolCalls"] = attempt["toolCalls"]
        return candidate
    request = records.get("request:" + summary_ref)
    result = request.get("result") if isinstance(request, dict) else None
    if not isinstance(result, dict):
        return None
    if (not isinstance(result.get("text"), str)
            or result.get("stop") not in ("stop", "tools", "length")):
        return None
    return {"text": result["text"], "stop": result["stop"]}


def _allowance(request) -> int:
    budget = request.get("contextBudget") if isinstance(request, dict) else None
    if not isinstance(budget, dict):
        raise ServiceError("corrupt-session", 503)
    window = budget.get("contextTokens")
    reserved = budget.get("reservedOutputTokens")
    headroom = budget.get("headroomTokens") or 0
    if type(window) is not int or type(reserved) is not int or type(headroom) is not int:
        raise ServiceError("corrupt-session", 503)
    return window - reserved - headroom


async def _resume(session, operation, driver) -> None:
    source = "manual:" + operation["operationId"]
    if _settled(session, driver, operation):
        return
    try:
        records = session._journal.records
        prior = checked_compactions(records).get(source)
        abandoned = ([] if prior is None
                     else _pending_changes(records, prior["summary"]))
        stop = records.get("stop")
        if isinstance(stop, dict) and stop.get("operationId") == operation["operationId"]:
            _commit(session, {**operation, "status": "cancelled", "reason": "cancelled"},
                    abandoned)
            return
        if abandoned:
            _commit(session, operation, abandoned)
        _qualify(session, operation)
        candidate = None if prior is None else _saved_candidate(records, prior["summary"])
        number = 1 if prior is None else next_attempt_number(session, prior["summary"])
        if candidate is None and number > SUMMARY_ATTEMPTS:
            raise ServiceError("compaction-rejected")
        provider, entry = route_selected(session, operation["model"])
        if (model_binding_hash(operation["model"], provider, entry)
                != operation["modelBindingHash"]):
            raise ServiceError("implementation-incompatible", 409)
        session._check("execute", model=operation["model"])
        if _settled(session, driver, operation):
            return
        captured = _history(session, operation)
        span = captured["span"]
        if span is None:
            raise ServiceError("corrupt-session", 503)
        running = {key: value for key, value in operation.items() if key != "reason"}
        running["status"] = "pending"

        def recheck() -> None:
            _qualify(session, operation)
            covered = [message for message in captured["original"]
                       if message["index"] <= span["to"] - 1]
            history.authorize(session, captured["view"], RECORD_KEY, covered)
            authorize_skill_read(session, relayed_sources(covered))
            for message in covered:
                response_ref = message.get("responseRef")
                if isinstance(response_ref, str):
                    authorize_request_read(
                        session, captured["view"].records.get("request:" + response_ref))

        fact = prior
        if fact is None:
            body = summary_input(
                captured["original"], captured["conversationId"], span,
                projected=None if captured["compaction"] is None else captured["projected"],
                records=captured["view"].records)
            channel = SimpleNamespace(
                model=operation["model"],
                sampling={"maxOutputTokens": operation["maxOutputTokens"]})
            reference, request = build_request(
                channel, entry, body["messages"],
                origin="manual-compaction", purpose="summary",
                owner={"operationId": operation["operationId"],
                       "conversationKey": _OWNER_KEY},
                provider=provider)
            request["summaryFor"] = source
            request["summaryMaterialVersion"] = 1
            request["historySource"] = {
                "branchId": operation["branch"]["branchId"],
                "head": operation["branch"]["head"],
                "untilCommit": operation["untilCommit"],
                "conversationKey": _OWNER_KEY,
                "conversationId": captured["conversationId"],
                "range": {"from": span["from"], "to": span["to"]},
            }
            if operation["sources"]:
                request["sources"] = list(operation["sources"])
            request["contextBudget"] = reestimate_budget(request, session)
            if not fits(request["contextBudget"]["estimatedInputTokens"],
                        _allowance(request)):
                raise ServiceError("context-budget")
            previous = None if captured["compaction"] is None else captured["compaction"]["source"]
            fact = new_compaction(source, reference, span, previous=previous)
            if _settled(session, driver, operation):
                return
            _commit(session, running, [
                {"id": compaction_key(source), "value": fact},
                {"id": "request:" + reference, "value": request}])
        else:
            request = records.get("request:" + fact["summary"])
            if (not isinstance(request, dict)
                    or snapshot.manual_owner(records, fact["summary"], request)["operationId"]
                    != operation["operationId"]
                    or fact.get("to") != span["to"] or fact.get("from") != span["from"]
                    or request.get("tools") is not None):
                raise ServiceError("corrupt-session", 503)
            reference = fact["summary"]
            route_persisted(session, request, provider)
        if candidate is None:
            candidate = await _sample(
                session, operation, driver, running, provider, entry, fact,
                request, reference, number, recheck)
        if _settled(session, driver, operation):
            return
        _qualify(session, operation)
        session._check("execute", model=operation["model"])
        recheck()
        authorize_request_read(session, request)
        verdict = check_summary(
            candidate, summary_references(
                captured["original"], captured["conversationId"], span))
        if not verdict["accepted"]:
            raise ServiceError("compaction-rejected")
        if not manual_shortens(captured["original"], captured["projected"], span,
                               verdict["text"]):
            raise ServiceError("compaction-rejected")
        _qualify(session, operation)
        if _settled(session, driver, operation):
            return
        adopted = {**fact, "adoptedOp": operation["operationId"]}
        _commit(session, {
            **running, "status": "adopted", "compactionRef": source,
            "coveredRange": {"from": span["from"], "to": span["to"]},
        }, [{"id": compaction_key(source), "value": adopted}])
    except Exception as error:
        if _settled(session, driver, operation):
            return
        reason = ("deadline" if expired(operation.get("deadlineAt"))
                  else error.code if isinstance(error, ServiceError)
                  else "internal-error")
        if reason in ("storage-failed", "corrupt-session"):
            raise
        status = ("blocked" if reason in ("authorization-unavailable",
                                          "implementation-incompatible")
                  else "failed")
        current = get_manual(session, operation["operationId"])
        if current["status"] != status or current.get("reason") != reason:
            _commit(session, {**operation, "status": status, "reason": reason})


async def _sample(session, operation, driver, running, provider, entry, fact,
                  request, reference, number, recheck):
    """Send at most the remaining attempts. No business quota is charged."""
    for ordinal in range(number, SUMMARY_ATTEMPTS + 1):
        if _settled(session, driver, operation):
            return None
        _qualify(session, operation)
        session._check("execute", model=request["model"])
        secret = resolve_secret(provider, session)
        if _settled(session, driver, operation):
            return None
        _qualify(session, operation)
        recheck()
        authorize_request_read(session, request)
        if _settled(session, driver, operation):
            return None
        _qualify(session, operation)
        request["contextBudget"] = reestimate_budget(request, session)
        if not fits(request["contextBudget"]["estimatedInputTokens"],
                    _allowance(request)):
            return None
        pending = {**pending_attempt(), "number": ordinal}
        if not _commit_attempt(session, operation, driver, running, reference, pending):
            return None
        # The operation id can equal a business request id. Attempt observation
        # treats a settled input of that id as the end of this dispatch.
        try:
            result = await run_attempt(
                session.protocol, provider, request, secret,
                operation.get("deadlineAt"), qualify=recheck,
                observation=None)
        except asyncio.CancelledError:
            if _settled(session, driver, operation):
                return None
            raise
        except Exception as error:
            code = (error.code if isinstance(error, (ServiceError, ModelError))
                    else "deadline" if isinstance(error, TimeoutError) else "internal-error")
            failed = {**failed_attempt(code, pending["startedAt"], error),
                      "number": ordinal}
            _commit_attempt(session, operation, driver, running, reference, failed)
            if _settled(session, driver, operation):
                return None
            _qualify(session, operation)
            if isinstance(error, ModelError):
                continue
            if isinstance(error, TimeoutError):
                raise ServiceError("deadline") from error
            raise
        attempt = {**succeeded_attempt(result, pending["startedAt"]), "number": ordinal}
        if result.get("toolCalls"):
            attempt["summaryHadToolCalls"] = True
        if not _commit_attempt(session, operation, driver, running, reference, attempt):
            return None
        return result
    return None


def _commit_attempt(session, operation, driver, running, reference, attempt) -> bool:
    """Append one manual attempt without decorating a timeline node."""
    if _settled(session, driver, operation):
        return False
    key = attempt_key(reference, attempt)
    if attempt["status"] != "succeeded":
        _commit(session, running, [{"id": key, "value": attempt}])
        session._seal_attempt(reference, attempt)
        return True
    request = session._journal.records.get("request:" + reference)
    owner = request.get("owner") if isinstance(request, dict) else None
    if (not isinstance(request, dict) or not isinstance(owner, dict)
            or request.get("origin") != "manual-compaction"
            or owner.get("operationId") != operation["operationId"]):
        raise ServiceError("corrupt-session", 503)
    result = {"text": attempt["text"], "blocks": list(attempt["blocks"]),
              "stop": attempt["stop"]}
    adopted = {**attempt, "responseRef": reference}
    try:
        _commit(session, running, [
            {"id": "request:" + reference, "value": {**request, "result": result}},
            {"id": key, "value": adopted}])
    except ServiceError as error:
        if error.code == "storage-failed":
            failed = {field: attempt[field] for field in (
                "number", "startedAt", "finishedAt", "usage", "finalFields")
                if field in attempt}
            failed.update(status="failed", error={"code": "storage-failed"})
            try:
                _commit(session, running, [{"id": key, "value": failed}])
            except ServiceError:
                pass
            else:
                session._seal_attempt(reference, failed)
        raise
    session._seal_attempt(reference, adopted)
    return True
