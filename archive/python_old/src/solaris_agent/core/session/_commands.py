"""Session write commands: submit, configure, rebind, rewind and cancel."""
import asyncio
import json

from ...config import clone, identifier, model_key, uuid_like
from ...errors import ServiceError
from .._state import _ABSENT, change, now, uid


def session__validate_configuration(session, values):
    declaration = session._stored.config.get("configuration", {})
    invalid = ServiceError("invalid-configuration")
    if not isinstance(values, dict) or set(values) - set(declaration):
        raise invalid
    conversations = values.get("conversations", {})
    if not isinstance(conversations, dict) or set(conversations) - set(declaration.get("conversations", {})):
        raise invalid
    limits = values.get("limits", {})
    if not isinstance(limits, dict) or set(limits) - set(declaration.get("limits", {})):
        raise invalid
    for key, selected in limits.items():
        bounds = declaration["limits"][key]
        if type(selected) is not int or not bounds["min"] <= selected <= bounds["max"]:
            raise invalid
    for selector, selection in conversations.items():
        available = declaration["conversations"][selector]
        if not isinstance(selection, dict) or set(selection) - set(available):
            raise invalid
        for field, selected in selection.items():
            choices = available[field]
            if field == "instructions":
                if not isinstance(selected, str) or selected not in choices:
                    raise invalid
            elif field in ("model", "tools"):
                if field == "model":
                    if not isinstance(selected, str) or selected not in choices:
                        raise invalid
                elif (not isinstance(selected, list) or any(not isinstance(name, str) for name in selected)
                      or len(set(selected)) != len(selected)
                      or not set(selected) <= set(choices)):
                    raise invalid
            else:
                if type(selected) is not int or not choices["min"] <= selected <= choices["max"]:
                    raise invalid
        if "maxOutputTokens" in selection or "model" in selection:
            base = session._stored.config["configurations"]["generate"] if selector == "generate" and session._stored.init["kind"] == "generation" else session._stored.config["configurations"][selector]
            role = clone(base)
            model_id = model_key(role["model"])[1]
            output = selection.get("maxOutputTokens", role["sampling"]["maxOutputTokens"])
            if "model" in selection:
                _, model_id = model_key(selection["model"])
                role["model"] = selection["model"]
                role["provider"] = clone(session._stored.config["configurationModels"][selection["model"]])
            catalog = next(model for model in role["provider"]["models"] if model["id"] == model_id)
            if output > catalog["maxOutputTokens"]:
                raise invalid
            role["sampling"]["maxOutputTokens"] = output
            try:
                session._stored.server._budget(role, {**session._stored.config["limits"], **values.get("limits", {})})
            except ServiceError:
                raise invalid from None
    delegation = values.get("delegation", {})
    if not isinstance(delegation, dict) or set(delegation) - set(declaration.get("delegation", {})):
        raise invalid
    for key, selected in delegation.items():
        choices = declaration["delegation"][key]
        if key == "targets":
            if (not isinstance(selected, list) or any(not isinstance(name, str) for name in selected)
                    or len(set(selected)) != len(selected)
                    or not set(selected) <= set(choices)):
                raise invalid
        elif type(selected) is not int or not choices["min"] <= selected <= choices["max"]:
            raise invalid
    if "knowledge" in values:
        available = declaration.get("knowledge", {}).get("ids", [])
        selected = values["knowledge"]
        if (not isinstance(selected, list) or any(not isinstance(skill_id, str) for skill_id in selected)
                or len(set(selected)) != len(selected)
                or not set(selected) <= set(available)):
            raise invalid


async def session_configure(session, *, values, branch_id=None):
    stored = session._stored
    if branch_id is not None and not isinstance(branch_id, str):
        raise ServiceError("invalid-branch-id")
    while True:
        binding_id = stored.current_binding_id()
        config = stored.config
        if not isinstance(values, dict) or "configuration" not in config and values:
            raise ServiceError("invalid-configuration")
        session._validate_configuration(values)
        current = stored.records.get("current")
        if current:
            if branch_id is None:
                raise ServiceError("invalid-branch-id")
            if branch_id != current["branchId"]:
                raise ServiceError("stale-branch", 409)
        epoch = stored.epoch
        await stored._require(session._principal, "configure")
        await stored._require_configuration(session._principal, "configure", values)
        if stored.server._closed or stored.journal.faulted or epoch != stored.epoch:
            raise ServiceError("server-closed" if stored.server._closed else "storage-failed" if stored.journal.faulted else "session-blocked", 503)
        async with stored.storage:
            if stored.server._closed or stored.journal.faulted or epoch != stored.epoch:
                raise ServiceError("server-closed" if stored.server._closed else "storage-failed" if stored.journal.faulted else "session-blocked", 503)
            await stored.repair()
            if stored.server._closed or stored.journal.faulted or epoch != stored.epoch:
                raise ServiceError("server-closed" if stored.server._closed else "storage-failed" if stored.journal.faulted else "session-blocked", 503)
            if binding_id != stored.current_binding_id():
                continue
            current = stored.records.get("current")
            if current and branch_id != current["branchId"]:
                raise ServiceError("stale-branch", 409)
            current_records = stored.journal.records.indexes.view(current["head"]) if current else stored.records
            previous = current_records.get("configuration", {"values": {}})
            normalized = clone(values)
            if previous.get("values", {}) == normalized:
                return session._configuration_view(current_records)
            await stored.commit([change("configuration", {"values": normalized})])
            return session._configuration_view()


async def session_rebind(session, *, expected_head, implementation_hash):
    stored = session._stored
    epoch = stored.epoch
    if stored.init["kind"] != "interactive":
        raise ServiceError("unsupported-capability", 400)
    if (not isinstance(expected_head, dict) or set(expected_head) != {"branchId", "head"}
            or any(not isinstance(value, str) or not value for value in expected_head.values())
            or not isinstance(implementation_hash, str) or len(implementation_hash) != 64
            or any(char not in "0123456789abcdef" for char in implementation_hash)):
        raise ServiceError("invalid-rebind")

    def require_live():
        if stored.blocked == "session-closed":
            raise ServiceError("session-closed", 503)
        if stored.server._closed or stored.journal.faulted or epoch != stored.epoch:
            code = ("server-closed" if stored.server._closed else
                    "storage-failed" if stored.journal.faulted else "session-blocked")
            raise ServiceError(code, 503)

    require_live()
    await stored._require(session._principal, "configure")
    require_live()
    available = stored.server._implementation_hashes.get(stored.init["channel"])
    if available is None:
        raise ServiceError("implementation-unavailable", 503)
    if implementation_hash != available:
        raise ServiceError("implementation-conflict", 409)
    definition = stored.server._channels.get(stored.init["channel"])
    if definition is None or definition.kind != "interactive":
        raise ServiceError("implementation-unavailable", 503)
    config = stored.server._channel_snapshot(definition)
    selected_tools = await stored.effective_tools(config["configurations"]["main"],
                                                    configuration_key="main", config=config)
    require_live()
    async with stored.storage:
        require_live()
        current = stored.records.get("current")
        if current != expected_head:
            raise ServiceError("stale-branch", 409)
        if (any(not item.get("terminal") for item in stored.branch_inputs())
                or stored.job and not stored.job.done()
                or stored.callbacks or stored.pending_io
                or stored.resuming and not stored.resuming.done()
                or stored.triggering and not stored.triggering.done()
                or any(not task.done() for task in stored.child_jobs.values())):
            raise ServiceError("session-busy", 409)
        await stored.repair()
        require_live()
        if stored.records.get("current") != expected_head:
            raise ServiceError("stale-branch", 409)
        binding_id = uid()
        binding = dict(id=binding_id, implementationHash=available, config=config)
        conversation = stored.records["conversation:main"]
        require_live()
        await stored.commit([change("binding:" + binding_id, binding),
                             change("binding", {"id": binding_id}),
                             change("configuration", {"values": {}}),
                             change("conversation:main", {**conversation, "tools": selected_tools})])
        stored.ready, stored.blocked = True, ""
    return await session.view()


async def session_submit(session, *, request_id, content=_ABSENT, branch_id=None, continuation=False, mode=None):
    from .. import Submission
    identifier(request_id, "request")
    stored = session._stored
    epoch = stored.epoch

    async def existing_submission():
        async with stored.storage:
            existing = stored.input(request_id)
        if existing is None:
            return None
        await stored._require(session._principal, "read", existing)
        return Submission(session, request_id, stored.input_view(existing), False)

    previous = await session.find_input(request_id)
    if previous is None:
        async with stored.storage:
            item = stored.input(request_id)
            previous = stored.input_view(item) if item else None
        if previous is not None:
            await stored._require(session._principal, "read", item)
    if previous:
        return Submission(session, request_id, previous, False)
    if stored.records.get("current"):
        if not isinstance(branch_id, str) or not branch_id:
            raise ServiceError("invalid-branch-id")
        if branch_id != stored.records["current"]["branchId"]:
            raise ServiceError("stale-branch", 409)
    if mode is not None and (mode != "followUp" or stored.init["kind"] != "interactive"):
        raise ServiceError("unsupported-input-mode")
    branch = stored.records.get("branch:" + branch_id) if branch_id else None
    seed = branch.get("seed") if branch else None
    if type(continuation) is not bool or continuation and (stored.init["kind"] != "workflow" or not seed or content is not _ABSENT or mode is not None):
        raise ServiceError("invalid-input")
    if stored.init["kind"] == "workflow" and bool(seed) != continuation:
        raise ServiceError("invalid-input")
    if not continuation and content is _ABSENT:
        raise ServiceError("invalid-input")
    if stored.init["kind"] == "loop" and "stoppedAt" in stored.records["loop"]:
        raise ServiceError("loop-stopped", 409)
    if not stored.ready or epoch != stored.epoch:
        raise ServiceError("session-blocked", 503)
    if stored.init["kind"] == "loop" and request_id.startswith("loop-"):
        raise ServiceError("reserved-request-id")
    if stored.init["kind"] != "interactive" and stored.branch_inputs():
        raise ServiceError("input-limit", 409)
    definition = stored.server._channels.get(stored.init["channel"])
    if definition is None or definition.kind != stored.init["kind"]:
        raise ServiceError("implementation-unavailable", 503)
    inherited_configuration_input = None
    try:
        if continuation:
            source = stored.journal.records.indexes.view(seed["head"])
            original = source["input:" + seed["requestId"]]
            inherited_configuration_input = original
            content, parsed = clone(original["content"]), clone(original["parsed"])
            checkpoint = source[seed["workflowKey"]]
            workflow = dict(checkpoint=clone(checkpoint["checkpoint"]), progress=clone(checkpoint["progress"]), revision=0, inheritedHead=seed["head"])
            rendered = None
        else:
            content = clone(content)
        if len(json.dumps(content, ensure_ascii=False).encode()) > 64*1024:
            raise ServiceError("input-too-large", 413)
        if not continuation:
            parsed = clone(definition.parse_input(content)) if definition.parse_input else clone(content)
        if not continuation and definition.parse_input is None and (not isinstance(parsed, str) or not parsed.strip()):
            raise ValueError
        if not continuation:
            workflow, rendered = None, None
        if stored.init["kind"] == "generation":
            rendered = definition.render_input(clone(parsed)) if definition.render_input else parsed
            if not isinstance(rendered, str) or not rendered.strip():
                raise ValueError
        elif not continuation and stored.init["kind"] in ("workflow", "loop"):
            checkpoint = clone(definition.initial(clone(parsed)))
            workflow = dict(checkpoint=checkpoint, progress=clone(definition.progress(clone(checkpoint))) if definition.progress else None, revision=0)
    except ServiceError:
        raise
    except Exception:
        raise ServiceError("invalid-input") from None
    while True:
        existing = await existing_submission()
        if existing:
            return existing
        binding_id = stored.current_binding_id()
        configuration_values = stored.configuration_values()
        try:
            await stored._require_configuration(session._principal, "execute", configuration_values, inherited_configuration_input)
            await stored._require(session._principal, "execute", stored.active())
        except ServiceError:
            existing = await existing_submission()
            if existing:
                return existing
            raise
        duplicate = None
        retry_configuration = False
        async with stored.storage:
            # A concurrent first admission wins regardless of this retry's body or configuration.
            duplicate = stored.input(request_id)
            if duplicate is None:
                if stored.records.get("current") and branch_id != stored.records["current"]["branchId"]:
                    raise ServiceError("stale-branch", 409)
                if epoch != stored.epoch or not stored.ready or stored.server._closed:
                    raise ServiceError("session-blocked", 503)
                if binding_id != stored.current_binding_id() or configuration_values != stored.configuration_values():
                    retry_configuration = True
                elif stored.init["kind"] != "interactive" and stored.branch_inputs():
                    raise ServiceError("input-limit", 409)
                elif stored.init["kind"] == "loop":
                    item, seq = await stored._admit_loop(content, parsed, workflow, request_id, configuration_values=configuration_values)
                else:
                    timeout = configuration_values.get("limits", {}).get("timeoutMs", stored.config["limits"]["timeoutMs"])
                    item = dict(submissionId=uid(), requestId=request_id, content=content, parsed=parsed, acceptedAt=now(), deadlineAt=now()+timeout, configurationValues=configuration_values, bindingId=binding_id)
                    if branch_id:
                        item["branchId"] = branch_id
                    if continuation:
                        item["inheritedHead"] = seed["head"]
                        item["inheritedRequestId"] = seed["requestId"]
                    if rendered is not None:
                        item["rendered"] = rendered
                    changes = [change("input:" + request_id, item)]
                    if workflow is not None:
                        changes.append(change("workflow:" + item["submissionId"], workflow))
                    if stored.init["kind"] == "interactive":
                        current = stored.active()
                        if current and current.get("stop"):
                            raise ServiceError("session-stopping", 409)
                        queued = [i for i in stored.branch_inputs() if i.get("delivery") == "queued"]
                        busy = current is not None or bool(queued)
                        if busy and len(queued) >= stored.config["limits"]["maxQueuedInputs"]:
                            raise ServiceError("queue-full", 429)
                        item["delivery"] = "queued"
                        if not busy:
                            changes = stored.include(item)
                            item = next(e["value"] for e in changes if e["id"] == "input:"+request_id)
                    seq = await stored.commit(changes)
        if duplicate is not None:
            await stored._require(session._principal, "read", duplicate)
            return Submission(session, request_id, stored.input_view(duplicate), False)
        if retry_configuration:
            continue
        break
    receipt = {**stored.input_view(stored.input(request_id)), "status": "accepted", "commitSeq": seq, "progress": {"phase": "accepted", **({"details": workflow["progress"]} if workflow else {})}}
    stored.schedule()
    stored.arm_timer()
    return Submission(session, request_id, receipt, True)


async def session_rewind(session, *, operation_id, point_id, expected_head):
    result, created = await session._rewind(operation_id=operation_id, point_id=point_id, expected_head=expected_head)
    return {**result, "created": created}


async def session__rewind(session, *, operation_id, point_id, expected_head):
    stored = session._stored
    if stored.init["kind"] not in ("interactive", "workflow"):
        raise ServiceError("unsupported-capability")
    identifier(operation_id, "operation")
    if not isinstance(point_id, str) or not isinstance(expected_head, dict) or set(expected_head) != {"branchId", "head"} or not all(isinstance(v, str) and v for v in expected_head.values()):
        raise ServiceError("invalid-input")
    point = stored.records.get("point:" + point_id)
    if not point:
        raise ServiceError("rewind-point-not-found", 404)
    target = stored.journal.records.indexes.view(point["head"])
    await stored._require(session._principal, "rewind", records=target)
    await stored._require(session._principal, "read", records=target)
    async with stored.storage:
        if stored.server._closed or stored.journal.faulted:
            raise ServiceError("storage-failed" if stored.journal.faulted else "server-closed", 503)
        old = stored.records.get("rewind:" + operation_id)
        if old:
            if old["pointId"] != point_id or old["from"] != expected_head:
                raise ServiceError("rewind-id-conflict", 409)
            return clone(old), False
        if stored.records["current"] != expected_head:
            raise ServiceError("stale-branch", 409)
        if any(not item.get("terminal") for item in stored.branch_inputs()) or stored.job and not stored.job.done() or stored.callbacks or stored.pending_io or stored.resuming and not stored.resuming.done():
            raise ServiceError("rewind-busy", 409)
        await stored.repair()
        branch_id, seq = uid(), stored.journal.seq+1
        branch = dict(branchId=branch_id, head=point["head"])
        new = dict(**branch, baseHead=point["head"], createdSeq=seq)
        if stored.init["kind"] == "workflow":
            new["seed"] = {key: point[key] for key in ("head", "requestId", "workflowKey")}
        old_branch = stored.records["branch:" + expected_head["branchId"]]
        receipt = dict(operationId=operation_id, pointId=point_id, **{"from": clone(expected_head)}, branch=branch, commitSeq=seq)
        changes = [change("branch:" + expected_head["branchId"], {**old_branch, "frozen": True}), change("branch:" + branch_id, new), change("current", branch), change("rewind:" + operation_id, receipt)]
        if stored.init["kind"] == "interactive":
            c = clone(target["conversation:main"])
            c.pop("turn", None)
            c.pop("ownerSubmissionId", None)
            c.pop("material", None)
            changes.append(change("conversation:main", c))
        await stored.commit(changes)
        return clone(receipt), True


async def session_cancel(session, *, turn_id=None, branch_id=None):
    stored = session._stored
    if stored.records.get("current") and (not isinstance(branch_id, str) or not branch_id):
        raise ServiceError("invalid-branch-id")
    await stored._require(session._principal, "cancel")
    async with stored.storage:
        if stored.server._closed:
            raise ServiceError("session-closed", 503)
        if turn_id is not None:
            if stored.init["kind"] != "interactive":
                raise ServiceError("unsupported-capability")
            uuid_like(turn_id)
            target = next((i for i in stored.inputs() if i.get("turnId") == turn_id), None)
            if target is None or target.get("branchId") != branch_id:
                raise ServiceError("turn-not-found", 404)
        else:
            target = stored.active() or stored.current()
        if stored.records.get("current") and branch_id != stored.records["current"]["branchId"] and not (turn_id is not None and target.get("terminal")):
            raise ServiceError("stale-branch", 409)
        await stored.repair()
        if stored.server._closed:
            raise ServiceError("session-closed", 503)
        if stored.init["kind"] == "loop":
            loop = stored.records["loop"]
            if "stoppedAt" not in loop:
                # Future trigger and current stop decision share one commit boundary.
                changes = [change("loop", {**loop, "stoppedAt": now()})]
                if target and not target.get("terminal") and not target.get("stop"):
                    changes.append(change("input:"+target["requestId"], {**target, "stop": {"status": "cancelled", "code": "deadline" if now() >= target["deadlineAt"] else "cancelled"}}))
                await stored.commit(changes)
                stored.epoch += 1
            stored.ready = False
            stored.signal.set()
        elif target and not target.get("terminal"):
            await stored._save_stop(target["requestId"], "cancelled", "cancelled")
        elif turn_id is None and stored.init["kind"] == "interactive":
            await stored.commit([change("input:" + i["requestId"], {**i, "delivery": "discarded", "terminal": {"status": "discarded", "code": "cancelled"}, "terminalAt": now()}) for i in stored.branch_inputs() if i.get("delivery") == "queued"])
    if target and not target.get("terminal") and stored.job:
        task = stored.job
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    async with stored.storage:
        if stored.server._closed:
            raise ServiceError("server-closed", 503)
        await stored._finish_stops()
    stored.arm_timer()
    if stored.init["kind"] == "loop":
        return dict(sessionId=session.session_id, status="stopped", cancelRequested=True)
    latest = stored.input(target["requestId"]) if target else None
    status = latest.get("terminal", {}).get("status", "idle") if latest else "idle"
    return dict(sessionId=session.session_id, **({"turnId": turn_id} if turn_id is not None else {}), status=status, cancelRequested=status == "cancelled")


def session_submission(session, request_id):
    from .. import Submission
    return Submission(session, request_id, None, False)
