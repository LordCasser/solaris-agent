"""_Stored runtime state: construction, shared primitives, gates and the commit family."""
import asyncio
import inspect
import time
from uuid import uuid4

from ..config import clone
from ..errors import ServiceError
from ._binding import binding_snapshot, execution_config as project_execution_config, selected_knowledge
from .execution import _delegation as delegates


_ABSENT = object()


def now():
    return time.time_ns() // 1_000_000


def uid():
    return str(uuid4())


def change(key, value):
    return {"id": key, "value": value}


async def invoke(fn, *args):
    value = fn(*args)
    return await value if inspect.isawaitable(value) else value


async def bounded(awaitable, milliseconds):
    """Cancel local work at its boundary even if a deployment callback is late."""
    task = asyncio.ensure_future(awaitable)
    try:
        done, _ = await asyncio.wait([task], timeout=max(1, milliseconds) / 1000)
        if task in done:
            return task.result()
        raise TimeoutError
    finally:
        if not task.done():
            task.cancel()
            task.add_done_callback(lambda t: t.exception() if not t.cancelled() else None)


async def _finish_io(task):
    """An owned file operation must finish before its waiter releases storage."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    result = task.result()
    if cancelled:
        raise asyncio.CancelledError
    return result


def _principal(p):
    if not isinstance(p, dict) or not all(p.get(k) for k in ("id", "namespace", "scope")):
        raise ServiceError("unauthenticated", 401)


def _owned(a, b):
    return a["id"] == b["id"] and a["namespace"] == b["namespace"]


def _limit(limit):
    if type(limit) is not int or not 1 <= limit <= 200:
        raise ServiceError("invalid-limit")


def _after(ids, cursor):
    if cursor is None:
        return 0
    if cursor not in ids:
        raise ServiceError("invalid-cursor")
    return ids.index(cursor) + 1


def _page(items, limit, key):
    return {"items": items[:limit], **({"cursor": items[limit-1][key]} if len(items) > limit else {})}


class _Stored:
    def __init__(self, server, journal, folder):
        self.server, self.journal, self.folder = server, journal, folder
        self.ready, self.blocked, self.epoch = False, "recovery-required", 0
        self.deleted, self.deleting = False, False
        self.job = self.timer = self.resuming = self.triggering = None
        self.storage = asyncio.Lock()
        self.pending_io = set()
        self.callbacks = set()
        self.watchers, self.partial, self.partials = set(), None, {}
        self.child_jobs, self.child_signals, self.changed = {}, {}, asyncio.Event()
        self.signal = asyncio.Event()

    @property
    def records(self):
        return self.journal.records

    @property
    def init(self):
        return self.records.get("init")

    @property
    def config(self):
        return self.current_binding()["config"]

    def current_binding_id(self, records=None):
        current = (records or self.records).get("current")
        if not current:
            return "initial"
        state = self.journal.records.indexes.view(current["head"])
        return state.get("binding", {}).get("id", "initial")

    def current_binding(self):
        return binding_snapshot(self.records, self.init, self.current_binding_id())

    def binding_for_input(self, item, records=None):
        return binding_snapshot(records or self.records, self.init,
                                item.get("bindingId", "initial") if item else None)

    def binding_compatible(self, binding, available_hash):
        definition = self.server._channels.get(self.init["channel"])
        config = binding["config"]
        if (available_hash is None or available_hash != binding["implementationHash"] or definition is None
                or definition.kind != self.init["kind"]):
            return False
        roles = ([config["configurations"]["generate"]] if self.init["kind"] == "generation"
                 else config["configurations"].values())
        if any(self.server._providers.get(role["provider"]["id"]) != role["provider"] for role in roles):
            return False
        return all(tool["name"] == "read_artifact" or
                   tool["name"] in self.server._registered_tools and
                   self.server._registered_tools[tool["name"]].spec == tool for tool in config["tools"])

    def inputs(self):
        return [v for k, v in self.records.items() if k.startswith("input:")]

    def branch_inputs(self):
        branch = self.records.get("current", {}).get("branchId")
        return [item for item in self.inputs() if branch is None or item.get("branchId") == branch]

    def active(self):
        return next((i for i in self.branch_inputs() if not i.get("terminal") and i.get("delivery") != "queued"), None)

    def input(self, request_id):
        return self.records.get("input:" + request_id)

    def current(self):
        if self.init["kind"] == "interactive":
            request_id = self.records["conversation:main"].get("turn", {}).get("requestId")
            item = self.input(request_id) if request_id else None
            return item if item and item.get("branchId") == self.records["current"]["branchId"] else None
        inputs = self.branch_inputs()
        return inputs[-1] if inputs else None

    def configuration_values(self, head=None):
        if head:
            records = self.journal.records.indexes.view(head)
        elif self.records.get("current"):
            records = self.journal.records.indexes.view(self.records["current"]["head"])
        else:
            records = self.records
        return clone(records.get("configuration", {}).get("values", {}))

    def execution_config(self, item):
        return project_execution_config(self.binding_for_input(item)["config"], self.init["kind"], item)

    def access(self, principal, action, input=None, model=None, records=None):
        config = (self.execution_config(input) if input else
                  self.execution_config({"configurationValues": self.configuration_values()})
                  if action == "execute" and self.init["kind"] == "generation" else self.config)
        sources = [k["source"] for k in config["knowledge"]]
        if records is None and self.records.get("current"):
            head = self.records["current"]["head"]
            if input and (input.get("terminal") or input.get("branchId") != self.records["current"]["branchId"]):
                head = input["historyHead"]
            records = self.journal.records.indexes.view(head)
        records = self.records if records is None else records
        candidates = records.prefix("call:") if hasattr(records, "prefix") else records.items()
        if action in ("read", "execute", "tool"):
            for key, prior_input in records.items():
                retained = (self.init["kind"] == "interactive" and prior_input.get("delivery") == "included")
                retained |= records is not self.records and self.init["kind"] in ("workflow", "loop")
                if key.startswith("input:") and retained:
                    sources.extend(source["source"] for source in selected_knowledge(
                        self.binding_for_input(prior_input)["config"], prior_input))
        if action in ("read", "execute", "tool") and input and input.get("inheritedRequestId") and input.get("inheritedHead"):
            inherited = self.journal.records.indexes.view(input["inheritedHead"])
            seed = inherited.get("input:" + input["inheritedRequestId"])
            if seed:
                sources.extend(source["source"] for source in selected_knowledge(
                    self.binding_for_input(seed)["config"], seed))
        conversation = delegates.current(self) if action in ("read", "execute", "tool") else None
        calls = [c for k, c in candidates if action in ("read", "execute", "tool") and k.startswith("call:") and c.get("evidence") and
                 (not conversation or c["conversationKey"] == conversation["key"]) and
                 (self.init["kind"] != "loop" or input and c["submissionId"] == input["submissionId"])]
        if conversation:
            known = {call["callRef"] for call in calls}
            calls.extend(self.records["call:"+ref] for ref in delegates.source_refs(self, conversation)
                         if ref not in known and self.records.get("call:"+ref, {}).get("evidence"))
        for call in calls:
            owner = next((item for item in self.inputs() if item["submissionId"] == call["submissionId"]), None)
            spec = self.tool_spec(call["name"], self.records["conversation:" + call["conversationKey"]]["configurationKey"], owner)
            sources.extend(spec["sources"])
        access = dict(principal=principal, owner=self.init["owner"], action=action, channel=self.init["channel"], sources=[] if action == "cancel" else sorted(set(sources)))
        if (model or action == "execute" and self.init["kind"] == "generation"
                or action == "read" and input is not None and self.init["kind"] == "generation"):
            access["model"] = model if model else config["configurations"]["generate"]["model"]
        return access, calls

    async def _allowed(self, principal, action, input=None, model=None, records=None):
        access, calls = self.access(principal, action, input, model, records)
        result = await self.server._allowed(access)
        if result is not True:
            return result
        if action in ("read", "execute"):
            for call in calls:
                result = await self.server._allowed({**access, "action": "read", "tool": {"name": call["name"], "arguments": await self.prepared_arguments(call)}})
                if result is not True:
                    return result
        return True

    async def _base_read(self, principal):
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed or self.journal.faulted:
            raise ServiceError("server-closed" if self.server._closed else "storage-failed", 503)
        if not _owned(principal, self.init["owner"]):
            raise ServiceError("forbidden", 403)
        allowed = await self.server._allowed(dict(principal=principal, owner=self.init["owner"],
                                                  channel=self.init["channel"], action="read", sources=[]))
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed or self.journal.faulted:
            raise ServiceError("server-closed" if self.server._closed else "storage-failed", 503)
        if allowed is not True:
            raise ServiceError("forbidden" if allowed is False else "authorization-unavailable",
                               403 if allowed is False else 503)

    async def _require_delete(self, principal):
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed:
            raise ServiceError("server-closed", 503)
        if not _owned(principal, self.init["owner"]):
            raise ServiceError("forbidden", 403)
        await self.server._require(dict(principal=principal, owner=self.init["owner"],
                                        channel=self.init["channel"], action="delete", sources=[]))
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed:
            raise ServiceError("server-closed", 503)

    async def _require(self, principal, action, input=None, records=None):
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed:
            raise ServiceError("server-closed", 503)
        if self.journal.faulted:
            raise ServiceError("storage-failed", 503)
        if not _owned(principal, self.init["owner"]):
            raise ServiceError("forbidden", 403)
        result = await self._allowed(principal, action, input, records=records)
        if result is not True:
            raise ServiceError("forbidden" if result is False else "authorization-unavailable", 403 if result is False else 503)
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        if self.server._closed or self.journal.faulted:
            raise ServiceError("server-closed" if self.server._closed else "storage-failed", 503)

    async def _require_configuration(self, principal, action, values, inherited=None):
        if "configuration" not in self.config:
            return
        sources = [item["source"] for item in self.config["knowledge"]]
        sources.extend("skill:" + skill_id for skill_id in values.get("knowledge", []))
        if inherited:
            sources.extend("skill:" + skill_id for skill_id in inherited.get("configurationValues", {}).get("knowledge", []))
        models = [selection["model"] for selection in values.get("conversations", {}).values() if "model" in selection]
        default_selector = ("generate" if self.init["kind"] == "generation" else
                            "main" if self.init["kind"] == "interactive" else None) if action == "execute" else None
        if default_selector and "model" not in values.get("conversations", {}).get(default_selector, {}):
            role = self.config["configurations"]["generate"] if default_selector == "generate" else self.config["configurations"][default_selector]
            models.append(role["model"])
        for model in models or [None]:
            result = await self.server._allowed(dict(principal=principal, owner=self.init["owner"],
                                                      channel=self.init["channel"], action=action,
                                                      sources=sorted(set(sources)), **({"model": model} if model else {})))
            if result is not True:
                raise ServiceError("forbidden" if result is False else "authorization-unavailable", 403 if result is False else 503)

    async def commit(self, changes):
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        return await self.io(self._commit(changes))

    async def io(self, awaitable):
        task = asyncio.create_task(awaitable)
        self.pending_io.add(task)
        try:
            return await _finish_io(task)
        finally:
            self.pending_io.discard(task)

    async def repair(self):
        if self.deleted or self.deleting:
            raise ServiceError("session-closed", 503)
        await self.io(self.journal.arepair_tail())

    async def _commit(self, changes):
        published = []
        changes = clone(changes)
        for entry in changes:
            if entry["id"].startswith("call:"):
                value = entry["value"]
                if "outcome" in value:
                    value.setdefault("commitSeq", self.journal.seq + 1)
            if entry["id"].startswith("message:" + self.records.get("conversation:main", {}).get("id", "-") + ":") and entry["value"].get("turnId") and self.init and self.init["kind"] == "interactive":
                entry["value"].setdefault("messageId", uid())
                entry["value"]["position"] = {"commitSeq": self.journal.seq + 1, "index": len(published)}
                published.append(self.public_message(entry["value"]))
        init = self.init or next((entry["value"] for entry in changes if entry["id"] == "init"), None)
        if init and init["kind"] in ("interactive", "workflow") and not any(entry["id"] == "current" for entry in changes):
            current = self.records.get("current")
            branch_id = current["branchId"] if current else uid()
            head = uid()
            parent = current["head"] if current else None
            seq = self.journal.seq + 1
            for entry in changes:
                if entry["id"].startswith("request:") and entry["id"] not in self.records and entry["value"]["payload"]["history"].get("compaction"):
                    entry["value"]["payload"]["history"].update(head=head, branchId=branch_id)
                if entry["id"].startswith("input:"):
                    entry["value"].setdefault("branchId", branch_id)
                    entry["value"]["historyHead"] = head
            point = None
            if not current and init["kind"] == "interactive":
                point = dict(kind="interactive-start")
            elif init["kind"] == "interactive":
                ended = next((entry["value"] for entry in changes if entry["id"].startswith("input:") and entry["value"].get("terminal") and entry["value"].get("delivery") != "discarded"), None)
                if ended:
                    point = dict(kind="interactive-turn", requestId=ended["requestId"])
            else:
                saved = next((entry for entry in changes if entry["id"].startswith("workflow:") and not entry["value"].get("active") and "candidate" not in entry["value"]), None)
                if saved:
                    submission = saved["id"][9:]
                    item = next((entry["value"] for entry in changes if entry["id"].startswith("input:") and entry["value"]["submissionId"] == submission), None)
                    item = item or next(i for i in self.inputs() if i["submissionId"] == submission)
                    point = dict(kind="workflow-start" if saved["value"]["revision"] == 0 else "workflow-checkpoint", requestId=item["requestId"], workflowKey=saved["id"])
            if point:
                point_id = uid()
                changes.append(change("point:" + point_id, dict(pointId=point_id, branchId=branch_id, head=head, commitSeq=seq, **point)))
            node = dict(parent=parent, branchId=branch_id, seq=seq, depth=self.records["node:" + parent]["depth"]+1 if parent else 1)
            branch = self.records.get("branch:" + branch_id, dict(branchId=branch_id, createdSeq=seq, baseHead=head))
            changes.extend([change("node:" + head, node), change("branch:" + branch_id, {**branch, "head": head}), change("current", dict(branchId=branch_id, head=head))])
        try:
            seq = await self.journal.acommit(changes)
        except Exception as error:
            if self.journal.faulted:
                self.ready = False
                self.epoch += 1
                self.notify(error=error)
            raise
        if any(entry["id"].startswith("rewind:") for entry in changes):
            self.epoch += 1
            self.partial = None
            self.partials.clear()
        stopped = {entry["value"].get("submissionId") for entry in changes
                   if entry["id"].startswith("input:") and (entry["value"].get("stop") or entry["value"].get("terminal"))}
        if stopped:
            for ref, preview in list(self.partials.items()):
                if preview.get("submissionId") in stopped:
                    self.partials.pop(ref, None)
            if self.partial and self.partial.get("submissionId") in stopped:
                self.partial = None
        for entry in changes:
            if entry["id"].startswith("request:") and entry["value"].get("result"):
                self.partials.pop(entry["value"].get("requestRef"), None)
                if self.partial and self.partial.get("requestRef") == entry["value"].get("requestRef"):
                    self.partial = None
        self.notify(messages=published)
        return seq

    def conversation_changes(self, c, messages=()):
        saved = clone(c)
        appended = [{**m, **({"turnId": c["turn"]["id"]} if c.get("turn") else {})} for m in messages]
        changes = []
        if appended or not c.get("historyRef"):
            ref = uid()
            message_keys = [f"message:{c['id']}:{uid()}" for _ in appended]
            changes.extend(change(key, message) for key, message in zip(message_keys, appended))
            changes.append(change("history:" + ref, dict(parent=c.get("historyRef"), conversationId=c["id"], entries=message_keys, count=c["messageCount"]+len(appended))))
            saved["historyRef"] = ref
        saved["messageCount"] += len(appended)
        return [change("conversation:" + c["key"], saved), *changes]

    @staticmethod
    def public_message(message):
        return {k: ("Tool response saved." if k == "content" and message["role"] == "tool" else clone(message[k])) for k in ("messageId", "turnId", "position", "role", "content", "senderConversationId", "blocks") if k in message}

    def input_view(self, input):
        workflow = self.records.get("workflow:" + input["submissionId"])
        request = self.records.get("request:g:" + input["submissionId"])
        working = bool(workflow or request or input.get("delivery") == "included")
        status = input.get("terminal", {}).get("status", "working" if input.get("stop") else "blocked" if not self.ready else "working" if working else "accepted")
        phase = status if input.get("terminal") else "stopping" if input.get("stop") else self.blocked if not self.ready else "queued" if input.get("delivery") == "queued" else "conversation" if input.get("delivery") == "included" else "workflow" if workflow else "validating" if request and request.get("result") else "generating" if request and self.attempts(request["requestRef"]) else "accepted"
        view = dict(sessionId=self.init["sessionId"], requestId=input["requestId"], commitSeq=self.journal.seq,
                    contentVersion=self.binding_for_input(input)["config"]["version"], status=status, cancelRequested=input.get("stop", {}).get("status") == "cancelled",
                    progress={"phase": phase})
        if workflow:
            view["progress"]["details"] = clone(workflow["progress"])
        for key in ("branchId", "historyHead", "delivery", "turnId", "source", "scheduledAt"):
            if key in input:
                view[key] = input[key]
        if "historyHead" in view and not input.get("terminal") and input.get("branchId") == self.records["current"]["branchId"]:
            view["historyHead"] = self.records["current"]["head"]
        if "delivery" in input or "source" in input:
            view["deadlineAt"] = input["deadlineAt"]
        if input.get("terminal", {}).get("status") == "completed":
            view["output"] = clone(input["terminal"]["output"])
        elif input.get("terminal"):
            view["error"] = {"code": input["terminal"]["code"], "message": input["terminal"]["code"]}
            if "details" in input["terminal"]:
                view["error"]["details"] = clone(input["terminal"]["details"])
        return view

    def notify(self, *, error=None, messages=(), delta=None):
        self.changed.set()
        self.changed = asyncio.Event()
        for listener in tuple(self.watchers):
            listener(error, messages, delta)

    def live(self, epoch, request_id):
        scope = delegates.context(self)
        if scope:
            c = self.records.get("conversation:" + scope[0])
            if not c or c.get("turn", {}).get("id") != scope[1] or c["turn"].get("terminal") or c["turn"].get("stop"):
                return False
        item = self.input(request_id)
        return self.ready and not self.server._closed and self.epoch == epoch and not self.journal.faulted and item and (not self.records.get("current") or item.get("branchId") == self.records["current"]["branchId"]) and not item.get("stop") and not item.get("terminal")

    async def active_commit(self, epoch, request_id, changes, check=None):
        async with self.storage:
            return await self._active_commit(epoch, request_id, changes, check)

    def _shared_limit(self, item, name):
        declared = self.config.get("configuration", {}).get("limits", {})
        if name not in declared:
            return None
        return item.get("configurationValues", {}).get("limits", {}).get(name, self.config["limits"][name])

    def _shared_used(self, item, name, proposed=()):
        submission_id = item["submissionId"]
        if name == "maxModelCalls":
            used = sum(1 for key, value in self.records.items()
                       if key.startswith("request:") and value.get("owner", {}).get("submissionId") == submission_id
                       and not value.get("replaces"))
            added = sum(1 for entry in proposed if entry["id"].startswith("request:")
                        and entry["id"] not in self.records
                        and entry["value"].get("owner", {}).get("submissionId") == submission_id
                        and not entry["value"].get("replaces"))
        else:
            used = sum(1 for key, value in self.records.items()
                       if key.startswith("call:") and value.get("submissionId") == submission_id)
            added = sum(1 for entry in proposed if entry["id"].startswith("call:")
                        and entry["id"] not in self.records
                        and entry["value"].get("submissionId") == submission_id)
        return used + added

    def _halt_after_stop(self):
        self.epoch += 1
        self.signal.set()
        for signal in self.child_signals.values():
            signal.set()
        for task in self.child_jobs.values():
            if task is not asyncio.current_task():
                task.cancel()
        if self.job and self.job is not asyncio.current_task():
            self.job.cancel()
        current = self.current()
        submission_id = current.get("submissionId") if current else None
        if submission_id is None:
            self.partial = None
        for ref, preview in list(self.partials.items()):
            if submission_id is None or preview.get("submissionId") == submission_id:
                self.partials.pop(ref, None)
                if self.partial and self.partial.get("requestRef") == ref:
                    self.partial = None
        self.notify()

    def _root_stop_changes(self, request_id, status, code, details=None):
        item = self.input(request_id)
        if not item or item.get("terminal") or item.get("stop"):
            return []
        deadline_won = now() >= item["deadlineAt"]
        stop = {"status": "cancelled", "code": "deadline"} if deadline_won else {"status": status, "code": code}
        if details is not None and not deadline_won:
            stop["details"] = clone(details)
        changes = [change("input:" + request_id, {**item, "stop": stop})]
        if self.init["kind"] == "interactive":
            changes += [change("input:" + queued["requestId"], {**queued, "delivery": "discarded",
                        "terminal": {"status": "discarded", "code": stop["code"]}, "terminalAt": now()})
                        for queued in self.branch_inputs() if queued.get("delivery") == "queued"]
        if self.init["kind"] == "loop" and code == "authorization-revoked":
            changes.append(change("loop", {**self.records["loop"], "blocked": code}))
        return changes

    async def _active_commit(self, epoch, request_id, changes, check=None):
        if check is not None:
            check()
        if not self.live(epoch, request_id):
            return False
        item = self.input(request_id)
        scope = delegates.current(self)
        deadline = min(item["deadlineAt"], scope["turn"]["deadlineAt"]) if scope else item["deadlineAt"]
        if deadline <= now():
            await self._save_stop(request_id, "cancelled", "deadline")
            return False
        proposed = changes()
        model_limit = self._shared_limit(item, "maxModelCalls")
        if model_limit is not None and self._shared_used(item, "maxModelCalls", proposed) > model_limit:
            stop_changes = self._root_stop_changes(request_id, "failed", "model-call-limit")
            if stop_changes:
                await self.commit(stop_changes)
                self._halt_after_stop()
            return False
        tool_limit = self._shared_limit(item, "maxToolCalls")
        if tool_limit is not None and self._shared_used(item, "maxToolCalls", proposed) > tool_limit:
            stop_changes = self._root_stop_changes(request_id, "failed", "tool-call-limit")
            if stop_changes:
                await self.commit([*proposed, *stop_changes])
                self._halt_after_stop()
            return False
        await self.commit(proposed)
        return True

    async def execution_allowed(self, epoch, request_id, model=None, deadline_at=None):
        if not self.live(epoch, request_id):
            return False
        deadline = self.input(request_id)["deadlineAt"]
        scope = delegates.current(self)
        if scope:
            deadline = min(deadline, scope["turn"]["deadlineAt"])
        if deadline_at is not None:
            deadline = min(deadline, deadline_at)
        if deadline <= now():
            await self.save_stop(request_id, "cancelled", "deadline", epoch)
            return False
        if scope:
            try:
                await delegates.check_inbox_sources(self, scope)
            except ServiceError as error:
                if error.code == "authorization-unavailable":
                    await self.block(error.code, epoch, request_id)
                else:
                    await self.save_stop(request_id, "failed", "authorization-revoked", epoch)
                return False
        allowed = await self._allowed(self.init["owner"], "execute", self.input(request_id), model)
        if not self.live(epoch, request_id):
            return False
        if deadline <= now():
            await self.save_stop(request_id, "cancelled", "deadline", epoch)
            return False
        if allowed is False:
            await self.save_stop(request_id, "failed", "authorization-revoked", epoch)
        elif allowed is not True:
            await self.block("authorization-unavailable", epoch, request_id)
        return allowed is True

    async def bounded(self, awaitable, milliseconds):
        task = asyncio.ensure_future(awaitable)
        self.callbacks.add(task)
        task.add_done_callback(self.callbacks.discard)
        return await bounded(task, milliseconds)

    # One-line delegations; bodies live in core/session and core/execution.

    # session/_lifecycle.py

    async def block(self, code, epoch=None, request_id=None):
        return await _lifecycle.block(self, code, epoch, request_id)

    async def resume(self):
        return await _lifecycle.resume(self)

    async def _resume(self):
        return await _lifecycle._resume(self)

    async def save_stop(self, request_id, status, code, epoch=None, details=None):
        return await _lifecycle.save_stop(self, request_id, status, code, epoch, details)

    async def _save_stop(self, request_id, status, code, details=None):
        return await _lifecycle._save_stop(self, request_id, status, code, details)

    async def finish_stops(self):
        return await _lifecycle.finish_stops(self)

    async def _finish_stops(self):
        return await _lifecycle._finish_stops(self)

    async def expire(self):
        return await _lifecycle.expire(self)

    def invalidate(self, *, deleted=False):
        return _lifecycle.invalidate(self, deleted=deleted)

    async def close(self):
        return await _lifecycle.close(self)

    # execution/_loop.py

    def finish_round(self, changes):
        return _loop.finish_round(self, changes)

    def loop_time(self, loop, future):
        return _loop.loop_time(self, loop, future)

    def arm_timer(self):
        return _loop.arm_timer(self)

    def timer_fired(self):
        return _loop.timer_fired(self)

    async def admit_loop(self, content, parsed, workflow, request_id=None):
        return await _loop.admit_loop(self, content, parsed, workflow, request_id)

    async def _admit_loop(self, content, parsed, workflow, request_id=None, *, configuration_values=None):
        return await _loop._admit_loop(self, content, parsed, workflow, request_id, configuration_values=configuration_values)

    # execution/_driver.py

    def schedule(self):
        return _driver.schedule(self)

    async def drive(self):
        return await _driver.drive(self)

    def include(self, item):
        return _driver.include(self, item)

    # execution/_generation.py

    async def generation(self, request_id, epoch):
        return await _generation.generation(self, request_id, epoch)

    async def complete(self, text, request_id, epoch):
        return await _generation.complete(self, text, request_id, epoch)

    # execution/_conversation.py

    def model_history(self, c, *, prefix=None):
        return _conversation.model_history(self, c, prefix=prefix)

    async def investigate(self, conversation_key, request_id, epoch):
        return await _conversation.investigate(self, conversation_key, request_id, epoch)

    async def _investigate(self, conversation_key, request_id, epoch):
        return await _conversation._investigate(self, conversation_key, request_id, epoch)

    # execution/_model.py

    def prepare_request(self, role, messages, owner, tools=(), configuration=None):
        return _model.prepare_request(self, role, messages, owner, tools, configuration)

    def attempts(self, ref):
        return _model.attempts(self, ref)

    def _request_origin(self, request):
        return _model._request_origin(self, request)

    def _preview_delta(self, request, request_id, number, event):
        return _model._preview_delta(self, request, request_id, number, event)

    def partial_views(self, submission_id=None, conversation_id=None):
        return _model.partial_views(self, submission_id, conversation_id)

    async def sample(self, key, role, request_id, epoch):
        return await _model.sample(self, key, role, request_id, epoch)

    async def compact(self, key, role, request_id, epoch):
        return await _model.compact(self, key, role, request_id, epoch)

    # execution/_tools.py

    def tool_spec(self, name, configuration_key=None, item=None):
        return _tools.tool_spec(self, name, configuration_key, item)

    async def effective_tools(self, configuration_value, init=None, generation=0, item=None, configuration_key=None, config=None):
        return await _tools.effective_tools(self, configuration_value, init, generation, item, configuration_key, config)

    def turn_tools(self, conversation, item):
        return _tools.turn_tools(self, conversation, item)

    async def tool_allowed(self, call, request_id, epoch):
        return await _tools.tool_allowed(self, call, request_id, epoch)

    async def tool_message(self, ref, message, outcome, request_id, epoch, reason=None, status=None, details=None):
        return await _tools.tool_message(self, ref, message, outcome, request_id, epoch, reason, status, details)

    async def execute_tool(self, ref, request_id, epoch):
        return await _tools.execute_tool(self, ref, request_id, epoch)

    async def prepared_arguments(self, call):
        return await _tools.prepared_arguments(self, call)

    def write_artifact(self, artifact_ref, data):
        return _tools.write_artifact(self, artifact_ref, data)

    def read_artifact(self, artifact):
        return _tools.read_artifact(self, artifact)

    async def artifact_slice(self, conversation_key, args, request_id, epoch):
        return await _tools.artifact_slice(self, conversation_key, args, request_id, epoch)

    # execution/_workflow.py

    async def workflow(self, request_id, epoch):
        return await _workflow.workflow(self, request_id, epoch)

    def fact_value_projection(self, call, field):
        return _workflow.fact_value_projection(self, call, field)



# Resolved after the class: these modules import the shared primitives defined above.
from .session import _lifecycle
from .execution import (_conversation, _driver, _generation, _loop, _model,
                        _tools, _workflow)
