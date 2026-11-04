"""_Stored lifecycle behavior: resume, close, stops, expiry, blocking and the session facade for them."""
import asyncio

from ...config import clone
from ...errors import ServiceError
from .._state import change, now
from ..execution import _delegation as delegates


async def block(stored, code, epoch=None, request_id=None):
    async with stored.storage:
        if stored.server._closed or stored.blocked == "session-closed" or stored.journal.faulted or epoch is not None and (epoch != stored.epoch or request_id is not None and not stored.live(epoch, request_id)):
            return
        stored.ready, stored.blocked = False, code
        stored.epoch += 1
        stored.signal.set()
        for signal in stored.child_signals.values():
            signal.set()
        for task in stored.child_jobs.values():
            if task is not asyncio.current_task():
                task.cancel()
        stored.partial = None
        stored.partials.clear()
        if stored.init["kind"] == "loop" and "stoppedAt" not in stored.records["loop"]:
            await stored.commit([change("loop", {**stored.records["loop"], "blocked": code})])
        stored.notify()


async def resume(stored):
    if stored.server._closed:
        raise ServiceError("server-closed", 503)
    if stored.resuming:
        return await asyncio.shield(stored.resuming)
    pending = asyncio.create_task(stored._resume())
    stored.resuming = pending
    def finished(task):
        if stored.resuming is task:
            stored.resuming = None
        if not task.cancelled():
            task.exception()
    pending.add_done_callback(finished)
    await asyncio.shield(pending)


async def _resume(stored):
    if stored.deleted or stored.deleting:
        raise ServiceError("session-closed", 503)
    epoch = stored.epoch
    if stored.init["kind"] == "loop" and stored.ready and not stored.records["loop"].get("blocked"):
        return
    if stored.ready and stored.job and not stored.job.done():
        return
    async with stored.storage:
        if epoch != stored.epoch or stored.server._closed:
            return
        if stored.blocked == "session-closed":
            stored.blocked = "recovery-required"
        await stored.repair()
        if epoch != stored.epoch or stored.server._closed:
            return
    await stored.expire()
    await stored.finish_stops()
    if stored.resuming is not asyncio.current_task() or stored.server._closed:
        return
    epoch = stored.epoch
    current = stored.current()
    if stored.init["kind"] in ("generation", "workflow") and current and current.get("terminal"):
        return
    if stored.init["kind"] == "loop" and "stoppedAt" in stored.records["loop"]:
        return
    stored.arm_timer()
    definition = stored.server._channels.get(stored.init["channel"])
    if stored.init["kind"] == "generation":
        roles = [stored.config["configurations"]["generate"]]
        pending_inputs = [item for item in stored.branch_inputs() if not item.get("terminal")]
    else:
        roles = list(stored.config["configurations"].values())
        pending_inputs = [item for item in stored.branch_inputs()
                          if not item.get("terminal") and item.get("delivery") != "discarded"]
    for item in pending_inputs:
        execution = stored.execution_config(item)
        roles.extend([execution["configurations"]["generate"]] if stored.init["kind"] == "generation" else execution["configurations"].values())
    if (definition is None or definition.kind != stored.init["kind"] or stored.current_binding()["implementationHash"] != stored.server._implementation_hashes.get(stored.init["channel"])
            or any(stored.server._providers.get(r["provider"]["id"]) != r["provider"] for r in roles)
            or any(t["name"] != "read_artifact" and (t["name"] not in stored.server._registered_tools or stored.server._registered_tools[t["name"]].spec != t) for t in stored.config["tools"])):
        await stored.block("implementation-unavailable", epoch)
        return
    allowed = await stored._allowed(stored.init["owner"], "execute", stored.active())
    if epoch != stored.epoch or stored.server._closed:
        return
    await stored.expire()
    await stored.finish_stops()
    if stored.resuming is not asyncio.current_task() or stored.server._closed:
        return
    epoch = stored.epoch
    if allowed is not True:
        await stored.block("authorization-unavailable", epoch)
        return
    async with stored.storage:
        if epoch != stored.epoch or stored.server._closed or stored.journal.faulted:
            return
        if stored.init["kind"] == "loop":
            loop = clone(stored.records["loop"])
            loop.pop("blocked", None)
            if loop.get("first") and not stored.active():
                loop["nextAt"] = stored.loop_time(loop, future=True)
            await stored.commit([change("loop", loop)])
        if epoch != stored.epoch or stored.resuming is not asyncio.current_task() or stored.server._closed:
            return
        stored.ready, stored.blocked = True, ""
        stored.notify()
        stored.schedule()
        stored.arm_timer()


async def save_stop(stored, request_id, status, code, epoch=None, details=None):
    async with stored.storage:
        if not stored.server._closed and stored.blocked != "session-closed" and (epoch is None or epoch == stored.epoch):
            await stored._save_stop(request_id, status, code, details)


async def _save_stop(stored, request_id, status, code, details=None):
    c = delegates.current(stored)
    if c and c.get("parent"):
        await delegates.stop(stored, c["key"], status, code, details=details, locked=True)
        return
    changes = stored._root_stop_changes(request_id, status, code, details)
    if not changes:
        return
    await stored.commit(changes)
    stored._halt_after_stop()


async def finish_stops(stored):
    async with stored.storage:
        if stored.server._closed or stored.blocked == "session-closed":
            return
        await stored._finish_stops()


async def _finish_stops(stored):
    epoch = stored.epoch
    for item in stored.branch_inputs():
        if epoch != stored.epoch or stored.server._closed:
            return
        if not item.get("stop") or item.get("terminal"):
            continue
        changes = []
        for key, c in list(stored.records.items()):
            if not key.startswith("conversation:") or c.get("ownerSubmissionId") != item["submissionId"] or c.get("turn", {}).get("terminal"):
                continue
            messages = []
            for call_key, call in list(stored.records.items()):
                if call_key.startswith("call:") and call["turnId"] == c["turn"]["id"] and not call.get("outcome"):
                    message = f"Stopped ({item['stop']['code']}); " + ("evidence retained, result not adopted." if call.get("evidence") else "external outcome unknown." if call["attempts"] else "not executed.")
                    changes.append(change(call_key, {**call, "message": message, "outcome": item["stop"]["status"], "factStatus": "cancelled" if item["stop"]["status"] == "cancelled" else "failed" if call.get("evidence") else "unknown" if call["attempts"] else "not-executed", "reason": item["stop"]["code"], "terminalAt": now()}))
                    messages.append({"role": "tool", "content": message, "callId": call["providerCallId"]})
            updated = clone(c)
            updated["turn"].pop("request", None)
            updated["turn"].pop("batch", None)
            updated["turn"].update(terminal=item["stop"], terminalAt=now())
            changes.extend(stored.conversation_changes(updated, messages))
            changes.extend(change("inbox:"+message["messageId"], {**message, "delivery": "discarded"}) for message in delegates.pending(stored, c))
        changes.append(change("input:" + item["requestId"], {**item, "terminal": item["stop"], "terminalAt": now()}))
        stored.finish_round(changes)
        await stored.commit(changes)


async def expire(stored):
    epoch = stored.epoch
    for item in stored.branch_inputs():
        if not item.get("terminal") and now() >= item["deadlineAt"]:
            if item.get("delivery") == "queued":
                async with stored.storage:
                    if epoch != stored.epoch or stored.server._closed or stored.blocked == "session-closed":
                        return
                    item = stored.input(item["requestId"])
                    if item.get("delivery") == "queued" and not item.get("terminal"):
                        await stored.commit([change("input:" + item["requestId"], {**item, "delivery": "discarded", "terminal": {"status": "discarded", "code": "deadline"}, "terminalAt": now()})])
            else:
                await stored.save_stop(item["requestId"], "cancelled", "deadline", epoch)
                epoch = stored.epoch


def invalidate(stored, *, deleted=False):
    stored.deleted = stored.deleted or deleted
    if deleted:
        stored.deleting = False
    stored.ready, stored.blocked = False, "session-closed"
    stored.epoch += 1
    stored.signal.set()
    for signal in stored.child_signals.values():
        signal.set()
    stored.partial = None
    stored.partials.clear()
    stored.resuming = None
    if stored.timer:
        stored.timer.cancel()
        stored.timer = None
    stored.notify(error=ServiceError("session-closed", 503))


async def close(stored):
    stored.invalidate()
    tasks = [task for task in (stored.job, stored.triggering, *stored.child_jobs.values()) if task and task is not asyncio.current_task()]
    for task in tasks:
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    while stored.pending_io:
        await asyncio.gather(*(asyncio.shield(task) for task in tuple(stored.pending_io)), return_exceptions=True)
    async with stored.storage:
        pass
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
            raise result


# Session facade; the class in __init__.py only delegates.

async def session_resume(session):
    await session._stored.resume()


async def session_close(session):
    await session._stored.close()
