"""Execution driver: scheduling, the drive loop and queued-input inclusion."""
import asyncio

from ...config import clone
from ...errors import ServiceError
from .._state import change, uid


def schedule(stored):
    if not stored.ready or stored.server._closed or stored.job and not stored.job.done():
        return
    if not any(not i.get("terminal") for i in stored.inputs()):
        stored.arm_timer()
        return
    stored.job = asyncio.create_task(stored.drive())


async def drive(stored):
    try:
        while stored.ready and not stored.server._closed:
            await stored.expire()
            await stored.finish_stops()
            async with stored.storage:
                if not stored.ready or stored.server._closed:
                    return
                item = stored.active()
                if item is None:
                    item = next((i for i in stored.branch_inputs() if i.get("delivery") == "queued"), None)
                    if item:
                        await stored.commit(stored.include(item))
                        item = stored.input(item["requestId"])
            if item is None or item.get("terminal"):
                return
            epoch, request_id = stored.epoch, item["requestId"]
            stored.signal = asyncio.Event()
            try:
                if stored.init["kind"] == "generation":
                    await stored.generation(request_id, epoch)
                elif stored.init["kind"] == "interactive":
                    await stored.investigate("main", request_id, epoch)
                else:
                    await stored.workflow(request_id, epoch)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if stored.live(epoch, request_id):
                    await stored.save_stop(request_id, "failed",
                                         error.code if isinstance(error, ServiceError) else "execution-error",
                                         epoch, error.details if isinstance(error, ServiceError) else None)
            await stored.finish_stops()
            if stored.active() and not stored.active().get("terminal"):
                return
    except Exception as error:
        stored.ready = False
        stored.blocked = "storage-failed" if stored.journal.faulted else error.code if isinstance(error, ServiceError) else "execution-error"
        stored.notify(error=error)
        if stored.server._log:
            try:
                stored.server._log(dict(code=error.code if isinstance(error, ServiceError) else "execution-error",
                                     channel=stored.init["channel"], sessionId=stored.init["sessionId"]))
            except Exception:
                pass
    finally:
        stored.job = None
        stored.arm_timer()
        stored.schedule()


def include(stored, item):
    c = clone(stored.records["conversation:main"])
    old = stored.input(c.get("turn", {}).get("requestId")) if c.get("turn") else None
    if old and old.get("terminal", {}).get("status") in ("failed", "cancelled"):
        c["notes"] = c.get("notes", []) + [dict(before=c["messageCount"], content=f"The preceding turn ended ({old['terminal']['status']}: {old['terminal']['code']}). Its unfinished goal is not a pending instruction. Continue only from the next user input; retained evidence does not grant authorization.")]
    turn_id = uid()
    item = {**item, "delivery": "included", "turnId": turn_id}
    execution = stored.execution_config(item)
    role = execution["configurations"]["main"]
    c.update(ownerSubmissionId=item["submissionId"], material=item["content"],
             turn={"id": turn_id, "requestId": item["requestId"], "deadlineAt": item["deadlineAt"],
                   "modelCalls": 0, "toolCalls": 0})
    return [change("input:" + item["requestId"], item), *stored.conversation_changes(c, [{"role": "user", "content": item["content"]}])]
