"""Loop-kind execution: timing, tick admission and round finishing."""
import asyncio

from ...config import clone
from ...errors import ServiceError
from .._state import change, now, uid


def finish_round(stored, changes):
    if stored.init["kind"] == "loop":
        loop = clone(stored.records["loop"])
        loop.pop("active", None)
        if loop.get("first"):
            loop["nextAt"] = stored.loop_time(loop, future=True)
        changes.append(change("loop", loop))


def loop_time(stored, loop, future):
    interval = stored.config["intervalMs"]
    tick = max(0, (now() - loop["anchorAt"])//interval + int(future))
    at = max(loop["nextAt"], loop["anchorAt"] + tick*interval)
    if at + interval > 2**53 - 1:
        raise ServiceError("loop-time-overflow")
    return at


def arm_timer(stored):
    if stored.timer:
        stored.timer.cancel()
        stored.timer = None
    if stored.server._closed or stored.blocked == "session-closed" or stored.journal.faulted:
        return
    times = [i["deadlineAt"] for i in stored.branch_inputs() if not i.get("terminal")]
    loop = stored.records.get("loop")
    if loop and stored.ready and not loop.get("blocked") and "stoppedAt" not in loop and loop.get("first") and not stored.active() and not stored.triggering:
        times.append(loop["nextAt"])
    if times:
        stored.timer = asyncio.get_running_loop().call_later(max(0, min(times)-now())/1000, stored.timer_fired)


def timer_fired(stored):
    stored.timer = None
    if stored.triggering and not stored.triggering.done():
        return
    async def run():
        epoch = stored.epoch
        try:
            await stored.expire()
            await stored.finish_stops()
            loop = stored.records.get("loop")
            epoch = stored.epoch
            if loop and stored.ready and not loop.get("blocked") and "stoppedAt" not in loop and not stored.active() and loop.get("nextAt", now()+1) <= now():
                allowed = await stored._allowed(stored.init["owner"], "execute")
                if epoch != stored.epoch or not stored.ready or stored.server._closed:
                    return
                if allowed is not True:
                    await stored.block("authorization-revoked" if allowed is False else "authorization-unavailable", epoch)
                    return
                definition = stored.server._channels[stored.init["channel"]]
                original = stored.input(loop["first"])
                checkpoint = clone(definition.initial(clone(original["parsed"])))
                workflow = dict(checkpoint=checkpoint, progress=clone(definition.progress(clone(checkpoint))) if definition.progress else None, revision=0)
                await stored.admit_loop(original["content"], original["parsed"], workflow)
            stored.schedule()
        except Exception as error:
            if not stored.server._closed and not stored.journal.faulted:
                await stored.block(error.code if isinstance(error, ServiceError) else "loop-initialization-failed", epoch)
        finally:
            if stored.triggering is asyncio.current_task():
                stored.triggering = None
                stored.arm_timer()
    stored.triggering = asyncio.create_task(run())


async def admit_loop(stored, content, parsed, workflow, request_id=None):
    while True:
        configuration_values = stored.configuration_values()
        await stored._require_configuration(stored.init["owner"], "execute", configuration_values)
        async with stored.storage:
            if configuration_values != stored.configuration_values():
                continue
            return await stored._admit_loop(content, parsed, workflow, request_id,
                                          configuration_values=configuration_values)


async def _admit_loop(stored, content, parsed, workflow, request_id=None, *, configuration_values=None):
    loop = clone(stored.records["loop"])
    if "stoppedAt" in loop:
        raise ServiceError("loop-stopped", 409)
    if loop.get("active") or loop.get("first") and request_id:
        raise ServiceError("input-limit", 409)
    if not stored.ready or stored.server._closed or loop.get("blocked"):
        raise ServiceError("session-blocked", 503)
    if request_id is None and loop["nextAt"] > now():
        return None, stored.journal.seq
    at = now() if request_id else stored.loop_time(loop, future=False)
    if at + stored.config["intervalMs"] > 2**53 - 1:
        raise ServiceError("loop-time-overflow")
    request_id = request_id or f"loop-{at}"
    configuration_values = stored.configuration_values() if configuration_values is None else configuration_values
    if configuration_values != stored.configuration_values():
        raise ServiceError("configuration-changed", 409)
    timeout = configuration_values.get("limits", {}).get("timeoutMs", stored.config["limits"]["timeoutMs"])
    item = dict(submissionId=uid(), requestId=request_id, content=clone(content), parsed=clone(parsed),
                acceptedAt=now(), deadlineAt=now()+timeout, source="external" if not loop.get("first") else "schedule", scheduledAt=at,
                configurationValues=configuration_values, bindingId=stored.current_binding_id())
    loop.update(first=loop.get("first", request_id), anchorAt=loop.get("anchorAt", at), nextAt=at+stored.config["intervalMs"], active=request_id)
    seq = await stored.commit([change("loop", loop), change("input:" + request_id, item), change("workflow:" + item["submissionId"], workflow)])
    return item, seq
