"""Loop schedule record: journal key, shape, and fixed-point arithmetic.

The loop record is the durable schedule of one session: the admission anchor,
the interval, the request id of the round that still holds the schedule, and
the next fixed point. Every round's terminal re-appends it under the same
journal id together with the input terminal, so a replay can never show a
finished round with a stale schedule.
"""

from ..errors import ServiceError
from ..util.time import epoch_ms, iso_at

LOOP_KEY = "loop"
REQUEST_PREFIX = "loop-"


def _corrupt() -> ServiceError:
    return ServiceError("corrupt-session", 503)


def point(anchor_at: str, interval_ms: int, index: int) -> str:
    """One fixed point: the anchor plus that many whole intervals."""
    return iso_at(epoch_ms(anchor_at) + index * interval_ms)


def _index(anchor_at: str, interval_ms: int, instant: str) -> int:
    """How many whole intervals fit between the anchor and one instant."""
    delta = epoch_ms(instant) - epoch_ms(anchor_at)
    return max(0, delta // interval_ms)


def passed_point(anchor_at: str, interval_ms: int, instant: str) -> str:
    """The most recent point at or before one instant (a late wake)."""
    return point(anchor_at, interval_ms, _index(anchor_at, interval_ms, instant))


def next_after(anchor_at: str, interval_ms: int, instant: str) -> str:
    """The first point strictly after one instant; skipped points never return."""
    return point(anchor_at, interval_ms, _index(anchor_at, interval_ms, instant) + 1)


def later(stored: str, candidate: str) -> str:
    """Keep nextAt moving forward: the later of the stored and computed point."""
    return candidate if epoch_ms(candidate) >= epoch_ms(stored) else stored


def request_id(instant: str) -> str:
    """The stable request id of one fixed point, so a point is admitted once."""
    return REQUEST_PREFIX + str(epoch_ms(instant))


def first_record(anchor_at: str, interval_ms: int, request_id: str) -> dict:
    """The schedule of the first external round, which is admitted and running."""
    return {"anchorAt": anchor_at, "intervalMs": interval_ms,
            "nextAt": point(anchor_at, interval_ms, 1), "active": request_id,
            "rounds": 1, "first": request_id}


def admitted(record: dict, request_id: str, instant: str) -> dict:
    """Register the round admitted for one point; nextAt may only move forward."""
    following = next_after(record["anchorAt"], record["intervalMs"], instant)
    return {**record, "active": request_id, "rounds": record["rounds"] + 1,
            "nextAt": later(record["nextAt"], following)}


def settled(record: dict, instant: str) -> dict:
    """Clear the active round and move nextAt past the instant it finished.

    A block recorded because this round could not finish does not outlive the
    round. A schedule-level block has no active round, so this revision is
    not what clears it.
    """
    cleared = {key: value for key, value in record.items() if key != "blocked"}
    cleared["active"] = None
    if record.get("stoppedAt") is not None:
        return cleared
    following = next_after(record["anchorAt"], record["intervalMs"], instant)
    return {**cleared, "nextAt": later(record["nextAt"], following)}


def stopped(record: dict, instant: str) -> dict:
    """End the schedule: the running round is over and no future point fires."""
    return {**settled(record, instant), "stoppedAt": instant}


def stopped_unadmitted(instant: str) -> dict:
    """A session stop saved before any round: no anchor and no input."""
    return {"stoppedAt": instant, "rounds": 0}


def blocked(record: dict, code: str) -> dict:
    """Keep the schedule blocked until a host decision: no timer, no retry."""
    return {**record, "blocked": code}


def checked_loop(value) -> dict:
    """Validate one replayed loop record; deviations are corruption.

    A stop saved before the first admission is only `{stoppedAt, rounds:0}`.
    Any anchor or input identity on that record is corruption, and `rounds`
    of an admitted schedule stays at least 1.
    """
    if not isinstance(value, dict):
        raise _corrupt()
    if value.get("rounds") == 0:
        return _checked_unadmitted(value)
    for field in ("anchorAt", "nextAt", "first"):
        if not isinstance(value.get(field), str):
            raise _corrupt()
    for field in ("intervalMs", "rounds"):
        if type(value.get(field)) is not int or value[field] < 1:
            raise _corrupt()
    if value.get("active") is not None and not isinstance(value.get("active"), str):
        raise _corrupt()
    for field in ("stoppedAt", "blocked"):
        if value.get(field) is not None and not isinstance(value.get(field), str):
            raise _corrupt()
    return value


def _checked_unadmitted(value) -> dict:
    """Accept only the pre-admission stop; an anchor here would be a round."""
    if set(value) != {"stoppedAt", "rounds"}:
        raise _corrupt()
    if type(value["rounds"]) is not int:
        raise _corrupt()
    if not isinstance(value["stoppedAt"], str) or value["stoppedAt"] == "":
        raise _corrupt()
    return value
