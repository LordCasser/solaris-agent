"""UTC time leaves: persisted timestamps, absolute deadlines, armed wake-ups."""

import asyncio
from datetime import datetime, timedelta, timezone

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class SystemClock:
    """The real clock: wall time plus in-process asyncio wake-ups."""

    def now(self) -> datetime:
        """Return the current instant in UTC."""
        return datetime.now(timezone.utc)

    def call_later(self, seconds: float, callback):
        """Arm one wake-up after that many seconds; the handle can cancel it."""
        return asyncio.get_running_loop().call_later(max(0.0, seconds), callback)


_clock = SystemClock()


def use_clock(value) -> None:
    """Install the clock behind timestamps, deadlines, and armed wake-ups."""
    global _clock
    _clock = value


def clock():
    """The installed clock."""
    return _clock


def now() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return _clock.now().isoformat()


def parse(instant: str) -> datetime:
    """Read one persisted ISO-8601 instant back as a datetime."""
    return datetime.fromisoformat(instant)


def epoch_ms(instant: str) -> int:
    """Return the epoch milliseconds of one persisted ISO-8601 instant."""
    delta = parse(instant) - _EPOCH
    return delta.days * 86400000 + delta.seconds * 1000 + delta.microseconds // 1000


def iso_at(milliseconds: int) -> str:
    """Return the persisted ISO-8601 instant of one epoch-millisecond value."""
    return (_EPOCH + timedelta(milliseconds=milliseconds)).isoformat()


def deadline_after(milliseconds: int) -> str:
    """Return the ISO-8601 UTC instant that many milliseconds from now."""
    return (_clock.now() + timedelta(milliseconds=milliseconds)).isoformat()


def seconds_until(instant: str) -> float:
    """Return the seconds left until one ISO-8601 instant; a passed one is negative."""
    return (parse(instant) - _clock.now()).total_seconds()


def expired(instant: str | None) -> bool:
    """Report whether an optional persisted deadline has already been reached."""
    if instant is None:
        return False
    return seconds_until(instant) <= 0


def call_later(seconds: float, callback):
    """Arm one wake-up on the installed clock."""
    return _clock.call_later(seconds, callback)
