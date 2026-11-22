"""Session-owned, bounded observation of committed activity, tool metadata and
one original input's committed InputView with its main-turn messages.

Notifications retain commit identities and the ordinary runtime published with
that commit only. Journal owns all fact versions; a consumer restores one
notification at a time, delivers its activity then lazy tools, or re-prepares
its original input and delivers that batch's messages lazily, and checks
current permission for every item.
"""

import asyncio
from collections import deque
from dataclasses import dataclass

from ..core.conversation import RECORD_KEY
from ..core.surface import session_activity, snapshot
from ..core.surface.tool_events import _ToolEventCursor
from ..core.surface.views import message_page
from ..errors import ServiceError
from ..util.json_copy import clone
from . import activity, admission, history, inputs, request_material
from .fact_read import MaterialRead
from .usage import (_authorize_metadata_read, _belongs, _metadata_open,
                    _metadata_owner)

_MAX_NOTICES = 32
# Temporary body copies retained by one prepared delivery, in UTF-8 bytes.
_MAX_BODY_BYTES = 1024 * 1024
_TERMINAL = ("completed", "failed", "cancelled", "discarded")


@dataclass(frozen=True)
class _Notice:
    seq: int
    changed_ids: tuple[str, ...]
    runtime: dict


@dataclass(frozen=True)
class _Delta:
    """One local preview wakeup: no journal append and no second bus.

    The identity fields are captured once at enqueue from the committed
    records, so every delivery of this chunk carries the same block identity;
    ``main_answer`` names the main-conversation answers that interactive
    input observers may receive. Child, summary and ask previews never reach
    an input watcher.
    """

    commit_seq: int
    session_id: str
    conversation_id: str | None
    turn_id: str | None
    main_answer: bool
    delta: dict


class _Watch:
    """One observer's registration, bounded queue and single advancer.

    Subclasses own delivery; this class owns the budget, the ready signal, the
    end state and registry membership, so every observation ends the same way.
    The 32-notice budget counts journal notices and preview wakeups alike,
    and the body budget counts the draft text those queued items retain plus
    the current delivery's prepared material copies. ``_last_delivered_seq``
    advances only after the advancer returns an item. ``slow-observer`` and
    ``observation-failed`` carry that boundary; a watch that has not delivered
    one yet reports the opening snapshot's commit.
    """

    def __init__(self, session):
        self._session = session
        self._queue = deque()
        self._draft_sizes = deque()
        self._draft_bytes = 0
        self._material_bytes = 0
        self._ready = asyncio.Event()
        self._retained = 0
        self._advancing = False
        self._ended = False
        self._error = None
        self._last_delivered_seq = None
        self._origin_commit = session._journal.seq
        session._watchers.add(self)

    def __aiter__(self):
        return self

    async def aclose(self) -> None:
        """Release only this observer, independently of pending delivery."""
        self._finish()

    def _guard(self) -> None:
        if not self._ended:
            return
        error, self._error = self._error, None
        if error is not None:
            raise error
        raise StopAsyncIteration

    def _enqueue(self, notice) -> None:
        self._publish(notice)

    def _notice_body_bytes(self, notice) -> int:
        """The draft text one queued notice retains; subclasses override."""
        return 0

    def _publish(self, notice) -> None:
        if self._ended:
            return
        # The deque excludes the currently advancing item; its budget is held
        # until the event has passed both reads and is actually delivered.
        if self._retained == _MAX_NOTICES:
            self._finish(ServiceError("slow-observer", 503))
            return
        size = self._notice_body_bytes(notice)
        if self._draft_bytes + self._material_bytes + size > _MAX_BODY_BYTES:
            self._finish(ServiceError("slow-observer", 503))
            return
        self._queue.append(notice)
        self._draft_sizes.append(size)
        self._draft_bytes += size
        self._retained += 1
        self._ready.set()

    def _enqueue_delta(self, event) -> None:
        """One preview wakeup; the scope decision is the subclass's own."""
        if self._accepts_delta(event):
            self._publish_delta(event)

    def _delta_invalidated(self, event) -> bool:
        """Whether this chunk's attempt already has an interrupt decision."""
        delta = event.delta
        key = "interrupt:%s:%s" % (delta.get("requestRef"), delta.get("attempt"))
        return self._session._journal.records.get(key) is not None

    def _next_live_delta(self, deliver):
        """Deliver the next chunk, dropping one invalidated before or during it.

        A host read inside delivery can commit the interrupt record. The
        chunk is then discarded and the caller tries the following item.
        """
        while self._queue and isinstance(self._queue[0], _Delta):
            event = self._next_delta()
            if self._delta_invalidated(event):
                continue
            delivered = deliver(event)
            if self._delta_invalidated(event):
                continue
            return delivered
        return None

    def _accepts_delta(self, event) -> bool:
        return False

    def _publish_delta(self, event) -> None:
        if self._ended:
            return
        if self._retained == _MAX_NOTICES:
            self._finish(ServiceError("slow-observer", 503))
            return
        size = len(event.delta["text"].encode("utf-8"))
        if self._draft_bytes + self._material_bytes + size > _MAX_BODY_BYTES:
            self._finish(ServiceError("slow-observer", 503))
            return
        self._queue.append(event)
        self._draft_sizes.append(size)
        self._draft_bytes += size
        self._retained += 1
        self._ready.set()

    def _next_delta(self):
        """Dequeue one preview wakeup, releasing its retained draft text."""
        event = self._queue.popleft()
        self._draft_bytes -= self._draft_sizes.popleft()
        self._retained -= 1
        return event

    def _release_notice(self) -> None:
        """Release a group at its last delivery, without event lookahead."""
        self._discard()
        self._draft_bytes -= self._draft_sizes.popleft()
        self._retained -= 1

    def _discard(self) -> None:
        """Drop this subclass's pending delivery state."""

    def _retain_material(self, size: int) -> None:
        self._material_bytes += size
        self._check_material()

    def _check_material(self) -> None:
        if self._draft_bytes + self._material_bytes > _MAX_BODY_BYTES:
            raise self._bounded_error("slow-observer")

    def _note_delivered(self, seq: int) -> None:
        """Record a commit boundary only once the advancer has handed it over."""
        if self._last_delivered_seq is None or seq > self._last_delivered_seq:
            self._last_delivered_seq = seq

    def _bounded_error(self, code: str) -> ServiceError:
        """Budget or projection failure, watermarked at the delivered commit."""
        seq = self._last_delivered_seq
        if seq is None:
            seq = self._origin_commit
        return ServiceError(code, 503, {
            "constraint": "observation",
            "lastCommitSeq": seq,
        })

    def _fail_delivery(self, error: BaseException) -> None:
        """End this observation, then raise. The writer is not on this path."""
        self._finish()
        if isinstance(error, ServiceError):
            missing = (error.details is None
                       or error.details.get("constraint") != "observation"
                       or "lastCommitSeq" not in error.details)
            if error.code in ("slow-observer", "observation-failed") and missing:
                raise self._bounded_error(error.code) from None
            raise error
        raise self._bounded_error("observation-failed") from None

    def _finish(self, error=None) -> None:
        if isinstance(error, ServiceError) and error.code in (
                "slow-observer", "observation-failed"):
            error = self._bounded_error(error.code)
        self._ended = True
        self._error = error
        self._queue.clear()
        self._draft_sizes.clear()
        self._draft_bytes = 0
        self._discard()
        self._retained = 0
        self._session._watchers.discard(self)
        self._ready.set()


class _ActivityWatch(_Watch):
    def __init__(self, session, *, conversation_id=None):
        _metadata_open(session)
        # Invalid scopes are reported only after the first metadata read. Do
        # not call user conversion/copy hooks in the registration boundary.
        self._conversation_id = (conversation_id if conversation_id is None
                                 or isinstance(conversation_id, str) else "")
        self._initial = True
        self._tools = None
        self._notice_owner = None
        super().__init__(session)
        try:
            view = history.snapshot(session)
            self._origin_commit = view.until_commit
            self._branch_id = view.branch_id
            self._owner = _metadata_owner(view.records)
            self._enqueue(_Notice(view.until_commit, (),
                                  activity._runtime(session, view.records)))
        except BaseException:
            self._finish()
            raise

    def __aiter__(self):
        return self

    def _notice_body_bytes(self, notice) -> int:
        return sum(len(block["text"].encode("utf-8"))
                   for preview in notice.runtime.get("partials", ())
                   for block in preview.get("blocks", ()))

    def _accepts_delta(self, event) -> bool:
        return (self._conversation_id is None
                or self._conversation_id == event.conversation_id)

    async def __anext__(self) -> dict:
        if self._advancing:
            raise ServiceError("invalid-watch-call", 409)
        self._advancing = True
        try:
            self._guard()
            while True:
                if self._tools is not None:
                    self._qualify(self._notice_owner)
                    result = next(self._tools)
                    self._qualify(self._notice_owner)
                    if not self._tools.remaining:
                        self._release_notice()
                    self._note_delivered(result["commitSeq"])
                    return result
                if self._queue and isinstance(self._queue[0], _Delta):
                    # delta 通知是本地事件,排在原通知组之后按同一队列推进。
                    delivered = self._next_live_delta(self._deliver_delta)
                    if delivered is not None:
                        return delivered
                    continue
                while not self._queue:
                    self._ready.clear()
                    await self._ready.wait()
                    self._guard()
                if isinstance(self._queue[0], _Delta):
                    delivered = self._next_live_delta(self._deliver_delta)
                    if delivered is not None:
                        return delivered
                    continue
                notice = self._queue.popleft()
                # Restore the complete physical owner before the selected path.
                # No full records are kept in pending notifications.
                physical = self._session._journal.snapshot(until_seq=notice.seq)
                owner = _metadata_owner(physical)
                view = history.snapshot(self._session, self._branch_id,
                                        until_commit=notice.seq)
                self._qualify(owner)
                result = session_activity(
                    view.records, notice.seq, runtime=notice.runtime,
                    conversation_id=self._conversation_id)
                refs = (None if self._initial else tuple(
                    key[len("call:"):] for key in notice.changed_ids
                    if key.startswith("call:")))
                tools = _ToolEventCursor(
                    view.records, notice.seq, runtime=notice.runtime,
                    conversation_id=self._conversation_id, call_refs=refs)
                self._qualify(owner)
                # 预览接通后显式携 partials:空数组清除旧值,真实草稿逐项授权。
                result["partials"] = result.get("partials", [])
                self._hide_invalidated_partials(result)
                self._authorize_partials(result, notice.seq, physical, owner)
                self._hide_invalidated_partials(result)
                result["type"] = "snapshot" if self._initial else "activity"
                self._initial = False
                self._tools = tools
                self._notice_owner = owner
                if not tools.remaining:
                    self._release_notice()
                self._note_delivered(result["commitSeq"])
                return result
        except StopAsyncIteration:
            raise
        except asyncio.CancelledError:
            self._finish()
            raise
        except ServiceError as error:
            self._fail_delivery(error)
        except Exception as error:
            self._fail_delivery(error)
        finally:
            self._advancing = False

    def _hide_invalidated_partials(self, result) -> None:
        """Drop drafts whose attempt was interrupted in this same turn."""
        kept = []
        for preview in result.get("partials", ()):
            key = "interrupt:%s:%s" % (
                preview.get("requestRef"), preview.get("attempt"))
            if self._session._journal.records.get(key) is None:
                kept.append(preview)
        result["partials"] = kept

    def _authorize_partials(self, result, notice_seq, physical, owner) -> None:
        """Per-item authorization of the drafts this activity item delivers."""
        partials = result.get("partials")
        if not partials:
            return
        material = _InputMaterial(self._session, owner, physical, self)
        self._retain_material(sum(
            len(block["text"].encode("utf-8"))
            for preview in partials for block in preview["blocks"]))
        for preview in partials:
            _authorize_preview(self._session, preview["requestRef"],
                               notice_seq, physical, owner, material)

    def _deliver_delta(self, event) -> dict:
        """Authorize one preview chunk against its own fixed snapshot."""
        session = self._session
        physical = session._journal.snapshot(until_seq=event.commit_seq)
        owner = _metadata_owner(physical)
        material = _InputMaterial(session, owner, physical, self)
        self._qualify(owner)
        delta = _authorized_delta(session, event, physical, owner, material)
        # delta 的额度由 _next_delta 释放;这里只清空本次交付的准备材料。
        self._discard()
        self._note_delivered(event.commit_seq)
        return {"type": "delta", "sessionId": event.session_id,
                "commitSeq": event.commit_seq,
                "conversationId": event.conversation_id,
                "turnId": event.turn_id, "delta": delta}

    def _qualify(self, owner) -> None:
        self._guard()
        if owner != self._owner:
            raise ServiceError("forbidden", 403)
        try:
            _authorize_metadata_read(self._session, owner)
        finally:
            # Consumer close remains effective even if that same reentrant
            # callback also denies permission or raises a read error.
            self._guard()

    def _discard(self) -> None:
        # The delivered group's materialized copies release with the group,
        # matching the TS observer's group-release reset.
        self._tools = None
        self._notice_owner = None
        self._material_bytes = 0


def _same_json(left, right) -> bool:
    """Compare two published values with the F11 JSON identity.

    A boolean is not a number and ``1`` is the same number as ``1.0``; object
    key sets and array lengths are part of the identity.
    """
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    if type(left) is not type(right):
        return False
    if isinstance(left, list):
        return len(left) == len(right) and all(
            _same_json(one, other) for one, other in zip(left, right))
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(
            _same_json(left[key], right[key]) for key in left)
    return left == right


@dataclass(frozen=True)
class _InputNotice:
    seq: int
    changed_ids: tuple[str, ...]
    driving: dict


class _InputMaterial(MaterialRead):
    """One delivery's material reader, charged against the body budget.

    Only copies this reader adds are measured: raw attachment bytes plus the
    decoded JSON copy of a prepared value, using the saved sizes instead of
    re-serializing evidence. One saved body decodes to one retained value, so
    callRefs and evidence reads reusing an artifact share that value.
    """

    def __init__(self, session, owner, physical, watch):
        super().__init__(session, owner, physical)
        self._watch = watch
        self._decoded = {}

    def _read(self, sources, tool=None, *, model=None):
        # One closure may ask for several grants in a row; a reentrant close
        # or budget overflow stops the remaining ones instead of only the
        # final delivery.
        self._watch._guard()
        try:
            super()._read(sources, tool, model=model)
        finally:
            self._watch._guard()

    def _artifact_bytes(self, reference, size):
        held = (reference, size) in self.artifact_data
        data = super()._artifact_bytes(reference, size)
        if not held:
            self._watch._retain_material(len(data))
        return data

    def _artifact(self, reference, size):
        identity = (reference, size)
        if identity not in self._decoded:
            # The saved body is decoded once per delivery: a later callRef or
            # evidence read of the same artifact borrows this parsed value
            # instead of retaining another copy of it.
            self._decoded[identity] = super()._artifact(reference, size)
            self._watch._retain_material(size)
        return self._decoded[identity]


class _InputWatch(_Watch):
    """One original input's committed InputView at fixed physical versions."""

    def __init__(self, session, *, request_id):
        _metadata_open(session)
        self._request_id = request_id
        self._interactive = session.kind == "interactive"
        self._owner = None
        self._published = None
        self._group_owner = None
        self._view = None
        self._material = None
        self._producers = ()
        self._history = None
        self._conversation_id = None
        self._message_ids = ()
        self._events = ()
        self._ends = False
        super().__init__(session)
        try:
            # Registration fixes the physical boundary and the actual drivers
            # without a host callback; the first delivery reports the input.
            seq = session._journal.seq
            self._origin_commit = seq
            physical = session._journal.snapshot(until_seq=seq)
            self._owner = _metadata_owner(physical)
            del physical
            self._publish(_InputNotice(seq, (), inputs.driving_runtime(session)))
        except BaseException:
            self._finish()
            raise

    def _enqueue(self, notice) -> None:
        """Pin the drivers published with this commit, not the latest ones."""
        self._publish(_InputNotice(notice.seq, notice.changed_ids,
                                   inputs.driving_runtime(self._session)))

    def _accepts_delta(self, event) -> bool:
        """Only an included main-turn input whose attempt is still valid."""
        record = self._session._journal.records.get("input:" + self._request_id)
        if not (self._interactive and event.main_answer
                and isinstance(record, dict)
                and _input_included(record)
                and record.get("turnId") == event.turn_id):
            return False
        return not self._delta_invalidated(event)

    async def __anext__(self) -> dict:
        if self._advancing:
            raise ServiceError("invalid-watch-call", 409)
        self._advancing = True
        try:
            self._guard()
            while True:
                # This notice's messages precede its state events; a message
                # is projected only when it is actually delivered.
                if self._message_ids:
                    return self._deliver_message()
                if self._events:
                    return self._deliver()
                while not self._queue:
                    self._ready.clear()
                    await self._ready.wait()
                    self._guard()
                if isinstance(self._queue[0], _Delta):
                    delivered = self._next_live_delta(self._deliver_input_delta)
                    if delivered is not None:
                        return delivered
                    continue
                self._prepare(self._queue.popleft())
        except StopAsyncIteration:
            raise
        except asyncio.CancelledError:
            self._finish()
            raise
        except ServiceError as error:
            self._fail_delivery(error)
        except Exception as error:
            self._fail_delivery(error)
        finally:
            self._advancing = False

    def _prepare(self, notice) -> None:
        """Re-prepare the original input at this notice's complete snapshot."""
        session = self._session
        physical = session._journal.snapshot(until_seq=notice.seq)
        owner = _metadata_owner(physical)
        material = _InputMaterial(session, owner, physical, self)
        captured, view, producers, error = None, None, [], None
        try:
            # The original path is selected once for this notice; preparing
            # reuses it instead of capturing a second independent set of path
            # facts. A capture failure still follows the base read below.
            captured = inputs.original(session, physical, notice.seq,
                                       self._request_id)
            view, producers = inputs.prepare(
                session, physical, notice.seq, self._request_id,
                notice.driving, material, captured=captured)
        except ServiceError as failure:
            error = failure
        # The base read precedes any capture error or unknown-input answer.
        self._qualify_read(owner)
        if error is not None:
            raise error
        if view is None:
            raise ServiceError("input-not-found", 404)
        public = {key: value for key, value in view.items()
                  if key != "commitSeq"}
        events = []
        if self._published is None or not _same_json(public, self._published):
            events.append("snapshot" if self._published is None
                          or self._interactive else "progress")
            self._published = public
        if view["status"] in _TERMINAL:
            events.append("result")
        messages = self._select_messages(notice, physical, view, captured)
        if messages and not events:
            # A committed message still ends with the same-seq snapshot that
            # clears the previous partial, even when the InputView itself is
            # unchanged.
            events.append("snapshot")
        conversation_id = self._conversation(view, captured)
        self._group_owner = owner
        self._view = view
        self._material = material
        self._producers = producers
        self._history = captured.view
        self._conversation_id = conversation_id
        self._message_ids = messages
        self._events = tuple(events)
        self._ends = view["status"] in _TERMINAL
        if not events:
            # A new physical seq inside the same committed input state is not
            # a business stage change.
            self._release_notice()

    def _conversation(self, view, captured) -> str | None:
        """The original path's main conversation this input's turn writes to."""
        if (not self._interactive
                or not isinstance(view.get("turnId"), str)):
            return None
        main = captured.view.records.get(RECORD_KEY)
        conversation_id = (main.get("conversationId")
                           if isinstance(main, dict) else None)
        if not isinstance(conversation_id, str) or not conversation_id:
            return None
        return conversation_id

    def _select_messages(self, notice, physical, view, captured) -> tuple:
        """This batch's main-turn messages on the original path's physical order.

        Only the notice's changed IDs select messages, so nothing committed
        before registration is replayed. The message must still be this path's
        committed version of its ID: a prefix, child conversation, another
        turn or a sibling branch is not this input's public main-turn history.
        """
        conversation_id = self._conversation(view, captured)
        if conversation_id is None:
            return ()
        prefix = "message:" + conversation_id + ":"
        index = []
        for key in notice.changed_ids:
            if not key.startswith(prefix):
                continue
            suffix = key[len(prefix):]
            if not suffix.isdigit():
                continue
            position = int(suffix)
            message = captured.view.records.get(key)
            interrupt = message.get("kind") == "interrupt"
            if (position < 1 or position in index
                    or not isinstance(message, dict)
                    or message.get("index") != position
                    or physical.get(key) != message
                    or message.get("turnId") != view["turnId"]
                    or (interrupt and message.get("role") != "system")
                    or (not interrupt and message.get("role")
                        not in ("user", "assistant", "tool"))):
                continue
            index.append(position)
        return tuple(sorted(index))

    def _deliver_message(self) -> dict:
        """Deliver one buffered message with its permitted prefix closure."""
        index, self._message_ids = self._message_ids[0], self._message_ids[1:]
        messages = self._material._messages(self._history, self._conversation_id)
        prefix = [message for message in messages if message["index"] <= index]
        if not prefix or prefix[-1]["index"] != index:
            raise ServiceError("corrupt-session", 503)
        # The message's own material is its prefix closure on this path; the
        # input's prepared producers stay the same for the whole notice.
        producers = [*self._producers,
                     *self._material._message_producers(
                         self._history, prefix, self._conversation_id)]
        self._qualify_delivery(self._group_owner, self._material, producers)
        self._note_delivered(self._view["commitSeq"])
        return {"type": "message", "input": clone(self._view),
                "message": message_page([prefix[-1]], 0, 1)["messages"][0]}

    def _deliver(self) -> dict:
        kind, self._events = self._events[0], self._events[1:]
        # Every event re-authorizes output, progress details and error
        # details; the prepared values themselves stay this group's copy.
        self._qualify_delivery(self._group_owner, self._material,
                               self._producers)
        event = {"type": kind, "input": clone(self._view)}
        if self._interactive and kind != "result":
            # 无预览显式 null;清除草稿读当前进程真实持有状态,不取登记时旧值。
            event["partial"] = self._turn_partial()
        seq = event["input"]["commitSeq"]
        if self._events:
            self._note_delivered(seq)
            return event
        ends, self._ends = self._ends, False
        self._release_notice()
        if ends:
            # completed/failed/cancelled/discarded end this observation;
            # blocked remains a recoverable checkpoint.
            self._finish()
        self._note_delivered(seq)
        return event

    def _turn_partial(self):
        """The live main-answer draft of this input's turn, re-read per item."""
        if self._view.get("delivery") != "included":
            return None
        found = _turn_preview(self._session, self._view.get("turnId"))
        if found is None:
            return None
        reference, number, blocks = found
        session = self._session
        if session._journal.records.get(
                "interrupt:%s:%s" % (reference, number)) is not None:
            return None
        physical = session._journal.snapshot()
        owner = _metadata_owner(physical)
        material = _InputMaterial(session, owner, physical, self)
        self._qualify_read(owner)
        self._retain_material(sum(len(block["text"].encode("utf-8"))
                                  for block in blocks))
        _authorize_preview(session, reference, session._journal.seq,
                           physical, owner, material)
        if session._journal.records.get(
                "interrupt:%s:%s" % (reference, number)) is not None:
            return None
        return clone(blocks)

    def _deliver_input_delta(self, event) -> dict:
        """One main-turn preview chunk for this actually included input."""
        session = self._session
        physical = session._journal.snapshot(until_seq=event.commit_seq)
        owner = _metadata_owner(physical)
        material = _InputMaterial(session, owner, physical, self)
        self._qualify_read(owner)
        captured = inputs.original(session, physical, event.commit_seq,
                                   self._request_id)
        if captured is None:
            raise ServiceError("input-not-found", 404)
        view, producers = inputs.prepare(
            session, physical, event.commit_seq, self._request_id,
            inputs.driving_runtime(session), material, captured=captured)
        self._qualify_delivery(owner, material, producers)
        delta = _authorized_delta(session, event, physical, owner, material)
        # delta 的额度由 _next_delta 释放;这里只清空本次交付的准备材料。
        self._discard()
        self._note_delivered(event.commit_seq)
        return {"type": "delta", "input": clone(view), "delta": delta}

    def _qualify_read(self, owner) -> None:
        self._guard()
        if owner != self._owner:
            raise ServiceError("forbidden", 403)
        try:
            _authorize_metadata_read(self._session, owner)
        finally:
            self._guard()

    def _qualify_delivery(self, owner, material, producers) -> None:
        self._guard()
        try:
            inputs.qualify_delivery(self._session, owner, material, producers)
            self._check_material()
        finally:
            # Consumer close and budget overflow beat the same callback's
            # denial or unknown answer.
            self._guard()

    def _discard(self) -> None:
        self._group_owner = None
        self._view = None
        self._material = None
        self._producers = ()
        self._history = None
        self._conversation_id = None
        self._message_ids = ()
        self._events = ()
        self._ends = False
        self._material_bytes = 0


def _input_included(record) -> bool:
    """Whether this input has joined the turn, rather than waiting to claim.

    The contract status is ``included``. A claimed row that still says
    ``accepted`` and already carries ``turnId`` is that same fact until the
    journal writes ``included``. ``pending`` never qualifies.
    """
    status = record.get("status")
    if status == "included":
        return True
    return (status == "accepted"
            and isinstance(record.get("turnId"), str)
            and record["turnId"] != "")


def _turn_preview(session, turn_id):
    """The main-conversation answer draft one turn still holds, if any.

    Retention is the holding process's live state: the pure partial
    projection binds committed identities, while this lookup decides which
    handle is still qualified to show a draft for the turn.
    """
    if not isinstance(turn_id, str):
        return None
    records = session._journal.records
    for (reference, number), observed in session._attempt_observations.items():
        if observed.discarded or not observed.preview:
            continue
        request = records.get("request:" + reference)
        if not isinstance(request, dict):
            continue
        owner = request.get("owner")
        if (isinstance(owner, dict) and owner.get("turnId") == turn_id
                and request.get("purpose") == "answer"
                and owner.get("conversationKey") == RECORD_KEY):
            return reference, number, observed.preview
    return None


def _authorize_preview(session, reference, commit_seq, physical, owner,
                       material) -> None:
    request_material.authorize_preview(session, reference, commit_seq,
                                       physical, owner, material)


def _authorized_delta(session, event, physical, owner, material) -> dict:
    _authorize_preview(session, event.delta["requestRef"], event.commit_seq,
                       physical, owner, material)
    return clone(event.delta)


def notify_preview(session, reference, number) -> None:
    """Wake the observation owners of one preview update.

    Called from the attempt handle inside the model stream: enqueueing never
    calls users, and any failure here is dropped so the attempt keeps
    streaming — the next chunk's wakeup or the committed partials still
    carry the content, and the sequence numbering exposes the missed chunk.
    """
    if not session._watchers:
        return
    try:
        observed = session._attempt_observations.get((reference, number))
        if observed is None or observed.discarded or observed.last_delta is None:
            return
        records = session._journal.records
        requests = snapshot.requests(records)
        request = requests.get(reference)
        if request is None:
            return
        owner = snapshot.owner(requests, request)
        cid = snapshot.conversation_id(snapshot.conversations(records), owner)
        event = _Delta(session._journal.seq, session.session_id, cid,
                       owner["turnId"],
                       request.get("purpose") == "answer"
                       and owner["conversationKey"] == RECORD_KEY,
                       clone(observed.last_delta))
    except Exception:
        return
    for observer in tuple(session._watchers):
        try:
            observer._enqueue_delta(event)
        except Exception:
            observer._finish(ServiceError("observation-failed", 503))


def observe(session, *, request_id=None, conversation_id=None):
    """Open the one observation entry for session activity or an input."""
    if request_id is not None and conversation_id is not None:
        raise ServiceError("invalid-activity-scope", 400)
    if request_id is None:
        return _ActivityWatch(session, conversation_id=conversation_id)
    if (not isinstance(request_id, str)
            or admission._REQUEST_ID.fullmatch(request_id) is None):
        raise ServiceError("invalid-request-id", 400)
    return _InputWatch(session, request_id=request_id)


def notify(session, seq, batch) -> None:
    """Publish success without callbacks or a failure reaching the writer."""
    if not session._watchers:
        return
    observers = tuple(session._watchers)
    try:
        # Journal has published the new canonical pending/terminal identities;
        # mirrors and new driver handles are still the original caller's job.
        notice = _Notice(seq, tuple(change["id"] for change in batch),
                         activity._runtime(session, session._journal.records))
    except Exception:
        for observer in observers:
            observer._finish(ServiceError("observation-failed", 503))
        return
    for observer in observers:
        try:
            observer._enqueue(notice)
        except Exception:
            observer._finish(ServiceError("observation-failed", 503))


def close(session) -> None:
    """Invalidate existing observations as soon as Session starts closing."""
    for observer in tuple(session._watchers):
        observer._finish(ServiceError("session-closed", 503))
