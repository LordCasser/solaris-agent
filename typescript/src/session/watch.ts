/** Committed observation: registration, bounded notices and per-scope delivery.

    Session owns the registry and the notice queue; the Journal keeps owning
    every fact version. A queued notice therefore carries only its commit seq,
    the batch's original changed ids and the ordinary local runtime of that
    commit — a consumer restores the complete physical owner and its fixed
    path's records from the Journal at that seq instead of keeping a second
    copy of the records.

    One registry serves every scope, so no second observer table exists. An
    activity observation (`conversationId`) delivers its fixed path's activity
    item and then the tool metadata its own notice recorded; an input
    observation (`requestId`) delivers one original input's committed
    InputView — its bound main turn's messages first, then the state item that
    clears the previous partial, then the terminal result — re-prepared at each
    notice's own physical seq rather than the latest one, and closes after
    that input's terminal result. The two scope fields are exclusive.

    Registration fixes seq, owner, path and runtime in one synchronous segment
    without a host callback, so no authorization runs before the first
    delivery. Current authority is asked for only while delivering, and nothing
    here writes a Journal record, dispatches work, reads material, takes a
    credential or arms a timer.
*/
import { sessionActivity } from '../core/surface/activity.js';
import type { ActivityPreview, ActivityRuntime, ActivityView } from '../core/surface/activity.js';
import { usageOwner } from '../core/surface/usageScope.js';
import type { InputView } from '../core/surface/inputs.js';
import { messageViews } from '../core/surface/views.js';
import type { MessageView } from '../core/surface/views.js';
import { CONVERSATION_ID, CONVERSATION_KEY } from '../core/conversation/conversation.js';
import type { DeltaBody } from '../core/model/observation.js';
import { toolEventCursor } from '../core/surface/toolEvents.js';
import type { ToolEvent, ToolEventCursor } from '../core/surface/toolEvents.js';
import { serialize } from '../core/tool/evidence.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ContentBlock } from '../llm/types.js';
import type { Change } from '../storage/journal.js';
import { clone, isJsonObject } from '../util/json.js';
import { captureActivityRuntime } from './activity.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import { captureHistory, checkedMessages } from './history.js';
import type { HistorySnapshot } from './history.js';
import { validateRequestId } from './input.js';
import { drivingRuntime, prepareInput, qualifyInputDelivery } from './inputs.js';
import { authorizePreview } from './requestMaterial.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

/** The declared scope of one watch; its own fields are copied at registration.

    The two fields address different things and are therefore exclusive: a
    request selects one original input, a conversation narrows the session's
    activity, and a caller that wants both reads them as two observations. A
    declared field set to `undefined` is the same request as omitting it. */
export type WatchInputQuery = { requestId: string; conversationId?: undefined };
export type WatchActivityQuery = { requestId?: undefined; conversationId?: string };
export type WatchQuery = WatchInputQuery | WatchActivityQuery;

/** One observed activity event: the existing activity view under its own kind.

    `partials` is explicit on every event: the real drafts this process still
    holds are bound per item and delivered with their own authorization, and
    an empty array clears the previous previews instead of an absent field. */
export type WatchActivityEvent = ActivityView & { type: 'snapshot' | 'activity'; partials: ActivityPreview[] };

/** One observed input event: its committed view, one main-turn message, one
    preview chunk of its included main turn, or that input's terminal result.

    An interactive state item carries `partial` explicitly: the live main-turn
    draft this process still holds, or null when it holds none — a consumer
    that already cleared its previews receives a value instead of an absent
    field, and the terminal result and every non-interactive item omit it.
    A `message` item is the public history projection of one of this input's
    main-turn messages, committed by the notice that selected it. A `delta`
    item is one chunk of that main turn's preview; it reaches only inputs
    actually included in the running turn, never child, summary or ask. */
export type WatchInputEvent = {
  type: 'message' | 'snapshot' | 'progress' | 'result' | 'delta';
  input: InputView;
  partial?: readonly ContentBlock[] | null;
  /** Only on `message`: the public projection, exactly as `messages()` returns it. */
  message?: MessageView;
  /** Only on `delta`: the chunk's block identity, text and attempt sequence. */
  delta?: DeltaBody;
};

/** One observed activity event: this item's activity view, one tool item, or
    one session preview chunk.

    All three kinds belong to the same committed observation and carry the
    boundary they were captured at; a tool item never repeats its activity
    item's sections, and a delta chunk is a local event, not an append fact. */
export type WatchEvent = WatchActivityEvent | ToolEvent | WatchDeltaEvent;

/** One session preview chunk: the identity the holding commit carried.

    `commitSeq` is the journal head captured when the chunk was folded, so its
    delivery authorizes against exactly the commits it was visible to. A
    request without a conversation names its identity explicitly as null. */
export type WatchDeltaEvent = {
  type: 'delta';
  sessionId: string;
  commitSeq: number;
  conversationId: string | null;
  turnId: string | null;
  delta: DeltaBody;
};

/** One activity observation: async-iterable, with `return()` always available. */
export type WatchStream = AsyncIterableIterator<WatchEvent> & { return(): Promise<IteratorResult<WatchEvent>> };

/** One input observation: the same release contract over input events. */
export type WatchInputStream = AsyncIterableIterator<WatchInputEvent> & { return(): Promise<IteratorResult<WatchInputEvent>> };

/** Every event the one registry can deliver, whatever scope produced it. */
type AnyWatchEvent = WatchEvent | WatchInputEvent;

/** What Session's one registry needs from any observation. */
export type WatchRegistration = {
  /** Hold one successful commit; each observer copies only the parts it needs. */
  enqueue(notice: Committed): void;
  /** Hold one preview wakeup; the scope decision is the observer's own. */
  enqueueDelta(event: PreviewDelta): void;
  /** End this observation once: unregister, drop the buffer and wake a waiter. */
  finish(error?: ServiceError): void;
};

/** One successful commit as it is handed to every registered observation.

    Only the identities of the commit travel: a consumer restores the complete
    physical records of that seq itself, so no notice repeats them. */
type Committed = { seq: number; changedIds: readonly string[]; runtime?: ActivityRuntime };

/** One local preview wakeup as the attempt handle publishes it.

    The identity fields are captured once at enqueue from the committed
    records, so every delivery of this chunk carries the same block identity;
    `mainAnswer` names the main-conversation answers that interactive input
    observers may receive. Child, summary and ask previews never reach an
    input watcher. */
type PreviewDelta = {
  commitSeq: number;
  sessionId: string;
  conversationId: string | null;
  turnId: string | null;
  mainAnswer: boolean;
  delta: DeltaBody;
};

/** One queued item: a committed notice or one preview wakeup. */
type QueueItem<N> = { kind: 'notice'; notice: N } | { kind: 'delta'; delta: PreviewDelta };

/** One notice as an activity observation holds it: identities, never records. */
type ActivityNotice = { seq: number; changedIds: readonly string[]; runtime: ActivityRuntime };

/** One notice as an input observation holds it: the drivers of that commit. */
type InputNotice = { seq: number; changedIds: readonly string[]; driving: ReturnType<typeof drivingRuntime> };

/** One activity notice whose tool items are still owed.

    The physical records are the complete committed map of that seq — the same
    map the activity item already proved this owner on — so a later commit or
    another branch can never contribute to this group, and a tool item asks its
    two metadata reads with that same map instead of the fixed branch's older
    session record. The cursor keeps the fixed path's own projection and
    interprets one tool only when the caller reaches it. */
type ToolGroup = { physical: ReadonlyMap<string, unknown>; owner: unknown; cursor: ToolEventCursor };

/** One input notice whose events are still owed.

    Every event of this group re-authorizes the same fixed physical snapshot
    and the same prepared material of that seq, so a later commit can never
    change what an already prepared group reports. */
type InputGroup = {
  physical: ReadonlyMap<string, unknown>;
  owner: unknown;
  view: InputView;
  material: FactRead;
  producers: readonly FactProducer[];
  /** This notice's selected original path; its messages are read here. */
  history: HistorySnapshot;
};

/** One owed item of a prepared notice: one message by its physical index, or
    one state event. */
type Owed = { kind: 'message'; index: number } | { kind: 'snapshot' | 'progress' | 'result' };

/** What one advance of an observation owes the caller. */
type Step<E> = { event: E } | 'retry' | 'wait';

/** The scope one caller asked for, before any authorization sees it. */
type WatchScope = { kind: 'activity'; conversationId?: string } | { kind: 'input'; requestId: string };

/** Internal control flow: the observer ended before the current item published. */
const ENDED: unique symbol = Symbol('watch-ended');

/** Notices one observer may hold, including an initial and an undelivered current item. */
const MAX_NOTICES = 32;

/** Temporary body copies one prepared delivery may retain, in UTF-8 bytes. */
const MAX_BODY_BYTES = 1024 * 1024;

/** The committed record prefix whose ids name one tool call. */
const CALL_PREFIX = 'call:';

/** The input states that end an input's observation; blocked stays recoverable. */
const TERMINAL: ReadonlySet<string> = new Set(['completed', 'failed', 'cancelled', 'discarded']);

/** Observe one original input's committed view, or this session's activity.

    Registration returns synchronously after fixing the boundary, so the
    returned stream's own scope decides its event type. An activity stream
    delivers its initial snapshot on the first `next()`, then one `activity`
    event per successful commit made afterwards, each followed by the tool
    metadata of its own notice. An input stream delivers that input's committed
    state, a `progress` item per real business stage change, and its terminal
    `result` before it ends. */
export function watchSession(session: Session, options: WatchActivityQuery): WatchStream;
export function watchSession(session: Session, options: WatchInputQuery): WatchInputStream;
export function watchSession(session: Session, options?: WatchActivityQuery): WatchStream;
export function watchSession(session: Session, options?: WatchQuery): WatchStream | WatchInputStream;
export function watchSession(session: Session, options?: WatchQuery): WatchStream | WatchInputStream {
  requireMetadataOpen(session);
  // Reading a declared own field of the caller's options can run a getter or
  // Proxy trap that synchronously reenters this session (an admission, a plain
  // commit, a close). Those side effects belong before registration, so the
  // initial item still reports the boundary the caller observes once
  // `watch()` returned, and no notice can precede it.
  const { scope, error } = watchQuery(options);
  // The observation's own constructor rechecks the lifecycle: a getter that
  // closed this session ends the call with no registration at all.
  return scope.kind === 'input'
    ? new InputObserver(session, scope.requestId, error)
    : new ActivityObserver(session, scope.conversationId, error);
}

/** Publish one successful commit to this session's observers, or to none.

    The Journal has published the new canonical records; the caller still owns
    its mirrors and its handle registration, so a notice never calls back into
    business code. A capture or queue failure ends only the affected observers:
    a committed write can never be turned into a failure by an observer. */
export function notifyWatchers(watchers: ReadonlySet<WatchRegistration>, session: Session, seq: number, changes: readonly Change[]): void {
  if (watchers.size === 0) return;
  const observers = [...watchers];
  let notice: Committed;
  try {
    notice = { seq, changedIds: changes.map(change => change.id), runtime: captureActivityRuntime(session, session.journal.records) };
  } catch {
    for (const observer of observers) observer.finish(new ServiceError('observation-failed', 503));
    return;
  }
  for (const observer of observers) {
    try {
      observer.enqueue(notice);
    } catch {
      observer.finish(new ServiceError('observation-failed', 503));
    }
  }
}

/** Invalidate every existing observation as soon as the session starts closing.

    Closing ends observations first, so a queued terminal is never leaked to a
    caller whose session is already gone, and no observer waits for the
    business join that follows. */
export function closeWatchers(watchers: ReadonlySet<WatchRegistration>): void {
  for (const observer of [...watchers]) observer.finish(new ServiceError('session-closed', 503));
}

/** Shared observation machinery: one bounded queue, one advancer and one exit.

    Subclasses own admission and delivery. Everything that must behave the same
    for every scope — the 32-item budget, the single advancer, the wait for the
    next item and the way an observation ends — lives here, so a caller never
    has to know which scope it holds. Preview wakeups share the same queue and
    the same budgets: the item budget counts journal notices and wakeups
    alike, and the body budget counts the draft text queued items retain plus
    the current delivery's prepared material copies. `delivered` advances only
    after the advancer returns an item; `slow-observer` and
    `observation-failed` carry that boundary, and an observation that has not
    delivered one yet reports the opening snapshot's commit. */
abstract class Observer<N, E extends AnyWatchEvent> implements WatchRegistration {
  private readonly queue: QueueItem<N>[] = [];
  private readonly sizes: number[] = [];
  private draftBytes = 0;
  private materialBytes = 0;
  private retained = 0;
  private advancing = false;
  private ended = false;
  private ending: ServiceError | null = null;
  /** The commit boundary this observation actually handed over, if any. */
  private delivered: number | null = null;
  private wake: (() => void) | null = null;
  /** An invalid scope is reported only after the first base read. */
  protected readonly scopeError: ServiceError | null;
  /** The registration snapshot's commit: the first boundary it can report. */
  protected origin: number;

  protected constructor(protected readonly session: Session, scopeError: ServiceError | null) {
    this.scopeError = scopeError;
    requireMetadataOpen(session);
    // Until a scope fixes its own opening snapshot, registration is the only
    // commit this observation could already have observed.
    this.origin = session.journal.seq;
    // From here on a caller's registration segment is callback-free: register,
    // then let the observer fix its own boundary. A commit made by a callback
    // during the first delivery therefore queues behind that initial item.
    session.watchers.add(this);
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<E> {
    return this;
  }

  /** Deliver one event; an extra call while one is in flight is refused.

      The refusal does not release the original observation: a caller that
      fired two `next()` calls must still receive what the first one owes it. */
  async next(): Promise<IteratorResult<E>> {
    if (this.advancing) throw new ServiceError('invalid-watch-call', 409);
    this.advancing = true;
    try {
      for (;;) {
        this.requireOpen();
        const step = this.step();
        if (step === 'retry') continue;
        if (step !== 'wait') return { done: false, value: step.event };
        // A close, an overflow or a return inside `step` must not park this
        // call: its wake-up happened before the waiter could be armed.
        this.requireOpen();
        const waiting = new Promise<void>(resolve => { this.wake = resolve; });
        await waiting;
      }
    } catch (error) {
      if (error === ENDED) return { done: true, value: undefined };
      // A failure this call actually delivers ends the observer and is spent
      // here: only a reason queued for a not-yet-delivered item (close,
      // overflow) is retained, so a later next gets "done", not this error
      // again.
      this.failDelivery(error);
    } finally {
      this.advancing = false;
    }
  }

  /** Release only this observer; a pending delivery wakes and never publishes. */
  async return(): Promise<IteratorResult<E>> {
    this.finish();
    return { done: true, value: undefined };
  }

  /** Hold one committed notice; the 33rd drops every undelivered item. */
  enqueue(notice: Committed): void {
    if (this.ended) return;
    this.publish(this.admit(notice));
  }

  /** Hold one preview wakeup; the scope decision is this observation's own.

      Enqueueing never calls users and never blocks the model stream: an
      overflow or a scope refusal ends this observation instead. */
  enqueueDelta(event: PreviewDelta): void {
    if (this.ended || !this.acceptsDelta(event)) return;
    if (this.retained === MAX_NOTICES) {
      this.finish(new ServiceError('slow-observer', 503));
      return;
    }
    const size = Buffer.byteLength(event.delta.text, 'utf8');
    if (this.draftBytes + this.materialBytes + size > MAX_BODY_BYTES) {
      this.finish(new ServiceError('slow-observer', 503));
      return;
    }
    this.queue.push({ kind: 'delta', delta: event });
    this.sizes.push(size);
    this.draftBytes += size;
    this.retained += 1;
    this.resume();
  }

  /** End this observer once: unregister, drop the buffer and wake the waiter.

      The first end reason stays readable for exactly one pending `next()`;
      later ends without a reason keep it instead of masking it with "done". */
  finish(error?: ServiceError): void {
    // An ending of this observation's own always names its delivered boundary,
    // whatever endpoint built the reason.
    if (error !== undefined && isBoundedCode(error.code)) error = this.boundedError(error.code);
    if (error !== undefined) this.ending = error;
    else if (!this.ended) this.ending = null;
    this.ended = true;
    this.discard();
    this.queue.length = 0;
    this.sizes.length = 0;
    this.draftBytes = 0;
    this.materialBytes = 0;
    this.retained = 0;
    this.session.watchers.delete(this);
    this.resume();
  }

  /** Build this observation's own notice from one successful commit. */
  protected abstract admit(notice: Committed): N;

  /** The draft text one queued notice retains; subclasses override. */
  protected abstract noticeBytes(notice: N): number;

  /** Whether this observation's scope receives one preview wakeup. */
  protected abstract acceptsDelta(event: PreviewDelta): boolean;

  /** Deliver whatever this observation owes now, or wait for the next notice. */
  protected abstract step(): Step<E>;

  /** Drop the pending delivery state of one released or ended notice. */
  protected discard(): void {
    this.materialBytes = 0;
  }

  /** Hold one notice of this observation's own kind; the initial one uses this. */
  protected publish(notice: N): void {
    if (this.ended) return;
    // The budget covers the initial item, queued ones and a dequeued notice
    // whose items have not all been returned yet; a group releases at its end.
    if (this.retained === MAX_NOTICES) {
      this.finish(new ServiceError('slow-observer', 503));
      return;
    }
    const size = this.noticeBytes(notice);
    if (this.draftBytes + this.materialBytes + size > MAX_BODY_BYTES) {
      this.finish(new ServiceError('slow-observer', 503));
      return;
    }
    this.queue.push({ kind: 'notice', notice });
    this.sizes.push(size);
    this.draftBytes += size;
    this.retained += 1;
    this.resume();
  }

  /** The next queued item, whatever kind, without releasing it. */
  protected head(): QueueItem<N> | undefined {
    return this.queue[0];
  }

  /** Take the next queued notice of this observation. */
  protected shift(): N {
    const item = this.queue.shift();
    if (item === undefined || item.kind !== 'notice') throw new ServiceError('observation-failed', 503);
    return item.notice;
  }

  /** Dequeue one preview wakeup, releasing its retained draft text. */
  protected shiftDelta(): PreviewDelta {
    const item = this.queue.shift();
    if (item === undefined || item.kind !== 'delta') throw new ServiceError('observation-failed', 503);
    this.draftBytes -= this.sizes.shift() ?? 0;
    this.retained -= 1;
    return item.delta;
  }

  /** Reentrant read checks can invalidate the exact sample while a buffered chunk is delivered. */
  protected deliverQueuedDelta(deliver: (item: PreviewDelta) => E): Step<E> {
    const item = this.shiftDelta();
    const key = `interrupt:${item.delta.requestRef}:${item.delta.attempt}`;
    if (this.session.journal.records.has(key)) return 'retry';
    const event = deliver(item);
    return this.session.journal.records.has(key) ? 'retry' : { event };
  }

  /** Whether this observation still holds a queued notice. */
  protected get waiting(): boolean {
    return this.queue.length > 0;
  }

  /** Release one notice that delivered its last item: quota and pending state. */
  protected release(): void {
    this.discard();
    this.draftBytes -= this.sizes.shift() ?? 0;
    this.retained -= 1;
  }

  /** Charge one temporary body copy this delivery retains; over budget it ends. */
  retain(bytes: number): void {
    this.materialBytes += bytes;
    this.checkMaterial();
  }

  protected checkMaterial(): void {
    if (this.draftBytes + this.materialBytes > MAX_BODY_BYTES) throw new ServiceError('slow-observer', 503);
  }

  /** Record a commit boundary only once the advancer has handed it over. */
  protected noteDelivered(seq: number): void {
    if (this.delivered === null || seq > this.delivered) this.delivered = seq;
  }

  /** Budget or projection failure, watermarked at the delivered commit. */
  private boundedError(code: string): ServiceError {
    return new ServiceError(code, 503, { constraint: 'observation', lastCommitSeq: this.delivered ?? this.origin });
  }

  /** End this observation, then report the failure the caller actually met. */
  private failDelivery(error: unknown): never {
    this.finish();
    if (!(error instanceof ServiceError)) throw this.boundedError('observation-failed');
    if (isBoundedCode(error.code)) throw this.boundedError(error.code);
    throw error;
  }

  /** Stop the current item when this observer ended during a callback. */
  requireOpen(): void {
    if (!this.ended) return;
    const ending = this.ending;
    this.ending = null;
    if (ending !== null) throw ending;
    throw ENDED;
  }

  private resume(): void {
    const resume = this.wake;
    this.wake = null;
    resume?.();
  }
}

/** One activity observation: a fixed path's activity, then its own tools.

    One notice delivers a group: its activity item first, then the tool
    metadata of the calls that notice recorded — every call of the fixed path
    for the initial group, and the notice's own changed call ids afterwards, in
    the batch's original order. The complete physical records of that seq are
    restored once per notice; both items prove the same committed owner on
    those records and interpret the same seq and runtime, so a later notice can
    never split a group. The tool cursor keeps only its own fixed path
    projection: nothing about the group's authorization is derived from that
    path. Tool items stay lazy: one event is interpreted when it is delivered,
    and the notice's budget, cursor and records are released right after its
    last item instead of being probed by another `next()`. */
class ActivityObserver extends Observer<ActivityNotice, WatchEvent> implements WatchStream {
  private readonly conversationId: string | undefined;
  /** The selected path fixed at registration; a later rewind never rebinds it. */
  private branchId: string | null = null;
  /** The complete committed owner at registration. */
  private owner: unknown = null;
  /** The one notice being delivered: its restored facts and its lazy tools. */
  private current: ToolGroup | null = null;
  private initial = true;

  constructor(session: Session, conversationId: string | undefined, scopeError: ServiceError | null) {
    super(session, scopeError);
    this.conversationId = conversationId;
    try {
      const seq = session.journal.seq;
      this.owner = ownerOf(session.journal.snapshot({ untilSeq: seq }));
      const snapshot = captureHistory(session, { untilCommit: seq });
      this.origin = snapshot.untilCommit;
      this.branchId = snapshot.branchId ?? null;
      this.publish({ seq, changedIds: [], runtime: captureActivityRuntime(session, snapshot.records) });
    } catch (error) {
      this.finish();
      throw error;
    }
  }

  protected admit(notice: Committed): ActivityNotice {
    const runtime = notice.runtime;
    if (runtime === undefined) throw new ServiceError('observation-failed', 503);
    return { seq: notice.seq, changedIds: [...notice.changedIds], runtime: copyRuntime(runtime) };
  }

  /** The draft text one queued notice retains: its partials' block bodies. */
  protected noticeBytes(notice: ActivityNotice): number {
    let bytes = 0;
    for (const preview of notice.runtime.partials ?? []) {
      if (!isJsonObject(preview) || !Array.isArray(preview.blocks)) continue;
      bytes += blocksBytes(preview.blocks);
    }
    return bytes;
  }

  /** A conversation scope receives the chunks of its own conversations. */
  protected acceptsDelta(event: PreviewDelta): boolean {
    return this.conversationId === undefined || this.conversationId === event.conversationId;
  }

  protected step(): Step<WatchEvent> {
    // A group in progress always finishes first: the notice it belongs to
    // cannot be split by anything that queued behind it, including a commit
    // reentering through the current item's own read callback.
    if (this.current !== null) return { event: this.deliverTool() };
    if (!this.waiting) return 'wait';
    // delta 通知是本地事件,排在原通知组之后按同一队列推进。
    if (this.head()?.kind === 'delta') return this.deliverQueuedDelta(item => this.deliverDelta(item));
    // No await separates the item's two reads from its return: a commit
    // reentering through a callback queues behind this item instead of
    // interleaving a second event.
    return { event: this.deliverActivity(this.shift()) };
  }

  protected discard(): void {
    this.current = null;
    super.discard();
  }

  /** Restore one notice once, publish its activity item and hold its tool group. */
  private deliverActivity(notice: ActivityNotice): WatchActivityEvent {
    const session = this.session;
    const conversationId = this.conversationId;
    // The complete physical owner of this commit: neither the fixed branch's
    // records nor the latest mirror may stand in for it.
    const records = session.journal.snapshot({ untilSeq: notice.seq });
    const owner = ownerOf(records);
    this.qualify(owner, records);
    if (this.scopeError !== null) throw this.scopeError;
    const snapshot = captureHistory(session, {
      ...(this.branchId === null ? {} : { branchId: this.branchId }),
      untilCommit: notice.seq,
    });
    const view = sessionActivity(snapshot.records, notice.seq, notice.runtime, conversationId);
    this.qualify(owner, records);
    const initial = this.initial;
    this.initial = false;
    // 预览接通后显式携 partials:空数组清除旧值,真实草稿逐项授权。
    const visible = (preview: WatchActivityEvent['partials'][number]): boolean =>
      !session.journal.records.has(`interrupt:${preview.requestRef}:${preview.attempt}`);
    const event: WatchActivityEvent = { ...view, partials: (view.partials ?? []).filter(visible), type: initial ? 'snapshot' : 'activity' };
    this.authorizePartials(event, notice.seq, records, owner);
    event.partials = event.partials.filter(visible);
    // The fixed path's own records and this notice's runtime: the tools of this
    // group interpret exactly the snapshot its activity item just projected.
    const cursor = toolEventCursor(snapshot.records, notice.seq, {
      runtime: notice.runtime,
      ...(conversationId === undefined ? {} : { conversationId }),
      ...(initial ? {} : { callRefs: callRefsOf(notice.changedIds) }),
    });
    this.current = { physical: records, owner, cursor };
    // A notice with no tool item is complete here; otherwise its budget and
    // cursor stay until its last tool is actually delivered.
    if (cursor.remaining === 0) this.release();
    this.noteDelivered(view.commitSeq);
    return event;
  }

  /** Per-item authorization of the drafts this activity item delivers.

      The drafts are live process state, so their material closure reads the
      notice's own complete physical snapshot; the retained copies are charged
      once and released with the notice. */
  private authorizePartials(event: WatchActivityEvent, noticeSeq: number,
    physical: ReadonlyMap<string, unknown>, owner: unknown): void {
    if (event.partials.length === 0) return;
    const material = new WatchMaterial(this.session, physical, this);
    this.retain(event.partials.reduce((bytes, preview) => bytes + blocksBytes(preview.blocks), 0));
    for (const preview of event.partials) {
      authorizePreview(this.session, preview.requestRef, noticeSeq, physical, owner, material);
    }
  }

  /** Authorize one preview chunk against its own fixed snapshot. */
  private deliverDelta(event: PreviewDelta): WatchDeltaEvent {
    const session = this.session;
    const physical = session.journal.snapshot({ untilSeq: event.commitSeq });
    const owner = ownerOf(physical);
    const material = new WatchMaterial(session, physical, this);
    this.qualify(owner, physical);
    const delta = authorizedDelta(session, event, physical, owner, material);
    // delta 的额度由 shiftDelta 释放;这里只清空本次交付的准备材料。
    this.discard();
    this.noteDelivered(event.commitSeq);
    return { type: 'delta', sessionId: event.sessionId, commitSeq: event.commitSeq,
      conversationId: event.conversationId, turnId: event.turnId, delta };
  }

  /** Interpret one owed tool item, then release a group whose last one it was. */
  private deliverTool(): ToolEvent {
    const group = this.current;
    if (group === null) throw ENDED;
    // The group's own complete physical records, exactly as its activity item
    // proved them: a tool item never asks with the fixed path's older owner.
    this.qualify(group.owner, group.physical);
    // One item is interpreted only when the caller reaches it: no event array,
    // no lookahead at the next item's fields.
    const event = group.cursor.next().value as ToolEvent;
    this.qualify(group.owner, group.physical);
    if (group.cursor.remaining === 0) this.release();
    return event;
  }

  /** Ask one base read, checking the fixed owner on both sides of the callback. */
  private qualify(owner: unknown, records: ReadonlyMap<string, unknown>): void {
    this.requireOpen();
    if (!sameOwner(owner, this.owner)) throw new ServiceError('forbidden', 403);
    try {
      checkMetadataRead(this.session, records);
    } finally {
      // A return/close/overflow during that callback wins over its outcome.
      this.requireOpen();
    }
  }
}

/** One input observation: one original input at its own fixed versions.

    Registration fixes the physical boundary, the committed owner and the
    drivers that commit carried, and nothing afterwards re-binds them to a
    later current branch, a rewound owner or a newer driving set. Each notice
    re-prepares the input at its own seq from immutable Journal versions — the
    same fixed captures the public read uses — so the delivered view, its
    output and its business details are the ones that commit published.

    A non-interactive input reports a state item only when its public view
    really changes apart from the physical boundary: a new seq inside the same
    committed stage, a request cache revision or an investigation candidate is
    not a business stage. An interactive input reports every state change as a
    snapshot because its delivery state is what its caller watches. An
    interactive notice that committed main-turn messages of the input's bound
    turn delivers them first, in physical order, each authorized over its own
    prefix of the real main history; the same-seq snapshot that clears the
    previous partial follows, even when the view itself is unchanged, and only
    the notice's own changed ids select — history committed before
    registration is never replayed. The terminal states deliver one final
    state item and then the same-seq result before the observation closes;
    blocked stays a recoverable checkpoint. */
class InputObserver extends Observer<InputNotice, WatchInputEvent> implements WatchInputStream {
  private readonly requestId: string;
  private readonly interactive: boolean;
  /** The complete committed owner at registration. */
  private owner: unknown = null;
  /** The last public view this observation reported, without its boundary. */
  private published: Record<string, unknown> | null = null;
  private group: InputGroup | null = null;
  private events: readonly Owed[] = [];
  private ends = false;

  constructor(session: Session, requestId: string, scopeError: ServiceError | null) {
    super(session, scopeError);
    this.requestId = requestId;
    this.interactive = session.channel.kind === 'interactive';
    try {
      // Registration fixes the boundary and the actual drivers without a host
      // callback; the first delivery reports the input at this seq.
      const seq = session.journal.seq;
      this.origin = seq;
      this.owner = ownerOf(session.journal.snapshot({ untilSeq: seq }));
      this.publish({ seq, changedIds: [], driving: drivingRuntime(session) });
    } catch (error) {
      this.finish();
      throw error;
    }
  }

  /** Pin the drivers published with this commit, never the latest ones. */
  protected admit(notice: Committed): InputNotice {
    return { seq: notice.seq, changedIds: [...notice.changedIds], driving: drivingRuntime(this.session) };
  }

  /** A state notice retains no draft body of its own. */
  protected noticeBytes(_notice: InputNotice): number {
    return 0;
  }

  /** Only interactive inputs actually included in that main turn.

      The committed record names the input's bound turn; a queued input that
      the claim has not adopted receives no preview of the running turn, and
      child, summary and ask chunks never pass the main-answer mark. */
  protected acceptsDelta(event: PreviewDelta): boolean {
    if (!this.interactive || !event.mainAnswer) return false;
    const record = this.session.journal.records.get(`input:${this.requestId}`);
    if (!isJsonObject(record) || record.status !== 'included' || record.turnId !== event.turnId) return false;
    return !this.session.journal.records.has(`interrupt:${event.delta.requestRef}:${event.delta.attempt}`);
  }

  protected step(): Step<WatchInputEvent> {
    if (this.events.length > 0) return { event: this.deliver() };
    if (!this.waiting) return 'wait';
    // delta 通知是本地事件,排在已备组之后、下一通知之前按同一队列推进。
    if (this.head()?.kind === 'delta') return this.deliverQueuedDelta(item => this.deliverInputDelta(item));
    this.prepare(this.shift());
    // A notice inside the same committed input state owes no event at all: the
    // caller must not receive an empty item for it.
    return 'retry';
  }

  protected discard(): void {
    this.group = null;
    this.events = [];
    this.ends = false;
    super.discard();
  }

  /** Re-prepare the original input at this notice's complete snapshot. */
  private prepare(notice: InputNotice): void {
    const session = this.session;
    // The complete physical owner of this commit, never the latest records.
    const physical = session.journal.snapshot({ untilSeq: notice.seq });
    const owner = ownerOf(physical);
    const material = new WatchMaterial(session, physical, this);
    let view: InputView | null = null;
    let producers: readonly FactProducer[] = [];
    let history: HistorySnapshot | null = null;
    let failure: ServiceError | undefined;
    if (this.scopeError === null) {
      try {
        ({ view, producers, history } = prepareInput(session, physical, notice.seq, this.requestId, notice.driving, material));
      } catch (error) {
        // Only a service failure is deferred behind the base read; anything
        // else is an observer failure the caller's `next()` reports as such.
        if (!(error instanceof ServiceError)) throw error;
        failure = error;
      }
    }
    // The base read precedes any deferred scope error, capture failure or
    // unknown-input answer.
    this.qualifyRead(owner, physical);
    if (this.scopeError !== null) throw this.scopeError;
    if (failure !== undefined) throw failure;
    // An unknown input and its (absent) original path are the same answer.
    if (view === null || history === null) throw new ServiceError('input-not-found', 404);
    const publicView = publishedView(view);
    // This notice's messages precede its state events; a message is projected
    // only when it is actually delivered, and the state snapshot that follows
    // a delivered message is the one that clears the previous partial.
    const state: { kind: 'snapshot' | 'progress' | 'result' }[] = [];
    if (this.published === null || !sameJson(publicView, this.published)) {
      state.push({ kind: this.published === null || this.interactive ? 'snapshot' : 'progress' });
      this.published = publicView;
    }
    const terminal = TERMINAL.has(view.status);
    if (terminal) state.push({ kind: 'result' });
    const messages = this.selectMessages(notice, view, history, physical);
    const events: Owed[] = [...messages.map(index => ({ kind: 'message' as const, index })), ...state];
    // A committed message still ends with the same-seq snapshot that clears
    // the previous partial, even when the InputView itself is unchanged.
    if (messages.length > 0 && state.length === 0) events.push({ kind: 'snapshot' });
    this.group = { physical, owner, view, material, producers, history };
    this.events = events;
    this.ends = terminal;
    // A new physical seq inside the same committed input state is not a
    // business stage change.
    if (events.length === 0) this.release();
  }

  /** Deliver one owed item, then release the group whose last one it was. */
  private deliver(): WatchInputEvent {
    const group = this.group;
    if (group === null) throw ENDED;
    const owed = this.events[0];
    this.events = this.events.slice(1);
    const event = owed.kind === 'message'
      ? this.deliverMessage(group, owed.index)
      : this.deliverState(group, owed.kind);
    // The item is handed over only now: a queued notice is no boundary.
    this.noteDelivered(group.view.commitSeq);
    if (this.events.length === 0) {
      const ends = this.ends;
      this.release();
      // completed/failed/cancelled/discarded end this observation; blocked
      // remains a recoverable checkpoint.
      if (ends) this.finish();
    }
    return event;
  }

  /** Deliver one state item; the group's own prepared material is re-authorized. */
  private deliverState(group: InputGroup, kind: 'snapshot' | 'progress' | 'result'): WatchInputEvent {
    // Every event of this group re-authorizes the same prepared material; the
    // values themselves stay this group's own copies.
    this.qualifyDelivery(group.owner, group.physical, group.material, group.producers);
    const event: WatchInputEvent = { type: kind, input: clone(group.view) };
    if (this.interactive && kind !== 'result') {
      // 无预览显式 null;清除草稿读当前进程真实持有状态,不取登记时旧值。
      event.partial = this.turnPartial(group.view);
    }
    return event;
  }

  /** The live main-answer draft of this input's turn, re-read per item.

      A draft survives only while its handle is still retained, so the state
      item after the message commit clears it; the draft's material is
      authorized at the current boundary and its copies are charged here. */
  private turnPartial(view: InputView): readonly ContentBlock[] | null {
    if (view.delivery !== 'included') return null;
    const found = turnPreview(this.session, view.turnId);
    if (found === null) return null;
    const session = this.session;
    const physical = session.journal.snapshot();
    const owner = ownerOf(physical);
    const material = new WatchMaterial(session, physical, this);
    this.qualifyRead(owner, physical);
    this.retain(blocksBytes(found.blocks));
    authorizePreview(session, found.requestRef, session.journal.seq, physical, owner, material);
    return session.journal.records.has(`interrupt:${found.requestRef}:${found.attempt}`) ? null : clone(found.blocks);
  }

  /** One main-turn preview chunk for this actually included input. */
  private deliverInputDelta(event: PreviewDelta): WatchInputEvent {
    const session = this.session;
    const physical = session.journal.snapshot({ untilSeq: event.commitSeq });
    const owner = ownerOf(physical);
    const material = new WatchMaterial(session, physical, this);
    this.qualifyRead(owner, physical);
    const prepared = prepareInput(session, physical, event.commitSeq, this.requestId, drivingRuntime(session), material);
    // An unknown input and its (absent) original path are the same answer.
    if (prepared.view === null || prepared.history === null) throw new ServiceError('input-not-found', 404);
    this.qualifyDelivery(owner, physical, material, prepared.producers);
    const delta = authorizedDelta(session, event, physical, owner, material);
    // delta 的额度由 shiftDelta 释放;这里只清空本次交付的准备材料。
    this.discard();
    this.noteDelivered(event.commitSeq);
    return { type: 'delta', input: clone(prepared.view), delta };
  }

  /** Deliver one buffered message with its permitted prefix closure.

      The message's own material is the real main-history prefix up to its
      physical index on this path; the input's prepared producers stay the
      same for the whole notice. A later message's prefix contains only
      earlier physical items — never a later notice or a newer source. */
  private deliverMessage(group: InputGroup, index: number): WatchInputEvent {
    const messages = checkedMessages(this.session, group.history, CONVERSATION_KEY);
    const prefix = messages.filter(message => message.index <= index);
    if (prefix.length === 0 || prefix[prefix.length - 1].index !== index) throw new ServiceError('corrupt-session', 503);
    const producers = [...group.producers, ...group.material.historyProducers(group.history, CONVERSATION_ID, prefix)];
    this.qualifyDelivery(group.owner, group.physical, group.material, producers);
    const message = messageViews(prefix).at(-1) ?? null;
    if (message === null) throw new ServiceError('corrupt-session', 503);
    return { type: 'message', input: clone(group.view), message };
  }

  /** This batch's main-turn messages on the original path's physical order.

      Only the notice's changed ids select messages, so nothing committed
      before registration is replayed. The message must still be this path's
      committed version of its id: the private prefix, a child conversation,
      another turn or a sibling branch is not this input's public main-turn
      history. */
  private selectMessages(notice: InputNotice, view: InputView, history: HistorySnapshot,
    physical: ReadonlyMap<string, unknown>): readonly number[] {
    if (!this.interactive || typeof view.turnId !== 'string') return [];
    const main = history.records.get(CONVERSATION_KEY);
    if (!isJsonObject(main) || typeof main.conversationId !== 'string' || main.conversationId === '') return [];
    const indexes: number[] = [];
    for (const id of notice.changedIds) {
      if (!id.startsWith('message:') || !/^\d+$/.test(id.slice('message:'.length))) continue;
      const position = Number(id.slice('message:'.length));
      const message = history.records.get(id);
      const committed = physical.get(id);
      if (position < 1 || indexes.includes(position) || !isJsonObject(message) || !isJsonObject(committed)
        || message.index !== position || serialize(message) !== serialize(committed)
        || message.turnId !== view.turnId) continue;
      const interrupt = message.kind === 'interrupt';
      if (!interrupt && message.role !== 'user' && message.role !== 'assistant' && message.role !== 'tool') continue;
      if (interrupt && message.role !== 'system') continue;
      indexes.push(position);
    }
    return indexes.sort((left, right) => left - right);
  }

  /** Ask the base read once, after checking the fixed owner. */
  private qualifyRead(owner: unknown, physical: ReadonlyMap<string, unknown>): void {
    this.requireOpen();
    if (!sameOwner(owner, this.owner)) throw new ServiceError('forbidden', 403);
    try {
      checkMetadataRead(this.session, physical);
    } finally {
      // A return/close/overflow during that callback wins over its outcome.
      this.requireOpen();
    }
  }

  /** Recheck one prepared delivery's material, owner and lifecycle.

      A message delivery passes its own prefix closure merged with the input's
      prepared producers; a state delivery passes only the latter. */
  private qualifyDelivery(owner: unknown, physical: ReadonlyMap<string, unknown>, material: FactRead,
    producers: readonly FactProducer[]): void {
    this.requireOpen();
    try {
      if (!sameOwner(owner, this.owner)) throw new ServiceError('forbidden', 403);
      qualifyInputDelivery(this.session, physical, material, producers);
      this.checkMaterial();
    } finally {
      // Consumer close and budget overflow beat the same callback's denial or
      // unknown answer.
      this.requireOpen();
    }
  }
}

/** One delivery's material reader, charged against the body budget.

    It reuses the accepted fact reader unchanged: the same original sources,
    prepared arguments and relay closures are authorized, only the accounting
    of the temporary copies that reader retains is added. Both scopes use it —
    a session activity item for its partials, an input delivery for its own
    material — against the same observation-owned bound. */
type WatchBudget = { requireOpen(): void; retain(bytes: number): void };

class WatchMaterial extends FactRead {
  constructor(session: Session, physical: ReadonlyMap<string, unknown>, private readonly budget: WatchBudget) {
    super(session, physical);
  }

  /** A close, an overflow or a return stops the remaining grants. */
  protected guard(): void {
    this.budget.requireOpen();
  }

  /** Every retained copy is charged once; the observation owns the bound. */
  protected retain(bytes: number): void {
    this.budget.retain(bytes);
  }
}

/** Copy the caller's own scope fields before any authorization can see them.

    The result always names a scope so the caller can pick its observation even
    when the shape is wrong; a shape error is returned instead of thrown, and
    the stream reports it only after its first base read. Reading a declared
    own field can run a getter or Proxy trap, so every field is read here once
    and the caller's object is never consulted again. */
function watchQuery(value: unknown): { scope: WatchScope; error: ServiceError | null } {
  const activity: WatchScope = { kind: 'activity' };
  const invalid = (): ServiceError => new ServiceError('invalid-activity-scope');
  if (value === undefined) return { scope: activity, error: null };
  if (!isJsonObject(value)) return { scope: activity, error: invalid() };
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) return { scope: activity, error: invalid() };
  let requestId: unknown;
  let requested = false;
  let conversationId: string | undefined;
  for (const key of Reflect.ownKeys(value)) {
    if (key !== 'requestId' && key !== 'conversationId') return { scope: activity, error: invalid() };
    const field = value[key];
    // A declared field set to undefined is the same request as omitting it.
    if (field === undefined) continue;
    if (key === 'requestId') {
      requestId = field;
      requested = true;
      continue;
    }
    if (typeof field !== 'string' || field === '') return { scope: activity, error: invalid() };
    conversationId = field;
  }
  // The two scopes are exclusive, whatever else is wrong with the query.
  if (requested && conversationId !== undefined) return { scope: { kind: 'input', requestId: '' }, error: invalid() };
  if (!requested) {
    return { scope: conversationId === undefined ? activity : { kind: 'activity', conversationId }, error: null };
  }
  const scope: WatchScope = { kind: 'input', requestId: typeof requestId === 'string' ? requestId : '' };
  try {
    validateRequestId(requestId);
  } catch (error) {
    if (!(error instanceof ServiceError)) throw error;
    return { scope, error };
  }
  return { scope, error: null };
}

/** The public view of one input without its physical boundary.

    `commitSeq` advances with every commit, so it distinguishes two notices of
    the same business state; every other field is what a caller observes. */
function publishedView(view: InputView): Record<string, unknown> {
  const copy: Record<string, unknown> = { ...view };
  delete copy.commitSeq;
  return copy;
}

/** Compare two published values with the F11 JSON identity.

    A boolean is not a number and `1` is the same number as `1.0`; object key
    sets and array lengths are part of the identity. */
function sameJson(left: unknown, right: unknown): boolean {
  if (typeof left === 'boolean' || typeof right === 'boolean') return typeof left === typeof right && left === right;
  if (typeof left === 'number' && typeof right === 'number') return left === right;
  if (typeof left !== typeof right) return false;
  if (left === null || right === null) return left === right;
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    return left.every((item, at) => sameJson(item, right[at]));
  }
  if (isJsonObject(left) || isJsonObject(right)) {
    if (!isJsonObject(left) || !isJsonObject(right)) return false;
    const keys = Object.keys(left);
    if (keys.length !== Object.keys(right).length) return false;
    return keys.every(key => key in right && sameJson(left[key], right[key]));
  }
  return left === right;
}

/** The owner committed at one physical boundary, as a plain detached value. */
function ownerOf(records: ReadonlyMap<string, unknown>): unknown {
  const record = records.get('session');
  if (!isJsonObject(record) || !isJsonObject(record.owner)
    || typeof record.owner.namespace !== 'string' || typeof record.owner.id !== 'string') {
    throw new ServiceError('corrupt-session', 503);
  }
  return clone(record.owner);
}

/** The two endings this observation owns: both report the delivered boundary. */
function isBoundedCode(code: string): boolean {
  return code === 'slow-observer' || code === 'observation-failed';
}

/** Compare the complete committed owner: a rewritten principal ends the watch. */
function sameOwner(left: unknown, right: unknown): boolean {
  if (!isJsonObject(left) || !isJsonObject(right)) return false;
  const keys = Object.keys(left);
  if (keys.length !== Object.keys(right).length) return false;
  return keys.every(key => key in right && JSON.stringify(left[key]) === JSON.stringify(right[key]));
}

/** This notice's own call records in the batch's original order.

    Only plain ids are read: a supplied ref selects an existing call once, an
    unknown or repeated one is ignored by the cursor, and no deletion is
    synthesized for a call the batch did not change. */
function callRefsOf(changedIds: readonly string[]): readonly string[] {
  const refs: string[] = [];
  for (const id of changedIds) {
    if (id.startsWith(CALL_PREFIX) && id.length > CALL_PREFIX.length) refs.push(id.slice(CALL_PREFIX.length));
  }
  return refs;
}

/** One notice's runtime as this observer's own ordinary copy. */
function copyRuntime(runtime: ActivityRuntime): ActivityRuntime {
  return {
    activeRequests: [...runtime.activeRequests ?? []],
    activeToolCalls: [...runtime.activeToolCalls ?? []],
    activeTurns: [...runtime.activeTurns ?? []],
    partials: [...runtime.partials ?? []],
  };
}

/** Wake the observation owners of one preview update.

    Called from the attempt handle inside the model stream: enqueueing never
    calls users, and any failure here is dropped so the attempt keeps
    streaming — the next chunk's wakeup or the committed partials still carry
    the content, and the sequence numbering exposes the missed chunk. */
export function notifyPreview(session: Session, requestRef: string, attempt: number): void {
  if (session.watchers.size === 0) return;
  let event: PreviewDelta;
  try {
    const observed = session.findAttemptObservation(requestRef, attempt);
    if (observed === undefined || observed.discarded || observed.lastDelta === null) return;
    const records = session.journal.records;
    const request = records.get(`request:${requestRef}`);
    if (!isJsonObject(request)) return;
    const owner = usageOwner(records, requestRef, request);
    const conversationKey = owner.conversationKey ?? null;
    event = {
      commitSeq: session.journal.seq,
      sessionId: session.sessionId,
      conversationId: conversationIdOf(records, conversationKey),
      turnId: owner.turnId ?? null,
      mainAnswer: request.purpose === 'answer' && conversationKey === CONVERSATION_KEY,
      delta: clone(observed.lastDelta),
    };
  } catch {
    return;
  }
  for (const observer of [...session.watchers]) {
    try {
      observer.enqueueDelta(event);
    } catch {
      observer.finish(new ServiceError('observation-failed', 503));
    }
  }
}

/** The main-conversation answer draft one turn still holds, if any.

    Retention is the holding process's live state: the pure partial projection
    binds committed identities, while this lookup decides which handle is
    still qualified to show a draft for the turn. */
function turnPreview(session: Session, turnId: unknown): { requestRef: string; attempt: number; blocks: readonly ContentBlock[] } | null {
  if (typeof turnId !== 'string') return null;
  const records = session.journal.records;
  for (const entry of session.previewObservations()) {
    const preview = entry.observation.preview;
    if (entry.observation.discarded || preview === null || preview.length === 0) continue;
    const request = records.get(`request:${entry.requestRef}`);
    if (!isJsonObject(request) || !isJsonObject(request.owner)) continue;
    if (request.owner.turnId === turnId && request.purpose === 'answer'
      && request.owner.conversationKey === CONVERSATION_KEY) {
      return { requestRef: entry.requestRef, attempt: entry.number, blocks: preview };
    }
  }
  return null;
}

/** The committed conversation id one owner key belongs to, if any. */
function conversationIdOf(records: ReadonlyMap<string, unknown>, conversationKey: string | null): string | null {
  if (conversationKey === null) return null;
  const record = records.get(conversationKey);
  if (!isJsonObject(record) || typeof record.conversationId !== 'string' || record.conversationId === '') {
    throw new ServiceError('corrupt-session', 503);
  }
  return record.conversationId;
}

/** Authorize one queued chunk against its own snapshot, then copy its body. */
function authorizedDelta(session: Session, event: PreviewDelta, physical: ReadonlyMap<string, unknown>,
  owner: unknown, material: FactRead): DeltaBody {
  authorizePreview(session, event.delta.requestRef, event.commitSeq, physical, owner, material);
  return clone(event.delta);
}

/** The UTF-8 body size of one draft's blocks. */
function blocksBytes(blocks: readonly unknown[]): number {
  let bytes = 0;
  for (const block of blocks) {
    if (isJsonObject(block) && typeof block.text === 'string') bytes += Buffer.byteLength(block.text, 'utf8');
  }
  return bytes;
}