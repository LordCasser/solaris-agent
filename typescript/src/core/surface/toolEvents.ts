/** Lazy tool metadata from one fixed records path and ordinary local activity.

    Session owns capture, current authorization, notifications and lifecycle.
    This cursor only interprets original identities and saved scalar fields: it
    reads no artifact, parses no arguments and never copies or serializes a tool
    body. One event is interpreted when it is actually delivered, so a watch
    owner can release a whole notification after its last delivery — including
    an empty initial set — without looking ahead at another event's fields. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import { digestOf } from '../tool/evidence.js';
import { visibleTurnBindings } from './activity.js';
import type { TurnBinding } from './activity.js';
import { activeCalls, nameOf, pairedCalls, statusOf, turnIdOf } from './facts.js';
import type { CallFields, FactsRuntime, PairCall, ToolFactStatus } from './facts.js';

const CALL_PREFIX = 'call:';
/** The writer's committed call statuses; any other saved value is damage. */
const CALL_STATUSES: readonly string[] = ['running', 'succeeded', 'failed', 'not-executed', 'backgrounded'];
const SHA256 = /^[0-9a-f]{64}$/;
/** The writer's persisted form of oversized raw arguments: an address, not the text. */
const ARGUMENTS_MARKER = /^\{"argumentsRef":"[0-9a-f]{64}","bytes":(?:0|[1-9][0-9]*)\}$/;
/** A saved instant: the writer's ISO-8601 form with an explicit zone. */
const INSTANT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

/** One saved call: the fields tool metadata reads, uninterpreted until reached. */
type SavedCall = CallFields & {
  readonly requestId?: unknown;
  readonly rawArguments?: unknown;
  readonly argsDigest?: unknown;
  readonly startedAt?: unknown;
  readonly finishedAt?: unknown;
};

/** One delivered tool metadata event: original identity and no tool body. */
export type ToolEvent = {
  type: 'tool';
  sessionId: string;
  commitSeq: number;
  conversationId: string;
  turnId: string;
  callRef: string;
  name: string;
  status: ToolFactStatus;
  startedAt: string | null;
  finishedAt: string | null;
  argsDigest: string | null;
};

export type ToolEventOptions = {
  runtime?: FactsRuntime;
  conversationId?: string;
  callRefs?: readonly string[];
};

/** One fixed projection; `remaining` is exact before and after each delivery. */
export type ToolEventCursor = IterableIterator<ToolEvent> & { readonly remaining: number };

/** One call of the fixed path beside the owner that already proved it. */
type SelectedCall = {
  readonly ref: string;
  readonly call: SavedCall;
  readonly turnId: string;
  readonly conversationId: string;
};

/** Yield the fixed eleven-field events of one scope in original or supplied order.

    A selected call is interpreted only when the caller reaches it. Global
    frozen ownership and lifecycle bindings are checked first, so laziness
    cannot hide damaged identities. Supplied refs select existing calls once,
    without a cache or a synthetic deletion event; an unknown conversation
    remains a scope error. */
export function toolEventCursor(records: ReadonlyMap<string, unknown>, commitSeq: number, options?: ToolEventOptions): ToolEventCursor {
  return new Cursor(records, commitSeq, options);
}

/** One fixed projection with scalar selection and an exact remaining count.

    The watch owner releases a notification after its last delivery without
    checking another event first. Only this surface owner resolves tool
    identity and scope; Session never sees a second copy of the facts. */
class Cursor implements ToolEventCursor {
  private readonly sessionId: string;
  private readonly bindings: ReadonlyMap<string, TurnBinding>;
  private readonly calls: ReadonlyMap<string, SelectedCall>;
  private readonly active: ReadonlySet<string>;
  private readonly completed = new Map<string, ReadonlySet<string>>();
  private readonly selected: readonly SelectedCall[];
  private position = 0;

  constructor(private readonly records: ReadonlyMap<string, unknown>, private readonly commitSeq: number, options?: ToolEventOptions) {
    if (options !== undefined && !isJsonObject(options)) throw new ServiceError('invalid-activity-scope', 400);
    const conversationId = options?.conversationId;
    if (conversationId !== undefined && (typeof conversationId !== 'string' || conversationId === '')) {
      throw new ServiceError('invalid-activity-scope', 400);
    }
    const refs = options?.callRefs;
    if (refs !== undefined && (!Array.isArray(refs) || refs.some(ref => typeof ref !== 'string' || ref === ''))) {
      throw new ServiceError('invalid-input', 400);
    }
    this.active = activeCalls(options?.runtime);
    const { sessionId, bindings, visible } = visibleTurnBindings(records);
    this.sessionId = sessionId;
    this.bindings = bindings;
    if (conversationId !== undefined && !visible.has(conversationId)) throw new ServiceError('conversation-not-found', 404);
    this.calls = this.ownedCalls();
    this.selected = this.selection(refs, conversationId, visible);
  }

  get remaining(): number {
    return this.selected.length - this.position;
  }

  [Symbol.iterator](): ToolEventCursor {
    return this;
  }

  next(): IteratorResult<ToolEvent> {
    if (this.position >= this.selected.length) return { done: true, value: undefined };
    const item = this.selected[this.position];
    const event: ToolEvent = {
      type: 'tool',
      sessionId: this.sessionId,
      commitSeq: this.commitSeq,
      conversationId: item.conversationId,
      turnId: item.turnId,
      callRef: item.ref,
      name: nameOf(item.call),
      status: this.status(item.call, item.turnId),
      startedAt: savedTime(item.call, 'startedAt'),
      finishedAt: savedTime(item.call, 'finishedAt'),
      argsDigest: savedDigest(item.call),
    };
    this.position += 1;
    return { done: false, value: event };
  }

  /** Every committed call must agree with its original frozen turn/input owner. */
  private ownedCalls(): ReadonlyMap<string, SelectedCall> {
    const calls = new Map<string, SelectedCall>();
    for (const [key, value] of this.records) {
      if (!key.startsWith(CALL_PREFIX)) continue;
      const ref = key.slice(CALL_PREFIX.length);
      if (ref === '' || !isJsonObject(value) || value.callRef !== ref) throw corrupt();
      const call = value as SavedCall;
      const turnId = turnIdOf(call);
      const binding = this.bindings.get(turnId);
      if (binding === undefined || call.requestId !== binding.submissionId) throw corrupt();
      calls.set(ref, { ref, call, turnId, conversationId: binding.conversationId });
    }
    return calls;
  }

  /** Original first-insertion call order, or the supplied refs in their own order. */
  private selection(refs: readonly string[] | undefined, conversationId: string | undefined, visible: ReadonlySet<string>): readonly SelectedCall[] {
    const shown = (call: SelectedCall): boolean => visible.has(call.conversationId)
      && (conversationId === undefined || call.conversationId === conversationId);
    if (refs === undefined) return [...this.calls.values()].filter(shown);
    const selected: SelectedCall[] = [];
    const seen = new Set<string>();
    for (const ref of refs) {
      const call = this.calls.get(ref);
      if (call === undefined || seen.has(ref) || !shown(call)) continue;
      seen.add(ref);
      selected.push(call);
    }
    return selected;
  }

  /** The shared fact rule; pairing is interpreted once per original turn. */
  private status(call: SavedCall, turnId: string): ToolFactStatus {
    if (typeof call.status !== 'string' || !CALL_STATUSES.includes(call.status)) throw corrupt();
    return statusOf(call, this.active, this.completedIn(turnId));
  }

  /** Success needs this call's own declaration and a later successful receipt. */
  private completedIn(turnId: string): ReadonlySet<string> {
    const known = this.completed.get(turnId);
    if (known !== undefined) return known;
    const pairs: PairCall[] = [...this.calls.values()]
      .filter(call => call.turnId === turnId)
      .map(call => ({ call: call.call, conversationId: call.conversationId }));
    const completed = pairedCalls(this.records, pairs);
    this.completed.set(turnId, completed);
    return completed;
  }
}

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** The saved instant as written, or null: never the clock, never inferred. */
function savedTime(call: SavedCall, field: 'startedAt' | 'finishedAt'): string | null {
  const value = call[field];
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string' || !INSTANT.test(value) || !Number.isFinite(Date.parse(value))) throw corrupt();
  return value;
}

/** The original arguments digest, or null when the original text was not saved.

    A saved digest is reused only in its strict stored form. Otherwise the saved
    raw text is hashed as UTF-8 without parsing it. The writer's `argumentsRef`
    marker names an artifact only — never the original text — so it yields null
    instead of a digest of the marker or of serialized business arguments. */
function savedDigest(call: SavedCall): string | null {
  if (Object.hasOwn(call, 'argsDigest')) {
    const saved = call.argsDigest;
    if (typeof saved !== 'string' || !SHA256.test(saved)) throw corrupt();
    return saved;
  }
  const raw = call.rawArguments;
  if (typeof raw !== 'string' || ARGUMENTS_MARKER.test(raw)) return null;
  const bytes = Buffer.from(raw, 'utf8');
  if (bytes.toString('utf8') !== raw) throw corrupt();
  return digestOf(raw);
}
