/** Process-local observation of one exact registered model attempt. */
import { millisecondsUntil } from '../../util/time.js';
import { ModelError } from '../../errors/modelError.js';
import type { ContentBlock, ModelEvent, Usage, UsageField } from '../../llm/types.js';

export type Observation = { usage: Usage; finalFields: Set<UsageField> };
export type ObservationReport = { usage?: Usage; finalFields?: readonly UsageField[] };

/** The payload one preview wakeup carries; block identity is this attempt's own.

    `sequence` counts this attempt's accepted chunks from 1, and `blockIndex`
    is the position the chunk folded into. A consumer keys retention and
    ordering on `(requestRef, attempt)`, never on a turn: every main round
    owns its own requestRef, and only the summary path retries the same one. */
export type DeltaBody = {
  requestRef: string;
  attempt: number;
  kind: ContentBlock['type'];
  blockIndex: number;
  text: string;
  sequence: number;
};

/** The protocol chunk kinds a preview folds; any other known field fails. */
const DELTA_KINDS: ReadonlySet<string> = new Set(['text', 'reasoning']);

/** Owned by Session; a dispatch may fold only while its wait is active.

    The same handle accumulates the real preview while its protocol stream is
    open: folded delta chunks keep kind, block index, the chunk text and an
    attempt-scoped sequence that starts at 1. Merging never crosses attempts
    because every attempt binds its own handle. A sealed or discarded handle
    ignores late events, so a late stream can neither rewrite frozen usage nor
    reactivate a dropped draft. */
export class AttemptObservation {
  private readonly observed: Observation = { usage: {}, finalFields: new Set() };
  private frozen: Observation | undefined;
  private active = false;
  private controller?: AbortController;
  private stream?: Promise<unknown>;

  trackStream(stream: Promise<unknown>): void {
    this.stream = stream;
    void stream.then(() => { this.stream = undefined; }, () => { this.stream = undefined; });
  }

  /** A stopped turn can end this wait immediately; the sealed stream cannot publish. */
  async drain(signal: AbortSignal, timeoutMs: number): Promise<void> {
    if (this.stream === undefined || signal.aborted) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    const wake = (): void => resolve();
    const timer = setTimeout(wake, timeoutMs);
    signal.addEventListener('abort', wake, { once: true });
    try { await Promise.race([this.stream.catch(() => undefined), promise]); }
    finally { clearTimeout(timer); signal.removeEventListener('abort', wake); this.stream = undefined; }
  }
  private didStart = false;
  get started(): boolean { return this.didStart; }

  private draining = false;
  /** Revoke business output at commit; independent usage reports can still arrive during drain. */
  invalidate(): void {
    this.draining = true;
    this.active = false;
    this.discard();
  }

  interrupt(): void { this.controller?.abort(); }
  /** The Session identity this handle reports; absent until it is bound. */
  private reference: string | null = null;
  private attempt: number | null = null;
  /** The owner's local wakeup; enqueueing never calls users. */
  private notify: (() => void) | null = null;
  private blocks: ContentBlock[] | null = null;
  private sequence = 0;
  private last: DeltaBody | null = null;
  /** A retained conversation answer keeps its draft until the message commits. */
  retained = false;
  /** A discarded handle never folds or shows again. */
  discarded = false;

  /** Read-only local dispatch liveness; never starts an observation. */
  get isActive(): boolean { return this.active; }

  /** An exact registered attempt permits one send, including overlapping waits. */
  start(controller?: AbortController): boolean {
    if (this.didStart || this.frozen !== undefined) return false;
    this.controller = controller;
    this.didStart = true;
    this.active = true;
    return true;
  }
  private deadlineTimer?: NodeJS.Timeout;
  tightenDeadline(deadlineAt: string): void {
    if (!this.active || this.controller === undefined) return;
    clearTimeout(this.deadlineTimer);
    this.deadlineTimer = setTimeout(() => this.controller?.abort('deadline'), Math.max(0, millisecondsUntil(deadlineAt)));
  }

  finish(): void {
    this.active = false;
    this.controller = undefined;
    clearTimeout(this.deadlineTimer);
  }

  observe(report: ObservationReport): void {
    if ((!this.active && !this.draining) || this.frozen !== undefined) return;
    if (report.usage !== undefined) Object.assign(this.observed.usage, report.usage);
    for (const field of report.finalFields ?? []) this.observed.finalFields.add(field);
  }

  snapshot(): Observation {
    const value = this.frozen ?? this.observed;
    return { usage: { ...value.usage }, finalFields: new Set(value.finalFields) };
  }

  /** Only a successful terminal append seals this process-local observation. */
  seal(): void {
    this.draining = false;
    this.frozen ??= this.snapshot();
    this.active = false;
  }

  /** Attach the Session identity and its local wakeup to this handle. */
  bindPreview(requestRef: string, attempt: number, notify: () => void): void {
    this.reference = requestRef;
    this.attempt = attempt;
    this.notify = notify;
  }

  /** The accumulated draft blocks, or null before the first delta. */
  get preview(): readonly ContentBlock[] | null { return this.blocks; }

  /** The last accepted chunk, the payload one local wakeup carries. */
  get lastDelta(): DeltaBody | null { return this.last; }

  /** Fold one protocol chunk into the preview; invalid fields fail the stream.

      A missing `blockIndex` merges into the previous block only while the
      kind continues; a kind switch opens a new block, and nothing merges
      across attempts because each attempt binds its own handle. An explicit
      index appends at the end, extends a trailing same-kind block, and fails
      for anything else — an earlier block, a kind mismatch or a hole, and a
      value that is not an integer. Opaque event fields are never shown. */
  observeDelta(event: Extract<ModelEvent, { type: 'delta' }>): void {
    if (this.frozen !== undefined || this.discarded) return;
    const kind = event.kind;
    const text = event.text;
    if (typeof kind !== 'string' || !DELTA_KINDS.has(kind) || typeof text !== 'string' || text === '') {
      throw new ModelError('invalid-stream');
    }
    const blocks = this.blocks ?? [];
    const index = event.blockIndex;
    let at: number;
    if (index === undefined || index === null) {
      // 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块。
      at = blocks.length > 0 && blocks[blocks.length - 1].type === kind ? blocks.length - 1 : blocks.length;
    } else if (typeof index !== 'number' || !Number.isInteger(index)) {
      // A boolean, a float or a non-finite value is not an index.
      throw new ModelError('invalid-stream');
    } else {
      at = index;
    }
    if (at === blocks.length) {
      blocks.push({ type: kind, text });
    } else if (at === blocks.length - 1 && blocks[at].type === kind) {
      blocks[at] = { type: kind, text: blocks[at].text + text };
    } else {
      throw new ModelError('invalid-stream');
    }
    this.blocks = blocks;
    this.sequence += 1;
    this.last = {
      requestRef: this.reference ?? '',
      attempt: this.attempt ?? 0,
      kind: kind as ContentBlock['type'],
      blockIndex: at,
      text,
      sequence: this.sequence,
    };
    this.notify?.();
  }

  /** Drop the draft; a discarded handle never folds or shows again. */
  discard(): void {
    this.discarded = true;
    this.retained = false;
    this.blocks = null;
    this.last = null;
  }
}

/** A thin internal port; no Session or Journal dependency reaches model. */
export type ObservationPort = {
  attemptObservation?(requestRef: string, number: number): AttemptObservation | undefined;
};
