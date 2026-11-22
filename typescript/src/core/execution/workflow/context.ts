/** WorkflowContext: the business surface one `advance` invocation drives a phase through.

    Stable keys address direct requests and investigations across the whole
    workflow: a completed entry is found back by its key instead of being
    re-created, and a not-yet-terminal investigation is reused. The handle is
    valid only inside its own `advance` invocation, so a saved handle can never
    adopt a later phase's conclusion.

    Only the calls that advance the business appear here. The invocation's own
    signal, its bounded drain, its close and its changed marker belong to the
    driver in [run.ts](run.ts) and stay on `WorkflowInvocation`. */
import type { WorkflowBinding, WorkflowReadOutput } from '../../../definitions/workflowChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import { WORKFLOW_KEY, validKey, withInvestigation, withSaved } from '../../../records/checkpoint.js';
import type { InvestigationEntry } from '../../../records/checkpoint.js';
import type { Change } from '../../../storage/journal.js';
import { canPersist, clone, isJsonObject, persistableReplacer } from '../../../util/json.js';
import { callLater, expired, millisecondsUntil } from '../../../util/time.js';
import type { Timer } from '../../../util/time.js';
import type { TurnOutcome } from '../../conversation/turn.js';
import { artifactsDirOf, evidenceValue } from '../../tool/evidence.js';
import type { CallRecord } from '../../tool/records.js';
import { chainOf, completedEntry, coordinationCaller, openInvestigation, resumeCoordination } from './investigation.js';
import { consume, pendingFor } from '../../conversation/delegation/message.js';
import type { Investigation } from './investigation.js';
import type { WorkflowPort } from './port.js';
import { invocationPort } from './invocation.js';
import { sampleDirect, stringMaterial } from './request.js';
import { runFrozenRound, runRound } from './round.js';
import type { FrozenAnswer } from '../compaction.js';

/** The committed facts of one investigation tool call the parent flow may read. */
export type ToolFacts = {
  callRef: string;
  name: string;
  status: CallRecord['status'];
  prepared: unknown;
  error?: CallRecord['error'];
};

/** Resolve the producer's persisted prepared snapshot before asking about its resource. */
function preparedValue(port: WorkflowPort, call: CallRecord): unknown {
  const value = call.prepared;
  if (isJsonObject(value) && Object.keys(value).length === 2 && 'preparedRef' in value && 'bytes' in value) {
    if (typeof value.preparedRef !== 'string' || !Number.isSafeInteger(value.bytes) || (value.bytes as number) < 0) {
      throw new ServiceError('corrupt-session', 503);
    }
    return evidenceValue(artifactsDirOf(port.journalPath), { artifactRef: value.preparedRef, bytes: value.bytes as number });
  }
  return value;
}

/** Whether stringify will replace this value by its own `toJSON` before walking it. */
function hasToJSON(value: unknown): boolean {
  return typeof value === 'object' && value !== null && typeof (value as { toJSON?: unknown }).toJSON === 'function';
}

/** One stringify of a host value. `undefined` matches `clone` and fails at parse. */
function spell(value: unknown): unknown {
  return JSON.parse(JSON.stringify(value, persistableReplacer) as string) as unknown;
}

/** Map one materialization failure onto the code Python records for that entry.

    `finish` catches every `TypeError` and `ValueError` from `clone` as
    `invalid-json` (`context.py`). A phase `save` lets that failure propagate,
    and the driver records `internal-error`, except an unpaired surrogate:
    Python's clone keeps the string and the journal then rejects it as
    `invalid-json`. A `RangeError` is the engine refusing a length it cannot
    spell; both entries record `invalid-json` rather than `internal-error`. */
function hostRefusal(finish: boolean, error: unknown): unknown {
  if (error instanceof RangeError) return new ServiceError('invalid-json');
  if (!(error instanceof TypeError)) return error;
  if (finish || error.message === 'unpaired surrogate') return new ServiceError('invalid-json');
  return error;
}

/** Copy one host value into pure JSON, or refuse a value JSON would corrupt.

    `clone` spells `NaN` and `±Infinity` as `null`. `canPersist` judges the raw
    tree first, except a root `toJSON`: that call is the host's spelling and
    must still run once, inside this stringify. The replacer judges a result
    that becomes illegal only there, including a boxed number. A nested `toJSON`
    that already produced a legal value is kept; it is not spelled a second time. */
function hostJson(value: unknown, finish: boolean): unknown {
  const rawOk = hasToJSON(value) || canPersist(value);
  try {
    const spelled = spell(value);
    if (!rawOk && !canPersist(spelled)) throw new TypeError('non-finite number');
    return spelled;
  } catch (error) {
    throw hostRefusal(finish, error);
  }
}

/** The business calls one `advance` invocation may make through its handle. */
export interface WorkflowContext {
  /** One direct no-tool sample; its text is cached under the stable key.

      A second call with the same key while the first is still in flight is
      `invalid-workflow-call`, before the configuration resolves — mirroring
      `investigate`. The configuration name is resolved before the cache
      shortcut: a wrong name is invalid even when this key already has a
      saved answer. */
  request(key: string, configuration: string, material?: string): Promise<string>;
  /** Create or reuse the isolated investigation addressed by the stable key. */
  investigate(key: string, configuration: string, material?: string): Promise<unknown>;
  /** Persist one phase result as the next checkpoint revision. */
  save(value: unknown): void;
  /** Validate the final output, then complete the workflow input. */
  finish(output: unknown): void;
  /** Project one committed tool call of this submission or its inherited fixed prefix. */
  toolFacts(callRef: unknown): ToolFacts;
  /** Read one committed call's full evidence value by its callRef. */
  readToolValue(callRef: unknown): unknown;
}

/** Closed after its own advance returns; a later call is a stale handle. */
export class WorkflowInvocation implements WorkflowContext {
  private closed = false;
  /** Invocation-local driving eligibility only; committed facts stay on the port. */
  private readonly active = new Set<string>();
  /** In-flight direct request keys; a duplicate is refused before any external action.

      Deliberately separate from the investigation set above: a waiting direct
      sample never gates `save`/`finish` or the advance-return verdict, a
      `request` and an `investigate` may share one key string, and every exit
      of `requestOnce` releases the key. Invocation memory only, never persisted. */
  private readonly activeRequests = new Set<string>();
  private readonly requestId: string;
  private readonly port: WorkflowPort;
  private readonly controller = new AbortController();
  private readonly work = new Set<Promise<unknown>>();
  private readonly inputSignal: AbortSignal;
  private readonly relay: () => void;
  private timer: Timer | undefined;
  private closingActive: readonly string[] | undefined;
  /** Whether this invocation already persisted a phase result or the terminal. */
  changed = false;

  constructor(private readonly source: WorkflowPort) {
    this.requestId = source.requestId;
    this.inputSignal = source.signal;
    this.port = invocationPort(source, this.controller.signal, () => this.check(), reason => this.close(reason));
    this.relay = () => this.close('cancelled');
    this.inputSignal.addEventListener('abort', this.relay, { once: true });
    if (this.inputSignal.aborted) this.close('cancelled');
    const deadline = source.deadline();
    if (deadline !== undefined && !this.closed) {
      const remaining = Math.max(0, millisecondsUntil(deadline));
      if (!this.closed) {
        const timer = callLater(remaining, () => this.close('deadline'));
        if (this.closed) timer.cancel(); else this.timer = timer;
      }
    }
  }

  get signal(): AbortSignal { return this.controller.signal; }

  /** Track rejections immediately, including host-detached public calls. */
  private track<T>(promise: Promise<T>): Promise<T> {
    this.work.add(promise);
    void promise.then(() => this.work.delete(promise), () => this.work.delete(promise));
    return promise;
  }

  /** Wait only for this invocation's original work, under the Session stop bound. */
  async drain(): Promise<void> {
    const work: Promise<unknown>[] = [...this.work];
    for (const child of this.source.delegation?.children.values() ?? []) {
      if (child.signal === this.signal && child.drive !== null) work.push(child.drive);
    }
    if (work.length === 0) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([Promise.allSettled(work), new Promise<void>(resolve => { timer = setTimeout(resolve, this.source.stopWait()); })]);
    } finally { clearTimeout(timer); }
  }

  /** Reject use outside a live advance of a still-runnable input. */
  private check(): void {
    if (this.closed || this.controller.signal.aborted || this.source.requestId !== this.requestId || this.source.settled()) throw new ServiceError(this.controller.signal.reason === 'deadline' ? 'deadline' : 'invalid-workflow-call');
  }

  /** Reject a commit that would cross the round's own deadline or authority.

      A workflow phase or final result may not commit after the host stopped
      the session, the input's deadline passed, or the current authority no
      longer allows execution — a local success must not advance the flow once
      the surrounding decision already settled it. The raised code reaches the
      driver, which maps an unknown authorization to `blocked` rather than to a
      failed flow. The admitted input's deadline bounds the whole input, so no
      phase result and no final output may commit after it passed. */
  private admissible(): void {
    this.check();
    if (this.active.size > 0) throw new ServiceError('invalid-workflow-call');
    if (expired(this.port.deadline())) throw new ServiceError('deadline');
    this.port.check('execute');
  }

  /** Final invocation gate, called after all staging callbacks at the append. */
  private qualifyPhase(): void {
    const pastDeadline = expired(this.port.deadline());
    // The deadline clock is a host callback too; read live eligibility after it.
    this.check();
    if (this.port.signal.aborted) throw new ServiceError('invalid-workflow-call');
    if (pastDeadline) throw new ServiceError('deadline');
    if (this.active.size > 0) throw new ServiceError('invalid-workflow-call');
  }

  /** Close the handle once its own advance invocation returned. */
  close(reason = 'invalid-workflow-call'): readonly string[] {
    if (this.closingActive !== undefined) return this.closingActive;
    this.closingActive = [...this.active];
    this.closed = true;
    this.timer?.cancel();
    this.inputSignal.removeEventListener('abort', this.relay);
    this.controller.abort(reason);
    return this.closingActive;
  }

  /** One direct no-tool sample; its text is cached under the stable key.

      A second call with the same key while the first is still in flight is
      `invalid-workflow-call`, before the configuration resolves — mirroring
      `investigate`. The configuration name is resolved before the cache
      shortcut: a wrong name is invalid even when this key already has a
      saved answer. */
  request(key: string, configuration: string, material?: string): Promise<string> {
    return this.track(this.requestOnce(key, configuration, material));
  }

  private async requestOnce(key: string, configuration: string, material?: string): Promise<string> {
    this.check();
    validKey(key);
    // Check-then-add stays synchronous: no await may open a window in which a
    // second host call with the same key also passes as the first.
    if (this.activeRequests.has(key)) throw new ServiceError('invalid-workflow-call');
    this.activeRequests.add(key);
    try {
      this.port.binding(configuration);
      const cached = this.port.record().requests[key];
      if (cached !== undefined) return cached.text;
      const text = await sampleDirect(this.port, key, configuration, material);
      this.check();
      this.changed = true;
      return text;
    } finally {
      this.activeRequests.delete(key);
    }
  }

  /** Create or reuse the isolated investigation addressed by the stable key. */
  investigate(key: string, configuration: string, material?: string): Promise<unknown> {
    return this.track(this.investigateKey(key, configuration, material));
  }

  private async investigateKey(key: string, configuration: string, material?: string): Promise<unknown> {
    this.check();
    validKey(key);
    if (this.active.has(key)) throw new ServiceError('invalid-workflow-call');
    this.active.add(key);
    try {
      const entry = this.port.record().investigations[key];
      if (entry !== undefined && entry.status === 'completed') {
        this.port.readInvestigation(entry);
        return clone(entry.candidate);
      }
      const binding = this.port.binding(configuration);
      return await this.drive(this.reuseOrOpen(key, binding, material));
    } finally {
      this.active.delete(key);
    }
  }

  /** Persist one phase result as the next checkpoint revision. */
  save(value: unknown): void {
    this.admissible();
    const prepared = hostJson(value, false);
    this.port.save(latest => withSaved(latest, prepared), () => this.qualifyPhase());
    this.changed = true;
  }

  /** Validate the final output, then complete the workflow input. */
  finish(output: unknown): void {
    this.admissible();
    const readOutput: WorkflowReadOutput | undefined = this.port.channel.readOutput;
    const final = hostJson(readOutput === undefined ? output : this.validate(readOutput, output), true);
    this.port.complete(final, () => this.qualifyPhase());
    this.changed = true;
  }

  /** Project one committed tool call of this submission or its inherited fixed prefix.

      The session port locates the original call and its owning turn before
      any authorization. The producing tool and original prepared resource
      carry the same sources as an ordinary committed fact read. */
  toolFacts(callRef: unknown): ToolFacts {
    this.check();
    const call = this.ownedCall(callRef);
    const prepared = preparedValue(this.port, call);
    this.authorizeSavedRead(call, prepared);
    const facts: ToolFacts = { callRef: call.callRef, name: call.name, status: call.status, prepared: clone(prepared) };
    if (call.error !== undefined) facts.error = clone(call.error);
    return facts;
  }

  /** Read one committed call's full evidence value by its callRef. */
  readToolValue(callRef: unknown): unknown {
    this.check();
    const call = this.ownedCall(callRef);
    if (call.evidence === undefined) throw new ServiceError('invalid-workflow-call');
    const prepared = preparedValue(this.port, call);
    this.authorizeSavedRead(call, prepared);
    return evidenceValue(artifactsDirOf(this.port.journalPath), call.evidence);
  }

  /** Re-read one saved call. Directory and skill receipts carry delivered sources on the record. */
  private authorizeSavedRead(call: CallRecord, prepared: unknown): void {
    if ((call.name === 'search_tools' || call.name === 'search_skills' || call.name === 'load_skill') && call.sources !== undefined) {
      const decision = this.port.toolDecision('read', { name: call.name, arguments: prepared }, call.sources);
      if (decision === true) return;
      if (decision === false) throw new ServiceError('forbidden', 403);
      throw new ServiceError('authorization-unavailable', 503);
    }
    const extra = call.sources?.filter(source => source.startsWith('skill:'));
    this.port.checkTool('read', { name: call.name, arguments: prepared }, extra !== undefined && extra.length > 0 ? extra : undefined);
  }

  /** Session owns current and inherited tree selection; unknown calls raise zero auth. */
  private ownedCall(callRef: unknown): CallRecord {
    const call = this.port.call(callRef);
    if (call === undefined) throw new ServiceError('invalid-workflow-call');
    return call;
  }

  /** Apply the declared output validator; a host error is a stable invalid-output. */
  private validate(readOutput: WorkflowReadOutput, output: unknown): unknown {
    try {
      return readOutput(output, clone(this.port.record().state));
    } catch (error) {
      if (error instanceof ServiceError) throw error;
      throw new ServiceError('invalid-output');
    }
  }

  /** Adopt the live carrier of an active investigation, else open a fresh one.

      A completed cache and a live carrier never read this material. A missing
      end schema is still that configuration's own refusal. Only a new
      investigation judges the slot, and it does so before the opening batch
      exists: a non-string is `invalid-input` and is not written. */
  private reuseOrOpen(key: string, binding: WorkflowBinding, material: string | undefined): Investigation {
    const live = this.port.carrier(key);
    if (live !== undefined) return live;
    if (binding.configuration.end === undefined) throw new ServiceError('missing-end-schema');
    stringMaterial(material);
    const { carrier, changes } = openInvestigation(this.port, binding, key, material ?? '');
    this.check();
    this.port.append(changes);
    this.port.registerInvestigation(carrier);
    return carrier;
  }

  /** Drive the tool loop until its validated end candidate.

      A delegating investigation resumes its suspended waits and consumes
      accepted messages before every round, like an interactive main turn.

      `resume` is the replacement a compaction adopted before the interruption:
      it is this investigation's next round on the same conversation and turn,
      so the drive continues it as frozen instead of rebuilding the checkpoint
      or sampling the answer again; only the rounds after its result build
      requests. */
  private async drive(carrier: Investigation, resume?: FrozenAnswer): Promise<unknown> {
    const outcome: { candidate?: unknown } = {};
    const settle = (settled: TurnOutcome, extra?: readonly Change[]): boolean | void => this.settle(carrier, settled, outcome, extra);
    const chain = chainOf(this.port, carrier, settle);
    let frozen = resume;
    while (!this.port.settled() && outcome.candidate === undefined) {
      await resumeCoordination(this.port, carrier);
      const position = frozen;
      frozen = undefined;
      const continued = position === undefined
        ? await runRound(this.port, carrier, chain)
        : await runFrozenRound(this.port, carrier, chain, position);
      if (!continued) break;
    }
    if (outcome.candidate === undefined) throw new ServiceError('invalid-workflow-call');
    return clone(outcome.candidate);
  }

  /** Continue one active investigation from a replacement adopted before the interruption.

      The position belongs to this investigation's own conversation and turn, so
      the drive above takes it as the next round and its end candidate commits
      into the same checkpoint entry; the workflow advance then resumes from
      that entry like it does for any completed investigation. The key is held
      as this invocation's active work, exactly as `investigate` holds the one it
      opened, so the candidate commit reads the same live ownership. */
  async continueInvestigation(carrier: Investigation, position?: FrozenAnswer): Promise<void> {
    this.check();
    if (this.active.has(carrier.key)) throw new ServiceError('invalid-workflow-call');
    this.active.add(carrier.key);
    try {
      await this.drive(carrier, position);
    } finally {
      this.active.delete(carrier.key);
    }
  }

  /** Commit a validated candidate, or map a tool-driven stop onto this input.

      A saved stop already closed this investigation: its committed entry
      wins, and a candidate that raced the terminal is dropped. */
  private settle(carrier: Investigation, settled: TurnOutcome, outcome: { candidate?: unknown }, extra: readonly Change[] = []): boolean | void {
    if (settled.status === 'completed') {
      if (this.port.settled()) return;
      return this.commitCandidate(carrier, settled.output, outcome, extra);
    }
    if (settled.status === 'blocked') this.port.block(settled.code);
    else if (settled.status === 'failed') this.port.fail(settled.code, settled.details);
  }

  /** Register the candidate in the checkpoint and drop its live carrier. */
  private commitCandidate(carrier: Investigation, candidate: unknown, outcome: { candidate?: unknown }, extra: readonly Change[]): boolean {
    const entry: InvestigationEntry = completedEntry(carrier, clone(candidate));
    // The deadline clock can reenter the host. Check live ownership only after
    // it returns, immediately before choosing the material or candidate batch.
    if (expired(this.port.deadline())) throw new ServiceError('deadline');
    this.check();
    if (this.port.signal.aborted || (this.port.delegation?.closing ?? false)) throw new ServiceError('cancelled');
    const current = this.port.record();
    const active = current.investigations[carrier.key];
    if (!this.active.has(carrier.key) || this.port.carrier(carrier.key) !== carrier || active?.status !== 'active' || active.conversationKey !== carrier.conversation.key) {
      throw new ServiceError('invalid-workflow-call');
    }
    const state = this.port.delegation;
    if (state !== null) {
      const caller = coordinationCaller(state, this.port, carrier);
      if (pendingFor(state, caller).length > 0) {
        // Material defers this candidate, but the admitted end must be paired
        // before consume allocates the following physical message positions.
        this.port.append(extra);
        consume(state, caller);
        return false;
      }
    }
    this.port.append([...extra, { id: WORKFLOW_KEY, value: withInvestigation(current, carrier.key, entry) }]);
    this.port.dropInvestigation(carrier.key);
    outcome.candidate = candidate;
    return true;
  }
}