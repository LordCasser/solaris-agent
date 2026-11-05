/** WorkflowContext: the public handle one `advance` invocation drives a phase through.

    Stable keys address direct requests and investigations across the whole
    workflow: a completed entry is found back by its key instead of being
    re-created, and a not-yet-terminal investigation is reused. The handle is
    valid only inside its own `advance` invocation, so a saved handle can never
    adopt a later phase's conclusion. */
import type { WorkflowBinding, WorkflowReadOutput } from '../../../definitions/workflowChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import { WORKFLOW_KEY, validKey, withInvestigation, withSaved } from '../../../records/checkpoint.js';
import type { InvestigationEntry } from '../../../records/checkpoint.js';
import { clone, isJsonObject } from '../../../util/json.js';
import { expired } from '../../../util/time.js';
import type { TurnOutcome } from '../../conversation/turn.js';
import { artifactsDirOf, evidenceValue } from '../../tool/evidence.js';
import type { CallRecord } from '../../tool/records.js';
import { chainOf, completedEntry, openInvestigation, resumeCoordination } from './investigation.js';
import type { Investigation } from './investigation.js';
import type { WorkflowPort } from './port.js';
import { sampleDirect } from './request.js';
import { runRound } from './round.js';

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

/** Closed after its own advance returns; a later call is a stale handle. */
export class WorkflowContext {
  private closed = false;
  /** Whether this invocation already persisted a phase result or the terminal. */
  changed = false;

  constructor(private readonly port: WorkflowPort) {}

  /** Reject use outside a live advance of a still-runnable input. */
  private check(): void {
    if (this.closed || this.port.settled()) throw new ServiceError('invalid-workflow-call');
  }

  /** Reject a commit that would cross the round's own deadline or authority.

      A workflow phase or final result may not commit after the host stopped
      the session, the input's deadline passed, or the current authority no
      longer allows execution — a local success must not advance the flow once
      the surrounding decision already settled it. The raised code reaches the
      driver, which maps an unknown authorization to `blocked` rather than to a
      failed flow. A loop round's deadline bounds the whole round, so no phase
      result and no final output may commit after it passed. */
  private admissible(): void {
    this.check();
    if (expired(this.port.deadline())) throw new ServiceError('deadline');
    this.port.check('execute');
  }

  /** Close the handle once its own advance invocation returned. */
  close(): void {
    this.closed = true;
  }

  /** One direct no-tool sample; its text is cached under the stable key.

      The configuration name is resolved before the cache shortcut: a wrong
      name is invalid even when this key already has a saved answer. */
  async request(key: string, configuration: string, material?: string): Promise<string> {
    this.check();
    validKey(key);
    this.port.binding(configuration);
    const cached = this.port.record().requests[key];
    if (cached !== undefined) return cached.text;
    const text = await sampleDirect(this.port, key, configuration, material);
    this.changed = true;
    return text;
  }

  /** Create or reuse the isolated investigation addressed by the stable key. */
  async investigate(key: string, configuration: string, material?: string): Promise<unknown> {
    this.check();
    validKey(key);
    const entry = this.port.record().investigations[key];
    if (entry !== undefined && entry.status === 'completed') {
      this.port.readInvestigation(entry);
      return clone(entry.candidate);
    }
    const binding = this.port.binding(configuration);
    return await this.drive(this.reuseOrOpen(key, binding, material));
  }

  /** Persist one phase result as the next checkpoint revision. */
  save(value: unknown): void {
    this.admissible();
    const record = withSaved(this.port.record(), value);
    this.port.save(record);
    this.changed = true;
  }

  /** Validate the final output, then complete the workflow input. */
  finish(output: unknown): void {
    this.admissible();
    const readOutput: WorkflowReadOutput | undefined = this.port.channel.readOutput;
    const final = readOutput === undefined ? output : this.validate(readOutput, output);
    this.port.complete(final);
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
    this.port.checkTool('read', { name: call.name, arguments: prepared });
    const facts: ToolFacts = { callRef: call.callRef, name: call.name, status: call.status, prepared: clone(prepared) };
    if (call.error !== undefined) facts.error = clone(call.error);
    return facts;
  }

  /** Read one committed call's full evidence value by its callRef. */
  readToolValue(callRef: unknown): unknown {
    this.check();
    const call = this.ownedCall(callRef);
    if (call.evidence === undefined) throw new ServiceError('invalid-workflow-call');
    this.port.checkTool('read', { name: call.name, arguments: preparedValue(this.port, call) });
    return evidenceValue(artifactsDirOf(this.port.journalPath), call.evidence);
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

  /** Adopt the live carrier of an active investigation, else open a fresh one. */
  private reuseOrOpen(key: string, binding: WorkflowBinding, material: string | undefined): Investigation {
    const live = this.port.carrier(key);
    if (live !== undefined) return live;
    const { carrier, changes } = openInvestigation(this.port, binding, key, material ?? '');
    this.port.registerInvestigation(carrier);
    this.port.append(changes);
    return carrier;
  }

  /** Drive the tool loop until its validated end candidate.

      A delegating investigation resumes its suspended waits and consumes
      accepted messages before every round, like an interactive main turn. */
  private async drive(carrier: Investigation): Promise<unknown> {
    const outcome: { candidate?: unknown } = {};
    const settle = (settled: TurnOutcome): void => this.settle(carrier, settled, outcome);
    const chain = chainOf(this.port, carrier, settle);
    while (!this.port.settled() && outcome.candidate === undefined) {
      await resumeCoordination(this.port, carrier);
      if (!(await runRound(this.port, carrier, chain))) break;
    }
    if (outcome.candidate === undefined) throw new ServiceError('invalid-workflow-call');
    return clone(outcome.candidate);
  }

  /** Commit a validated candidate, or map a tool-driven stop onto this input.

      A saved stop already closed this investigation: its committed entry
      wins, and a candidate that raced the terminal is dropped. */
  private settle(carrier: Investigation, settled: TurnOutcome, outcome: { candidate?: unknown }): void {
    if (settled.status === 'completed') {
      if (this.port.settled()) return;
      this.commitCandidate(carrier, settled.output, outcome);
      return;
    }
    if (settled.status === 'blocked') this.port.block(settled.code);
    else if (settled.status === 'failed') this.port.fail(settled.code);
  }

  /** Register the candidate in the checkpoint and drop its live carrier. */
  private commitCandidate(carrier: Investigation, candidate: unknown, outcome: { candidate?: unknown }): void {
    const entry: InvestigationEntry = completedEntry(carrier, clone(candidate));
    this.port.append([{ id: WORKFLOW_KEY, value: withInvestigation(this.port.record(), carrier.key, entry) }]);
    this.port.dropInvestigation(carrier.key);
    outcome.candidate = candidate;
  }
}