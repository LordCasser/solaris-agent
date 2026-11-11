/** Shared quotas for one external submission and its whole tree.

    A channel that opens `configuration.limits.maxModelCalls` or
    `maxToolCalls` fixes that integer on each admitted input. The value is
    one budget for the input and every descendant: root samples,
    investigations, delegated children, asks and compaction summaries. Counts
    are read from committed request and ToolCall records. This module does
    not keep a second ledger.

    The check and the append that freezes a new logical request share one
    synchronous call, so two children cannot both pass a stale remainder.
    Further attempts of an already frozen request, and a compaction
    replacement (`replaces`), are not new logical model calls. Cancelling a
    child leaves the committed facts in place, so that spend is not refunded.

    When the input's selection does not fix a limit, callers keep the existing
    per-conversation ceilings (`model-limit` / `tool-limit`). Those host
    ceilings stay in force beside a shared quota. */
import { ServiceError } from '../../errors/serviceError.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';

export const MODEL_CODE = 'model-call-limit';
export const TOOL_CODE = 'tool-call-limit';

/** What one external input's shared quota can read and commit.

    `append` and the ceiling check run on the caller's stack. This module
    never waits, so a sibling cannot observe a stale remainder between them. */
export type TreeLedger = {
  readonly records: ReadonlyMap<string, unknown>;
  settled(requestId: string): boolean;
  /** The admitted input, including its stamped selection. */
  input(requestId: string): unknown;
  hasSubmission(requestId: string): boolean;
  append(changes: readonly Change[]): void;
  fail(requestId: string, code: string): void;
};

export type TreeAdmission = 'execute' | 'settled' | 'over';

/** Distinct frozen logical requests owned by one external submission.

    A replacement is the same logical call as the request it replaces.
    Attempt records are not requests, so a transport retry does not add one. */
export function logicalModelCalls(records: ReadonlyMap<string, unknown>, submissionId: string): number {
  let count = 0;
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isJsonObject(value) || value.replaces) continue;
    const owner = value.owner;
    if (isJsonObject(owner) && owner.submissionId === submissionId) count += 1;
  }
  return count;
}

/** Distinct ToolCalls admitted for one external submission.

    System tools, `end` and not-executed calls all count. One call reference
    is one logical call, however many times its record is revised. */
export function logicalToolCalls(records: ReadonlyMap<string, unknown>, submissionId: string): number {
  let count = 0;
  for (const [id, value] of records) {
    if (id.startsWith('call:') && isJsonObject(value) && value.requestId === submissionId) count += 1;
  }
  return count;
}

/** Freeze one new logical request, or fail the input without writing it.

    `changes` may also revise an existing request in the same commit, as the
    compaction marker does. Revisions and `replaces` rows are not new logical
    calls. The quota read and the append do not wait. */
export function commitModelRequest(ledger: TreeLedger, requestId: string, changes: readonly Change[]): boolean {
  if (ledger.settled(requestId)) return false;
  const fresh = freshModelChanges(ledger.records, changes);
  const ceiling = ceilingOf(ledger, requestId, 'maxModelCalls');
  if (ceiling !== undefined && fresh > 0 && logicalModelCalls(ledger.records, requestId) + fresh > ceiling) {
    failTree(ledger, requestId, MODEL_CODE);
    return false;
  }
  ledger.append(changes);
  return true;
}

/** `execute`, `settled` or `over` for one not-yet-running batch.

    `over` means the shared quota cannot fit every new call reference. The
    caller saves those calls as not-executed and fails the input. An already
    settled input returns `settled` and must not gain a new stop. */
export function admitToolBatch(ledger: TreeLedger, requestId: string, calls: readonly { readonly callRef?: unknown }[]): TreeAdmission {
  if (ledger.settled(requestId)) return 'settled';
  const ceiling = ceilingOf(ledger, requestId, 'maxToolCalls');
  if (ceiling === undefined) return 'execute';
  if (projectedTools(ledger.records, requestId, calls) > ceiling) return 'over';
  return 'execute';
}

/** The shared tool quota fixed on this input, or undefined when it is unset. */
export function toolCeiling(ledger: TreeLedger, requestId: string): number | undefined {
  if (ledger.settled(requestId)) return undefined;
  return ceilingOf(ledger, requestId, 'maxToolCalls');
}

/** Fail the external input unless a stop reason is already saved. */
export function failTree(ledger: TreeLedger, requestId: string, code: string): void {
  if (ledger.settled(requestId)) return;
  if (!isJsonObject(ledger.input(requestId))) throw new ServiceError('corrupt-session', 503);
  if (!ledger.hasSubmission(requestId)) throw new ServiceError(code);
  ledger.fail(requestId, code);
}

/** One limit copied onto an input, or undefined when that input did not fix it. */
function ceilingOf(ledger: TreeLedger, requestId: string, name: string): number | undefined {
  const record = ledger.input(requestId);
  if (!isJsonObject(record)) return undefined;
  const selection = record.selection;
  if (!isJsonObject(selection)) return undefined;
  const limits = selection.limits;
  if (!isJsonObject(limits) || !(name in limits)) return undefined;
  const value = limits[name];
  return typeof value === 'number' ? value : undefined;
}

/** New call references in this batch, plus the calls this input already owns. */
function projectedTools(records: ReadonlyMap<string, unknown>, requestId: string, calls: readonly { readonly callRef?: unknown }[]): number {
  const seen = new Set<string>();
  for (const id of records.keys()) {
    if (id.startsWith('call:')) seen.add(id.slice('call:'.length));
  }
  let extra = 0;
  for (const call of calls) {
    const ref = call.callRef;
    if (typeof ref !== 'string' || seen.has(ref)) continue;
    seen.add(ref);
    extra += 1;
  }
  return logicalToolCalls(records, requestId) + extra;
}

/** Request rows this commit would freeze for the first time. */
function freshModelChanges(records: ReadonlyMap<string, unknown>, changes: readonly Change[]): number {
  let fresh = 0;
  for (const change of changes) {
    if (!change.id.startsWith('request:') || records.has(change.id)) continue;
    if (isJsonObject(change.value) && change.value.replaces) continue;
    fresh += 1;
  }
  return fresh;
}
