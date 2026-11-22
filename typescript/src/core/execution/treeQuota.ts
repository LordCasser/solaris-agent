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
    ceilings stay in force beside a shared quota, so this module owns both
    readers: the tree quota fixed on the input selection and the channel
    ceiling each conversation charges for its own work. */
import { ServiceError } from '../../errors/serviceError.js';
import { parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import type { IdentifiedAttempt } from '../../records/attempt.js';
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

/** One conversation's own model ceiling, read from what it already committed.

    `ceiling` is that conversation's channel `limits.maxModelCalls`; undefined
    leaves it unbounded. `requestId` and `conversationKey` are the admitted
    input and conversation whose work this is: a child's own rounds belong to
    the input that created it, not to a separate submission. */
export type ConversationSpend = {
  readonly records: ReadonlyMap<string, unknown>;
  readonly ceiling: number | undefined;
  readonly requestId: string;
  readonly conversationKey: string;
};

/** The sampling roles that spend the conversation they run in. */
const SPENDING_PURPOSES: readonly unknown[] = ['answer', 'summary', 'ask', 'recall'];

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

/** Charge one conversation's own model attempts against its ceiling.

    The channel's declared `limits.maxModelCalls` bounds the rounds the
    carrier's own conversation runs: every answer, every summary sampled for
    it, and — because an ask samples on the sender's behalf — every ask its
    frozen requests issued. Attempts are the counted facts, so a pending or
    stop-unknown attempt keeps its spend across recovery and a frozen request
    that never dispatched charges nothing. Scope is the admitted submission,
    the carrier's own conversation key and the execution classes that run
    rounds in it: the investigation or loop round itself, and a delegated
    child's own `child-<kind>` rounds, which spend the child conversation
    exactly like an investigation spends its own. Ask targets, the interactive
    main turn, a direct request, other conversations and an ancestor
    submission stay out. Raising is the host per-conversation ceiling
    (`model-limit`), which fails the carrier that owns the conversation: the
    child keeps an observable terminal while the input that admitted it goes
    on, and an investigation without a terminal of its own fails its input. A
    `maxModelCalls` fixed on the input selection is the separate tree quota
    `commitModelRequest` checks. */
export function takeModelCall(spend: ConversationSpend): void {
  if (spend.ceiling === undefined) return;
  if (conversationModelCalls(spend) >= spend.ceiling) throw new ServiceError('model-limit');
}

/** Remaining logical model calls under the input's shared quota, or undefined when unbounded. */
export function remainingSharedModelCalls(records: ReadonlyMap<string, unknown>, input: unknown, submissionId: string): number | undefined {
  if (!isJsonObject(input)) return undefined;
  const selection = input.selection;
  if (!isJsonObject(selection)) return undefined;
  const limits = selection.limits;
  if (!isJsonObject(limits) || !('maxModelCalls' in limits)) return undefined;
  const ceiling = limits.maxModelCalls;
  if (typeof ceiling !== 'number') return undefined;
  return ceiling - logicalModelCalls(records, submissionId);
}

/** Remaining model calls under one conversation's channel ceiling, or undefined when unbounded. */
export function remainingConversationModelCalls(spend: ConversationSpend): number | undefined {
  if (spend.ceiling === undefined) return undefined;
  return spend.ceiling - conversationModelCalls(spend);
}

/** Attempts of this conversation's own answer, summary, ask and recall requests. */
function conversationModelCalls(spend: ConversationSpend): number {
  const owned = new Set<string>();
  for (const [id, value] of spend.records) {
    if (!id.startsWith('request:') || !isJsonObject(value)) continue;
    if (!ownRound(value.origin) || !SPENDING_PURPOSES.includes(value.purpose)) continue;
    const owner = value.owner;
    if (!isJsonObject(owner) || owner.submissionId !== spend.requestId || owner.conversationKey !== spend.conversationKey) continue;
    owned.add(id.slice('request:'.length));
  }
  const forms: IdentifiedAttempt<Record<string, unknown>>[] = [];
  for (const [id, value] of spend.records) {
    const attempt = parseAttemptKey(id);
    if (attempt === null || !owned.has(attempt.requestRef)) continue;
    if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
    const number = attempt.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1 || value.number !== number) throw new ServiceError('corrupt-session', 503);
    forms.push({ id, requestRef: attempt.requestRef, number, value });
  }
  return uniqueAttemptForms(forms).length;
}

/** Whether one request is a round the carrier's own conversation ran.

    An investigation or loop records its channel kind; a delegated child
    records the same kind under `child-`. Those rounds, summaries and asks are
    the carrier conversation's own spend. A direct generation request and the
    interactive main turn keep their existing host turn ceiling. */
function ownRound(origin: unknown): boolean {
  return origin === 'investigation' || origin === 'loop-round'
    || (typeof origin === 'string' && origin.startsWith('child-'));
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
