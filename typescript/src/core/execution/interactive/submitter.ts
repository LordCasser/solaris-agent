/** The one trusted submitter of a frozen interactive main turn, if it has exactly one. */
import { isJsonObject } from '../../../util/json.js';
import { validSubmitter } from '../../../session/input.js';
import type { Submitter } from '../../../session/input.js';

const INPUT_PREFIX = 'input:';

/** Copy a submitter `validSubmitter` already accepted. Anything else is unbound. */
function trustedSubmitter(value: unknown): Submitter | undefined {
  if (!validSubmitter(value)) return undefined;
  return { namespace: value.namespace, id: value.id };
}

/** Another already-included external input of this same main turn.

    Called only after the turn's own input has a trusted submitter. Queued
    inputs, other turns, and records that are not external inputs do not count. */
function otherIncluded(records: ReadonlyMap<string, unknown>, turnId: string, requestId: string): boolean {
  for (const [key, value] of records) {
    if (key === `${INPUT_PREFIX}${requestId}` || !key.startsWith(INPUT_PREFIX) || !isJsonObject(value)) continue;
    if (value.status !== 'included' || value.turnId !== turnId) continue;
    if (typeof value.requestId !== 'string' || key !== `${INPUT_PREFIX}${value.requestId}`) continue;
    return true;
  }
  return false;
}

/** The main input's submitter, or nothing.

    The default path reads only `input:<requestId>`. A missing record, a record
    that is not this turn's included input, or an input with no trusted
    submitter returns immediately. Only a present trusted submitter looks for a
    second included external input of the same turn; more than one delivery has
    no identity. */
export function frozenSubmitter(records: ReadonlyMap<string, unknown>, turnId: string, requestId: string): Submitter | undefined {
  if (turnId === '' || requestId === '') return undefined;
  const value = records.get(`${INPUT_PREFIX}${requestId}`);
  if (!isJsonObject(value) || value.status !== 'included' || value.turnId !== turnId || value.requestId !== requestId) return undefined;
  const submitter = trustedSubmitter(value.submitter);
  if (submitter === undefined || otherIncluded(records, turnId, requestId)) return undefined;
  return submitter;
}

/** Remember which input carried the submitter. Absent means this request has none. */
export function attachSubmitterInput(record: { submitterInputId?: string }, records: ReadonlyMap<string, unknown>, turnId: string, requestId: string): void {
  if (frozenSubmitter(records, turnId, requestId) !== undefined) record.submitterInputId = requestId;
}

/** Re-read the frozen snapshot. A stored id that is not still the unique main input is dropped. */
export function confirmedSubmitter(records: ReadonlyMap<string, unknown>, turnId: string, requestId: string, inputId: string): Submitter | undefined {
  if (inputId !== requestId) return undefined;
  return frozenSubmitter(records, turnId, requestId);
}
