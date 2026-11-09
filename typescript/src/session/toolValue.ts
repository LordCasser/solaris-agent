/** Authorized UTF-8 slices of one original call's saved JSON bytes. */
import { factScope, selectFactCalls } from '../core/surface/factScope.js';
import type { FactScope } from '../core/surface/factScope.js';
import { digestOf } from '../core/tool/evidence.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { captureFactScope } from './facts.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

export type ToolValueQuery = FactScope & {
  callRef: string; field: 'arguments' | 'evidence'; untilCommit?: number; offset?: number; maxBytes?: number;
};
export type ToolValuePage = { text: string; nextOffset: number; done: boolean; bytes: number; sha256: string };
const count = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;

export function readToolValue(session: Session, options: ToolValueQuery): ToolValuePage {
  requireMetadataOpen(session);
  const query = checkedQuery(options);
  const physicalSeq = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: physicalSeq });
  let producer: FactProducer | undefined;
  let locationError: unknown;
  try {
    const { snapshot, scope } = captureFactScope(session, physical, physicalSeq, query.scope, query.untilCommit);
    const selected = selectFactCalls(snapshot.records, scope).find(entry => entry.call.callRef === query.callRef);
    if (selected === undefined) throw new ServiceError('investigation-forbidden', 403);
    producer = { snapshot, ...selected };
  } catch (error) { locationError = error; }
  checkMetadataRead(session, physical);
  if (session.channel.kind === 'generation') throw new ServiceError('unsupported-capability', 400);
  if (locationError !== undefined) throw locationError;
  if (producer === undefined) throw new ServiceError('corrupt-session', 503);
  if ((query.field === 'arguments' ? producer.call.prepared : producer.call.evidence) == null) throw new ServiceError('tool-value-not-found', 404);
  const material = new FactRead(session, physical);
  material.authorize([producer]);
  const data = material.valueBytes(producer, query.field);
  const page = slice(data, query.offset, query.maxBytes);
  checkMetadataRead(session, physical);
  material.authorize([producer]);
  material.checkOpenOwner();
  return page;
}

function checkedQuery(value: unknown): { scope: FactScope; callRef: string; field: 'arguments' | 'evidence'; offset: number; maxBytes: number; untilCommit?: number } {
  if (!isJsonObject(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) throw new ServiceError('invalid-fact-scope', 400);
  const scope: Record<string, unknown> = {};
  const fields: Record<string, unknown> = {};
  for (const key of Reflect.ownKeys(value)) {
    if (key === 'requestId' || key === 'conversationId' || key === 'investigationRef') scope[key] = value[key];
    else if (key === 'callRef' || key === 'field' || key === 'untilCommit' || key === 'offset' || key === 'maxBytes') fields[key] = value[key];
    else throw new ServiceError('invalid-fact-scope', 400);
  }
  const selected = factScope(scope);
  const callRef = fields.callRef;
  if (typeof callRef !== 'string' || callRef === '') throw new ServiceError('invalid-fact-scope', 400);
  const field = fields.field;
  const offset = fields.offset === undefined ? 0 : fields.offset;
  const maxBytes = fields.maxBytes === undefined ? 65536 : fields.maxBytes;
  if ((field !== 'arguments' && field !== 'evidence') || !count(offset) || !count(maxBytes) || maxBytes < 1 || maxBytes > 65536) throw new ServiceError('invalid-fact-range', 400);
  if (fields.untilCommit !== undefined && (!count(fields.untilCommit) || fields.untilCommit < 1)) throw new ServiceError('invalid-commit', 400);
  return { scope: selected, callRef, field, offset, maxBytes, untilCommit: fields.untilCommit as number | undefined };
}

function slice(data: Buffer, offset: number, maxBytes: number): ToolValuePage {
  if (offset > data.length || (offset < data.length && (data[offset] & 0xc0) === 0x80)) throw new ServiceError('invalid-fact-range', 400);
  let end = Math.min(data.length, offset + maxBytes);
  while (end > offset && end < data.length && (data[end] & 0xc0) === 0x80) end--;
  if (end === offset && offset < data.length) throw new ServiceError('fact-page-too-small', 400);
  const text = data.subarray(offset, end).toString('utf8');
  return { text, nextOffset: end, done: end === data.length, bytes: data.length, sha256: digestOf(data.toString('utf8')) };
}
