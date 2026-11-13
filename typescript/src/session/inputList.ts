/** Fixed physical admission-order pages over original InputView captures. */
import type { InputView } from '../core/surface/inputs.js';
import { serialize } from '../core/tool/evidence.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import { admittedRequestIds, drivingRuntime, fixedPrefix, hasInputProjection, prepareInput, qualifyInputDelivery, sessionCarrier } from './inputs.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

export type InputQuery = { cursor?: string; limit?: number };
export type InputPage = { untilCommit: number; items: InputView[]; nextCursor: string | null };
type Cursor = { kind: 'inputs'; channel: string; sessionId: string; untilCommit: number; nextPosition: number };
const FIELDS = ['kind', 'channel', 'sessionId', 'untilCommit', 'nextPosition'];
const EMPTY: ReadonlyMap<string, unknown> = new Map();
const positive = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
const invalidCursor = () => new ServiceError('invalid-cursor', 400);

/** No host callback separates page identity, versions, runtime and producer captures.

    A repeat at the same journal version reuses fixed projections and does not
    copy the physical prefix. Material on this page still authorizes against
    the current prefix; a page with none only needs the session owner. */
export function listInputs(session: Session, options?: InputQuery): InputPage {
  requireMetadataOpen(session);
  const query = checkedQuery(options);
  const physicalSeq = session.journal.seq;
  const runtime = drivingRuntime(session);
  let page: InputPage | undefined;
  const producers: FactProducer[] = [];
  let locationError: unknown;
  try {
    const binding = query.cursor === undefined ? undefined : decode(session, query.cursor);
    const upper = binding?.untilCommit ?? physicalSeq;
    if (upper > physicalSeq) throw invalidCursor();
    // Admission order is the journal's first-seen input ids, not a fresh copy
    // of every record. A later page at this upper bound slices the same list.
    const requestIds = admittedRequestIds(session.journal, upper);
    const position = binding?.nextPosition ?? 0;
    if (binding !== undefined && (position < 1 || position >= requestIds.length)) throw invalidCursor();
    const pageIds = requestIds.slice(position, position + query.limit);
    const missed = pageIds.some(id => !hasInputProjection(session.journal, id, upper));
    const fixed = missed ? fixedPrefix(session.journal, upper) : EMPTY;
    const preparing = new FactRead(session, fixed);
    const items: InputView[] = [];
    for (const requestId of pageIds) {
      const prepared = prepareInput(session, fixed, upper, requestId, runtime, preparing);
      if (prepared.view === null) throw new ServiceError('corrupt-session', 503);
      items.push(prepared.view);
      producers.push(...prepared.producers);
    }
    const nextPosition = position + items.length;
    const nextCursor = nextPosition === requestIds.length ? null : encode({
      kind: 'inputs', channel: session.channel.name, sessionId: session.sessionId, untilCommit: upper, nextPosition,
    });
    page = { untilCommit: upper, items, nextCursor };
  } catch (error) { locationError = error; }
  const current = producers.length > 0 ? fixedPrefix(session.journal, physicalSeq) : sessionCarrier(session.journal, physicalSeq);
  const material = new FactRead(session, current);
  checkMetadataRead(session, current);
  if (locationError !== undefined) throw locationError;
  if (page === undefined) throw new ServiceError('corrupt-session', 503);
  qualifyInputDelivery(session, current, material, producers);
  return page;
}

function checkedQuery(value: unknown): { cursor?: unknown; limit: number } {
  if (value === undefined) return { limit: 50 };
  if (!isJsonObject(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) throw new ServiceError('invalid-input', 400);
  let cursor: unknown;
  let limit: unknown;
  for (const key of Reflect.ownKeys(value)) {
    if (key === 'cursor') cursor = value[key];
    else if (key === 'limit') limit = value[key];
    else throw new ServiceError('invalid-input', 400);
  }
  if (limit === undefined) limit = 50;
  if (!positive(limit) || limit > 200) throw new ServiceError('invalid-input', 400);
  return { cursor, limit };
}

function encode(cursor: Cursor): string { return Buffer.from(serialize(cursor), 'utf8').toString('base64url'); }
function decode(session: Session, token: unknown): Cursor {
  if (typeof token !== 'string' || !/^[A-Za-z0-9_-]+$/.test(token)) throw invalidCursor();
  let value: unknown;
  try {
    const bytes = Buffer.from(token, 'base64url');
    if (bytes.toString('base64url') !== token) throw invalidCursor();
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch { throw invalidCursor(); }
  if (!isJsonObject(value) || Object.keys(value).length !== FIELDS.length || !FIELDS.every(key => key in value)
    || value.kind !== 'inputs' || value.channel !== session.channel.name || value.sessionId !== session.sessionId
    || !positive(value.untilCommit) || !positive(value.nextPosition)) throw invalidCursor();
  const cursor: Cursor = { kind: 'inputs', channel: session.channel.name, sessionId: session.sessionId,
    untilCommit: value.untilCommit, nextPosition: value.nextPosition };
  if (encode(cursor) !== token) throw invalidCursor();
  return cursor;
}
