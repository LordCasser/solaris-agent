/** Session-owned usage snapshot, current authorization and delivery lifecycle. */
import { usageView } from '../core/surface/usage.js';
import type { UsageQuery, UsageView } from '../core/surface/usage.js';
import { usageQuery } from '../core/surface/usageScope.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { authorityDecision } from './session.js';
import type { Session } from './session.js';

/** The complete physical map and seq are fixed before any host read callback. */
export function readUsage(session: Session, options?: UsageQuery): UsageView {
  requireMetadataOpen(session);
  const commitSeq = session.journal.seq;
  const records = session.journal.snapshot({ untilSeq: commitSeq });
  const query = usageQuery(options);
  checkMetadataRead(session, records);
  const view = usageView(records, commitSeq, query);
  checkMetadataRead(session, records);
  return view;
}

export function requireMetadataOpen(session: Session): void {
  if (session.closing || session.journal.closed) throw new ServiceError('session-closed', 503);
}

/** Metadata-only reads share current authority without material-source expansion. */
export function checkMetadataRead(session: Session, records: ReadonlyMap<string, unknown>): void {
  requireMetadataOpen(session);
  checkOwner(session, records);
  const decision = authorityDecision(session.authorize, {
    action: 'read', channel: session.channel.name, sessionId: session.sessionId,
    principal: session.principal, sources: [],
  });
  // The synchronous host callback may close the journal or mutate principal.
  requireMetadataOpen(session);
  checkOwner(session, records);
  if (decision === false) throw new ServiceError('forbidden', 403);
  if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
}

/** Recheck a delivery's fixed committed owner and current metadata authority.

    The owner is the observation's own capture, so every callback turn compares
    the current principal against that exact identity instead of re-reading the
    latest record; a rewritten principal or a closed session ends the delivery
    the same way on both sides of the callback. */
export function checkOwnerRead(session: Session, owner: unknown): void {
  requireMetadataOpen(session);
  checkPrincipal(session, owner);
  const decision = authorityDecision(session.authorize, {
    action: 'read', channel: session.channel.name, sessionId: session.sessionId,
    principal: session.principal, sources: [],
  });
  // The synchronous host callback may close the journal or mutate principal.
  requireMetadataOpen(session);
  checkPrincipal(session, owner);
  if (decision === false) throw new ServiceError('forbidden', 403);
  if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
}

/** The current principal must still be the fixed committed owner. */
function checkPrincipal(session: Session, owner: unknown): void {
  const principal = session.principal;
  if (!isJsonObject(principal) || !isJsonObject(owner)
    || typeof owner.namespace !== 'string' || typeof owner.id !== 'string'
    || principal.namespace !== owner.namespace || principal.id !== owner.id) {
    throw new ServiceError('forbidden', 403);
  }
}

export function checkOwner(session: Session, records: ReadonlyMap<string, unknown>): void {
  const record = records.get('session');
  if (!isJsonObject(record) || !isJsonObject(record.owner)
    || typeof record.owner.namespace !== 'string' || typeof record.owner.id !== 'string') throw new ServiceError('corrupt-session', 503);
  const principal = session.principal;
  if (!isJsonObject(principal) || principal.namespace !== record.owner.namespace || principal.id !== record.owner.id) {
    throw new ServiceError('forbidden', 403);
  }
}

/** The committed owner identity one fixed boundary was captured under.

    Deliveries authorize against this exact capture instead of re-reading the
    latest record, so a rewritten principal is a mismatch, not a new basis. */
export function metadataOwnerOf(records: ReadonlyMap<string, unknown>): { namespace: string; id: string } {
  const record = records.get('session');
  if (!isJsonObject(record) || !isJsonObject(record.owner)
    || typeof record.owner.namespace !== 'string' || typeof record.owner.id !== 'string') {
    throw new ServiceError('corrupt-session', 503);
  }
  return { namespace: record.owner.namespace, id: record.owner.id };
}
