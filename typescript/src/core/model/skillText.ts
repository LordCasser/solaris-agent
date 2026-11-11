/** Authorize a request's sources at its send; attach selected skill text.

The frozen request keeps `skill:<id>` sources only. The session snapshot
supplies the body for the protocol copy, so `skillOutbound` is the one
projection every provider dispatch passes through. The whole source set is
checked by each send point before it registers the attempt: material an
internal message relayed may have been readable when it was admitted and
revoked before this send, and a refused dispatch must leave no attempt behind.
The generation driver registers its attempt before its last host callback, so
it checks the same set again after that callback and before the stream; a
refusal there settles the registered attempt as failed instead of sending. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import { checkedSources } from './selection.js';
import type { FrozenRequest } from './request.js';

/** The session facts one source read or send needs. core does not import Session. */
export type SkillTextSource = {
  readonly channel: { readonly name: string };
  readonly sessionId: string;
  readonly principal: unknown;
  readonly authorize: (access: {
    action: 'read';
    channel: string;
    sessionId: string;
    principal: unknown;
    sources: readonly string[];
  }) => boolean | null | undefined;
  readonly skillSnapshot: Readonly<Record<string, string>> | undefined;
};

/** `skill:<id>` entries, in order. Anything else is left out. */
export function skillSourceNames(sources: unknown): string[] {
  if (!Array.isArray(sources)) return [];
  const names: string[] = [];
  for (const item of sources) {
    if (typeof item === 'string' && item.startsWith('skill:') && item.length > 'skill:'.length) names.push(item);
  }
  return names;
}

/** Current `read` of these sources. Empty asks for nothing. */
export function authorizeSourceRead(session: SkillTextSource, sources: readonly string[] | undefined): void {
  if (sources === undefined || sources.length === 0) return;
  const allowed = session.authorize({
    action: 'read',
    channel: session.channel.name,
    sessionId: session.sessionId,
    principal: session.principal,
    sources: [...sources],
  });
  if (allowed === true) return;
  if (allowed === false) throw new ServiceError('forbidden', 403);
  throw new ServiceError('authorization-unavailable', 503);
}

/** Current `read` of every source one frozen request is about to send.

    Not only the `skill:` ones: a refusal here keeps the provider from seeing
    material this conversation may no longer read. Every send point calls this
    after its last host callback; the round, ask, summary and direct-request
    points do it before registering the pending attempt, while generation
    checks once before registration and again after its last execute callback.
    The caller maps the result through its existing failure or blocked path. */
export function authorizeRequestRead(session: SkillTextSource, request: unknown): void {
  if (!isJsonObject(request)) return;
  authorizeSourceRead(session, checkedSources(request.sources));
}

/** Check the skill sources saved on one frozen request, if it has any. */
export function authorizeSavedSkills(session: SkillTextSource, request: unknown): void {
  if (!isJsonObject(request)) return;
  authorizeSourceRead(session, skillSourceNames(request.sources));
}

/** Copy a request for the provider, adding its selected skill bodies.

    The journal copy is not modified. Selected bodies come from the session
    snapshot, not from the directory, and are absent when nothing was selected.
    Source authorization is the caller's own step before it registers the
    attempt; this projection only turns the frozen `skill:<id>` sources into
    the protocol messages the provider reads. */
export function skillOutbound(session: SkillTextSource, request: FrozenRequest): FrozenRequest {
  const sources = skillSourceNames(request.sources);
  if (sources.length === 0) return request;
  const snapshot = session.skillSnapshot;
  if (snapshot === undefined) throw new ServiceError('corrupt-session', 503);
  const extra = sources.map(source => {
    const body = snapshot[source.slice('skill:'.length)];
    if (typeof body !== 'string') throw new ServiceError('corrupt-session', 503);
    return { role: 'system' as const, content: `${source}\n${body}` };
  });
  return { ...request, messages: [...request.messages, ...extra] };
}
