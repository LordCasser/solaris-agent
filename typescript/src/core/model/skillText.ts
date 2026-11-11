/** Attach selected skill text at send time, without writing it back.

The frozen request keeps `skill:<id>` sources only. The session snapshot
supplies the body for the protocol copy. Context estimates stay on the frozen
messages: this copy is built after that estimate, at the protocol send. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import type { FrozenRequest } from './request.js';

/** The session facts one skill read or send needs. core does not import Session. */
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

/** Current `read` of these skill sources. Empty asks for nothing. */
export function authorizeSkillRead(session: SkillTextSource, sources: readonly string[] | undefined): void {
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

/** Check the skill sources saved on one frozen request, if it has any. */
export function authorizeSavedSkills(session: SkillTextSource, request: unknown): void {
  if (!isJsonObject(request)) return;
  authorizeSkillRead(session, skillSourceNames(request.sources));
}

/** Copy a request for the provider, appending snapshot text.

    The journal copy is not modified. Selected bodies come from the session
    snapshot, not from the directory, and are absent when nothing was selected. */
export function skillOutbound(session: SkillTextSource, request: FrozenRequest): FrozenRequest {
  const sources = skillSourceNames(request.sources);
  if (sources.length === 0) return request;
  authorizeSkillRead(session, sources);
  const snapshot = session.skillSnapshot;
  if (snapshot === undefined) throw new ServiceError('corrupt-session', 503);
  const extra = sources.map(source => {
    const body = snapshot[source.slice('skill:'.length)];
    if (typeof body !== 'string') throw new ServiceError('corrupt-session', 503);
    return { role: 'system' as const, content: `${source}\n${body}` };
  });
  return { ...request, messages: [...request.messages, ...extra] };
}
