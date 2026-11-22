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
import { estimateInputTokens } from '../../llm/protocol.js';
import { isJsonObject } from '../../util/json.js';
import { checkedSources, skillSources } from './selection.js';
import { providerRequest } from './request.js';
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
  /** The admitted input record, when the caller can resolve one. Skill text uses only its preselection. */
  inputRecordOf?(submissionId: string): unknown;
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

/** Skill ids the input itself preselected. A missing lookup keeps the request's own list. */
function preselectedSkills(session: SkillTextSource, request: FrozenRequest): readonly string[] | undefined {
  if (session.inputRecordOf === undefined || request.owner.submissionId === undefined) return undefined;
  return skillSources(session.inputRecordOf(request.owner.submissionId)) ?? [];
}

/** Copy a request for the provider, adding skill bodies the input preselected.

    The journal copy is not modified. Bodies come from the session snapshot.
    A `skill:<id>` tag that is only a directory or relayed source stays a read
    check: it does not add the body unless this input's own selection named
    that id. When the caller cannot resolve the input, the request's own
    `skill:` list is still expanded. Source authorization stays the caller's
    step before it registers the attempt. */
export function skillOutbound(session: SkillTextSource, request: FrozenRequest): FrozenRequest {
  const listed = skillSourceNames(request.sources);
  if (listed.length === 0) return request;
  // Directory, relayed and catalog `skill:` tags authorize a read. They do
  // not add the skill body unless this input preselected that id.
  const catalog = new Set(request.catalogSkills ?? []);
  const selected = preselectedSkills(session, request);
  const sources = (selected === undefined ? listed.filter(source => !catalog.has(source)) : listed.filter(source => selected.includes(source)));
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

/** Input tokens of the provider copy `skillOutbound` would send.

    Budget checks and dispatch share this projection. Selected skill bodies come
    from the session snapshot, the journal record is not modified, and
    authentication, addresses and HTTP framing are not counted. */
export function estimateOutboundTokens(session: SkillTextSource, request: FrozenRequest): number {
  return estimateProjectedTokens(request, candidate => skillOutbound(session, candidate));
}

/** Budget the same provider-visible projection used by a dispatch port. */
export function estimateProjectedTokens(request: FrozenRequest, outbound?: (request: FrozenRequest) => FrozenRequest): number {
  const visible = providerRequest(request);
  return estimateInputTokens(outbound === undefined ? visible : outbound(visible));
}

/** Update a newly assembled record after its sources are attached, before persistence. */
export function setOutboundTokenEstimate(request: FrozenRequest, estimatedInputTokens: number, contextTokens?: number): void {
  const basis = request.contextBudget;
  if (basis !== undefined) request.contextBudget = { ...basis, estimatedInputTokens };
  else if (contextTokens !== undefined) request.contextBudget = {
    contextTokens, estimatedInputTokens, reservedOutputTokens: request.maxOutputTokens, headroomTokens: 0,
  };
}

/** The input allowance freezes with the request. Older records use the bound window. */
export function requestInputAllowance(request: FrozenRequest, contextTokens?: number): number {
  const basis = request.contextBudget;
  const window = basis?.contextTokens ?? contextTokens;
  if (window === undefined) throw new ServiceError('corrupt-session', 503);
  return window - (basis?.reservedOutputTokens ?? request.maxOutputTokens) - (basis?.headroomTokens ?? 0);
}
