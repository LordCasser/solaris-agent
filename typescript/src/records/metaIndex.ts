/** L1 neutral secondary-metadata extraction, Unicode scalar preview/contentBytes helpers, BranchMetaView, and OverlayRecords. */
import { createHash } from 'node:crypto';
import { canonicalJson, isJsonObject } from '../util/json.js';
import { ATTEMPT_PREFIX, parseAttemptKey } from './attempt.js';
import {
  attachBranchMetaView,
  getBranchMetaView,
  type AttemptMeta,
  type BranchMetaView,
  type CalibrationSampleSlot,
  type CallMeta,
  type IndexedAttemptSlot,
  type IndexedCallSlot,
  type IndexedLifecycleSlot,
  type IndexedMessageSlot,
  type IndexedRequestSlot,
  type JournalManifestSummary,
  type LifecycleMeta,
  type LifecycleMetaKind,
  type MessageMeta,
  type RequestMeta,
  type RowMeta,
  type ShallowRequestResponse,
  type TimelineRowMeta,
} from './branchMetaView.js';
import type { Change } from './change.js';
import {
  CONV_PREFIX,
  CONVERSATION_PREFIX,
  messageKey,
  parseMessageKey,
  parseTurnKey,
  SIDEBAND_PREFIX,
  SUBTREE_CLOSE_PREFIX,
  SUBTREE_REPARENT_PREFIX,
} from './conversation.js';
import { INTERACTION_PREFIX } from './interaction.js';

export {
  attachBranchMetaView,
  getBranchMetaView,
  type AttemptMeta,
  type BranchMetaView,
  type CalibrationSampleSlot,
  type CallMeta,
  type IndexedAttemptSlot,
  type IndexedCallSlot,
  type IndexedLifecycleSlot,
  type IndexedMessageSlot,
  type IndexedRequestSlot,
  type JournalManifestSummary,
  type LifecycleMeta,
  type LifecycleMetaKind,
  type MessageMeta,
  type RequestMeta,
  type RowMeta,
  type ShallowRequestResponse,
  type TimelineRowMeta,
};

export const CALL_PREFIX = 'call:';
export const REQUEST_PREFIX = 'request:';
export const DIRECTIVE_PREFIX = 'directive:';
export const POST_EVENT_PREFIX = 'post-event:';
export const REWIND_OP_PREFIX = 'rewind-op:';

export const DEFAULT_SUMMARY_PREVIEW_CHARS = 160;
export const MAX_SUMMARY_PREVIEW_CHARS = 512;

const SHA256_HEX = /^[0-9a-f]{64}$/;
const USAGE_FIELDS = ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'] as const;
const ATTEMPT_STATUSES: ReadonlySet<string> = new Set(['pending', 'succeeded', 'failed', 'cancelled']);

/** Truncate `text` to at most `maxChars` Unicode scalar code points without ever splitting surrogate pairs. */
export function truncateCodePoints(text: string, maxChars: number): string {
  if (maxChars <= 0 || text.length === 0) return '';
  let count = 0;
  let end = 0;
  for (let i = 0; i < text.length; ) {
    if (count >= maxChars) break;
    const cp = text.codePointAt(i)!;
    i += cp > 0xffff ? 2 : 1;
    end = i;
    count += 1;
  }
  return text.slice(0, end);
}

/** Extract deterministic cross-language `contentBytes`, Unicode-truncated `preview`, and image artifact refs
 *  from one logical (post-response-hydration) message record. */
export function extractMessagePreviewAndBytes(
  raw: Record<string, unknown>,
  maxPreviewChars = MAX_SUMMARY_PREVIEW_CHARS,
): {
  readonly contentBytes: number;
  readonly preview: string;
  readonly imageArtifactRefs: string[];
} {
  let realText = '';
  if (typeof raw.content === 'string' && raw.content.length > 0) {
    realText = raw.content;
  } else if (Array.isArray(raw.parts) && raw.parts.length > 0) {
    const textParts: string[] = [];
    for (const part of raw.parts) {
      if (isJsonObject(part) && part.type === 'text' && typeof part.text === 'string' && part.text.length > 0) {
        textParts.push(part.text);
      }
    }
    if (textParts.length > 0) realText = textParts.join('\n');
  }

  let hasImage = false;
  const imageRefs: string[] = [];
  const seenImageRefs = new Set<string>();
  if (Array.isArray(raw.parts)) {
    for (const part of raw.parts) {
      if (!isJsonObject(part) || part.type !== 'image') continue;
      hasImage = true;
      if (typeof part.artifactRef === 'string' && SHA256_HEX.test(part.artifactRef) && !seenImageRefs.has(part.artifactRef)) {
        seenImageRefs.add(part.artifactRef);
        imageRefs.push(part.artifactRef);
      }
    }
  }

  const contentBytes = Buffer.byteLength(realText, 'utf8');
  const previewSource = realText.length > 0 ? realText : hasImage ? '[image]' : '';
  const preview = truncateCodePoints(previewSource, maxPreviewChars);
  return { contentBytes, preview, imageArtifactRefs: imageRefs };
}

/** Compare two ISO-8601 UTC timestamps by parsed epoch milliseconds (ties broken deterministically). */
export function maxIsoTimestamp(current: string | null, candidate: unknown): string | null {
  if (typeof candidate !== 'string' || candidate.length === 0) return current;
  const candMs = Date.parse(candidate);
  if (Number.isNaN(candMs)) return current;
  if (current === null) return candidate;
  const currMs = Date.parse(current);
  if (Number.isNaN(currMs)) return candidate;
  if (candMs > currMs) return candidate;
  if (candMs < currMs) return current;
  return candidate > current ? candidate : current;
}

function parseConvChildKey(
  key: string,
  segment: ':inbox:' | ':pending-directive:',
): { readonly conversationId: string; readonly itemId: string } | null {
  if (!key.startsWith(CONV_PREFIX)) return null;
  const rest = key.slice(CONV_PREFIX.length);
  const idx = rest.lastIndexOf(segment);
  if (idx <= 0) return null;
  const conversationId = rest.slice(0, idx);
  const itemId = rest.slice(idx + segment.length);
  if (itemId.length === 0) return null;
  return { conversationId, itemId };
}

function parseSidebandKey(key: string): { readonly conversationId: string; readonly runId: string } | null {
  if (!key.startsWith(SIDEBAND_PREFIX)) return null;
  const rest = key.slice(SIDEBAND_PREFIX.length);
  const colon = rest.indexOf(':');
  if (colon <= 0 || colon === rest.length - 1) return null;
  return { conversationId: rest.slice(0, colon), runId: rest.slice(colon + 1) };
}

const ARGUMENTS_INLINE_BYTES = 64 * 1024;
const ARGUMENTS_MAX_BYTES = 1024 * 1024;

function extractRawArgsMeta(value: Record<string, unknown>): {
  readonly argsArtifactRef?: string;
  readonly argumentsBytes?: number;
  readonly argumentsOversized?: true;
} {
  if (typeof value.rawArguments !== 'string') return {};
  const raw = value.rawArguments;
  if (raw.startsWith('{') && raw.endsWith('}')) {
    try {
      const parsed: unknown = JSON.parse(raw);
      if (isJsonObject(parsed)) {
        const keys = Object.keys(parsed);
        if (
          keys.length === 2
          && Object.hasOwn(parsed, 'argumentsRef')
          && Object.hasOwn(parsed, 'bytes')
          && typeof parsed.argumentsRef === 'string'
          && SHA256_HEX.test(parsed.argumentsRef)
          && typeof parsed.bytes === 'number'
          && Number.isSafeInteger(parsed.bytes)
          && parsed.bytes > ARGUMENTS_INLINE_BYTES
        ) {
          return { argsArtifactRef: parsed.argumentsRef, argumentsBytes: parsed.bytes };
        }
        if (
          keys.length === 1
          && Object.hasOwn(parsed, '_oversizedBytes')
          && typeof parsed._oversizedBytes === 'number'
          && Number.isSafeInteger(parsed._oversizedBytes)
          && parsed._oversizedBytes > ARGUMENTS_MAX_BYTES
        ) {
          return { argumentsOversized: true as const, argumentsBytes: parsed._oversizedBytes };
        }
      }
    } catch {
      // Ignore non-marker arguments text.
    }
  }
  return { argumentsBytes: Buffer.byteLength(raw, 'utf8') };
}

function extractPreparedArtifactRef(value: Record<string, unknown>): string | undefined {
  if (!isJsonObject(value.prepared)) return undefined;
  const keys = Object.keys(value.prepared);
  if (
    keys.length === 2
    && Object.hasOwn(value.prepared, 'preparedRef')
    && Object.hasOwn(value.prepared, 'bytes')
    && typeof value.prepared.preparedRef === 'string'
    && SHA256_HEX.test(value.prepared.preparedRef)
    && typeof value.prepared.bytes === 'number'
    && Number.isSafeInteger(value.prepared.bytes)
    && value.prepared.bytes > ARGUMENTS_INLINE_BYTES
  ) {
    return value.prepared.preparedRef;
  }
  return undefined;
}

/** Pre-hydration capture of external `request:<ref>.resultBody.artifactRef` from physical JSONL changes
 *  before `decodeResponses` strips `resultBody`. */
export function extractPhysicalResultBodyRefs(changes: readonly Change[]): Map<string, string> {
  const out = new Map<string, string>();
  for (const ch of changes) {
    if (!ch.id.startsWith(REQUEST_PREFIX) || !isJsonObject(ch.value)) continue;
    const requestRef = ch.id.slice(REQUEST_PREFIX.length);
    if (requestRef.length === 0) continue;
    if (
      isJsonObject(ch.value.resultBody)
      && typeof ch.value.resultBody.artifactRef === 'string'
      && SHA256_HEX.test(ch.value.resultBody.artifactRef)
    ) {
      out.set(requestRef, ch.value.resultBody.artifactRef);
    }
  }
  return out;
}

/** Extract admitted deferred tool names from a succeeded `search_tools` call record.
 *  Prefers explicit `admitted` in `evidence.value` or `receiptContent` (including explicit `[]`),
 *  falling back to legacy `discovery.candidates` only on pre-1.3.0 records without `admitted`. */
export function extractSearchToolsAdmitted(val: Record<string, unknown>): string[] | undefined {
  if (val.status !== 'succeeded' || val.name !== 'search_tools') return undefined;
  let explicitAdmitted: unknown[] | undefined;
  if (isJsonObject(val.evidence) && isJsonObject(val.evidence.value) && Array.isArray(val.evidence.value.admitted)) {
    explicitAdmitted = val.evidence.value.admitted;
  } else if (typeof val.receiptContent === 'string' && val.receiptContent.length > 0) {
    try {
      const parsed: unknown = JSON.parse(val.receiptContent);
      if (isJsonObject(parsed) && Array.isArray(parsed.admitted)) {
        explicitAdmitted = parsed.admitted;
      }
    } catch {
      // Non-JSON or malformed receiptContent carries no explicit admitted array.
    }
  }
  if (explicitAdmitted !== undefined) {
    const names = explicitAdmitted.filter((item): item is string => typeof item === 'string' && item.length > 0);
    return names.length > 0 ? names : undefined;
  }
  if (isJsonObject(val.discovery) && Array.isArray(val.discovery.candidates)) {
    // Legacy v1.0.0-v1.2.0 TypeScript journal fallback when `admitted` was not recorded in receipt evidence.
    const names: string[] = [];
    for (const item of val.discovery.candidates) {
      if (isJsonObject(item) && typeof item.name === 'string' && item.name.length > 0) {
        names.push(item.name);
      }
    }
    return names.length > 0 ? names : undefined;
  }
  return undefined;
}

/** Extract neutral `RowMeta` from a logical (post-response-hydration) batch of changes. */
export function extractRowMeta(
  changes: readonly Change[],
  lookupRequest?: (requestRef: string) => RequestMeta | undefined,
  resultBodyRefs?: ReadonlyMap<string, string>,
): RowMeta | undefined {
  const requests: RequestMeta[] = [];
  const sameBatchRequests = new Map<string, RequestMeta>();

  // Pass 1: requests (so same-batch attempts resolve model/purpose/conversationId/turnId without extra reads).
  for (const ch of changes) {
    if (!ch.id.startsWith(REQUEST_PREFIX) || !isJsonObject(ch.value)) continue;
    const requestRef = ch.id.slice(REQUEST_PREFIX.length);
    if (requestRef.length === 0) continue;
    const owner = isJsonObject(ch.value.owner) ? ch.value.owner : null;
    const conversationId = owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : null;
    const turnId = owner !== null && typeof owner.turnId === 'string' ? owner.turnId : null;
    const model = typeof ch.value.model === 'string' ? ch.value.model : '';
    const purpose = typeof ch.value.purpose === 'string' ? ch.value.purpose : '';
    const hasResult = ch.value.result !== undefined && ch.value.result !== null;
    const rawBodyRef = resultBodyRefs?.get(requestRef)
      ?? (isJsonObject(ch.value.resultBody) && typeof ch.value.resultBody.artifactRef === 'string' && SHA256_HEX.test(ch.value.resultBody.artifactRef)
        ? ch.value.resultBody.artifactRef
        : undefined);
    const topEstimatedInput = typeof ch.value.estimatedInputTokens === 'number'
      && Number.isSafeInteger(ch.value.estimatedInputTokens)
      && ch.value.estimatedInputTokens >= 0
      ? ch.value.estimatedInputTokens
      : undefined;
    const budgetEstimatedInput = topEstimatedInput === undefined
      && isJsonObject(ch.value.budget)
      && typeof ch.value.budget.estimatedInputTokens === 'number'
      && Number.isSafeInteger(ch.value.budget.estimatedInputTokens)
      && ch.value.budget.estimatedInputTokens >= 0
      ? ch.value.budget.estimatedInputTokens
      : undefined;
    const estimatedInputTokens = topEstimatedInput ?? budgetEstimatedInput;
    const reqModelBindingHash = typeof ch.value.modelBindingHash === 'string' && ch.value.modelBindingHash.length > 0
      ? ch.value.modelBindingHash
      : undefined;
    const meta: RequestMeta = {
      requestRef,
      conversationId,
      turnId,
      model,
      purpose,
      hasResult,
      ...(rawBodyRef === undefined ? {} : { resultBodyArtifactRef: rawBodyRef }),
      ...(isJsonObject(ch.value.announcedToolPool) ? { hasAnnouncedToolPool: true as const } : {}),
      ...(typeof ch.value.createdAt === 'string' ? { createdAt: ch.value.createdAt } : {}),
      ...(typeof ch.value.replaces === 'string' ? { replaces: ch.value.replaces } : {}),
      ...(estimatedInputTokens === undefined ? {} : { estimatedInputTokens }),
      ...(reqModelBindingHash === undefined ? {} : { modelBindingHash: reqModelBindingHash }),
    };
    requests.push(meta);
    sameBatchRequests.set(requestRef, meta);
  }

  const messages: MessageMeta[] = [];
  const attempts: AttemptMeta[] = [];
  const calls: CallMeta[] = [];
  const lifecycle: LifecycleMeta[] = [];
  const tlNodes: { readonly id: string; readonly value: Record<string, unknown> }[] = [];
  const tlBranches: { readonly id: string; readonly value: Record<string, unknown> }[] = [];
  const tlPoints: { readonly id: string; readonly value: Record<string, unknown> }[] = [];
  let tlCurrent: Record<string, unknown> | undefined;

  // Pass 2: messages, attempts, calls, and control-plane lifecycle records.
  for (let changeIndex = 0; changeIndex < changes.length; changeIndex += 1) {
    const ch = changes[changeIndex]!;
    const val = ch.value;
    if (!isJsonObject(val)) continue;

    if (ch.id === 'current') {
      tlCurrent = val;
      continue;
    }
    if (ch.id.startsWith('node:')) {
      tlNodes.push({ id: ch.id, value: val });
      continue;
    }
    if (ch.id.startsWith('branch:')) {
      tlBranches.push({ id: ch.id, value: val });
      continue;
    }
    if (ch.id.startsWith('point:')) {
      tlPoints.push({ id: ch.id, value: val });
      continue;
    }

    // 1. Messages (`conv:<cid>:msg:<index>`) — strictly post-response-hydration logical records.
    const msgKey = parseMessageKey(ch.id);
    if (msgKey !== null) {
      const role = val.role;
      if (role !== 'system' && role !== 'user' && role !== 'assistant' && role !== 'tool' && role !== 'event') continue;
      const { contentBytes, preview, imageArtifactRefs } = extractMessagePreviewAndBytes(val, MAX_SUMMARY_PREVIEW_CHARS);
      const toolCallsArr = Array.isArray(val.toolCalls) ? val.toolCalls : [];
      const assistantToolCallRefs: string[] = [];
      for (const tc of toolCallsArr) {
        if (isJsonObject(tc) && typeof tc.callRef === 'string' && tc.callRef.length > 0) {
          assistantToolCallRefs.push(tc.callRef);
        }
      }
      const storedCreatedAt = typeof val.createdAt === 'string' ? val.createdAt : null;
      messages.push({
        cid: msgKey.conversationId,
        index: typeof val.index === 'number' && Number.isSafeInteger(val.index) ? val.index : msgKey.index,
        role,
        turnId: typeof val.turnId === 'string' ? val.turnId : null,
        createdAt: role === 'tool' ? null : storedCreatedAt,
        ...(role === 'tool' && storedCreatedAt !== null ? { recordedAt: storedCreatedAt } : {}),
        hasToolCalls: toolCallsArr.length > 0,
        toolCallCount: toolCallsArr.length,
        contentBytes,
        preview,
        ...(role === 'event' && typeof val.event === 'string' && val.event.length > 0 ? { event: val.event } : {}),
        ...(imageArtifactRefs.length === 0 ? {} : { imageArtifactRefs }),
        ...(role === 'tool'
          ? {
              callRef: typeof val.callRef === 'string' ? val.callRef : '',
              name: typeof val.name === 'string' ? val.name : '',
              isError: val.isError === true,
            }
          : {}),
        ...(assistantToolCallRefs.length === 0 ? {} : { assistantToolCallRefs }),
      });
      continue;
    }

    // 2. Attempts (`attempt:<requestRef>:<number>` or legacy `attempt:<requestRef>`)
    if (ch.id.startsWith(ATTEMPT_PREFIX)) {
      const identity = parseAttemptKey(ch.id);
      let malformed = false;
      const ref = identity?.requestRef ?? '';
      const rawNumber = val.number;
      const num = typeof rawNumber === 'number' && Number.isSafeInteger(rawNumber) && rawNumber >= 1 ? rawNumber : 0;
      if (identity === null || num < 1 || (identity.number !== null && identity.number !== num)) {
        malformed = true;
      }
      const status = typeof val.status === 'string' ? val.status : '';
      if (!ATTEMPT_STATUSES.has(status)) malformed = true;

      let usage: Record<string, number> | undefined;
      if (val.usage !== undefined && val.usage !== null) {
        if (!isJsonObject(val.usage)) {
          malformed = true;
        } else {
          const parsedUsage: Record<string, number> = {};
          for (const field of USAGE_FIELDS) {
            const v = val.usage[field];
            if (v === undefined) continue;
            if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) {
              malformed = true;
            } else {
              parsedUsage[field] = v;
            }
          }
          if (Object.keys(parsedUsage).length > 0) usage = parsedUsage;
        }
      }

      let finalFields: string[] | undefined;
      if (val.finalFields !== undefined && val.finalFields !== null) {
        if (!Array.isArray(val.finalFields)) {
          malformed = true;
        } else {
          const parsedFinals: string[] = [];
          for (const field of val.finalFields) {
            if (
              typeof field !== 'string'
              || !(USAGE_FIELDS as readonly string[]).includes(field)
              || usage === undefined
              || !Object.hasOwn(usage, field)
            ) {
              malformed = true;
            } else {
              parsedFinals.push(field);
            }
          }
          if (parsedFinals.length > 0) finalFields = parsedFinals;
        }
      }

      const reqMeta = sameBatchRequests.get(ref) ?? lookupRequest?.(ref);
      attempts.push({
        key: ch.id,
        ref,
        number: num,
        conversationId: reqMeta?.conversationId ?? null,
        turnId: reqMeta?.turnId ?? null,
        model: reqMeta?.model ?? '',
        purpose: reqMeta?.purpose ?? '',
        status,
        ...(usage === undefined ? {} : { usage }),
        ...(finalFields === undefined ? {} : { finalFields }),
        ...(malformed ? { malformed: true as const } : {}),
      });
      continue;
    }

    // 3. Calls (`call:<callRef>`)
    if (ch.id.startsWith(CALL_PREFIX)) {
      const callRef = ch.id.slice(CALL_PREFIX.length);
      if (callRef.length === 0) continue;
      const conversationId = typeof val.conversationId === 'string' ? val.conversationId : '';
      const turnId = typeof val.turnId === 'string' ? val.turnId : '';
      const name = typeof val.name === 'string' ? val.name : '';
      const status = typeof val.status === 'string' ? val.status : '';
      const dispatchStarted = val.dispatchStarted === true;

      const admittedToolNames = extractSearchToolsAdmitted(val);

      const cont = isJsonObject(val.continuation) ? val.continuation : null;
      const p1 = cont !== null && typeof cont.p1 === 'string' ? cont.p1 : undefined;
      const continuationKind = cont !== null && (cont.kind === 'evidence' || cont.kind === 'projection')
        ? cont.kind
        : undefined;
      const continuationBytes = cont !== null && typeof cont.bytes === 'number' && Number.isSafeInteger(cont.bytes) && cont.bytes >= 0
        ? cont.bytes
        : undefined;
      const continuationDigest = cont !== null && typeof cont.digest === 'string' ? cont.digest : undefined;
      const evidenceArtifactRef = isJsonObject(val.evidence) && typeof val.evidence.artifactRef === 'string'
        ? val.evidence.artifactRef
        : undefined;
      const { argsArtifactRef, argumentsBytes, argumentsOversized } = extractRawArgsMeta(val);
      const preparedArtifactRef = extractPreparedArtifactRef(val);

      const receiptImageRefs: string[] = [];
      if (Array.isArray(val.receiptParts)) {
        const seen = new Set<string>();
        for (const part of val.receiptParts) {
          if (!isJsonObject(part) || part.type !== 'image') continue;
          if (typeof part.artifactRef === 'string' && SHA256_HEX.test(part.artifactRef) && !seen.has(part.artifactRef)) {
            seen.add(part.artifactRef);
            receiptImageRefs.push(part.artifactRef);
          }
        }
      }

      const isOwnArtifact = cont !== null || evidenceArtifactRef !== undefined;
      const isResultProducer = status === 'succeeded'
        || (status === 'backgrounded'
          && (typeof val.receiptContent === 'string' || (isJsonObject(val.schedule) && typeof val.schedule.content === 'string'))
          && val.evidence != null);
      const hasSchedule = val.schedule !== undefined;
      const scheduleTerminalOrder = isJsonObject(val.schedule) && typeof val.schedule.terminalOrder === 'number'
        ? val.schedule.terminalOrder
        : undefined;

      calls.push({
        callRef,
        conversationId,
        turnId,
        name,
        status,
        dispatchStarted,
        changeIndex,
        ...(admittedToolNames === undefined ? {} : { isAdmittedSearchTools: true as const, admittedToolNames }),
        ...(p1 === undefined ? {} : { p1 }),
        ...(continuationKind === undefined ? {} : { continuationKind }),
        ...(continuationBytes === undefined ? {} : { continuationBytes }),
        ...(continuationDigest === undefined ? {} : { continuationDigest }),
        ...(evidenceArtifactRef === undefined ? {} : { evidenceArtifactRef }),
        ...(argsArtifactRef === undefined ? {} : { argsArtifactRef }),
        ...(argumentsBytes === undefined ? {} : { argumentsBytes }),
        ...(argumentsOversized === undefined ? {} : { argumentsOversized }),
        ...(preparedArtifactRef === undefined ? {} : { preparedArtifactRef }),
        ...(receiptImageRefs.length === 0 ? {} : { receiptImageRefs }),
        ...(isOwnArtifact ? { isOwnArtifact: true as const } : {}),
        ...(isResultProducer ? { isResultProducer: true as const } : {}),
        ...(hasSchedule ? { hasSchedule: true as const } : {}),
        ...(scheduleTerminalOrder === undefined ? {} : { scheduleTerminalOrder }),
      });
      continue;
    }

    // 4. Control-plane lifecycle records (turns, sidebands, interactions, inbox, pending-directives)
    const turnK = parseTurnKey(ch.id);
    if (turnK !== null) {
      let maxTs: string | null = null;
      maxTs = maxIsoTimestamp(maxTs, val.startedAt);
      maxTs = maxIsoTimestamp(maxTs, val.finishedAt);
      maxTs = maxIsoTimestamp(maxTs, val.createdAt);
      maxTs = maxIsoTimestamp(maxTs, val.completedAt);
      lifecycle.push({
        id: ch.id,
        kind: 'turn',
        cid: turnK.conversationId,
        status: typeof val.status === 'string' ? val.status : '',
        ...(maxTs === null ? {} : { maxTs }),
      });
      continue;
    }

    const sbK = parseSidebandKey(ch.id);
    if (sbK !== null) {
      lifecycle.push({
        id: ch.id,
        kind: 'sideband',
        cid: sbK.conversationId,
        status: typeof val.status === 'string' ? val.status : '',
      });
      continue;
    }

    if (ch.id.startsWith(INTERACTION_PREFIX)) {
      lifecycle.push({
        id: ch.id,
        kind: 'interaction',
        cid: typeof val.conversationId === 'string' ? val.conversationId : '',
        status: typeof val.status === 'string' ? val.status : '',
      });
      continue;
    }

    const inboxK = parseConvChildKey(ch.id, ':inbox:');
    if (inboxK !== null) {
      const hasArtifacts = Array.isArray(val.artifactRefs) && val.artifactRefs.length > 0;
      lifecycle.push({
        id: ch.id,
        kind: 'inbox',
        cid: inboxK.conversationId,
        status: typeof val.status === 'string' ? val.status : '',
        ...(typeof val.wake === 'string' ? { wake: val.wake } : {}),
        ...(hasArtifacts ? { hasArtifacts: true as const } : {}),
      });
      continue;
    }

    const pdK = parseConvChildKey(ch.id, ':pending-directive:');
    if (pdK !== null) {
      lifecycle.push({
        id: ch.id,
        kind: 'pending-directive',
        cid: pdK.conversationId,
        status: typeof val.status === 'string' ? val.status : '',
      });
      continue;
    }

    if (ch.id.startsWith('delegation:')) {
      const targetCid = typeof val.targetConversationId === 'string' ? val.targetConversationId : '';
      const delegatorCid = typeof val.delegatorConversationId === 'string' ? val.delegatorConversationId : undefined;
      const delegatorTurnId = typeof val.delegatorTurnId === 'string' ? val.delegatorTurnId : undefined;
      const deliveredToDelegator = typeof val.deliveredToDelegator === 'boolean' ? val.deliveredToDelegator : undefined;
      const observedByDelegator = typeof val.observedByDelegator === 'boolean' ? val.observedByDelegator : undefined;
      const hasArtifacts = Array.isArray(val.artifactRefs) && val.artifactRefs.length > 0;
      lifecycle.push({
        id: ch.id,
        kind: 'delegation',
        cid: targetCid,
        status: typeof val.status === 'string' ? val.status : '',
        ...(delegatorCid === undefined ? {} : { delegatorCid }),
        ...(delegatorTurnId === undefined ? {} : { delegatorTurnId }),
        ...(deliveredToDelegator === undefined ? {} : { deliveredToDelegator }),
        ...(observedByDelegator === undefined ? {} : { observedByDelegator }),
        ...(hasArtifacts ? { hasArtifacts: true as const } : {}),
      });
      continue;
    }

    if (ch.id.startsWith(SUBTREE_CLOSE_PREFIX)) {
      const targetCid = typeof val.targetConversationId === 'string' && val.targetConversationId.length > 0
        ? val.targetConversationId
        : ch.id.slice(SUBTREE_CLOSE_PREFIX.length);
      lifecycle.push({
        id: ch.id,
        kind: 'subtree-close',
        cid: targetCid,
        status: typeof val.status === 'string' ? val.status : '',
      });
      continue;
    }

    if (ch.id.startsWith(SUBTREE_REPARENT_PREFIX)) {
      const targetCid = typeof val.targetId === 'string' && val.targetId.length > 0
        ? val.targetId
        : ch.id.slice(SUBTREE_REPARENT_PREFIX.length);
      lifecycle.push({
        id: ch.id,
        kind: 'subtree-reparent',
        cid: targetCid,
        status: typeof val.status === 'string' ? val.status : '',
      });
      continue;
    }

    if (ch.id.startsWith(CONVERSATION_PREFIX)) {
      const cid = ch.id.slice(CONVERSATION_PREFIX.length);
      const binding = isJsonObject(val.activeBinding) ? val.activeBinding : null;
      const loadedSkills = binding !== null && Array.isArray(binding.loadedSkills)
        ? binding.loadedSkills.filter((s): s is string => typeof s === 'string')
        : [];
      lifecycle.push({
        id: ch.id,
        kind: 'conversation',
        cid,
        status: typeof val.lifecycle === 'string' ? val.lifecycle : '',
        ...(typeof val.profileKey === 'string' ? { profileKey: val.profileKey } : {}),
        ...(binding !== null && typeof binding.model === 'string' ? { model: binding.model } : {}),
        ...(binding !== null && typeof binding.instructionPreset === 'string' ? { instructionPreset: binding.instructionPreset } : {}),
        ...(binding !== null && typeof binding.settlePreset === 'string' ? { settlePreset: binding.settlePreset } : {}),
        ...(loadedSkills.length === 0 ? {} : { loadedSkills }),
      });
    }
  }

  const hasTimeline = tlNodes.length > 0 || tlBranches.length > 0 || tlPoints.length > 0 || tlCurrent !== undefined;
  if (
    messages.length === 0
    && attempts.length === 0
    && calls.length === 0
    && requests.length === 0
    && lifecycle.length === 0
    && !hasTimeline
  ) {
    return undefined;
  }

  const timeline: TimelineRowMeta | undefined = hasTimeline
    ? {
        ...(tlNodes.length === 0 ? {} : { nodes: tlNodes }),
        ...(tlBranches.length === 0 ? {} : { branches: tlBranches }),
        ...(tlPoints.length === 0 ? {} : { points: tlPoints }),
        ...(tlCurrent === undefined ? {} : { current: tlCurrent }),
      }
    : undefined;

  return {
    ...(messages.length === 0 ? {} : { messages }),
    ...(attempts.length === 0 ? {} : { attempts }),
    ...(calls.length === 0 ? {} : { calls }),
    ...(requests.length === 0 ? {} : { requests }),
    ...(lifecycle.length === 0 ? {} : { lifecycle }),
    ...(timeline === undefined ? {} : { timeline }),
  };
}

function digestOfCanonicalValue(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex');
}

/** Zero-copy overlay view combining a read-only base map with a small list of pending changes,
 *  preserving O(working_set) `BranchMetaView` lookup when `base` is backed by a `BranchMetaView`. */
export class OverlayRecords implements ReadonlyMap<string, unknown> {
  private readonly overlay = new Map<string, unknown>();

  constructor(
    private readonly base: ReadonlyMap<string, unknown>,
    changes: readonly Change[],
    nextSeq = Number.MAX_SAFE_INTEGER,
  ) {
    for (const ch of changes) {
      this.overlay.set(ch.id, ch.value);
    }
    const baseMeta = getBranchMetaView(base);
    if (baseMeta !== undefined) {
      const overlayRow = extractRowMeta(changes, ref => baseMeta.requestByRef(ref)?.meta);
      const overridden = new Set<string>(this.overlay.keys());
      const valueMap = this.overlay;
      const overlayView: BranchMetaView = {
        messagesForConversation(cid: string): readonly IndexedMessageSlot[] {
          const baseSlots = baseMeta.messagesForConversation(cid);
          const added = overlayRow?.messages?.filter(m => m.cid === cid) ?? [];
          if (added.length === 0) {
            let anyOverridden = false;
            for (const s of baseSlots) {
              if (overridden.has(messageKey(cid, s.meta.index))) {
                anyOverridden = true;
                break;
              }
            }
            if (!anyOverridden) return baseSlots;
          }
          const byIdx = new Map<number, IndexedMessageSlot>();
          for (const s of baseSlots) {
            if (!overridden.has(messageKey(cid, s.meta.index))) {
              byIdx.set(s.meta.index, s);
            }
          }
          for (const m of added) {
            byIdx.set(m.index, { seq: nextSeq, meta: m });
          }
          return [...byIdx.values()].sort((a, b) => a.meta.index - b.meta.index);
        },
        allMessages(): readonly IndexedMessageSlot[] {
          const baseAll = baseMeta.allMessages();
          const added = overlayRow?.messages ?? [];
          if (added.length === 0) {
            return baseAll.filter(s => !overridden.has(messageKey(s.meta.cid, s.meta.index)));
          }
          const out = baseAll.filter(s => !overridden.has(messageKey(s.meta.cid, s.meta.index)));
          for (const m of added) out.push({ seq: nextSeq, meta: m });
          return out;
        },
        calls(cid?: string): readonly IndexedCallSlot[] {
          const baseCalls = baseMeta.calls(cid);
          const added = (overlayRow?.calls ?? []).filter(c => cid === undefined || c.conversationId === cid);
          const out = baseCalls.filter(s => !overridden.has(`${CALL_PREFIX}${s.meta.callRef}`));
          for (const c of added) out.push({ seq: nextSeq, meta: c });
          return out;
        },
        callByRef(callRef: string): IndexedCallSlot | undefined {
          const key = `${CALL_PREFIX}${callRef}`;
          if (overridden.has(key)) {
            const hit = overlayRow?.calls?.find(c => c.callRef === callRef);
            return hit === undefined ? undefined : { seq: nextSeq, meta: hit };
          }
          return baseMeta.callByRef(callRef);
        },
        firstCallChangeIndex(callRef: string): number | undefined {
          const baseIdx = baseMeta.firstCallChangeIndex?.(callRef);
          if (baseIdx !== undefined) return baseIdx;
          return overlayRow?.calls?.find(c => c.callRef === callRef)?.changeIndex;
        },
        attempts(): readonly IndexedAttemptSlot[] {
          const baseAttempts = baseMeta.attempts();
          const added = overlayRow?.attempts ?? [];
          const out = baseAttempts.filter(s => !overridden.has(s.meta.key));
          for (const a of added) {
            out.push({ seq: nextSeq, digest: digestOfCanonicalValue(valueMap.get(a.key)), meta: a });
          }
          return out;
        },
        attemptByKey(key: string): IndexedAttemptSlot | undefined {
          if (overridden.has(key)) {
            const hit = overlayRow?.attempts?.find(a => a.key === key);
            return hit === undefined ? undefined : { seq: nextSeq, digest: digestOfCanonicalValue(valueMap.get(key)), meta: hit };
          }
          return baseMeta.attemptByKey?.(key);
        },
        latestCalibrationSample(cid: string): CalibrationSampleSlot | undefined {
          let best = baseMeta.latestCalibrationSample?.(cid);
          const added = overlayRow?.attempts;
          if (added === undefined || added.length === 0) return best;
          for (const m of added) {
            if (m.conversationId !== cid || m.purpose !== 'turn' || m.status === 'pending') continue;
            if (!m.finalFields?.includes('input')) continue;
            const input = m.usage?.input;
            if (typeof input !== 'number' || !Number.isSafeInteger(input) || input <= 0) continue;
            const reqKey = `${REQUEST_PREFIX}${m.ref}`;
            const reqCommitSeq = baseMeta.firstCommitSeq(reqKey) ?? (overridden.has(reqKey) ? nextSeq : undefined);
            if (reqCommitSeq === undefined) continue;
            if (
              best === undefined
              || reqCommitSeq > best.requestCommitSeq
              || (reqCommitSeq === best.requestCommitSeq && m.number > best.attemptNumber)
            ) {
              best = {
                requestCommitSeq: reqCommitSeq,
                attemptNumber: m.number,
                requestRef: m.ref,
                model: m.model,
                input,
              };
            }
          }
          return best;
        },
        allPhysicalAttempts(): readonly IndexedAttemptSlot[] {
          const baseAttempts = baseMeta.allPhysicalAttempts();
          const added = overlayRow?.attempts ?? [];
          const out = baseAttempts.filter(s => !overridden.has(s.meta.key));
          for (const a of added) {
            out.push({ seq: nextSeq, digest: digestOfCanonicalValue(valueMap.get(a.key)), meta: a });
          }
          return out;
        },
        requests(cid?: string): readonly IndexedRequestSlot[] {
          const baseReqs = baseMeta.requests(cid);
          const added = (overlayRow?.requests ?? []).filter(r => cid === undefined || r.conversationId === cid);
          const out = baseReqs.filter(s => !overridden.has(`${REQUEST_PREFIX}${s.meta.requestRef}`));
          for (const r of added) out.push({ seq: nextSeq, meta: r });
          return out;
        },
        ...(baseMeta.allPhysicalRequests === undefined
          ? {}
          : {
              allPhysicalRequests(): readonly IndexedRequestSlot[] {
                const baseAll = baseMeta.allPhysicalRequests!();
                const added = overlayRow?.requests ?? [];
                if (added.length === 0) return baseAll;
                return [...baseAll, ...added.map(r => ({ seq: nextSeq, meta: r }))];
              },
            }),
        requestByRef(requestRef: string): IndexedRequestSlot | undefined {
          const key = `${REQUEST_PREFIX}${requestRef}`;
          if (overridden.has(key)) {
            const hit = overlayRow?.requests?.find(r => r.requestRef === requestRef);
            return hit === undefined ? undefined : { seq: nextSeq, meta: hit };
          }
          return baseMeta.requestByRef(requestRef);
        },
        lifecycleByKind(kind: LifecycleMetaKind, cid?: string): readonly IndexedLifecycleSlot[] {
          const baseItems = baseMeta.lifecycleByKind(kind, cid);
          const added = (overlayRow?.lifecycle ?? []).filter(l => l.kind === kind && (cid === undefined || l.cid === cid));
          const out = baseItems.filter(s => !overridden.has(s.meta.id));
          for (const l of added) out.push({ seq: nextSeq, meta: l });
          return out;
        },
        delegationsForTurn(delegatorCid: string, delegatorTurnId: string): readonly IndexedLifecycleSlot[] {
          const baseItems = baseMeta.delegationsForTurn !== undefined
            ? baseMeta.delegationsForTurn(delegatorCid, delegatorTurnId)
            : baseMeta.lifecycleByKind('delegation').filter(
                s => s.meta.delegatorCid === delegatorCid && s.meta.delegatorTurnId === delegatorTurnId,
              );
          const added = (overlayRow?.lifecycle ?? []).filter(
            l => l.kind === 'delegation' && l.delegatorCid === delegatorCid && l.delegatorTurnId === delegatorTurnId,
          );
          const out = baseItems.filter(s => !overridden.has(s.meta.id));
          for (const l of added) out.push({ seq: nextSeq, meta: l });
          return out;
        },
        firstCommitSeq(id: string): number | undefined {
          const existing = baseMeta.firstCommitSeq(id);
          if (existing !== undefined) return existing;
          return overridden.has(id) ? nextSeq : undefined;
        },
        ...(baseMeta.readRequestAnnouncedToolPool === undefined
          ? {}
          : { readRequestAnnouncedToolPool: ref => baseMeta.readRequestAnnouncedToolPool!(ref) }),
        ...(baseMeta.readRequestResponse === undefined
          ? {}
          : { readRequestResponse: ref => baseMeta.readRequestResponse!(ref) }),
      };
      attachBranchMetaView(this, overlayView);
    }
  }

  has(key: string): boolean {
    return this.overlay.has(key) || this.base.has(key);
  }

  get(key: string): unknown {
    return this.overlay.has(key) ? this.overlay.get(key) : this.base.get(key);
  }

  get size(): number {
    let extra = 0;
    for (const k of this.overlay.keys()) {
      if (!this.base.has(k)) extra += 1;
    }
    return this.base.size + extra;
  }

  *keys(): MapIterator<string> {
    for (const k of this.base.keys()) yield k;
    for (const k of this.overlay.keys()) {
      if (!this.base.has(k)) yield k;
    }
  }

  *entries(): MapIterator<[string, unknown]> {
    for (const k of this.keys()) {
      yield [k, this.get(k)];
    }
  }

  *values(): MapIterator<unknown> {
    for (const k of this.keys()) {
      yield this.get(k);
    }
  }

  [Symbol.iterator](): MapIterator<[string, unknown]> {
    return this.entries();
  }

  forEach(callback: (value: unknown, key: string, map: ReadonlyMap<string, unknown>) => void, thisArg?: unknown): void {
    for (const [k, v] of this.entries()) {
      callback.call(thisArg, v, k, this);
    }
  }
}

/** Compute deterministic session summary metadata (including cross-language `updatedAt` and `rootProfileId` fallback)
 *  from working-set records + `BranchMetaView` with ZERO historical message/turn `pread`s. */
export function computeBranchSummary(params: {
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly activeBranchId: string | null;
  readonly activeBranchRecord?: Record<string, unknown> | null;
  readonly rewindRecordsToActiveBranch?: readonly Record<string, unknown>[];
}): JournalManifestSummary | null {
  const { branchRecords, activeBranchId, activeBranchRecord, rewindRecordsToActiveBranch } = params;
  const rawMeta = branchRecords.get('session:meta');
  if (!isJsonObject(rawMeta) || typeof rawMeta.createdAt !== 'string') return null;
  const rootConvId = typeof rawMeta.rootConversationId === 'string' ? rawMeta.rootConversationId : 'main';
  const foregroundConversationId = typeof rawMeta.foregroundConversationId === 'string'
    ? rawMeta.foregroundConversationId
    : rootConvId;

  let updatedAt: string | null = maxIsoTimestamp(null, rawMeta.createdAt);
  updatedAt = maxIsoTimestamp(updatedAt, rawMeta.updatedAt);
  let rootProfileId = typeof rawMeta.rootProfileId === 'string' && rawMeta.rootProfileId.length > 0
    ? rawMeta.rootProfileId
    : '';

  const conversationMessageCounts: Record<string, number> = {};
  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const conv = branchRecords.get(key);
    if (!isJsonObject(conv)) continue;
    updatedAt = maxIsoTimestamp(updatedAt, conv.createdAt);
    if (cid === rootConvId && rootProfileId.length === 0 && typeof conv.profileKey === 'string') {
      rootProfileId = conv.profileKey;
    }
    const msgCount = typeof conv.messageCount === 'number' && Number.isSafeInteger(conv.messageCount) && conv.messageCount >= 0
      ? conv.messageCount
      : 0;
    conversationMessageCounts[cid] = msgCount;
  }

  const binding = branchRecords.get('session:binding');
  if (isJsonObject(binding)) {
    updatedAt = maxIsoTimestamp(updatedAt, binding.boundAt);
  }
  if (activeBranchRecord != null && isJsonObject(activeBranchRecord)) {
    updatedAt = maxIsoTimestamp(updatedAt, activeBranchRecord.createdAt);
  }
  for (const rw of rewindRecordsToActiveBranch ?? []) {
    if (isJsonObject(rw)) {
      updatedAt = maxIsoTimestamp(updatedAt, rw.createdAt);
    }
  }

  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    // Recompute exact visible message counts per conversation and max message/turn timestamps with 0 preads.
    const countsByCid = new Map<string, number>();
    for (const slot of metaView.allMessages()) {
      updatedAt = maxIsoTimestamp(updatedAt, slot.meta.recordedAt ?? slot.meta.createdAt);
      if (slot.meta.role === 'system') continue;
      countsByCid.set(slot.meta.cid, (countsByCid.get(slot.meta.cid) ?? 0) + 1);
    }
    for (const cid of Object.keys(conversationMessageCounts)) {
      conversationMessageCounts[cid] = countsByCid.get(cid) ?? 0;
    }
    for (const turnSlot of metaView.lifecycleByKind('turn')) {
      updatedAt = maxIsoTimestamp(updatedAt, turnSlot.meta.maxTs);
    }
  } else {
    const countsByCid = new Map<string, number>();
    for (const key of branchRecords.keys()) {
      const mk = parseMessageKey(key);
      if (mk !== null) {
        const msg = branchRecords.get(key);
        if (isJsonObject(msg)) {
          updatedAt = maxIsoTimestamp(updatedAt, msg.createdAt);
          if (msg.role !== 'system') {
            countsByCid.set(mk.conversationId, (countsByCid.get(mk.conversationId) ?? 0) + 1);
          }
        }
        continue;
      }
      const tk = parseTurnKey(key);
      if (tk !== null) {
        const turn = branchRecords.get(key);
        if (isJsonObject(turn)) {
          updatedAt = maxIsoTimestamp(updatedAt, turn.startedAt);
          updatedAt = maxIsoTimestamp(updatedAt, turn.finishedAt);
          updatedAt = maxIsoTimestamp(updatedAt, turn.createdAt);
          updatedAt = maxIsoTimestamp(updatedAt, turn.completedAt);
        }
      }
    }
    for (const cid of Object.keys(conversationMessageCounts)) {
      conversationMessageCounts[cid] = countsByCid.get(cid) ?? 0;
    }
  }

  return {
    createdAt: rawMeta.createdAt,
    updatedAt: updatedAt ?? rawMeta.createdAt,
    rootProfileId,
    foregroundConversationId,
    conversationMessageCounts,
    ...(activeBranchId === null ? {} : { activeBranchId }),
    ...(isJsonObject(rawMeta.metadata) ? { metadata: JSON.parse(JSON.stringify(rawMeta.metadata)) as Record<string, unknown> } : {}),
  };
}
