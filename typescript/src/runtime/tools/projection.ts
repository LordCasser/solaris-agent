/** Model-visible projection of one tool result: bounded text derived from evidence. */
import {
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  ERROR_CONTENT_MAX_BYTES,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
} from '../../definitions/profile.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import { publicDiagnostics } from '../../llm/transportDiagnostics.js';
import type { StoredMessagePart } from '../../llm/types.js';
import {
  alignUtf8Down,
  canPersist,
  clone,
  isJsonObject,
  nextUtf8CodepointEnd,
  sanitizeUtf8String,
  serializedInnerJsonBytes,
  serializedPrefix,
} from '../../util/json.js';
import { addressDisplay, materialize, nonFiniteNumber, producerRef } from './evidence.js';
import {
  persistValidatedParts,
  validateInputContentParts,
  type ValidatedContentPart,
} from './imageArtifact.js';
import { MODEL_OUTPUT_BYTES, type CallContinuation, type CallEvidence } from './records.js';

export { MODEL_OUTPUT_BYTES };

const TRUNCATED = '\n[truncated]';

/** JSON text of one evidence value, refusing numbers JSON cannot spell.

    `clone` is `JSON.parse(JSON.stringify(...))` and would hand `toModel` a
    `null` where the host returned `NaN`. The same spelling would become the
    default projection. Status matches Python: 400. */
function jsonText(value: unknown): string | undefined {
  try {
    return JSON.stringify(value, (_key, item: unknown) => {
      if (nonFiniteNumber(item)) throw new ServiceError('invalid-tool-projection');
      return item;
    });
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    // A length the engine cannot spell is the same projection failure as a
    // non-finite number: the model must not see a stand-in, and the call
    // must not close as `internal-error`.
    if (error instanceof RangeError) throw new ServiceError('invalid-tool-projection');
    throw error;
  }
}

/** The base text of one projection: the host callback, else bounded JSON. */
function baseText(tool: ToolDefinition, value: unknown): string {
  const encoded = jsonText(value);
  if (tool.toModel === undefined) return encoded as string;
  // A root `undefined` or function has no JSON text. `clone` throws on that
  // input; keep the same failure instead of inventing a copy.
  const copy = encoded === undefined ? clone(value) : JSON.parse(encoded) as unknown;
  const text = tool.toModel(copy);
  if (typeof text !== 'string') throw new Error('toModel must return text');
  // The running mark is already durable. A lone surrogate cannot be spelled
  // as UTF-8; leaving it for the terminal batch makes Journal refuse that
  // batch (`invalid-json`) and the call stays `running`. Judge the host text
  // with the same rule as evidence, before the receipt is staged. A non-string
  // stays the projection failure it already is (`toModel must return text`).
  if (!canPersist(text)) throw new ServiceError('invalid-tool-result');
  return text;
}

/** The artifact reference line; empty while the evidence stays inline. */
function artifactLine(evidence: CallEvidence): string {
  return 'artifactRef' in evidence ? `\n[artifact:${evidence.artifactRef}]` : '';
}

/** The producer a truncated receipt is published for. Session id is read only then. */
export type ContinuationProducer = {
  callRef: string;
  sessionId(): string;
};

/** Model text plus optional multimodal parts and producer link, when a suffix was omitted. */
export type ProjectedReceipt = {
  content: string;
  parts?: readonly StoredMessagePart[];
  continuation?: CallContinuation;
};

/** Bound one standalone text under `maxSerializedBytes` (defaults to `ERROR_CONTENT_MAX_BYTES = 8,192`), marking any omission. */
export function boundedText(text: string, maxSerializedBytes = ERROR_CONTENT_MAX_BYTES): string {
  if (serializedInnerJsonBytes(text) <= maxSerializedBytes) return text;
  const suffixBytes = serializedInnerJsonBytes(TRUNCATED);
  const prefixBudget = Math.max(0, maxSerializedBytes - suffixBytes);
  const prefix = serializedPrefix(text, prefixBudget);
  return `${prefix}${TRUNCATED}`;
}

/** Project one stored evidence into the receipt text the model sees.

    `toModel` runs on an independent copy of the value, once. Display text
    that fits `effectiveLimit` (by `serializedInnerJsonBytes`, including any
    `[artifact:...]` line when the evidence is already a file) keeps the inline
    receipt. Text past the bound, when a producer is supplied, keeps a
    code-point prefix and the two continuation lines. The stored evidence is not
    rewritten.

    Without a producer the previous marker remains. That caller cannot record
    a `p1.` link, so it must not publish one. */
export function projectedContent(
  tool: ToolDefinition,
  evidence: CallEvidence,
  value: unknown,
  artifactsDir: string,
  qualify?: () => void,
  producer?: undefined,
  effectiveLimit?: number,
): string;
export function projectedContent(
  tool: ToolDefinition,
  evidence: CallEvidence,
  value: unknown,
  artifactsDir: string,
  qualify: (() => void) | undefined,
  producer: ContinuationProducer,
  effectiveLimit?: number,
): ProjectedReceipt;
export function projectedContent(
  tool: ToolDefinition,
  evidence: CallEvidence,
  value: unknown,
  artifactsDir: string,
  qualify?: () => void,
  producer?: ContinuationProducer,
  effectiveLimit = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
): string | ProjectedReceipt {
  const base = baseText(tool, value);
  qualify?.();
  if (producer === undefined) {
    return legacyReceipt(evidence, value, base, artifactsDir, effectiveLimit);
  }
  const line = 'artifactRef' in evidence ? artifactLine(evidence) : '';
  const combined = `${base}${line}`;
  if (serializedInnerJsonBytes(combined) <= effectiveLimit) {
    return { content: combined };
  }
  return continuedReceipt(evidence, base, artifactsDir, producer, effectiveLimit, effectiveLimit);
}

/** The receipt used before continuation links: an artifact line, then the old truncation mark. */
function legacyReceipt(
  evidence: CallEvidence,
  value: unknown,
  base: string,
  artifactsDir: string,
  effectiveLimit: number,
): string {
  const line = 'artifactRef' in evidence ? artifactLine(evidence) : inlineLine(value, base, artifactsDir, effectiveLimit);
  const combined = `${base}${line}`;
  if (serializedInnerJsonBytes(combined) <= effectiveLimit) return combined;
  const suffix = `${TRUNCATED}${line}`;
  const prefixBudget = Math.max(0, effectiveLimit - serializedInnerJsonBytes(suffix));
  const prefix = serializedPrefix(base, prefixBudget);
  return `${prefix}${suffix}`;
}

/** Prefix plus the two continuation lines, and the link that names their bytes.

    The session id is resolved before any new file, so a missing session writes
    nothing. The marker's decimal offset is the UTF-8 byte length of the prefix
    actually kept, found by binary search over UTF-8 code-point boundaries. */
function continuedReceipt(
  evidence: CallEvidence,
  base: string,
  artifactsDir: string,
  producer: ContinuationProducer,
  textLimit: number,
  hintLimit: number,
): ProjectedReceipt {
  const sessionId = producer.sessionId();
  const addressed = addressDisplay(artifactsDir, evidence, base);
  const continuation: CallContinuation = {
    p1: producerRef(sessionId, producer.callRef, addressed.kind),
    kind: addressed.kind,
    bytes: Buffer.byteLength(base, 'utf8'),
    digest: addressed.digest,
  };
  return { content: continuedText(Buffer.from(base, 'utf8'), continuation, textLimit, hintLimit), continuation };
}

/** One LF, the source line, and the `read_artifact` call. No trailing newline. */
function continuationMarker(continuation: CallContinuation, offset: number, hintLimit: number): string {
  return `\n[truncated model text; source=${continuation.kind}]\nread_artifact({"artifactRef":"${continuation.p1}","offset":${String(offset)},"limit":${String(hintLimit)}})`;
}

/** The bounded receipt via binary search over UTF-8 code-point boundaries using `serializedInnerJsonBytes`. */
function continuedText(
  bytes: Buffer,
  continuation: CallContinuation,
  textLimit: number,
  hintLimit: number,
): string {
  const fits = (offset: number): boolean => {
    if (offset >= bytes.length) return false;
    const prefix = bytes.subarray(0, offset).toString('utf8');
    const marker = continuationMarker(continuation, offset, hintLimit);
    return serializedInnerJsonBytes(`${prefix}${marker}`) <= textLimit;
  };
  if (!fits(0)) {
    throw new ServiceError('invalid-tool-projection');
  }
  let lo = 0;
  let hi = alignUtf8Down(bytes, Math.min(bytes.length - 1, textLimit));
  while (lo < hi) {
    const midRaw = Math.floor((lo + hi + 1) / 2);
    let mid = alignUtf8Down(bytes, midRaw);
    if (mid <= lo) mid = nextUtf8CodepointEnd(bytes, lo);
    if (mid < bytes.length && fits(mid)) {
      lo = mid;
    } else {
      hi = alignUtf8Down(bytes, mid - 1);
    }
  }
  return `${bytes.subarray(0, lo).toString('utf8')}${continuationMarker(continuation, lo, hintLimit)}`;
}

/** The reference line of one amplified inline projection; empty when it fits. */
function inlineLine(value: unknown, base: string, artifactsDir: string, effectiveLimit: number): string {
  if (serializedInnerJsonBytes(base) <= effectiveLimit) return '';
  return `\n[artifact:${materialize(value, artifactsDir)}]`;
}

/** Project a domain tool result using `toModelParts` when declared, else `projectedContent`.
 *  Multiple text parts from `toModelParts` are joined with `"\n"`; because `parts` are persisted alongside
 *  `content`, the text budget is halved (`max(1_024, floor(effectiveLimit / 2))`) while continuation hints
 *  still advertise `"limit": effectiveLimit` and preserve all image parts. */
export function projectedToolReceipt(
  tool: ToolDefinition,
  evidence: CallEvidence,
  value: unknown,
  artifactsDir: string,
  producer: ContinuationProducer,
  effectiveLimit = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
): ProjectedReceipt {
  if (tool.toModelParts !== undefined) {
    const encoded = jsonText(value);
    const copy = encoded === undefined ? clone(value) : (JSON.parse(encoded) as unknown);
    const rawParts = tool.toModelParts(copy);
    const validated = validateInputContentParts(rawParts, {
      allowEmpty: false,
      structureErrorCode: 'invalid-tool-result',
    });
    const textSegments: string[] = [];
    let firstTextIdx = -1;
    for (let i = 0; i < validated.parts.length; i += 1) {
      const part = validated.parts[i]!;
      if (part.type === 'text') {
        if (firstTextIdx === -1) firstTextIdx = i;
        textSegments.push(part.text);
      }
    }
    const textLimit = Math.max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, Math.floor(effectiveLimit / 2));
    const joinedText = textSegments.join('\n');
    if (serializedInnerJsonBytes(joinedText) <= textLimit) {
      return {
        content: joinedText,
        parts: persistValidatedParts(validated.parts, artifactsDir),
      };
    }
    const continued = continuedReceipt(evidence, joinedText, artifactsDir, producer, textLimit, effectiveLimit);
    const boundedParts: ValidatedContentPart[] = [];
    let insertedText = false;
    for (let i = 0; i < validated.parts.length; i += 1) {
      const part = validated.parts[i]!;
      if (part.type === 'image') {
        boundedParts.push(part);
      } else if (!insertedText && i === firstTextIdx) {
        boundedParts.push({ type: 'text', text: continued.content });
        insertedText = true;
      }
    }
    if (!insertedText) {
      boundedParts.push({ type: 'text', text: continued.content });
    }
    return {
      content: continued.content,
      parts: persistValidatedParts(boundedParts, artifactsDir),
      continuation: continued.continuation,
    };
  }
  return projectedContent(tool, evidence, value, artifactsDir, undefined, producer, effectiveLimit);
}

/** The bounded structured JSON receipt text of one failed or refused call (decoupled at `<= 8,192` serialized bytes). */
export function errorContent(code: string, message: string): string {
  return boundedText(JSON.stringify({ error: { code, message } }), ERROR_CONTENT_MAX_BYTES);
}

const MAX_ERROR_CODE_SERIALIZED_BYTES = 256;

export type BoundedErrorOutcome = {
  readonly content: string;
  readonly error: {
    readonly code: string;
    readonly message: string;
    readonly details?: Record<string, unknown>;
  };
};

function fitBoundedErrorMessage(
  code: string,
  message: string,
  details: Record<string, unknown> | undefined,
  maxBytes: number,
): { readonly content: string; readonly message: string } | null {
  const encode = (msg: string): string =>
    JSON.stringify({
      error: {
        code,
        message: msg,
        ...(details === undefined ? {} : { details }),
      },
    });

  const full = encode(message);
  if (serializedInnerJsonBytes(full) <= maxBytes) {
    return { content: full, message };
  }
  const empty = encode('');
  if (serializedInnerJsonBytes(empty) > maxBytes) {
    return null;
  }

  const bytes = Buffer.from(message, 'utf8');
  const search = (suffix: string): { readonly content: string; readonly message: string } | null => {
    if (serializedInnerJsonBytes(encode(suffix)) > maxBytes) return null;
    let lo = 0;
    let hi = alignUtf8Down(bytes, bytes.length);
    while (lo < hi) {
      const midRaw = Math.floor((lo + hi + 1) / 2);
      let mid = alignUtf8Down(bytes, midRaw);
      if (mid <= lo) mid = nextUtf8CodepointEnd(bytes, lo);
      if (mid > bytes.length) break;
      const candidate = `${bytes.subarray(0, mid).toString('utf8')}${suffix}`;
      if (serializedInnerJsonBytes(encode(candidate)) <= maxBytes) {
        lo = mid;
      } else {
        hi = alignUtf8Down(bytes, mid - 1);
      }
    }
    const finalMsg = `${bytes.subarray(0, lo).toString('utf8')}${suffix}`;
    return { content: encode(finalMsg), message: finalMsg };
  };

  return search(TRUNCATED) ?? search('') ?? { content: empty, message: '' };
}

/** Build a synchronized bounded JSON receipt AND `CallRecord.error` strictly within `maxSerializedBytes`
 *  (default `ERROR_CONTENT_MAX_BYTES = 8,192`):
 *  - Clamps `code` to `<= 256` serialized UTF-8 bytes even on the fast path;
 *  - Truncates `message` by UTF-8 code-point binary search while preserving structured `details`;
 *  - Drops `details` ONLY if `{ code, message: "", details }` itself still exceeds the budget. */
export function boundedErrorReceiptAndRecord(
  code: string,
  message: string,
  details?: Record<string, unknown>,
  maxSerializedBytes = ERROR_CONTENT_MAX_BYTES,
): BoundedErrorOutcome {
  const cleanCode = sanitizeUtf8String(code);
  const safeCode = serializedInnerJsonBytes(cleanCode) <= MAX_ERROR_CODE_SERIALIZED_BYTES
    ? cleanCode
    : serializedPrefix(cleanCode, MAX_ERROR_CODE_SERIALIZED_BYTES);
  const safeMessage = canPersist(message) ? message : '';
  const safeDetails = details !== undefined && isJsonObject(details) && canPersist(details)
    ? clone(details)
    : undefined;

  if (safeDetails !== undefined) {
    const fitted = fitBoundedErrorMessage(safeCode, safeMessage, safeDetails, maxSerializedBytes);
    if (fitted !== null) {
      return {
        content: fitted.content,
        error: { code: safeCode, message: fitted.message, details: safeDetails },
      };
    }
  }
  const withoutDetails = fitBoundedErrorMessage(safeCode, safeMessage, undefined, maxSerializedBytes);
  if (withoutDetails !== null) {
    return {
      content: withoutDetails.content,
      error: { code: safeCode, message: withoutDetails.message },
    };
  }
  const fallback = JSON.stringify({ error: { code: safeCode, message: '' } });
  return {
    content: boundedText(fallback, maxSerializedBytes),
    error: { code: safeCode, message: '' },
  };
}

/** Build capability-aware, sanitized, bounded error receipt & `CallRecord.error` for all collaboration tools. */
export function collaborationErrorReceiptAndRecord(
  err: unknown,
  toolName: string,
  callerCanSpawn: boolean,
): BoundedErrorOutcome {
  let code = 'tool-error';
  let details: Record<string, unknown> | undefined;
  let defaultMessage = `${toolName} failed`;

  if (err instanceof ModelError) {
    code = err.code;
    const diag = publicDiagnostics(err.code, err.details);
    if (diag !== undefined) {
      details = clone(diag as Record<string, unknown>);
    }
    defaultMessage = err.message || `${toolName} model call failed (${code}).`;
  } else if (err instanceof ServiceError) {
    code = err.code;
    if (err.details !== undefined && isJsonObject(err.details)) {
      details = clone(err.details);
    }
    defaultMessage = err.message || `${toolName} failed (${code}).`;
  } else if (err instanceof Error && err.message.length > 0) {
    defaultMessage = err.message;
  }

  let message = defaultMessage;
  if (code === 'target-closed') {
    if (toolName === 'conversation_configure') {
      message = callerCanSpawn
        ? 'Target conversation is closed and cannot be configured. Use conversation_ask for read-only questions or conversation_spawn to start a new child conversation.'
        : 'Target conversation is closed and cannot be configured. Use conversation_ask for read-only questions.';
    } else if (toolName === 'conversation_delegate') {
      message = callerCanSpawn
        ? 'Target conversation is closed and no longer accepts conversation_delegate. Use conversation_ask for read-only questions or conversation_spawn to start a new child conversation.'
        : 'Target conversation is closed and no longer accepts conversation_delegate. Use conversation_ask for read-only questions.';
    } else {
      message = callerCanSpawn
        ? 'Target conversation is closed and no longer accepts conversation_send. Use conversation_ask for read-only questions or conversation_spawn to start a new child conversation.'
        : 'Target conversation is closed and no longer accepts conversation_send. Use conversation_ask for read-only questions.';
    }
  } else if (code === 'target-paused' && toolName === 'conversation_delegate') {
    const pauseReason = typeof details?.pauseReason === 'string' ? details.pauseReason : undefined;
    message = pauseReason !== undefined
      ? `Target conversation is paused (${pauseReason}) and cannot accept conversation_delegate until resumed by the host.`
      : 'Target conversation is paused and cannot accept conversation_delegate until resumed by the host.';
  } else if (code === 'max-open-children' && toolName === 'conversation_spawn') {
    message = 'Open child conversation limit reached. Terminate finished persistent child conversations with conversation_terminate to free a slot.';
  }

  return boundedErrorReceiptAndRecord(code, message, details);
}
