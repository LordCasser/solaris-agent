/** Model-visible projection of one tool result: bounded text derived from evidence. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { StoredMessagePart } from '../../llm/types.js';
import { canPersist, clone } from '../../util/json.js';
import { addressDisplay, materialize, nonFiniteNumber, producerRef } from './evidence.js';
import {
  persistValidatedParts,
  validateInputContentParts,
  type ValidatedContentPart,
} from './imageArtifact.js';
import type { CallContinuation, CallEvidence } from './records.js';

/** The UTF-8 byte bound of every model-visible tool text. */
export const MODEL_OUTPUT_BYTES = 8192;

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

/** Cut one buffer at a character boundary, never below zero. */
function cutBoundary(bytes: Buffer, limit: number): number {
  let end = Math.max(0, limit);
  while (end > 0 && (bytes[end] & 0xc0) === 0x80) end -= 1;
  return end;
}

/** Bound one standalone text, marking any omission. */
export function boundedText(text: string): string {
  const bytes = Buffer.from(text, 'utf8');
  if (bytes.length <= MODEL_OUTPUT_BYTES) return text;
  const end = cutBoundary(bytes, MODEL_OUTPUT_BYTES - TRUNCATED.length);
  return `${bytes.subarray(0, end).toString('utf8')}${TRUNCATED}`;
}

/** Project one stored evidence into the receipt text the model sees.

    `toModel` runs on an independent copy of the value, once. Display text
    that fits keeps the existing receipt, including an `[artifact:...]` line
    when the evidence is already a file. Text past the bound, when a producer
    is supplied, keeps a code-point prefix and the two continuation lines.
    The stored evidence is not rewritten.

    Without a producer the previous marker remains. That caller cannot record
    a `p1.` link, so it must not publish one. */
export function projectedContent(tool: ToolDefinition, evidence: CallEvidence, value: unknown, artifactsDir: string, qualify?: () => void): string;
export function projectedContent(tool: ToolDefinition, evidence: CallEvidence, value: unknown, artifactsDir: string, qualify: (() => void) | undefined, producer: ContinuationProducer): ProjectedReceipt;
export function projectedContent(tool: ToolDefinition, evidence: CallEvidence, value: unknown, artifactsDir: string, qualify?: () => void, producer?: ContinuationProducer): string | ProjectedReceipt {
  const base = baseText(tool, value);
  qualify?.();
  if (producer === undefined || Buffer.byteLength(base, 'utf8') <= MODEL_OUTPUT_BYTES) {
    const content = legacyReceipt(evidence, value, base, artifactsDir);
    return producer === undefined ? content : { content };
  }
  return continuedReceipt(evidence, base, artifactsDir, producer);
}

/** The receipt used before continuation links: an artifact line, then the old truncation mark. */
function legacyReceipt(evidence: CallEvidence, value: unknown, base: string, artifactsDir: string): string {
  const line = 'artifactRef' in evidence ? artifactLine(evidence) : inlineLine(value, base, artifactsDir);
  const bytes = Buffer.from(base, 'utf8');
  if (bytes.length + Buffer.byteLength(line, 'utf8') <= MODEL_OUTPUT_BYTES) return `${base}${line}`;
  const end = cutBoundary(bytes, MODEL_OUTPUT_BYTES - Buffer.byteLength(line, 'utf8') - TRUNCATED.length);
  return `${bytes.subarray(0, end).toString('utf8')}${TRUNCATED}${line}`;
}

/** Prefix plus the two continuation lines, and the link that names their bytes.

    The session id is resolved before any new file, so a missing session writes
    nothing. The marker's decimal offset is the prefix actually kept, and the
    cut moves until the prefix and that exact marker fit the byte bound. */
function continuedReceipt(evidence: CallEvidence, base: string, artifactsDir: string, producer: ContinuationProducer): ProjectedReceipt {
  const sessionId = producer.sessionId();
  const addressed = addressDisplay(artifactsDir, evidence, base);
  const continuation: CallContinuation = {
    p1: producerRef(sessionId, producer.callRef, addressed.kind),
    kind: addressed.kind,
    bytes: Buffer.byteLength(base, 'utf8'),
    digest: addressed.digest,
  };
  return { content: continuedText(Buffer.from(base, 'utf8'), continuation), continuation };
}

/** One LF, the source line, and the `read_artifact` call. No trailing newline. */
function continuationMarker(continuation: CallContinuation, offset: number): string {
  return `\n[truncated model text; source=${continuation.kind}]\nread_artifact({"artifactRef":"${continuation.p1}","offset":${String(offset)},"limit":8192})`;
}

/** The bounded receipt. Digit width of `offset` is part of the marker, so the cut repeats until it fits. */
function continuedText(bytes: Buffer, continuation: CallContinuation): string {
  let offset = cutBoundary(bytes, MODEL_OUTPUT_BYTES);
  for (let pass = 0; pass < 8; pass += 1) {
    const marker = continuationMarker(continuation, offset);
    if (offset < bytes.length && offset + Buffer.byteLength(marker, 'utf8') <= MODEL_OUTPUT_BYTES) {
      return `${bytes.subarray(0, offset).toString('utf8')}${marker}`;
    }
    offset = cutBoundary(bytes, MODEL_OUTPUT_BYTES - Buffer.byteLength(marker, 'utf8'));
  }
  throw new ServiceError('invalid-tool-projection');
}

/** The reference line of one amplified inline projection; empty when it fits. */
function inlineLine(value: unknown, base: string, artifactsDir: string): string {
  if (Buffer.byteLength(base, 'utf8') <= MODEL_OUTPUT_BYTES) return '';
  return `\n[artifact:${materialize(value, artifactsDir)}]`;
}

function boundValidatedToolParts(parts: readonly ValidatedContentPart[]): {
  readonly boundedParts: ValidatedContentPart[];
  readonly boundedText: string;
} {
  let totalTextBytes = 0;
  for (const part of parts) {
    if (part.type === 'text') {
      totalTextBytes += Buffer.byteLength(part.text, 'utf8');
    }
  }
  if (totalTextBytes <= MODEL_OUTPUT_BYTES) {
    const joined = parts
      .filter((p): p is Extract<ValidatedContentPart, { type: 'text' }> => p.type === 'text')
      .map(p => p.text)
      .join('');
    return { boundedParts: [...parts], boundedText: joined };
  }

  const limit = MODEL_OUTPUT_BYTES - Buffer.byteLength(TRUNCATED, 'utf8');
  let used = 0;
  let marked = false;
  const boundedParts: ValidatedContentPart[] = [];
  const textSegments: string[] = [];

  for (const part of parts) {
    if (part.type === 'image') {
      boundedParts.push(part);
      continue;
    }
    if (marked) continue;
    const buf = Buffer.from(part.text, 'utf8');
    if (used + buf.length <= limit) {
      boundedParts.push(part);
      textSegments.push(part.text);
      used += buf.length;
      continue;
    }
    const end = cutBoundary(buf, limit - used);
    const sliced = `${buf.subarray(0, end).toString('utf8')}${TRUNCATED}`;
    boundedParts.push({ type: 'text', text: sliced });
    textSegments.push(sliced);
    marked = true;
  }

  return { boundedParts, boundedText: textSegments.join('') };
}

/** Project a domain tool result using `toModelParts` when declared, else `projectedContent`. */
export function projectedToolReceipt(
  tool: ToolDefinition,
  evidence: CallEvidence,
  value: unknown,
  artifactsDir: string,
  producer: ContinuationProducer,
): ProjectedReceipt {
  if (tool.toModelParts !== undefined) {
    const encoded = jsonText(value);
    const copy = encoded === undefined ? clone(value) : (JSON.parse(encoded) as unknown);
    const rawParts = tool.toModelParts(copy);
    const validated = validateInputContentParts(rawParts, {
      allowEmpty: false,
      structureErrorCode: 'invalid-tool-result',
    });
    const { boundedParts, boundedText: clippedText } = boundValidatedToolParts(validated.parts);
    return {
      content: clippedText,
      parts: persistValidatedParts(boundedParts, artifactsDir),
    };
  }
  return projectedContent(tool, evidence, value, artifactsDir, undefined, producer);
}

/** The bounded structured JSON receipt text of one failed or refused call (preserves Prefix KV Cache). */
export function errorContent(code: string, message: string): string {
  return boundedText(JSON.stringify({ error: { code, message } }));
}
