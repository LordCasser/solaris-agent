/** Model-visible projection of one tool result: bounded text derived from evidence. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { canPersist, clone } from '../../util/json.js';
import { materialize, nonFiniteNumber } from './evidence.js';
import type { CallEvidence } from './records.js';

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

    `toModel` runs on an independent copy of the value; the artifact
    reference line and the truncation marker always stay visible inside the
    byte bound. The projection never changes the stored evidence.

    Inline evidence whose projection outgrew the bound materializes that same
    value as an artifact first, so the truncation marker carries a reference
    the model can actually read back instead of a dead marker. */
export function projectedContent(tool: ToolDefinition, evidence: CallEvidence, value: unknown, artifactsDir: string, qualify?: () => void): string {
  const base = baseText(tool, value);
  qualify?.();
  const line = 'artifactRef' in evidence ? artifactLine(evidence) : inlineLine(value, base, artifactsDir);
  const bytes = Buffer.from(base, 'utf8');
  if (bytes.length + Buffer.byteLength(line, 'utf8') <= MODEL_OUTPUT_BYTES) return `${base}${line}`;
  const end = cutBoundary(bytes, MODEL_OUTPUT_BYTES - Buffer.byteLength(line, 'utf8') - TRUNCATED.length);
  return `${bytes.subarray(0, end).toString('utf8')}${TRUNCATED}${line}`;
}

/** The reference line of one amplified inline projection; empty when it fits. */
function inlineLine(value: unknown, base: string, artifactsDir: string): string {
  if (Buffer.byteLength(base, 'utf8') <= MODEL_OUTPUT_BYTES) return '';
  return `\n[artifact:${materialize(value, artifactsDir)}]`;
}

/** The bounded receipt text of one failed or refused call. */
export function errorContent(code: string, message: string): string {
  return boundedText(`${code}: ${message}`);
}
