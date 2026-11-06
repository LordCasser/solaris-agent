/** Model-visible projection of one tool result: bounded text derived from evidence. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { clone } from '../../util/json.js';
import { materialize } from './evidence.js';
import type { CallEvidence } from './records.js';

/** The UTF-8 byte bound of every model-visible tool text. */
export const MODEL_OUTPUT_BYTES = 8192;

const TRUNCATED = '\n[truncated]';

/** The base text of one projection: the host callback, else bounded JSON. */
function baseText(tool: ToolDefinition, value: unknown): string {
  if (tool.toModel === undefined) return JSON.stringify(value);
  const text = tool.toModel(clone(value));
  if (typeof text !== 'string') throw new Error('toModel must return text');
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
