/** Complete canonical response from one caller-fixed physical snapshot. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import type { ContentBlock } from '../../llm/types.js';
import { usageOwner } from './usageScope.js';

export type ResponseView = {
  sessionId: string; requestRef: string; commitSeq: number; model: string;
  text: string; stop: 'stop' | 'tools' | 'length'; blocks: ContentBlock[];
};
const corrupt = () => new ServiceError('corrupt-session', 503);
const notFound = () => new ServiceError('response-not-found', 404);

/** Opaque response references are nonempty strings, without a public id grammar. */
export function responseScope(value: unknown): string {
  if (typeof value !== 'string' || value === '') throw notFound();
  return value;
}

export function responseView(records: ReadonlyMap<string, unknown>, commitSeq: number, requestRef: string): ResponseView {
  responseScope(requestRef);
  const session = records.get('session');
  if (!isJsonObject(session) || typeof session.sessionId !== 'string' || session.sessionId === ''
    || !Number.isSafeInteger(commitSeq) || commitSeq < 0) throw corrupt();
  if (!records.has(`request:${requestRef}`)) throw notFound();
  const request = records.get(`request:${requestRef}`);
  if (!isJsonObject(request) || (request.requestRef !== undefined && request.requestRef !== requestRef)
    || typeof request.model !== 'string' || request.model === '') throw corrupt();
  usageOwner(records, requestRef, request);
  const result = request.result;
  if (result == null) throw notFound();
  if (!isJsonObject(result) || !exactKeys(result, ['text', 'blocks', 'stop']) || typeof result.text !== 'string'
    || (result.stop !== 'stop' && result.stop !== 'tools' && result.stop !== 'length') || !Array.isArray(result.blocks)) throw corrupt();
  const blocks: ContentBlock[] = [];
  for (const block of result.blocks) {
    if (!isJsonObject(block) || !exactKeys(block, ['type', 'text'])
      || (block.type !== 'text' && block.type !== 'reasoning') || typeof block.text !== 'string') throw corrupt();
    blocks.push({ type: block.type, text: block.text });
  }
  if (blocks.filter(block => block.type === 'text').map(block => block.text).join('') !== result.text) throw corrupt();
  return { sessionId: session.sessionId, requestRef, commitSeq, model: request.model,
    text: result.text, stop: result.stop, blocks };
}

function exactKeys(value: Record<string, unknown>, expected: readonly string[]): boolean {
  const keys = Reflect.ownKeys(value);
  return keys.length === expected.length && keys.every(key => typeof key === 'string' && expected.includes(key));
}
