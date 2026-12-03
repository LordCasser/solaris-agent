/** Private reversible response body encoding for orthogonal Conversation records. */
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from 'node:fs';
import { basename, dirname, extname, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../errors/serviceError.js';
import type { Change } from '../records/change.js';
import { messageKey, parseMessageKey, parseTurnKey } from '../records/conversation.js';
import type { ShallowRequestResponse } from '../records/metaIndex.js';
import { isJsonObject } from '../util/json.js';

const INLINE_BODY_BYTES = 8192;
/** Encoded `request:<ref>` physical rows larger than 64 KiB offload `{ messages, tools?, scheduling?, schedulingHistory? }` to `responseArtifactsDir`. */
export const INLINE_REQUEST_PAYLOAD_BYTES = 65_536;
const REQUEST_BODY_KEY_SET: ReadonlySet<string> = new Set(['messages', 'tools', 'scheduling', 'schedulingHistory']);
const REASONING_EXTRA_KEYS: ReadonlySet<string> = new Set([
  'signature',
  'redactedData',
  'encryptedContent',
  'reasoningId',
  'reasoningFormat',
  'reasoningSummary',
]);
type Block =
  | { type: 'text'; text: string }
  | {
      type: 'reasoning';
      text: string;
      signature?: string;
      redactedData?: string;
      encryptedContent?: string;
      reasoningId?: string;
      reasoningFormat?: 'content' | 'summary';
      reasoningSummary?: string;
    };
type Result = { text: string; blocks: Block[]; stop: 'stop' | 'tools' | 'length' };
type Body = { artifactRef: string; bytes: number };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function exact(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  return isJsonObject(value) && Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

function isValidBlock(block: unknown): block is Block {
  if (!isJsonObject(block)) return false;
  if (!Object.hasOwn(block, 'type') || !Object.hasOwn(block, 'text') || typeof block.text !== 'string') {
    return false;
  }
  const keys = Object.keys(block);
  if (block.type === 'text') {
    return keys.length === 2;
  }
  if (block.type === 'reasoning') {
    for (const key of keys) {
      if (key === 'type' || key === 'text') continue;
      if (!REASONING_EXTRA_KEYS.has(key)) return false;
      const val = block[key];
      if (typeof val !== 'string' || val === '') return false;
      if (key === 'reasoningFormat' && val !== 'content' && val !== 'summary') return false;
    }
    return true;
  }
  return false;
}

function blocksText(blocks: unknown): string {
  if (!Array.isArray(blocks)) throw corrupt();
  let text = '';
  for (const block of blocks) {
    if (!isValidBlock(block)) throw corrupt();
    if (block.type === 'text') text += block.text;
  }
  return text;
}

function resultOf(value: unknown): Result {
  if (!exact(value, ['text', 'blocks', 'stop']) || typeof value.text !== 'string'
    || typeof value.stop !== 'string' || !['stop', 'tools', 'length'].includes(value.stop)
    || value.text !== blocksText(value.blocks)) throw corrupt();
  return value as Result;
}

function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

function requestRef(id: string, value: Record<string, unknown>): string {
  const ref = id.slice('request:'.length);
  if (ref === '' || ('requestRef' in value && value.requestRef !== ref)) throw corrupt();
  return ref;
}

function attemptResult(id: string, value: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): Result {
  const rest = id.slice('attempt:'.length);
  const colon = rest.lastIndexOf(':');
  const ref = colon < 0 ? rest : rest.slice(0, colon);
  const ordinal = rest.slice(colon + 1);
  if (!Number.isSafeInteger(value.number) || (value.number as number) < 1
    || (colon >= 0 && (!/^[1-9][0-9]*$/.test(ordinal) || ordinal !== String(value.number)))
    || ref === '' || value.responseRef !== ref || ('requestRef' in value && value.requestRef !== ref)
    || value.status !== 'succeeded') throw corrupt();
  const request = candidate.get(`request:${ref}`);
  if (!isJsonObject(request)) throw corrupt();
  requestRef(`request:${ref}`, request);
  return resultOf(request.result);
}

function messageResult(id: string, value: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): Result {
  const parsed = parseMessageKey(id);
  if (parsed === null || value.index !== parsed.index
    || value.role !== 'assistant' || !nonempty(value.responseRef)) throw corrupt();
  const request = candidate.get(`request:${value.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  requestRef(`request:${value.responseRef}`, request);
  const owner = request.owner;
  if (!isJsonObject(owner) || owner.conversationId !== parsed.conversationId) throw corrupt();
  return resultOf(request.result);
}

function turnResult(id: string, value: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): Result {
  const parsed = parseTurnKey(id);
  if (parsed === null || value.turnId !== parsed.turnId || value.conversationId !== parsed.conversationId
    || value.status !== 'completed' || !nonempty(value.responseRef)) throw corrupt();
  const request = candidate.get(`request:${value.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  requestRef(`request:${value.responseRef}`, request);
  const owner = request.owner;
  if (!isJsonObject(owner) || owner.conversationId !== parsed.conversationId || owner.turnId !== parsed.turnId) throw corrupt();
  const result = resultOf(request.result);
  if (result.stop !== 'stop' && result.stop !== 'length') throw corrupt();
  return result;
}

function isResponseMessage(value: unknown): value is Record<string, unknown> {
  return isJsonObject(value) && 'responseRef' in value && nonempty(value.responseRef);
}

function withoutMessageBody(message: Record<string, unknown>): Record<string, unknown> {
  const { content: _content, blocks: _blocks, ...metadata } = message;
  return metadata;
}

function checkMessageBody(message: Record<string, unknown>, result: Result): void {
  if (typeof message.content !== 'string' || message.content !== result.text || !isDeepStrictEqual(message.blocks, result.blocks)) throw corrupt();
}

function payloadOriginal(request: Record<string, unknown>, message: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): { original: Record<string, unknown>; result: Result } {
  const owner = request.owner;
  if (!isJsonObject(owner) || !nonempty(owner.conversationId)) throw corrupt();
  if (!Number.isSafeInteger(message.index) || (message.index as number) < 0) throw corrupt();
  const id = messageKey(owner.conversationId, message.index as number);
  const result = messageResult(id, message, candidate);
  const original = candidate.get(id);
  if (!isJsonObject(original) || !isDeepStrictEqual(withoutMessageBody(original), withoutMessageBody(message))) throw corrupt();
  checkMessageBody(original, result);
  return { original, result };
}

function bodyPath(path: string, digest: string, responseArtifactsDir?: string): string {
  if (responseArtifactsDir !== undefined) {
    return join(responseArtifactsDir, `${digest}.json`);
  }
  const stem = basename(path, extname(path));
  return join(dirname(path), `${stem}.artifacts`, `${digest}.json`);
}

function digestOf(body: Buffer): string {
  return createHash('sha256').update(body).digest('hex');
}

function syncDirectory(path: string): void {
  if (process.platform === 'win32') return;
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

function writeBody(path: string, body: Buffer, responseArtifactsDir?: string): Body {
  const artifactRef = digestOf(body);
  const target = bodyPath(path, artifactRef, responseArtifactsDir);
  let temporary: string | undefined;
  try {
    mkdirSync(dirname(target), { recursive: true });
    syncDirectory(dirname(path));
    let existing: number | undefined;
    try {
      existing = openSync(target, 'r');
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
    if (existing !== undefined) {
      try {
        const bytes = readFileSync(existing);
        if (bytes.length !== body.length || digestOf(bytes) !== artifactRef) throw new Error('invalid response body address');
        if (process.platform !== 'win32') fsyncSync(existing);
      } finally {
        closeSync(existing);
      }
    } else {
      temporary = join(dirname(target), `.response-${randomUUID()}`);
      const fd = openSync(temporary, 'wx');
      try {
        let offset = 0;
        while (offset < body.length) offset += writeSync(fd, body, offset);
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
      renameSync(temporary, target);
      temporary = undefined;
    }
    syncDirectory(dirname(target));
  } catch {
    throw new ServiceError('storage-failed', 503);
  } finally {
    if (temporary !== undefined) {
      try {
        unlinkSync(temporary);
      } catch {
        throw new ServiceError('storage-failed', 503);
      }
    }
  }
  return { artifactRef, bytes: body.length };
}

function readBody(path: string, descriptor: unknown, responseArtifactsDir?: string): unknown {
  if (!exact(descriptor, ['artifactRef', 'bytes']) || typeof descriptor.artifactRef !== 'string'
    || !/^[0-9a-f]{64}$/.test(descriptor.artifactRef) || !Number.isSafeInteger(descriptor.bytes)
    || (descriptor.bytes as number) < 0) throw corrupt();
  let decoded: unknown;
  try {
    const body = readFileSync(bodyPath(path, descriptor.artifactRef, responseArtifactsDir));
    if (body.length !== descriptor.bytes || digestOf(body) !== descriptor.artifactRef) throw corrupt();
    decoded = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
  } catch {
    throw corrupt();
  }
  if (!exact(decoded, ['blocks'])) throw corrupt();
  return decoded.blocks;
}

/** Read and validate an offloaded `request:<ref>.requestBody` payload (`{ messages, tools?, scheduling?, schedulingHistory? }`). */
export function readRequestBody(
  path: string,
  descriptor: unknown,
  responseArtifactsDir?: string,
): Record<string, unknown> {
  if (
    !exact(descriptor, ['artifactRef', 'bytes'])
    || typeof descriptor.artifactRef !== 'string'
    || !/^[0-9a-f]{64}$/.test(descriptor.artifactRef)
    || !Number.isSafeInteger(descriptor.bytes)
    || (descriptor.bytes as number) < 0
  ) {
    throw corrupt();
  }
  let decoded: unknown;
  try {
    const body = readFileSync(bodyPath(path, descriptor.artifactRef, responseArtifactsDir));
    if (body.length !== descriptor.bytes || digestOf(body) !== descriptor.artifactRef) throw corrupt();
    decoded = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
  } catch {
    throw corrupt();
  }
  if (!isJsonObject(decoded)) throw corrupt();
  const keys = Object.keys(decoded);
  if (keys.length === 0 || keys.some(k => !REQUEST_BODY_KEY_SET.has(k))) throw corrupt();
  if (!Array.isArray(decoded.messages)) throw corrupt();
  return decoded;
}

function withOverlay(
  base: ReadonlyMap<string, unknown>,
  extra: ReadonlyMap<string, unknown>,
): ReadonlyMap<string, unknown> {
  return {
    get: (key: string) => (extra.has(key) ? extra.get(key) : base.get(key)),
    has: (key: string) => extra.has(key) || base.has(key),
  } as ReadonlyMap<string, unknown>;
}

/** Decode ONLY `request:<ref>.result` (at most 1 external `resultBody` read), NEVER touching `request.messages`. */
export function decodeShallowRequestResult(
  id: string,
  rawValue: unknown,
  path: string,
  responseArtifactsDir?: string,
): ShallowRequestResponse {
  if (!id.startsWith('request:') || !isJsonObject(rawValue)) throw corrupt();
  const ref = requestRef(id, rawValue);
  if ((rawValue.result === undefined || rawValue.result === null) && !('resultBody' in rawValue)) {
    throw corrupt();
  }
  const external = 'resultBody' in rawValue;
  if (!exact(rawValue.result, external ? ['stop'] : ['blocks', 'stop'])) throw corrupt();
  const blocks = external ? readBody(path, rawValue.resultBody, responseArtifactsDir) : rawValue.result.blocks;
  const result = resultOf({ text: blocksText(blocks), blocks, stop: rawValue.result.stop });
  const owner = isJsonObject(rawValue.owner) ? rawValue.owner : null;
  return {
    requestRef: ref,
    model: typeof rawValue.model === 'string' ? rawValue.model : '',
    purpose: typeof rawValue.purpose === 'string' ? rawValue.purpose : 'turn',
    conversationId: owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : null,
    turnId: owner !== null && typeof owner.turnId === 'string' ? owner.turnId : null,
    result: {
      text: result.text,
      blocks: result.blocks.map(block => ({ ...block })),
      stop: result.stop,
    },
  };
}

/** Hydrate a single physical `conv:<cid>:msg:<index>` using a shallow `ShallowRequestResponse` (zero `request.messages` cascade). */
export function hydrateMessageShallow(
  id: string,
  rawValue: Record<string, unknown>,
  shallow: ShallowRequestResponse,
): Record<string, unknown> {
  const parsed = parseMessageKey(id);
  if (
    parsed === null
    || rawValue.index !== parsed.index
    || rawValue.role !== 'assistant'
    || !nonempty(rawValue.responseRef)
    || rawValue.responseRef !== shallow.requestRef
    || shallow.conversationId !== parsed.conversationId
  ) {
    throw corrupt();
  }
  if ('content' in rawValue || 'blocks' in rawValue) throw corrupt();
  return {
    ...rawValue,
    content: shallow.result.text,
    blocks: shallow.result.blocks.map(block => ({ ...block })),
  };
}

/** Hydrate a single physical `attempt:*` using a shallow `ShallowRequestResponse`. */
export function hydrateAttemptShallow(
  id: string,
  rawValue: Record<string, unknown>,
  shallow: ShallowRequestResponse,
): Record<string, unknown> {
  const rest = id.slice('attempt:'.length);
  const colon = rest.lastIndexOf(':');
  const ref = colon < 0 ? rest : rest.slice(0, colon);
  const ordinal = rest.slice(colon + 1);
  if (
    !Number.isSafeInteger(rawValue.number)
    || (rawValue.number as number) < 1
    || (colon >= 0 && (!/^[1-9][0-9]*$/.test(ordinal) || ordinal !== String(rawValue.number)))
    || ref === ''
    || rawValue.responseRef !== ref
    || ('requestRef' in rawValue && rawValue.requestRef !== ref)
    || rawValue.status !== 'succeeded'
    || ref !== shallow.requestRef
  ) {
    throw corrupt();
  }
  if ('text' in rawValue || 'blocks' in rawValue || rawValue.stop !== shallow.result.stop) throw corrupt();
  return {
    ...rawValue,
    text: shallow.result.text,
    blocks: shallow.result.blocks.map(block => ({ ...block })),
  };
}

/** Hydrate a single physical `conv:<cid>:turn:<turnId>` using a shallow `ShallowRequestResponse`. */
export function hydrateTurnShallow(
  id: string,
  rawValue: Record<string, unknown>,
  shallow: ShallowRequestResponse,
): Record<string, unknown> {
  const parsed = parseTurnKey(id);
  if (
    parsed === null
    || rawValue.turnId !== parsed.turnId
    || rawValue.conversationId !== parsed.conversationId
    || rawValue.status !== 'completed'
    || !nonempty(rawValue.responseRef)
    || rawValue.responseRef !== shallow.requestRef
    || shallow.conversationId !== parsed.conversationId
    || shallow.turnId !== parsed.turnId
    || (shallow.result.stop !== 'stop' && shallow.result.stop !== 'length')
  ) {
    throw corrupt();
  }
  if ('output' in rawValue) throw corrupt();
  return { ...rawValue, output: shallow.result.text };
}

export function encodeResponses(
  changes: readonly Change[],
  records: ReadonlyMap<string, unknown>,
  path: string,
  responseArtifactsDir?: string,
): Change[] {
  const local = new Map<string, unknown>();
  for (const change of changes) local.set(change.id, change.value);
  const candidate = withOverlay(records, local);
  for (const { id, value } of changes) {
    if (!isJsonObject(value)) continue;
    if (id.startsWith('request:')) {
      if ('resultBody' in value || 'requestBody' in value) throw corrupt();
      if (value.result !== undefined && value.result !== null) {
        requestRef(id, value);
        resultOf(value.result);
      }
      if (Array.isArray(value.messages)) {
        for (const message of value.messages) {
          if (isResponseMessage(message) && typeof message.index === 'number') {
            checkMessageBody(message, payloadOriginal(value, message, candidate).result);
          }
        }
      }
    } else if (id.startsWith('attempt:') && 'responseRef' in value) {
      const result = attemptResult(id, value, candidate);
      if (value.text !== result.text || value.stop !== result.stop || !isDeepStrictEqual(value.blocks, result.blocks)) throw corrupt();
    } else if (parseMessageKey(id) !== null && isResponseMessage(value)) {
      checkMessageBody(value, messageResult(id, value, candidate));
    } else if (parseTurnKey(id) !== null && Object.hasOwn(value, 'responseRef') && value.outputKind === 'reply') {
      const result = turnResult(id, value, candidate);
      if (typeof value.output !== 'string' || value.output !== result.text) throw corrupt();
    }
  }
  return changes.map(change => {
    const { id, value } = change;
    if (!isJsonObject(value)) return change;
    let encoded = value;
    if (id.startsWith('request:')) {
      if (value.result !== undefined && value.result !== null) {
        const result = resultOf(value.result);
        const body = Buffer.from(JSON.stringify({ blocks: result.blocks }), 'utf8');
        encoded = body.length <= INLINE_BODY_BYTES
          ? { ...value, result: { blocks: result.blocks, stop: result.stop } }
          : { ...value, result: { stop: result.stop }, resultBody: writeBody(path, body, responseArtifactsDir) };
      }
      if (Array.isArray(value.messages)) {
        encoded = {
          ...encoded,
          messages: value.messages.map(message => (isResponseMessage(message) && typeof message.index === 'number' ? withoutMessageBody(message) : message)),
        };
        if (Buffer.byteLength(JSON.stringify(encoded), 'utf8') > INLINE_REQUEST_PAYLOAD_BYTES) {
          const payload: Record<string, unknown> = {
            messages: encoded.messages,
            ...(encoded.tools === undefined ? {} : { tools: encoded.tools }),
            ...(encoded.scheduling === undefined ? {} : { scheduling: encoded.scheduling }),
            ...(encoded.schedulingHistory === undefined ? {} : { schedulingHistory: encoded.schedulingHistory }),
          };
          const body = Buffer.from(JSON.stringify(payload), 'utf8');
          const ref = writeBody(path, body, responseArtifactsDir);
          const {
            messages: _messages,
            tools: _tools,
            scheduling: _scheduling,
            schedulingHistory: _schedulingHistory,
            ...inlineRest
          } = encoded;
          encoded = { ...inlineRest, requestBody: ref };
        }
      }
    } else if (id.startsWith('attempt:') && 'responseRef' in value) {
      const { text: _text, blocks: _blocks, ...metadata } = value;
      encoded = metadata;
    } else if (parseMessageKey(id) !== null && isResponseMessage(value)) {
      encoded = withoutMessageBody(value);
    } else if (parseTurnKey(id) !== null && Object.hasOwn(value, 'responseRef') && value.outputKind === 'reply') {
      const { output: _output, ...metadata } = value;
      encoded = metadata;
    }
    return encoded === value ? change : { ...change, value: encoded };
  });
}

export function decodeResponses(
  changes: readonly Change[],
  records: ReadonlyMap<string, unknown>,
  path: string,
  responseArtifactsDir?: string,
): Change[] {
  const local = new Map<string, unknown>();
  const candidate = withOverlay(records, local);
  const logical = changes.map(change => {
    const { id, value } = change;
    let hydrated = value;
    if (id.startsWith('request:') && isJsonObject(value)) {
      let current = value;
      if ('requestBody' in current) {
        requestRef(id, current);
        if (
          'messages' in current
          || 'tools' in current
          || 'scheduling' in current
          || 'schedulingHistory' in current
        ) {
          throw corrupt();
        }
        const body = readRequestBody(path, current.requestBody, responseArtifactsDir);
        const { requestBody: _reqBody, ...rest } = current;
        current = { ...rest, ...body };
      }
      if ((current.result !== undefined && current.result !== null) || 'resultBody' in current) {
        requestRef(id, current);
        const external = 'resultBody' in current;
        if (!exact(current.result, external ? ['stop'] : ['blocks', 'stop'])) throw corrupt();
        const blocks = external ? readBody(path, current.resultBody, responseArtifactsDir) : current.result.blocks;
        const { resultBody: _body, ...request } = current;
        current = { ...request, result: resultOf({ text: blocksText(blocks), blocks, stop: current.result.stop }) };
      }
      hydrated = current;
    }
    local.set(id, hydrated);
    return { ...change, value: hydrated };
  });
  for (const change of logical) {
    const { id, value } = change;
    if (!isJsonObject(value) || !('responseRef' in value) || !nonempty(value.responseRef)) continue;
    if (id.startsWith('attempt:')) {
      const result = attemptResult(id, value, candidate);
      if ('text' in value || 'blocks' in value || value.stop !== result.stop) throw corrupt();
      change.value = { ...value, text: result.text, blocks: result.blocks.map(block => ({ ...block })) };
    } else if (parseMessageKey(id) !== null) {
      const result = messageResult(id, value, candidate);
      if ('content' in value || 'blocks' in value) throw corrupt();
      change.value = { ...value, content: result.text, blocks: result.blocks.map(block => ({ ...block })) };
    } else if (parseTurnKey(id) !== null && value.outputKind === 'reply') {
      const result = turnResult(id, value, candidate);
      if ('output' in value) throw corrupt();
      change.value = { ...value, output: result.text };
    }
    local.set(id, change.value);
  }
  for (const change of logical) {
    const { id, value } = change;
    if (!id.startsWith('request:') || !isJsonObject(value) || !Array.isArray(value.messages)) continue;
    const messages = value.messages.map(message => {
      if (!isResponseMessage(message) || typeof message.index !== 'number') return message;
      if ('content' in message || 'blocks' in message) throw corrupt();
      return structuredClone(payloadOriginal(value, message, candidate).original);
    });
    change.value = { ...value, messages };
    local.set(id, change.value);
  }
  return logical;
}
