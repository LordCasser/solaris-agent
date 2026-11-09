/** Private response encoding. Journal owns batch ordering and publication. */
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from 'node:fs';
import { basename, dirname, extname, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../errors/serviceError.js';
import { checkedTimeline, visible } from '../records/timeline.js';
import { isJsonObject } from '../util/json.js';
import type { Change, Journal } from './journal.js';

const INLINE_BODY_BYTES = 8192;
type Block = { type: 'text' | 'reasoning'; text: string };
type Result = { text: string; blocks: Block[]; stop: 'stop' | 'tools' | 'length' };
type Body = { artifactRef: string; bytes: number };
type Snapshot = (options: Parameters<Journal['snapshot']>[0]) => ReadonlyMap<string, unknown>;

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function exact(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  return isJsonObject(value) && Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

function blocksText(blocks: unknown): string {
  if (!Array.isArray(blocks)) throw corrupt();
  let text = '';
  for (const block of blocks) {
    if (!exact(block, ['type', 'text']) || (block.type !== 'text' && block.type !== 'reasoning') || typeof block.text !== 'string') throw corrupt();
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

function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

function sourceIdentity(request: Record<string, unknown>): { key: string; cid: string } {
  const source = request.historySource;
  if (!isJsonObject(source) || !nonempty(source.conversationKey) || !nonempty(source.conversationId)) throw corrupt();
  return { key: source.conversationKey, cid: source.conversationId };
}

/** Bind a physical message to the lifecycle saved by its original answer. */
function messageResult(id: string, value: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): Result {
  if (!Number.isSafeInteger(value.index) || (value.index as number) < 0
    || value.role !== 'assistant' || !nonempty(value.responseRef) || !nonempty(value.turnId)) throw corrupt();
  const request = candidate.get(`request:${value.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  requestRef(`request:${value.responseRef}`, request);
  const owner = request.owner;
  const source = sourceIdentity(request);
  if (request.purpose !== 'answer' || !isJsonObject(owner)
    || !nonempty(owner.submissionId) || !nonempty(owner.turnId) || !nonempty(owner.conversationKey)
    || owner.conversationKey !== source.key || value.turnId !== owner.turnId
    || ('requestId' in value && value.requestId !== owner.submissionId)) throw corrupt();
  // Main ids omit CID; scoped ids retain it. Never rebind through a latest mirror.
  if (source.key === 'conversation') {
    if (source.cid !== 'main' || id !== `message:${value.index}`) throw corrupt();
  } else if (source.cid === 'main' || id !== `message:${source.cid}:${value.index}`) {
    throw corrupt();
  }
  return resultOf(request.result);
}

/** A main completed turn may name only its own original plain answer. */
function turnResult(id: string, value: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): Result {
  if (!nonempty(value.turnId) || id !== `turn:${value.turnId}` || value.status !== 'completed'
    || !nonempty(value.responseRef) || !nonempty(value.requestId)) throw corrupt();
  const request = candidate.get(`request:${value.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  requestRef(`request:${value.responseRef}`, request);
  const owner = request.owner;
  const source = sourceIdentity(request);
  if (request.purpose !== 'answer' || !isJsonObject(owner)
    || !nonempty(owner.turnId) || owner.turnId !== value.turnId
    || !nonempty(owner.submissionId) || owner.submissionId !== value.requestId
    || owner.conversationKey !== 'conversation' || source.key !== 'conversation' || source.cid !== 'main') throw corrupt();
  const result = resultOf(request.result);
  if (result.stop !== 'stop') throw corrupt();
  return result;
}

function isResponseMessage(value: unknown): value is Record<string, unknown> {
  return isJsonObject(value) && 'responseRef' in value;
}

function withoutMessageBody(message: Record<string, unknown>): Record<string, unknown> {
  const { content: _content, blocks: _blocks, ...metadata } = message;
  return metadata;
}

function checkMessageBody(message: Record<string, unknown>, result: Result): void {
  if (typeof message.content !== 'string' || message.content !== result.text || !isDeepStrictEqual(message.blocks, result.blocks)) throw corrupt();
}

/** Frozen history keeps the original message's identity, not its new request's owner. */
function payloadOriginal(request: Record<string, unknown>, message: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): { original: Record<string, unknown>; result: Result } {
  const source = sourceIdentity(request);
  if (!Number.isSafeInteger(message.index) || (message.index as number) < 0) throw corrupt();
  const id = source.key === 'conversation' ? `message:${message.index}` : `message:${source.cid}:${message.index}`;
  const result = messageResult(id, message, candidate);
  const originalRequest = candidate.get(`request:${message.responseRef}`);
  if (!isJsonObject(originalRequest)) throw corrupt();
  const originalSource = sourceIdentity(originalRequest);
  if (originalSource.key !== source.key || originalSource.cid !== source.cid) throw corrupt();
  const original = candidate.get(id);
  if (!isJsonObject(original) || !isDeepStrictEqual(withoutMessageBody(original), withoutMessageBody(message))) throw corrupt();
  checkMessageBody(original, result);
  return { original, result };
}

/** Only the checkpoint's first-level, explicitly referenced request entries are encoded. */
function cacheEntries(checkpoint: Record<string, unknown>): [string, Record<string, unknown>][] {
  if (!isJsonObject(checkpoint.requests)) return [];
  return Object.entries(checkpoint.requests).filter((entry): entry is [string, Record<string, unknown>] =>
    isJsonObject(entry[1]) && Object.hasOwn(entry[1], 'responseRef'));
}

function cacheResponse(checkpoint: Record<string, unknown>, entry: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>): {
  result: Result; input: Record<string, unknown>; submissionId: string;
} {
  if (!nonempty(checkpoint.inputRef) || !nonempty(entry.responseRef) || entry.status !== 'completed') throw corrupt();
  const input = candidate.get(`input:${checkpoint.inputRef}`);
  const session = candidate.get('session');
  const request = candidate.get(`request:${entry.responseRef}`);
  if (!isJsonObject(input) || input.requestId !== checkpoint.inputRef || !isJsonObject(session)
    || !isJsonObject(request)) throw corrupt();
  requestRef(`request:${entry.responseRef}`, request);
  const owner = request.owner;
  const origin = session.kind === 'workflow' ? 'investigation' : session.kind === 'loop' ? 'loop-round' : null;
  if (origin === null || request.origin !== origin || request.purpose !== 'answer' || !isJsonObject(owner)
    || !nonempty(owner.submissionId) || 'turnId' in owner || 'conversationKey' in owner) throw corrupt();
  if (session.kind === 'loop' && (!Number.isSafeInteger(input.round) || (input.round as number) < 1
    || input.round !== checkpoint.round)) throw corrupt();
  const result = resultOf(request.result);
  if (result.stop !== 'stop') throw corrupt();
  return { result, input, submissionId: owner.submissionId };
}

/** A continuation inherits the complete entry at this exact key and committed head. */
function checkCacheEntry(checkpoint: Record<string, unknown>, key: string, entry: Record<string, unknown>, candidate: ReadonlyMap<string, unknown>, snapshot: Snapshot): void {
  const { result, input, submissionId } = cacheResponse(checkpoint, entry, candidate);
  if (typeof entry.text !== 'string' || entry.text !== result.text) throw corrupt();
  if (submissionId === checkpoint.inputRef) return;
  const continuation = input.continuation;
  if (!isJsonObject(continuation) || !nonempty(continuation.requestId) || !nonempty(continuation.head)
    || !nonempty(input.branchId)) throw corrupt();
  const index = checkedTimeline(candidate);
  if (index.branches.get(input.branchId)?.baseHead !== continuation.head) throw corrupt();
  const range = visible(index, input.branchId, continuation.head);
  if (range === null || range.seqs === null || range.untilSeq === null) throw corrupt();
  const source = snapshot({ seqs: range.seqs, untilSeq: range.untilSeq });
  const checkpointAtHead = source.get('workflow');
  const inputAtHead = source.get(`input:${continuation.requestId}`);
  if (!isJsonObject(checkpointAtHead) || checkpointAtHead.inputRef !== continuation.requestId
    || !isJsonObject(inputAtHead) || inputAtHead.requestId !== continuation.requestId
    || !isJsonObject(checkpointAtHead.requests) || !Object.hasOwn(checkpointAtHead.requests, key)
    || !isDeepStrictEqual(checkpointAtHead.requests[key], entry)) throw corrupt();
}

function withoutCacheText(checkpoint: Record<string, unknown>): Record<string, unknown> {
  const entries = cacheEntries(checkpoint);
  if (entries.length === 0) return checkpoint;
  const requests = { ...checkpoint.requests as Record<string, unknown> };
  for (const [key, entry] of entries) {
    const { text: _text, ...metadata } = entry;
    requests[key] = metadata;
  }
  return { ...checkpoint, requests };
}

function bodyPath(path: string, digest: string): string {
  const stem = basename(path, extname(path));
  return join(dirname(path), `${stem}.artifacts`, `${digest}.json`);
}

function digestOf(body: Buffer): string {
  return createHash('sha256').update(body).digest('hex');
}

function syncDirectory(path: string): void {
  const fd = openSync(path, 'r');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

/** File bytes and both directory entries are durable before the journal ref. */
function writeBody(path: string, body: Buffer): Body {
  const artifactRef = digestOf(body);
  const target = bodyPath(path, artifactRef);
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
        fsyncSync(existing);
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

function readBody(path: string, descriptor: unknown): unknown {
  if (!exact(descriptor, ['artifactRef', 'bytes']) || typeof descriptor.artifactRef !== 'string'
    || !/^[0-9a-f]{64}$/.test(descriptor.artifactRef) || !Number.isSafeInteger(descriptor.bytes)
    || (descriptor.bytes as number) < 0) throw corrupt();
  let decoded: unknown;
  try {
    const body = readFileSync(bodyPath(path, descriptor.artifactRef));
    if (body.length !== descriptor.bytes || digestOf(body) !== descriptor.artifactRef) throw corrupt();
    decoded = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
  } catch {
    throw corrupt();
  }
  if (!exact(decoded, ['blocks'])) throw corrupt();
  return decoded.blocks;
}

/** Input is Journal's isolated JSON batch; never mutate changes or record mirrors. */
export function encodeResponses(changes: readonly Change[], records: ReadonlyMap<string, unknown>, path: string, snapshot: Snapshot): Change[] {
  const candidate = new Map(records);
  for (const change of changes) candidate.set(change.id, change.value);
  // Validate the entire candidate before performing any body I/O.
  for (const { id, value } of changes) {
    if (!isJsonObject(value)) continue;
    if (id.startsWith('request:')) {
      if ('resultBody' in value) throw corrupt();
      if (value.result !== undefined && value.result !== null) {
        requestRef(id, value);
        resultOf(value.result);
      }
      if (Array.isArray(value.messages)) {
        for (const message of value.messages) {
          if (isResponseMessage(message)) checkMessageBody(message, payloadOriginal(value, message, candidate).result);
        }
      }
    } else if (id.startsWith('attempt:') && 'responseRef' in value) {
      const result = attemptResult(id, value, candidate);
      if (value.text !== result.text || value.stop !== result.stop || !isDeepStrictEqual(value.blocks, result.blocks)) throw corrupt();
    } else if (id.startsWith('message:') && 'responseRef' in value) {
      checkMessageBody(value, messageResult(id, value, candidate));
    } else if (id.startsWith('turn:') && Object.hasOwn(value, 'responseRef')) {
      const result = turnResult(id, value, candidate);
      if (typeof value.output !== 'string' || value.output !== result.text) throw corrupt();
    } else if (id === 'workflow') {
      for (const [key, entry] of cacheEntries(value)) checkCacheEntry(value, key, entry, candidate, snapshot);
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
          : { ...value, result: { stop: result.stop }, resultBody: writeBody(path, body) };
      }
      if (Array.isArray(value.messages)) {
        encoded = { ...encoded, messages: value.messages.map(message => isResponseMessage(message) ? withoutMessageBody(message) : message) };
      }
    } else if (id.startsWith('attempt:') && 'responseRef' in value) {
      const { text: _text, blocks: _blocks, ...metadata } = value;
      encoded = metadata;
    } else if (id.startsWith('message:') && 'responseRef' in value) {
      encoded = withoutMessageBody(value);
    } else if (id.startsWith('turn:') && Object.hasOwn(value, 'responseRef')) {
      const { output: _output, ...metadata } = value;
      encoded = metadata;
    } else if (id === 'workflow') {
      encoded = withoutCacheText(value);
    }
    return encoded === value ? change : { ...change, value: encoded };
  });
}

/** Hydrate canonical results, original messages/attempts/turns, frozen payloads, then caches in the original change order. */
export function decodeResponses(changes: readonly Change[], records: ReadonlyMap<string, unknown>, path: string, snapshot: Snapshot): Change[] {
  const candidate = new Map(records);
  const logical = changes.map(change => {
    const { id, value } = change;
    let hydrated = value;
    if (id.startsWith('request:') && isJsonObject(value)
      && ((value.result !== undefined && value.result !== null) || 'resultBody' in value)) {
      requestRef(id, value);
      const external = 'resultBody' in value;
      if (!exact(value.result, external ? ['stop'] : ['blocks', 'stop'])) throw corrupt();
      const blocks = external ? readBody(path, value.resultBody) : value.result.blocks;
      const { resultBody: _body, ...request } = value;
      hydrated = { ...request, result: resultOf({ text: blocksText(blocks), blocks, stop: value.result.stop }) };
    }
    candidate.set(id, hydrated);
    return { ...change, value: hydrated };
  });
  for (const change of logical) {
    const { id, value } = change;
    if (!isJsonObject(value) || !('responseRef' in value)) continue;
    if (id.startsWith('attempt:')) {
      const result = attemptResult(id, value, candidate);
      if ('text' in value || 'blocks' in value || value.stop !== result.stop) throw corrupt();
      change.value = { ...value, text: result.text, blocks: result.blocks.map(block => ({ ...block })) };
    } else if (id.startsWith('message:')) {
      const result = messageResult(id, value, candidate);
      if ('content' in value || 'blocks' in value) throw corrupt();
      change.value = { ...value, content: result.text, blocks: result.blocks.map(block => ({ ...block })) };
    } else if (id.startsWith('turn:') && Object.hasOwn(value, 'responseRef')) {
      const result = turnResult(id, value, candidate);
      if ('output' in value) throw corrupt();
      change.value = { ...value, output: result.text };
    }
    candidate.set(id, change.value);
  }
  for (const change of logical) {
    const { id, value } = change;
    if (!id.startsWith('request:') || !isJsonObject(value) || !Array.isArray(value.messages)) continue;
    const messages = value.messages.map(message => {
      if (!isResponseMessage(message)) return message;
      if ('content' in message || 'blocks' in message) throw corrupt();
      return structuredClone(payloadOriginal(value, message, candidate).original);
    });
    change.value = { ...value, messages };
    candidate.set(id, change.value);
  }
  for (const change of logical) {
    const { id, value } = change;
    if (id !== 'workflow' || !isJsonObject(value)) continue;
    const entries = cacheEntries(value);
    if (entries.length === 0) continue;
    const requests = { ...value.requests as Record<string, unknown> };
    for (const [key, entry] of entries) {
      if ('text' in entry) throw corrupt();
      const hydrated = { ...entry, text: cacheResponse(value, entry, candidate).result.text };
      checkCacheEntry(value, key, hydrated, candidate, snapshot);
      requests[key] = hydrated;
    }
    change.value = { ...value, requests };
    candidate.set(id, change.value);
  }
  return logical;
}
