/** Truncated model text: continuation marker, byte reuse, and the call-record link. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { HEADINGS } from '../src/core/context/compaction.js';
import { parseMessage } from '../src/core/conversation/conversation.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { receiptSources } from '../src/core/conversation/delegation/message.js';
import { ownedRefs } from '../src/core/tool/arguments.js';
import { digestOf, encodeArtifactPage, producerRef, readArtifactPage, serialize } from '../src/core/tool/evidence.js';
import { projectedContent } from '../src/core/tool/projection.js';
import type { CallContinuation } from '../src/core/tool/records.js';
import { parseCall } from '../src/core/tool/records.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError, createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol, makeToolsServer } from './fakes.js';

const SESSION_ID = '11111111-1111-4111-8111-111111111111';
const CALL_REF = '22222222-2222-4222-8222-222222222222';
const OTHER_CALL = '33333333-3333-4333-8333-333333333333';

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

function directory(): string {
  return mkdtempSync(join(tmpdir(), 'solaris-continuation-'));
}

function producer(sessionId = SESSION_ID, callRef = CALL_REF, seen?: string[]): { callRef: string; sessionId(): string } {
  return {
    callRef,
    sessionId: () => {
      seen?.push('session');
      return sessionId;
    },
  };
}

function echo(execute: () => unknown, toModel?: (value: unknown) => string): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object' },
    execute,
    ...(toModel === undefined ? {} : { toModel }),
  });
}

/** The independent spelling of the locator, not a call back into producerRef. */
function hashed(sessionId: string, callRef: string, kind: string): string {
  return `p1.${createHash('sha256').update(`p1\0${sessionId}\0${callRef}\0${kind}`, 'utf8').digest('hex')}`;
}

function assertReceipt(content: string, full: string, kind: 'evidence' | 'projection', ref: string): void {
  const matched = /^(?<prefix>[\s\S]*)\n\[truncated model text; source=(?<kind>evidence|projection)]\nread_artifact\(\{"artifactRef":"(?<ref>p1\.[0-9a-f]{64})","offset":(?<offset>\d+),"limit":8192\}\)$/.exec(content);
  assert.ok(matched?.groups);
  const prefix = matched.groups.prefix ?? '';
  const offset = Number(matched.groups.offset);
  assert.equal(matched.groups.kind, kind);
  assert.equal(matched.groups.ref, ref);
  assert.equal(offset, Buffer.byteLength(prefix, 'utf8'));
  assert.equal(content, `${prefix}\n[truncated model text; source=${kind}]\nread_artifact({"artifactRef":"${ref}","offset":${String(offset)},"limit":8192})`);
  assert.ok(Buffer.byteLength(content, 'utf8') <= 8192);
  const fullBytes = Buffer.from(full, 'utf8');
  assert.ok(offset < fullBytes.length);
  assert.equal(fullBytes.subarray(0, offset).toString('utf8'), prefix);
  assert.notEqual(fullBytes[offset] & 0xc0, 0x80);
  assert.equal(full.startsWith(prefix), true);
}

test('producerRef is the NUL-separated SHA-256 and changes with the call', () => {
  assert.equal(producerRef(SESSION_ID, CALL_REF, 'evidence'), hashed(SESSION_ID, CALL_REF, 'evidence'));
  assert.equal(producerRef(SESSION_ID, CALL_REF, 'projection'), hashed(SESSION_ID, CALL_REF, 'projection'));
  assert.equal(producerRef(SESSION_ID, CALL_REF, 'evidence'), producerRef(SESSION_ID, CALL_REF, 'evidence'));
  assert.notEqual(producerRef(SESSION_ID, CALL_REF, 'evidence'), producerRef(SESSION_ID, OTHER_CALL, 'evidence'));
  assert.notEqual(producerRef(SESSION_ID, CALL_REF, 'evidence'), producerRef(SESSION_ID, CALL_REF, 'projection'));
});

test('a call record without continuation still parses, and a broken one does not', () => {
  const old = {
    callRef: CALL_REF, name: 'echo', rawArguments: '{}', prepared: {}, status: 'succeeded',
    evidence: { value: { ok: true } }, turnId: 't1', requestId: 'r1',
  };
  assert.equal(Object.hasOwn(parseCall(CALL_REF, old), 'continuation'), false);
  assert.throws(() => parseCall(CALL_REF, { ...old, continuation: { p1: 'p1.ab' } }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'corrupt-session');
    return true;
  });
});

test('fitting text does not read the session or add a link, and a revoked projection writes nothing', t => {
  const dir = directory();
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const events: string[] = [];
  const fit = projectedContent(echo(() => ({ ok: true })), { value: { ok: true } }, { ok: true }, dir, undefined, producer(SESSION_ID, CALL_REF, events));
  assert.equal(fit.content, '{"ok":true}');
  assert.equal(fit.continuation, undefined);
  assert.equal(events.length, 0);
  assert.deepEqual(readdirSync(dir), []);

  const revoked = echo(() => ({ n: 1 }), () => {
    events.push('format');
    return '中'.repeat(4000);
  });
  assert.throws(() => projectedContent(revoked, { value: { n: 1 } }, { n: 1 }, dir, () => {
    events.push('qualify');
    throw new Error('revoked');
  }, producer(SESSION_ID, CALL_REF, events)), (error: unknown) => error instanceof Error && error.message === 'revoked');
  assert.deepEqual(events, ['format', 'qualify']);
  assert.deepEqual(readdirSync(dir), []);
  assert.throws(() => projectedContent(echo(() => ({ n: 1 }), () => '中'.repeat(4000)), { value: { n: 1 } }, { n: 1 }, dir, undefined, {
    callRef: CALL_REF,
    sessionId: () => { throw new ServiceError('corrupt-session', 503); },
  }), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  assert.deepEqual(readdirSync(dir), []);
});

test('a reused evidence file and a stored projection each keep one exact marker', t => {
  const dir = directory();
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const value = { data: 'x'.repeat(9000) };
  const stored = serialize(value);
  const digest = digestOf(stored);
  writeFileSync(join(dir, `${digest}.json`), stored);
  const events: string[] = [];
  let formats = 0;
  let display = '';
  const same = echo(() => value, copy => {
    formats += 1;
    events.push('format');
    display = JSON.stringify(copy);
    return display;
  });
  const reused = projectedContent(same, { artifactRef: digest, bytes: Buffer.byteLength(stored, 'utf8') }, value, dir, () => {
    events.push('qualify');
  }, producer(SESSION_ID, CALL_REF, events));
  assert.equal(formats, 1);
  assert.equal(display, stored);
  assert.deepEqual(events, ['format', 'qualify', 'session']);
  assert.deepEqual(readdirSync(dir), [`${digest}.json`]);
  assert.equal(readFileSync(join(dir, `${digest}.json`), 'utf8'), stored);
  const evidenceLink = reused.continuation;
  assert.ok(evidenceLink !== undefined);
  assert.deepEqual(evidenceLink, {
    p1: producerRef(SESSION_ID, CALL_REF, 'evidence'),
    kind: 'evidence',
    bytes: Buffer.byteLength(display, 'utf8'),
    digest,
  });
  assertReceipt(reused.content, display, 'evidence', evidenceLink.p1);

  const report = `\uFEFF${'x'.repeat(8016)}😀${'中'.repeat(200)}`;
  const projected = projectedContent(echo(() => ({ n: 1 }), () => report), { value: { n: 1 } }, { n: 1 }, dir, undefined, producer());
  const projectionDigest = digestOf(report);
  assert.deepEqual(readdirSync(dir).sort(), [`${digest}.json`, `${projectionDigest}.json`].sort());
  assert.equal(readFileSync(join(dir, `${digest}.json`), 'utf8'), stored);
  assert.equal(readFileSync(join(dir, `${projectionDigest}.json`), 'utf8'), report);
  assert.equal(existsSync(join(dir, `${digestOf(serialize({ n: 1 }))}.json`)), false);
  const projectionLink = projected.continuation;
  assert.ok(projectionLink !== undefined);
  assert.equal(projectionLink.kind, 'projection');
  assert.equal(projectionLink.bytes, Buffer.byteLength(report, 'utf8'));
  assert.equal(projectionLink.digest, projectionDigest);
  assert.equal(projectionLink.p1, producerRef(SESSION_ID, CALL_REF, 'projection'));
  assert.equal(projected.content.startsWith('\uFEFF'), true);
  assert.equal(Buffer.from(projected.content)[0], 0xef);
  assertReceipt(projected.content, report, 'projection', projectionLink.p1);
});

function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

async function submitted(t: TestContext, tool: ToolDefinition): Promise<{ session: Session; lines: JournalLine[]; artifacts: string }> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-continuation-'));
  const servers = cleanup(t, dataDir);
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{}' }] },
    { text: 'continued' },
  ]);
  const server = makeToolsServer(dataDir, protocol, { tools: [tool] });
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'continued' });
  const lines = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8').trimEnd().split('\n')
    .map(line => JSON.parse(line) as JournalLine);
  return { session, lines, artifacts: join(dataDir, 'chat', session.sessionId, 'artifacts') };
}

function succeeded(lines: JournalLine[]): { callRef: string; record: Record<string, unknown>; content: string } {
  const records = new Map<string, Record<string, unknown>>();
  for (const change of lines.flatMap(line => line.changes)) {
    if (change.id.startsWith('call:')) records.set(change.id, change.value);
  }
  const record = [...records.values()].find(item => item.name === 'echo');
  assert.ok(record !== undefined);
  const callRef = record.callRef;
  const line = lines.find(item => item.changes.some(change => change.id === `call:${String(callRef)}` && change.value.status === record.status));
  assert.ok(line !== undefined);
  const content = line.changes.find(change => change.value.role === 'tool' && change.value.callRef === callRef)?.value.content;
  if (typeof callRef !== 'string' || typeof content !== 'string') throw new Error('receipt');
  return { callRef, record, content };
}

test('a real call reuses evidence bytes and commits the link with the receipt', async t => {
  const value = { data: 'x'.repeat(9000) };
  let formats = 0;
  let display = '';
  const { session, lines, artifacts } = await submitted(t, echo(() => value, copy => {
    formats += 1;
    display = JSON.stringify(copy);
    return display;
  }));
  assert.equal(formats, 1);
  assert.equal(display, serialize(value));
  const { callRef, record, content } = succeeded(lines);
  const link = record.continuation as CallContinuation;
  assert.equal(link.kind, 'evidence');
  assert.equal(link.digest, digestOf(display));
  assert.equal(link.bytes, Buffer.byteLength(display, 'utf8'));
  assert.equal(link.p1, producerRef(session.sessionId, callRef, 'evidence'));
  assert.deepEqual(parseCall(callRef, record).continuation, link);
  assert.deepEqual(readdirSync(artifacts), [`${link.digest}.json`]);
  assert.equal(readFileSync(join(artifacts, `${link.digest}.json`), 'utf8'), display);
  assertReceipt(content, display, 'evidence', link.p1);
  assert.equal(lines.some(line => line.changes.some(change => typeof change.value.content === 'string'
    && String(change.value.content).includes('[truncated model text;')
    && !line.changes.some(item => item.id === `call:${callRef}` && item.value.continuation !== undefined))), false);
});

test('an amplified inline value is stored as the display text and the original evidence stays inline', async t => {
  const report = `报告\n"引号"\n${'中'.repeat(3000)}`;
  let formats = 0;
  const { session, lines, artifacts } = await submitted(t, echo(() => ({ n: 1 }), () => {
    formats += 1;
    return report;
  }));
  assert.equal(formats, 1);
  const { callRef, record, content } = succeeded(lines);
  assert.deepEqual(record.evidence, { value: { n: 1 } });
  const link = record.continuation as CallContinuation;
  assert.equal(link.kind, 'projection');
  assert.equal(link.digest, digestOf(report));
  assert.equal(link.bytes, Buffer.byteLength(report, 'utf8'));
  assert.equal(link.p1, producerRef(session.sessionId, callRef, 'projection'));
  assert.deepEqual(readdirSync(artifacts), [`${link.digest}.json`]);
  assert.equal(readFileSync(join(artifacts, `${link.digest}.json`), 'utf8'), report);
  assert.equal(existsSync(join(artifacts, `${digestOf(serialize({ n: 1 }))}.json`)), false);
  assertReceipt(content, report, 'projection', link.p1);
});

test('a different formatter keeps the evidence file and stores the display beside it', async t => {
  const value = { data: 'y'.repeat(9000) };
  const report = `其他${'z'.repeat(9000)}`;
  const { lines, artifacts } = await submitted(t, echo(() => value, () => report));
  const { record, content } = succeeded(lines);
  const evidence = record.evidence as { artifactRef: string; bytes: number };
  const link = record.continuation as CallContinuation;
  assert.equal(link.kind, 'projection');
  assert.equal(link.digest, digestOf(report));
  assert.notEqual(link.digest, evidence.artifactRef);
  assert.deepEqual(readdirSync(artifacts).sort(), [`${evidence.artifactRef}.json`, `${link.digest}.json`].sort());
  assert.equal(readFileSync(join(artifacts, `${evidence.artifactRef}.json`), 'utf8'), serialize(value));
  assert.equal(readFileSync(join(artifacts, `${link.digest}.json`), 'utf8'), report);
  assert.equal(evidence.bytes, Buffer.byteLength(serialize(value), 'utf8'));
  assertReceipt(content, report, 'projection', link.p1);
});

test('a short summary keeps the old artifact line, and a failure carries no reference', async t => {
  const value = { data: 'x'.repeat(9000) };
  const digest = digestOf(serialize(value));
  const summary = await submitted(t, echo(() => value, () => 'short'));
  const summarized = succeeded(summary.lines);
  assert.equal(summarized.content, `short\n[artifact:${digest}]`);
  assert.equal(Object.hasOwn(summarized.record, 'continuation'), false);
  assert.deepEqual(readdirSync(summary.artifacts), [`${digest}.json`]);

  const failed = await submitted(t, echo(() => {
    throw new Error('boom');
  }));
  const failure = succeeded(failed.lines);
  assert.equal(failure.record.status, 'failed');
  assert.equal(failure.content, 'tool-error: boom');
  assert.equal(Object.hasOwn(failure.record, 'continuation'), false);
  assert.equal(failure.content.includes('read_artifact'), false);
  assert.equal(existsSync(failed.artifacts), false);

  const fit = await submitted(t, echo(() => ({ ok: true })));
  const fitted = succeeded(fit.lines);
  assert.equal(fitted.content, '{"ok":true}');
  assert.equal(Object.hasOwn(fitted.record, 'continuation'), false);
  assert.equal(existsSync(fit.artifacts), false);
});

const ROOMY_PROVIDER: Provider = {
  ...PROVIDER,
  models: PROVIDER.models.map(model => ({ ...model, contextTokens: 200_000 })),
};

const PROMPT_PATTERN = /^(?<prefix>[\s\S]*)\n\[truncated model text; source=(?<kind>evidence|projection)]\nread_artifact\(\{"artifactRef":"(?<ref>p1\.[0-9a-f]{64})","offset":(?<offset>\d+),"limit":8192\}\)$/;

function openRoomy(
  t: TestContext,
  protocol: ProviderProtocol,
  options: { tools: readonly ToolDefinition[]; authorize?: (access: Access) => boolean | null | undefined; dataDir?: string; sessionId?: string },
): { server: AgentServer; session: Session; dataDir: string; artifacts: string } {
  const dataDir = options.dataDir ?? directory();
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Test.',
    sampling: { maxOutputTokens: 256 }, tools: options.tools.map(tool => tool.name),
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [ROOMY_PROVIDER],
    registeredTools: options.tools,
    protocol,
    authorize: options.authorize ?? (() => true),
    resolveCredential: () => 'secret',
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    if (options.dataDir === undefined) rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: options.sessionId ?? randomUUID(), principal: PRINCIPAL });
  return { server, session, dataDir, artifacts: join(dataDir, 'chat', session.sessionId, 'artifacts') };
}

function latestCalls(session: Session): Map<string, Record<string, unknown>> {
  const map = new Map<string, Record<string, unknown>>();
  for (const [id, value] of session.journal.records) {
    if (id.startsWith('call:') && value !== null && typeof value === 'object') {
      map.set(id.slice('call:'.length), value as Record<string, unknown>);
    }
  }
  return map;
}

test('parseCall strictly validates producerCallRef and ownedRefs enumerates strict p1 links', () => {
  const readSucceeded = {
    callRef: CALL_REF, name: 'read_artifact', rawArguments: '{}', prepared: { artifactRef: 'a'.repeat(64), offset: 0, limit: 10 },
    status: 'succeeded', evidence: { value: { artifactRef: 'a'.repeat(64), text: 'x', nextOffset: 1, done: true } },
    turnId: 't1', requestId: 'r1',
  };
  assert.equal(Object.hasOwn(parseCall(CALL_REF, readSucceeded), 'producerCallRef'), false);
  assert.equal(parseCall(CALL_REF, { ...readSucceeded, producerCallRef: OTHER_CALL }).producerCallRef, OTHER_CALL);

  const corrupt = (error: unknown): boolean => error instanceof ServiceError && error.code === 'corrupt-session';
  for (const bad of ['', ' ', 'a b', 'line\nbreak', 123, null, {}, [], true, CALL_REF]) {
    assert.throws(() => parseCall(CALL_REF, { ...readSucceeded, producerCallRef: bad }), corrupt);
  }
  // Only succeeded read_artifact calls may carry producerCallRef.
  assert.throws(() => parseCall(CALL_REF, { ...readSucceeded, name: 'echo', producerCallRef: OTHER_CALL }), corrupt);
  assert.throws(() => parseCall(CALL_REF, { ...readSucceeded, status: 'failed', producerCallRef: OTHER_CALL }), corrupt);
  assert.throws(() => parseCall(CALL_REF, { ...readSucceeded, status: 'running', producerCallRef: OTHER_CALL }), corrupt);
  assert.throws(() => parseCall(CALL_REF, { ...readSucceeded, status: 'not-executed', producerCallRef: OTHER_CALL }), corrupt);

  const validP1 = producerRef(SESSION_ID, CALL_REF, 'projection');
  const bareDigest = 'a'.repeat(64);
  const withLink = {
    evidence: { artifactRef: bareDigest, bytes: 100 },
    continuation: { p1: validP1, kind: 'projection', bytes: 200, digest: 'b'.repeat(64) },
  };
  assert.deepEqual(ownedRefs(withLink), [bareDigest, validP1]);
  assert.deepEqual(ownedRefs({ ...withLink, continuation: { p1: 'p1.short', kind: 'projection', bytes: 1, digest: 'b'.repeat(64) } }), [bareDigest]);
  assert.deepEqual(ownedRefs({ ...withLink, continuation: { p1: 'b'.repeat(64), kind: 'projection', bytes: 1, digest: 'b'.repeat(64) } }), [bareDigest]);
});

test('escape-dense material with BOM pages losslessly at limit=8192 and limit=4, executing the business tool once', async t => {
  // Leading U+FEFF, quotes, backslashes, newlines, control chars, CJK, 4-byte emoji, mid-stream U+FEFF.
  const chunk = `"""\\\\\\\n\r\t\x00\x01\x07\x1b\x1f中文测试😀\uFEFF`;
  const report = `\uFEFF${chunk.repeat(500)}`;
  const reportBytes = Buffer.from(report, 'utf8');
  assert.ok(reportBytes.length > 14_000);

  let executions = 0;
  let formats = 0;
  const tool = echo(() => {
    executions += 1;
    return { ok: true };
  }, () => {
    formats += 1;
    return report;
  });

  // Model round 1 calls echo; then pages from prompt offset at limit=8192 until done;
  // then pages from 0 at limit=8192 until done; then reads 10 pages at limit=4 starting at 0 (covering BOM, escapes, CJK, emoji)
  // plus an exact-EOF page.
  type Mode = 'init' | 'from-prompt' | 'from-zero' | 'limit4' | 'eof' | 'done';
  let mode: Mode = 'init';
  let p1 = '';
  let promptPrefix = '';
  let fromPromptCollected = '';
  let fromZeroCollected = '';
  let limit4Collected = '';
  let limit4Offset = 0;
  let limit4Pages = 0;
  let nextOffset = 0;
  const seenPageBytes: number[] = [];

  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    if (mode === 'init') {
      mode = 'from-prompt';
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c-echo', name: 'echo', arguments: '{}' }] };
      return;
    }
    const last = request.payload.messages.at(-1);
    assert.ok(last !== undefined && last.role === 'tool');
    if (mode === 'from-prompt' && last.callId === 'c-echo') {
      const m = PROMPT_PATTERN.exec(last.content);
      assert.ok(m?.groups);
      assert.equal(m.groups.kind, 'projection');
      promptPrefix = m.groups.prefix;
      p1 = m.groups.ref;
      nextOffset = Number(m.groups.offset);
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'p-1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: nextOffset, limit: 8192 }) }],
      };
      return;
    }
    const rawBytes = Buffer.byteLength(last.content, 'utf8');
    assert.ok(rawBytes <= 8192, `page receipt exceeded 8192 bytes: ${rawBytes}`);
    seenPageBytes.push(rawBytes);
    const page = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
    assert.equal(page.artifactRef, p1);
    if (mode === 'from-prompt') {
      assert.ok(page.done || page.nextOffset > nextOffset, 'non-final page must strictly advance');
      assert.ok(page.done || page.text.length > 0, 'non-final page must be non-empty');
      fromPromptCollected += page.text;
      if (!page.done) {
        nextOffset = page.nextOffset;
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: `p-${seenPageBytes.length}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: nextOffset, limit: 8192 }) }],
        };
        return;
      }
      assert.equal(page.nextOffset, reportBytes.length);
      mode = 'from-zero';
      nextOffset = 0;
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'z-0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 0, limit: 8192 }) }],
      };
      return;
    }
    if (mode === 'from-zero') {
      assert.ok(page.done || page.nextOffset > nextOffset);
      fromZeroCollected += page.text;
      if (!page.done) {
        nextOffset = page.nextOffset;
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: `z-${seenPageBytes.length}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: nextOffset, limit: 8192 }) }],
        };
        return;
      }
      assert.equal(page.nextOffset, reportBytes.length);
      mode = 'limit4';
      limit4Offset = 0;
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'l4-0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 0, limit: 4 }) }],
      };
      return;
    }
    if (mode === 'limit4') {
      assert.ok(page.nextOffset > limit4Offset);
      limit4Collected += page.text;
      limit4Offset = page.nextOffset;
      limit4Pages += 1;
      if (limit4Pages < 12) {
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: `l4-${limit4Pages}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: limit4Offset, limit: 4 }) }],
        };
        return;
      }
      mode = 'eof';
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'eof', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: reportBytes.length, limit: 8192 }) }],
      };
      return;
    }
    if (mode === 'eof') {
      assert.equal(page.text, '');
      assert.equal(page.nextOffset, reportBytes.length);
      assert.equal(page.done, true);
      mode = 'done';
      yield { type: 'result', text: 'all paged', stop: 'stop' };
    }
  } };

  const { session, artifacts } = openRoomy(t, protocol, { tools: [tool] });
  const outcome = await (await session.submit('r1', 'go')).wait();
  assert.deepEqual(outcome, { status: 'completed', output: 'all paged' });
  assert.equal(executions, 1, 'business tool must execute only once');
  assert.equal(formats, 1, 'toModel formatter must execute only once');
  assert.equal(promptPrefix + fromPromptCollected, report, 'prefix + prompt-offset pages must equal full display byte-for-byte');
  assert.equal(fromZeroCollected, report, 'offset-0 pages must equal full display byte-for-byte including leading U+FEFF');
  assert.equal(fromZeroCollected.charCodeAt(0), 0xfeff, 'leading U+FEFF must be preserved');
  assert.equal(Buffer.from(limit4Collected, 'utf8').equals(reportBytes.subarray(0, limit4Offset)), true, 'limit=4 pages must match raw prefix byte-for-byte');
  assert.equal(limit4Collected.charCodeAt(0), 0xfeff, 'limit=4 page 1 must preserve leading U+FEFF');
  assert.ok(seenPageBytes.length >= 16);

  // Verify every read_artifact call record has producerCallRef, inline evidence, no continuation, and no extra page files on disk.
  const calls = latestCalls(session);
  const producerCall = [...calls.values()].find(record => record.name === 'echo')!;
  const link = producerCall.continuation as CallContinuation;
  assert.deepEqual(readdirSync(artifacts), [`${link.digest}.json`], 'read_artifact pages must never create page artifacts');
  const pageCalls = [...calls.values()].filter(record => record.name === 'read_artifact');
  assert.ok(pageCalls.length >= 16);
  for (const call of pageCalls) {
    assert.equal(call.status, 'succeeded');
    assert.equal(call.producerCallRef, producerCall.callRef);
    assert.equal(Object.hasOwn(call, 'continuation'), false);
    assert.equal('value' in (call.evidence as Record<string, unknown>), true);
    assert.equal(parseCall(call.callRef as string, call).producerCallRef, producerCall.callRef);
  }
  // Public session.messages() succeeds after multi-round p1 paging.
  assert.equal(session.messages().messages.filter(m => m.name === 'read_artifact' && !m.isError).length, pageCalls.length);

  // Exhaustive full-buffer limit=4 sweep over the entire escape-dense artifact via readArtifactPage.
  let sweepOffset = 0;
  let sweepText = '';
  while (true) {
    const encoded = readArtifactPage(artifacts, p1, sweepOffset, 4, link);
    assert.ok(Buffer.byteLength(encoded.content, 'utf8') <= 8192);
    assert.deepEqual(JSON.parse(encoded.content), encoded.page);
    if (!encoded.page.done) assert.ok(encoded.page.nextOffset > sweepOffset && encoded.page.text.length > 0);
    sweepText += encoded.page.text;
    sweepOffset = encoded.page.nextOffset;
    if (encoded.page.done) break;
  }
  assert.equal(sweepOffset, reportBytes.length);
  assert.equal(sweepText, report, 'full limit=4 sweep must match escape-dense BOM text byte-for-byte');
});

test('read_artifact edge cases: mid-codepoint alignment, out-of-bounds offset, undersized limit, invalid params', async t => {
  // Exact content: "\uFEFF" (3B) + "中" (3B) + "😀" (4B) + "A".repeat(8200) -> > 8192 bytes, kind=projection.
  const report = `\uFEFF中😀${'A'.repeat(8200)}`;
  const totalBytes = Buffer.byteLength(report, 'utf8');
  const tool = echo(() => ({ n: 1 }), () => report);
  let p1 = '';
  let round = 0;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    round += 1;
    if (round === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c0', name: 'echo', arguments: '{}' }] };
      return;
    }
    if (round === 2) {
      const m = PROMPT_PATTERN.exec(request.payload.messages.at(-1)!.content);
      assert.ok(m?.groups);
      p1 = m.groups.ref;
      yield {
        type: 'result', text: '', stop: 'tools', toolCalls: [
          // 1) offset inside first 3-byte U+FEFF (byte 1) -> aligns forward to byte 3 ("中")
          { id: 'r-mid', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 1, limit: 3 }) },
          // 2) offset at "中" (byte 3) with limit=2 -> cannot fit 3-byte codepoint -> invalid-arguments
          { id: 'r-small-cjk', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 3, limit: 2 }) },
          // 3) offset at "😀" (byte 6) with limit=3 -> cannot fit 4-byte codepoint -> invalid-arguments
          { id: 'r-small-emoji', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 6, limit: 3 }) },
          // 4) offset past EOF -> invalid-arguments
          { id: 'r-oob', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: totalBytes + 1, limit: 16 }) },
          // 5) negative offset -> invalid-arguments
          { id: 'r-neg', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: -1, limit: 16 }) },
          // 6) limit=0 -> invalid-arguments
          { id: 'r-zero', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 0, limit: 0 }) },
          // 7) limit=8193 -> invalid-arguments
          { id: 'r-over', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 0, limit: 8193 }) },
          // 8) exact EOF -> empty text, done=true
          { id: 'r-eof', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: totalBytes, limit: 16 }) },
        ],
      };
      return;
    }
    yield { type: 'result', text: 'checked', stop: 'stop' };
  } };

  const { session } = openRoomy(t, protocol, { tools: [tool] });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'checked' });
  const receipts = session.messages().messages.filter(m => m.name === 'read_artifact');
  assert.equal(receipts.length, 8);
  // 1) mid-codepoint aligned to "中" (bytes 3..6)
  assert.equal(receipts[0].isError, false);
  assert.deepEqual(JSON.parse(receipts[0].content), { artifactRef: p1, text: '中', nextOffset: 6, done: false });
  // 2..7) all invalid-arguments
  for (const idx of [1, 2, 3, 4, 5, 6]) {
    assert.equal(receipts[idx].isError, true, `case ${idx} must fail`);
    assert.ok(receipts[idx].content.includes('invalid-arguments'), `case ${idx}: ${receipts[idx].content}`);
    const rec = latestCalls(session).get(receipts[idx].callRef!)!;
    assert.equal(rec.status, 'failed');
    assert.equal((rec.error as { code?: string }).code, 'invalid-arguments');
    assert.equal(Object.hasOwn(rec, 'producerCallRef'), false);
  }
  // 8) exact EOF
  assert.equal(receipts[7].isError, false);
  assert.deepEqual(JSON.parse(receipts[7].content), { artifactRef: p1, text: '', nextOffset: totalBytes, done: true });

  // Direct unit checks: mid-last-codepoint aligns to EOF empty page; tight JSON budget that cannot fit 1st char fails invalid-arguments.
  const tail = Buffer.from('中', 'utf8');
  assert.deepEqual(encodeArtifactPage(tail, p1, 1, 4).page, { artifactRef: p1, text: '', nextOffset: 3, done: true });
  assert.throws(() => encodeArtifactPage(tail, p1, 0, 4, 20), (err: unknown) => err instanceof ServiceError && err.code === 'invalid-arguments');
});

test('two same-path producers with identical bytes enforce per-producer p1 authorization and gate order', async t => {
  const shared = { body: 'S'.repeat(9000) };
  const alpha = defineTool({
    name: 'alpha', description: 'Alpha.', sources: ['src:alpha'], parameters: { type: 'object' }, execute: () => shared,
  });
  const beta = defineTool({
    name: 'beta', description: 'Beta.', sources: ['src:beta'], parameters: { type: 'object' }, execute: () => shared,
  });

  let alphaP1 = '';
  let betaP1 = '';
  let denyAlpha = false;
  let denyOpBeta = false;
  let undecidedBeta = false;
  const authLog: { action: string; tool?: string; sources?: readonly string[] }[] = [];
  let round = 0;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    round += 1;
    if (round === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: 'c-a', name: 'alpha', arguments: '{}' },
        { id: 'c-b', name: 'beta', arguments: '{}' },
      ] };
      return;
    }
    if (round === 2) {
      const toolMsgs = request.payload.messages.filter(m => m.role === 'tool');
      alphaP1 = PROMPT_PATTERN.exec(toolMsgs[0].content)!.groups!.ref;
      betaP1 = PROMPT_PATTERN.exec(toolMsgs[1].content)!.groups!.ref;
      assert.notEqual(alphaP1, betaP1);
      // Read page 1 of alpha (allowed), then revoke alpha for next round.
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: 'r-a1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: alphaP1, offset: 0, limit: 64 }) },
      ] };
      return;
    }
    if (round === 3) {
      // Revoke src:alpha: reading alphaP1 must fail forbidden (cannot fall back to beta!), while betaP1 still succeeds.
      denyAlpha = true;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: 'r-a2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: alphaP1, offset: 64, limit: 64 }) },
        { id: 'r-b1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: betaP1, offset: 0, limit: 64 }) },
      ] };
      return;
    }
    if (round === 4) {
      // Restore alpha so readContext can read round 2's page 1, test Gate 1 denial on betaP1 (zero Gate 2 call).
      denyAlpha = false;
      denyOpBeta = true;
      authLog.length = 0;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: 'r-b-op', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: betaP1, offset: 64, limit: 64 }) },
      ] };
      return;
    }
    if (round === 5) {
      denyOpBeta = false;
      undecidedBeta = true;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: 'r-b-null', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: betaP1, offset: 64, limit: 64 }) },
      ] };
      return;
    }
    yield { type: 'result', text: 'done', stop: 'stop' };
  } };

  const { session } = openRoomy(t, protocol, {
    tools: [alpha, beta],
    authorize: access => {
      const readOffset = access.tool?.name === 'read_artifact'
        ? (access.tool.arguments as { offset?: number }).offset
        : undefined;
      if (access.action === 'read' && access.tool !== undefined) {
        if (denyOpBeta && access.tool.name === 'read_artifact' && readOffset === 64 && access.sources?.includes('src:beta')) {
          authLog.push({ action: access.action, tool: access.tool.name, sources: access.sources });
          return false;
        }
        if (undecidedBeta && access.sources?.includes('src:beta') && (access.tool.name === 'beta' || readOffset === 64)) {
          authLog.push({ action: access.action, tool: access.tool.name, sources: access.sources });
          if (access.tool.name === 'beta') return null;
        }
      }
      if (denyAlpha && access.action === 'read' && access.sources?.includes('src:alpha')) return false;
      return true;
    },
  });

  const outcome = await (await session.submit('r1', 'go')).wait();
  // Round 3 left denyAlpha=true when readContext ran before round 4, so readContext immediately caught the revoked alpha source (forbidden)!
  assert.equal(outcome.status, 'failed');
  assert.equal(outcome.code, 'forbidden');
  // Calling session.messages() while alpha is revoked also throws forbidden!
  assert.throws(() => session.messages(), (err: unknown) => err instanceof ServiceError && err.code === 'forbidden');
  // Restore alpha to inspect committed records: r-a1 succeeded, r-a2 was forbidden (did NOT fall back to beta!), r-b1 succeeded!
  denyAlpha = false;
  const msgs = session.messages().messages.filter(m => m.name === 'read_artifact');
  assert.equal(msgs.length, 3);
  assert.equal(msgs[0].isError, false);
  assert.equal(msgs[1].isError, true);
  assert.ok(msgs[1].content.includes('forbidden'));
  assert.equal(msgs[2].isError, false);
  assert.equal(JSON.parse(msgs[2].content).artifactRef, betaP1);

  // Now test Gate 1 denial (no Gate 2) and Gate 2 undecided (blocked) on betaP1 in a fresh turn.
  denyOpBeta = true;
  authLog.length = 0;
  round = 3; // Next stream call enters round 4 (Gate 1 denial on betaP1, offset=64) then round 5 (Gate 2 undecided -> blocked)
  const outcome2 = await (await session.submit('r2', 'next')).wait();
  assert.equal(outcome2.status, 'blocked');
  // Check Gate 1 denial call did NOT proceed to Gate 2 (beta).
  const bOpCall = [...latestCalls(session).values()].find(c => c.name === 'read_artifact' && c.requestId === 'r2' && c.status === 'not-executed' && (c.error as { code?: string }).code === 'forbidden');
  assert.ok(bOpCall !== undefined);
  const bNullCall = [...latestCalls(session).values()].find(c => c.name === 'read_artifact' && c.requestId === 'r2' && c.status === 'not-executed' && (c.error as { code?: string }).code === 'authorization-unavailable');
  assert.ok(bNullCall !== undefined);
  // Round 4 asked only Gate 1 (read_artifact, offset=64) and stopped; round 5 asked Gate 1 (read_artifact, offset=64) then Gate 2 (beta -> null).
  assert.deepEqual(authLog.map(item => item.tool), ['read_artifact', 'read_artifact', 'beta']);
});

test('authorized p1 read returns artifact-unavailable (503) on missing file, digest mismatch, or length mismatch', async t => {
  const report = `TARGET_${'k'.repeat(9000)}`;
  const tool = echo(() => ({ n: 1 }), () => report);
  let p1 = '';
  const rounds = new Map<string, number>();
  let activeReadRequest: string | null = null;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const input = request.payload.messages.filter(m => m.role === 'user').at(-1)?.content ?? '';
    const r = rounds.get(input) ?? 0;
    rounds.set(input, r + 1);
    if (input === 'produce' && r === 0) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c0', name: 'echo', arguments: '{}' }] };
      return;
    }
    if (input.startsWith('read-') && r === 0) {
      const targetRef = input === 'read-unknown' ? `p1.${'f'.repeat(64)}` : p1;
      activeReadRequest = input;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `c-${input}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: targetRef, offset: 0, limit: 64 }) }] };
      return;
    }
    activeReadRequest = null;
    yield { type: 'result', text: `${input} ok`, stop: 'stop' };
  } };

  const readAuths: string[] = [];
  const { session, artifacts } = openRoomy(t, protocol, {
    tools: [tool],
    authorize: access => {
      if (activeReadRequest !== null && access.action === 'read' && access.tool !== undefined) {
        const finished = [...latestCalls(session).values()].some(
          c => c.requestId === activeReadRequest && c.name === 'read_artifact' && c.status !== 'running',
        );
        if (!finished) readAuths.push(access.tool.name);
      }
      return true;
    },
  });

  assert.equal((await (await session.submit('produce', 'produce')).wait()).status, 'completed');
  const prod = [...latestCalls(session).values()].find(c => c.name === 'echo')!;
  const link = prod.continuation as CallContinuation;
  p1 = link.p1;
  const filePath = join(artifacts, `${link.digest}.json`);
  assert.equal(existsSync(filePath), true);

  // 0) Unaddressable p1 -> artifact-not-found with ZERO host auth.
  readAuths.length = 0;
  assert.equal((await (await session.submit('read-unknown', 'read-unknown')).wait()).status, 'completed');
  const unknownCall = [...latestCalls(session).values()].find(c => c.requestId === 'read-unknown' && c.name === 'read_artifact')!;
  assert.equal(unknownCall.status, 'failed');
  assert.equal((unknownCall.error as { code?: string }).code, 'artifact-not-found');
  assert.deepEqual(readAuths, []);

  // 1) Corrupt file content (digest mismatch) -> passes both gates, fails artifact-unavailable with zero body.
  writeFileSync(filePath, 'CORRUPTED_BYTES', 'utf8');
  readAuths.length = 0;
  assert.equal((await (await session.submit('read-digest', 'read-digest')).wait()).status, 'completed');
  const digestCall = [...latestCalls(session).values()].find(c => c.requestId === 'read-digest' && c.name === 'read_artifact')!;
  assert.equal(digestCall.status, 'failed');
  assert.equal((digestCall.error as { code?: string }).code, 'artifact-unavailable');
  assert.equal(Object.hasOwn(digestCall, 'producerCallRef'), false);
  assert.deepEqual(readAuths, ['read_artifact', 'echo']);
  const digestReceipt = session.messages().messages.find(m => m.callRef === digestCall.callRef)!;
  assert.equal(digestReceipt.isError, true);
  assert.ok(digestReceipt.content.includes('artifact-unavailable'));
  assert.equal(digestReceipt.content.includes('CORRUPTED_BYTES'), false);
  assert.equal(digestReceipt.content.includes('TARGET_'), false);

  // 2) Delete file -> passes both gates, fails artifact-unavailable.
  unlinkSync(filePath);
  readAuths.length = 0;
  assert.equal((await (await session.submit('read-missing', 'read-missing')).wait()).status, 'completed');
  const missingCall = [...latestCalls(session).values()].find(c => c.requestId === 'read-missing' && c.name === 'read_artifact')!;
  assert.equal(missingCall.status, 'failed');
  assert.equal((missingCall.error as { code?: string }).code, 'artifact-unavailable');
  assert.deepEqual(readAuths, ['read_artifact', 'echo']);

  // 3) Restore valid file, but tamper continuation.bytes in the call record -> passes both gates, fails artifact-unavailable.
  writeFileSync(filePath, report, 'utf8');
  session.appendBusiness([{
    id: `call:${prod.callRef as string}`,
    value: { ...prod, continuation: { ...link, bytes: link.bytes + 1 } },
  }]);
  readAuths.length = 0;
  assert.equal((await (await session.submit('read-length', 'read-length')).wait()).status, 'completed');
  const lengthCall = [...latestCalls(session).values()].find(c => c.requestId === 'read-length' && c.name === 'read_artifact')!;
  assert.equal(lengthCall.status, 'failed');
  assert.equal((lengthCall.error as { code?: string }).code, 'artifact-unavailable');
  assert.deepEqual(readAuths, ['read_artifact', 'echo']);
  const lengthReceipt = session.messages().messages.find(m => m.callRef === lengthCall.callRef)!;
  assert.equal(lengthReceipt.isError, true);
  assert.ok(lengthReceipt.content.includes('artifact-unavailable'));
  assert.equal(lengthReceipt.content.includes('TARGET_'), false);
});

test('a p1 page with a missing or mismatched producerCallRef is corrupt and does not fall back to ownedRefs', async t => {
  const report = 'P'.repeat(20_000);
  let stage = 0;
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const receipt = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('[truncated model text'));
    if (stage === 0) {
      stage = 1;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'w', name: 'echo', arguments: '{}' }] };
      return;
    }
    if (stage === 1) {
      const marker = /read_artifact\((\{.*\})\)$/.exec(receipt?.content ?? '');
      assert.ok(marker);
      stage = 2;
      const args = JSON.parse(marker?.[1] ?? '') as { artifactRef: string; offset: number };
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'p', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: args.artifactRef, offset: 0, limit: 64 }) }] };
      return;
    }
    if (stage === 2) {
      stage = 3;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 's', name: 'side', arguments: '{}' }] };
      return;
    }
    yield { type: 'result', text: 'done', stop: 'stop' };
  } };
  const echoTool = echo(() => report, () => report);
  const side = defineTool({ name: 'side', description: 'Other.', parameters: { type: 'object' }, sources: ['other'], execute: () => 'side' });
  const { session } = openRoomy(t, protocol, { tools: [echoTool, side] });
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  const producer = [...latestCalls(session).values()].find(call => call.name === 'echo')!;
  const page = [...latestCalls(session).values()].find(call => call.name === 'read_artifact' && call.status === 'succeeded')!;
  const other = [...latestCalls(session).values()].find(call => call.name === 'side')!;
  assert.equal(page.producerCallRef, producer.callRef);
  assert.equal((producer.continuation as CallContinuation).p1, (page.prepared as { artifactRef: string }).artifactRef);
  const saved = structuredClone(page);
  const corrupt = (value: Record<string, unknown>): void => {
    session.appendBusiness([{ id: `call:${page.callRef as string}`, value }]);
    assert.throws(() => session.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
    assert.throws(() => session.toolFacts({ requestId: 'r1', conversationId: 'main' }), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  };
  const { producerCallRef: _omit, ...missing } = saved;
  corrupt(missing);
  corrupt({ ...saved, producerCallRef: other.callRef });
  corrupt({ ...saved, producerCallRef: '99999999-9999-4999-8999-999999999999' });
  session.appendBusiness([{ id: `call:${page.callRef as string}`, value: saved }]);
  assert.equal(session.messages().messages.some(message => message.callRef === page.callRef && message.isError !== true), true);
});

test('coordination recovery completeCall publishes a p1 continuation link and supports read_artifact paging', async t => {
  const dataDir = directory();
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const s of servers) await s.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const childCount = 65;
  const gate = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let held = 0;
  const holdTool = defineTool({
    name: 'hold',
    description: 'Hold until released.',
    parameters: { type: 'object' },
    execute: async () => {
      held += 1;
      await gate.promise;
      return { ok: true };
    },
  });

  const endSchema = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'COORD_PARENT',
    sampling: { maxOutputTokens: 256 },
    tools: ['hold'],
    delegation: {
      maxGeneration: 1,
      maxChildren: childCount,
      targets: { worker: { model: 'prov/text', instructions: 'COORD_CHILD', tools: ['hold'], end: endSchema } },
    },
  });

  // First process: parent creates 65 children (each blocks inside `hold`), then calls `conversation_observe({ wait: true })`.
  let mainStep = 0;
  const firstProtocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    if (request.payload.messages[0].content.includes('COORD_CHILD')) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name: 'hold', arguments: '{}' }] };
      return;
    }
    mainStep += 1;
    if (mainStep === 1) {
      const creates = Array.from({ length: childCount }, (_, i) => ({
        id: `cc-${i}`,
        name: 'conversation_create',
        arguments: JSON.stringify({ key: `k${i}`, target: 'worker' }),
      }));
      creates.push({ id: 'obs', name: 'conversation_observe', arguments: '{"wait":true}' });
      yield { type: 'result', text: '', stop: 'tools', toolCalls: creates };
      return;
    }
    yield { type: 'result', text: 'unexpected', stop: 'stop' };
  } };

  const server1 = createAgentServer({
    dataDir, channels: [channel], providers: [ROOMY_PROVIDER], registeredTools: [holdTool],
    protocol: firstProtocol, authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(server1);
  const sessionId = randomUUID();
  const session1 = server1.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  void session1.submit('r1', 'start');

  // Wait until all 65 children entered `hold` and parent's `conversation_observe` is admitted running.
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const observeRunning = [...latestCalls(session1).values()].some(
      record => record.name === 'conversation_observe' && record.status === 'running'
        && (record.prepared as { wait?: boolean } | null)?.wait === true,
    );
    if (held === childCount && observeRunning) break;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  const admittedObserve = [...latestCalls(session1).values()].find(
    record => record.name === 'conversation_observe' && record.status === 'running',
  );
  assert.ok(admittedObserve !== undefined, 'conversation_observe wait should be admitted running');
  const observeCallRef = admittedObserve.callRef as string;
  await server1.close();

  // Second process: reopen, recover, and resume. `resumeWait` -> `completeCall` finishes the >8192-byte observe receipt with a `p1.` marker;
  // the resumed parent model then pages the full observe JSON back with `read_artifact`!
  let resumedP1 = '';
  let resumedPrefix = '';
  let resumedCollected = '';
  let resumedOffset = 0;
  const secondProtocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    if (request.payload.messages[0].content.includes('COORD_CHILD')) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name: 'end', arguments: '{"answer":"child-done"}' }] };
      return;
    }
    const last = request.payload.messages.at(-1);
    assert.ok(last !== undefined && last.role === 'tool');
    if (last.callId === 'obs') {
      const m = PROMPT_PATTERN.exec(last.content);
      assert.ok(m?.groups, `resumed observe receipt must carry two-line p1 marker, got: ${last.content.slice(-200)}`);
      assert.equal(m.groups.kind, 'evidence');
      resumedPrefix = m.groups.prefix;
      resumedP1 = m.groups.ref;
      resumedOffset = Number(m.groups.offset);
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'obs-p1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: resumedP1, offset: resumedOffset, limit: 8192 }) }],
      };
      return;
    }
    assert.ok(last.callId.startsWith('obs-p'));
    assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192);
    const page = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
    assert.equal(page.artifactRef, resumedP1);
    resumedCollected += page.text;
    if (!page.done) {
      resumedOffset = page.nextOffset;
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: `obs-p-${resumedOffset}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: resumedP1, offset: resumedOffset, limit: 8192 }) }],
      };
      return;
    }
    yield { type: 'result', text: 'resumed-and-paged', stop: 'stop' };
  } };

  const server2 = createAgentServer({
    dataDir, channels: [channel], providers: [ROOMY_PROVIDER], registeredTools: [holdTool],
    protocol: secondProtocol, authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(server2);
  const session2 = server2.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  session2.recover();
  const resumedOutcome = await (await session2.submit('r1', 'start')).wait();
  assert.deepEqual(resumedOutcome, { status: 'completed', output: 'resumed-and-paged' });

  const completedObserve = latestCalls(session2).get(observeCallRef)!;
  assert.equal(completedObserve.status, 'succeeded');
  const obsContinuation = completedObserve.continuation as CallContinuation;
  assert.ok(obsContinuation !== undefined, 'completeCall must persist continuation on truncated resumed observe');
  assert.equal(obsContinuation.kind, 'evidence');
  assert.equal(obsContinuation.p1, producerRef(sessionId, observeCallRef, 'evidence'));
  assert.equal(resumedP1, obsContinuation.p1);
  assert.deepEqual(parseCall(observeCallRef, completedObserve).continuation, obsContinuation);

  const reassembled = resumedPrefix + resumedCollected;
  assert.equal(Buffer.byteLength(reassembled, 'utf8'), obsContinuation.bytes);
  const parsedObserve = JSON.parse(reassembled) as { items: unknown[]; reason: string };
  assert.equal(parsedObserve.items.length, childCount);
  assert.equal(parsedObserve.reason, 'completed');
});

test('milestone main chain: escape-dense report -> W-05 compaction -> full p1 paging -> cold reopen -> refresh -> revoke zero delivery', async t => {
  const dataDir = directory();
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const s of servers) await s.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const escapeUnit = 'A"\\中\u0007\n😀';
  const fullReport = `\uFEFF${escapeUnit.repeat(1100)}END`;
  assert.ok(Buffer.byteLength(fullReport, 'utf8') > 12_000);
  const shortSummary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');

  let executions = 0;
  let formats = 0;
  const reportTool = defineTool({
    name: 'report',
    description: 'Produce an escape-dense report.',
    parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    sources: ['vault'],
    execute: () => {
      executions += 1;
      return { id: 'rep-1', seq: executions };
    },
    toModel: () => {
      formats += 1;
      return formats === 1 ? fullReport : `REFRESHED_${formats}_${fullReport}`;
    },
  });

  const compactProvider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 20_000, maxOutputTokens: 200 }],
  };
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Main milestone chain.',
    tools: ['report'],
  });

  let denyPrepared = false;
  let unknownPrepared = false;
  const authorize = (access: Access): boolean | null => {
    if (
      access.action === 'read'
      && access.tool?.name === 'report'
      && (access.tool.arguments as { id?: string } | undefined)?.id === 'rep-1'
    ) {
      if (unknownPrepared) return null;
      if (denyPrepared) return false;
    }
    return true;
  };

  let p1 = '';
  let prefix = '';
  let firstOffset = 0;
  let collected = '';
  let compactionRuns = 0;
  let pageCalls = 0;
  let coldCalls = 0;
  let refreshedP1 = '';
  let phase: 'produce' | 'compact' | 'page' | 'cold-page' | 'refresh' | 'revoked' = 'produce';

  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    if (phase === 'revoked') {
      coldCalls += 1;
      yield { type: 'result', text: 'must-not-send', stop: 'stop' };
      return;
    }
    // W-05 blocking compaction summary request carries no tools.
    if (request.payload.tools === undefined) {
      compactionRuns += 1;
      yield { type: 'result', text: shortSummary, stop: 'stop' };
      return;
    }
    const last = request.payload.messages.at(-1);
    if (phase === 'produce') {
      if (last?.role === 'user') {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rep1', name: 'report', arguments: '{"id":"rep-1"}' }] };
        return;
      }
      assert.equal(last?.role, 'tool');
      assert.ok(request.payload.tools.some(spec => spec.name === 'read_artifact'), 'read_artifact must be declared on next request');
      const m = PROMPT_PATTERN.exec(last.content);
      assert.ok(m?.groups, `expected two-line p1 marker, got: ${last.content.slice(-160)}`);
      assert.equal(m.groups.kind, 'projection');
      prefix = m.groups.prefix;
      p1 = m.groups.ref;
      firstOffset = Number(m.groups.offset);
      assert.equal(Buffer.byteLength(prefix, 'utf8'), firstOffset);
      yield { type: 'result', text: `produced_${'a'.repeat(36_000)}`, stop: 'stop' };
      return;
    }
    if (phase === 'compact') {
      yield { type: 'result', text: 'compacted', stop: 'stop' };
      return;
    }
    if (phase === 'page') {
      if (last?.role === 'user') {
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: 'pg0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: firstOffset, limit: 8192 }) }],
        };
        return;
      }
      assert.equal(last?.role, 'tool');
      assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192, 'page JSON must stay <= 8192 UTF-8 bytes');
      assert.equal(last.content.includes('[truncated model text'), false, 'page must never become page-of-page');
      const page = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
      assert.equal(page.artifactRef, p1);
      pageCalls += 1;
      collected += page.text;
      if (!page.done) {
        assert.ok(page.text.length > 0 && page.nextOffset > firstOffset);
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: `pg${pageCalls}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: page.nextOffset, limit: 8192 }) }],
        };
        return;
      }
      yield { type: 'result', text: 'paged-to-done', stop: 'stop' };
      return;
    }
    if (phase === 'cold-page') {
      if (last?.role === 'user') {
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: 'cpg0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: 0, limit: 64 }) }],
        };
        return;
      }
      assert.equal(last?.role, 'tool');
      const page = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
      assert.equal(page.artifactRef, p1);
      assert.equal(page.text.startsWith('\uFEFF'), true, 'cold read from 0 must preserve leading U+FEFF');
      assert.equal(page.done, false);
      yield { type: 'result', text: 'cold-paged', stop: 'stop' };
      return;
    }
    if (phase === 'refresh') {
      if (last?.role === 'user') {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rep2', name: 'report', arguments: '{"id":"rep-1"}' }] };
        return;
      }
      assert.equal(last?.role, 'tool');
      const m = PROMPT_PATTERN.exec(last.content);
      assert.ok(m?.groups);
      refreshedP1 = m.groups.ref;
      yield { type: 'result', text: 'refreshed', stop: 'stop' };
      return;
    }
    throw new Error(`unexpected phase: ${phase}`);
  } };

  const server1 = createAgentServer({
    dataDir, channels: [channel], providers: [compactProvider], registeredTools: [reportTool],
    protocol, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(server1);
  const sessionId = randomUUID();
  const s1 = server1.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });

  const r1 = await (await s1.submit('r1', 'make report')).wait();
  assert.equal(r1.status, 'completed');
  assert.equal(executions, 1);
  assert.equal(formats, 1);

  // Trigger real W-05 blocking compaction: r2 keeps >= keepRecent so all of r1 compacts into the 5-section summary.
  phase = 'compact';
  assert.deepEqual(await (await s1.submit('r2', 'u'.repeat(28_000))).wait(), { status: 'completed', output: 'compacted' });
  assert.equal(compactionRuns, 1, 'W-05 blocking compaction must run and adopt');
  const hasReplacement = [...s1.journal.records].some(([k, v]) => k.startsWith('compaction:') && (v as Record<string, unknown>).replacement !== undefined);
  assert.equal(hasReplacement, true);

  // Page along original p1 after adopted compaction, all the way to done.
  phase = 'page';
  assert.deepEqual(await (await s1.submit('r3', 'read rest')).wait(), { status: 'completed', output: 'paged-to-done' });
  assert.ok(pageCalls >= 2, `expected multi-page escape-dense reconstruction, got ${pageCalls} pages`);
  assert.equal(prefix + collected, fullReport, 'prefix + paged text must match full display bytes exactly');
  assert.equal(executions, 1, 'business tool must execute exactly once across produce, compaction, and paging');
  assert.equal(formats, 1, 'formatter must run exactly once');
  await server1.close();
  servers.pop();

  // Cold reopen -> continue paging along p1 without re-executing business tool or formatter.
  const server2 = createAgentServer({
    dataDir, channels: [channel], providers: [compactProvider], registeredTools: [reportTool],
    protocol, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(server2);
  const s2 = server2.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(executions, 1);
  assert.equal(formats, 1);

  phase = 'cold-page';
  assert.deepEqual(await (await s2.submit('r4', 'cold continue')).wait(), { status: 'completed', output: 'cold-paged' });
  assert.equal(executions, 1, 'cold reopen paging must not re-run business tool');
  assert.equal(formats, 1, 'cold reopen paging must not re-run formatter');

  // Dedicated independent business call verifies refresh still dispatches.
  phase = 'refresh';
  assert.deepEqual(await (await s2.submit('r5', 'refresh')).wait(), { status: 'completed', output: 'refreshed' });
  assert.equal(executions, 2, 'explicit refresh must dispatch the business tool again');
  assert.equal(formats, 2);
  assert.notEqual(refreshedP1, p1, 'distinct business call must publish a distinct p1 locator');

  // Revoke specific prepared resource -> history, facts, value read, and new submit refuse with zero model send.
  phase = 'revoked';
  denyPrepared = true;
  assert.throws(() => s2.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.throws(() => s2.toolFacts({ requestId: 'r3', conversationId: 'main' }), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.deepEqual(await (await s2.submit('r6-deny', 'after revoke')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(coldCalls, 0);

  denyPrepared = false;
  unknownPrepared = true;
  assert.throws(() => s2.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'authorization-unavailable');
  assert.deepEqual(await (await s2.submit('r7-unk', 'after unknown')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(coldCalls, 0);
});

test('milestone delegation relay: ask specific prepared revocation and send p1 producerCallRef closure', async t => {
  const dataDir = directory();
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const s of servers) await s.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const payload = { blob: 'S'.repeat(12_000) };
  const fetchTool = defineTool({
    name: 'fetch',
    description: 'Fetch secret doc.',
    parameters: { type: 'object', properties: { doc: { type: 'string' } }, required: ['doc'] },
    sources: ['vault'],
    execute: () => payload,
  });

  const endSchema = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'RELAY_PARENT',
    tools: ['fetch'],
    delegation: {
      maxGeneration: 1,
      maxChildren: 2,
      targets: {
        worker: { model: 'prov/text', instructions: 'RELAY_CHILD', tools: ['fetch'], end: endSchema },
      },
    },
  });

  let denyPrepared = false;
  let unknownPrepared = false;
  let denySourcesOnly = false;
  const authorize = (access: Access): boolean | null => {
    if (access.action !== 'read') return true;
    if (access.tool === undefined) {
      if (denySourcesOnly && access.sources?.includes('vault')) return false;
      return true;
    }
    if (access.tool.name === 'fetch' && (access.tool.arguments as { doc?: string } | undefined)?.doc === 'secret') {
      if (unknownPrepared) return null;
      if (denyPrepared) return false;
    }
    return true;
  };

  let childStep = 0;
  let parentStep = 0;
  let childId = '';
  let postRevokeModelCalls = 0;
  let postRevoke = false;

  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    if (postRevoke) {
      postRevokeModelCalls += 1;
      yield { type: 'result', text: 'must-not-send', stop: 'stop' };
      return;
    }
    const sys = request.payload.messages[0]?.content ?? '';
    if (sys.includes('RELAY_CHILD')) {
      childStep += 1;
      if (childStep === 1) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'cf1', name: 'fetch', arguments: '{"doc":"secret"}' }] };
        return;
      }
      if (childStep === 2) {
        const last = request.payload.messages.at(-1)!;
        const m = PROMPT_PATTERN.exec(last.content);
        assert.ok(m?.groups);
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: 'cr1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: m.groups.ref, offset: Number(m.groups.offset), limit: 64 }) }],
        };
        return;
      }
      if (childStep === 3) {
        // Attempt send to parent while sources-level vault is denied: must fail with conversation-forbidden / material-read.
        const parentMatch = /your parent conversation ID is ([^.;\s]+)/.exec(sys);
        assert.ok(parentMatch !== null);
        denySourcesOnly = true;
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [{ id: 'cs1', name: 'conversation_message', arguments: JSON.stringify({ mode: 'send', conversationId: parentMatch[1], content: 'relayed secret snippet' }) }],
        };
        return;
      }
      denySourcesOnly = false;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'ce1', name: 'end', arguments: '{"answer":"child-finished"}' }] };
      return;
    }
    // Ask sampling request carries no tools.
    if (request.payload.tools === undefined) {
      yield { type: 'result', text: 'ask-summary-of-child-page', stop: 'stop' };
      return;
    }
    parentStep += 1;
    if (parentStep === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'pc1', name: 'conversation_create', arguments: '{"key":"w1","target":"worker","material":"read doc"}' }] };
      return;
    }
    if (parentStep === 2) {
      const created = JSON.parse(request.payload.messages.at(-1)!.content) as { conversationId: string };
      childId = created.conversationId;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'po1', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: [childId], wait: true }) }] };
      return;
    }
    if (parentStep === 3) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'pa1', name: 'conversation_message', arguments: JSON.stringify({ mode: 'ask', conversationId: childId, content: 'summarize the read page' }) }] };
      return;
    }
    yield { type: 'result', text: 'parent-done', stop: 'stop' };
  } };

  const server = createAgentServer({
    dataDir, channels: [channel], providers: [ROOMY_PROVIDER], registeredTools: [fetchTool],
    protocol, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'parent-done' });

  // Verify child's send carrying p1 read_artifact was refused on sources-level read and wrote zero inbox record.
  const calls = latestCalls(session);
  const refusedSend = [...calls.values()].find(c => c.name === 'conversation_message' && c.status === 'failed');
  assert.ok(refusedSend !== undefined, 'child send must fail when receiver lacks producer sources read');
  assert.equal((refusedSend.error as Record<string, unknown>).code, 'conversation-forbidden');
  assert.equal([...session.journal.records.keys()].some(k => k.startsWith('inbox:')), false);

  // Verify TS send closure (receiptSources) rejects a p1 read_artifact page with missing or wrong producerCallRef.
  const childMsgs: ConversationMessage[] = [...session.journal.records]
    .filter(([k]) => k.startsWith(`message:${childId}:`))
    .map(([, v]) => parseMessage(v))
    .sort((a, b) => a.index - b.index);
  const readReceipt = childMsgs.find(m => m.role === 'tool' && m.name === 'read_artifact');
  assert.ok(readReceipt !== undefined);
  const readCall = calls.get(readReceipt.callRef!)!;
  assert.deepEqual(receiptSources({ records: session.journal.records }, childMsgs, readReceipt), ['vault']);
  const missingLocator = new Map(session.journal.records);
  const { producerCallRef: _omit, ...withoutLocator } = readCall;
  missingLocator.set(`call:${readReceipt.callRef!}`, withoutLocator);
  assert.throws(
    () => receiptSources({ records: missingLocator }, childMsgs, readReceipt),
    (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session',
  );
  const wrongLocator = new Map(session.journal.records);
  wrongLocator.set(`call:${readReceipt.callRef!}`, { ...readCall, producerCallRef: '99999999-9999-4999-8999-999999999999' });
  assert.throws(
    () => receiptSources({ records: wrongLocator }, childMsgs, readReceipt),
    (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session',
  );

  // Now revoke ONLY specific prepared resource fetch({doc:"secret"}) while sources-level vault stays ALLOWED.
  postRevoke = true;
  denyPrepared = true;
  assert.throws(() => session.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.throws(() => session.toolFacts({ requestId: 'r1', conversationId: 'main' }), (error: unknown) => error instanceof ServiceError && error.code === 'forbidden');
  assert.deepEqual(await (await session.submit('r2-deny', 'continue')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(postRevokeModelCalls, 0, 'revoking specific prepared resource after ask relay must block with zero model sends');

  denyPrepared = false;
  unknownPrepared = true;
  assert.throws(() => session.messages(), (error: unknown) => error instanceof ServiceError && error.code === 'authorization-unavailable');
  assert.deepEqual(await (await session.submit('r3-unk', 'continue')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(postRevokeModelCalls, 0);
});

test('milestone 1.5 fault injection: display write failure, orphan file unaddressable, and maxToolCalls not bypassed', async t => {
  const dataDir = directory();
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const s of servers) await s.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  // (a) Display file write failure: place a regular file at `<sessionId>/artifacts` so `writeArtifact`'s mkdir fails with storage-failed.
  const displayText = 'W'.repeat(12_000);
  const failSessionId = randomUUID();
  mkdirSync(join(dataDir, 'chat', failSessionId), { recursive: true });
  writeFileSync(join(dataDir, 'chat', failSessionId, 'artifacts'), 'block-dir', 'utf8');

  const writeFailTool = echo(() => ({ small: 1 }), () => displayText);
  let writeFailStep = 0;
  const serverFail = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['echo'] })],
    providers: [ROOMY_PROVIDER],
    registeredTools: [writeFailTool],
    protocol: { async *stream() {
      writeFailStep += 1;
      if (writeFailStep === 1) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'w1', name: 'echo', arguments: '{}' }] };
        return;
      }
      yield { type: 'result', text: 'after-fail', stop: 'stop' };
    } },
    authorize: () => true,
    resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(serverFail);
  const failSession = serverFail.createSession({ channel: 'chat', sessionId: failSessionId, principal: PRINCIPAL });
  const failOutcome = await (await failSession.submit('r-wf', 'go')).wait();
  assert.deepEqual(failOutcome, { status: 'completed', output: 'after-fail' });
  // Journal remained usable: original inline evidence is preserved, call failed paired with storage-failed, and no p1 continuation marker was published.
  const failCalls = [...latestCalls(failSession).values()];
  assert.equal(failCalls.length, 1);
  assert.equal(failCalls[0].status, 'failed');
  assert.equal((failCalls[0].error as Record<string, unknown>).code, 'storage-failed');
  assert.deepEqual(failCalls[0].evidence, { value: { small: 1 } });
  assert.equal(failCalls[0].continuation, undefined);
  await serverFail.close();
  servers.pop();

  // (b) Orphan display file written on disk without a committed call/continuation link is unaddressable (0 host auth).
  const orphanSessionId = randomUUID();
  const orphanDir = join(dataDir, 'chat', orphanSessionId, 'artifacts');
  mkdirSync(orphanDir, { recursive: true });
  const orphanText = '{"orphan":"never-committed"}';
  const orphanDigest = digestOf(orphanText);
  writeFileSync(join(orphanDir, `${orphanDigest}.json`), orphanText, 'utf8');
  const fakeP1 = producerRef(orphanSessionId, randomUUID(), 'projection');

  let authReadDuringDispatch = 0;
  let inDispatch = false;
  let orphanStep = 0;
  let orphanBody = '';
  const serverOrphan = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['echo'] })],
    providers: [ROOMY_PROVIDER],
    registeredTools: [echo(() => ({ ok: true }))],
    protocol: { async *stream(request: ModelRequest) {
      orphanStep += 1;
      if (orphanStep === 1) {
        inDispatch = true;
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [
            { id: 'o1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: fakeP1, offset: 0, limit: 64 }) },
            { id: 'o2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: orphanDigest, offset: 0, limit: 64 }) },
          ],
        };
        return;
      }
      inDispatch = false;
      orphanBody = request.payload.messages.filter(m => m.role === 'tool').map(m => m.content).join('\n');
      yield { type: 'result', text: 'done', stop: 'stop' };
    } },
    authorize: access => {
      // During tool batch dispatch (before next model turn's history read), unaddressable orphan refs must trigger zero tool read authorizations.
      if (inDispatch && access.action === 'read' && access.tool !== undefined && access.tool.name !== 'read_artifact') authReadDuringDispatch += 1;
      return true;
    },
    resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(serverOrphan);
  const orphanSession = serverOrphan.createSession({ channel: 'chat', sessionId: orphanSessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await orphanSession.submit('r-orp', 'probe')).wait(), { status: 'completed', output: 'done' });
  assert.equal(authReadDuringDispatch, 0, 'uncommitted orphan files must trigger zero producer read authorizations');
  assert.equal(orphanBody.includes('never-committed'), false);
  const orphanCalls = [...latestCalls(orphanSession).values()].filter(c => c.name === 'read_artifact');
  assert.equal(orphanCalls.length, 2);
  assert.ok(orphanCalls.every(c => c.status === 'failed' && (c.error as Record<string, unknown>).code === 'artifact-not-found'));
  await serverOrphan.close();
  servers.pop();

  // (c) maxToolCalls quota is not bypassed by read_artifact paging.
  const longText = 'Q'.repeat(20_000);
  let quotaStep = 0;
  let quotaP1 = '';
  const serverQuota = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
      tools: ['echo'], limits: { maxToolCalls: 2 },
    })],
    providers: [ROOMY_PROVIDER],
    registeredTools: [echo(() => ({ big: longText }))],
    protocol: { async *stream(request: ModelRequest) {
      quotaStep += 1;
      if (quotaStep === 1) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'q1', name: 'echo', arguments: '{}' }] };
        return;
      }
      const last = request.payload.messages.at(-1)!;
      if (quotaStep === 2) {
        const m = PROMPT_PATTERN.exec(last.content);
        assert.ok(m?.groups);
        quotaP1 = m.groups.ref;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'q2', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: quotaP1, offset: Number(m.groups.offset), limit: 64 }) }] };
        return;
      }
      const page = JSON.parse(last.content) as { nextOffset: number };
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'q3', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: quotaP1, offset: page.nextOffset, limit: 64 }) }] };
    } },
    authorize: () => true,
    resolveCredential: () => 'secret',
  }) as AgentServer;
  servers.push(serverQuota);
  const quotaSession = serverQuota.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const quotaOutcome = await (await quotaSession.submit('r-quota', 'go')).wait();
  assert.deepEqual(quotaOutcome, { status: 'failed', code: 'tool-limit' });
});
