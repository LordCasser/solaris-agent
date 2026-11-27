#!/usr/bin/env node
/** Package-boundary check: consume the real tarball from outside the source tree.

    `npm pack` writes `solaris-agent-<version>.tgz` into a temporary directory
    (its `prepack` hook builds `dist/` first), the published file list is read
    back from the archive bytes, and a throwaway consumer installs that tarball
    with `npm install`. The ESM consumer and the `tsc --noEmit --strict`
    consumer file both import only the bare `solaris-agent` specifier, so a
    stale `dist/`, a missing runtime asset or an unpublished file fails here
    instead of at a downstream install. Every assertion exits non-zero with
    its own message; success prints exactly one result line. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';

const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');

/** Files npm may publish besides the compiled tree. */
const ALLOWED_FILES = new Set(['package/package.json', 'package/README.md', 'package/LICENSE']);
/** Every published entry has to sit under one of these prefixes. */
const ALLOWED_PREFIXES = ['package/dist/src/'];
/** Source, test and specification trees never cross the package boundary. */
const FORBIDDEN_PREFIXES = ['package/src/', 'package/test/', 'package/openspec/'];

/** The ESM consumer: public entry only, injected protocol, no network. */
const CONSUMER_ESM = `/** Installed-package consumer: imports nothing but the bare package specifier. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { ModelError, ServiceError, createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool } from 'solaris-agent';

const installed = new URL('./node_modules/solaris-agent/', import.meta.url).href;
assert.ok(import.meta.resolve('solaris-agent').startsWith(installed), 'solaris-agent must resolve from the consumer install');

const dataDir = process.argv[2];
assert.ok(typeof dataDir === 'string' && dataDir !== '', 'usage: node consumer.mjs <dataDir>');

const channel = defineGenerationChannel({
  name: 'gen',
  version: '1',
  model: 'prov/text',
  instructions: 'Answer briefly.',
  sampling: { maxOutputTokens: 256 },
  readOutput: text => ({ text }),
});

const providers = [{
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
}];

/** Injected double: counts dispatches and never opens a socket. */
class FakeProtocol {
  calls = 0;
  async *stream(_request) {
    this.calls += 1;
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

function assemble(protocol) {
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  });
}

const principal = { namespace: 'consumer', id: 'alice' };
const sessionId = randomUUID();

const first = new FakeProtocol();
const server = assemble(first);
const session = server.createSession({ channel: 'gen', sessionId, principal });
const submission = await session.submit('r1', 'hello');
assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'answer' } }, 'first submit must complete');
await server.close();
assert.equal(first.calls, 1, 'the first submit must call the model exactly once');

const replay = new FakeProtocol();
const reopened = assemble(replay);
const cold = reopened.openSession({ channel: 'gen', sessionId, principal });
const repeated = await cold.submit('r1', 'hello');
assert.deepEqual(await repeated.wait(), { status: 'completed', output: { text: 'answer' } }, 'reopened submit must return the original result');
await reopened.close();
assert.equal(replay.calls, 0, 'a reopened session must replay the saved result without calling the model');

// Real interactive channel from the public entry only: full-page parseable JSON to done,
// report suffix readable, single business execution, and zero delivery after revocation.
const escapeUnit = 'A"\\\\中\\n😀';
const fullReport = \`\\uFEFF\${escapeUnit.repeat(2000)}SUFFIX_TAIL\`;
const markerPattern = /^(?<prefix>[\\s\\S]*)\\n\\[truncated model text; source=(?<kind>evidence|projection)]\\nread_artifact\\(\\{"artifactRef":"(?<ref>p1\\.[0-9a-f]{64})","offset":(?<offset>\\d+),"limit":8192\\}\\)$/;
let executions = 0;
let formats = 0;
let denyPrepared = false;
let revokedCalls = 0;
let p1 = '';
let prefix = '';
let collected = '';
let pageCount = 0;
let phase = 'run';

const reportTool = defineTool({
  name: 'report',
  description: 'Return a small value expanded into a long escape-dense report.',
  parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
  sources: ['vault'],
  execute: () => { executions += 1; return { id: 'rep-1' }; },
  toModel: () => { formats += 1; return fullReport; },
});
const interactive = defineInteractiveChannel({
  name: 'chat',
  version: '1',
  model: 'prov/text',
  instructions: 'Answer with tools.',
  tools: ['report'],
});
const roomyProviders = [{
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 65536, maxOutputTokens: 512 }],
}];
const interactiveProtocol = {
  async *stream(request) {
    if (phase === 'revoked') {
      revokedCalls += 1;
      yield { type: 'result', text: 'must-not-send', stop: 'stop' };
      return;
    }
    const last = request.payload.messages.at(-1);
    if (last?.role === 'user') {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 't1', name: 'report', arguments: '{"id":"rep-1"}' }] };
      return;
    }
    assert.equal(last?.role, 'tool');
    if (p1 === '') {
      const m = markerPattern.exec(last.content);
      assert.ok(m?.groups, 'truncated receipt must carry two-line p1 marker');
      assert.equal(m.groups.kind, 'projection');
      prefix = m.groups.prefix;
      p1 = m.groups.ref;
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'p0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: Number(m.groups.offset), limit: 8192 }) }],
      };
      return;
    }
    assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192, 'full page JSON must stay <= 8192 UTF-8 bytes');
    const page = JSON.parse(last.content);
    assert.equal(page.artifactRef, p1);
    pageCount += 1;
    collected += page.text;
    if (!page.done) {
      assert.ok(page.text.length > 0, 'non-terminal page must advance');
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: \`p\${pageCount}\`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: p1, offset: page.nextOffset, limit: 8192 }) }],
      };
      return;
    }
    yield { type: 'result', text: 'all-read', stop: 'stop' };
  },
};
const chatServer = createAgentServer({
  dataDir,
  channels: [interactive],
  providers: roomyProviders,
  registeredTools: [reportTool],
  authorize: access => {
    if (denyPrepared && access.action === 'read' && access.tool?.name === 'report' && access.tool.arguments?.id === 'rep-1') return false;
    return true;
  },
  resolveCredential: () => 'secret',
  protocol: interactiveProtocol,
});
const chatSession = chatServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal });
assert.deepEqual(await (await chatSession.submit('i1', 'read report')).wait(), { status: 'completed', output: 'all-read' });
assert.ok(pageCount >= 2, 'escape-dense report must span multiple full pages');
assert.equal(prefix + collected, fullReport, 'prefix + paged text must reconstruct the full report suffix verbatim');
assert.equal(executions, 1, 'business tool must execute once');
assert.equal(formats, 1, 'formatter must execute once');
phase = 'revoked';
denyPrepared = true;
assert.throws(() => chatSession.messages(), error => error instanceof ServiceError && error.code === 'forbidden');
assert.deepEqual(await (await chatSession.submit('i2', 'after revoke')).wait(), { status: 'failed', code: 'forbidden' });
assert.equal(revokedCalls, 0, 'revoked history must trigger zero model calls');
await chatServer.close();

// The child publishes its formatted report. The parent starts at offset zero with only the explicit handoff.
const handoffChannel = defineInteractiveChannel({ name: 'handoff', version: '1', model: 'prov/text', instructions: 'PARENT',
  delegation: { maxGeneration: 2, maxChildren: 1, targets: { leaf: { model: 'prov/text', instructions: 'LEAF', tools: ['report'], end: { type: 'object' } } } },
  tools: ['report'],
});
const sent = Promise.withResolvers();
const handoffToolCall = (name, args) => ({ type: 'result', stop: 'tools', text: '', toolCalls: [{ id: name, name, arguments: JSON.stringify(args) }] });
let handoffCalls = 0, handoffPages = 0, handoffText = '', handoffRevoked = false;
const handoffProtocol = { async *stream(request) {
  handoffCalls++;
  const messages = request.payload.messages, last = messages.at(-1);
  if (messages[0].content.includes('LEAF')) {
    if (last.role === 'user') yield handoffToolCall('report', { id: 'rep-1' });
    else if (last.callId === 'report') yield handoffToolCall('conversation_message', { mode: 'send', conversationId: 'main', content: 'report', artifactRef: markerPattern.exec(last.content).groups.ref });
    else { assert.equal(JSON.parse(last.content).accepted, true); sent.resolve(); yield handoffToolCall('end', {}); }
    return;
  }
  if (last.callId === 'read_artifact') {
    const page = JSON.parse(last.content);
    assert.ok(Buffer.byteLength(last.content) <= 8192);
    handoffPages++; handoffText += page.text;
    if (page.done) yield { type: 'result', stop: 'stop', text: 'received' };
    else yield handoffToolCall('read_artifact', { artifactRef: page.artifactRef, offset: page.nextOffset, limit: 8192 });
  } else if (last.content.includes('Internal message from conversation')) {
    yield handoffToolCall('read_artifact', { artifactRef: /p1[.][a-f0-9]{64}/.exec(last.content)[0], offset: 0, limit: 8192 });
  } else if (last.callId === 'conversation_create') {
    await sent.promise; yield { type: 'result', stop: 'stop', text: 'stale' };
  } else yield handoffToolCall('conversation_create', { key: 'leaf', target: 'leaf', material: 'Produce report' });
} };
const openHandoff = () => createAgentServer({ dataDir, channels: [handoffChannel], providers: roomyProviders,
  registeredTools: [reportTool], protocol: handoffProtocol, resolveCredential: () => 'secret',
  authorize: a => !(handoffRevoked && a.action === 'read' && a.tool?.name === 'report' && a.tool.arguments?.id === 'rep-1'),
});
const handoffId = { channel: 'handoff', sessionId: randomUUID(), principal };
const handoffServer = openHandoff();
const beforeExec = executions, beforeFmt = formats;
assert.deepEqual(await (await handoffServer.createSession(handoffId).submit('e', 'start')).wait(), { status: 'completed', output: 'received' });
assert.equal(handoffText, fullReport); assert.ok(handoffPages >= 2);
await handoffServer.close();
const beforeCold = handoffCalls;
const coldHandoffServer = openHandoff();
const handoffCold = coldHandoffServer.openSession(handoffId);
assert.deepEqual(await (await handoffCold.submit('e', 'start')).wait(), { status: 'completed', output: 'received' });
handoffRevoked = true;
assert.throws(() => handoffCold.messages(), error => error.code === 'forbidden');
assert.equal((await (await handoffCold.submit('denied', 'after revoke')).wait()).status, 'failed');
assert.deepEqual([handoffCalls - beforeCold, executions - beforeExec, formats - beforeFmt], [0, 1, 1]);
await coldHandoffServer.close();

// Real recall main chain from the public entry only: W-05 adoption -> Chinese recall with synthesis ->
// precise read to end -> read_artifact(p1) to done -> revoke uncited candidate zero delivery.
async function checkRecallPackage(manual) {
const recallFullReport = \`初测耗时17秒：\${escapeUnit.repeat(1800)}RECALL_PKG_TAIL\`;
const recallCorrection = '更正耗时5秒，替代初测17秒';
const shortSummary = ['任务与约束', '事实与证据', '已完成动作', '未决问题', '当时的工作位置'].map(h => \`\${h}\\n无记录\`).join('\\n');
let recallReportExec = 0;
let recallAmendExec = 0;
let recallSynthCalls = 0;
let recallRevokeUncited = false;
let recallRevokedCalls = 0;
let recallR1Stage = 0;
let summaries = 0;
let overflowSent = false;
let checkingOldRef = false;
let recallInitialRef = '';
let recallPreciseOffset = 0;
let recallPrecisePages = 0;
let recallReassembled = '';
let recallP1 = '';
let recallPrefix = '';
let recallCollected = '';
let recallArtPages = 0;

const recallReportTool = defineTool({
  name: 'fetch_report',
  description: 'Fetch long report for recall.',
  parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
  sources: ['reports'],
  execute: () => { recallReportExec += 1; return recallFullReport; },
  toModel: value => value,
});
const recallAmendTool = defineTool({
  name: 'amend_note',
  description: 'Fetch correction for recall.',
  parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
  sources: ['corrections'],
  execute: () => { recallAmendExec += 1; return recallCorrection; },
  toModel: value => value,
});
const recallChannel = defineInteractiveChannel({
  name: 'recall-chat',
  version: '1',
  model: 'prov/text',
  instructions: 'Recall consumer.',
  tools: ['fetch_report', 'amend_note'],
  recall: { synthesis: true },
});
const recallProviders = [{
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: manual ? 128000 : 30000, maxOutputTokens: 200 }],
}];
const recallProtocol = {
  async *stream(request) {
    if (recallRevokeUncited) {
      recallRevokedCalls += 1;
      yield { type: 'result', text: 'must-not-send', stop: 'stop' };
      return;
    }
    if (request.payload.tools === undefined) {
      const userText = request.payload.messages.find(m => m.role === 'user')?.content ?? '';
      if (userText.startsWith('Historical source only')) {
        summaries += 1;
        if (overflowSent) assert.ok(userText.includes('FIRST_SUMMARY'), 'W-05 must extend the manual summary');
        yield { type: 'result', text: shortSummary + (overflowSent ? ' ROLLED_SUMMARY' : ' FIRST_SUMMARY'), stop: 'stop' };
        return;
      }
      recallSynthCalls += 1;
      const body = JSON.parse(userText.slice(userText.indexOf('\\n') + 1));
      assert.equal(body.candidates.length, 2, 'recall synthesis must see both candidates');
      yield {
        type: 'result',
        text: JSON.stringify({ status: 'answered', answer: '初测17秒', citations: [body.candidates[0].ref] }),
        stop: 'stop',
        usage: { input: 50, output: 12 },
        finalFields: ['input', 'output'],
      };
      return;
    }
    const last = request.payload.messages.at(-1);
    if (last.role === 'user' && last.content.startsWith('roll ')) {
      if (!overflowSent) { overflowSent = true; throw new ModelError('context-overflow'); }
      assert.ok(request.payload.messages.some(m => m.content.includes('ROLLED_SUMMARY')));
      checkingOldRef = true;
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'stale', name: 'recall', arguments: JSON.stringify({ ref: recallInitialRef }) }] };
      return;
    }
    if (checkingOldRef) {
      assert.equal(last.role, 'tool'); assert.ok(last.content.includes('recall-not-found'));
      checkingOldRef = false;
      yield { type: 'result', text: 'stale confirmed', stop: 'stop' }; return;
    }
    if (last.role === 'user' && ['before adoption', 'after adoption'].includes(last.content)) {
      const inherited = last.content === 'after adoption';
      assert.equal(request.payload.tools.some(t => t.name === 'recall'), inherited);
      assert.equal(request.payload.messages.some(m => m.content.includes('FIRST_SUMMARY')), inherited);
      yield { type: 'result', text: 'branch confirmed', stop: 'stop' }; return;
    }
    if (request.payload.tools.some(t => t.name === 'recall')) {
      if (last.role === 'user') assert.ok(request.payload.messages.some(m => m.content.includes('FIRST_SUMMARY')));
      if (recallInitialRef === '') {
        if (last?.role === 'user') {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rq1', name: 'recall', arguments: '{"query":"耗时"}' }] };
          return;
        }
        const found = JSON.parse(last.content);
        assert.equal(found.status, 'matches');
        assert.equal(found.synthesis, 'answered');
        assert.equal(found.evidence.length, 2);
        recallInitialRef = found.evidence[0].ref;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rp0', name: 'recall', arguments: JSON.stringify({ ref: recallInitialRef, offset: 0, limit: 1500 }) }] };
        return;
      }
      if (recallP1 === '') {
        assert.ok(Buffer.byteLength(last.content, 'utf8') <= 4096);
        const page = JSON.parse(last.content);
        recallReassembled += page.text;
        recallPreciseOffset = page.nextOffset;
        recallPrecisePages += 1;
        if (!page.done) {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: \`rp\${recallPrecisePages}\`, name: 'recall', arguments: JSON.stringify({ ref: recallInitialRef, offset: recallPreciseOffset, limit: 1500 }) }] };
          return;
        }
        const m = markerPattern.exec(recallReassembled);
        assert.ok(m?.groups, 'reassembled recall receipt must expose p1 marker');
        recallPrefix = m.groups.prefix;
        recallP1 = m.groups.ref;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'ra0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: recallP1, offset: Number(m.groups.offset), limit: 8192 }) }] };
        return;
      }
      assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192);
      const art = JSON.parse(last.content);
      assert.equal(art.artifactRef, recallP1);
      recallArtPages += 1;
      recallCollected += art.text;
      if (!art.done) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: \`ra\${recallArtPages}\`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: recallP1, offset: art.nextOffset, limit: 8192 }) }] };
        return;
      }
      yield { type: 'result', text: 'recall-chain-done', stop: 'stop' };
      return;
    }
    recallR1Stage += 1;
    if (recallR1Stage === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rb1', name: 'fetch_report', arguments: '{"id":"r1"}' }] };
      return;
    }
    if (recallR1Stage === 2) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'rb2', name: 'amend_note', arguments: '{"id":"a1"}' }] };
      return;
    }
    yield { type: 'result', text: 'a'.repeat(manual ? 105000 : 66000), stop: 'stop' };
  },
};
const openRecallServer = () => createAgentServer({
  dataDir,
  channels: [recallChannel],
  providers: recallProviders,
  registeredTools: [recallReportTool, recallAmendTool],
  authorize: access => {
    if (recallRevokeUncited && access.action === 'read' && (access.tool?.name === 'amend_note' || access.sources?.includes('corrections'))) return false;
    return true;
  },
  resolveCredential: () => 'secret',
  protocol: recallProtocol,
});
let recallServer = openRecallServer();
const identity = { channel: 'recall-chat', sessionId: randomUUID(), principal };
let recallSession = recallServer.createSession(identity);
assert.equal((await (await recallSession.submit('rc1', 'seed')).wait()).status, 'completed');
const beforePoint = recallSession.safePoints().items.at(-1).pointId;
if (manual) {
  await recallSession.whenIdle();
  const points = recallSession.safePoints();
  const request = { operationId: 'rc1', expectedHead: points.branch };
  const inputUsage = recallSession.usage({ requestId: 'rc1' }).totals;
  const receipt = await recallSession.compact(request);
  assert.equal(receipt.status, 'adopted', JSON.stringify(receipt));
  assert.equal(receipt.created, true);
  assert.deepEqual(recallSession.safePoints().items, points.items);
  assert.deepEqual(recallSession.safePoints().branch, points.branch);
  await recallServer.close();
  recallServer = openRecallServer();
  recallSession = recallServer.openSession(identity);
  assert.deepEqual(await recallSession.compact(request), { ...receipt, created: false });
  await assert.rejects(recallSession.compact({ ...request, expectedHead: { ...points.branch, head: 'other' } }),
    error => error.status === 409 && error.code === 'compaction-id-conflict');
  assert.deepEqual(recallSession.usage({ requestId: 'rc1' }).totals, inputUsage);
  assert.equal(recallSession.usage().byOrigin.find(g => g.origin === 'manual-compaction')?.usage.attempts, 1);
}
assert.deepEqual(await (await recallSession.submit('rc2', manual ? 'find report' : 'u'.repeat(27000))).wait(), { status: 'completed', output: 'recall-chain-done' });
assert.equal(recallReportExec, 1, 'long business tool must execute once');
assert.equal(recallAmendExec, 1, 'correction business tool must execute once');
assert.equal(recallSynthCalls, 1, 'synthesis must execute once');
assert.ok(recallArtPages >= 2, 'read_artifact must span multiple pages');
assert.equal(recallPrefix + recallCollected, recallFullReport, 'recall + read_artifact must restore full report verbatim');
assert.equal(recallSession.usage({ requestId: 'rc2' }).byPurpose.find(g => g.purpose === 'recall')?.usage.attempts, 1);
await recallSession.whenIdle();
const after = recallSession.safePoints();
const afterPoint = after.items.at(-1).pointId;
if (manual) {
  const again = await recallSession.compact({ operationId: 'again', expectedHead: after.branch });
  assert.equal(again.status, 'noop', JSON.stringify(again));
  assert.equal(summaries, 1);
}
recallRevokeUncited = true;
assert.throws(() => recallSession.messages(), error => error instanceof ServiceError && error.code === 'forbidden');
assert.deepEqual(await (await recallSession.submit('rc3', 'after-revoke')).wait(), { status: 'failed', code: 'forbidden' });
assert.equal(recallRevokedCalls, 0, 'revoking uncited recall candidate must trigger zero model calls');
if (manual) {
  recallRevokeUncited = false;
  await recallSession.whenIdle();
  const result = await (await recallSession.submit('roll', 'roll ' + 'x'.repeat(105000))).wait();
  assert.deepEqual(result, { status: 'completed', output: 'stale confirmed' });
  assert.equal(summaries, 2);
  for (const [id, point, input] of [['inherited', afterPoint, 'after adoption'], ['earlier', beforePoint, 'before adoption']]) {
    await recallSession.whenIdle();
    recallSession.rewind({ operationId: id, expectedHead: recallSession.safePoints().branch, pointId: point });
    assert.deepEqual(await (await recallSession.submit(id, input)).wait(), { status: 'completed', output: 'branch confirmed' });
  }
  assert.equal(recallReportExec, 1);
}
await recallServer.close();
return { recallSynthCalls, recallArtPages, recallReportExec, recallRevokedCalls };
}
await checkRecallPackage(false);
const { recallSynthCalls, recallArtPages, recallReportExec, recallRevokedCalls } = await checkRecallPackage(true);

// Real deferred tool discovery main chain from public entry only:
// deferredTools hides schema -> search_tools hits + same-batch guess refused (tool-not-allowed) ->
// next answer freezes real schema -> original-name call executes once -> cold reopen idempotent replay zero calls.
const deferredSchema = { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] };
let deferredExecs = 0;
let deferredStage = 0;
const deferredClock = defineTool({
  name: 'clock',
  description: 'Read the clock.',
  parameters: { type: 'object', properties: {} },
  execute: () => '12:00',
});
const deferredOrders = defineTool({
  name: 'orders_lookup',
  description: 'Look up order status by id.',
  parameters: deferredSchema,
  sources: ['orders-catalog'],
  execute: () => { deferredExecs += 1; return { status: 'shipped' }; },
});
const deferredChannel = defineInteractiveChannel({
  name: 'deferred-chat',
  version: '1',
  model: 'prov/text',
  instructions: 'Deferred consumer.',
  tools: ['clock', 'orders_lookup'],
  deferredTools: ['orders_lookup'],
});
const deferredProtocol = {
  async *stream(request) {
    deferredStage += 1;
    const toolNames = (request.payload.tools ?? []).map(t => t.name);
    if (deferredStage === 1) {
      assert.ok(toolNames.includes('clock'), 'first answer must include direct tool');
      assert.ok(toolNames.includes('search_tools'), 'first answer must include search_tools');
      assert.ok(!toolNames.includes('orders_lookup'), 'first answer must hide deferred tool schema');
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'ds1', name: 'search_tools', arguments: '{"query":"orders"}' },
          { id: 'dg1', name: 'orders_lookup', arguments: '{"id":"guess"}' },
        ],
      };
      return;
    }
    if (deferredStage === 2) {
      const spec = (request.payload.tools ?? []).find(t => t.name === 'orders_lookup');
      assert.ok(spec !== undefined, 'second answer must freeze admitted deferred schema');
      assert.deepEqual(spec.parameters, deferredSchema, 'admitted schema must match registered definition');
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'du1', name: 'orders_lookup', arguments: '{"id":"ord-1"}' }],
      };
      return;
    }
    yield { type: 'result', text: 'deferred-pkg-done', stop: 'stop' };
  },
};
const deferredSessionId = randomUUID();
const deferredServer = createAgentServer({
  dataDir,
  channels: [deferredChannel],
  providers,
  registeredTools: [deferredClock, deferredOrders],
  authorize: () => true,
  resolveCredential: () => 'secret',
  protocol: deferredProtocol,
});
const deferredSession = deferredServer.createSession({ channel: 'deferred-chat', sessionId: deferredSessionId, principal });
assert.deepEqual(
  await (await deferredSession.submit('d1', 'find order')).wait(),
  { status: 'completed', output: 'deferred-pkg-done' },
  'deferred discovery chain must complete',
);
assert.equal(deferredExecs, 1, 'admitted deferred target must execute exactly once');
const deferredFacts = deferredSession.toolFacts({ requestId: 'd1', conversationId: 'main' }).items;
const deferredGuess = deferredFacts.find(item => item.name === 'orders_lookup' && item.status === 'not-executed');
assert.equal(deferredGuess?.code, 'tool-not-allowed', 'guessed deferred call must refuse with tool-not-allowed');
await deferredServer.close();

let deferredReplayCalls = 0;
const deferredReplayServer = createAgentServer({
  dataDir,
  channels: [deferredChannel],
  providers,
  registeredTools: [deferredClock, deferredOrders],
  authorize: () => true,
  resolveCredential: () => 'secret',
  protocol: {
    async *stream() {
      deferredReplayCalls += 1;
      yield { type: 'result', text: 'must-not-run', stop: 'stop' };
    },
  },
});
const deferredCold = deferredReplayServer.openSession({ channel: 'deferred-chat', sessionId: deferredSessionId, principal });
assert.deepEqual(
  await (await deferredCold.submit('d1', 'find order')).wait(),
  { status: 'completed', output: 'deferred-pkg-done' },
  'cold reopen must replay deferred turn idempotently',
);
assert.equal(deferredReplayCalls, 0, 'cold reopen replay must trigger zero model calls');
assert.equal(deferredExecs, 1, 'cold reopen replay must trigger zero additional tool executions');
await deferredReplayServer.close();

// Real P2 tool-scheduling main chain from the public entry only (projection version 5,
// control tier). A clean first round carries the static control prefix and no dynamic
// <tasks> notice. queue_id and force_serial stay on the business schema, and
// background_task stays published. A later round injects <tasks view="snapshot"> or
// tool_scheduling_results only once the model must perceive a running sibling or a late
// result. Two calls of the same ordinary tool overlap under maxConcurrentTools 2,
// scheduling fields are stripped from the host arguments, and the final answer lands
// without assuming a fixed number of rounds.
async function checkSchedulingPackage() {
  const schedulingChannel = defineInteractiveChannel({
    name: 'schedule-chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Scheduling consumer.',
    tools: ['probe'],
    toolScheduling: {},
    limits: { maxConcurrentTools: 2, maxModelCalls: 6 },
  });
  const schedulingArgs = [];
  let probeStarted = 0;
  let probeFinished = 0;
  let inFlight = 0;
  let peakInFlight = 0;
  const secondProbe = Promise.withResolvers();
  const slowProbe = Promise.withResolvers();
  // Deadlock valve only: a serialized scheduler would never start the second probe, so
  // the first one releases here instead of hanging. The overlap evidence is the observed
  // peak in-flight count, never the timer. The second call stays running until a later
  // round has seen it, which is what gives version 5 a sibling to put in the snapshot.
  const serializedValve = new Promise(resolve => { setTimeout(resolve, 2000).unref(); });
  const schedulingProbe = defineTool({
    name: 'probe',
    description: 'Probe whose two calls must overlap.',
    parameters: { type: 'object', properties: { n: { type: 'integer' } }, required: ['n'] },
    execute: value => {
      schedulingArgs.push(value);
      probeStarted += 1;
      inFlight += 1;
      peakInFlight = Math.max(peakInFlight, inFlight);
      if (inFlight === 2) secondProbe.resolve();
      const gate = value.n === 2 ? slowProbe.promise : secondProbe.promise;
      return Promise.race([gate, serializedValve]).then(() => {
        inFlight -= 1;
        probeFinished += 1;
        return \`probe-\${value.n}-ok\`;
      });
    },
  });
  const probeReceipts = ['probe-1-ok', 'probe-2-ok'];
  let schedulingRounds = 0;
  let sawDynamicNotice = false;
  const schedulingProtocol = {
    async *stream(request) {
      schedulingRounds += 1;
      const messages = request.payload.messages;
      const tools = request.payload.tools ?? [];
      const probe = tools.find(tool => tool.name === 'probe');
      assert.ok(probe !== undefined, 'scheduled answer must publish the business tool');
      assert.equal(probe.parameters.properties.queue_id.type, 'integer', 'projected schema must advertise queue_id');
      assert.ok(probe.parameters.properties.queue_id.description.includes('1..2'), 'projected queue_id must bound the two declared queues');
      assert.equal(probe.parameters.properties.force_serial.type, 'boolean', 'projected schema must advertise force_serial');
      assert.ok(tools.some(tool => tool.name === 'background_task'), 'scheduled answer must publish the control tool');
      const snapshotNotice = messages.some(message => message.role === 'system' && typeof message.content === 'string' && message.content.startsWith('<tasks view="snapshot"'));
      const lateResults = messages.some(message => {
        if (message.role !== 'user' || typeof message.content !== 'string') return false;
        try {
          return JSON.parse(message.content)?.type === 'tool_scheduling_results';
        } catch {
          return false;
        }
      });
      if (snapshotNotice || lateResults) sawDynamicNotice = true;
      if (schedulingRounds === 1) {
        const firstSystem = messages.find(message => message.role === 'system');
        assert.ok(firstSystem !== undefined, 'clean first round must carry a system prefix');
        assert.equal(messages.some(message => message.role === 'system' && typeof message.content === 'string' && message.content.startsWith('<tasks ')), false, 'clean first round must not inject a dynamic task notice');
        assert.ok(firstSystem.content.includes('queue_id') && firstSystem.content.includes('force_serial'), 'first system message must end with the control-tier static prefix');
        assert.equal(firstSystem.content.includes('Example background_task arguments'), false, 'control prefix must not walk through background_task arguments');
        assert.ok(firstSystem.content.endsWith('never poll status or list.'), 'control-tier static prefix must close the first system message');
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [
            { id: 'sp1', name: 'probe', arguments: '{"n":1,"queue_id":1}' },
            { id: 'sp2', name: 'probe', arguments: '{"n":2,"queue_id":2}' },
          ],
        };
        return;
      }
      const delivered = probeReceipts.filter(body => messages.some(message =>
        message.role !== 'assistant' && typeof message.content === 'string' && message.content.includes(body)));
      if (snapshotNotice) slowProbe.resolve();
      if (delivered.length === 2) {
        yield { type: 'result', text: 'p2-schedule-done', stop: 'stop' };
        return;
      }
      // Not every receipt has reached the model yet: end this round without claiming
      // completion, then answer for real once the remaining result is delivered.
      yield { type: 'result', text: 'waiting-for-receipts', stop: 'stop' };
    },
  };
  const schedulingServer = createAgentServer({
    dataDir,
    channels: [schedulingChannel],
    providers,
    registeredTools: [schedulingProbe],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: schedulingProtocol,
  });
  const schedulingSession = schedulingServer.createSession({ channel: 'schedule-chat', sessionId: randomUUID(), principal });
  assert.deepEqual(
    await (await schedulingSession.submit('sc1', 'probe twice')).wait(),
    { status: 'completed', output: 'p2-schedule-done' },
    'scheduling chain must complete',
  );
  assert.equal(sawDynamicNotice, true, 'a later round must show a running-sibling snapshot or deliver tool_scheduling_results');
  assert.equal(probeStarted, 2, 'both probe calls must start');
  assert.equal(probeFinished, 2, 'both probe calls must complete');
  assert.equal(peakInFlight, 2, 'two same-tool calls must overlap under maxConcurrentTools 2');
  assert.ok(schedulingArgs.every(value => !Object.hasOwn(value, 'queue_id') && !Object.hasOwn(value, 'force_serial')), 'business arguments must stay free of scheduling fields');
  assert.deepEqual([...schedulingArgs].sort((left, right) => left.n - right.n), [{ n: 1 }, { n: 2 }], 'both probes must receive their exact stripped business arguments');
  await schedulingServer.close();
  return { scheduleOverlap: peakInFlight, scheduleExecutions: probeFinished };
}
const { scheduleOverlap, scheduleExecutions } = await checkSchedulingPackage();

// Real discover-and-load-skills main chain from public entry only:
// host-declared discoverableSkills (incl. plain no-frontmatter SKILL.md) -> large catalog search_skills +
// same-batch guess rejected (tool-not-allowed) -> next-answer load_skill delivers exact snapshot body once ->
// revoke skill:<id> blocks messages/toolFacts/readToolValue (forbidden) and next turn (zero model calls) ->
// delete disk dir + cold reopen idempotent replay zero calls & zero rescan.
const skillRoot = join(dataDir, '..', 'pkg-skills');
const skillPlainBody = 'PKG_PLAIN_NO_FRONTMATTER_9e1a\\nNo YAML header.';
const skillWrite = (id, body) => {
  const dir = join(skillRoot, ...id.split('/'));
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, 'SKILL.md'), body, 'utf8');
};
skillWrite('plain/guide', skillPlainBody);
for (const name of ['s1', 's2', 's3', 's4', 's5']) skillWrite(name, \`BODY_\${name}\`);
const skillChannel = defineInteractiveChannel({
  name: 'skill-chat',
  version: '1',
  model: 'prov/text',
  instructions: 'Skill discovery consumer.',
  sampling: { maxOutputTokens: 32 },
  configuration: {
    discoverableSkills: {
      directory: skillRoot,
      entries: [
        { id: 'plain/guide', description: '宿主写的说明', whenToUse: '宿主写的时机' },
        { id: 's1', description: '宿主写的说明', whenToUse: '宿主写的时机' },
        { id: 's2', description: '宿主写的说明', whenToUse: '宿主写的时机' },
        { id: 's3', description: '宿主写的说明', whenToUse: '宿主写的时机' },
        { id: 's4', description: '宿主写的说明', whenToUse: '宿主写的时机' },
        { id: 's5', description: '宿主写的说明', whenToUse: '宿主写的时机' },
      ],
      catalogBudgetTokens: 250,
    },
  },
});
let skillStage = 0;
let skillRevoked = false;
let skillRevokedCalls = 0;
const skillProtocol = {
  async *stream(request) {
    if (skillRevoked) {
      skillRevokedCalls += 1;
      yield { type: 'result', text: 'must-not-dispatch', stop: 'stop' };
      return;
    }
    skillStage += 1;
    const names = (request.payload.tools ?? []).map(t => t.name);
    const bodyText = JSON.stringify(request.payload.messages ?? []);
    if (skillStage === 1) {
      assert.ok(names.includes('search_skills'), 'first skill answer must expose search_skills');
      assert.ok(!names.includes('load_skill'), 'large catalog first answer must not expose load_skill');
      assert.ok(!bodyText.includes('PKG_PLAIN_NO_FRONTMATTER_9e1a'), 'catalog must not inject skill body');
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [
          { id: 'sks1', name: 'search_skills', arguments: '{"query":"plain"}' },
          { id: 'skg1', name: 'load_skill', arguments: '{"id":"plain/guide"}' },
        ],
      };
      return;
    }
    if (skillStage === 2) {
      assert.ok(names.includes('search_skills') && names.includes('load_skill'), 'second skill answer must expose load_skill');
      yield {
        type: 'result', text: '', stop: 'tools',
        toolCalls: [{ id: 'skl1', name: 'load_skill', arguments: '{"id":"plain/guide"}' }],
      };
      return;
    }
    assert.equal(bodyText.split('PKG_PLAIN_NO_FRONTMATTER_9e1a').length - 1, 1, 'loaded body must appear once in receipt');
    yield { type: 'result', text: 'skill-pkg-done', stop: 'stop' };
  },
};
const skillSessionId = randomUUID();
const skillServer = createAgentServer({
  dataDir,
  channels: [skillChannel],
  providers,
  authorize: access => !(skillRevoked && access.action === 'read' && access.sources?.includes('skill:plain/guide')),
  resolveCredential: () => 'secret',
  protocol: skillProtocol,
});
const skillSession = skillServer.createSession({ channel: 'skill-chat', sessionId: skillSessionId, principal });
assert.deepEqual(
  await (await skillSession.submit('sk1', 'find plain guide')).wait(),
  { status: 'completed', output: 'skill-pkg-done' },
  'discover-and-load-skills chain must complete',
);
const skillFacts = skillSession.toolFacts({ requestId: 'sk1', conversationId: 'main' }).items;
const skillGuess = skillFacts.find(i => i.name === 'load_skill' && i.status === 'not-executed');
const skillLoad = skillFacts.find(i => i.name === 'load_skill' && i.status === 'completed');
assert.equal(skillGuess?.code, 'tool-not-allowed', 'same-batch skill guess must refuse with tool-not-allowed');
assert.ok(skillLoad !== undefined, 'exact load_skill must complete');
assert.deepEqual(
  JSON.parse(skillSession.readToolValue({ requestId: 'sk1', conversationId: 'main', callRef: skillLoad.callRef, field: 'evidence' }).text),
  { id: 'plain/guide', body: skillPlainBody },
);
skillRevoked = true;
assert.throws(() => skillSession.messages(), error => error instanceof ServiceError && error.code === 'forbidden');
assert.throws(() => skillSession.toolFacts({ requestId: 'sk1', conversationId: 'main' }), error => error instanceof ServiceError && error.code === 'forbidden');
assert.throws(() => skillSession.readToolValue({ requestId: 'sk1', conversationId: 'main', callRef: skillLoad.callRef, field: 'evidence' }), error => error instanceof ServiceError && error.code === 'forbidden');
assert.equal((await (await skillSession.submit('sk2', 'after-revoke')).wait()).status, 'failed');
assert.equal(skillRevokedCalls, 0, 'revoked skill must trigger zero model calls');
await skillServer.close();

rmSync(skillRoot, { recursive: true, force: true });
let skillReplayCalls = 0;
const skillReplayServer = createAgentServer({
  dataDir,
  channels: [skillChannel],
  providers,
  authorize: () => true,
  resolveCredential: () => 'secret',
  protocol: {
    async *stream() {
      skillReplayCalls += 1;
      yield { type: 'result', text: 'must-not-run', stop: 'stop' };
    },
  },
});
const skillCold = skillReplayServer.openSession({ channel: 'skill-chat', sessionId: skillSessionId, principal });
assert.deepEqual(
  await (await skillCold.submit('sk1', 'find plain guide')).wait(),
  { status: 'completed', output: 'skill-pkg-done' },
  'cold reopen must replay skill turn after deleting disk directory',
);
assert.equal(skillReplayCalls, 0, 'cold reopen skill replay must trigger zero model calls');
await skillReplayServer.close();

console.log(JSON.stringify({
  firstCalls: first.calls,
  replayCalls: replay.calls,
  artifactPages: pageCount,
  artifactExecutions: beforeExec,
  handoffPages,
  artifactRevokedCalls: revokedCalls,
  recallSynthesisAttempts: recallSynthCalls,
  recallArtifactPages: recallArtPages,
  recallExecutions: recallReportExec,
  recallRevokedCalls,
  deferredExecutions: deferredExecs,
  deferredReplayCalls,
  scheduleOverlap,
  scheduleExecutions,
  skillRevokedCalls,
  skillReplayCalls,
}));
`;

/** The type-only consumer: one bare import, every required name exercised. */
const CONSUMER_TS = `/** Strict consumer of the published declarations: only 'solaris-agent' is imported. */
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel } from 'solaris-agent';
import type { AgentServerHandle, SessionHandle, SubmissionHandle } from 'solaris-agent';

/** Assembly options exactly as the package root types them for createAgentServer. */
type ServerOptions = Parameters<typeof createAgentServer>[0];

/** Injected double, structurally checked against the package's protocol type. */
class FakeProtocol {
  calls = 0;
  async *stream(_request: unknown, _signal: AbortSignal): AsyncGenerator<{ type: 'result'; text: string; stop: 'stop' }> {
    this.calls += 1;
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

const channel = defineGenerationChannel({
  name: 'gen',
  version: '1',
  model: 'prov/text',
  instructions: 'Answer briefly.',
  sampling: { maxOutputTokens: 256 },
  readOutput: (text: string) => ({ text }),
});

export const recallInteractive = defineInteractiveChannel({
  name: 'chat',
  version: '1',
  model: 'prov/text',
  instructions: 'Recall typed.',
  tools: ['clock', 'orders_lookup'],
  deferredTools: ['orders_lookup'],
  recall: { synthesis: true },
});

const options: ServerOptions = {
  dataDir: '/tmp/solaris-agent-consumer',
  channels: [channel],
  providers: [{
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
  }],
  authorize: () => true,
  resolveCredential: () => 'secret',
  protocol: new FakeProtocol(),
};

export const server: AgentServerHandle = createAgentServer(options);
export const session: SessionHandle = server.createSession({
  channel: 'gen',
  sessionId: '5f0f8f1c-2b7a-4d59-9a4e-3c1d2e7b8a90',
  principal: { namespace: 'consumer', id: 'alice' },
});

export async function run(): Promise<string> {
  const submission: SubmissionHandle = await session.submit('r1', 'hello');
  const result = await submission.wait();
  return result.status === 'completed' ? JSON.stringify(result.output) : result.status;
}
`;

/** Report one command failure with the tail of both pipes. */
function run(command, args, options) {
  const result = spawnSync(command, args, {
    cwd: options.cwd,
    encoding: 'utf8',
    env: process.env,
    maxBuffer: 64 * 1024 * 1024,
    timeout: options.timeout ?? 600_000,
  });
  assert.equal(result.error, undefined, `${command} ${args.join(' ')} failed to start: ${result.error?.message}`);
  if (result.status !== 0) {
    const tail = value => (value ?? '').trim().split('\n').slice(-40).join('\n');
    throw new Error(`${command} ${args.join(' ')} exited ${String(result.status)}\n--- stdout ---\n${tail(result.stdout)}\n--- stderr ---\n${tail(result.stderr)}`);
  }
  return result.stdout ?? '';
}

/** Read one NUL-terminated header field. */
function field(header, start, length) {
  const slice = header.subarray(start, start + length);
  const end = slice.indexOf(0);
  return slice.subarray(0, end < 0 ? slice.length : end).toString('utf8');
}

/** The `path=` record of a pax extended header, if it carries one. */
function paxPath(body) {
  for (const record of body.toString('utf8').split('\n')) {
    const space = record.indexOf(' ');
    if (space < 0) continue;
    const pair = record.slice(space + 1);
    const equals = pair.indexOf('=');
    if (equals > 0 && pair.slice(0, equals) === 'path') return pair.slice(equals + 1);
  }
  return undefined;
}

/** Enumerate regular files in a `.tgz` by reading its 512-byte headers. */
function tarEntries(tarball) {
  const archive = gunzipSync(readFileSync(tarball));
  const entries = [];
  let pending;
  for (let offset = 0; offset + 512 <= archive.length;) {
    const at = offset;
    const header = archive.subarray(offset, offset + 512);
    if (field(header, 0, 100) === '') break;
    const size = Number.parseInt(field(header, 124, 12).trim() || '0', 8);
    assert.ok(Number.isSafeInteger(size) && size >= 0, `unreadable tar header at byte ${String(at)}`);
    const type = String.fromCharCode(header[156]);
    const body = archive.subarray(offset + 512, offset + 512 + size);
    offset += 512 + Math.ceil(size / 512) * 512;
    if (type === 'x' || type === 'X') {
      pending = paxPath(body);
      continue;
    }
    if (type === 'L') {
      pending = body.toString('utf8').replace(/\0+$/u, '');
      continue;
    }
    if (type !== '0' && type !== '\0' && type !== '7') continue;
    const prefix = field(header, 345, 155);
    const name = field(header, 0, 100);
    entries.push({ path: pending ?? (prefix === '' ? name : `${prefix}/${name}`), size });
    pending = undefined;
  }
  return entries;
}

/** Every string leaf of the `exports` field, as a path inside the archive. */
function exportTargets(exportsField) {
  const targets = [];
  const walk = value => {
    if (typeof value === 'string') targets.push(value);
    else if (value !== null && typeof value === 'object') Object.values(value).forEach(walk);
  };
  walk(exportsField);
  return targets.map(target => `package/${target.replace(/^\.\//u, '')}`);
}

/** Resolve the repository toolchain without crossing the package boundary.

    The type check runs on the monorepo's installed `typescript` and
    `@types/node` — the versions `package.json` declares as devDependencies —
    so the check needs no registry access and never borrows the package's own
    source types. */
function toolchain(devDependencies) {
  const tsc = join(packageDir, 'node_modules', 'typescript', 'bin', 'tsc');
  assert.ok(existsSync(tsc), `typescript is not installed at ${tsc}; run npm ci in typescript/ first`);
  const version = JSON.parse(readFileSync(join(packageDir, 'node_modules', 'typescript', 'package.json'), 'utf8')).version;
  const declaredTypeScript = devDependencies.typescript;
  const major = /(\d+)/u.exec(declaredTypeScript ?? '')?.[1];
  assert.ok(major === undefined || version.split('.')[0] === major, `typescript ${version} does not satisfy the declared ${String(declaredTypeScript)}; run npm ci in typescript/ first`);

  const typesDir = join(packageDir, 'node_modules', '@types');
  const nodeTypes = join(typesDir, 'node', 'package.json');
  assert.ok(existsSync(nodeTypes), `@types/node is not installed at ${join(typesDir, 'node')}; run npm ci in typescript/ first`);
  const nodeVersion = JSON.parse(readFileSync(nodeTypes, 'utf8')).version;
  const declaredNode = devDependencies['@types/node'];
  if (declaredNode !== undefined && /^\d+\.\d+\.\d+$/u.test(declaredNode)) {
    assert.equal(nodeVersion, declaredNode, `@types/node ${nodeVersion} does not match the declared ${declaredNode}; run npm ci in typescript/ first`);
  }
  return { tsc, typesDir, version };
}

/** One line with the evidence this check exists to produce. */
function report(filename, manifest, entryCount, tarballSize, evidence) {
  const kib = (tarballSize / 1024).toFixed(1);
  return `${filename} (${manifest.name}@${manifest.version}, ${String(entryCount)} entries, ${kib} KiB, LICENSE included): `
    + `ESM consumer completed in ${String(evidence.firstCalls)} model call, replay ${String(evidence.replayCalls)}, `
    + `handoff ${evidence.handoffPages} pages, cold replay and revoked dispatch 0, `
    + `scheduled same-tool overlap ${evidence.scheduleOverlap}, manual compact adopted, recall/read_artifact ${evidence.recallArtifactPages} pages, noop and rolling rewind passed, `
    + `tsc ${evidence.tsc} --noEmit --strict ok against ${evidence.resolved}`;
}

async function main() {
  const manifest = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8'));
  const work = mkdtempSync(join(tmpdir(), 'solaris-agent-package-'));
  try {
    const packDir = join(work, 'pack');
    const consumerDir = join(work, 'consumer');
    const dataDir = join(work, 'data');
    mkdirSync(packDir);
    mkdirSync(consumerDir);
    mkdirSync(dataDir);

    // Pack the real artifact. `prepack` builds dist/, so the tarball carries
    // whatever the current sources produce rather than a leftover tree.
    const packed = packJson(run('npm', ['pack', '--json', '--pack-destination', packDir], { cwd: packageDir, timeout: 600_000 }));
    assert.equal(packed.filename, `solaris-agent-${manifest.version}.tgz`, `npm pack must produce solaris-agent-${manifest.version}.tgz, got ${String(packed.filename)}`);
    assert.equal(packed.name, manifest.name, 'the packed name must match package.json');
    assert.equal(packed.version, manifest.version, 'the packed version must match package.json');
    const tarball = join(packDir, packed.filename);
    assert.ok(existsSync(tarball), `npm pack reported ${packed.filename} but it is not in ${packDir}`);

    // Read the archive itself instead of trusting the packer's own summary.
    const entries = tarEntries(tarball);
    const paths = entries.map(entry => entry.path);
    for (const forbidden of FORBIDDEN_PREFIXES) {
      const leaked = paths.filter(path => path.startsWith(forbidden));
      assert.ok(leaked.length === 0, `tarball must not contain ${forbidden}: ${leaked.slice(0, 5).join(', ')}`);
    }
    const unexpected = paths.filter(path => !ALLOWED_FILES.has(path) && !ALLOWED_PREFIXES.some(prefix => path.startsWith(prefix)));
    assert.ok(unexpected.length === 0, `tarball contains entries outside dist/src, package.json, README.md and LICENSE: ${unexpected.slice(0, 5).join(', ')}`);
    for (const required of ALLOWED_FILES) {
      assert.ok(paths.includes(required), `tarball must contain ${required}`);
    }
    for (const target of exportTargets(manifest.exports)) {
      assert.ok(paths.includes(target), `package.json exports points at ${target}, which the tarball does not contain`);
    }
    assert.ok(paths.some(path => path.startsWith('package/dist/src/core/prompts/')), 'tarball must carry the runtime prompt assets under dist/src/core/prompts');
    for (const asset of [
      'package/dist/src/core/prompts/scheduling/base.md',
      'package/dist/src/core/prompts/scheduling/control.md',
    ]) {
      assert.ok(paths.includes(asset), `tarball must carry the scheduling prompt asset ${asset}`);
    }

    // Install that tarball in a throwaway consumer outside the source tree.
    writeFileSync(join(consumerDir, 'package.json'), `${JSON.stringify({ name: 'solaris-agent-consumer', version: '0.0.0', private: true, type: 'module' }, null, 2)}\n`);
    run('npm', ['install', tarball, '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: consumerDir });
    const installedDir = join(consumerDir, 'node_modules', 'solaris-agent');
    assert.ok(existsSync(join(installedDir, 'package.json')), 'npm install must place solaris-agent in the consumer node_modules');
    const installed = JSON.parse(readFileSync(join(installedDir, 'package.json'), 'utf8'));
    assert.equal(installed.version, manifest.version, 'the installed package version must match package.json');
    assert.ok(existsSync(join(installedDir, 'LICENSE')), 'the installed package must carry LICENSE');
    assert.ok(!existsSync(join(installedDir, 'src')), 'the installed package must not carry src/');

    // Drive the public entry from the installed location.
    writeFileSync(join(consumerDir, 'consumer.mjs'), CONSUMER_ESM);
    const output = run(process.execPath, ['consumer.mjs', dataDir], { cwd: consumerDir });
    const evidence = JSON.parse(output.trim().split('\n').at(-1));
    assert.equal(evidence.firstCalls, 1, 'consumer evidence must report one generation model call');
    assert.equal(evidence.replayCalls, 0, 'consumer evidence must report zero replay model calls');
    assert.ok(evidence.artifactPages >= 2, 'consumer evidence must report multi-page p1 reconstruction');
    assert.equal(evidence.artifactExecutions, 1, 'consumer evidence must report one business tool execution');
    assert.equal(evidence.artifactRevokedCalls, 0, 'consumer evidence must report zero model calls after revocation');
    assert.equal(evidence.recallSynthesisAttempts, 1, 'consumer evidence must report one recall synthesis attempt');
    assert.ok(evidence.recallArtifactPages >= 2, 'consumer evidence must report multi-page recall -> p1 reconstruction');
    assert.equal(evidence.recallExecutions, 1, 'consumer evidence must report one recall business tool execution');
    assert.equal(evidence.recallRevokedCalls, 0, 'consumer evidence must report zero model calls after uncited recall revocation');
    assert.equal(evidence.deferredExecutions, 1, 'consumer evidence must report one deferred target tool execution');
    assert.equal(evidence.deferredReplayCalls, 0, 'consumer evidence must report zero replay model calls for deferred turn');
    assert.equal(evidence.skillRevokedCalls, 0, 'consumer evidence must report zero model calls after skill revocation');
    assert.equal(evidence.skillReplayCalls, 0, 'consumer evidence must report zero replay model calls for skill turn');
    assert.equal(evidence.scheduleOverlap, 2, 'consumer evidence must report two overlapping same-tool executions');
    assert.equal(evidence.scheduleExecutions, 2, 'consumer evidence must report two completed scheduled executions');

    // Re-run the public interrupt scenarios against the installed tarball.
    const milestone = readFileSync(join(packageDir, 'dist/test/interrupt-milestone.test.js'), 'utf8');
    const installedMilestone = milestone.replace("from '../src/index.js'", "from 'solaris-agent'");
    assert.notEqual(installedMilestone, milestone);
    writeFileSync(join(consumerDir, 'interrupt-milestone.test.mjs'), installedMilestone);
    run(process.execPath, ['--test', 'interrupt-milestone.test.mjs'], { cwd: consumerDir });
    console.log('tarball interrupt passed: live child and unclaimed cold recovery');

    // Compile a consumer file against the installed declarations only.
    const { tsc, typesDir, version } = toolchain(manifest.devDependencies ?? {});
    writeFileSync(join(consumerDir, 'consumer-types.ts'), CONSUMER_TS);
    writeFileSync(join(consumerDir, 'tsconfig.json'), `${JSON.stringify({
      compilerOptions: {
        target: 'ES2022',
        lib: ['ES2022'],
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        strict: true,
        noEmit: true,
        types: ['node'],
        typeRoots: [typesDir],
      },
      files: ['consumer-types.ts'],
    }, null, 2)}\n`);
    const diagnostics = run(process.execPath, [tsc, '--project', 'tsconfig.json', '--noEmit', '--strict', '--traceResolution'], { cwd: consumerDir });
    const resolved = /Module name 'solaris-agent' was successfully resolved to '([^']+)'/u.exec(diagnostics)?.[1];
    // tsc reports real paths: on macOS the temporary directory resolves through /private.
    const installedRoot = realpathSync(installedDir);
    assert.ok(resolved !== undefined, 'tsc must resolve solaris-agent from the consumer install: no resolution record in --traceResolution output');
    assert.ok(resolved.startsWith(installedRoot), `tsc resolved solaris-agent to ${resolved}, outside ${installedRoot}`);
    assert.ok(resolved.endsWith(join('dist', 'src', 'index.d.ts')), `tsc must consume the published declarations, resolved ${resolved}`);
    assert.ok(!diagnostics.includes(`${join(packageDir, 'src')}`), 'tsc must not read the repository sources');

    const tarballSize = statSync(tarball).size;
    console.log(report(packed.filename, manifest, entries.length, tarballSize, { ...evidence, tsc: `typescript ${version}`, resolved: 'dist/src/index.d.ts' }));
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

/** The single pack record, found after any lifecycle output npm echoed first. */
function packJson(stdout) {
  const text = stdout.trim();
  for (let index = text.lastIndexOf('['); index >= 0; index = text.lastIndexOf('[', index - 1)) {
    let parsed;
    try {
      parsed = JSON.parse(text.slice(index).trim());
    } catch {
      // keep scanning: the array starts earlier than this bracket
      continue;
    }
    if (!Array.isArray(parsed)) continue;
    assert.equal(parsed.length, 1, `npm pack --json must report exactly one package, got ${String(parsed.length)}`);
    return parsed[0];
  }
  throw new Error(`npm pack --json printed no JSON array:\n${text.split('\n').slice(-20).join('\n')}`);
}

main().catch(error => {
  console.error(`check-package: ${error instanceof Error ? error.message : String(error)}`);
  process.exitCode = 1;
});
