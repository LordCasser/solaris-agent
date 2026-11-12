/** Child answer payload and its private source come from one actual History read. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { captureHistory, readContext } from '../src/session/history.js';
import type { HistorySnapshot } from '../src/session/history.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { WorkflowInvocation } from '../src/core/execution/workflow/context.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const BODY = 'Child original reasoning and text. '.repeat(400);
function call(name: string, args: Record<string, unknown>): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] };
}
async function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try { return await Promise.race([Promise.resolve(promise), new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error('child snapshot test exceeded 3s')), 3000);
  })]); } finally { clearTimeout(timer); }
}
function harness(t: TestContext, kind: 'interactive' | 'workflow' | 'loop', interrupt?: 'stop' | 'revoke') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-material-'));
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const wires: ModelRequest[] = [];
  const snapshots: HistorySnapshot[] = [];
  let session: Session;
  let context: WorkflowContext;
  let reentered = false;
  let stop: Promise<unknown> | undefined;
  let childStep = 0;
  let parentStep = 0;
  const protocol: ProviderProtocol = { async *stream(request) {
    wires.push(structuredClone(request));
    if (request.payload.messages[0].content.includes('Child probe.')) {
      if (childStep++ === 0) yield { type: 'result', text: BODY, blocks: [{ type: 'reasoning', text: 'Private reasoning.' }, { type: 'text', text: BODY }], stop: 'stop' };
      else yield call('end', { answer: 'child done' });
    } else if (parentStep++ === 0) yield call('conversation_create', { key: 'reader', target: 'reader', material: 'Child material.' });
    else if (kind === 'interactive') yield { type: 'result', text: 'done', stop: 'stop' };
    else yield call('end', { answer: 'done' });
  } };
  const delegation = { maxGeneration: 1, maxChildren: 1, targets: { reader: { model: 'prov/text', instructions: 'Child probe.', end: END } } };
  const common = { name: kind, version: '1', delegation,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Parent probe.', end: END } } },
    initial: () => ({}), advance: async (_p: unknown, ctx: WorkflowContext) => { context = ctx; ctx.finish(await ctx.investigate('probe', 'probe', 'material')); },
  };
  const channel = kind === 'interactive'
    ? defineInteractiveChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Parent probe.', delegation })
    : kind === 'workflow' ? defineWorkflowChannel(common) : defineLoopChannel({ ...common, intervalMs: 3600000 });
  const sessionId = randomUUID();
  const open = (next: ProviderProtocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol: next, resolveCredential: () => 'secret', authorize: access => {
      if (session !== undefined && access.action === 'read' && access.tool === undefined) {
        snapshots.push(captureHistory(session));
        const child = [...session.delegation!.children.values()][0];
        if (!reentered && child !== undefined && child.isDriving) {
          reentered = true;
          if (interrupt === 'stop') stop = session.cancel();
          else if (interrupt === 'revoke') (context as WorkflowInvocation).close();
          else session.appendBusiness([{ id: 'private:child-reentry', value: { marker: true } }]);
        }
      }
      return true;
    } }) as AgentServer;
    servers.push(server);
    session = server.createSession({ channel: kind, sessionId, principal: PRINCIPAL });
    return session;
  };
  t.after(async () => { for (const server of servers) await bounded(server.close()); rmSync(dataDir, { recursive: true, force: true }); });
  open(protocol);
  return { get session() { return session; }, servers, wires, snapshots, open, get reentered() { return reentered; }, get stop() { return stop; } };
}
for (const kind of ['interactive', 'workflow', 'loop'] as const) {
  test(`${kind} child freezes its complete actual snapshot in the first request batch and cold replay`, async t => {
    const h = harness(t, kind);
    assert.equal((await bounded((await h.session.submit('job', 'question')).wait())).status, 'completed');
    await bounded(h.session.whenIdle());
    assert.equal(h.reentered, true);
    const child = [...h.session.delegation!.children.values()][0];
    const entries = [...h.session.journal.records].filter(([id, value]) => id.startsWith('request:') && (value as FrozenRequest).owner.conversationKey === child.record.key);
    assert.equal(entries.length, 2);
    const childWires = h.wires.filter(wire => wire.payload.messages[0].content.includes('Child probe.'));
    assert.equal(childWires.length, 2);
    for (const [at, [key, value]] of entries.entries()) {
      const request = value as FrozenRequest;
      assert.ok(request.historySource, 'child answer must save the actual History source in its first batch');
      const source = request.historySource;
      const basis = h.snapshots.find(snapshot => snapshot.untilCommit === source.untilCommit && snapshot.branchId === source.branchId && snapshot.head === source.head);
      assert.ok(basis);
      assert.deepEqual(source, { branchId: basis.branchId, head: basis.head, untilCommit: basis.untilCommit, conversationKey: child.record.key, conversationId: child.record.conversationId });
      assert.notEqual(source.conversationKey, child.record.parent.conversationKey);
      const prepared = readContext(h.session, basis, child.record.key);
      assert.deepEqual(request.messages, buildInteractiveMessages(prepared.messages));
      assert.deepEqual(childWires[at].payload.messages, request.messages);
      assert.equal(JSON.stringify(childWires[at]).includes('historySource'), false);
      assert.equal(request.contextBudget!.estimatedInputTokens, estimateInputTokens(request));
      const first = h.session.journal.versions(key)[0];
      assert.deepEqual((first.value as FrozenRequest).historySource, source);
      const birth = readFileSync(h.session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line))
        .find(row => row.seq === first.commitSeq);
      assert.ok(birth);
      assert.deepEqual(birth.changes.filter((change: { id: string }) => !/^(current$|node:|branch:)/.test(change.id)).map((change: { id: string }) => change.id), [key], 'source and unique request use the original freeze batch');
      assert.ok(source.untilCommit < first.commitSeq);
      if (at === 0) assert.ok(source.untilCommit < first.commitSeq - 1, 'read reentry append is outside the captured source');
      if (kind === 'loop') assert.deepEqual([source.branchId, source.head], [null, null]);
    }
    assert.ok((entries[1][1] as FrozenRequest).messages.some(message => message.content === BODY), 'later child payload retains the full original answer');
    const original = structuredClone(entries);
    const path = h.session.journal.path;
    const bytes = readFileSync(path);
    // Legacy rows carried neither a History source nor explicit response references:
    // an answer a payload names was stored as one complete logical message. Capture
    // that closure here, at each row's own committed revision.
    const sourceLess = new Set(original.map(([key]) => key.slice('request:'.length)));
    const sourceRefOf = (value: unknown): string | undefined => {
      const ref = (value as { responseRef?: unknown } | null)?.responseRef;
      return typeof ref === 'string' && sourceLess.has(ref) ? ref : undefined;
    };
    const messagesOf = (value: Record<string, unknown>): Record<string, unknown>[] =>
      (Array.isArray(value.messages) ? value.messages : []) as Record<string, unknown>[];
    const referenced = new Set<string>();
    for (const [, value] of original) for (const message of (value as FrozenRequest).messages) {
      const ref = sourceRefOf(message);
      if (ref !== undefined) referenced.add(ref);
    }
    assert.equal(referenced.size, 1, 'the later child payload names one answer of this child');
    const answer = original.flatMap(([, value]) => (value as FrozenRequest).messages).find(message => message.content === BODY);
    assert.ok(answer !== undefined && answer.role === 'assistant', 'the frozen payload keeps the complete original answer');
    const answerBlocks = structuredClone(answer.blocks);
    // Every physical message naming such a request joins the same closure, so no
    // reference survives without the body it used to be read through.
    const messageIds = [...h.session.journal.records]
      .filter(([id, value]) => id.startsWith('message:') && sourceRefOf(value) !== undefined)
      .map(([id]) => id);
    assert.ok(messageIds.length > referenced.size, 'the answer and the batch that names it keep their own messages');
    const legacyIds = [...sourceLess].map(ref => `request:${ref}`).concat(messageIds);
    assert.equal(new Set(legacyIds).size, legacyIds.length);
    const logical = new Map(legacyIds.map((id): [string, Map<number, unknown>] => [id,
      new Map(h.session.journal.versions(id).map(({ commitSeq, value }): [number, unknown] => [commitSeq, structuredClone(value)]))]));
    // One row's complete legacy value: the captured logical body restored, its own
    // first-level reference gone, and a request's stored canonical result untouched.
    const legacyValue = (id: string, seq: number, stored: Record<string, unknown>): Record<string, unknown> => {
      const committed = logical.get(id)!.get(seq);
      assert.ok(committed !== null && typeof committed === 'object' && !Array.isArray(committed), `${id} committed at ${seq}`);
      const value = structuredClone(committed) as Record<string, unknown>;
      delete value.historySource;
      for (const message of messagesOf(value)) if (sourceRefOf(message) !== undefined) delete message.responseRef;
      if (id.startsWith('request:')) {
        const { historySource: _source, ...rest } = stored;
        assert.ok(Array.isArray(value.messages) && Array.isArray(stored.messages), 'a frozen request keeps its message list');
        return { ...rest, messages: value.messages };
      }
      delete value.responseRef;
      return value;
    };
    await bounded(h.servers[0].close());
    let extra = 0;
    const cold: ProviderProtocol = { async *stream() { extra++; throw new Error('cold open must not execute'); } };
    h.open(cold);
    for (const [key, request] of original) assert.deepEqual(h.session.journal.records.get(key), request);
    assert.deepEqual(readFileSync(path), bytes);
    await bounded(h.servers.at(-1)!.close());
    // Legacy rows have neither a source nor explicit response references, and replay
    // restores nothing: write each committed impacted row's captured complete value.
    type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
    const rows = readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
    let rewritten = 0;
    for (const row of rows) for (const change of row.changes) {
      if (!logical.has(change.id)) continue;
      const stored = change.value;
      change.value = legacyValue(change.id, row.seq, stored);
      rewritten += 1;
      assert.equal(Object.hasOwn(change.value, 'historySource'), false);
      assert.equal(Object.hasOwn(change.value, 'resultBody'), Object.hasOwn(stored, 'resultBody'), 'a canonical body stays where the codec wrote it');
      if (!change.id.startsWith('request:')) assert.equal(Object.hasOwn(change.value, 'responseRef'), false);
      for (const message of messagesOf(change.value)) {
        assert.equal(Object.hasOwn(message, 'responseRef'), false, 'no legacy payload keeps an explicit reference');
        assert.equal(typeof message.content, 'string', 'every legacy payload keeps its complete body');
      }
    }
    assert.equal(rewritten, [...logical.values()].reduce((total, versions) => total + versions.size, 0), 'every committed impacted row is rewritten once');
    const named = rows.flatMap(row => row.changes).filter(change => change.id.startsWith('request:')).flatMap(change => messagesOf(change.value));
    writeFileSync(path, rows.map(row => JSON.stringify(row)).join('\n') + '\n');
    const legacyBytes = readFileSync(path);
    // Neither a payload item nor an original message may still name a source-less request.
    assert.deepEqual(named.filter(message => sourceRefOf(message) !== undefined), []);
    h.open(cold);
    for (const [key] of original) assert.equal(Object.hasOwn(h.session.journal.records.get(key) as FrozenRequest, 'historySource'), false);
    const [answerRef] = [...referenced];
    const restored = h.session.journal.records.get(`request:${answerRef}`) as FrozenRequest & { result?: { text?: string } };
    assert.equal(Object.hasOwn(restored, 'historySource'), false);
    assert.equal(restored.result?.text, BODY, 'the stored canonical body still decodes without a History source');
    const restoredMessages = messageIds.map(id => h.session.journal.records.get(id) as Record<string, unknown>);
    for (const message of restoredMessages) {
      assert.equal(Object.hasOwn(message, 'responseRef'), false);
      assert.equal(typeof message.content, 'string', 'every original message keeps its complete body');
    }
    const restoredAnswer = restoredMessages.find(message => message.content === BODY);
    assert.ok(restoredAnswer !== undefined, 'the original answer keeps its complete body');
    assert.deepEqual(restoredAnswer.blocks, answerBlocks);
    const nested = (h.session.journal.records.get(entries[1][0]) as FrozenRequest).messages.find(message => message.content === BODY);
    assert.ok(nested !== undefined && nested.role === 'assistant', 'the later child payload keeps the restored answer');
    assert.deepEqual(nested.blocks, answerBlocks);
    assert.equal(Object.hasOwn(nested, 'responseRef'), false);
    assert.deepEqual(readFileSync(path), legacyBytes);
    assert.equal(extra, 0);
  });
}
for (const interrupt of ['stop', 'revoke'] as const) {
  test(`workflow child read reentry ${interrupt} keeps original qualification and prevents dispatch`, async t => {
    const h = harness(t, 'workflow', interrupt);
    const result = await bounded((await h.session.submit('job', 'question')).wait());
    if (h.stop !== undefined) await bounded(h.stop);
    await bounded(h.session.whenIdle());
    assert.equal(h.reentered, true);
    assert.equal(result.status, interrupt === 'stop' ? 'cancelled' : 'failed');
    if (interrupt === 'revoke') { assert.equal(result.status, 'failed'); assert.equal(result.code, 'invalid-workflow-call'); }
    assert.equal(h.wires.filter(wire => wire.payload.messages[0].content.includes('Child probe.')).length, 0);
    const child = [...h.session.delegation!.children.values()][0];
    assert.ok(child);
    assert.equal([...h.session.journal.records].filter(([id, value]) => id.startsWith('request:') && (value as FrozenRequest).owner.conversationKey === child.record.key).length, 0);
  });
}
