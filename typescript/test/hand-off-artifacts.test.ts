import assert from 'node:assert/strict';
import crypto, { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { digestOf, producerRef } from '../src/core/tool/evidence.js';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import { COORDINATION_TOOLS, prepareArguments } from '../src/core/conversation/delegation/specs.js';
import type { ArtifactHandoff, ConversationMessage } from '../src/core/conversation/conversation.js';
import type { InboxRecord } from '../src/core/conversation/delegation/state.js';
import { consumedProducers, handoffOwner, prepareSend } from '../src/core/conversation/delegation/message.js';
import { parseCall } from '../src/core/tool/records.js';
import type { ModelEvent, ModelRequest } from '../src/llm/types.js';
import type { Access, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { captureHistory, checkedMessages, readContext } from '../src/session/history.js';
import { FactRead } from '../src/session/factRead.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const report = 'Report on R1. '.repeat(850);
const done = (text: string): ModelEvent => ({ type: 'result', text, stop: 'stop' });
const call = (name: string, args: unknown): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: name, name, arguments: JSON.stringify(args) }] });
const fail = (code: string) => (error: unknown) => error instanceof ServiceError && error.code === code;
const messages = (request: ModelRequest) => request.payload.messages;
const send = (conversationId: string, artifactRef?: string) => call('conversation_message', { mode: 'send', conversationId, content: 'R1 conclusion', artifactRef });
const create = (target: string) => call('conversation_create', { key: target, target, material: 'Investigate.' });
function refOf(text: string): string {
  const match = /p1\.[0-9a-f]{64}/.exec(text);
  assert.ok(match, text.slice(-150));
  return match[0];
}

type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Mode = 'handoff' | 'plain' | 'two-hop';
type Fault = 'consume' | 'completion' | 'missing' | 'damaged';

class Tree {
  readonly id = randomUUID();
  readonly servers: AgentServer[] = [];
  readonly sent = Promise.withResolvers<void>();
  readonly sentByLeaf = Promise.withResolvers<void>();
  readonly accesses: Access[] = [];
  readonly requests: ModelRequest[] = [];
  executions = 0;
  formats = 0;
  evidence = false;
  workflow = false;
  pageGate?: 'operation' | 'resource';
  pageQuestions: string[] = [];
  checkingPage = false;
  largePrepared = false;
  revoked = false;
  undecided = false;
  reference = '';
  fault?: Fault;
  compaction?: 'deny-summary' | 'deny-recall';
  session?: Session;
  probe?: string;
  leafBatch?: () => ModelEvent;
  laterInput?: 'plain' | 'explicit';
  releaseLater = Promise.withResolvers<void>();
  constructor(readonly t: TestContext, readonly mode: Mode) {
    t.after(async () => { this.sent.resolve(); this.sentByLeaf.resolve(); for (const server of this.servers) await server.close(); });
  }
  directory() {
    const dir = mkdtempSync(join(tmpdir(), 'solaris-handoff-'));
    this.t.after(() => rmSync(dir, { recursive: true, force: true }));
    return dir;
  }
  open(dir: string, recover = false) {
    const tree = this;
    const tool = defineTool({ name: 'resource', description: 'Read a resource', sources: ['library'], parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
      execute: () => { this.executions++; return { title: this.evidence ? report : 'R1' }; }, toModel: value => { this.formats++; return this.evidence ? JSON.stringify(value) : report; } });
    const target = (instructions: string) => ({ instructions, model: 'prov/text', end: { type: 'object' } });
    const delegation = { maxGeneration: 3, maxChildren: 5, targets: { leaf: { ...target('LEAF'), tools: ['resource'] }, relay: target('RELAY') } };
    const channel = this.workflow ? defineWorkflowChannel({ name: 'chat', version: '1', delegation,
      execute: { configurations: { parent: { ...target('PARENT'), tools: [] } } },
      initial: content => ({ content }), advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('work', 'parent', 'Investigate.')); },
    }) : defineInteractiveChannel({ name: 'chat', version: '1', instructions: 'PARENT', model: 'prov/text', tools: ['resource'], delegation });
    const server = createAgentServer({ dataDir: dir, channels: [channel], registeredTools: [tool], providers: [this.compaction ? { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: this.mode === 'two-hop' ? 12000 : 6500 }] } : PROVIDER], resolveCredential: () => 'secret',
      authorize(access) {
        tree.accesses.push(access);
        if (tree.pageGate && !tree.pageQuestions.length && access.action === 'read' && access.tool?.name === 'read_artifact') {
          tree.checkingPage = true; tree.pageQuestions.push('read_artifact'); return tree.pageGate !== 'operation';
        }
        if (tree.pageGate === 'resource' && tree.checkingPage && tree.pageQuestions.length === 1 && access.tool?.name === 'resource') {
          tree.pageQuestions.push('resource'); return false;
        }
        if (tree.compaction === 'deny-summary' && tree.session && [...tree.session.journal.records].some(([id, value]) => id.startsWith('request:') && (value as { purpose: string }).purpose === 'summary')) tree.revoked = true;
        if (access.action === 'read' && access.tool?.name === 'resource' && (access.tool.arguments as { id?: string })?.id === 'R1') {
          if (tree.undecided) return null;
          return !tree.revoked;
        }
        return true;
      },
      protocol: { async *stream(request) {
        tree.requests.push(request);
        if (tree.compaction && messages(request).some(m => m.role === 'user' && m.content.startsWith('Historical source only'))) {
          yield done(HEADINGS.map(heading => `${heading}\nNone`).join('\n')); return;
        }
        if (tree.compaction && request.payload.tools?.some(tool => tool.name === 'recall')) {
          tree.revoked = true; yield call('recall', { query: 'DERIVED' }); return;
        }
        const prefix = messages(request)[0].content;
        const last = messages(request).at(-1)!;
        const internal = messages(request).findLast(m => m.role === 'user' && m.content.includes('Internal message from conversation'));
        if (tree.mode === 'two-hop' && tree.fault === 'consume' && !prefix.includes('LEAF') && !prefix.includes('RELAY') && last.role === 'tool') {
          if (last.callId === 'conversation_create') { yield call('conversation_observe', { wait: true }); return; }
          if (last.callId === 'conversation_observe') { yield done('closed'); return; }
        }
        if (tree.laterInput) {
          if (prefix.includes('LEAF')) { await tree.releaseLater.promise; yield call('end', {}); return; }
          if (last.content === 'next tree') { yield create('leaf'); return; }
          if (last.role === 'tool' && last.callId === 'conversation_create') {
            yield send(JSON.parse(last.content).conversationId, tree.laterInput === 'explicit' ? tree.reference : undefined); return;
          }
          tree.releaseLater.resolve(); yield done('checked'); return;
        }
        if (prefix.includes('LEAF')) {
          if (last.role === 'user') { yield tree.leafBatch?.() ?? call('resource', { id: tree.largePrepared ? 'R1'.repeat(36000) : 'R1' }); return; }
          if (last.role === 'tool' && last.callId === 'resource') {
            tree.reference = refOf(last.content);
            const parent = /your parent conversation ID is ([^.;\s]+)/.exec(prefix)![1];
            yield send(parent, tree.mode === 'plain' ? undefined : (tree.probe ?? tree.reference)); return;
          }
          if (tree.fault === 'consume') tree.revoked = true;
          tree.sentByLeaf.resolve();
          if (tree.mode !== 'two-hop') tree.sent.resolve();
          throw new Error('leaf stopped after sending');
        }
        if (prefix.includes('RELAY')) {
          if (!messages(request).some(m => m.role === 'tool' && m.callId === 'conversation_create')) { yield create('leaf'); return; }
          if (!internal) { await tree.sentByLeaf.promise; yield call('conversation_observe', {}); return; }
          if (last.role === 'tool' && last.callId === 'conversation_message') { tree.sent.resolve(); yield call('end', {}); return; }
          const reference = refOf(internal.content);
          const receipts = messages(request).filter(m => m.role === 'tool' && m.callId === 'read_artifact');
          if (receipts.length < 2) {
            const offset = receipts.length ? JSON.parse(receipts[0].content).nextOffset : 0;
            yield call('read_artifact', { artifactRef: reference, offset, limit: 1024 }); return;
          }
          assert.equal(receipts.map(m => JSON.parse(m.content).text).join(''), report.slice(0, JSON.parse(receipts[1].content).nextOffset));
          yield send('main', reference); return;
        }
        if (last.content === 'R2 only') { yield call('resource', { id: 'R2' }); return; }
        if (last.role === 'tool' && last.callId === 'resource') { yield done('R2 done'); return; }
        if (last.content === 'safe') { yield done('safe point'); return; }
        if (last.content === 'fork') { yield call('read_artifact', { artifactRef: tree.reference, offset: 0, limit: 20 }); return; }
        if (last.role === 'tool' && last.callId === 'read_artifact') {
          if (!last.content.startsWith('{')) { yield done('finished'); return; }
          const page = JSON.parse(last.content);
          if (page.error || page.done) {
            yield tree.workflow ? call('end', { answer: 'finished' }) : done(tree.compaction ? 'DERIVED ' + 'a'.repeat(12000) : 'finished'); return;
          }
          yield call('read_artifact', { artifactRef: tree.reference, offset: page.nextOffset, limit: 8192 }); return;
        }
        if (internal) {
          if (tree.compaction && tree.mode !== 'two-hop') { yield done('DERIVED ' + 'a'.repeat(12000)); return; }
          if (tree.fault === 'completion') tree.revoked = true;
          if (tree.mode === 'plain' || tree.fault === 'completion') { yield done('R1 final'); return; }
          if (tree.fault === 'damaged' || tree.fault === 'missing') {
            const path = join(dir, 'chat', tree.id, 'artifacts', `${digestOf(report)}.json`);
            if (tree.fault === 'missing') rmSync(path); else writeFileSync(path, 'wrong bytes');
          }
          yield call('read_artifact', { artifactRef: refOf(internal.content), offset: 0, limit: 8192 }); return;
        }
        if (last.role === 'tool' && last.callId === 'conversation_create' || recover) { await tree.sent.promise; yield tree.workflow ? call('end', { answer: 'stale' }) : done('stale'); return; }
        yield create(tree.mode === 'two-hop' ? 'relay' : 'leaf');
      } },
    }) as AgentServer;
    this.servers.push(server);
    this.session = server.createSession({ channel: 'chat', sessionId: this.id, principal: PRINCIPAL });
    return this.session;
  }
  rows(session: Session): Row[] { return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line)); }
  replay(original: Session, rows: Row[], tail = '') {
    const dir = this.directory();
    mkdirSync(join(dir, 'chat'), { recursive: true });
    cpSync(join(original.journal.path.slice(0, -6), 'artifacts'), join(dir, 'chat', this.id, 'artifacts'), { recursive: true });
    writeFileSync(join(dir, 'chat', `${this.id}.jsonl`), rows.map(row => JSON.stringify(row) + '\n').join('') + tail);
    return this.open(dir, true);
  }
}

function inboxes(session: Session): InboxRecord[] {
  return [...session.journal.records].filter(([id]) => id.startsWith('inbox:')).map(([, value]) => value as InboxRecord);
}
function pages(session: Session) {
  return session.messages({ limit: 200 }).messages.filter(item => item.name === 'read_artifact').map(item => JSON.parse(item.content));
}
async function submit(session: Session) { return (await session.submit('tree', 'investigate')).wait(); }

for (const mode of ['handoff', 'two-hop'] as const) test(`${mode} reads the original resource after leaf failure`, { timeout: 12000 }, async t => {
  const tree = new Tree(t, mode);
  const session = tree.open(tree.directory());
  await (await session.submit('safe', 'safe')).wait();
  const point = session.safePoints().items.at(-1)!;
  assert.deepEqual(await submit(session), { status: 'completed', output: 'finished' });
  const received = inboxes(session);
  assert.equal(received.length, mode === 'two-hop' ? 2 : 1);
  const original = received[0].handoff!;
  for (const inbox of received) {
    assert.equal(inbox.delivery, 'consumed'); assert.deepEqual(inbox.handoff, original);
    assert.deepEqual(inbox.producers, [{ callRef: original.producerCallRef, conversationKey: original.conversationKey, conversationId: original.conversationId, sources: ['library'] }]);
    const accepted = tree.rows(session).find(row => row.changes.some(c => c.id === `inbox:${inbox.messageId}` && c.value.delivery === 'pending'))!;
    const receipt = accepted.changes.find(c => c.value.role === 'tool' && c.value.callRef === inbox.messageId)!;
    assert.deepEqual(JSON.parse(String(receipt.value.content)), { accepted: true, messageId: inbox.messageId, artifactRef: tree.reference });
  }
  assert.equal((session.journal.records.get(original.conversationKey) as { status: string }).status, 'failed');
  assert.equal(pages(session).map(page => page.text).join(''), report);
  assert.equal(pages(session).at(-1).done, true);
  const relay = tree.requests.filter(r => messages(r)[0].content.includes('RELAY'));
  const relayPages = relay.flatMap(r => messages(r).at(-1)!).filter(m => m.role === 'tool' && m.callId === 'read_artifact');
  assert.equal(relayPages.length, mode === 'two-hop' ? 2 : 0);
  for (const [id, value] of session.journal.records) if (id.startsWith('call:')) {
    const record = parseCall(id.slice(5), value);
    if (record.name === 'read_artifact') assert.equal(record.producerCallRef, original.producerCallRef);
  }
  if (mode === 'two-hop') {
    const rows = tree.rows(session);
    const parentInbox = received.find(i => i.targetKey === 'conversation')!;
    const key = `inbox:${parentInbox.messageId}`;
    const atSend = rows.findIndex(row => row.changes.some(c => c.id === key));
    const atPage = rows.findIndex(row => row.changes.some(c => c.value.turnId === parentInbox.targetTurn && c.value.name === 'read_artifact' && c.value.status === 'succeeded'));
    assert.ok(atPage > atSend && atSend > 0);
    const before = tree.requests.length;
    const line = JSON.stringify(rows[atSend]);
    const torn = tree.replay(session, rows.slice(0, atSend), line.slice(0, Math.floor(line.length / 2)));
    assert.equal(inboxes(torn).length, 1);
    assert.notEqual((torn.journal.records.get(`call:${parentInbox.messageId}`) as { status?: string })?.status, 'succeeded');
    const cold = tree.replay(session, rows.slice(0, atPage + 1));
    assert.equal(pages(cold).length, 1);
    assert.equal(tree.requests.length, before);
    assert.ok(cold.recover());
    assert.deepEqual(await submit(cold), { status: 'completed', output: 'finished' });
    assert.equal(pages(cold).map(p => p.text).join(''), report);
    assert.equal(pages(cold).at(-1).done, true);
    const denied = tree.replay(session, rows.slice(0, atSend + 1));
    tree.revoked = true;
    assert.ok(denied.recover());
    assert.deepEqual(await submit(denied), { status: 'failed', code: 'conversation-forbidden' });
    assert.equal(inboxes(denied).find(i => i.messageId === parentInbox.messageId)?.delivery, 'discarded');
    tree.revoked = false;
    tree.session = session;
  }
  assert.deepEqual([tree.executions, tree.formats], [1, 1]);
  tree.revoked = true;
  assert.throws(() => session.messages(), fail('forbidden'));
  assert.throws(() => session.toolFacts({ requestId: 'tree', conversationId: 'main' }), fail('forbidden'));
  if (mode === 'two-hop') {
    const relayId = received.find(i => i.targetKey === 'conversation')!.senderConversationId;
    assert.throws(() => session.toolFacts({ requestId: 'tree', conversationId: relayId }), fail('forbidden'));
    const before = tree.requests.length;
    assert.equal((await (await session.submit('revoked', 'next')).wait()).status, 'failed');
    assert.equal(tree.requests.length, before);
  }
  tree.revoked = false;
  await session.whenIdle();
  session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: session.safePoints().branch! });
  const mark = tree.accesses.length;
  await (await session.submit('fork', 'fork')).wait();
  const denied = session.messages().messages.find(item => item.name === 'read_artifact')!;
  assert.equal(parseCall(denied.callRef!, session.journal.records.get(`call:${denied.callRef}`)).error?.code, 'artifact-not-found');
  assert.equal(tree.accesses.slice(mark).filter(a => a.tool?.name === 'resource').length, 0);
});

for (const mode of ['plain', 'handoff'] as const) for (const fault of ['consume', 'completion'] as const) test(`${mode} refuses R1 at ${fault} with its source still allowed`, { timeout: 8000 }, async t => {
  const tree = new Tree(t, mode); tree.fault = fault;
  const session = tree.open(tree.directory());
  assert.equal((await (await session.submit('r2', 'R2 only')).wait()).status, 'completed');
  assert.deepEqual(await submit(session), { status: 'failed', code: 'conversation-forbidden' });
  assert.ok(session.toolFacts({ requestId: 'r2', conversationId: 'main' }).items.length > 0);
  assert.equal(inboxes(session)[0].delivery, fault === 'consume' ? 'discarded' : 'consumed');
  const history = checkedMessages(session, captureHistory(session), 'conversation');
  assert.equal(history.some(m => m.content === 'R1 final'), false);
  if (fault === 'completion') {
    assert.throws(() => readContext(session, captureHistory(session)), fail('forbidden'));
    const snapshot = captureHistory(session);
    const reader = new FactRead(session, snapshot.records);
    assert.throws(() => reader.authorize(reader.historyProducers(snapshot, 'main')), fail('forbidden'));
  } else assert.equal(history.some(m => m.inboxId), false);
});

test('relay refuses a revoked grandchild before consuming its handoff', { timeout: 10000 }, async t => {
  const tree = new Tree(t, 'two-hop'); tree.fault = 'consume';
  const session = tree.open(tree.directory());
  await submit(session);
  const inbox = inboxes(session);
  assert.equal(inbox.length, 1);
  assert.notEqual(inbox[0].targetKey, 'conversation');
  assert.equal(inbox[0].delivery, 'discarded');
  assert.ok(tree.requests.every(r => !messages(r).some(m => m.role === 'user' && m.content.includes('Internal message from conversation'))));
  assert.deepEqual([tree.executions, tree.formats], [1, 1]);
});

for (const fault of ['missing', 'damaged'] as const) test(`a ${fault} handed-off projection fails after both read gates`, { timeout: 8000 }, async t => {
  const tree = new Tree(t, 'handoff'); tree.fault = fault;
  const session = tree.open(tree.directory()); await submit(session);
  const page = session.messages().messages.find(item => item.name === 'read_artifact')!;
  assert.equal(parseCall(page.callRef!, session.journal.records.get(`call:${page.callRef}`)).error?.code, 'artifact-unavailable');
  const at = tree.accesses.findIndex(a => a.action === 'read' && a.tool?.name === 'read_artifact');
  assert.ok(at >= 0); assert.equal(tree.accesses[at + 1].tool?.name, 'resource');
  assert.deepEqual(tree.accesses[at + 1].tool?.arguments, { id: 'R1' });
});

test('a workflow investigation reads a child handoff without execution rights for its producer', { timeout: 12000 }, async t => {
  const tree = new Tree(t, 'handoff'); tree.workflow = true;
  const session = tree.open(tree.directory());
  assert.deepEqual(await submit(session), { status: 'completed', output: { answer: 'finished' } });
  const inbox = inboxes(session)[0];
  assert.equal(inbox.delivery, 'consumed');
  const snapshot = captureHistory(session);
  const history = checkedMessages(session, snapshot, inbox.targetKey);
  assert.equal(history.filter(m => m.name === 'read_artifact').map(m => JSON.parse(m.content).text).join(''), report);
  assert.deepEqual([tree.executions, tree.formats], [1, 1]);
  assert.ok(tree.requests.filter(r => r.payload.messages[0].content.includes('PARENT')).every(r => !r.payload.tools?.some(d => d.name === 'resource')));
});

test('an evidence-backed handoff reads the original JSON representation', async t => {
  const tree = new Tree(t, 'handoff'); tree.evidence = true;
  const session = tree.open(tree.directory()); await submit(session);
  assert.equal(inboxes(session)[0].handoff?.kind, 'evidence');
  assert.equal(pages(session).map(page => page.text).join(''), JSON.stringify({ title: report }));
  assert.deepEqual([tree.executions, tree.formats], [1, 1]);
});

test('one serial batch hands off a preceding draft producer with its paired receipt', { timeout: 10000 }, async t => {
  const tree = new Tree(t, 'handoff');
  const ref = randomUUID();
  const original = crypto.randomUUID.bind(crypto);
  let armed = false;
  t.mock.method(crypto, 'randomUUID', () => {
    if (armed && new Error().stack?.includes('newCallRef')) { armed = false; return ref; }
    return original();
  });
  syncBuiltinESMExports();
  t.after(() => { t.mock.restoreAll(); syncBuiltinESMExports(); });
  tree.reference = producerRef(tree.id, ref, 'projection');
  tree.leafBatch = () => {
    armed = true;
    return { type: 'result', text: '', stop: 'tools', toolCalls: [
      { id: 'resource', name: 'resource', arguments: '{"id":"R1"}' },
      { id: 'conversation_message', name: 'conversation_message', arguments: JSON.stringify({ mode: 'send', content: 'R1 conclusion', conversationId: 'main', artifactRef: tree.reference }) },
    ] };
  };
  const session = tree.open(tree.directory());
  assert.deepEqual(await submit(session), { status: 'completed', output: 'finished' });
  assert.equal(inboxes(session)[0].handoff?.producerCallRef, ref);
  assert.equal(pages(session).map(p => p.text).join(''), report);
});

test('cold handoff recovery is atomic at the send line, pending claim and first committed page', { timeout: 15000 }, async t => {
  const tree = new Tree(t, 'handoff');
  const session = tree.open(tree.directory());
  await submit(session); await session.whenIdle();
  const rows = tree.rows(session);
  const inbox = inboxes(session)[0];
  const key = `inbox:${inbox.messageId}`;
  const accepted = rows.findIndex(row => row.changes.some(c => c.id === key));
  const page = rows.findIndex(row => row.changes.some(c => c.id.startsWith('call:') && c.value.name === 'read_artifact' && c.value.status === 'succeeded'));
  assert.ok(accepted > 0 && page > accepted);
  let before = tree.requests.length;
  const cut = JSON.stringify(rows[accepted]);
  const torn = tree.replay(session, rows.slice(0, accepted), cut.slice(0, Math.floor(cut.length / 2)));
  assert.equal(tree.requests.length, before);
  assert.equal(inboxes(torn).length, 0);
  assert.notEqual((torn.journal.records.get(`call:${inbox.messageId}`) as { status?: string })?.status, 'succeeded');
  torn.recover(); await torn.whenIdle();
  assert.equal(inboxes(torn).length, 0);
  for (const end of [accepted, page]) {
    before = tree.requests.length;
    const reopened = tree.replay(session, rows.slice(0, end + 1));
    const path = captureHistory(reopened);
    const history = checkedMessages(reopened, path, 'conversation');
    assert.equal(handoffOwner(path.records, history, 'main', 'tree', tree.reference)?.call.callRef, end === page ? inbox.handoff!.producerCallRef : undefined);
    assert.equal(tree.requests.length, before, 'open and snapshot queries perform no dispatch');
    assert.equal(reopened.recover(), true);
    assert.deepEqual(await submit(reopened), { status: 'completed', output: 'finished' });
    assert.equal(pages(reopened).map(p => p.text).join(''), report);
    assert.deepEqual(tree.rows(reopened).flatMap(row => row.changes.filter(c => c.id === key).map(c => c.value.delivery)), ['pending', 'consumed']);
    assert.deepEqual([tree.executions, tree.formats], [1, 1]);
  }
  const blocked = tree.replay(session, rows.slice(0, accepted + 1));
  tree.undecided = true; blocked.recover();
  assert.deepEqual(await submit(blocked), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(inboxes(blocked)[0].delivery, 'pending');
  tree.undecided = false; blocked.recover();
  assert.deepEqual(await submit(blocked), { status: 'completed', output: 'finished' });
  assert.deepEqual([tree.executions, tree.formats], [1, 1]);
  const denied = tree.replay(session, rows.slice(0, accepted + 1));
  tree.revoked = true;
  denied.recover();
  assert.deepEqual(await submit(denied), { status: 'failed', code: 'conversation-forbidden' });
  assert.equal(inboxes(denied)[0].delivery, 'discarded');
  const discarded = captureHistory(denied);
  const checks = tree.accesses.length;
  assert.equal(handoffOwner(discarded.records, checkedMessages(denied, discarded, 'conversation'), 'main', 'tree', tree.reference), undefined);
  assert.equal(tree.accesses.length, checks);
});

test('legacy source-only records reopen and recover with their original scope', { timeout: 10000 }, async t => {
  const tree = new Tree(t, 'plain');
  const session = tree.open(tree.directory()); await submit(session); await session.whenIdle();
  const rows = tree.rows(session);
  for (const row of rows) for (const { value } of row.changes) {
    delete value.producers; delete value.handoff; delete value.inboxId;
  }
  const reopened = tree.replay(session, rows);
  tree.revoked = true;
  assert.ok(reopened.messages().messages.some(m => m.content.includes('R1 conclusion')));
  assert.equal(reopened.recover(), false);
});

test('unreachable explicit send is rejected before execute, material authorization and attachment I/O', { timeout: 10000 }, async t => {
  const tree = new Tree(t, 'handoff');
  tree.probe = producerRef(randomUUID(), randomUUID(), 'projection');
  const session = tree.open(tree.directory());
  const read = fs.readFileSync.bind(fs);
  const io: string[] = [];
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (String(args[0]).includes('/artifacts/')) io.push(String(args[0]));
    return read(...args);
  });
  syncBuiltinESMExports(); t.after(() => { t.mock.restoreAll(); syncBuiltinESMExports(); });
  await submit(session);
  const rejected = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([id, value]) => parseCall(id.slice(5), value)).find(c => c.name === 'conversation_message');
  assert.equal(rejected?.error?.code, 'artifact-not-found');
  assert.equal(tree.accesses.filter(a => a.action === 'execute' && a.tool?.name === 'conversation_message').length, 0);
  assert.equal(inboxes(session).length, 0); assert.deepEqual(io, []);
});

for (const mode of ['plain', 'handoff', 'two-hop'] as const) for (const phase of ['deny-summary', 'deny-recall'] as const) test(`${mode} rechecks its original R1 for ${phase}`, { timeout: 12000 }, async t => {
  const tree = new Tree(t, mode); tree.compaction = phase;
  const session = tree.open(tree.directory());
  assert.equal((await submit(session)).status, 'completed'); await session.whenIdle();
  if (mode === 'two-hop') {
    assert.equal(pages(session).at(-1).done, true);
    assert.deepEqual([tree.executions, tree.formats], [1, 1]);
  }
  const result = await (await session.submit('next', 'u'.repeat(mode === 'two-hop' ? 21000 : 9000))).wait();
  assert.equal(tree.revoked, true, JSON.stringify(result));
  if (phase === 'deny-summary') {
    assert.equal(tree.requests.filter(r => messages(r).some(m => m.content.startsWith('Historical source only'))).length, 0);
  } else {
    assert.ok(tree.requests.some(r => r.payload.tools?.some(tool => tool.name === 'recall')));
    const calls = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([id, value]) => parseCall(id.slice(5), value));
    const recall = calls.find(c => c.name === 'recall');
    assert.equal(recall?.error?.code, 'forbidden'); assert.equal(recall?.evidence, undefined);
  }
  assert.equal(result.status, 'failed');
});

for (const later of ['plain', 'explicit'] as const) test(`a later input tree cannot send previous ${later} material`, { timeout: 12000 }, async t => {
  const tree = new Tree(t, 'handoff'); t.after(() => tree.releaseLater.resolve());
  const session = tree.open(tree.directory()); await submit(session); await session.whenIdle();
  const before = tree.accesses.length;
  tree.laterInput = later;
  assert.equal((await (await session.submit('other', 'next tree')).wait()).status, 'completed');
  const rejected = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([id, value]) => parseCall(id.slice(5), value))
    .find(c => c.requestId === 'other' && c.name === 'conversation_message');
  assert.equal(rejected?.error?.code, later === 'plain' ? 'conversation-forbidden' : 'artifact-not-found');
  assert.equal(inboxes(session).length, 1);
  assert.equal(tree.accesses.slice(before).filter(a => a.tool?.name === 'conversation_message' && a.action === 'execute').length, 0);
});

test('an unclosed producer and another live volume are both unreachable before host decisions or attachment I/O', { timeout: 12000 }, async t => {
  const tree = new Tree(t, 'handoff');
  const original = tree.open(tree.directory()); await submit(original);
  const other = new Tree(t, 'handoff'); await submit(other.open(other.directory()));
  const ref = inboxes(original)[0].handoff!.producerCallRef;
  const rows = tree.rows(original);
  const running = rows.findIndex(row => row.changes.some(c => c.id === `call:${ref}` && c.value.status === 'running'));
  assert.ok(running > 0);
  const session = tree.replay(original, rows.slice(0, running + 1));
  const state = session.delegation!;
  const child = [...state.children.values()][0];
  const checks = tree.accesses.length;
  const reads: string[] = [];
  const read = fs.readFileSync.bind(fs);
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (String(args[0]).includes('/artifacts/')) reads.push(String(args[0]));
    return read(...args);
  });
  syncBuiltinESMExports(); t.after(() => { t.mock.restoreAll(); syncBuiltinESMExports(); });
  for (const reference of [tree.reference, other.reference]) {
    assert.throws(() => prepareSend(state, child.caller(), 'main', reference, []), fail('artifact-not-found'));
  }
  assert.equal(tree.accesses.length, checks); assert.deepEqual(reads, []); assert.equal(inboxes(session).length, 0);
});

test('a new consumed record rejects broken pair, representation, frozen sources and producer identity', async t => {
  const tree = new Tree(t, 'handoff'); const session = tree.open(tree.directory()); await submit(session);
  const snapshot = captureHistory(session); const message = checkedMessages(session, snapshot, 'conversation').find(m => m.inboxId)!;
  const inbox = snapshot.records.get(`inbox:${message.inboxId}`) as InboxRecord;
  const handoff = inbox.handoff!;
  const before = tree.accesses.length;
  for (const update of [{ bytes: handoff.bytes + 1 }, { producerCallRef: 'missing' }, { conversationId: 'main' }] satisfies Partial<ArtifactHandoff>[]) {
    const records = new Map(snapshot.records);
    const altered: ConversationMessage = { ...message, handoff: { ...handoff, ...update } };
    records.set(`inbox:${message.inboxId}`, { ...inbox, handoff: altered.handoff }); records.set(`message:${altered.index}`, altered);
    assert.throws(() => consumedProducers(records, altered, 'main'), fail('corrupt-session'));
  }
  for (const remove of [`call:${handoff.producerCallRef}`, `call:${message.inboxId}`, `inbox:${message.inboxId}`]) {
    const records = new Map(snapshot.records); records.delete(remove);
    assert.throws(() => consumedProducers(records, message, 'main'), fail('corrupt-session'));
  }
  const records = new Map(snapshot.records);
  records.set(`call:${handoff.producerCallRef}`, { ...parseCall(handoff.producerCallRef, records.get(`call:${handoff.producerCallRef}`)), sources: [] });
  assert.throws(() => consumedProducers(records, message, 'main'), fail('corrupt-session'));
  assert.equal(tree.accesses.length, before);
});

for (const gate of ['operation', 'resource'] as const) test(`a denied handoff ${gate} gate reads no projection bytes`, { timeout: 12000 }, async t => {
  const tree = new Tree(t, 'handoff'); tree.pageGate = gate; tree.largePrepared = true;
  const session = tree.open(tree.directory()); const io: string[] = [];
  const original = fs.readFileSync.bind(fs);
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (tree.checkingPage && String(args[0]).includes('/artifacts/')) {
      const closed = [...session.journal.records.values()].some(v => (v as { name?: string }).name === 'read_artifact' && 'status' in (v as object) && (v as { status: string }).status !== 'running');
      if (!closed) io.push(String(args[0]));
    }
    return original(...args);
  });
  syncBuiltinESMExports(); t.after(() => { t.mock.restoreAll(); syncBuiltinESMExports(); });
  await submit(session);
  const saved = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([id, value]) => parseCall(id.slice(5), value));
  const page = saved.find(c => c.name === 'read_artifact');
  assert.equal(page?.error?.code, 'forbidden'); assert.equal(page?.evidence, undefined);
  const prepared = saved.find(c => c.name === 'resource')?.prepared as { preparedRef: string };
  assert.ok(prepared.preparedRef);
  assert.deepEqual(tree.pageQuestions, gate === 'operation' ? ['read_artifact'] : ['read_artifact', 'resource']);
  assert.equal(io.some(file => file.endsWith(`${digestOf(report)}.json`)), false);
  assert.equal(io.some(file => file.endsWith(`${prepared.preparedRef}.json`)), gate === 'resource');
});

test('send schema admits exactly one lower-case p1 in send mode', () => {
  const spec = COORDINATION_TOOLS.get('conversation_message')!;
  const valid = `p1.${'a'.repeat(64)}`;
  for (const [mode, artifactRef] of [['ask', valid], ['send', [valid]], ['send', 'a'.repeat(64)], ['send', ' '], ['send', null]]) {
    assert.throws(() => prepareArguments(spec, JSON.stringify({ mode, artifactRef, content: 'x', conversationId: 'main' })), fail('invalid-arguments'));
  }
});
