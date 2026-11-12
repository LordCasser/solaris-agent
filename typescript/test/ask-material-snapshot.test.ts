/** Ask records the actual target window while attribution stays with the sender. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, defineTool } from '../src/index.js';
import { ASK_INSTRUCTION, closedHistory } from '../src/core/conversation/delegation/message.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { captureHistory, readContext, readHistory } from '../src/session/history.js';
import type { HistorySnapshot } from '../src/session/history.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const QUESTION = 'What was already established?';
function call(name: string, args: Record<string, unknown>): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] };
}
async function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([Promise.resolve(promise), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('ask snapshot test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

for (const kind of ['interactive', 'workflow', 'loop'] as const) {
  test(`${kind} ask freezes its target snapshot before reentrant append, through a closed prefix and cold replay`, async t => {
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-ask-material-'));
    const servers: ReturnType<typeof createAgentServer>[] = [];
    const active = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const sampled = Promise.withResolvers<void>();
    let session: Session;
    let basis: HistorySnapshot | undefined;
    let createReads = 0;
    let armed = false;
    let parentStep = 0;
    let childStep = 0;
    let askWire: ModelRequest | undefined;
    const protocol: ProviderProtocol = {
      async *stream(request) {
        if (request.payload.messages.at(-2)?.content === ASK_INSTRUCTION) {
          askWire = structuredClone(request);
          sampled.resolve();
          yield { type: 'result', text: 'Only the closed prefix.', stop: 'stop' };
        } else if (request.payload.messages[0].content.includes('Child probe.')) {
          if (childStep++ === 0) {
            await active.promise;
            const match = /your parent conversation ID is ([^.;\s]+)/.exec(request.payload.messages[0].content);
            assert.ok(match);
            armed = true;
            yield call('conversation_message', { mode: 'ask', conversationId: match[1], content: QUESTION });
          } else yield call('end', { answer: 'child done' });
        } else {
          const step = parentStep++;
          yield step === 0 ? call('conversation_create', { key: 'reader', target: 'reader', material: 'Ask the parent.' })
            : step === 1 ? call('fetch', {})
            : kind === 'interactive' ? { type: 'result', text: 'done', stop: 'stop' } : call('end', { answer: 'done' });
        }
      },
    };
    const delegation = { maxGeneration: 1, maxChildren: 1, targets: { reader: { model: 'prov/text', instructions: 'Child probe.', end: END } } };
    const common = {
      name: kind, version: '1', delegation,
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Parent probe.', tools: ['fetch'], end: END } } },
      initial: () => ({}),
      advance: async (_progress: unknown, ctx: import('../src/index.js').WorkflowContext) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')),
    };
    const channel = kind === 'interactive'
      ? defineInteractiveChannel({ name: kind, version: '1', model: 'prov/text', instructions: 'Parent probe.', tools: ['fetch'], delegation })
      : kind === 'workflow' ? defineWorkflowChannel(common) : defineLoopChannel({ ...common, intervalMs: 3600000 });
    const fetch = defineTool({ name: 'fetch', description: 'Future material.', sources: ['future'], parameters: { type: 'object' }, execute: async () => {
      active.resolve(); await release.promise; return 'future material';
    } });
    const sessionId = randomUUID();
    const open = (next: ProviderProtocol) => {
      const server = createAgentServer({ dataDir, channels: [channel], registeredTools: [fetch], providers: [PROVIDER], protocol: next,
        resolveCredential: () => 'secret', authorize: access => {
          if (armed && access.action === 'read' && access.tool?.name === 'conversation_create' && ++createReads === 2) {
            basis = captureHistory(session);
            session.appendBusiness([{ id: 'private:ask-reentry', value: { marker: true } }]);
          }
          return true;
        },
      }) as AgentServer;
      servers.push(server);
      return server.createSession({ channel: kind, sessionId, principal: PRINCIPAL });
    };
    t.after(async () => { release.resolve(); for (const server of servers) await bounded(server.close()); rmSync(dataDir, { recursive: true, force: true }); });
    session = open(protocol);
    const submission = await session.submit('job', 'question');
    await bounded(sampled.promise);
    const entry = [...session.journal.records].find(([id, value]) => id.startsWith('request:') && (value as FrozenRequest).purpose === 'ask');
    assert.ok(entry);
    const [key, value] = entry;
    const ask = structuredClone(value) as FrozenRequest;
    assert.ok(ask.historySource, 'ask must persist its actual target History source in its first batch');
    assert.ok(basis, 'the target History read invoked the reentrant callback');
    const source = ask.historySource;
    const targetKey = kind === 'interactive' ? 'conversation' : [...basis.records.keys()].find(id => id.startsWith('conversation:investigation:'))!;
    const target = basis.records.get(targetKey) as { conversationId: string };
    assert.deepEqual(source, { branchId: basis.branchId, head: basis.head, untilCommit: basis.untilCommit, conversationKey: targetKey, conversationId: target.conversationId });
    assert.equal(ask.historyUntilCommit, source.untilCommit);
    const first = session.journal.versions(key)[0];
    assert.deepEqual((first.value as FrozenRequest).historySource, source);
    assert.ok(source.untilCommit < first.commitSeq - 1, 'source is captured before the reentrant append, not at request birth');
    const all = readHistory(session, basis, targetKey);
    const closed = closedHistory(all);
    assert.ok(closed.length < all.length, 'the target has an open tool declaration outside the ask prefix');
    const prepared = readContext(session, basis, targetKey, closed.at(-1)!.index);
    assert.deepEqual(prepared.historySource, source, 'throughIndex does not reduce the physical source upper');
    assert.deepEqual(ask.messages, [...buildInteractiveMessages(prepared.messages), { role: 'system', content: ASK_INSTRUCTION }, { role: 'user', content: QUESTION }]);
    const child = [...session.delegation!.children.values()][0];
    assert.deepEqual(ask.owner, { submissionId: 'job', turnId: child.record.turnId, conversationKey: child.record.key });
    assert.notEqual(ask.owner.conversationKey, source.conversationKey);
    assert.equal(ask.origin, `child-${kind}`);
    assert.equal(ask.tools, undefined);
    assert.ok(askWire);
    assert.equal(JSON.stringify(askWire).includes('historySource'), false);
    assert.equal(ask.contextBudget!.estimatedInputTokens, estimateInputTokens(ask));
    if (kind === 'loop') assert.deepEqual([source.branchId, source.head], [null, null]);
    release.resolve();
    assert.equal((await bounded(submission.wait())).status, 'completed');
    await bounded(session.whenIdle());
    assert.deepEqual((session.journal.records.get(key) as FrozenRequest).historySource, source, 'future tool material does not expand the source');
    assert.ok(session.journal.versions(key).every(version => JSON.stringify((version.value as FrozenRequest).historySource) === JSON.stringify(source)));
    const path = session.journal.path;
    await bounded(servers[0].close());
    const coldProtocol: ProviderProtocol = { async *stream() { throw new Error('cold open must not dispatch'); } };
    session = open(coldProtocol);
    assert.deepEqual((session.journal.records.get(key) as FrozenRequest).historySource, source);
    // A real pre-increment row carries neither the private source nor nested
    // response references: both arrived with the same increment, so the legacy
    // shape keeps complete message bodies, blocks and pairing but no reference
    // to resolve. Commit that shape as one later revision rather than rewriting
    // the earlier rows: a message committed before it still resolves against the
    // source saved at its own physical commit, and this revision adds no
    // reference of its own for the codec to check.
    const adopted = structuredClone(session.journal.records.get(key)) as FrozenRequest;
    assert.ok(adopted.historySource, 'the writer did save the source');
    const frozenMessages = adopted.messages as unknown as Record<string, unknown>[];
    assert.ok(frozenMessages.some(message => 'responseRef' in message), 'the frozen payload really references original answers');
    const { historySource: _legacySource, ...withoutSource } = adopted;
    const legacy = {
      ...withoutSource,
      messages: frozenMessages.map(({ responseRef: _legacyRef, ...message }) => message),
    };
    session.journal.append([{ id: key, value: legacy }]);
    const bytes = readFileSync(path);
    await bounded(servers.at(-1)!.close());
    session = open(coldProtocol);
    assert.deepEqual(session.journal.records.get(key), legacy);
    assert.equal(Object.hasOwn(session.journal.records.get(key) as FrozenRequest, 'historySource'), false);
    assert.deepEqual(readFileSync(path), bytes);
  });
}
