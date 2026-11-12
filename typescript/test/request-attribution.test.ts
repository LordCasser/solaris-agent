/** E3-TS: every frozen request carries its execution attribution.

    A frozen request records two orthogonal axes plus the business input it
    served — `origin` (which execution class sampled), `purpose` (which
    sampling role) and `owner` (`{submissionId, turnId?, conversationKey?}`).
    The cases below drive the real entry point of each writing site, read the
    committed request records, and project them through `usageView` to prove
    the two attribution groupings partition the same attempts.

    Writing sites: generation (`session/generation.ts`), interactive turn
    (`core/execution/interactive/turn.ts`), workflow investigation and direct
    request (`core/execution/workflow/{round,request}.ts`), delegated child
    round and internal ask (`core/conversation/delegation/{child,message}.ts`).
    This repository has no summary sampling yet (F10-2), so `summary` never
    appears; an ask is its own role, not a variant of `answer`. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { usageView } from '../src/core/surface/usage.js';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { WorkflowChannel, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { Journal } from '../src/storage/journal.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const NOW = '2026-01-01T00:00:00+00:00';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';

type Recorded = Record<string, unknown>;

/** Every committed frozen request of one snapshot, keyed by its reference. */
function requests(records: ReadonlyMap<string, unknown>): Map<string, Recorded> {
  const found = new Map<string, Recorded>();
  for (const [id, value] of records) {
    if (id.startsWith('request:')) found.set(id.slice('request:'.length), value as Recorded);
  }
  return found;
}

/** The one committed request whose first message contains a marker. */
function requestWith(records: ReadonlyMap<string, unknown>, marker: string): Recorded {
  const match = [...requests(records).values()].filter(request => {
    const messages = request.messages as { content: string }[];
    return messages[0]?.content.includes(marker) === true;
  });
  assert.equal(match.length, 1, `exactly one request must carry ${marker}`);
  return match[0];
}

/** Assert one request's two axes and full owner exactly. */
function assertAttribution(request: Recorded, expected: { origin: string; purpose: string; owner: Recorded }): void {
  assert.deepEqual({ origin: request.origin, purpose: request.purpose, owner: request.owner }, expected);
}

/** The one committed request a predicate selects. */
function onlyMatching(records: ReadonlyMap<string, unknown>, match: (request: Recorded) => boolean): Recorded {
  const found = [...requests(records).values()].filter(match);
  assert.equal(found.length, 1, 'exactly one request must match');
  return found[0];
}

/** The one committed turn record of one snapshot, addressed by its own turn id.

    A turn is keyed `turn:<turnId>`, so a test that knows the input rather than
    the turn id finds the record by the input it opened — and asserts there is
    exactly one, which is the shape a single turn per input produces. */
function turnRecorded(records: ReadonlyMap<string, unknown>, requestId: string): Recorded {
  const found = [...records.entries()]
    .filter(([id, value]) => id.startsWith('turn:') && (value as Recorded).requestId === requestId)
    .map(([, value]) => value as Recorded);
  assert.equal(found.length, 1, `exactly one turn must carry ${requestId}`);
  return found[0];
}

/** A private data directory removed with the test. */
function workdir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-attribution-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

// -------------------------------------------------------------- (write side)

test('a generation input freezes its own origin and the input as owner', async t => {
  const server: AgentServer = makeServer(workdir(t), new FakeProtocol({ text: 'answer' }));
  t.after(() => server.close());
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });

  // A generation input runs in no conversation, so the owner is the input alone.
  assertAttribution(requestWith(session.journal.records, 'Answer briefly.'), {
    origin: 'generation',
    purpose: 'answer',
    owner: { submissionId: 'r1' },
  });
});

test('an interactive turn freezes the turn and main conversation it ran in', async t => {
  const server: AgentServer = makeInteractiveServer(workdir(t), new FakeProtocol({ text: 'answer' }));
  t.after(() => server.close());
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });

  const turn = turnRecorded(session.journal.records, 'r1');
  assertAttribution(requestWith(session.journal.records, 'Answer each question.'), {
    origin: 'interactive-turn',
    purpose: 'answer',
    owner: { submissionId: 'r1', turnId: turn.turnId, conversationKey: 'conversation' },
  });
});

test('a workflow freezes its investigation and its direct sample differently', async t => {
  const channel: WorkflowChannel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', end: END_SCHEMA },
      direct: { model: 'prov/text', instructions: 'Direct.' },
    } },
    initial: () => ({}),
    advance: async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
      const found = await ctx.investigate('k', 'probe', 'material');
      const text = await ctx.request('q1', 'direct', 'material');
      ctx.finish({ found, text });
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'end_1', name: 'end', arguments: '{"answer":"found"}' }] },
    { text: 'direct' },
  ]);
  const server = createAgentServer({
    dataDir: workdir(t), channels: [channel], providers: [PROVIDER],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), {
    status: 'completed',
    output: { found: { answer: 'found' }, text: 'direct' },
  });

  // An investigation runs in its own conversation and turn but stays owned by
  // the admitted input: a program-created conversation is not a business input.
  const conversation = session.journal.records.get('conversation:investigation:k') as Recorded;
  assertAttribution(requestWith(session.journal.records, 'Probe.'), {
    origin: 'investigation',
    purpose: 'answer',
    owner: { submissionId: 'r1', turnId: conversation.turnId, conversationKey: 'conversation:investigation:k' },
  });
  // A direct sample runs in no conversation of its own.
  assertAttribution(requestWith(session.journal.records, 'Direct.'), {
    origin: 'investigation',
    purpose: 'answer',
    owner: { submissionId: 'r1' },
  });
});

test('a delegated child round and an internal ask freeze their own axes', async t => {
  const delegation: DelegationInput = {
    maxGeneration: 1,
    maxChildren: 4,
    targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 }, delegation,
  });
  const protocol = new Router(new Map([[PARENT_MARKER, parentLane()], [CHILD_MARKER, childLane()]]));
  const server = createAgentServer({
    dataDir: workdir(t), channels: [channel], providers: [PROVIDER],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });

  const records = session.journal.records;
  const turn = turnRecorded(records, 'r1');
  const child = [...records.entries()].find(([id]) => id.startsWith('conversation:child:'));
  assert.ok(child !== undefined, 'the child conversation record must be committed');

  // The ask request carries the target's closed history, so its first message is
  // the child's prefix too; the two axes are what tell the two samplings apart.
  const childRound = onlyMatching(records, request => request.origin === 'child-interactive');
  const ask = onlyMatching(records, request => request.purpose === 'ask');
  assertAttribution(childRound, {
    origin: 'child-interactive',
    purpose: 'answer',
    owner: { submissionId: 'r1', turnId: (child[1] as Recorded).turnId, conversationKey: child[0] },
  });
  // An ask is its own sampling role over the target's closed snapshot, owned by
  // the asking conversation's input, never by the target's own work.
  assertAttribution(ask, {
    origin: 'interactive-turn',
    purpose: 'ask',
    owner: { submissionId: 'r1', turnId: turn.turnId, conversationKey: 'conversation' },
  });
});

// --------------------------------------------------------------- (read side)

test('usage groups by origin and purpose and cold replay keeps both axes', async t => {
  const dataDir = workdir(t);
  const server = makeServer(dataDir, new FakeProtocol({ text: 'answer' }));
  t.after(() => server.close());
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });

  // The attribution is a persisted fact, not writer state: a second handle over
  // the same file reads both groupings identically.
  const reopened = new Journal(join(dataDir, 'gen', `${session.sessionId}.jsonl`));
  try {
    const view = usageView(reopened.records, reopened.seq);
    assert.deepEqual(view.byOrigin.map(group => group.origin), ['generation']);
    assert.deepEqual(view.byPurpose.map(group => group.purpose), ['answer']);
    for (const grouping of [view.byModel, view.byOrigin, view.byPurpose]) {
      assert.equal(grouping.reduce((sum, group) => sum + group.usage.attempts, 0), view.totals.attempts);
    }
  } finally {
    reopened.close();
  }

  // Two axes over one snapshot: each grouping partitions the same attempts, so
  // both sum to the totals and neither is added to the other.
  const snapshot = new Map<string, unknown>([
    ['session', { sessionId: 's1', channel: 'ch' }],
    ...attemptPair('a', 'interactive-turn', 'answer', 300),
    ...attemptPair('b', 'interactive-turn', 'ask', 150),
    ...attemptPair('c', 'generation', 'answer', 50),
  ]);
  const view = usageView(snapshot, 7);
  assert.deepEqual(view.byOrigin.map(group => [group.origin, group.usage.attempts]), [
    ['generation', 1], ['interactive-turn', 2],
  ]);
  assert.deepEqual(view.byPurpose.map(group => [group.purpose, group.usage.attempts]), [
    ['answer', 2], ['ask', 1],
  ]);
  // One model across every attempt: the model axis stays a single group, so the
  // three groupings are three views of one attempt set, not three ledgers.
  assert.deepEqual(view.byModel.map(group => [group.model, group.usage.attempts]), [['a/x', 3]]);
  assert.equal(view.totals.tokens.total, 506);
  for (const grouping of [view.byModel, view.byOrigin, view.byPurpose]) {
    assert.equal(grouping.reduce((sum, group) => sum + (group.usage.tokens.total ?? 0), 0), 506);
  }
});

/** One committed request and its confirmed attempt, reporting `input` tokens. */
function attemptPair(requestRef: string, origin: string, purpose: string, input: number): [string, unknown][] {
  return [
    [`input:${requestRef}`, { requestId: requestRef, status: 'accepted' }],
    [`request:${requestRef}`, {
      model: 'a/x', wireModel: 'x', maxOutputTokens: 16, origin, purpose,
      owner: { submissionId: requestRef }, messages: [], frozenAt: NOW,
    }],
    [`attempt:${requestRef}:1`, {
      number: 1, status: 'succeeded', usage: { input, output: 2 }, finalFields: ['input', 'output'],
    }],
  ];
}

// --------------------------------------------------------- (protocol doubles)

/** One lane step: a fixed event, or a result computed from the request it answers. */
type Step = ModelEvent | ((request: ModelRequest) => ModelEvent);

/** One result event with the given text. */
function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

/** One tool-call result event. */
function toolResult(id: string, name: string, args: string): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id, name, arguments: args }] };
}

/** The main conversation: create a child, wait for it, ask it, then finish. */
function parentLane(): Step[] {
  return [
    toolResult('call_0', 'conversation_create', '{"key":"a","target":"probe","material":"source material"}'),
    toolResult('call_1', 'conversation_observe', '{"wait":true}'),
    // The ask must name the child the create receipt returned, so its arguments
    // are read off this request's own history instead of being guessed.
    request => toolResult('call_2', 'conversation_message', JSON.stringify({
      mode: 'ask', conversationId: createdId(request), content: 'what did you find',
    })),
    textResult('done'),
  ];
}

/** The child conversation: end on its own answer, then answer the ask. */
function childLane(): Step[] {
  return [
    toolResult('call_0', 'end', '{"answer":"nested"}'),
    textResult('the answer is nested'),
  ];
}

/** The child conversation id carried by the newest create receipt in a request. */
function createdId(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed: unknown = JSON.parse(message.content);
    if (typeof parsed === 'object' && parsed !== null && typeof (parsed as Recorded).conversationId === 'string') {
      found = (parsed as Recorded).conversationId as string;
    }
  }
  assert.ok(found !== undefined, 'the caller history must carry the create receipt');
  return found;
}

/** Protocol double routing each stream to a lane by the marker in its system prefix. */
class Router implements ProviderProtocol {
  private readonly lanes: Map<string, Step[]>;

  constructor(lanes: ReadonlyMap<string, readonly Step[]>) {
    this.lanes = new Map([...lanes].map(([key, steps]) => [key, [...steps]]));
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, steps] of this.lanes) {
      if (!marker.includes(key)) continue;
      const step = steps.shift();
      assert.ok(step !== undefined, 'unexpected model request on a spent lane');
      yield typeof step === 'function' ? step(request) : step;
      return;
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}