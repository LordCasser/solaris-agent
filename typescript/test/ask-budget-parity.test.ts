/** Ask budget parity with the shared wire estimate.

    `core/model/request.ts` freezes `contextBudget.estimatedInputTokens` with
    `estimateInputTokens`, and compaction judges a round with the same function.
    The ask used to count its own JSON instead: the frozen record keeps whole
    stored history messages, whose `turnId`/`index`/`responseRef` and internal
    `blocks`/`toolCalls` key the wire never sends, so the same target history
    was estimated larger there and an ask could refuse a window its own
    conversation accepted. These tests pin the ask gate to that one estimate,
    and to the verdicts it must keep: an over-window ask is still refused, and
    a model without a declared window refuses nothing. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { exceedsContext } from '../src/core/conversation/delegation/message.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider, ProviderModel } from '../src/definitions/provider.js';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelEvent, ModelMessage, ModelPayload, ModelRequest, ModelTool, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
/** The channel's declared output reservation, which the fixture freezes too. */
const RESERVED = 256;
/** The asking conversation's window; only the target's window varies. */
const WIDE = 8192;
/** Question long enough that the ask record outgrows the target's own round. */
const QUESTION = 'Which host owns the record, and when was it last verified? '.repeat(120);
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 1,
  maxChildren: 1,
  targets: { probe: { model: 'prov/small', instructions: CHILD_MARKER, end: END_SCHEMA } },
};

type Recorded = Record<string, unknown>;

/** One model entry whose declared window is this test's only variable. */
function modelWindow(contextTokens: number): ProviderModel {
  return { id: 'text', contextTokens, maxOutputTokens: 512 };
}

/** The stored message an ask freezes: its own fields plus the identity it keeps. */
function stored(message: ModelMessage, identity: Recorded): ModelMessage {
  return { ...message, ...identity };
}

/** One ask record over a referenced answer, a tool call and a receipt, with tools.

    The referenced assistant answers are stored whole, so the record carries the
    identity the wire drops; `blocks` and `toolCalls` are the internal names.
    The reasoning block survives to the wire as `reasoning_content`, the text
    block does not. */
function askRecord(): FrozenRequest {
  const tools: ModelTool[] = [
    { name: 'fetch', description: 'Read the material.', parameters: { type: 'object', properties: { q: { type: 'string' } } } },
  ];
  const messages: ModelMessage[] = [
    { role: 'system', content: 'Guard fence plus the target instructions.' },
    { role: 'user', content: 'find it' },
    stored({
      role: 'assistant', content: 'the nested answer',
      blocks: [{ type: 'text', text: 'the nested answer' }, { type: 'reasoning', text: 'why the answer holds' }],
    }, { turnId: 'turn-1', index: 2, requestId: 'req-1', responseRef: 'ref-1', createdAt: '2026-01-01T00:00:00.000Z' }),
    stored({
      role: 'assistant', content: '',
      toolCalls: [{ id: 'call-1', name: 'fetch', arguments: '{"q":"material"}' }],
      blocks: [{ type: 'reasoning', text: 'pick the source' }],
    }, { turnId: 'turn-2', index: 3, requestId: 'req-2', responseRef: 'ref-2', createdAt: '2026-01-01T00:00:01.000Z' }),
    { role: 'tool', content: 'material', callId: 'call-1' },
  ];
  return {
    model: 'prov/text', wireModel: 'text', maxOutputTokens: RESERVED,
    origin: 'interactive-turn', purpose: 'ask', owner: { submissionId: 'r1' },
    messages, tools, frozenAt: '2026-01-01T00:00:00.000Z',
  };
}

/** The byte count the ask computed locally before this change, kept only to
    show that it overstates the same input; the ask no longer has this path. */
function localEstimate(payload: ModelPayload): number {
  const serialized = JSON.stringify({ messages: payload.messages, ...(payload.tools === undefined ? {} : { tools: payload.tools }) });
  return Math.ceil(Buffer.byteLength(serialized, 'utf8') / 3);
}

test('the ask gate estimates exactly like the shared wire estimate', () => {
  const record = askRecord();
  const threshold = estimateInputTokens(record) + record.maxOutputTokens;
  // The gate refuses at the shared estimate plus its own reservation, and not
  // one token earlier: the ask's estimate is that same estimate.
  assert.equal(exceedsContext(record, modelWindow(threshold)), true);
  assert.equal(exceedsContext(record, modelWindow(threshold + 1)), false);
  // The same window the removed local count refused.
  const local = localEstimate(record) + record.maxOutputTokens;
  assert.ok(local > threshold, 'the local count must overstate this record');
  assert.equal(exceedsContext(record, modelWindow(local)), false);
});

test('a model that declares no window imposes no ask budget', () => {
  const record = askRecord();
  const undeclared = { ...modelWindow(1), contextTokens: undefined as unknown as number };
  assert.equal(exceedsContext(record, undeclared), false);
});

type Step = ModelEvent | ((request: ModelRequest) => ModelEvent);

/** One conversation's scripted stream lane, consumed in order. */
class Lane implements ProviderProtocol {
  private readonly steps: Step[];

  constructor(steps: readonly Step[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    yield typeof step === 'function' ? step(request) : step;
  }
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Router implements ProviderProtocol {
  readonly sent: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, ProviderProtocol>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.sent.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [name, lane] of this.lanes) {
      if (marker.includes(name)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

/** The newest child id from the caller's own committed create receipts. */
function newestChild(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    try {
      const parsed: unknown = JSON.parse(message.content);
      if (typeof parsed === 'object' && parsed !== null && typeof (parsed as Recorded).conversationId === 'string') {
        found = (parsed as Recorded).conversationId as string;
      }
    } catch { /* a receipt that is not JSON is not a create receipt. */ }
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

/** One ask request `purpose="ask"` from this session's own journal. */
function frozenAsk(dataDir: string, sessionId: string): Recorded {
  const text = readFileSync(join(dataDir, CHANNEL, `${sessionId}.jsonl`), 'utf8');
  for (const line of text.trimEnd().split('\n')) {
    const row = JSON.parse(line) as { changes: { id: string; value: Recorded }[] };
    for (const change of row.changes) {
      if (change.id.startsWith('request:') && change.value.purpose === 'ask') return change.value;
    }
  }
  throw new Error('no ask request in the journal');
}

type Run = {
  /** The ask record the request freeze committed, read back from the journal. */
  readonly frozen: Recorded;
  /** The ask request the protocol received; absent when the ask was refused. */
  readonly sent: ModelRequest | undefined;
  /** The `conversation_message` receipt content, exactly as the model read it. */
  readonly receipt: string;
};

/** Create a child, wait for it, then ask it over its closed snapshot.

    The asking conversation keeps the wide `text` window; the target answers
    under `small`, whose window this test varies. The ask is judged against the
    target's window, so the question — which only the ask carries — decides
    whether the ask itself fits. */
async function askRun(contextTokens: number, question: string, skill?: string): Promise<Run> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-ask-budget-'));
  const skills = join(dataDir, 'skills');
  if (skill !== undefined) {
    mkdirSync(join(skills, 'doc'), { recursive: true });
    writeFileSync(join(skills, 'doc', 'SKILL.md'), skill, 'utf8');
  }
  const parent = new Lane([
    toolResult(['conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'source material' })]),
    toolResult(['conversation_observe', '{"wait": true}']),
    request => toolResult(['conversation_message', JSON.stringify({ mode: 'ask', conversationId: newestChild(request), content: question })]),
    textResult('done'),
  ]);
  const child = new Lane([toolResult(['end', '{"answer": "nested"}']), textResult('the nested answer')]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const sessionId = randomUUID();
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: CHANNEL, version: '1', model: 'prov/text', instructions: PARENT_MARKER, sampling: { maxOutputTokens: RESERVED }, delegation: DELEGATION,
      ...(skill === undefined ? {} : { configuration: { knowledge: { directory: skills, ids: ['doc'] } } }),
    })],
    providers: [{
      id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [modelWindow(WIDE), { ...modelWindow(contextTokens), id: 'small' }],
    }],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  });
  try {
    const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
    if (skill !== undefined) session.configure({ knowledge: ['doc'] }, { branchId: session.configuration().branchId! });
    assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
    const receipt = session.messages({ limit: 200 }).messages
      .find(message => message.role === 'tool' && message.name === 'conversation_message');
    assert.ok(receipt !== undefined, 'no conversation_message receipt');
    const sent = protocol.sent.find(request => request.payload.messages.some(message => message.content.includes('Answer this inquiry only')));
    return { frozen: frozenAsk(dataDir, sessionId), sent, receipt: receipt.content };
  } finally {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  }
}

test('an ask the local byte count would have refused is still sampled', { timeout: 10000 }, async () => {
  const baseline = await askRun(WIDE, QUESTION);
  const ask = baseline.sent;
  assert.ok(ask !== undefined, 'the baseline ask must be sampled');
  const estimate = estimateInputTokens(ask.payload);
  // The frozen budget basis is that same estimate, not a second reading of it.
  assert.equal((baseline.frozen.contextBudget as Recorded).estimatedInputTokens, estimate);
  const reserved = baseline.frozen.maxOutputTokens as number;
  // A window one token above the shared estimate plus the reservation: the
  // removed local count overruns it, the shared estimate does not.
  const window = estimate + reserved + 1;
  const rerun = await askRun(window, QUESTION);
  const sampled = rerun.sent;
  assert.ok(sampled !== undefined, 'the ask must still reach the provider');
  assert.equal(estimateInputTokens(sampled.payload), estimate, 'the same records must estimate the same');
  assert.ok(localEstimate(sampled.payload) + reserved >= window, 'the local count must overrun this window');
  assert.deepEqual(JSON.parse(rerun.receipt) as Recorded, { answer: 'the nested answer' });
});

test('an ask over the declared window still ends as context-budget', { timeout: 10000 }, async () => {
  const baseline = await askRun(WIDE, QUESTION);
  const ask = baseline.sent;
  assert.ok(ask !== undefined, 'the baseline ask must be sampled');
  const estimate = estimateInputTokens(ask.payload);
  // One token under the ask's own estimate. The target's own round is far
  // smaller, so the window refuses this ask and nothing else in the run.
  const refused = await askRun(estimate - 1, QUESTION);
  assert.equal(refused.sent, undefined, 'a refused ask must not reach the provider');
  assert.equal((refused.frozen.contextBudget as Recorded).estimatedInputTokens, estimate);
  assert.match(refused.receipt, /^context-budget/);
});

test('a selected skill can make only the ask exceed the target window', { timeout: 10000 }, async () => {
  const baseline = await askRun(WIDE, QUESTION);
  assert.ok(baseline.sent);
  const window = estimateInputTokens(baseline.sent.payload) + (baseline.frozen.maxOutputTokens as number) + 1;
  const skill = 'selected-skill-text';
  const fitted = await askRun(WIDE, QUESTION, skill);
  assert.ok(fitted.sent);
  assert.ok(fitted.sent.payload.messages.some(message => message.content === `skill:doc\n${skill}`));
  const estimate = estimateInputTokens(fitted.sent.payload);
  const refused = await askRun(window, QUESTION, skill);
  assert.equal(refused.sent, undefined);
  assert.equal((refused.frozen.contextBudget as Recorded).estimatedInputTokens, estimate);
  assert.match(refused.receipt, /^context-budget/);
});
