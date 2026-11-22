/** Selected skill text shares the outbound projection with the input budget.

A 25 KiB skill on a 4096-token window is over the input allowance: the public
submit ends `context-budget` and FakeProtocol sees no request. A short skill's
frozen `estimatedInputTokens` equals `estimateOutboundTokens`. Reopening after
the directory changes still budgets the captured snapshot. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel } from '../src/index.js';
import type { Provider } from '../src/definitions/provider.js';
import { estimateOutboundTokens } from '../src/core/model/skillText.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { AgentServer, AgentServerOptions } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { FakeProtocol, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const WINDOW = 4096;
const OUTPUT = 256;
const SKILL_BYTES = 25 * 1024;
const OVER = 'S'.repeat(SKILL_BYTES);
const SHORT = 'short-skill-body';
const REPLACEMENT = 'replaced-skill-body';
const BUDGET_FAILURE = { status: 'failed', code: 'context-budget', retryable: false, calls: 0 };

type Kind = 'interactive' | 'generation' | 'workflow';
const CHANNEL = { interactive: 'chat', generation: 'gen', workflow: 'flow' } as const;
type Host = Pick<AgentServerOptions, 'authorize' | 'resolveCredential'>;
type RecordingProtocol = Pick<FakeProtocol, 'stream' | 'calls' | 'requests'>;
type WaitResult = { status: string; code?: string; retryable?: boolean };

function writeSkill(root: string, text: string): void {
  const directory = join(root, 'doc');
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, 'SKILL.md'), text, 'utf8');
}

function provider(): Provider {
  return {
    id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: WINDOW, maxOutputTokens: OUTPUT }],
  };
}

function channel(kind: Kind, skills: string) {
  const name = CHANNEL[kind];
  const configuration = { knowledge: { directory: skills, ids: ['doc'] } };
  const model = { model: 'prov/text', instructions: 'Answer briefly.', sampling: { maxOutputTokens: OUTPUT } };
  if (kind === 'workflow') return defineWorkflowChannel({
    name, version: '1', configuration, execute: { configurations: { direct: model } },
    initial: content => content,
    advance: async ({ state }, ctx) => ctx.finish(await ctx.request('sample', 'direct', String(state))),
  });
  const input = { name, version: '1', configuration, ...model };
  return kind === 'interactive' ? defineInteractiveChannel(input) : defineGenerationChannel(input);
}

function start(servers: AgentServer[], dataDir: string, kind: Kind, skills: string, protocol: RecordingProtocol, host: Partial<Host> = {}): AgentServer {
  const server = createAgentServer({
    dataDir, channels: [channel(kind, skills)], providers: [provider()],
    authorize: () => true, resolveCredential: () => 'secret', protocol, ...host,
  }) as AgentServer;
  servers.push(server);
  return server;
}

function workspace(t: TestContext, kind: Kind, body: string, host?: Partial<Host>, protocol: RecordingProtocol = new FakeProtocol({ text: 'ok' })) {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skill-budget-'));
  const skills = join(temp, 'skills');
  const dataDir = join(temp, 'data');
  const servers: AgentServer[] = [];
  t.after(async () => {
    while (servers.length > 0) await servers.pop()!.close();
    rmSync(temp, { recursive: true, force: true });
  });
  writeSkill(skills, body);
  const server = start(servers, dataDir, kind, skills, protocol, host);
  const session = server.createSession({ channel: CHANNEL[kind], sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  if (kind !== 'generation') {
    const branchId = session.configuration().branchId;
    assert.equal(typeof branchId, 'string');
    session.configure({ knowledge: ['doc'] }, { branchId });
  } else session.configure({ knowledge: ['doc'] });
  return { skills, dataDir, protocol, session, servers };
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('test timeout')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

function frozenAnswer(session: Session): { ref: string; record: FrozenRequest } {
  const found: { ref: string; record: FrozenRequest }[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('request:') || typeof value !== 'object' || value === null || !('purpose' in value)) continue;
    if (value.purpose !== 'answer') continue;
    found.push({ ref: id.slice('request:'.length), record: value as FrozenRequest });
  }
  assert.equal(found.length, 1);
  return found[0]!;
}

function sent(protocol: RecordingProtocol, marker: string): boolean {
  return protocol.requests.some(request => request.payload.messages.some(message => message.content.includes(marker)));
}

function budgetView(session: Session, protocol: RecordingProtocol, result: WaitResult) {
  const frozen = frozenAnswer(session);
  const projected = estimateOutboundTokens(session, frozen.record);
  return {
    status: result.status,
    code: result.status === 'failed' ? result.code ?? null : null,
    retryable: result.status === 'failed' ? result.retryable ?? null : null,
    calls: protocol.calls,
    estimated: session.context(frozen.ref).estimatedInputTokens,
    projected,
    bare: estimateInputTokens(frozen.record),
    sentOver: sent(protocol, OVER),
    sentReplacement: sent(protocol, REPLACEMENT),
  };
}

for (const kind of ['interactive', 'generation', 'workflow'] as const) {
  test(`${kind} 25 KiB skill is context-budget and is not sent`, async t => {
    const { protocol, session } = workspace(t, kind, OVER);
    const result = await bounded((await session.submit('r1', 'hi')).wait());
    const view = budgetView(session, protocol, result);
    assert.deepEqual(
      { status: view.status, code: view.code, retryable: view.retryable, calls: view.calls, estimated: view.estimated, sentOver: view.sentOver },
      { ...BUDGET_FAILURE, estimated: view.projected, sentOver: false },
    );
    assert.ok(view.projected >= WINDOW - OUTPUT);
  });

  test(`${kind} short skill freezes the outbound estimate`, async t => {
    const { protocol, session } = workspace(t, kind, SHORT);
    const result = await bounded((await session.submit('r1', 'hi')).wait());
    const view = budgetView(session, protocol, result);
    const sentEstimate = protocol.requests[0] === undefined ? null : estimateInputTokens(protocol.requests[0].payload);
    assert.deepEqual(
      { status: view.status, calls: view.calls, estimated: view.estimated, sent: sentEstimate, projected: view.projected },
      { status: 'completed', calls: 1, estimated: view.projected, sent: view.projected, projected: view.projected },
    );
    assert.ok(view.projected > view.bare);
    assert.ok(view.projected < WINDOW - OUTPUT);
    assert.equal(sent(protocol, SHORT), true);
  });

  test(`${kind} cold open budgets the captured snapshot, not the replaced file`, async t => {
    const { skills, dataDir, session, servers } = workspace(t, kind, OVER);
    const sessionId = session.sessionId;
    assert.equal(session.skillSnapshot.doc, OVER);
    assert.deepEqual(session.configuration().values.knowledge, ['doc']);
    writeSkill(skills, REPLACEMENT);
    await servers.pop()!.close();
    const protocol = new FakeProtocol({ text: 'ok' });
    const restored = start(servers, dataDir, kind, skills, protocol).openSession({
      channel: CHANNEL[kind], sessionId, principal: PRINCIPAL,
    }) as Session;
    assert.equal(restored.recover(), false);
    assert.equal(restored.skillSnapshot.doc, OVER);
    assert.deepEqual(restored.configuration().values.knowledge, ['doc']);
    const result = await bounded((await restored.submit('r1', 'hi')).wait());
    const view = budgetView(restored, protocol, result);
    assert.deepEqual(
      { status: view.status, code: view.code, retryable: view.retryable, calls: view.calls, estimated: view.estimated, sentOver: view.sentOver, sentReplacement: view.sentReplacement },
      { ...BUDGET_FAILURE, estimated: view.projected, sentOver: false, sentReplacement: false },
    );
    assert.ok(view.projected >= WINDOW - OUTPUT);
  });
}

test('a denied skill source wins over a budget failure', async t => {
  let active: Session | undefined;
  const { protocol, session } = workspace(t, 'interactive', OVER, {
    authorize: access => {
      const frozen = active !== undefined && [...active.journal.records.keys()].some(id => id.startsWith('request:'));
      return !(frozen && access.action === 'read' && access.sources?.includes('skill:doc'));
    },
  });
  active = session;
  const result = await bounded((await session.submit('r1', 'hi')).wait());
  assert.deepEqual(result, { status: 'failed', code: 'forbidden' });
  assert.equal(protocol.calls, 0);
  assert.equal([...session.journal.records.keys()].some(id => id.startsWith('compaction:')), false);
});

test('generation recovery budgets the frozen skill without rewriting a legacy estimate', async t => {
  let blockSkill = false;
  const { skills, dataDir, protocol, session, servers } = workspace(t, 'generation', OVER, {
    authorize: access => blockSkill && access.action === 'read' && access.sources?.includes('skill:doc') ? null : true,
    resolveCredential: () => { blockSkill = true; return 'secret'; },
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'hi')).wait()), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(protocol.calls, 0);
  const { ref, record } = frozenAnswer(session);
  assert.ok(record.contextBudget);
  const legacy = { ...record, contextBudget: { ...record.contextBudget, estimatedInputTokens: estimateInputTokens(record) } };
  session.commitChanges([{ id: `request:${ref}`, value: legacy }]);
  await servers.pop()!.close();
  writeSkill(skills, REPLACEMENT);

  const restored = start(servers, dataDir, 'generation', skills, protocol).openSession({
    channel: CHANNEL.generation, sessionId: session.sessionId, principal: PRINCIPAL,
  }) as Session;
  assert.equal(restored.recover(), true);
  const result = await bounded((await restored.submit('r1', 'hi')).wait());
  assert.deepEqual(result, { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(protocol.calls, 0);
  assert.equal(restored.context(ref).estimatedInputTokens, legacy.contextBudget.estimatedInputTokens);
  assert.deepEqual(frozenAnswer(restored), { ref, record: legacy });
});

test('a skill-triggered compaction freezes the estimates of its summary and replacement', async t => {
  const skill = 's'.repeat(3200);
  const reply = 'a'.repeat(5200);
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const protocol = new ScriptedProtocol([{ text: reply }, { text: summary }, { text: 'done' }]);
  const { session } = workspace(t, 'interactive', skill, undefined, protocol);
  assert.deepEqual(await bounded((await session.submit('r1', 'hi')).wait()), { status: 'completed', output: reply });
  assert.deepEqual(await bounded((await session.submit('r2', 'u'.repeat(3500))).wait()), { status: 'completed', output: 'done' });
  assert.equal(protocol.calls, 3);
  const spans = [...session.journal.records].filter(([id]) => id.startsWith('compaction:'));
  assert.equal(spans.length, 1);
  const { source, summary: summaryRef, replacement } = spans[0][1] as CompactionRecord;
  assert.ok(replacement);
  const original = session.journal.records.get(`request:${source}`) as FrozenRequest;
  assert.ok(estimateInputTokens(original) < WINDOW - OUTPUT);
  assert.ok(estimateOutboundTokens(session, original) >= WINDOW - OUTPUT);
  for (const [ref, sent] of [[summaryRef, protocol.requests[1]], [replacement, protocol.requests[2]]] as const) {
    const frozen = session.journal.records.get(`request:${ref}`) as FrozenRequest;
    assert.ok(sent.payload.messages.some(message => message.content === `skill:doc\n${skill}`));
    assert.ok(frozen.messages.every(message => !message.content.includes(skill)));
    assert.equal(session.context(ref).estimatedInputTokens, estimateInputTokens(sent.payload));
    assert.equal(session.context(ref).contextTokens, WINDOW);
    assert.equal(session.context(ref).reservedOutputTokens, OUTPUT);
  }
});
