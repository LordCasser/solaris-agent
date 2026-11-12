/** Workflow commit recheck: `ctx.save`/`ctx.finish` re-read stop, deadline and execute authority.

    A local success must not advance the flow once the surrounding decision
    already settled it, so both commit points recheck three things before any
    checkpoint write: the input is not settled (`invalid-workflow-call`), its
    deadline has not passed (`deadline`), and the *current* execute authority
    still allows the work (denied → `forbidden`; undecidable → the driver maps
    `authorization-unavailable` to a blocked checkpoint, not a failed flow).
    These tests pin all three against a real session, plus the normal path. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { LoopChannel, LoopChannelInput } from '../src/definitions/loopChannel.js';
import type { WorkflowChannel, WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3600000;

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

/** One committed instant we can move: the loop round takes its deadline from the clock. */
class FakeClock implements Clock {
  private current = Date.parse(START);

  now(): string {
    return new Date(this.current).toISOString();
  }

  /** The round timer is irrelevant here: no test fires it. */
  callLater(_milliseconds: number, _callback: () => void): Timer {
    return { cancel: () => undefined };
  }

  at(instant: string): void {
    this.current = Date.parse(instant);
  }
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

function workflowChannel(advance: WorkflowChannelInput['advance']): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => JSON.parse(content) as unknown,
    advance,
  });
}

function loopChannel(advance: LoopChannelInput['advance']): LoopChannel {
  return defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    // A deadline belongs to a loop round; a plain workflow channel rejects it.
    limits: { timeoutMs: 60000 },
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ question: content }),
    advance,
  });
}

function opened(t: TestContext, dataDir: string, protocol: ProviderProtocol, authorize: Authorize, channel: WorkflowChannel | LoopChannel): { server: AgentServer; session: Session } {
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(() => server.close());
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, session };
}

function linesOf(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, session.channel.name, `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

/** The `saved` map of the newest committed checkpoint revision. */
function savedNow(dataDir: string, session: Session): Record<string, unknown> {
  return (values(linesOf(dataDir, session), 'workflow').at(-1)?.saved ?? {}) as Record<string, unknown>;
}

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recheck-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

/** Record every execute query so a commit-time recheck is observable. */
function tracker(authorize: Authorize): { accesses: Access[]; decide: Authorize } {
  const accesses: Access[] = [];
  const decide: Authorize = access => {
    accesses.push(access);
    return authorize(access);
  };
  return { accesses, decide };
}

const executesOf = (accesses: Access[]): number => accesses.filter(access => access.action === 'execute').length;

test('a revoked execute authority refuses ctx.save and writes no checkpoint', async t => {
  let revoked = false;
  const dataDir = tempDir(t);
  const { accesses, decide } = tracker(access => access.action !== 'execute' || !revoked);
  const channel = workflowChannel((_progress: WorkflowProgress, ctx) => {
    revoked = true;
    assert.throws(() => ctx.save({ phase: 1 }), (error: unknown) => isCode(error, 'forbidden'));
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), decide, channel);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'workflow-no-progress' });
  // 撤权后的提交确实问询了当前 execute 授权,并且没有落下任何检查点事实。
  assert.ok(executesOf(accesses) >= 1);
  assert.deepEqual(savedNow(dataDir, session), {});
});

test('an undecidable execute authority blocks the input on ctx.save, never completes it', async t => {
  const dataDir = tempDir(t);
  const channel = workflowChannel((_progress, ctx) => {
    ctx.save({ phase: 1 });
    // 授权不明时提交必须抛出:走到这里说明复查缺失,立即终止而不是无限推进。
    assert.fail('save must not commit under an undecidable authority');
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), access => (access.action === 'execute' ? undefined : true), channel);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(session.view().status, 'blocked');
  assert.deepEqual(savedNow(dataDir, session), {});
});

test('an undecidable execute authority blocks the input on ctx.finish, never completes it', async t => {
  const dataDir = tempDir(t);
  const channel = workflowChannel((_progress, ctx) => {
    ctx.finish({ done: true });
    assert.fail('finish must not commit under an undecidable authority');
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), access => (access.action === 'execute' ? undefined : true), channel);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual(values(linesOf(dataDir, session), 'input:r1').at(-1)?.status, 'blocked');
});

test('a passed deadline refuses both ctx.save and ctx.finish and closes the round as deadline', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const fake = new FakeClock();
  const previous = useClock(fake);
  t.after(() => useClock(previous));
  const dataDir = tempDir(t);
  const channel = loopChannel(async (_progress, ctx) => {
    started.resolve();
    await gate.promise;
    // 期限越界后先复查 save;finish 的拒绝原样交给驱动,成为本轮终态。
    assert.throws(() => ctx.save({ phase: 1 }), (error: unknown) => isCode(error, 'deadline'));
    ctx.finish({ done: true });
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), () => true, channel);
  const submission = await session.submit('r1', 'daily');
  await started.promise;
  // 期限在阶段进行中越界:本轮之后的任何提交都不再被允许。
  fake.at('2026-01-01T10:05:00.000Z');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });
  assert.deepEqual(savedNow(dataDir, session), {});
});

test('a live authority and an unexpired deadline keep save and finishing working', async t => {
  const dataDir = tempDir(t);
  const { accesses, decide } = tracker(() => true);
  const channel = workflowChannel((_progress, ctx) => {
    ctx.save({ phase: 1 });
    ctx.finish({ done: true });
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), decide, channel);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { done: true } });
  assert.deepEqual(savedNow(dataDir, session), { '1': { phase: 1 } });
  assert.ok(executesOf(accesses) >= 2);
});

test('a stopped input refuses save and finish on the handle it left behind', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const dataDir = tempDir(t);
  let held: Parameters<WorkflowChannelInput['advance']>[1] | undefined;
  const channel = workflowChannel(async (_progress, ctx) => {
    held = ctx;
    started.resolve();
    await gate.promise;
    // 停止决定已提交:句柄仍开着,但输入已定局,提交点必须先拒绝。
    assert.throws(() => ctx.save({ late: true }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    assert.throws(() => ctx.finish({ late: true }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
  });
  const { session } = opened(t, dataDir, new ScriptedProtocol([]), () => true, channel);
  const submission = await session.submit('r1', '{}');
  await started.promise;
  const cancelling = session.cancel();
  gate.resolve();
  assert.deepEqual(await cancelling, { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  const context = held as NonNullable<typeof held>;
  assert.throws(() => context.save({ late: true }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
  assert.throws(() => context.finish({ late: true }), (error: unknown) => isCode(error, 'invalid-workflow-call'));
  assert.deepEqual(savedNow(dataDir, session), {});
});
