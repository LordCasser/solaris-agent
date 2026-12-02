/** Real-subprocess SIGKILL crash-recovery verification across Layers 1, 2, 3, 4, and 5. */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineProfile, defineTool, ServiceError } from '../src/index.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

const CHILD_SCRIPT = join(import.meta.dirname, 'fixtures', 'sigkill-worker.js');

async function runAndSigkill(mode: string, dataDir: string, sessionId: string): Promise<string> {
  return await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [CHILD_SCRIPT, mode, dataDir, sessionId], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', chunk => {
      stdout += chunk.toString('utf8');
      if (stdout.includes('READY:')) {
        child.kill('SIGKILL');
      }
    });
    child.stderr.on('data', chunk => {
      stderr += chunk.toString('utf8');
    });
    child.on('error', reject);
    child.on('exit', (_code, signal) => {
      if (signal !== 'SIGKILL') {
        reject(new Error(`Expected SIGKILL, got signal=${String(signal)} stdout=${stdout} stderr=${stderr}`));
        return;
      }
      resolve(stdout.trim());
    });
  });
}

function findCommitSeqs(journalPath: string, keyPrefixOrExact: string, exact = true): number[] {
  const lines = readFileSync(journalPath, 'utf8').trim().split('\n').filter(Boolean);
  const seqs: number[] = [];
  for (const line of lines) {
    const row = JSON.parse(line) as { seq?: number; changes?: Array<{ id: string }> };
    if (typeof row.seq !== 'number' || !Array.isArray(row.changes)) continue;
    if (row.changes.some(c => (exact ? c.id === keyPrefixOrExact : c.id.startsWith(keyPrefixOrExact)))) {
      seqs.push(row.seq);
    }
  }
  return seqs;
}

test('SIGKILL mid-tool execution + deleted .index/ recovers cleanly without re-executing non-idempotent tool (Layer 1)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-l1-');
  await runAndSigkill('mid-tool', dataDir, 'crash-l1');

  // Delete derived index/ sidecar to force pure journal dense replay recovery!
  rmSync(join(dataDir, 'sessions', 'crash-l1', 'index'), { recursive: true, force: true });

  let reexecuted = 0;
  const sideEffectTool = defineTool({
    name: 'charge_card',
    description: 'Non-idempotent payment.',
    parameters: { type: 'object', properties: {} },
    idempotent: false,
    execute: () => {
      reexecuted += 1;
      return { charged: true };
    },
  });

  const protocol = new MockProtocol([{ text: 'after-recovery-ok', stop: 'stop' }]);
  const profile = defineProfile({
    id: 'main',
    instructions: 'Crash test.',
    models: { default: 'prov/fast' },
    tools: ['charge_card'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [sideEffectTool],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-l1');
  const report = await session.recover();
  assert.equal(report.settledCalls, 1);
  assert.deepEqual(report.recoveredConversations, ['main']);
  assert.equal(reexecuted, 0, 'non-idempotent tool MUST NOT be re-executed on recover()');

  const callFact = session.toolFacts('main')[0]!;
  assert.equal(callFact.status, 'failed');
  assert.equal(callFact.error?.code, 'interrupted-unknown');

  // Tool pair is closed cleanly and subsequent turn succeeds
  await session.submit('continue after crash');
  await session.whenIdle();
  assert.equal(session.turns('main').at(-1)?.status, 'completed');
  await session.close();
});

test('SIGKILL after tool_approval pending persists interaction durably across restart and settles offline expiry (Layer 5)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-l5-');
  const out = await runAndSigkill('pending-approval', dataDir, 'crash-l5');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  // Wait for the short 120ms approvalTimeoutMs to expire while offline!
  await new Promise(r => setTimeout(r, 180));

  let executed = 0;
  const risky = defineTool({
    name: 'risky_op',
    description: 'Requires approval.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'always',
    execute: () => {
      executed += 1;
      return { ok: true };
    },
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Approval crash test.',
    models: { default: 'prov/fast' },
    tools: ['risky_op'],
    humanInteraction: { approvalTimeoutMs: 120 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [risky],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-l5');
  const report = await session.recover();
  assert.equal(report.expiredInteractions, 1);
  assert.equal(session.interactions.get(interactionId)?.status, 'expired');
  assert.equal(executed, 0);

  // Late resolve after offline expiry throws 409 interaction-already-settled
  await assert.rejects(
    session.interactions.resolve(interactionId, { approved: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'interaction-already-settled' && e.status === 409,
  );
  await session.close();
});

test('SIGKILL during unexpired ask_user -> recover() -> interactions.resolve() resumes Turn to completion (P0-11, P0-12)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-ask-');
  const out = await runAndSigkill('pending-ask-unexpired', dataDir, 'crash-ask');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  // P0-11: interaction:<id> and call:<ref> (with interactionId) MUST be committed in ONE atomic commitSeq!
  const journalPath = join(dataDir, 'sessions', 'crash-ask', 'journal.jsonl');
  const interSeqs = findCommitSeqs(journalPath, `interaction:${interactionId}`);
  const callSeqs = findCommitSeqs(journalPath, 'call:', false);
  assert.equal(interSeqs.length, 1);
  assert.ok(callSeqs.includes(interSeqs[0]!), 'call:<ref>.interactionId must share commitSeq with interaction:<id>');

  let sawAnswer = false;
  const protocol = new MockProtocol(req => {
    const toolMsg = req.payload.messages.find(m => m.role === 'tool' && m.content.includes('cobalt-blue'));
    sawAnswer = toolMsg !== undefined;
    return { text: 'Color chosen: cobalt-blue', stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Ask crash test.',
    models: { default: 'prov/fast' },
    humanInteraction: { allowAskUser: true, askTimeoutMs: 30_000 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-ask');
  const report = await session.recover();
  assert.equal(report.pendingInteractions, 1);
  assert.equal(report.expiredInteractions, 0);
  assert.equal(session.conversations.foreground().phase(), 'SuspendedWait');

  // Resolving the surviving pending interaction resumes the crashed Turn cleanly!
  await session.interactions.resolve(interactionId, { answer: 'cobalt-blue' });
  await session.whenIdle();

  assert.equal(sawAnswer, true);
  assert.equal(session.conversations.foreground().record().lifecycle, 'idle');
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'Color chosen: cobalt-blue');
  }
  await session.close();
});

test('SIGKILL during unexpired tool_approval -> recover() -> approve executes tool & completes Turn (P0-12)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-appr-ok-');
  const out = await runAndSigkill('pending-approval-unexpired', dataDir, 'crash-appr-ok');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  let executed = 0;
  const risky = defineTool({
    name: 'risky_op',
    description: 'Requires approval.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'always',
    execute: () => {
      executed += 1;
      return { ok: true, execCount: executed };
    },
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Approval crash test.',
    models: { default: 'prov/fast' },
    tools: ['risky_op'],
    humanInteraction: { approvalTimeoutMs: 30_000 },
  });

  const protocol = new MockProtocol(req => {
    const toolMsg = req.payload.messages.find(m => m.role === 'tool' && m.content.includes('"execCount":1'));
    assert.ok(toolMsg !== undefined, 'approved tool output must reach follow-up model call');
    return { text: 'approved-and-done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [risky],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-appr-ok');
  const report = await session.recover();
  assert.equal(report.pendingInteractions, 1);
  assert.equal(executed, 0);

  await session.interactions.resolve(interactionId, { approved: true });
  await session.whenIdle();

  assert.equal(executed, 1);
  assert.equal(session.conversations.foreground().record().lifecycle, 'idle');
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'approved-and-done');
  }
  await session.close();
});

test('SIGKILL during unexpired tool_approval -> recover() -> deny skips execution & completes Turn (P0-12)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-appr-deny-');
  const out = await runAndSigkill('pending-approval-unexpired', dataDir, 'crash-appr-deny');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  let executed = 0;
  const risky = defineTool({
    name: 'risky_op',
    description: 'Requires approval.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'always',
    execute: () => {
      executed += 1;
      return { ok: true };
    },
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Approval crash test.',
    models: { default: 'prov/fast' },
    tools: ['risky_op'],
    humanInteraction: { approvalTimeoutMs: 30_000 },
  });

  const protocol = new MockProtocol(req => {
    const toolMsg = req.payload.messages.find(m => m.role === 'tool' && m.content.includes('denied-after-restart'));
    assert.ok(toolMsg !== undefined, 'denial receipt must reach model');
    return { text: 'acknowledged-denial', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [risky],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-appr-deny');
  const report = await session.recover();
  assert.equal(report.pendingInteractions, 1);

  await session.interactions.resolve(interactionId, { approved: false, reason: 'denied-after-restart' });
  await session.whenIdle();

  assert.equal(executed, 0);
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'acknowledged-denial');
  }
  await session.close();
});

test('SIGKILL during unexpired tool_approval -> recover() -> re-armed online timer expires without executing tool & finishes Turn (P0-12)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-appr-timer-');
  const out = await runAndSigkill('pending-approval-short', dataDir, 'crash-appr-timer');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  let executed = 0;
  const risky = defineTool({
    name: 'risky_op',
    description: 'Requires approval.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'always',
    execute: () => {
      executed += 1;
      return { ok: true };
    },
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Approval crash test.',
    models: { default: 'prov/fast' },
    tools: ['risky_op'],
    humanInteraction: { approvalTimeoutMs: 550 },
  });

  const protocol = new MockProtocol(req => {
    const toolMsg = req.payload.messages.find(m => m.role === 'tool' && m.content.includes('approval_timed_out'));
    assert.ok(toolMsg !== undefined, 'online timeout receipt must reach model');
    return { text: 'handled-timeout', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [risky],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-appr-timer');
  const report = await session.recover();
  assert.equal(report.pendingInteractions, 1);
  assert.equal(report.expiredInteractions, 0);

  // Wait for the re-armed timer to fire naturally and drive the Turn to completion!
  await session.whenIdle();

  assert.equal(executed, 0);
  assert.equal(session.interactions.get(interactionId)?.status, 'expired');
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'handled-timeout');
  }
  await session.close();
});

test('SIGKILL right after Directive + reparent preserves single-batch idempotency & reparented topology (P0-8, Layer 1)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-dir-');
  const out = await runAndSigkill('directive-and-reparent', dataDir, 'crash-dir');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const turnId = match[1]!;

  // Verify directive idempotency record and turn record share the EXACT same commitSeq!
  const journalPath = join(dataDir, 'sessions', 'crash-dir', 'journal.jsonl');
  const idemSeqs = findCommitSeqs(journalPath, 'directive:main:idem-sigkill-1');
  const turnSeqs = findCommitSeqs(journalPath, `conv:main:turn:${turnId}`);
  assert.equal(idemSeqs.length, 1);
  assert.equal(turnSeqs[0], idemSeqs[0], 'Directive idempotency record MUST commit atomically with Turn creation');

  const rootProfile = defineProfile({
    id: 'main',
    instructions: 'Root.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['child'], maxDepth: 3, maxActiveChildren: 4 },
  });
  const childProfile = defineProfile({
    id: 'child',
    instructions: 'Child.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 4 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [rootProfile, childProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'ok', stop: 'stop' }]),
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-dir');
  await session.recover();

  // Reparented topology AND opening followUp message survived SIGKILL atomically (P0-A)!
  assert.equal(session.conversations.get('c2')?.record().parentId, 'main');
  assert.equal(session.conversations.get('c2')?.record().depth, 1);
  assert.equal(
    session.messages().items.some(m => m.role === 'user' && m.content === 'atomic-turn'),
    true,
    'opening Directive message MUST be persisted in the same atomic batch as Turn creation',
  );

  // Retrying the same requestId replays the original result with ZERO duplicate turns!
  const replayed = await session.directive('followUp', [{ type: 'message', content: 'atomic-turn' }], {
    requestId: 'idem-sigkill-1',
  });
  assert.equal(replayed.replayed, true);
  assert.equal(replayed.turnId, turnId);
  assert.equal(session.turns('main').length, 1);
  await session.close();
});

test('SIGKILL after active-turn queued followUp preserves message durably & drains cleanly on replay or resume (P0-A)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-queued-');
  await runAndSigkill('queued-followup', dataDir, 'crash-queued');

  const blocker = defineTool({
    name: 'slow_block',
    description: 'Blocks Turn 1.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  let sawCriticalMsg = false;
  const protocol = new MockProtocol(req => {
    if (req.payload.messages.some(m => m.role === 'user' && m.content === 'CRITICAL_TURN_2_MSG')) {
      sawCriticalMsg = true;
      return { text: 'processed-critical-turn-2', stop: 'stop' };
    }
    return { text: 'unexpected', stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Queued followup crash test.',
    models: { default: 'prov/fast' },
    tools: ['slow_block'],
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blocker],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-queued');
  const report = await session.recover();
  assert.equal(report.settledCalls, 1);
  // v0.12.0: compatible `recover()` aligns across languages to drain durable queued followUps on idle conversations.
  await session.whenIdle();
  assert.equal(session.conversations.foreground().record().lifecycle, 'idle');

  // Replaying the exact accepted requestId returns the original receipt idempotently with zero duplicate turns.
  const replayed = await session.directive('followUp', [{ type: 'message', content: 'CRITICAL_TURN_2_MSG' }], {
    requestId: 'req-queued-2',
  });
  assert.equal(replayed.replayed, true);
  await session.whenIdle();

  assert.equal(sawCriticalMsg, true, 'durably queued followUp MUST survive SIGKILL and execute cleanly on recover');
  assert.equal(session.turns('main').length, 2, 'replay must not launch a duplicate Turn 3');
  const lastTurn = session.turns('main').at(-1);
  assert.equal(lastTurn?.status, 'completed');
  if (lastTurn?.status === 'completed') {
    assert.equal(lastTurn.output, 'processed-critical-turn-2');
  }
  await session.close();
});

test('SIGKILL in mixed batch [fast_done(succeeded Commit 2), risky_op(pending approval)] pairs BOTH tool receipts cleanly & produces safePoints (P0-C)', async t => {
  const dataDir = tempDataDir(t, 'solaris-sigkill-mixed-');
  const out = await runAndSigkill('mixed-batch-approval', dataDir, 'crash-mixed');
  const match = /READY:([a-f0-9-]+)/.exec(out);
  assert.ok(match !== null, `unexpected worker output: ${out}`);
  const interactionId = match[1]!;

  let fastReexec = 0;
  let riskyExec = 0;
  const fastDone = defineTool({
    name: 'fast_done',
    description: 'Finishes Commit 2 immediately.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      fastReexec += 1;
      return { fastPayload: 'FAST_OK_42' };
    },
  });
  const risky = defineTool({
    name: 'risky_op',
    description: 'Requires approval.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'always',
    execute: () => {
      riskyExec += 1;
      return { riskyPayload: 'RISKY_OK_99' };
    },
  });

  let sawFastReceipt = false;
  let sawRiskyReceipt = false;
  const protocol = new MockProtocol(req => {
    const tools = req.payload.messages.filter(m => m.role === 'tool');
    sawFastReceipt = tools.some(m => m.callId === 'f1' && m.content.includes('FAST_OK_42'));
    sawRiskyReceipt = tools.some(m => m.callId === 'r1' && m.content.includes('RISKY_OK_99'));
    return { text: 'mixed-recovered-perfectly', stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Mixed batch crash test.',
    models: { default: 'prov/fast' },
    tools: ['fast_done', 'risky_op'],
    toolScheduling: { maxConcurrentTools: 2 },
    humanInteraction: { approvalTimeoutMs: 30_000 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [fastDone, risky],
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.openSession('crash-mixed');
  const safePointsBefore = session.safePoints().length;
  const report = await session.recover();
  assert.equal(report.pendingInteractions, 1);
  // fast_done MUST already have its paired role:'tool' message reconstructed from Commit 2 without re-executing!
  assert.equal(fastReexec, 0);
  const rawAfterRecover = session.conversations.foreground().rawMessages();
  assert.ok(
    rawAfterRecover.some(m => m.role === 'tool' && m.callId === 'f1' && m.content.includes('FAST_OK_42')),
    'already-succeeded sibling in mixed batch MUST be paired during recover()',
  );

  await session.interactions.resolve(interactionId, { approved: true });
  await session.whenIdle();

  assert.equal(fastReexec, 0, 'fast_done MUST NOT re-execute');
  assert.equal(riskyExec, 1, 'approved risky_op MUST execute once');
  assert.equal(sawFastReceipt, true, 'model MUST see paired fast_done receipt f1');
  assert.equal(sawRiskyReceipt, true, 'model MUST see paired risky_op receipt r1');
  assert.equal(session.turns('main').at(-1)?.status, 'completed');
  assert.ok(
    session.safePoints().length > safePointsBefore,
    'completed recovered turn MUST produce a new quiescent safePoint (proving 100% tool pairing closure)',
  );
  await session.close();
});
