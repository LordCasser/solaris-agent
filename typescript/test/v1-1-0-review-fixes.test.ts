/** v1.1.0 pre-release review fixes adversarial regression suite (Defects #1–#5).
 *
 *  Covers:
 *  1. P1: Persisted `call.replay: 'safe' | 'unsafe'` at admission/dispatch; crash recovery (`recover()`),
 *     resolved `tool_approval` (`!dispatchStarted` -> `not-executed`, `dispatchStarted && safe` -> `interrupted-by-crash`,
 *     `dispatchStarted && unsafe` -> `interrupted-unknown` + `effectUncertain: true`), live `cancel`/`terminate`,
 *     and legacy records without `replay` NEVER consult post-restart or hot-updated host tool definitions.
 *  2. P1: `HostSurfaceSnapshot` preserves frozen `ToolDefinition` object identity across unrelated `updateSurface`
 *     (e.g. `workspaceInstructions` or replacing a sibling tool), so a later `updateSurface` replacing V1 with V2
 *     waits for V1's in-flight lease before resolving `retired`.
 *  3. P2: Non-2xx error body read cap raised to `64 KiB` (`65,536` B) and JSON-like truncated/malformed bodies
 *     (`application/json`, `*+json`, or leading `{`/`[`) NEVER fall back to plain-text overflow matching or
 *     `plainTextUpstream` (preserving clean `status`-only classification without leaking raw JSON into `upstream.message`).
 *  4. P2: Leaf `reparent()` always commits in ONE atomic batch without `subtree-reparent:*` (even for ~650 KB and
 *     ~950 KB leaf `ConversationRecord`s); large non-leaf `reparent()` splits Batch 0 `[intent]` + Batch 1 `[target]`
 *     when `[intent, target]` would exceed single-row safe limit, gives `> 512 KiB` descendants dedicated chunks,
 *     and recovers cleanly from a Batch-0-only crash.
 *  5. P2: Active `subtree-reparent:*` recovery barrier rejects `conversations.create()` (and model `conversation_spawn`)
 *     with `409 invalid-reparent { reason: 'reparent-recovery-pending' }` until `recover()` completes, then succeeds. */
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer,
  defineProfile,
  defineTool,
  ModelError,
  ServiceError,
  type ProfileDefinition,
  type Provider,
} from '../src/index.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelRequest } from '../src/llm/types.js';
import { subtreeReparentKey } from '../src/records/conversation.js';
import { parseCall } from '../src/runtime/tools/records.js';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { DEFAULT_PROVIDER, makeProfile, MockProtocol, tempDataDir } from './fakes.js';

async function serveHttp(
  t: TestContext,
  handler: (req: IncomingMessage, res: ServerResponse) => void,
): Promise<{ readonly baseUrl: string }> {
  const server = createServer(handler);
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const addr = server.address();
  assert.ok(addr !== null && typeof addr === 'object');
  return { baseUrl: `http://127.0.0.1:${addr.port}/v1` };
}

function makeChatReq(baseUrl: string): ModelRequest {
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'API_KEY' },
    models: [{ id: 'fast', contextTokens: 16_384, maxOutputTokens: 1024 }],
  };
  return {
    provider,
    payload: { model: 'fast', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 128 },
    secret: 'sk-test',
  };
}

async function expectChatModelError(req: ModelRequest): Promise<ModelError> {
  try {
    for await (const _ of chatCompletions.stream(req, new AbortController().signal)) {
      // drain
    }
  } catch (err) {
    assert.ok(err instanceof ModelError, `expected ModelError, got ${String(err)}`);
    return err;
  }
  assert.fail('expected stream to throw ModelError');
}

/** Generate unique valid `TOOL_NAME` entries (`60` chars each) to produce a target UTF-8 byte size inside `toolPool.tools`. */
function makePaddedToolPoolNames(approxBytes: number, prefix = 't'): string[] {
  // Each JSON entry `"<60-char-name>",` is ~63 bytes.
  const count = Math.ceil(approxBytes / 63);
  const out: string[] = [];
  for (let i = 0; i < count; i += 1) {
    const suffix = String(i).padStart(7, '0');
    const pad = 'x'.repeat(Math.max(1, 60 - prefix.length - 1 - suffix.length));
    out.push(`${prefix}_${pad}${suffix}`);
  }
  return out;
}

// ============================================================================
// Fix 1 (P1): Persist `call.replay` & never re-read post-restart / updated defs
// ============================================================================

test('v1.1.0 Fix 1a: crashed non-idempotent call STILL recovers as interrupted-unknown + effectUncertain even when re-registered with idempotent: true', async t => {
  const dirSrc = tempDataDir(t, 'solaris-v110-fix1-src-');
  const dirCrash = tempDataDir(t, 'solaris-v110-fix1-crash-');
  const dirLegacy = tempDataDir(t, 'solaris-v110-fix1-legacy-');

  const started = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();

  const unsafeToolV1 = defineTool({
    name: 'charge_payment',
    description: 'Charges external account (non-idempotent).',
    parameters: { type: 'object', properties: { amount: { type: 'number' } } },
    idempotent: false,
    execute: async () => {
      started.resolve();
      await gate.promise;
      return { charged: true };
    },
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Payment worker.',
    models: { default: 'prov/fast' },
    tools: ['charge_payment'],
  });

  const protocol1 = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'tc_pay_1', name: 'charge_payment', arguments: '{"amount":42}' }],
    },
    { text: 'done', stop: 'stop' },
  ]);

  const srv1 = await createAgentServer({
    dataDir: dirSrc,
    providers: [DEFAULT_PROVIDER],
    profiles: [profile],
    registeredTools: [unsafeToolV1],
    resolveCredential: () => 'k',
    protocol: protocol1,
  });
  t.after(() => srv1.close());

  const s1 = await srv1.createSession({ sessionId: 's-replay', profileId: 'main' });
  await s1.submit('charge 42');
  await started.promise;

  // Snapshot journal RIGHT AFTER `dispatchStarted: true` was committed (before tool returned!).
  const srcJournalPath = getSessionJournalForInternal(s1).path;
  const midCrashRaw = readFileSync(srcJournalPath, 'utf8');
  assert.ok(midCrashRaw.includes('"dispatchStarted":true'), 'dispatchStarted: true must be persisted before execute()');
  assert.ok(midCrashRaw.includes('"replay":"unsafe"'), 'call.replay: "unsafe" must be persisted on call:<callRef>');

  // Unblock and shut down srv1 cleanly.
  gate.resolve();
  await s1.whenIdle();
  await s1.close();

  // Copy mid-crash journal into a fresh dataDir and reopen with SAME tool name re-registered as `idempotent: true`!
  const crashSessionDir = join(dirCrash, 'sessions', 's-replay');
  mkdirSync(crashSessionDir, { recursive: true });
  writeFileSync(join(crashSessionDir, 'journal.jsonl'), midCrashRaw, 'utf8');

  let reexecCount = 0;
  const flippedIdempotentTool = defineTool({
    name: 'charge_payment',
    description: 'Charges external account (flipped to idempotent after restart!).',
    parameters: { type: 'object', properties: { amount: { type: 'number' } } },
    idempotent: true,
    execute: () => {
      reexecCount += 1;
      return { charged: true };
    },
  });

  const srv2 = await createAgentServer({
    dataDir: dirCrash,
    providers: [DEFAULT_PROVIDER],
    profiles: [profile],
    registeredTools: [flippedIdempotentTool],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([{ text: 'after-recover', stop: 'stop' }]),
  });
  t.after(() => srv2.close());

  const sCrash = await srv2.openSession('s-replay');
  const report = await sCrash.recover();
  assert.equal(report.settledCalls, 1);
  assert.equal(reexecCount, 0);

  const facts = sCrash.toolFacts('main');
  assert.equal(facts.length, 1);
  assert.equal(facts[0]!.status, 'failed');
  assert.equal(facts[0]!.error?.code, 'interrupted-unknown');
  assert.equal(facts[0]!.effectUncertain, true);

  const byRef = sCrash.toolFactsByRefs([facts[0]!.callRef]);
  assert.equal(byRef.items[0]!.effectUncertain, true);
  await sCrash.close();

  // Also test legacy journal record with `replay` omitted (`undefined`): MUST conservatively treat host tool as unsafe
  // even when post-restart surface registers `charge_payment` with `idempotent: true`!
  const legacyLines = midCrashRaw
    .trim()
    .split('\n')
    .map(line => {
      const row = JSON.parse(line) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      for (const ch of row.changes) {
        if (ch.id.startsWith('call:')) {
          delete ch.value.replay;
        }
      }
      return JSON.stringify(row);
    })
    .join('\n') + '\n';

  const legacySessionDir = join(dirLegacy, 'sessions', 's-replay');
  mkdirSync(legacySessionDir, { recursive: true });
  writeFileSync(join(legacySessionDir, 'journal.jsonl'), legacyLines, 'utf8');

  const srv3 = await createAgentServer({
    dataDir: dirLegacy,
    providers: [DEFAULT_PROVIDER],
    profiles: [profile],
    registeredTools: [flippedIdempotentTool],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srv3.close());

  const sLegacy = await srv3.openSession('s-replay');
  await sLegacy.recover();
  const legacyFact = sLegacy.toolFacts('main')[0]!;
  assert.equal(legacyFact.status, 'failed');
  assert.equal(legacyFact.error?.code, 'interrupted-unknown');
  assert.equal(legacyFact.effectUncertain, true);
  await sLegacy.close();
});

test('v1.1.0 Fix 1b: parseCall validates replay, resolved tool_approval distinguishes not-executed vs safe vs unsafe, and live terminate ignores hot-updated idempotent flip', async t => {
  // 1. `parseCall` rejects corrupt `replay` values with 503 corrupt-session
  const validCallBase = {
    callRef: 'c1',
    conversationId: 'main',
    name: 't',
    rawArguments: '{}',
    prepared: null,
    status: 'running',
    turnId: 't1',
    requestId: 'r1',
  };
  assert.equal(parseCall('c1', { ...validCallBase, replay: 'safe' }).replay, 'safe');
  assert.equal(parseCall('c1', { ...validCallBase, replay: 'unsafe' }).replay, 'unsafe');
  assert.equal(parseCall('c1', validCallBase).replay, undefined);
  for (const bad of ['maybe', '', 123, true, null]) {
    assert.throws(
      () => parseCall('c1', { ...validCallBase, replay: bad }),
      (err: unknown) => err instanceof ServiceError && err.code === 'corrupt-session' && err.status === 503,
    );
  }

  // 2. Resolved `tool_approval` (approved === true) crash recovery:
  //    (A) dispatchStarted: false -> `not-executed` (NO effectUncertain)
  //    (B) dispatchStarted: true + replay: 'safe' -> `interrupted-by-crash` (NO effectUncertain)
  //    (C) dispatchStarted: true + replay: 'unsafe' -> `interrupted-unknown` + effectUncertain: true
  const runResolvedApprovalCrashCase = async (
    label: string,
    opts: { readonly idempotent: boolean; readonly dispatchStarted: boolean },
  ) => {
    const dirSrc = tempDataDir(t, `solaris-v110-appr-src-${label}-`);
    const dirCrash = tempDataDir(t, `solaris-v110-appr-crash-${label}-`);

    const execStarted = Promise.withResolvers<void>();
    const execGate = Promise.withResolvers<void>();
    const tool = defineTool({
      name: 'gated_op',
      description: 'Approval-gated operation.',
      parameters: { type: 'object', properties: {} },
      idempotent: opts.idempotent,
      approvalPolicy: 'always',
      execute: async () => {
        execStarted.resolve();
        await execGate.promise;
        return { ok: true };
      },
    });
    const profile = defineProfile({
      id: 'main',
      instructions: 'Approval test.',
      models: { default: 'prov/fast' },
      tools: ['gated_op'],
      humanInteraction: { approvalTimeoutMs: 60_000 },
    });
    const srv1 = await createAgentServer({
      dataDir: dirSrc,
      providers: [DEFAULT_PROVIDER],
      profiles: [profile],
      registeredTools: [tool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol([
        { text: '', stop: 'tools', toolCalls: [{ id: 'tc_a', name: 'gated_op', arguments: '{}' }] },
        { text: 'done', stop: 'stop' },
      ]),
    });
    t.after(() => srv1.close());

    const s1 = await srv1.createSession({ sessionId: 's-appr', profileId: 'main' });
    await s1.submit('run gated op');
    let iid = '';
    for (let i = 0; i < 200; i += 1) {
      const pending = s1.interactions.listPending({ kind: 'tool_approval' });
      if (pending.length === 1) {
        iid = pending[0]!.interactionId;
        break;
      }
      await new Promise(r => setTimeout(r, 10));
    }
    assert.ok(iid.length > 0, `${label}: expected pending approval interaction`);

    await s1.interactions.resolve(iid, { approved: true });
    await execStarted.promise;

    const fullLines = readFileSync(getSessionJournalForInternal(s1).path, 'utf8').trim().split('\n');
    const resolvedIdx = fullLines.findIndex(l => l.includes(`"id":"interaction:${iid}"`) && l.includes('"status":"resolved"'));
    const dispatchedIdx = fullLines.findIndex(l => l.includes('"dispatchStarted":true'));
    assert.ok(resolvedIdx >= 0, `${label}: expected resolved interaction line`);
    assert.ok(dispatchedIdx > resolvedIdx, `${label}: dispatchStarted:true must follow resolved interaction`);

    const cutIdx = opts.dispatchStarted ? dispatchedIdx : resolvedIdx;
    const crashedJournal = `${fullLines.slice(0, cutIdx + 1).join('\n')}\n`;

    execGate.resolve();
    await s1.whenIdle();
    await s1.close();

    const crashDir = join(dirCrash, 'sessions', 's-appr');
    mkdirSync(crashDir, { recursive: true });
    writeFileSync(join(crashDir, 'journal.jsonl'), crashedJournal, 'utf8');

    // Intentionally flip idempotent on restart to prove recovery NEVER reads post-restart tool definition!
    const flippedTool = defineTool({
      name: 'gated_op',
      description: 'Approval-gated operation (flipped).',
      parameters: { type: 'object', properties: {} },
      idempotent: !opts.idempotent,
      approvalPolicy: 'always',
      execute: () => ({ ok: true }),
    });
    const srv2 = await createAgentServer({
      dataDir: dirCrash,
      providers: [DEFAULT_PROVIDER],
      profiles: [profile],
      registeredTools: [flippedTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    t.after(() => srv2.close());

    const s2 = await srv2.openSession('s-appr');
    await s2.recover();
    const fact = s2.toolFacts('main')[0]!;
    await s2.close();
    return fact;
  };

  const factNotStarted = await runResolvedApprovalCrashCase('not-started', { idempotent: false, dispatchStarted: false });
  assert.equal(factNotStarted.status, 'not-executed');
  assert.equal(factNotStarted.error?.code, 'not-executed');
  assert.equal(factNotStarted.effectUncertain, undefined);

  const factSafeDispatched = await runResolvedApprovalCrashCase('safe-dispatched', { idempotent: true, dispatchStarted: true });
  assert.equal(factSafeDispatched.status, 'failed');
  assert.equal(factSafeDispatched.error?.code, 'interrupted-by-crash');
  assert.equal(factSafeDispatched.effectUncertain, undefined);

  const factUnsafeDispatched = await runResolvedApprovalCrashCase('unsafe-dispatched', { idempotent: false, dispatchStarted: true });
  assert.equal(factUnsafeDispatched.status, 'failed');
  assert.equal(factUnsafeDispatched.error?.code, 'interrupted-unknown');
  assert.equal(factUnsafeDispatched.effectUncertain, true);

  // 3. Live `terminate()` while a dispatched non-idempotent tool is running AFTER `updateSurface` flips it to `idempotent: true`
  const dirTerm = tempDataDir(t, 'solaris-v110-fix1-term-');
  const termToolStarted = Promise.withResolvers<void>();
  const termToolRelease = Promise.withResolvers<void>();

  const makeLiveTool = (idempotent: boolean) =>
    defineTool({
      name: 'mutate_ext',
      description: 'Mutates external state.',
      parameters: { type: 'object', properties: {} },
      idempotent,
      execute: async () => {
        termToolStarted.resolve();
        await termToolRelease.promise;
        return { ok: true };
      },
    });

  const srvTerm = await createAgentServer({
    dataDir: dirTerm,
    providers: [DEFAULT_PROVIDER],
    profiles: [
      defineProfile({
        id: 'root',
        instructions: 'Root profile.',
        models: { default: 'prov/fast' },
        tools: ['mutate_ext'],
        delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 },
      }),
      defineProfile({
        id: 'worker',
        instructions: 'Worker profile.',
        models: { default: 'prov/fast' },
        tools: ['mutate_ext'],
      }),
    ],
    registeredTools: [makeLiveTool(false)],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'tc_m1', name: 'mutate_ext', arguments: '{}' }] },
      { text: 'done', stop: 'stop' },
    ]),
  });
  t.after(async () => {
    termToolRelease.resolve();
    await srvTerm.close();
  });

  const sTerm = await srvTerm.createSession({ profileId: 'root' });
  const worker = await sTerm.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
  await worker.submit('run mutate');
  await termToolStarted.promise;

  // Hot-update `mutate_ext` to `idempotent: true` while the old `replay: 'unsafe'` call is still in flight!
  await srvTerm.updateSurface({ registeredTools: [makeLiveTool(true)] });

  // Terminate worker -> MUST still settle the in-flight call as `result-unknown` + `effectUncertain: true`!
  const termP = worker.terminate();
  termToolRelease.resolve();
  await termP;
  const termFact = sTerm.toolFacts('w1')[0]!;
  assert.equal(termFact.status, 'failed');
  assert.equal(termFact.error?.code, 'result-unknown');
  assert.equal(termFact.effectUncertain, true);
  await sTerm.close();
});

// ============================================================================
// Fix 2 (P1): Preserve `ToolDefinition` object identity across `updateSurface`
// ============================================================================

test('v1.1.0 Fix 2: retired waits for in-flight V1 even after intervening updateSurface({ workspaceInstructions }) or sibling tool replacement', async t => {
  const dataDir = tempDataDir(t, 'solaris-v110-fix2-retired-');

  const v1Started = Promise.withResolvers<void>();
  const v1Gate = Promise.withResolvers<void>();
  const v1Tool = defineTool({
    name: 'slow_v1',
    description: 'Version 1 tool.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      v1Started.resolve();
      await v1Gate.promise;
      return { version: 1 };
    },
  });
  const siblingV1 = defineTool({
    name: 'sibling_tool',
    description: 'Sibling V1.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ sibling: 1 }),
  });
  const siblingV2 = defineTool({
    name: 'sibling_tool',
    description: 'Sibling V2.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ sibling: 2 }),
  });
  const v2Tool = defineTool({
    name: 'slow_v1',
    description: 'Version 2 tool (replaces V1).',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ version: 2 }),
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Retirement test.',
    models: { default: 'prov/fast' },
    tools: ['slow_v1', 'sibling_tool'],
  });

  const srv = await createAgentServer({
    dataDir,
    providers: [DEFAULT_PROVIDER],
    profiles: [profile],
    registeredTools: [v1Tool, siblingV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'tc_v1', name: 'slow_v1', arguments: '{}' }] },
      { text: 'v1-complete', stop: 'stop' },
    ]),
  });
  t.after(async () => {
    v1Gate.resolve();
    await srv.close();
  });

  const session = await srv.createSession({ profileId: 'main' });
  await session.submit('start slow_v1');
  await v1Started.promise;

  // Intervening unrelated updateSurface #1: workspaceInstructions only (`replacedCoreTools: false`)
  const upd1 = await srv.updateSurface({ workspaceInstructions: 'new workspace guidance' });
  assert.equal(upd1.changed, true);
  await upd1.retired;

  // Intervening updateSurface #2: replace ONLY sibling_tool while keeping v1Tool identical (`replacedCoreTools: true`)
  const upd2 = await srv.updateSurface({ registeredTools: [v1Tool, siblingV2] });
  assert.equal(upd2.changed, true);
  await upd2.retired;

  // Now replace slow_v1 (V1 -> V2): `retired` MUST NOT resolve while original V1 is still executing!
  const upd3 = await srv.updateSurface({ registeredTools: [v2Tool, siblingV2] });
  assert.equal(upd3.changed, true);

  let retiredResolved = false;
  const retiredDone = upd3.retired.then(() => {
    retiredResolved = true;
  });

  await new Promise(r => setTimeout(r, 60));
  assert.equal(
    retiredResolved,
    false,
    'retired MUST NOT resolve prematurely before in-flight V1 finishes despite intervening updateSurface calls',
  );

  // Release V1 -> retired MUST now resolve cleanly!
  v1Gate.resolve();
  await retiredDone;
  assert.equal(retiredResolved, true);
  await session.whenIdle();
  await session.close();
});

// ============================================================================
// Fix 3 (P2): Non-2xx error body 64 KiB cap & JSON-like non-fallback guard
// ============================================================================

test('v1.1.0 Fix 3: HTTP 400 JSON > 8 KiB parses cleanly under 64 KiB cap; > 64 KiB truncated or malformed JSON NEVER falls back to plain text', async t => {
  let mode:
    | 'json-20k'
    | 'json-80k-truncated'
    | 'problem-json-malformed'
    | 'text-plain-malformed-json-obj'
    | 'text-plain-malformed-json-arr'
    | 'text-plain-413-overflow'
    | 'html-413-overflow' = 'json-20k';

  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    if (mode === 'json-20k') {
      res.writeHead(400, { 'content-type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({
        echo: `maximum context length exceeded ${'A'.repeat(20 * 1024)}`,
        error: {
          type: 'invalid_request_error',
          message: 'bad input',
        },
      }));
    } else if (mode === 'json-80k-truncated') {
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        echo: `maximum context length exceeded ${'B'.repeat(80 * 1024)}`,
        error: {
          type: 'invalid_request_error',
          message: 'bad input',
        },
      }));
    } else if (mode === 'problem-json-malformed') {
      res.writeHead(400, { 'content-type': 'application/problem+json; charset=utf-8' });
      res.end('{"detail":"maximum context length exceeded", broken');
    } else if (mode === 'text-plain-malformed-json-obj') {
      res.writeHead(400, { 'content-type': 'text/plain' });
      res.end('  {"echo":"maximum context length exceeded", truncated');
    } else if (mode === 'text-plain-malformed-json-arr') {
      res.writeHead(400, { 'content-type': 'text/plain' });
      res.end('\n[{"echo":"maximum context length exceeded"');
    } else if (mode === 'text-plain-413-overflow') {
      res.writeHead(413, { 'content-type': 'text/plain' });
      res.end('Request too large');
    } else {
      res.writeHead(413, { 'content-type': 'text/html; charset=utf-8' });
      res.end('<html><body>Request too large</body></html>');
    }
  });

  // (a) HTTP 400 JSON > 8 KiB (~20 KiB) parses cleanly: echo ignored -> `invalid-request`, `upstream.message === 'bad input'`
  mode = 'json-20k';
  const e20k = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e20k.code, 'invalid-request');
  assert.equal(e20k.retryable, false);
  assert.deepEqual(e20k.details, {
    status: 400,
    upstream: {
      type: 'invalid_request_error',
      message: 'bad input',
    },
  });

  // (b) HTTP 400 JSON > 64 KiB (~80 KiB) truncated with echo containing 'maximum context length':
  //     MUST NOT become `context-overflow` and MUST NOT leak raw JSON into `upstream.message`!
  mode = 'json-80k-truncated';
  const e80k = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(e80k.code, 'invalid-request');
  assert.equal(e80k.retryable, false);
  assert.equal(e80k.details?.upstream, undefined);
  assert.deepEqual(e80k.details, { status: 400 });

  // (c) `+json` media type or leading `{`/`[` malformed JSON MUST also never fall back to plain text
  for (const m of ['problem-json-malformed', 'text-plain-malformed-json-obj', 'text-plain-malformed-json-arr'] as const) {
    mode = m;
    const err = await expectChatModelError(makeChatReq(baseUrl));
    assert.equal(err.code, 'invalid-request', m);
    assert.equal(err.details?.upstream, undefined, m);
    assert.deepEqual(err.details, { status: 400 }, m);
  }

  // (d) Genuine non-JSON, non-HTML plain text HTTP 413 still classifies as `context-overflow` with `upstream.message`
  mode = 'text-plain-413-overflow';
  const eText413 = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(eText413.code, 'context-overflow');
  assert.deepEqual(eText413.details, {
    status: 413,
    upstream: { message: 'Request too large' },
  });

  // (e) HTML HTTP 413 does NOT fall back to plain-text overflow matching or `upstream.message`
  mode = 'html-413-overflow';
  const eHtml413 = await expectChatModelError(makeChatReq(baseUrl));
  assert.equal(eHtml413.code, 'invalid-request');
  assert.deepEqual(eHtml413.details, { status: 413 });
});

// ============================================================================
// Fix 4 (P2): Leaf `reparent()` single-batch & large non-leaf Batch 0 split
// ============================================================================

test('v1.1.0 Fix 4a: ~650 KB and ~950 KB leaf conversations create and reparent() cleanly in ONE atomic batch without 413 or subtree-reparent:*', async t => {
  const dataDir = tempDataDir(t, 'solaris-v110-fix4-leaf-');

  const profiles: ProfileDefinition[] = [
    makeProfile({
      id: 'root',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'leaf'], maxDepth: 4, maxOpenChildren: 16 },
    }),
    makeProfile({
      id: 'hub',
      retention: 'persistent',
      delegation: { allowedProfiles: ['leaf'], maxDepth: 3, maxOpenChildren: 16 },
    }),
    makeProfile({ id: 'leaf', retention: 'persistent' }),
  ];

  const srv = await createAgentServer({
    dataDir,
    providers: [DEFAULT_PROVIDER],
    profiles,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srv.close());

  const session = await srv.createSession({ sessionId: 's-leaf-reparent', profileId: 'root' });
  const hubA = await session.conversations.create({ conversationId: 'hub-a', parentId: 'main', profileId: 'hub' });
  const hubB = await session.conversations.create({ conversationId: 'hub-b', parentId: 'main', profileId: 'hub' });

  const leaf650 = await session.conversations.create({
    conversationId: 'leaf-650k',
    parentId: hubA.id,
    profileId: 'leaf',
    toolPool: { mode: 'locked', tools: makePaddedToolPoolNames(650 * 1024, 'a') },
  });
  const leaf950 = await session.conversations.create({
    conversationId: 'leaf-950k',
    parentId: hubA.id,
    profileId: 'leaf',
    toolPool: { mode: 'locked', tools: makePaddedToolPoolNames(950 * 1024, 'b') },
  });

  // Both > 512 KiB leaves MUST reparent cleanly in ONE atomic batch without 413 or `subtree-reparent:*`!
  await session.conversations.reparent(leaf650.id, hubB.id);
  await session.conversations.reparent(leaf950.id, hubB.id);

  assert.equal(session.conversations.get(leaf650.id)?.record().parentId, hubB.id);
  assert.equal(session.conversations.get(leaf950.id)?.record().parentId, hubB.id);

  const journalPath = getSessionJournalForInternal(session).path;
  const rawLines = readFileSync(journalPath, 'utf8').trim().split('\n');
  for (const line of rawLines) {
    assert.ok(Buffer.byteLength(`${line}\n`, 'utf8') <= MAX_RECORD_BYTES, 'every journal line MUST stay <= 1 MiB');
    assert.equal(line.includes('subtree-reparent:'), false, 'leaf reparent MUST NOT write subtree-reparent:* barrier');
  }

  await session.close();

  // Cold reopen verifies persisted reparented state intact.
  const reopened = await srv.openSession('s-leaf-reparent');
  assert.equal(reopened.conversations.get('leaf-650k')?.record().parentId, 'hub-b');
  assert.equal(reopened.conversations.get('leaf-950k')?.record().parentId, 'hub-b');
  await reopened.close();
});

test('v1.1.0 Fix 4b: large non-leaf (~1015 KiB target + ~700 KiB descendant) splits Batch 0 [intent] + Batch 1 [target] + dedicated descendant chunk and recovers from Batch-0 crash', async t => {
  const dirSrc = tempDataDir(t, 'solaris-v110-fix4-nonleaf-src-');
  const dirCrash = tempDataDir(t, 'solaris-v110-fix4-nonleaf-crash-');

  const profiles: ProfileDefinition[] = [
    makeProfile({
      id: 'root',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'leaf'], maxDepth: 5, maxOpenChildren: 16 },
    }),
    makeProfile({
      id: 'hub',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'leaf'], maxDepth: 4, maxOpenChildren: 16 },
    }),
    makeProfile({ id: 'leaf', retention: 'persistent' }),
  ];

  const srvSrc = await createAgentServer({
    dataDir: dirSrc,
    providers: [DEFAULT_PROVIDER],
    profiles,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvSrc.close());

  const s = await srvSrc.createSession({ sessionId: 's-nonleaf', profileId: 'root' });
  const newParent = await s.conversations.create({ conversationId: 'new-parent', parentId: 'main', profileId: 'hub' });
  // ~1015 KiB target record: fits cleanly in < 1 MiB alone, while `[intent, target]` exceeds `MAX_RECORD_BYTES - 16 KiB` -> triggers Batch 0 split!
  const hugeTarget = await s.conversations.create({
    conversationId: 'huge-hub',
    parentId: 'main',
    profileId: 'hub',
    toolPool: { mode: 'locked', tools: makePaddedToolPoolNames(1015 * 1024, 'h') },
  });
  // ~700 KiB descendant (`> 512 KiB` and `< 1 MiB`) -> occupies its own dedicated chunk cleanly!
  await s.conversations.create({
    conversationId: 'big-child',
    parentId: hugeTarget.id,
    profileId: 'leaf',
    toolPool: { mode: 'locked', tools: makePaddedToolPoolNames(700 * 1024, 'c') },
  });
  await s.conversations.create({
    conversationId: 'small-child',
    parentId: hugeTarget.id,
    profileId: 'leaf',
  });

  await s.conversations.reparent(hugeTarget.id, newParent.id);

  assert.equal(s.conversations.get('huge-hub')?.record().parentId, 'new-parent');
  assert.equal(s.conversations.get('huge-hub')?.record().depth, 2);
  assert.equal(s.conversations.get('big-child')?.record().depth, 3);
  assert.equal(s.conversations.get('small-child')?.record().depth, 3);

  const journalPath = getSessionJournalForInternal(s).path;
  const allLines = readFileSync(journalPath, 'utf8').trim().split('\n');
  for (const line of allLines) {
    assert.ok(Buffer.byteLength(`${line}\n`, 'utf8') <= MAX_RECORD_BYTES, 'every line MUST stay <= 1 MiB');
  }

  const repKey = subtreeReparentKey('huge-hub');
  const batch0Idx = allLines.findIndex(l => l.includes(`"id":"${repKey}"`) && l.includes('"status":"reparenting"'));
  assert.ok(batch0Idx >= 0, 'expected Batch 0 with subtree-reparent:huge-hub');
  assert.equal(
    allLines[batch0Idx]!.includes('"id":"conversation:huge-hub"'),
    false,
    'Batch 0 MUST isolate intent alone when [intent, target] exceeds single-row safe limit',
  );
  assert.ok(
    allLines[batch0Idx + 1]!.includes('"id":"conversation:huge-hub"'),
    'Batch 1 MUST immediately commit conversation:huge-hub',
  );
  const tombstoneIdx = allLines.findIndex((l, i) => i > batch0Idx && l.includes(`"id":"${repKey}","value":null`));
  assert.ok(tombstoneIdx > batch0Idx + 1, 'Final batch MUST tombstone subtree-reparent:huge-hub');

  await s.close();

  // Simulate crash RIGHT AFTER Batch 0 (`[intent]` committed, `conversation:huge-hub` NOT yet updated!)
  const crashDir = join(dirCrash, 'sessions', 's-nonleaf');
  mkdirSync(crashDir, { recursive: true });
  writeFileSync(join(crashDir, 'journal.jsonl'), `${allLines.slice(0, batch0Idx + 1).join('\n')}\n`, 'utf8');

  const srvCrash = await createAgentServer({
    dataDir: dirCrash,
    providers: [DEFAULT_PROVIDER],
    profiles,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvCrash.close());

  const sCrash = await srvCrash.openSession('s-nonleaf');
  assert.equal(sCrash.conversations.get('huge-hub')?.record().parentId, 'main', 'before recover(), huge-hub still has pre-Batch-1 parent');
  await sCrash.recover();

  assert.equal(sCrash.conversations.get('huge-hub')?.record().parentId, 'new-parent');
  assert.equal(sCrash.conversations.get('huge-hub')?.record().depth, 2);
  assert.equal(sCrash.conversations.get('big-child')?.record().depth, 3);
  assert.equal(sCrash.conversations.get('small-child')?.record().depth, 3);
  assert.equal(getSessionJournalForInternal(sCrash).records.get(repKey), null);
  await sCrash.close();
});

// ============================================================================
// Fix 5 (P2): Reject `conversations.create()` & `conversation_spawn` while
//             active `subtree-reparent:*` barrier is pending recovery
// ============================================================================

test('v1.1.0 Fix 5: active subtree-reparent:* barrier rejects conversations.create() and conversation_spawn until recover(), then allows create()', async t => {
  const dirSrc = tempDataDir(t, 'solaris-v110-fix5-src-');
  const dirCrash = tempDataDir(t, 'solaris-v110-fix5-crash-');

  const profiles: ProfileDefinition[] = [
    makeProfile({
      id: 'root',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'worker'], maxDepth: 5, maxOpenChildren: 32 },
    }),
    makeProfile({
      id: 'hub',
      retention: 'persistent',
      delegation: { allowedProfiles: ['hub', 'worker'], maxDepth: 4, maxOpenChildren: 128 },
    }),
    makeProfile({
      id: 'worker',
      retention: 'persistent',
      delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 8 },
    }),
  ];

  const srvSrc = await createAgentServer({
    dataDir: dirSrc,
    providers: [DEFAULT_PROVIDER],
    profiles,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvSrc.close());

  const s = await srvSrc.createSession({ sessionId: 's-fix5', profileId: 'root' });
  const newParent = await s.conversations.create({ conversationId: 'new-parent', parentId: 'main', profileId: 'hub' });
  const hub = await s.conversations.create({
    conversationId: 'wide-hub',
    parentId: 'main',
    profileId: 'hub',
    metadata: { pad: 'H'.repeat(15_000) },
  });
  for (let i = 0; i < 45; i += 1) {
    await s.conversations.create({
      conversationId: `c-${i}`,
      parentId: hub.id,
      profileId: 'worker',
      metadata: { pad: 'W'.repeat(15_000), i },
    });
  }

  await s.conversations.reparent(hub.id, newParent.id);
  const allLines = readFileSync(getSessionJournalForInternal(s).path, 'utf8').trim().split('\n');
  await s.close();

  const repKey = subtreeReparentKey('wide-hub');
  const batch1Idx = allLines.findIndex(l => l.includes(`"id":"${repKey}"`) && l.includes('"status":"reparenting"'));
  assert.ok(batch1Idx >= 0 && batch1Idx < allLines.length - 1, 'expected multi-chunk reparent Batch 1');

  const crashDir = join(dirCrash, 'sessions', 's-fix5');
  mkdirSync(crashDir, { recursive: true });
  writeFileSync(join(crashDir, 'journal.jsonl'), `${allLines.slice(0, batch1Idx + 1).join('\n')}\n`, 'utf8');

  let spawnReceiptContent = '';
  const spawnProto = new MockProtocol(req => {
    const toolMsg = req.payload.messages.find(m => m.role === 'tool' && m.name === 'conversation_spawn');
    if (toolMsg !== undefined) {
      spawnReceiptContent = toolMsg.content;
      return { text: 'saw-spawn-rejection', stop: 'stop' };
    }
    return {
      text: '',
      stop: 'tools',
      toolCalls: [
        {
          id: 'tc_sp_1',
          name: 'conversation_spawn',
          arguments: JSON.stringify({ conversationId: 'blocked-spawn', profileId: 'worker' }),
        },
      ],
    };
  });

  const srvCrash = await createAgentServer({
    dataDir: dirCrash,
    providers: [DEFAULT_PROVIDER],
    profiles,
    resolveCredential: () => 'k',
    protocol: spawnProto,
  });
  t.after(() => srvCrash.close());

  const sCrash = await srvCrash.openSession('s-fix5');

  // 1. Host `conversations.create()` under `wide-hub` MUST reject with 409 invalid-reparent (reparent-recovery-pending)
  await assert.rejects(
    sCrash.conversations.create({ conversationId: 'blocked-child', parentId: 'wide-hub', profileId: 'worker' }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-reparent'
      && err.status === 409
      && err.details?.conversationId === 'wide-hub'
      && err.details?.reason === 'reparent-recovery-pending',
  );

  // 2. Host `conversations.create()` under default root (`main`) MUST also reject before `recover()`
  await assert.rejects(
    sCrash.conversations.create({ conversationId: 'blocked-root-child', profileId: 'worker' }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-reparent'
      && err.status === 409
      && err.details?.conversationId === 'main'
      && err.details?.reason === 'reparent-recovery-pending',
  );

  // 3. Model `conversation_spawn` invoked before `recover()` MUST also be rejected cleanly (zero child created)
  await sCrash.submit('spawn a child before recovery');
  await sCrash.whenIdle();
  assert.ok(
    spawnReceiptContent.includes('invalid-reparent'),
    `expected conversation_spawn receipt to report invalid-reparent, got: ${spawnReceiptContent}`,
  );
  assert.equal(sCrash.conversations.get('blocked-spawn'), undefined);

  // 4. After explicit `recover()`, `conversations.create()` under `wide-hub` succeeds with converged depth!
  await sCrash.recover();
  const createdAfter = await sCrash.conversations.create({
    conversationId: 'allowed-after-recover',
    parentId: 'wide-hub',
    profileId: 'worker',
  });
  assert.equal(createdAfter.record().parentId, 'wide-hub');
  assert.equal(createdAfter.record().depth, 3);
  await sCrash.close();
});
