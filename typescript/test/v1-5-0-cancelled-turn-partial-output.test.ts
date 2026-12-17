/** v1.5.0 Cancelled Turn Partial Output (`TurnRecord.partialOutput`) unit & E2E acceptance suite.
 *
 *  Covers:
 *  - Unit: `PartialOutputBuffer` & `materializeTurnPartialOutput` (constants, ordering, reasoning-only,
 *    independent `64 KiB` text & `32 KiB` reasoning budgets, exact fit vs +1 overflow, strict per-kind prefix
 *    monotonicity across multi-byte UTF-8 / 4-byte emoji boundaries, unpaired UTF-16 surrogates, `\u0000`
 *    JSON-escape worst-case size safety, 64-block cap, empty buffer returns `undefined`).
 *  - Scenario 1: Single-step stream (real Anthropic SSE `thinking_delta` + `signature_delta` + `text_delta`,
 *    plus reasoning-only & >32 KiB reasoning + full text anti-starvation / zero 413) cancelled mid-stream ->
 *    `turns()` + cold `openSession().turns()` + lock-free `inspectSession().turns()` verbatim parity,
 *    deep-clone mutation isolation, lightweight `WatchEvent(turn_cancelled)` without `partialOutput`, and
 *    zero leakage into next turn outbound LLM payload or `CompactionView`.
 *  - Scenario 2: Multi-step tool loop (Step 1 committed `assistant(toolCalls)` + `tool` receipt, Step 2
 *    streaming summary cancelled) -> Step 1 intact, `partialOutput` contains ONLY Step 2 text/reasoning with
 *    exact `afterMessageIndex === 2` and O(1) `messagesPage` alignment.
 *  - Scenario 3: All exclusions (retry backoff cancel, attempt 2 pre-delta cancel, attempt 2 delta cancel
 *    retaining ONLY attempt 2, tool_call-only SSE stream cancel, `interrupt([]) -> Paused -> cancel`,
 *    `interrupt([message])` mid-stream, crash `recover()`, and 0-delta cancel).
 *  - Scenario 4: `conversations.terminate()` on actively streaming child conversation preserves `partialOutput`.
 *  - Scenario 5: `stagedEvents` materialization advancing `afterMessageIndex`, `forkSession` inheritance,
 *    `rewind` active-branch hiding vs old frozen branch `turns({ branchId })` retention, `CompactionView`
 *    isolation, `SESSION_SCHEMA_VERSION = 7`, and `implementationHash` v7 invariance. */
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  MAX_PARTIAL_OUTPUT_BLOCKS,
  MAX_PARTIAL_OUTPUT_REASONING_BYTES,
  MAX_PARTIAL_OUTPUT_TEXT_BYTES,
  ModelError,
  RUNTIME_EVENT_KINDS,
  SESSION_SCHEMA_VERSION,
  WATCH_EVENT_TYPES,
  anthropicMessages,
  chatCompletions,
  createAgentServer,
  defineProfile,
  defineTool,
  type ModelEvent,
  type Provider,
  type TurnListEntry,
  type TurnPartialOutput,
  type WatchEvent,
} from '../src/index.js';
import { CLOSE_CHUNK_BUDGET_BYTES } from '../src/records/conversation.js';
import {
  PartialOutputBuffer,
  materializeTurnPartialOutput,
} from '../src/records/partialOutput.js';
import { canPersist, serializedInnerJsonBytes } from '../src/util/json.js';
import { MockProtocol, makeProfile, makeTestServer, tempDataDir } from './fakes.js';

function deferred(): { readonly promise: Promise<void>; readonly resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>(r => { resolve = r; });
  return { promise, resolve };
}

async function waitForAbort(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>(resolve => {
    signal.addEventListener('abort', () => resolve(), { once: true });
  });
}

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

async function collectWatchUntil(
  stream: AsyncIterableIterator<WatchEvent>,
  predicate: (ev: WatchEvent, all: readonly WatchEvent[]) => boolean,
): Promise<WatchEvent[]> {
  const events: WatchEvent[] = [];
  for await (const ev of stream) {
    events.push(ev);
    if (predicate(ev, events)) break;
  }
  return events;
}

function assertCancelledEntry(
  entry: TurnListEntry | undefined,
): asserts entry is Extract<TurnListEntry, { status: 'cancelled' }> {
  assert.ok(entry !== undefined, 'expected turn entry to exist');
  assert.equal(entry.status, 'cancelled');
}

// ============================================================================
// Unit Tests: PartialOutputBuffer & materializeTurnPartialOutput
// ============================================================================

test('v1.5.0 Unit: public constants & empty buffer behavior', () => {
  assert.equal(MAX_PARTIAL_OUTPUT_TEXT_BYTES, 65_536);
  assert.equal(MAX_PARTIAL_OUTPUT_REASONING_BYTES, 32_768);
  assert.equal(MAX_PARTIAL_OUTPUT_BLOCKS, 64);

  const empty = new PartialOutputBuffer('req-empty', 1);
  assert.equal(empty.finalize(), undefined);

  empty.push('text', 0, '');
  empty.push('reasoning', 0, '');
  assert.equal(empty.finalize(), undefined);
});

test('v1.5.0 Unit: ordering, same-block merging, reasoning-only text==="", and materializeTurnPartialOutput', () => {
  const buf = new PartialOutputBuffer('req-mix', 2);
  buf.push('reasoning', 0, 'step 1 ');
  buf.push('reasoning', 0, 'step 2');
  buf.push('text', 1, 'hello ');
  buf.push('text', 1, 'world');
  buf.push('reasoning', 2, 'recheck');
  buf.push('text', 3, '!');

  const draft = buf.finalize();
  assert.ok(draft !== undefined);
  assert.deepEqual(draft, {
    text: 'hello world!',
    blocks: [
      { type: 'reasoning', text: 'step 1 step 2' },
      { type: 'text', text: 'hello world' },
      { type: 'reasoning', text: 'recheck' },
      { type: 'text', text: '!' },
    ],
    requestRef: 'req-mix',
    attempt: 2,
    truncated: false,
  });
  for (const b of draft.blocks) {
    assert.deepEqual(Object.keys(b).sort(), ['text', 'type']);
  }

  const reasoningOnly = new PartialOutputBuffer('req-r', 1);
  reasoningOnly.push('reasoning', 0, 'deep thought');
  const rDraft = reasoningOnly.finalize();
  assert.ok(rDraft !== undefined);
  assert.equal(rDraft.text, '');
  assert.deepEqual(rDraft.blocks, [{ type: 'reasoning', text: 'deep thought' }]);
  assert.equal(rDraft.truncated, false);

  const matNull = materializeTurnPartialOutput(rDraft, 0);
  assert.equal(matNull.afterMessageIndex, null);
  const matIdx = materializeTurnPartialOutput(draft, 5);
  assert.equal(matIdx.afterMessageIndex, 4);
  assert.notEqual(matIdx.blocks, draft.blocks);
});

test('v1.5.0 Unit: independent 64 KiB text & 32 KiB reasoning caps + exact fit vs +1 overflow', () => {
  // Exact fit keeps truncated === false
  const exact = new PartialOutputBuffer('req-exact', 1);
  exact.push('reasoning', 0, 'r'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES));
  exact.push('text', 1, 't'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));
  const exactDraft = exact.finalize()!;
  assert.equal(exactDraft.truncated, false);
  assert.equal(serializedInnerJsonBytes(exactDraft.blocks[0]!.text), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
  assert.equal(serializedInnerJsonBytes(exactDraft.text), MAX_PARTIAL_OUTPUT_TEXT_BYTES);

  // One extra byte flips truncated === true
  exact.push('text', 1, 'x');
  const overDraft = exact.finalize()!;
  assert.equal(overDraft.truncated, true);
  assert.equal(serializedInnerJsonBytes(overDraft.text), MAX_PARTIAL_OUTPUT_TEXT_BYTES);

  // Oversized reasoning (>32 KiB) MUST NOT starve text (64 KiB independent budget)
  const indep = new PartialOutputBuffer('req-indep', 1);
  indep.push('reasoning', 0, 'R'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES + 10_000));
  indep.push('text', 1, 'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));
  const indepDraft = indep.finalize()!;
  assert.equal(indepDraft.truncated, true);
  assert.equal(indepDraft.blocks.length, 2);
  assert.equal(serializedInnerJsonBytes(indepDraft.blocks[0]!.text), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
  assert.equal(indepDraft.blocks[1]!.text, 'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));
  assert.equal(indepDraft.text, 'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));
});

test('v1.5.0 Unit: strict per-kind prefix monotonicity across multi-byte UTF-8 / emoji boundaries', () => {
  for (const [kind, cap] of [
    ['text', MAX_PARTIAL_OUTPUT_TEXT_BYTES],
    ['reasoning', MAX_PARTIAL_OUTPUT_REASONING_BYTES],
  ] as const) {
    const buf = new PartialOutputBuffer('req-mono', 1);
    // Fill to cap - 2 bytes so a 4-byte emoji cannot fit
    const prefix = 'a'.repeat(cap - 2);
    buf.push(kind, 0, prefix);
    assert.equal(buf.finalize()!.truncated, false);

    // 4-byte emoji overflows remaining 2 bytes -> exhausted[kind] = true, truncated = true, prefix unchanged
    buf.push(kind, 0, '😀');
    // Subsequent 1-byte ASCII MUST be dropped (strict prefix monotonicity!)
    buf.push(kind, 0, 'Z');
    buf.push(kind, 1, 'Y');

    // Meanwhile the OTHER kind still has its full independent budget!
    const other = kind === 'text' ? 'reasoning' : 'text';
    buf.push(other, 2, 'other-ok-中😀');

    const draft = buf.finalize()!;
    assert.equal(draft.truncated, true);
    assert.equal(draft.blocks.length, 2);
    assert.equal(draft.blocks[0]!.type, kind);
    assert.equal(draft.blocks[0]!.text, prefix);
    assert.equal(draft.blocks[0]!.text.endsWith('Z'), false);
    assert.equal(draft.blocks[1]!.type, other);
    assert.equal(draft.blocks[1]!.text, 'other-ok-中😀');
  }

  // Multi-byte split mid-chunk retains exact valid UTF-8 code-point prefix
  const mid = new PartialOutputBuffer('req-mid', 1);
  mid.push('text', 0, 'a'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES - 5));
  // Remaining 5 bytes: '中' (3 bytes) fits, '😀' (4 bytes) does not -> retains '中' only
  mid.push('text', 0, '中😀b');
  mid.push('text', 0, 'c');
  const midDraft = mid.finalize()!;
  assert.equal(midDraft.truncated, true);
  assert.equal(midDraft.text.endsWith('中'), true);
  assert.equal(serializedInnerJsonBytes(midDraft.text), MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2);
});

test('v1.5.0 Unit: unpaired UTF-16 surrogates, \\u0000 JSON-escape worst-case bound, and 64-block cap', () => {
  // Unpaired surrogates are sanitized via U+FFFD and safely persistable
  const sur = new PartialOutputBuffer('req-sur', 1);
  sur.push('text', 0, 'hi\uD800world\uDFFF!');
  const surDraft = sur.finalize()!;
  assert.equal(surDraft.text, 'hi\uFFFDworld\uFFFD!');
  assert.equal(canPersist(surDraft), true);
  assert.equal(surDraft.truncated, false);

  // \u0000 worst-case JSON expansion (1 UTF-8 byte -> 6 serialized JSON bytes "\\u0000")
  const nul = new PartialOutputBuffer('req-nul', 1);
  nul.push('text', 0, '\u0000'.repeat(20_000));
  nul.push('reasoning', 1, '\u0000'.repeat(20_000));
  const nulDraft = nul.finalize()!;
  assert.equal(nulDraft.truncated, true);
  assert.ok(serializedInnerJsonBytes(nulDraft.text) <= MAX_PARTIAL_OUTPUT_TEXT_BYTES);
  assert.equal(nulDraft.text.length, Math.floor(MAX_PARTIAL_OUTPUT_TEXT_BYTES / 6));
  assert.ok(serializedInnerJsonBytes(nulDraft.blocks[1]!.text) <= MAX_PARTIAL_OUTPUT_REASONING_BYTES);
  assert.equal(nulDraft.blocks[1]!.text.length, Math.floor(MAX_PARTIAL_OUTPUT_REASONING_BYTES / 6));
  const fullRecordBytes = Buffer.byteLength(
    JSON.stringify(materializeTurnPartialOutput(nulDraft, 1)),
    'utf8',
  );
  assert.ok(fullRecordBytes < 200 * 1024, `expected worst-case partialOutput < 200 KiB, got ${fullRecordBytes}`);

  // 64-block cap
  const blk = new PartialOutputBuffer('req-blk', 1);
  for (let i = 0; i < MAX_PARTIAL_OUTPUT_BLOCKS; i += 1) {
    blk.push(i % 2 === 0 ? 'reasoning' : 'text', i, `b${i}`);
  }
  assert.equal(blk.finalize()!.truncated, false);
  assert.equal(blk.finalize()!.blocks.length, MAX_PARTIAL_OUTPUT_BLOCKS);

  blk.push('text', MAX_PARTIAL_OUTPUT_BLOCKS, 'overflow-block');
  const blkDraft = blk.finalize()!;
  assert.equal(blkDraft.truncated, true);
  assert.equal(blkDraft.blocks.length, MAX_PARTIAL_OUTPUT_BLOCKS);
  assert.equal(blkDraft.text.includes('overflow-block'), false);
});

// ============================================================================
// Scenario 1: Single-step stream (Anthropic wire signature stripping, reasoning-only,
//             >32 KiB reasoning + text, watch/cold/inspector parity, zero context leakage)
// ============================================================================

test('v1.5.0 Scenario 1a: real Anthropic SSE reasoning+signature+text cancelled mid-stream -> parity, isolation, lightweight watch, zero context/compaction leakage', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s1a-');
  const sawFirstText = deferred();
  const capturedPayloads: Array<Record<string, unknown>> = [];
  let compactionUnitIds: string[] = [];
  let reqCount = 0;

  const { baseUrl } = await serveHttp(t, (req, res) => {
    reqCount += 1;
    const callIdx = reqCount;
    const chunks: Buffer[] = [];
    req.on('data', c => chunks.push(c as Buffer));
    req.on('end', () => {
      capturedPayloads.push(JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>);
      res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
      if (callIdx === 1) {
        // Emit thinking + signature + text, then hang open until client cancels
        res.write(
          'event: message_start\n'
          + `data: ${JSON.stringify({ type: 'message_start', message: { id: 'm1', usage: { input_tokens: 15, output_tokens: 0 } } })}\n\n`
          + 'event: content_block_start\n'
          + `data: ${JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } })}\n\n`
          + 'event: content_block_delta\n'
          + `data: ${JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'Secret reasoning draft.' } })}\n\n`
          + 'event: content_block_delta\n'
          + `data: ${JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'SIG_WIRE_SECRET_DO_NOT_LEAK' } })}\n\n`
          + 'event: content_block_stop\n'
          + `data: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`
          + 'event: content_block_start\n'
          + `data: ${JSON.stringify({ type: 'content_block_start', index: 1, content_block: { type: 'text', text: '' } })}\n\n`
          + 'event: content_block_delta\n'
          + `data: ${JSON.stringify({ type: 'content_block_delta', index: 1, delta: { type: 'text_delta', text: 'Visible half-written ' } })}\n\n`
          + 'event: content_block_delta\n'
          + `data: ${JSON.stringify({ type: 'content_block_delta', index: 1, delta: { type: 'text_delta', text: 'answer line 1.' } })}\n\n`,
        );
        // Keep response open until aborted
        req.on('close', () => {
          if (!res.writableEnded) res.end();
        });
        return;
      }

      // Subsequent calls (Turn 2 normal reply or Compaction plan JSON)
      const bodyStr = JSON.stringify(capturedPayloads[capturedPayloads.length - 1]);
      const isCompaction = bodyStr.includes('compaction') || capturedPayloads[capturedPayloads.length - 1]?.output_config !== undefined;
      const replyText = isCompaction
        ? JSON.stringify({
            spans: compactionUnitIds.length >= 2
              ? [
                  { action: 'compact', startUnitId: compactionUnitIds[0]!, endUnitId: compactionUnitIds[0]!, summary: 'Short summary.', preservedRefs: null },
                  { action: 'keep', startUnitId: compactionUnitIds[1]!, endUnitId: compactionUnitIds[compactionUnitIds.length - 1]!, summary: null, preservedRefs: null },
                ]
              : [
                  { action: 'compact', startUnitId: compactionUnitIds[0] ?? 'u_1', endUnitId: compactionUnitIds[0] ?? 'u_1', summary: 'Short summary.', preservedRefs: null },
                ],
          })
        : 'Clean second turn reply.';
      res.write(
        'event: message_start\n'
        + `data: ${JSON.stringify({ type: 'message_start', message: { id: `m${callIdx}`, usage: { input_tokens: 20, output_tokens: 0 } } })}\n\n`
        + 'event: content_block_start\n'
        + `data: ${JSON.stringify({ type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } })}\n\n`
        + 'event: content_block_delta\n'
        + `data: ${JSON.stringify({ type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: replyText } })}\n\n`
        + 'event: content_block_stop\n'
        + `data: ${JSON.stringify({ type: 'content_block_stop', index: 0 })}\n\n`
        + 'event: message_delta\n'
        + `data: ${JSON.stringify({ type: 'message_delta', delta: { stop_reason: 'end_turn' }, usage: { output_tokens: 10 } })}\n\n`
        + 'event: message_stop\n'
        + `data: ${JSON.stringify({ type: 'message_stop' })}\n\n`,
      );
      res.end();
    });
  });

  const provider: Provider = {
    id: 'anth',
    type: 'anthropic-messages',
    baseUrl,
    auth: { scheme: 'x-api-key', credentialRef: 'ANTH_KEY' },
    models: [{ id: 'sonnet', contextTokens: 65_536, maxOutputTokens: 2048, reasoningEfforts: ['low', 'medium', 'high'] }],
  };
  const profile = defineProfile({
    id: 'main',
    instructions: 'Helpful assistant.',
    models: { default: 'anth/sonnet', allowed: ['anth/sonnet'], defaultEffort: 'medium' },
  });

  const server = await createAgentServer({
    dataDir,
    providers: [provider],
    profiles: [profile],
    resolveCredential: () => 'secret-anth',
    protocol: anthropicMessages,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const watch = session.watch();
  const observedDeltas: Array<Extract<WatchEvent, { type: 'delta' }>> = [];
  const watchDone = collectWatchUntil(watch, ev => {
    if (ev.type === 'delta') {
      observedDeltas.push(ev);
      if (ev.kind === 'text' && ev.text.includes('answer line 1.')) {
        sawFirstText.resolve();
      }
    }
    return ev.type === 'turn_cancelled';
  });

  const submitted = await session.conversations.foreground().submit(
    `Write a long response. ${'context-padding '.repeat(40)}`,
  );
  await sawFirstText.promise;

  await session.directive('cancel', []);
  await session.whenIdle();

  const watched = await watchDone;
  await watch.return();

  // Verify WatchEvent(turn_cancelled) stays lightweight without `partialOutput`
  const cancelledEvent = watched.find(e => e.type === 'turn_cancelled');
  assert.ok(cancelledEvent !== undefined);
  assert.equal('partialOutput' in cancelledEvent, false);
  assert.ok(observedDeltas.length >= 2);
  const deltaReqRef = observedDeltas[0]!.requestRef;
  const deltaAttempt = observedDeltas[0]!.attempt;

  // Verify session.turns() & conv.turns()
  const expectedPartial: TurnPartialOutput = {
    text: 'Visible half-written answer line 1.',
    blocks: [
      { type: 'reasoning', text: 'Secret reasoning draft.' },
      { type: 'text', text: 'Visible half-written answer line 1.' },
    ],
    requestRef: deltaReqRef,
    attempt: deltaAttempt,
    afterMessageIndex: 0,
    truncated: false,
  };

  const liveTurns = session.turns();
  assert.equal(liveTurns.length, 1);
  assertCancelledEntry(liveTurns[0]);
  assert.equal(liveTurns[0].turnId, submitted.turnId);
  assert.deepEqual(liveTurns[0].partialOutput, expectedPartial);
  // Strictly strip all wire signature / reasoning private keys
  for (const blk of liveTurns[0].partialOutput!.blocks) {
    assert.deepEqual(Object.keys(blk).sort(), ['text', 'type']);
  }

  // Deep-clone mutation isolation
  (liveTurns[0].partialOutput!.blocks as Array<{ type: string; text: string }>)[0]!.text = 'MUTATED';
  (liveTurns[0].partialOutput!.blocks as Array<{ type: string; text: string }>).push({ type: 'text', text: 'EXTRA' });
  const freshLiveTurns = session.conversations.foreground().turns();
  assertCancelledEntry(freshLiveTurns[0]);
  assert.deepEqual(freshLiveTurns[0].partialOutput, expectedPartial);

  // Zero fake messages in conv:<cid>:msg:*
  const page = session.messagesPage();
  assert.equal(page.totalMessages, 1);
  assert.equal(page.items[0]!.role, 'user');
  assert.equal(page.items[0]!.index, 0);

  // Lock-free inspectSession parity
  const inspector = await server.inspectSession(sid);
  try {
    const inspectedTurns = inspector.turns();
    assertCancelledEntry(inspectedTurns[0]);
    assert.deepEqual(inspectedTurns[0].partialOutput, expectedPartial);
  } finally {
    inspector.close();
  }

  // Cold reopen parity
  await session.close();
  const reopened = await server.openSession(sid);
  const coldTurns = reopened.turns();
  assertCancelledEntry(coldTurns[0]);
  assert.deepEqual(coldTurns[0].partialOutput, expectedPartial);

  // Next turn outbound LLM payload MUST NOT include cancelled partial output!
  await reopened.conversations.foreground().submit('Second question.');
  await reopened.whenIdle();
  assert.ok(capturedPayloads.length >= 2);
  const secondOutboundJson = JSON.stringify(capturedPayloads[1]);
  assert.equal(secondOutboundJson.includes('Visible half-written'), false);
  assert.equal(secondOutboundJson.includes('Secret reasoning draft'), false);
  assert.equal(secondOutboundJson.includes('SIG_WIRE_SECRET'), false);

  // CompactionView / ContextUnits MUST NOT include cancelled partial output (even after running compaction)!
  compactionUnitIds = reopened.context().closedUnits.map(u => u.unitId);
  const compactRes = await reopened.conversations.foreground().compact();
  assert.equal(compactRes.compacted, true, `expected compaction to commit, got ${JSON.stringify(compactRes)}`);
  assert.ok(capturedPayloads.length >= 3, 'expected compaction model request to have been sent');
  for (const payload of capturedPayloads.slice(1)) {
    const json = JSON.stringify(payload);
    assert.equal(json.includes('Visible half-written'), false);
    assert.equal(json.includes('Secret reasoning draft'), false);
    assert.equal(json.includes('SIG_WIRE_SECRET'), false);
  }
  const ctxView = reopened.context();
  const ctxJson = JSON.stringify(ctxView);
  assert.equal(ctxJson.includes('Visible half-written'), false);
  assert.equal(ctxJson.includes('Secret reasoning draft'), false);
  const compView = reopened.conversations.foreground().activeCompactionView();
  assert.ok(compView !== null);
  assert.equal(JSON.stringify(compView).includes('Visible half-written'), false);
  assert.equal(JSON.stringify(compView).includes('Secret reasoning draft'), false);

  await reopened.close();
});

test('v1.5.0 Scenario 1b: reasoning-only cancel (text==="") & >32 KiB reasoning does not starve text and avoids 413', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s1b-');
  const sawReasoningOnly = deferred();
  const sawOverReasoningAndText = deferred();
  let call = 0;

  const protocol = new MockProtocol((_req, signal) => {
    call += 1;
    const idx = call;
    return (async function* (): AsyncGenerator<ModelEvent> {
      if (idx === 1) {
        yield { type: 'delta', kind: 'reasoning', text: 'Only thinking so far...' };
        sawReasoningOnly.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      // Call 2: >32 KiB reasoning followed by visible text
      yield { type: 'delta', kind: 'reasoning', text: 'R'.repeat(40_000) };
      yield { type: 'delta', kind: 'text', text: 'Full visible answer after long thinking.' };
      sawOverReasoningAndText.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol);
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });

  // Turn 1: reasoning-only cancel
  await session.conversations.foreground().submit('Think deeply.');
  await sawReasoningOnly.promise;
  await session.directive('cancel', []);
  await session.whenIdle();

  // Turn 2: >32 KiB reasoning + text cancel
  await session.conversations.foreground().submit('Think very deeply then speak.');
  await sawOverReasoningAndText.promise;
  await session.directive('cancel', []);
  await session.whenIdle();

  const turns = session.turns();
  assert.equal(turns.length, 2);

  assertCancelledEntry(turns[0]);
  assert.equal(turns[0].partialOutput?.text, '');
  assert.deepEqual(turns[0].partialOutput?.blocks, [{ type: 'reasoning', text: 'Only thinking so far...' }]);
  assert.equal(turns[0].partialOutput?.truncated, false);
  assert.equal(turns[0].partialOutput?.afterMessageIndex, 0);

  assertCancelledEntry(turns[1]);
  assert.ok(turns[1].partialOutput !== undefined);
  assert.equal(turns[1].partialOutput.truncated, true);
  assert.equal(turns[1].partialOutput.blocks.length, 2);
  assert.equal(turns[1].partialOutput.blocks[0]!.type, 'reasoning');
  assert.equal(
    serializedInnerJsonBytes(turns[1].partialOutput.blocks[0]!.text),
    MAX_PARTIAL_OUTPUT_REASONING_BYTES,
  );
  assert.equal(turns[1].partialOutput.blocks[1]!.type, 'text');
  assert.equal(turns[1].partialOutput.blocks[1]!.text, 'Full visible answer after long thinking.');
  assert.equal(turns[1].partialOutput.text, 'Full visible answer after long thinking.');
  assert.equal(turns[1].partialOutput.afterMessageIndex, 1);

  await session.close();
});

// ============================================================================
// Scenario 2: Multi-step tool loop — Step 1 committed, Step 2 cancelled mid-stream
// ============================================================================

test('v1.5.0 Scenario 2: multi-step tool loop preserves Step 1 messages & tool facts and anchors Step 2 partialOutput at afterMessageIndex===2', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s2-');
  const sawStep2Delta = deferred();
  let call = 0;

  const lookupTool = defineTool({
    name: 'lookup_data',
    description: 'Lookup test data',
    parameters: { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] },
    execute: args => ({ result: `value-for-${String((args as { key?: unknown }).key)}` }),
  });

  const protocol = new MockProtocol((_req, signal) => {
    call += 1;
    const idx = call;
    return (async function* (): AsyncGenerator<ModelEvent> {
      if (idx === 1) {
        yield { type: 'delta', kind: 'text', text: 'Step 1 preface before tool call.' };
        yield {
          type: 'result',
          text: 'Step 1 preface before tool call.',
          blocks: [{ type: 'text', text: 'Step 1 preface before tool call.' }],
          stop: 'tools',
          toolCalls: [{ id: 'tc-1', name: 'lookup_data', arguments: '{"key":"alpha"}' }],
          usage: { input: 20, output: 10 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      // Step 2: stream reasoning + text summary then hang until cancelled
      yield { type: 'delta', kind: 'reasoning', text: 'Analyzing lookup result.' };
      yield { type: 'delta', kind: 'text', text: 'Step 2 partial summary...' };
      sawStep2Delta.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [makeProfile({ tools: ['lookup_data'] })],
    registeredTools: [lookupTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.conversations.foreground().submit('Lookup alpha and summarize.');
  await sawStep2Delta.promise;
  await session.directive('cancel', []);
  await session.whenIdle();

  // Verify Step 1 messages (0: user, 1: assistant(toolCalls), 2: tool) intact
  const fullPage = session.messagesPage({ mode: 'latest', limit: 10 });
  assert.equal(fullPage.totalMessages, 3);
  assert.deepEqual(
    fullPage.items.map(m => [m.index, m.role]),
    [[0, 'user'], [1, 'assistant'], [2, 'tool']],
  );
  assert.equal(fullPage.items[1]!.content, 'Step 1 preface before tool call.');
  assert.equal(fullPage.items[1]!.toolCalls?.length, 1);
  assert.equal(fullPage.items[2]!.name, 'lookup_data');
  assert.ok(fullPage.items[2]!.content.includes('value-for-alpha'));

  // Verify Step 2 partialOutput contains ONLY Step 2 content with afterMessageIndex === 2
  const turns = session.turns();
  assert.equal(turns.length, 1);
  assertCancelledEntry(turns[0]);
  assert.ok(turns[0].partialOutput !== undefined);
  assert.equal(turns[0].partialOutput.text, 'Step 2 partial summary...');
  assert.deepEqual(turns[0].partialOutput.blocks, [
    { type: 'reasoning', text: 'Analyzing lookup result.' },
    { type: 'text', text: 'Step 2 partial summary...' },
  ]);
  assert.equal(turns[0].partialOutput.attempt, 1);
  assert.equal(turns[0].partialOutput.afterMessageIndex, 2);
  assert.equal(turns[0].partialOutput.truncated, false);
  assert.equal(turns[0].partialOutput.text.includes('Step 1 preface'), false);

  // Verify O(1) messagesPage alignment around afterMessageIndex
  const anchor = turns[0].partialOutput.afterMessageIndex!;
  const aroundPage = session.messagesPage({ mode: 'around', index: anchor, before: 1, after: 0 });
  assert.ok(aroundPage.items.some(m => m.index === anchor && m.role === 'tool'));

  await session.close();
});

// ============================================================================
// Scenario 3: Exclusions (retry backoff, attempt 2, tool-call-only, interrupt,
//             crash recover, 0-delta cancel)
// ============================================================================

test('v1.5.0 Scenario 3a: retryable failure discards attempt:1 draft during backoff, attempt:2 pre-delta omits, attempt:2 delta retains ONLY attempt:2', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s3a-');
  const inBackoff = deferred();
  const inAttempt2PreDelta = deferred();
  const inAttempt2WithDelta = deferred();
  let mode: 'backoff-cancel' | 'attempt2-pre-delta' | 'attempt2-with-delta' = 'backoff-cancel';
  let attemptInTurn = 0;

  const protocol = new MockProtocol((_req, signal) => {
    attemptInTurn += 1;
    const att = attemptInTurn;
    const currentMode = mode;
    return (async function* (): AsyncGenerator<ModelEvent> {
      if (att === 1) {
        yield { type: 'delta', kind: 'text', text: 'STALE_ATTEMPT_1_DRAFT' };
        throw new ModelError('transport', true, 503);
      }
      if (currentMode === 'attempt2-pre-delta') {
        inAttempt2PreDelta.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      // attempt2-with-delta
      yield { type: 'delta', kind: 'text', text: 'FRESH_ATTEMPT_2_DRAFT' };
      inAttempt2WithDelta.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const profile = makeProfile({
    limits: {
      modelRetry: { maxAttempts: 3, initialDelayMs: 60_000, maxDelayMs: 60_000, retryOnMidStream: true },
    },
  });
  const server = await makeTestServer(dataDir, protocol, { profiles: [profile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });

  // Subcase 1: cancel during backoff sleep after attempt:1 emitted delta + failed
  const watch = session.watch({ includeTypes: ['attempt_retry'] });
  const sawRetry = (async () => {
    for await (const ev of watch) {
      if (ev.type === 'attempt_retry' && ev.failedAttempt === 1) {
        assert.equal(ev.hadDelta, true);
        inBackoff.resolve();
        break;
      }
    }
  })();

  await session.conversations.foreground().submit('Turn 1 backoff cancel');
  await inBackoff.promise;
  await sawRetry;
  await watch.return();
  await session.directive('cancel', []);
  await session.whenIdle();

  let turns = session.turns();
  assertCancelledEntry(turns[0]);
  assert.equal(turns[0].partialOutput, undefined);
  assert.equal('partialOutput' in turns[0], false);
  await session.close();

  // Subcase 2 & 3 with short backoff (10ms)
  const dataDir2 = tempDataDir(t, 'solaris-v150-s3a2-');
  const fastProfile = makeProfile({
    limits: {
      modelRetry: { maxAttempts: 3, initialDelayMs: 5, maxDelayMs: 5, retryOnMidStream: true },
    },
  });
  const server2 = await makeTestServer(dataDir2, protocol, { profiles: [fastProfile] });
  t.after(() => server2.close());
  const session2 = await server2.createSession({ profileId: 'main' });

  // Subcase 2: attempt:1 emits delta -> fails -> attempt:2 starts, 0 deltas -> cancel -> NO partialOutput
  mode = 'attempt2-pre-delta';
  attemptInTurn = 0;
  await session2.conversations.foreground().submit('Turn 2 pre-delta cancel');
  await inAttempt2PreDelta.promise;
  await session2.directive('cancel', []);
  await session2.whenIdle();

  turns = session2.turns();
  assertCancelledEntry(turns[0]);
  assert.equal(turns[0].partialOutput, undefined);
  assert.equal('partialOutput' in turns[0], false);

  // Subcase 3: attempt:1 emits delta -> fails -> attempt:2 emits fresh delta -> cancel -> ONLY attempt:2
  mode = 'attempt2-with-delta';
  attemptInTurn = 0;
  await session2.conversations.foreground().submit('Turn 3 attempt 2 delta cancel');
  await inAttempt2WithDelta.promise;
  await session2.directive('cancel', []);
  await session2.whenIdle();

  turns = session2.turns();
  assert.equal(turns.length, 2);
  assertCancelledEntry(turns[1]);
  assert.ok(turns[1].partialOutput !== undefined);
  assert.equal(turns[1].partialOutput.attempt, 2);
  assert.equal(turns[1].partialOutput.text, 'FRESH_ATTEMPT_2_DRAFT');
  assert.deepEqual(turns[1].partialOutput.blocks, [{ type: 'text', text: 'FRESH_ATTEMPT_2_DRAFT' }]);
  assert.equal(turns[1].partialOutput.text.includes('STALE_ATTEMPT_1_DRAFT'), false);
  await session2.close();
});

test('v1.5.0 Scenario 3b: tool_call-only SSE stream cancel, 0-delta cancel, interrupt([])->Paused->cancel, interrupt([message]), and crash recover() omit partialOutput', async t => {
  // 1. Tool-call-only real Chat Completions SSE stream cancelled mid-arguments -> NO partialOutput
  const dataDirSse = tempDataDir(t, 'solaris-v150-s3b-sse-');
  const sawToolChunk = deferred();
  const { baseUrl } = await serveHttp(t, (req, res) => {
    req.resume();
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
      res.write(
        `data: ${JSON.stringify({
          choices: [{
            index: 0,
            delta: {
              role: 'assistant',
              tool_calls: [{ index: 0, id: 'call_1', type: 'function', function: { name: 'noop_tool', arguments: '{"a":' } }],
            },
            finish_reason: null,
          }],
        })}\n\n`,
      );
      sawToolChunk.resolve();
      req.on('close', () => {
        if (!res.writableEnded) res.end();
      });
    });
  });

  const noopTool = defineTool({
    name: 'noop_tool',
    description: 'No-op tool',
    parameters: { type: 'object', properties: { a: { type: 'string' } } },
    execute: () => ({ ok: true }),
  });
  const sseServer = await createAgentServer({
    dataDir: dataDirSse,
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl,
      auth: { scheme: 'bearer', credentialRef: 'KEY' },
      models: [{ id: 'fast', contextTokens: 32_768, maxOutputTokens: 1024, reasoningEfforts: ['low'] }],
    }],
    profiles: [makeProfile({
      models: { default: 'prov/fast', allowed: ['prov/fast'], defaultEffort: 'low' },
      tools: ['noop_tool'],
    })],
    registeredTools: [noopTool],
    resolveCredential: () => 'sec',
    protocol: chatCompletions,
  });
  t.after(() => sseServer.close());
  const sseSession = await sseServer.createSession({ profileId: 'main' });
  await sseSession.conversations.foreground().submit('Call noop tool.');
  await sawToolChunk.promise;
  // Wait a tick for SSE chunk to be processed by ChatStreamDecoder
  await new Promise(r => setTimeout(r, 25));
  await sseSession.directive('cancel', []);
  await sseSession.whenIdle();

  const sseTurns = sseSession.turns();
  assertCancelledEntry(sseTurns[0]);
  assert.equal(sseTurns[0].partialOutput, undefined);
  assert.equal('partialOutput' in sseTurns[0], false);
  await sseSession.close();

  // 2. 0-delta cancel, interrupt([])->Paused->cancel, interrupt([message]), and crash recover()
  const dataDir = tempDataDir(t, 'solaris-v150-s3b-');
  const zeroDeltaStarted = deferred();
  const intPauseDelta = deferred();
  const intMsgDelta = deferred();
  const intMsgSecondHang = deferred();
  const crashDelta = deferred();
  let phase = 'zero-delta';
  let intMsgCalls = 0;

  const protocol = new MockProtocol((_req, signal) => {
    const cur = phase;
    return (async function* (): AsyncGenerator<ModelEvent> {
      if (cur === 'zero-delta') {
        zeroDeltaStarted.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      if (cur === 'interrupt-pause') {
        yield { type: 'delta', kind: 'text', text: 'INTERRUPTED_TO_PAUSE_DRAFT' };
        intPauseDelta.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      if (cur === 'interrupt-message') {
        intMsgCalls += 1;
        if (intMsgCalls === 1) {
          yield { type: 'delta', kind: 'text', text: 'INTERRUPTED_BY_MSG_DRAFT' };
          intMsgDelta.resolve();
          await waitForAbort(signal);
          throw new Error('aborted');
        }
        // Step 2 after interrupt([message]) hangs with 0 deltas, then cancelled -> must NOT leak step 1 draft!
        intMsgSecondHang.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      // crash-recover
      yield { type: 'delta', kind: 'text', text: 'CRASHED_IN_FLIGHT_DRAFT' };
      crashDelta.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol);
  t.after(() => server.close());
  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;

  // (a) 0-delta cancel
  phase = 'zero-delta';
  await session.conversations.foreground().submit('Zero delta cancel');
  await zeroDeltaStarted.promise;
  await session.directive('cancel', []);
  await session.whenIdle();
  let turns = session.turns();
  assertCancelledEntry(turns[0]);
  assert.equal(turns[0].partialOutput, undefined);
  assert.equal('partialOutput' in turns[0], false);

  // (b) interrupt([]) -> Paused -> cancel
  phase = 'interrupt-pause';
  await session.conversations.foreground().submit('Interrupt to pause');
  await intPauseDelta.promise;
  await session.directive('interrupt', []);
  await session.whenIdle();
  assert.equal(session.conversations.foreground().record().lifecycle, 'paused');
  await session.directive('cancel', []);
  await session.whenIdle();
  turns = session.turns();
  assertCancelledEntry(turns[1]);
  assert.equal(turns[1].partialOutput, undefined);
  assert.equal('partialOutput' in turns[1], false);

  // (c) interrupt([message]) mid-stream -> 2nd step cancelled with 0 deltas -> no leaked draft from 1st step
  phase = 'interrupt-message';
  await session.conversations.foreground().submit('Interrupt with message');
  await intMsgDelta.promise;
  await session.directive('interrupt', [{ type: 'message', content: 'Redirect now!' }]);
  await intMsgSecondHang.promise;
  await session.directive('cancel', []);
  await session.whenIdle();
  turns = session.turns();
  assertCancelledEntry(turns[2]);
  assert.equal(turns[2].partialOutput, undefined);
  assert.equal('partialOutput' in turns[2], false);

  // (d) Unclean close / crash during active stream -> reopen + recover() -> failed('interrupted-by-crash'), no partialOutput
  phase = 'crash-recover';
  await session.conversations.foreground().submit('Crash mid stream');
  await crashDelta.promise;
  await session.close();

  const reopened = await server.openSession(sid);
  const report = await reopened.recover();
  assert.ok(report.recoveredConversations.includes('main'));
  const recoveredTurns = reopened.turns();
  assert.equal(recoveredTurns.length, 4);
  assert.equal(recoveredTurns[3]!.status, 'failed');
  assert.equal('partialOutput' in recoveredTurns[3]!, false);
  await reopened.close();
});

// ============================================================================
// Scenario 4: conversations.terminate() on active streaming child conversation
// ============================================================================

test('v1.5.0 Scenario 4: conversations.terminate() on active streaming child preserves partialOutput across live, cold reopen, and inspectSession (and omits on 0-delta)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s4-');
  const childStreaming = deferred();
  const childZeroDelta = deferred();
  let call = 0;

  const protocol = new MockProtocol((_req, signal) => {
    call += 1;
    const idx = call;
    return (async function* (): AsyncGenerator<ModelEvent> {
      if (idx === 1) {
        yield { type: 'delta', kind: 'reasoning', text: 'Child planning...' };
        yield { type: 'delta', kind: 'text', text: 'Child partial report before terminate.' };
        childStreaming.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      }
      childZeroDelta.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [makeProfile({ id: 'main' }), makeProfile({ id: 'worker' })],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const child = await session.conversations.create({
    parentId: 'main',
    profileId: 'worker',
    retention: 'persistent',
  });

  await child.submit('Generate worker report.');
  await childStreaming.promise;

  const termRes = await session.conversations.terminate(child.id);
  assert.equal(termRes.lifecycle, 'closed');
  assert.ok(typeof termRes.closedAt === 'string' && termRes.closedAt.length > 0);

  const liveChildTurns = session.turns({ conversationId: child.id });
  assert.equal(liveChildTurns.length, 1);
  assertCancelledEntry(liveChildTurns[0]);
  assert.ok(liveChildTurns[0].partialOutput !== undefined);
  assert.equal(liveChildTurns[0].partialOutput.text, 'Child partial report before terminate.');
  assert.deepEqual(liveChildTurns[0].partialOutput.blocks, [
    { type: 'reasoning', text: 'Child planning...' },
    { type: 'text', text: 'Child partial report before terminate.' },
  ]);
  assert.equal(liveChildTurns[0].partialOutput.attempt, 1);
  assert.equal(liveChildTurns[0].partialOutput.afterMessageIndex, 0);
  assert.equal(liveChildTurns[0].partialOutput.truncated, false);
  const expectedPartial = structuredClone(liveChildTurns[0].partialOutput);

  const inspector = await server.inspectSession(sid);
  try {
    const inspTurns = inspector.turns({ conversationId: child.id });
    assertCancelledEntry(inspTurns[0]);
    assert.deepEqual(inspTurns[0].partialOutput, expectedPartial);
  } finally {
    inspector.close();
  }

  await session.close();
  const reopened = await server.openSession(sid);
  const coldTurns = reopened.turns({ conversationId: child.id });
  assertCancelledEntry(coldTurns[0]);
  assert.deepEqual(coldTurns[0].partialOutput, expectedPartial);

  // Also verify terminating a child with 0 streamed deltas omits `partialOutput`
  const child2 = await reopened.conversations.create({
    parentId: 'main',
    profileId: 'worker',
    retention: 'persistent',
  });
  await child2.submit('Hang before first token.');
  await childZeroDelta.promise;
  await reopened.conversations.terminate(child2.id);
  const child2Turns = reopened.turns({ conversationId: child2.id });
  assertCancelledEntry(child2Turns[0]);
  assert.equal(child2Turns[0].partialOutput, undefined);
  assert.equal('partialOutput' in child2Turns[0], false);
  await reopened.close();
});

// ============================================================================
// Scenario 5: stagedEvents materialization, forkSession, rewind & branchId,
//             CompactionView isolation, schema v7 & implementationHash v7
// ============================================================================

test('v1.5.0 Scenario 5: stagedEvents advances afterMessageIndex, forkSession inherits partialOutput, rewind isolates branches, and schema/hash v7 unchanged', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-s5-');
  const turn2Streaming = deferred();
  let call = 0;

  const protocol = new MockProtocol((req, signal) => {
    call += 1;
    const idx = call;
    return (async function* (): AsyncGenerator<ModelEvent> {
      // Turn 1 normal reply
      if (idx === 1) {
        yield { type: 'delta', kind: 'text', text: 'Turn 1 complete.' };
        yield {
          type: 'result',
          text: 'Turn 1 complete.',
          blocks: [{ type: 'text', text: 'Turn 1 complete.' }],
          stop: 'stop',
          usage: { input: 20, output: 10 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      // Sideband call triggered during Turn 2 streaming
      const isSideband = req.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('SIDEBAND_EVENT_TAG'));
      if (isSideband) {
        yield {
          type: 'result',
          text: 'Sideband consulted result.',
          blocks: [{ type: 'text', text: 'Sideband consulted result.' }],
          stop: 'stop',
          usage: { input: 10, output: 5 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      // Turn 2 main streaming (hangs until cancel)
      yield { type: 'delta', kind: 'reasoning', text: 'Turn 2 thinking.' };
      yield { type: 'delta', kind: 'text', text: 'Turn 2 partial text.' };
      turn2Streaming.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol);
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const initialHash = session.view().implementation?.boundHash;
  assert.equal(SESSION_SCHEMA_VERSION, 7);
  assert.equal(WATCH_EVENT_TYPES.length, 19);
  assert.equal(RUNTIME_EVENT_KINDS.length, 12);
  assert.ok(typeof initialHash === 'string' && initialHash.length > 0);

  // Turn 1 completes cleanly -> creates safe point
  await session.conversations.foreground().submit('Hello Turn 1');
  await session.whenIdle();
  const safePoints = session.safePoints();
  assert.ok(safePoints.length >= 1);
  const turn1PointId = safePoints[safePoints.length - 1]!.pointId;
  const oldBranchId = session.view().branch!.branchId;

  // Turn 2 starts streaming -> while active, sideband commits a staged event onto conv.stagedEvents
  await session.conversations.foreground().submit('Hello Turn 2');
  await turn2Streaming.promise;

  const sb = await session.conversations.foreground().sideband({
    kind: 'consult',
    directivePrompt: 'SIDEBAND_EVENT_TAG',
    onComplete: (output, commit) => {
      commit.recordEvent({
        event: 'conversation_consulted',
        content: `Consulted: ${output}`,
        meta: { source: 'test-sideband' },
      });
    },
  });
  assert.equal(sb.committed, true);

  // Now cancel Turn 2 -> stagedEvents materializes at msg index 3 ([0:user1, 1:asst1, 2:user2, 3:event])
  await session.directive('cancel', []);
  await session.whenIdle();

  const msgs = session.messagesPage({ mode: 'latest', limit: 10 });
  assert.equal(msgs.totalMessages, 4);
  assert.deepEqual(
    msgs.items.map(m => [m.index, m.role]),
    [[0, 'user'], [1, 'assistant'], [2, 'user'], [3, 'event']],
  );

  const turnsBeforeRewind = session.turns();
  assert.equal(turnsBeforeRewind.length, 2);
  assertCancelledEntry(turnsBeforeRewind[1]);
  assert.ok(turnsBeforeRewind[1].partialOutput !== undefined);
  assert.equal(turnsBeforeRewind[1].partialOutput.text, 'Turn 2 partial text.');
  assert.deepEqual(turnsBeforeRewind[1].partialOutput.blocks, [
    { type: 'reasoning', text: 'Turn 2 thinking.' },
    { type: 'text', text: 'Turn 2 partial text.' },
  ]);
  assert.equal(turnsBeforeRewind[1].partialOutput.afterMessageIndex, 3);
  const expectedPartial = structuredClone(turnsBeforeRewind[1].partialOutput);

  // Fork session -> MUST inherit cancelled Turn 2 + verbatim partialOutput
  const forked = await server.forkSession(sid);
  const forkedTurns = forked.turns();
  assert.equal(forkedTurns.length, 2);
  assertCancelledEntry(forkedTurns[1]);
  assert.deepEqual(forkedTurns[1].partialOutput, expectedPartial);
  const forkInspector = await server.inspectSession(forked.sessionId);
  try {
    const forkInspTurns = forkInspector.turns();
    assertCancelledEntry(forkInspTurns[1]);
    assert.deepEqual(forkInspTurns[1].partialOutput, expectedPartial);
  } finally {
    forkInspector.close();
  }
  await forked.close();

  // Rewind original session to Turn 1 safe point -> active branch hides Turn 2, old frozen branch retains it!
  const rewound = await session.rewind(turn1PointId);
  assert.notEqual(rewound.branchId, oldBranchId);

  const activeTurns = session.turns();
  assert.equal(activeTurns.length, 1);
  assert.equal(activeTurns[0]!.status, 'completed');

  const oldBranchTurns = session.turns({ branchId: oldBranchId });
  assert.equal(oldBranchTurns.length, 2);
  assertCancelledEntry(oldBranchTurns[1]);
  assert.deepEqual(oldBranchTurns[1].partialOutput, expectedPartial);

  // Lock-free inspectSession also sees both active branch and frozen oldBranchId accurately
  const inspector = await server.inspectSession(sid);
  try {
    assert.equal(inspector.turns().length, 1);
    const inspOldTurns = inspector.turns({ branchId: oldBranchId });
    assert.equal(inspOldTurns.length, 2);
    assertCancelledEntry(inspOldTurns[1]);
    assert.deepEqual(inspOldTurns[1].partialOutput, expectedPartial);
  } finally {
    inspector.close();
  }

  // Verify implementationHash v7 unchanged across cold reopen
  await session.close();
  const reopened = await server.openSession(sid);
  assert.equal(reopened.view().schemaVersion, 7);
  assert.equal(reopened.view().implementation?.compatible, true);
  assert.equal(reopened.view().implementation?.boundHash, initialHash);
  assert.equal(reopened.view().implementation?.availableHash, initialHash);
  await reopened.close();
});

test('v1.5.0 Review P1-1: cancel armed while Sampling awaits commitMutex after stream completion drops assistant commit and persists partialOutput + usage', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-p1-1-');
  const deltaSent = deferred();
  const releaseResult = deferred();

  const protocol = new MockProtocol(() =>
    (async function* (): AsyncGenerator<ModelEvent> {
      yield { type: 'delta', kind: 'reasoning', text: 'Pre-commit thought.' };
      yield { type: 'delta', kind: 'text', text: 'Post-stream commit-lock race draft.' };
      deltaSent.resolve();
      await releaseResult.promise;
      yield {
        type: 'result',
        text: 'Post-stream commit-lock race draft.',
        blocks: [
          { type: 'reasoning', text: 'Pre-commit thought.' },
          { type: 'text', text: 'Post-stream commit-lock race draft.' },
        ],
        stop: 'stop',
        usage: { input: 33, output: 17 },
        finalFields: ['input', 'output'],
      };
    })(),
  );

  const server = await makeTestServer(dataDir, protocol);
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('Trigger post-stream commitMutex cancel race');
  await deltaSent.promise;

  // Hold session commitMutex so `sampling.ts` completes `runAttempt()` cleanly (pre-cancel),
  // exits the retry loop, and blocks awaiting `commitMutex` right before Commit 1.
  const lockAcquired = deferred();
  const releaseLock = deferred();
  const commitMutex = (session as unknown as {
    commitMutex: { run<T>(fn: () => Promise<T>): Promise<T> };
  }).commitMutex;
  const driver = (session as unknown as {
    drivers: Map<string, { submitCancel(requestId: string): Promise<unknown> }>;
  }).drivers.get('main')!;

  const lockHolder = commitMutex.run(async () => {
    lockAcquired.resolve();
    await releaseLock.promise;
  });
  await lockAcquired.promise;

  // Release the stream result so `runAttempt()` resolves and parks on `commitMutex`.
  releaseResult.resolve();
  await new Promise(resolve => setTimeout(resolve, 40));

  // Arm cancel while `sampling.ts` is parked on `commitMutex`, then release the lock.
  const cancelPromise = driver.submitCancel('req-p1-1-commit-race');
  await new Promise(resolve => setTimeout(resolve, 15));
  releaseLock.resolve();

  await lockHolder;
  await cancelPromise;
  await session.whenIdle();

  // Zero assistant message committed into history; partialOutput & confirmed usage preserved.
  const msgs = session.messages();
  assert.deepEqual(msgs.items.map(m => m.role), ['user']);

  const turns = session.turns();
  assert.equal(turns.length, 1);
  assertCancelledEntry(turns[0]);
  assert.ok(turns[0].partialOutput !== undefined);
  assert.equal(turns[0].partialOutput.text, 'Post-stream commit-lock race draft.');
  assert.deepEqual(turns[0].partialOutput.blocks, [
    { type: 'reasoning', text: 'Pre-commit thought.' },
    { type: 'text', text: 'Post-stream commit-lock race draft.' },
  ]);
  assert.equal(turns[0].partialOutput.afterMessageIndex, 0);
  assert.equal(turns[0].partialOutput.attempt, 1);
  assert.equal(turns[0].partialOutput.truncated, false);

  const usage = session.usage();
  assert.equal(usage.totals.tokens.input.observed, 33);
  assert.equal(usage.totals.tokens.output.observed, 17);
  await session.close();
});

test('v1.5.0 Review P1-2: single-turn cancel with large stagedEvents (> 380 KiB & > 880 KiB) + full partialOutput chunks cleanly without 413 and survives cold reopen', async t => {
  const runCase = async (label: string, eventCount: number, eventBodyBytes: number, assertMax512PerLine: boolean): Promise<void> => {
    const dataDir = tempDataDir(t, `solaris-v150-p1-2-${label}-`);
    const streamingReady = deferred();
    const expectedReasoning = 'R'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES);
    const expectedText = 'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES);

    const protocol = new MockProtocol((req, signal) => {
      const isSideband = req.payload.messages.some(
        m => typeof m.content === 'string' && m.content.includes('STAGE_LARGE_EVENTS_TAG'),
      );
      return (async function* (): AsyncGenerator<ModelEvent> {
        if (isSideband) {
          yield {
            type: 'result',
            text: 'sideband-ok',
            blocks: [{ type: 'text', text: 'sideband-ok' }],
            stop: 'stop',
            usage: { input: 10, output: 5 },
            finalFields: ['input', 'output'],
          };
          return;
        }
        yield { type: 'delta', kind: 'reasoning', text: 'R'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES + 2048) };
        yield { type: 'delta', kind: 'text', text: 'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES + 2048) };
        streamingReady.resolve();
        await waitForAbort(signal);
        throw new Error('aborted');
      })();
    });

    const server = await makeTestServer(dataDir, protocol);
    t.after(() => server.close());

    const session = await server.createSession({ profileId: 'main' });
    const sid = session.sessionId;
    const journalPath = join(dataDir, 'sessions', sid, 'journal.jsonl');

    const submitted = await session.conversations.foreground().submit(`Trigger large stagedEvents cancel (${label})`);
    const turnId = submitted.turnId!;
    await streamingReady.promise;

    const sb = await session.conversations.foreground().sideband({
      kind: 'consult',
      directivePrompt: 'STAGE_LARGE_EVENTS_TAG',
      onComplete: (_output, commit) => {
        for (let i = 0; i < eventCount; i += 1) {
          commit.recordEvent({
            event: 'conversation_consulted',
            content: `ev-${i}-${'E'.repeat(eventBodyBytes)}`,
            meta: { idx: i },
          });
        }
      },
    });
    assert.equal(sb.committed, true);
    assert.equal(session.conversations.foreground().record().stagedEvents.length, eventCount);

    const linesBefore = readFileSync(journalPath, 'utf8').trimEnd().split('\n').length;
    await session.directive('cancel', []);
    await session.whenIdle();

    const allLines = readFileSync(journalPath, 'utf8').trimEnd().split('\n');
    const cancelLines = allLines.slice(linesBefore);
    assert.ok(cancelLines.length >= 2, `[${label}] expected chunked cancel commits (>= 2 lines), got ${cancelLines.length}`);
    let turnCancelledCommitted = false;
    for (const line of cancelLines) {
      if (assertMax512PerLine) {
        const lineBytes = Buffer.byteLength(line, 'utf8');
        assert.ok(
          lineBytes <= CLOSE_CHUNK_BUDGET_BYTES,
          `[${label}] expected every cancel chunk <= ${CLOSE_CHUNK_BUDGET_BYTES} bytes, got ${lineBytes}`,
        );
      }
      const parsed = JSON.parse(line) as { changes?: Array<{ id: string; value?: Record<string, unknown> }> };
      const changes = parsed.changes ?? [];
      // Verify zero duplicate change IDs in every committed batch.
      const changeIds = changes.map(ch => ch.id);
      assert.equal(new Set(changeIds).size, changeIds.length, `[${label}] duplicate change id in cancel batch`);
      if (changes.some(ch => ch.id === `conv:main:turn:${turnId}` && ch.value?.status === 'cancelled')) {
        turnCancelledCommitted = true;
      }
      // Verify `lifecycle === 'idle'` never commits before `turn` commits `cancelled` AND always has `stagedEvents: []`.
      for (const ch of changes) {
        if (ch.id === 'conversation:main' && ch.value !== undefined) {
          if (ch.value.lifecycle === 'idle') {
            assert.deepEqual(ch.value.stagedEvents, []);
            assert.equal(
              turnCancelledCommitted,
              true,
              `[${label}] conversation:main transitioned to idle before turn ${turnId} committed cancelled`,
            );
          }
        }
      }
    }
    assert.equal(turnCancelledCommitted, true, `[${label}] expected turn ${turnId} cancelled commit`);

    // Simulated mid-cancel crash: truncate journal after the first cancel chunk (before the final chunk),
    // cold-open in an isolated volume, and verify `recover()` leaves zero `running` turns and zero lost events.
    const crashDir = tempDataDir(t, `solaris-v150-p1-2-${label}-crash-`);
    const crashSessionDir = join(crashDir, 'sessions', sid);
    mkdirSync(crashSessionDir, { recursive: true });
    writeFileSync(
      join(crashSessionDir, 'journal.jsonl'),
      `${allLines.slice(0, linesBefore + 1).join('\n')}\n`,
      'utf8',
    );
    const crashServer = await makeTestServer(crashDir, protocol);
    t.after(() => crashServer.close());
    const crashSession = await crashServer.openSession(sid);
    const crashReport = await crashSession.recover();
    assert.ok(crashReport.recoveredConversations.includes('main'), `[${label}] expected main to be recovered after mid-cancel crash`);
    assert.equal(crashSession.conversations.foreground().record().lifecycle, 'idle');
    assert.equal(crashSession.conversations.foreground().record().activeTurnId, null);
    assert.deepEqual(crashSession.conversations.foreground().record().stagedEvents, []);
    assert.equal(
      crashSession.turns().some(tr => tr.status === 'running'),
      false,
      `[${label}] expected zero running turns after crash recovery`,
    );
    assert.equal(
      crashSession.messagesPage({ mode: 'latest', limit: eventCount + 5 }).totalMessages,
      1 + eventCount,
    );
    await crashSession.close();

    const convRec = session.conversations.foreground().record();
    assert.equal(convRec.lifecycle, 'idle');
    assert.deepEqual(convRec.stagedEvents, []);
    assert.equal(convRec.messageCount, 1 + eventCount);

    const page = session.messagesPage({ mode: 'latest', limit: eventCount + 5 });
    assert.equal(page.totalMessages, 1 + eventCount);
    assert.equal(page.items[0]!.role, 'user');
    for (let i = 1; i <= eventCount; i += 1) {
      assert.equal(page.items[i]!.role, 'event');
    }

    const liveTurns = session.turns();
    assert.equal(liveTurns.length, 1);
    assertCancelledEntry(liveTurns[0]);
    assert.ok(liveTurns[0].partialOutput !== undefined, `[${label}] expected partialOutput to be preserved`);
    assert.equal(liveTurns[0].partialOutput.truncated, true);
    assert.equal(liveTurns[0].partialOutput.afterMessageIndex, eventCount);
    assert.equal(liveTurns[0].partialOutput.text, expectedText);
    assert.equal(liveTurns[0].partialOutput.blocks.length, 2);
    assert.equal(liveTurns[0].partialOutput.blocks[0]!.type, 'reasoning');
    assert.equal(liveTurns[0].partialOutput.blocks[0]!.text, expectedReasoning);
    assert.equal(liveTurns[0].partialOutput.blocks[1]!.type, 'text');
    assert.equal(liveTurns[0].partialOutput.blocks[1]!.text, expectedText);
    const expectedPartial = structuredClone(liveTurns[0].partialOutput);

    await session.close();
    const reopened = await server.openSession(sid);
    assert.equal(reopened.conversations.foreground().record().lifecycle, 'idle');
    assert.deepEqual(reopened.conversations.foreground().record().stagedEvents, []);
    assert.equal(reopened.messagesPage({ mode: 'latest', limit: eventCount + 5 }).totalMessages, 1 + eventCount);
    const coldTurns = reopened.turns();
    assert.equal(coldTurns.length, 1);
    assertCancelledEntry(coldTurns[0]);
    assert.deepEqual(coldTurns[0].partialOutput, expectedPartial);
    await reopened.close();
  };

  // Case A: > 380 KiB stagedEvents (10 x 40 KiB = 400 KiB) + full ~164 KiB partialOutput -> every chunk <= 512 KiB
  await runCase('400k', 10, 40_000, true);
  // Case B: > 880 KiB stagedEvents (22 x 40 KiB = 880 KiB) + full ~164 KiB partialOutput (> 1 MiB combined!) -> zero 413
  await runCase('880k', 22, 40_000, false);
});

test('v1.5.0 Review P2-2: post-stream cancel race at sampling.ts:189 preserves both partialOutput and confirmed usage/finalFields', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-p2-2-');
  const deltaSent = deferred();
  const releaseResult = deferred();

  const protocol = new MockProtocol(() =>
    (async function* (): AsyncGenerator<ModelEvent> {
      yield { type: 'delta', kind: 'reasoning', text: 'Post-stream race thought.' };
      yield { type: 'delta', kind: 'text', text: 'Post-stream race answer.' };
      deltaSent.resolve();
      await releaseResult.promise;
      yield {
        type: 'result',
        text: 'Post-stream race answer.',
        blocks: [
          { type: 'reasoning', text: 'Post-stream race thought.' },
          { type: 'text', text: 'Post-stream race answer.' },
        ],
        stop: 'stop',
        usage: { input: 47, output: 23 },
        finalFields: ['input', 'output'],
      };
    })(),
  );

  const server = await makeTestServer(dataDir, protocol);
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  await session.submit('Trigger sampling.ts:189 post-stream cancel race');
  await deltaSent.promise;

  const driver = (session as unknown as {
    drivers: Map<
      string,
      {
        host: {
          commitChanges: (
            changes: readonly { id: string; value: unknown }[],
            options?: unknown,
          ) => number;
        };
        schedulingTurn: { recordModelLatency: (ms: number) => void } | null;
        submitCancel: (requestId: string) => Promise<unknown>;
      }
    >;
  }).drivers.get('main')!;

  const committedAttemptValues: Array<Record<string, unknown>> = [];
  const origCommit = driver.host.commitChanges;
  driver.host.commitChanges = (changes, options) => {
    for (const ch of changes) {
      if (ch.id.startsWith('attempt:')) {
        committedAttemptValues.push(structuredClone(ch.value) as Record<string, unknown>);
      }
    }
    return origCommit(changes, options);
  };

  let interceptTriggered = false;
  let cancelPromise: Promise<unknown> | null = null;
  const sched = driver.schedulingTurn!;
  const origRecordLatency = sched.recordModelLatency.bind(sched);
  sched.recordModelLatency = (ms: number) => {
    origRecordLatency(ms);
    if (!interceptTriggered) {
      interceptTriggered = true;
      // Arm cancel synchronously right after `runAttempt()` resolves and right before `sampling.ts:189` checks `pendingCancel`.
      cancelPromise = driver.submitCancel('req-p2-2-post-stream-race');
    }
  };

  releaseResult.resolve();
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(interceptTriggered, true);
  assert.ok(cancelPromise !== null);
  await cancelPromise;
  await session.whenIdle();

  // Verify `sampling.ts:189-204` directly populated `usage` & `finalFields` on the cancelled attempt commit
  // (and never committed a `succeeded` attempt).
  assert.equal(committedAttemptValues.some(a => a.status === 'succeeded'), false);
  const cancelledAttempt = committedAttemptValues.find(
    a => a.status === 'failed' && (a.error as { code?: unknown } | undefined)?.code === 'cancelled',
  );
  assert.ok(cancelledAttempt !== undefined, 'expected failed(cancelled) attempt commit from sampling.ts:189');
  assert.deepEqual(cancelledAttempt.usage, { input: 47, output: 23 });
  assert.deepEqual(cancelledAttempt.finalFields, ['input', 'output']);

  // Zero assistant message committed; partialOutput + confirmed usage preserved live & across cold reopen.
  assert.deepEqual(session.messages().items.map(m => m.role), ['user']);
  const liveTurns = session.turns();
  assert.equal(liveTurns.length, 1);
  assertCancelledEntry(liveTurns[0]);
  assert.ok(liveTurns[0].partialOutput !== undefined);
  assert.equal(liveTurns[0].partialOutput.text, 'Post-stream race answer.');
  assert.deepEqual(liveTurns[0].partialOutput.blocks, [
    { type: 'reasoning', text: 'Post-stream race thought.' },
    { type: 'text', text: 'Post-stream race answer.' },
  ]);
  assert.equal(liveTurns[0].partialOutput.afterMessageIndex, 0);
  assert.equal(liveTurns[0].partialOutput.attempt, 1);
  assert.equal(liveTurns[0].partialOutput.truncated, false);
  const expectedPartial = structuredClone(liveTurns[0].partialOutput);

  const liveUsage = session.usage();
  assert.equal(liveUsage.totals.tokens.input.observed, 47);
  assert.equal(liveUsage.totals.tokens.output.observed, 23);

  await session.close();
  const reopened = await server.openSession(sid);
  const coldTurns = reopened.turns();
  assertCancelledEntry(coldTurns[0]);
  assert.deepEqual(coldTurns[0].partialOutput, expectedPartial);
  const coldUsage = reopened.usage();
  assert.equal(coldUsage.totals.tokens.input.observed, 47);
  assert.equal(coldUsage.totals.tokens.output.observed, 23);
  await reopened.close();
});

test('v1.5.0 Review P2-4: PartialOutputBuffer.push rejects invalid kind and NaN/negative/float blockIndex', () => {
  const buf = new PartialOutputBuffer('req-guard', 1);
  const pushRaw = (kind: unknown, blockIndex: unknown, text: string): void => {
    buf.push(kind as 'text' | 'reasoning', blockIndex as number, text);
  };

  // Invalid kinds
  pushRaw('tool_use', 0, 'bad-kind-1');
  pushRaw('', 0, 'bad-kind-2');
  pushRaw(undefined, 0, 'bad-kind-3');
  pushRaw(null, 0, 'bad-kind-4');
  pushRaw('__proto__', 0, 'bad-kind-5');

  // Invalid blockIndex values (including > 64 NaN calls that would previously split into 64 blocks & flip truncated)
  for (let i = 0; i < MAX_PARTIAL_OUTPUT_BLOCKS + 10; i += 1) {
    pushRaw('text', Number.NaN, `nan-${i}`);
  }
  pushRaw('text', -1, 'neg-1');
  pushRaw('reasoning', -42, 'neg-42');
  pushRaw('text', 1.5, 'float-1');
  pushRaw('reasoning', 0.1, 'float-2');
  pushRaw('text', Number.POSITIVE_INFINITY, 'pos-inf');
  pushRaw('text', Number.NEGATIVE_INFINITY, 'neg-inf');
  pushRaw('text', '0', 'str-idx');
  pushRaw('text', undefined, 'undef-idx');
  pushRaw('text', null, 'null-idx');

  assert.equal(buf.finalize(), undefined);

  // Valid deltas still work cleanly and invalid pushes afterwards neither mutate blocks nor flip truncated
  buf.push('reasoning', 0, 'valid-thought');
  buf.push('text', 1, 'valid-answer');
  pushRaw('unknown', 2, 'ignored-kind');
  pushRaw('text', Number.NaN, 'ignored-nan');
  pushRaw('text', -1, 'ignored-neg');
  pushRaw('text', 2.5, 'ignored-float');

  const draft = buf.finalize();
  assert.deepEqual(draft, {
    text: 'valid-answer',
    blocks: [
      { type: 'reasoning', text: 'valid-thought' },
      { type: 'text', text: 'valid-answer' },
    ],
    requestRef: 'req-guard',
    attempt: 1,
    truncated: false,
  });
});

test('v1.5.0 Review P2-5a: cancelConversation(main, cascadeChildren: true) with 5 streaming children (> 800 KiB total) -> zero 413, all 5 preserve partialOutput across live & cold reopen', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-p2-5a-');
  const childCount = 5;
  const readyMap = new Map<string, ReturnType<typeof deferred>>();
  for (let i = 0; i < childCount; i += 1) {
    readyMap.set(`child-${i}`, deferred());
  }

  const protocol = new MockProtocol((req, signal) => {
    const firstUser = req.payload.messages.find(m => m.role === 'user');
    const content = typeof firstUser?.content === 'string' ? firstUser.content : '';
    const tagMatch = content.match(/child-\d+/);
    const tag = tagMatch?.[0] ?? 'unknown';
    return (async function* (): AsyncGenerator<ModelEvent> {
      yield { type: 'delta', kind: 'reasoning', text: `${tag}:R:${'R'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES + 2048)}` };
      yield { type: 'delta', kind: 'text', text: `${tag}:T:${'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES + 2048)}` };
      readyMap.get(tag)?.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [
      makeProfile({ id: 'main', delegation: { maxDepth: 2, maxOpenChildren: 10 } }),
      makeProfile({ id: 'worker' }),
    ],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const children = await Promise.all(
    Array.from({ length: childCount }, () =>
      session.conversations.create({
        parentId: 'main',
        profileId: 'worker',
        retention: 'persistent',
      }),
    ),
  );

  await Promise.all(children.map((ch, i) => ch.submit(`Run streaming task for child-${i}`)));
  await Promise.all([...readyMap.values()].map(d => d.promise));

  const mainHandle = session.conversations.get('main')!;
  await mainHandle.cancel({ cascadeChildren: true });
  await session.whenIdle();

  const expectedByChildId = new Map<string, TurnPartialOutput>();
  for (let i = 0; i < childCount; i += 1) {
    const ch = children[i]!;
    const tag = `child-${i}`;
    assert.equal(ch.record().lifecycle, 'idle');
    const turns = session.turns({ conversationId: ch.id });
    assert.equal(turns.length, 1);
    assertCancelledEntry(turns[0]);
    const po = turns[0].partialOutput;
    assert.ok(po !== undefined, `expected partialOutput for ${tag}`);
    assert.equal(po.truncated, true);
    assert.equal(po.afterMessageIndex, 0);
    assert.equal(po.blocks.length, 2);
    assert.equal(po.blocks[0]!.type, 'reasoning');
    assert.ok(po.blocks[0]!.text.startsWith(`${tag}:R:`));
    assert.equal(serializedInnerJsonBytes(po.blocks[0]!.text), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
    assert.equal(po.blocks[1]!.type, 'text');
    assert.ok(po.blocks[1]!.text.startsWith(`${tag}:T:`));
    assert.equal(serializedInnerJsonBytes(po.blocks[1]!.text), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
    assert.equal(po.text, po.blocks[1]!.text);
    expectedByChildId.set(ch.id, structuredClone(po));
  }

  await session.close();
  const reopened = await server.openSession(sid);
  for (const ch of children) {
    const coldTurns = reopened.turns({ conversationId: ch.id });
    assert.equal(coldTurns.length, 1);
    assertCancelledEntry(coldTurns[0]);
    assert.deepEqual(coldTurns[0].partialOutput, expectedByChildId.get(ch.id));
  }
  await reopened.close();
});

test('v1.5.0 Review P2-5b: 2-level subtree (child + 4 streaming grandchildren > 600 KiB total) conversations.terminate(child) chunks <= 512 KiB without 413 and preserves all partialOutputs across cold reopen', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-p2-5b-');
  const tags = ['mid-child', 'gc-0', 'gc-1', 'gc-2', 'gc-3'] as const;
  const readyMap = new Map<string, ReturnType<typeof deferred>>();
  for (const tag of tags) readyMap.set(tag, deferred());

  const protocol = new MockProtocol((req, signal) => {
    const firstUser = req.payload.messages.find(m => m.role === 'user');
    const content = typeof firstUser?.content === 'string' ? firstUser.content : '';
    const tag = tags.find(candidate => content.includes(candidate)) ?? 'unknown';
    return (async function* (): AsyncGenerator<ModelEvent> {
      yield { type: 'delta', kind: 'reasoning', text: `${tag}:R:${'R'.repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES + 2048)}` };
      yield { type: 'delta', kind: 'text', text: `${tag}:T:${'T'.repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES + 2048)}` };
      readyMap.get(tag)?.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [
      makeProfile({ id: 'main', delegation: { maxDepth: 3, maxOpenChildren: 10 } }),
      makeProfile({ id: 'mid', delegation: { maxDepth: 2, maxOpenChildren: 10 } }),
      makeProfile({ id: 'leaf' }),
    ],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const journalPath = join(dataDir, 'sessions', sid, 'journal.jsonl');

  const child = await session.conversations.create({
    parentId: 'main',
    profileId: 'mid',
    retention: 'persistent',
  });
  const grandchildren = await Promise.all(
    Array.from({ length: 4 }, () =>
      session.conversations.create({
        parentId: child.id,
        profileId: 'leaf',
        retention: 'persistent',
      }),
    ),
  );

  const nodes = [
    { handle: child, tag: 'mid-child' },
    ...grandchildren.map((h, i) => ({ handle: h, tag: `gc-${i}` })),
  ];
  await Promise.all(nodes.map(n => n.handle.submit(`Stream heavy output for ${n.tag}`)));
  await Promise.all([...readyMap.values()].map(d => d.promise));

  const linesBefore = readFileSync(journalPath, 'utf8').trimEnd().split('\n').length;
  const termRes = await session.conversations.terminate(child.id);
  assert.equal(termRes.lifecycle, 'closed');
  assert.ok(typeof termRes.closedAt === 'string' && termRes.closedAt.length > 0);

  const termLines = readFileSync(journalPath, 'utf8').trimEnd().split('\n').slice(linesBefore);
  assert.ok(termLines.length >= 2, `expected chunked subtree terminate (>= 2 lines), got ${termLines.length}`);
  for (const line of termLines) {
    const lineBytes = Buffer.byteLength(line, 'utf8');
    assert.ok(
      lineBytes <= CLOSE_CHUNK_BUDGET_BYTES,
      `expected every terminate chunk <= ${CLOSE_CHUNK_BUDGET_BYTES} bytes, got ${lineBytes}`,
    );
  }

  const expectedById = new Map<string, TurnPartialOutput>();
  for (const { handle, tag } of nodes) {
    assert.equal(handle.record().lifecycle, 'closed');
    const turns = session.turns({ conversationId: handle.id });
    assert.equal(turns.length, 1);
    assertCancelledEntry(turns[0]);
    const po = turns[0].partialOutput;
    assert.ok(po !== undefined, `expected partialOutput for ${tag}`);
    assert.equal(po.truncated, true);
    assert.equal(po.afterMessageIndex, 0);
    assert.equal(po.blocks.length, 2);
    assert.ok(po.blocks[0]!.text.startsWith(`${tag}:R:`));
    assert.equal(serializedInnerJsonBytes(po.blocks[0]!.text), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
    assert.ok(po.blocks[1]!.text.startsWith(`${tag}:T:`));
    assert.equal(serializedInnerJsonBytes(po.blocks[1]!.text), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
    assert.equal(po.text, po.blocks[1]!.text);
    expectedById.set(handle.id, structuredClone(po));
  }

  const inspector = await server.inspectSession(sid);
  try {
    for (const { handle } of nodes) {
      const inspTurns = inspector.turns({ conversationId: handle.id });
      assertCancelledEntry(inspTurns[0]);
      assert.deepEqual(inspTurns[0].partialOutput, expectedById.get(handle.id));
    }
  } finally {
    inspector.close();
  }

  await session.close();
  const reopened = await server.openSession(sid);
  for (const { handle } of nodes) {
    const coldTurns = reopened.turns({ conversationId: handle.id });
    assert.equal(coldTurns.length, 1);
    assertCancelledEntry(coldTurns[0]);
    assert.deepEqual(coldTurns[0].partialOutput, expectedById.get(handle.id));
  }
  await reopened.close();
});

test('v1.5.0 Review P2-5c: active streaming session.close() -> reopen + recover() persists zero partialOutput', async t => {
  const dataDir = tempDataDir(t, 'solaris-v150-p2-5c-');
  const mainReady = deferred();
  const childReady = deferred();

  const protocol = new MockProtocol((req, signal) => {
    const firstUser = req.payload.messages.find(m => m.role === 'user');
    const content = typeof firstUser?.content === 'string' ? firstUser.content : '';
    const isChild = content.includes('CHILD_STREAM');
    return (async function* (): AsyncGenerator<ModelEvent> {
      yield { type: 'delta', kind: 'reasoning', text: isChild ? 'Child unsaved reasoning.' : 'Main unsaved reasoning.' };
      yield { type: 'delta', kind: 'text', text: isChild ? 'Child unsaved text.' : 'Main unsaved text.' };
      if (isChild) childReady.resolve();
      else mainReady.resolve();
      await waitForAbort(signal);
      throw new Error('aborted');
    })();
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [
      makeProfile({ id: 'main', delegation: { maxDepth: 2, maxOpenChildren: 5 } }),
      makeProfile({ id: 'worker' }),
    ],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const sid = session.sessionId;
  const child = await session.conversations.create({
    parentId: 'main',
    profileId: 'worker',
    retention: 'persistent',
  });

  await Promise.all([
    session.conversations.foreground().submit('MAIN_STREAM active before session.close'),
    child.submit('CHILD_STREAM active before session.close'),
  ]);
  await Promise.all([mainReady.promise, childReady.promise]);

  // Close the session directly while both conversations are actively streaming (NOT cancel/terminate).
  await session.close();

  const reopened = await server.openSession(sid);
  // Before recover(), running turns must not contain partialOutput.
  for (const cid of ['main', child.id]) {
    const preTurns = reopened.turns({ conversationId: cid });
    assert.equal(preTurns.length, 1);
    assert.equal(preTurns[0]!.status, 'running');
    assert.equal('partialOutput' in preTurns[0]!, false);
  }

  const report = await reopened.recover();
  assert.ok(report.recoveredConversations.includes('main'));
  assert.ok(report.recoveredConversations.includes(child.id));

  for (const cid of ['main', child.id]) {
    const postTurns = reopened.turns({ conversationId: cid });
    assert.equal(postTurns.length, 1);
    assert.equal(postTurns[0]!.status, 'failed');
    assert.equal(postTurns[0]!.code, 'interrupted-by-crash');
    assert.equal('partialOutput' in postTurns[0]!, false);
  }

  const inspector = await server.inspectSession(sid);
  try {
    for (const cid of ['main', child.id]) {
      const inspTurns = inspector.turns({ conversationId: cid });
      assert.equal(inspTurns[0]!.status, 'failed');
      assert.equal('partialOutput' in inspTurns[0]!, false);
    }
  } finally {
    inspector.close();
  }

  await reopened.close();
  const reopenedAgain = await server.openSession(sid);
  for (const cid of ['main', child.id]) {
    const turns = reopenedAgain.turns({ conversationId: cid });
    assert.equal(turns[0]!.status, 'failed');
    assert.equal('partialOutput' in turns[0]!, false);
  }
  await reopenedAgain.close();
});
