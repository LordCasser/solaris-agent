import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer } from 'solaris-agent';
import { macroProfiles } from '../src/macro/channels.js';
import { parseRoundOutput, validateRoundEvidence } from '../src/macro/report.js';
import { macroSnapshotTool, snapshotMaterial } from '../src/macro/service.js';
import type { Snapshot } from '../src/macro/types.js';

const timeoutMs = 300_000;
const maxOutputTokens = 16_384;
const evidenceBudget = 210_000;

type WireMessage = {
  role: string; content: string; tool_call_id?: string;
  tool_calls?: { id: string; function: { name: string; arguments: string } }[];
};

function sampleSnapshot(): Snapshot {
  const at = Date.UTC(2026, 9, 26, 12);
  return {
    id: randomUUID(), kind: 'hourly', scheduledAt: at, collectedAt: at, day: '2026-10-26', timezone: 'UTC',
    sources: Array.from({ length: 8 }, (_, i) => ({
      id: `survey-${i + 1}`, region: 'US', title: `第${i + 1}区企业融资意向调查`,
      url: `https://example.invalid/survey/${i + 1}`, publishedAt: new Date(at).toISOString(), retrievedAt: at,
      excerpt: Array.from({ length: 30 }, (_, j) => `样本${j + 1}：计划维持现有信贷额度，未来投资取决于融资成本及订单恢复。`).join('\n'),
    })),
    quotes: [], indicators: [], knowledge: [], activeThreads: [], gaps: ['缺少可核验的资产报价。'], evaluations: [],
    history: { total: 0, previousId: null, memory: '', briefMemory: '', recent: [], calibration: null },
    market: { closed: false, reason: '交易时段', nextOpenAt: null },
    heldInformation: [], reopeningObservations: [],
    changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
  };
}

// Check the paired receipts in the request the provider actually received before completing the report.
function verifyPages(messages: WireMessage[], material: string) {
  const calls = new Map(messages.flatMap(m => (m.tool_calls ?? []).map(call => [call.id, call.function] as const)));
  const receipts = messages.filter(m => m.role === 'tool').map(m => ({ call: calls.get(m.tool_call_id!), content: m.content }));
  const [producer, ...pages] = receipts;
  assert.equal(producer?.call?.name, 'macro_snapshot');
  const marker = /\n\[truncated model text; source=projection\]\nread_artifact\((\{[^\n]+\})\)$/.exec(producer.content);
  assert.ok(marker, 'expected a truncated snapshot projection');
  const start = JSON.parse(marker[1]);
  const bytes = Buffer.from(material);
  assert.equal(start.offset, Buffer.byteLength(producer.content.slice(0, marker.index)));
  assert.ok(pages.length >= 2, 'expected multiple artifact pages');
  let offset = JSON.parse(pages[0].call!.arguments).offset;
  assert.ok(offset === 0 || offset === start.offset, 'first read must cover the snapshot or its omitted suffix');
  for (const { call, content } of pages) {
    assert.equal(call?.name, 'read_artifact');
    const args = JSON.parse(call.arguments);
    assert.equal(args.artifactRef, start.artifactRef);
    assert.equal(args.offset, offset);
    const page = JSON.parse(content);
    assert.equal(page.artifactRef, start.artifactRef);
    assert.ok(page.nextOffset > offset);
    assert.equal(page.nextOffset, offset + Buffer.byteLength(page.text));
    assert.deepEqual(Buffer.from(page.text), bytes.subarray(offset, page.nextOffset));
    assert.equal(page.done, page.nextOffset === bytes.length);
    offset = page.nextOffset;
  }
  assert.equal(offset, bytes.length, 'model must read through done=true');
  return pages.length;
}

test('real macro-hourly loop reads the full snapshot and finishes a valid report', {
  skip: !process.env.SOLARIS_REAL_PROVIDER, timeout: timeoutMs,
}, async t => {
  const wireModelId = process.env.SOLARIS_REAL_MODEL || 'opencode-go/glm-5.3-flash';
  const outputLimitField = process.env.SOLARIS_REAL_OUTPUT_FIELD || 'max_tokens';
  assert.ok(outputLimitField === 'max_tokens' || outputLimitField === 'max_completion_tokens');
  const snapshot = sampleSnapshot();
  const profile = macroProfiles('analyst-model', maxOutputTokens, {
    getSnapshot: () => snapshot,
    turnDurationMs: timeoutMs,
  }).find(p => p.id === 'macro-hourly')!;
  const dataDir = await mkdtemp(join(tmpdir(), 'solaris-macro-real-'));
  let executions = 0;
  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [{ id: 'primary', type: 'chat-completions', baseUrl: process.env.SOLARIS_REAL_ENDPOINT || 'http://127.0.0.1:3425/v1',
      auth: { scheme: 'bearer', credentialRef: 'real-key' }, outputLimitField,
      models: [{ id: 'analyst-model', wireModelId, contextTokens: 131_072, maxOutputTokens }] }],
    registeredTools: [macroSnapshotTool(evidenceBudget, () => { executions++; return snapshot; })],
    resolveCredential: () => process.env.SOLARIS_REAL_KEY || 'placeholder',
  });
  t.after(async () => { await server.close(); await rm(dataDir, { recursive: true, force: true }); });
  const send = globalThis.fetch;
  let messages: WireMessage[] = [];
  t.mock.method(globalThis, 'fetch', (url: Parameters<typeof fetch>[0], init: RequestInit) => {
    messages = JSON.parse(String(init.body)).messages;
    return send(url, init);
  });
  const session = await server.createSession({ profileId: profile.id, sessionId: randomUUID() });
  await session.submit('持续跟踪全球宏观变化，以可追溯证据更新判断。', { requestId: 'hourly-start' });
  await session.whenIdle();
  const result = session.turns().at(-1)!;
  assert.equal(result.status, 'completed', JSON.stringify(result));
  const report = parseRoundOutput(JSON.stringify(result.output));
  assert.ok('title' in report, 'expected a published-format hourly report');
  validateRoundEvidence(report, snapshot);
  assert.ok(executions > 0);
  const pages = verifyPages(messages, snapshotMaterial(snapshot, evidenceBudget));
  assert.equal(session.turns().length, 1);
  const usage = session.usage().totals;
  t.diagnostic(`model=${wireModelId} modelCalls=${usage.attempts} snapshotCalls=${executions} pages=${pages} done=true report=valid tokens=${usage.tokens.input.observed}/${usage.tokens.output.observed}`);
});
