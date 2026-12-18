/** v2.0.0: Schema v8 unification, deterministic projection-time <unit_spine>, Layer 4a <recall_context>,
 *  pure-codepoint zero-regex tokenizer + 64-bit integer BM25F, and 3-mode local deterministic recall_context. */
import assert from 'node:assert/strict';
import { chmodSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  DEFAULT_RECALL_MAX_PAGE_BYTES,
  DEFAULT_RECALL_SPINE_MAX_BYTES,
  MAX_RECALL_MAX_PAGE_BYTES,
  MAX_RECALL_SPINE_MAX_BYTES,
  MIN_RECALL_MAX_PAGE_BYTES,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  type ModelEvent,
  type ModelPayload,
  type Provider,
  type ProviderProtocol,
} from '../src/index.js';
import {
  attachBranchMetaView,
  type BranchMetaView,
  type IndexedMessageSlot,
} from '../src/records/branchMetaView.js';
import { extractMessagePreviewAndBytes } from '../src/records/metaIndex.js';
import {
  messageKey,
  type CompactionViewEntry,
  type CompactionViewRecord,
  type StoredMessage,
} from '../src/records/conversation.js';
import { validateAndMaterializePlan } from '../src/runtime/context/compactionPlan.js';
import {
  DEFAULT_RECALL_SEARCH_LIMIT,
  bm25IdfScaled1e4,
  computeEffectiveRecallBudget,
  computeWatermarkTag,
  decodeRecallCursor,
  encodeRecallCursor,
  executeRecallContext,
  lnScaled1e4,
  parseRecallArguments,
  tokenizeRecallText,
  type RecallMessageSliceResult,
  type RecallRangeResult,
  type RecallSearchResult,
} from '../src/runtime/context/recall.js';
import { RECALL_CONTEXT_TOOL } from '../src/runtime/context/registry.js';
import { RECALL_CONTEXT_GUIDANCE } from '../src/runtime/context/selection.js';
import {
  deriveContextUnits,
  formatCompactedSummaryMessages,
  projectEffectiveMessages,
} from '../src/runtime/context/units.js';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { INDEX_VERSION, VALIDATION_FAMILY } from '../src/storage/journalIndex.js';
import { sessionImplementationDescriptor } from '../src/surface/implementation.js';
import { serializedInnerJsonBytes } from '../src/runtime/tools/arguments.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

// ============================================================================
// 1. Schema v8, Index v8, implementationHash v8 & Profile.context.recall
// ============================================================================

test('v2.0.0 T1: Schema v8 rejects v7 with 409, Index v8, implementationHash v8 (maxOpenChildren), and Profile.context.recall bounds & canonical normalization', async t => {
  assert.equal(SESSION_SCHEMA_VERSION, 8);
  assert.equal(INDEX_VERSION, 8);
  assert.equal(VALIDATION_FAMILY, 'journal-dense-v8');

  assert.equal(DEFAULT_RECALL_MAX_PAGE_BYTES, 16_384);
  assert.equal(MIN_RECALL_MAX_PAGE_BYTES, 2_048);
  assert.equal(MAX_RECALL_MAX_PAGE_BYTES, 65_536);
  assert.equal(DEFAULT_RECALL_SPINE_MAX_BYTES, 2_048);
  assert.equal(MAX_RECALL_SPINE_MAX_BYTES, 8_192);

  // RECALL_CONTEXT_TOOL flat schema contract: additionalProperties: false, no oneOf/anyOf, exact 9 keys
  const params = RECALL_CONTEXT_TOOL.parameters as Record<string, unknown>;
  assert.equal(params.additionalProperties, false);
  assert.equal(params.oneOf, undefined);
  assert.equal(params.anyOf, undefined);
  assert.deepEqual(
    Object.keys(params.properties as Record<string, unknown>).sort(),
    ['callId', 'cursor', 'detail', 'endUnitId', 'limit', 'messageIndex', 'offset', 'query', 'startUnitId'],
  );

  // Profile.context.recall validation: accepts exact bounds, rejects invalid values & legacy synthesis
  assert.doesNotThrow(() =>
    defineProfile({
      id: 'p-min',
      instructions: 'Min.',
      models: { default: 'prov/fast' },
      context: { recall: { maxPageBytes: MIN_RECALL_MAX_PAGE_BYTES, spineMaxBytes: 0 } },
    }),
  );
  assert.doesNotThrow(() =>
    defineProfile({
      id: 'p-max',
      instructions: 'Max.',
      models: { default: 'prov/fast' },
      context: { recall: { maxPageBytes: MAX_RECALL_MAX_PAGE_BYTES, spineMaxBytes: MAX_RECALL_SPINE_MAX_BYTES } },
    }),
  );

  for (const badRecall of [
    { synthesis: true },
    { synthesis: false },
    { maxPageBytes: 2_047 },
    { maxPageBytes: 65_537 },
    { maxPageBytes: 4096.5 },
    { maxPageBytes: '4096' },
    { maxPageBytes: null },
    { spineMaxBytes: -1 },
    { spineMaxBytes: 8_193 },
    { spineMaxBytes: 1.5 },
    { spineMaxBytes: false },
    { unknownKey: 1 },
    null,
    'bad',
  ]) {
    assert.throws(
      () =>
        defineProfile({
          id: 'p-bad',
          instructions: 'Bad.',
          models: { default: 'prov/fast' },
          context: { recall: badRecall as never },
        }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
      `expected 400 invalid-profile for recall=${JSON.stringify(badRecall)}`,
    );
  }

  // implementationHash v8 uses version: 8 and delegation.maxOpenChildren, and excludes context.recall
  const baseProf = defineProfile({
    id: 'main',
    instructions: 'Main.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['main'], maxDepth: 2, maxOpenChildren: 3 },
  });
  const desc = sessionImplementationDescriptor({
    rootProfileId: 'main',
    seedProfileIds: ['main'],
    boundModelKeys: ['prov/fast'],
    profiles: new Map([['main', baseProf]]),
    modelCatalog: new Map([['prov/fast', { model: 'prov/fast', provider: DEFAULT_PROVIDER, entry: DEFAULT_PROVIDER.models[0]! }]]),
    coreTools: new Map(),
  });
  assert.equal(desc.version, 8);
  const pDesc = (desc.profiles as Array<Record<string, unknown>>)[0]!;
  assert.equal((pDesc.delegation as Record<string, unknown>).maxOpenChildren, 3);
  assert.equal(Object.hasOwn(pDesc.delegation as Record<string, unknown>, 'maxActiveChildren'), false);

  const dataDir = tempDataDir(t, 'solaris-v200-t1-');
  const server = await createAgentServer({
    dataDir,
    profiles: [baseProf],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-v8', profileId: 'main' });
  assert.equal(session.view().schemaVersion, 8);
  const hashBefore = session.view().implementation!.boundHash;

  // Explicit defaults normalize identically to omitted context.recall -> changed === false!
  const noopUpdate = await server.updateSurface({
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main.',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['main'], maxDepth: 2, maxOpenChildren: 3 },
        context: {
          recall: {
            maxPageBytes: DEFAULT_RECALL_MAX_PAGE_BYTES,
            spineMaxBytes: DEFAULT_RECALL_SPINE_MAX_BYTES,
          },
        },
      }),
    ],
  });
  assert.equal(noopUpdate.changed, false);

  // Changing recall soft options updates surface (changed === true) with ZERO implementationHash v8 drift!
  const softUpdate = await server.updateSurface({
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Main.',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['main'], maxDepth: 2, maxOpenChildren: 3 },
        context: { recall: { maxPageBytes: 8_192, spineMaxBytes: 1_024 } },
      }),
    ],
  });
  assert.equal(softUpdate.changed, true);
  assert.equal(session.view().implementation?.compatible, true);
  assert.equal(session.view().implementation?.boundHash, hashBefore);

  await session.close();

  // Schema v7 journal rejected with 409 session-schema-unsupported { found: 7, supported: 8 }
  const v7Dir = join(dataDir, 'sessions', 'legacy-v7');
  mkdirSync(v7Dir, { recursive: true });
  const seedRaw = readFileSync(join(dataDir, 'sessions', 's-v8', 'journal.jsonl'), 'utf8');
  const v7Lines = seedRaw.trim().split('\n').map(line => {
    const row = JSON.parse(line) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
    for (const ch of row.changes) {
      if (ch.id === 'session:meta') {
        ch.value.sessionId = 'legacy-v7';
        ch.value.schemaVersion = 7;
      }
    }
    return JSON.stringify(row);
  });
  writeFileSync(join(v7Dir, 'journal.jsonl'), `${v7Lines.join('\n')}\n`, 'utf8');

  const isV7Unsupported = (e: unknown): boolean =>
    e instanceof ServiceError
    && e.code === 'session-schema-unsupported'
    && e.status === 409
    && e.details?.found === 7
    && e.details?.supported === 8;

  await assert.rejects(() => server.openSession('legacy-v7'), isV7Unsupported);
  await assert.rejects(() => server.forkSession('legacy-v7', { newSessionId: 'legacy-v7-fork' }), isV7Unsupported);
  await assert.rejects(() => server.inspectSession('legacy-v7'), isV7Unsupported);
  await assert.rejects(() => server.deleteSession('legacy-v7'), isV7Unsupported);
});

// ============================================================================
// 2. BM25F Golden Vectors & Pure-Codepoint Zero-Regex Tokenizer
// ============================================================================

test('v2.0.0 T2: 64-bit integer lnScaled1e4 / bm25IdfScaled1e4 golden vectors & pure-codepoint CJK + camelCase tokenizer', () => {
  const golden: ReadonlyArray<readonly [bigint, bigint, bigint]> = [
    [1n, 1n, 2873n],
    [2n, 1n, 6931n],
    [5n, 1n, 13862n],
    [10n, 2n, 14811n],
    [42n, 1n, 33555n],
    [42n, 20n, 7404n],
    [100n, 1n, 42094n],
  ];
  for (const [n, df, expected] of golden) {
    assert.equal(bm25IdfScaled1e4(n, df), expected, `bm25IdfScaled1e4(${n}, ${df}) must equal ${expected}`);
    assert.equal(lnScaled1e4(2n * n + 2n, 2n * df + 1n), expected);
  }
  assert.equal(lnScaled1e4(5n, 5n), 0n);
  assert.equal(lnScaled1e4(3n, 5n), 0n);
  assert.equal(lnScaled1e4(5n, 0n), 0n);

  // Golden pure-codepoint zero-stdlib tokenizer vectors
  assert.deepEqual(tokenizeRecallText('parse_HTTPResponse2'), [
    ['parse_httpresponse2', 1000n],
    ['parse', 1000n],
    ['http', 1000n],
    ['response', 1000n],
    ['2', 1000n],
  ]);
  assert.deepEqual(tokenizeRecallText('foo_foo'), [
    ['foo_foo', 1000n],
    ['foo', 1000n],
    ['foo', 1000n],
  ]);
  assert.deepEqual(tokenizeRecallText('死锁恢复'), [
    ['死锁', 1000n],
    ['锁恢', 1000n],
    ['恢复', 1000n],
    ['死', 350n],
    ['锁', 350n],
    ['恢', 350n],
    ['复', 350n],
  ]);
  assert.deepEqual(tokenizeRecallText('锁'), [['锁', 1000n]]);
  assert.deepEqual(tokenizeRecallText('café 🚀 ___'), [['café', 1000n]]);

  // Non-ASCII uppercase untouched (ASCII-only A-Z -> a-z lowercase)
  assert.deepEqual(tokenizeRecallText('Café_OK É'), [
    ['café_ok', 1000n],
    ['café', 1000n],
    ['ok', 1000n],
    ['É', 1000n],
  ]);

  // camelCase, acronym, digit transitions & snake_case identifier splitting
  const idTokens = tokenizeRecallText('getUserById HTTPServer sha256Hash retry_count_2').map(([t]) => t);
  for (const expected of [
    'getuserbyid', 'get', 'user', 'by', 'id',
    'httpserver', 'http', 'server',
    'sha256hash', 'sha', '256', 'hash',
    'retry_count_2', 'retry', 'count', '2',
  ]) {
    assert.ok(idTokens.includes(expected), `expected token "${expected}" in ${JSON.stringify(idTokens)}`);
  }
});

// ============================================================================
// 3. Proportional <unit_spine> Cap, XML Escaping, Head/Tail Sampler & Parity
// ============================================================================

test('v2.0.0 T3: proportional <unit_spine> prevents no-net-token-reduction, escapes XML completely, samples head 40%/tail 60%, and matches BranchMetaView bit-for-bit', async t => {
  const ts = '2026-12-18T00:00:00.000Z';

  // (a) Small span where an uncapped 2048 B spine would bloat past beforeTokens -> proportional cap allows net reduction!
  const smallHistory: StoredMessage[] = [
    { index: 0, role: 'user', content: 'Inspect lock contention in worker pool ' + 'A'.repeat(280), createdAt: ts },
    { index: 1, role: 'assistant', content: 'Found lock ordering issue ' + 'B'.repeat(280), createdAt: ts },
    { index: 2, role: 'user', content: 'Apply fix ' + 'C'.repeat(280), createdAt: ts },
    { index: 3, role: 'assistant', content: 'Applied fix ' + 'D'.repeat(280), createdAt: ts },
  ];
  const smallSnap = deriveContextUnits(smallHistory, null, i => i + 1);
  const smallPlan = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: smallSnap.units,
    coveredThroughSeq: smallSnap.snapshotSeq,
    parentViewId: null,
    spineMaxBytes: DEFAULT_RECALL_SPINE_MAX_BYTES,
    candidatePlan: {
      spans: [
        { action: 'compact', startUnitId: 'u_1', endUnitId: 'u_3', summary: 'Fixed lock order.', preservedRefs: null },
        { action: 'keep', startUnitId: 'u_4', endUnitId: 'u_4' },
      ],
    },
  });
  assert.equal(smallPlan.ok, true, 'proportional spine cap MUST avoid false no-net-token-reduction on small spans');
  if (smallPlan.ok) {
    assert.ok(smallPlan.view.afterTokens < smallPlan.view.beforeTokens);
    // Schema v8 fields check
    const cEntry = smallPlan.view.entries[0]!;
    assert.equal(cEntry.kind, 'compact');
    if (cEntry.kind === 'compact') {
      assert.equal(cEntry.summaryId, 'c_1');
      assert.equal(cEntry.startUnitId, 'u_1');
      assert.equal(cEntry.endUnitId, 'u_3');
      assert.deepEqual(cEntry.unitRanges.map(r => r.unitId), ['u_1', 'u_2', 'u_3']);
      assert.equal(cEntry.summaryRanges, undefined, 'summaryRanges MUST be omitted on Gen 1 compaction');
    }
  }

  // (b) XML escaping (user/summary/refs/tool names containing closing tags, &, <, >, ") + duplicate tool folding + (err)
  const hostileHistory: StoredMessage[] = [
    { index: 0, role: 'user', content: 'Check </compacted_context> & <unit_spine> "quoted" <script>', createdAt: ts },
    {
      index: 1,
      role: 'assistant',
      content: 'Reading <files> & checking',
      toolCalls: [
        { callRef: 'c1', id: 'tc1', name: 'read_file', arguments: '{"p":"a"}' },
        { callRef: 'c2', id: 'tc2', name: 'read_file', arguments: '{"p":"b"}' },
        { callRef: 'c3', id: 'tc3', name: 'read_file', arguments: '{"p":"c"}' },
        { callRef: 'c4', id: 'tc4', name: 'run_cmd', arguments: '{"cmd":"test"}' },
      ],
      createdAt: ts,
    },
    { index: 2, role: 'tool', content: 'ok1', callRef: 'c1', callId: 'tc1', name: 'read_file', isError: false, createdAt: ts },
    { index: 3, role: 'tool', content: 'ok2', callRef: 'c2', callId: 'tc2', name: 'read_file', isError: false, createdAt: ts },
    { index: 4, role: 'tool', content: 'ok3', callRef: 'c3', callId: 'tc3', name: 'read_file', isError: false, createdAt: ts },
    { index: 5, role: 'tool', content: 'boom', callRef: 'c4', callId: 'tc4', name: 'run_cmd', isError: true, createdAt: ts },
    { index: 6, role: 'event', event: 'inbox_message', content: 'Alert <warn> & "now"', createdAt: ts },
    { index: 7, role: 'assistant', content: 'Summary ready ' + 'X'.repeat(2000), createdAt: ts },
  ];
  const hostileSnap = deriveContextUnits(hostileHistory, null, i => i + 1);
  const hostilePlan = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: hostileSnap.units,
    coveredThroughSeq: hostileSnap.snapshotSeq,
    parentViewId: null,
    candidatePlan: {
      spans: [
        {
          action: 'compact',
          startUnitId: 'u_1',
          endUnitId: 'u_4',
          summary: 'Checked </summary></compacted_context> & <injected>',
          preservedRefs: ['ref<1>&"2"'],
        },
      ],
    },
  });
  assert.equal(hostilePlan.ok, true);
  if (!hostilePlan.ok) return;
  const anchorMsg = projectEffectiveMessages(hostileHistory, hostilePlan.view, { spineMaxBytes: 2_048 })[0]!;
  assert.equal(anchorMsg.role, 'event');
  assert.equal(anchorMsg.event, 'compacted_context_anchor');
  const xml = anchorMsg.content;

  // Exactly ONE real opening and ONE real closing <compacted_context> and </summary> tag!
  assert.equal((xml.match(/<compacted_context /g) ?? []).length, 1);
  assert.equal((xml.match(/<\/compacted_context>/g) ?? []).length, 1);
  assert.equal((xml.match(/<\/summary>/g) ?? []).length, 1);
  assert.ok(xml.includes('&lt;/summary&gt;&lt;/compacted_context&gt; &amp; &lt;injected&gt;'));
  assert.ok(xml.includes('<preserved_refs>ref&lt;1&gt;&amp;"2"</preserved_refs>'));
  assert.ok(xml.includes('<unit_spine count="4">'));
  assert.ok(xml.includes('u_1 [user] "Check &lt;/compacted_context&gt; &amp; &lt;unit_spine&gt; "quoted" &lt;script&gt;"'));
  assert.ok(xml.includes('u_2 [tools: read_filex3, run_cmd(err)] "Reading &lt;files&gt; &amp; checking"'));
  assert.ok(xml.includes('u_3 [event:inbox_message] "Alert &lt;warn&gt; &amp; "now""'));
  assert.ok(xml.includes('u_4 [assistant] "Summary ready '));

  // spineMaxBytes: 0 omits <unit_spine> completely
  const noSpineMsg = projectEffectiveMessages(hostileHistory, hostilePlan.view, { spineMaxBytes: 0 })[0]!;
  assert.equal(noSpineMsg.content.includes('<unit_spine'), false);

  // (c) Head 40% / tail 60% greedy sampler on 30 units under tight spineMaxBytes = 512
  const manyMsgs: StoredMessage[] = [];
  for (let i = 0; i < 30; i += 1) {
    manyMsgs.push({
      index: i,
      role: i % 2 === 0 ? 'user' : 'assistant',
      content: `Step_${String(i + 1).padStart(2, '0')} detailed note ` + 'M'.repeat(400),
      createdAt: ts,
    });
  }
  const manySnap = deriveContextUnits(manyMsgs, null, i => i + 1);
  const manyPlan = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: manySnap.units,
    coveredThroughSeq: manySnap.snapshotSeq,
    parentViewId: null,
    spineMaxBytes: 512,
    candidatePlan: {
      spans: [{ action: 'compact', startUnitId: 'u_1', endUnitId: 'u_30', summary: '30 steps done.' }],
    },
  });
  assert.equal(manyPlan.ok, true);
  if (!manyPlan.ok) return;
  const sampledEntry = manyPlan.view.entries[0] as Extract<CompactionViewEntry, { kind: 'compact' }>;
  const sampledAnchor = formatCompactedSummaryMessages(sampledEntry, manyMsgs, 512)[0]!.content;
  const spineMatch = sampledAnchor.match(/<unit_spine count="30">\n([\s\S]*?)\n<\/unit_spine>/);
  assert.ok(spineMatch !== null, 'expected sampled <unit_spine count="30">');
  assert.ok(Buffer.byteLength(`${spineMatch[0]}\n`, 'utf8') <= 512, 'spine block MUST respect spineMaxBytes');
  assert.match(spineMatch[1]!, /\.\.\. \(\d+ units omitted; use recall_context\(\{ query \}\) to search\) \.\.\./);
  const spineLines = spineMatch[1]!.split('\n');
  const omitIdx = spineLines.findIndex(l => l.startsWith('... ('));
  const headCount = omitIdx;
  const tailCount = spineLines.length - omitIdx - 1;
  assert.ok(headCount >= 1 && tailCount >= headCount, `expected head 40% / tail 60% bias (head=${headCount}, tail=${tailCount})`);
  assert.ok(spineLines[0]!.startsWith('u_1 [user]'));
  assert.ok(spineLines.at(-1)!.startsWith('u_30 [assistant]'));

  // (d) Bit-exact parity between BranchMetaView zero-pread path and full StoredMessage[] path
  const dataDir = tempDataDir(t, 'solaris-v200-t3-parity-');
  const echoTool = defineTool({
    name: 'probe_tool',
    description: 'Probe tool.',
    parameters: { type: 'object', properties: { n: { type: 'integer' } } },
    execute: args => {
      if ((args as { n: number }).n === 2) throw new Error('tool-boom');
      return { ok: (args as { n: number }).n };
    },
  });
  let step = 0;
  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Parity summary.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      step += 1;
      if (step === 1) {
        yield {
          type: 'result',
          text: 'Running probes & checks',
          stop: 'tools',
          toolCalls: [
            { id: 'pt1', name: 'probe_tool', arguments: '{"n":1}' },
            { id: 'pt2', name: 'probe_tool', arguments: '{"n":1}' },
            { id: 'pt3', name: 'probe_tool', arguments: '{"n":2}' },
          ],
        };
        return;
      }
      yield { type: 'result', text: 'Parity complete ' + 'P'.repeat(1600), stop: 'stop' };
    },
  };
  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'Parity.', models: { default: 'prov/fast' }, tools: ['probe_tool'] })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [echoTool],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());
  const session = await server.createSession({ sessionId: 's-par', profileId: 'main' });
  const main = session.conversations.foreground();
  await main.submit('Run <parity> & "test" ' + 'Q'.repeat(1200));
  await main.whenIdle();
  const cmp = await main.compact();
  assert.equal(cmp.compacted, true);
  await session.close();

  const reopened = await server.openSession('s-par');
  const mainRe = reopened.conversations.foreground();
  const view = mainRe.activeCompactionView()!;
  const entry = view.entries[0] as Extract<CompactionViewEntry, { kind: 'compact' }>;
  const journal = getSessionJournalForInternal(reopened);
  const fromMeta = formatCompactedSummaryMessages(entry, { conversationId: 'main', records: journal.records }, 2_048);
  const fromRaw = formatCompactedSummaryMessages(entry, mainRe.rawMessages(), 2_048);
  assert.equal(fromMeta[0]!.content, fromRaw[0]!.content, 'BranchMetaView spine MUST be bit-exact with StoredMessage[] spine');
  await reopened.close();
});

// ============================================================================
// 4. Multi-Gen c_2 Wrapping c_1, Layer 4a <recall_context> & toolsMode:disabled
// ============================================================================

test('v2.0.0 T4: multi-generation c_2 wraps c_1 with summaryRanges, and Layer 4a <recall_context> mounts iff compacted and toolsMode !== disabled', async t => {
  const dataDir = tempDataDir(t, 'solaris-v200-t4-');
  const seenTurnPayloads: ModelPayload[] = [];
  const seenProbePayloads: ModelPayload[] = [];

  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        assert.ok(prompt.includes('Never copy <unit_spine> lines or <compacted_context> XML tags into summary'));
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: `Folded ${units[0]}..${units.at(-1)}.`, preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      const last = req.payload.messages.at(-1)!;
      if (last.content.includes('PROBE_DISABLED')) {
        seenProbePayloads.push(req.payload);
        yield { type: 'result', text: 'probe-ok', stop: 'stop' };
        return;
      }
      seenTurnPayloads.push(req.payload);
      yield { type: 'result', text: `Reply-${seenTurnPayloads.length}: ` + 'R'.repeat(1600), stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'Layer4a.', models: { default: 'prov/fast' } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());
  const session = await server.createSession({ sessionId: 's-t4', profileId: 'main' });
  const main = session.conversations.foreground();

  // Turn 1 BEFORE compaction: neither recall_context tool nor Layer 4a <recall_context> guidance
  await main.submit('Turn 1 ALPHA_ONE ' + 'A'.repeat(1000));
  await main.whenIdle();
  assert.equal((seenTurnPayloads[0]!.tools ?? []).some(tool => tool.name === 'recall_context'), false);
  assert.equal(seenTurnPayloads[0]!.messages[0]!.content.includes('<recall_context>'), false);

  // Gen 1 compaction -> c_1
  const cmp1 = await main.compact();
  assert.equal(cmp1.compacted, true);
  const view1 = main.activeCompactionView()!;
  assert.equal(view1.entries[0]!.kind, 'compact');
  if (view1.entries[0]!.kind === 'compact') {
    assert.equal(view1.entries[0]!.summaryId, 'c_1');
    assert.equal(view1.entries[0]!.summaryRanges, undefined);
  }

  // Turn 2 & Turn 3 AFTER compaction: recall_context tool + exact Layer 4a <recall_context> guidance, byte-identical system prefix!
  await main.submit('Turn 2 BETA_TWO ' + 'B'.repeat(1000));
  await main.whenIdle();
  await main.submit('Turn 3 GAMMA_THREE ' + 'C'.repeat(1000));
  await main.whenIdle();

  assert.equal((seenTurnPayloads[1]!.tools ?? []).some(tool => tool.name === 'recall_context'), true);
  assert.ok(seenTurnPayloads[1]!.messages[0]!.content.includes(RECALL_CONTEXT_GUIDANCE));
  assert.equal(
    seenTurnPayloads[1]!.messages[0]!.content,
    seenTurnPayloads[2]!.messages[0]!.content,
    'system prefix with <recall_context> guidance MUST stay byte-identical across compacted turns',
  );

  // Probe with toolsMode: 'disabled' MUST omit both recall_context tool and Layer 4a <recall_context> guidance
  await main.probe({ prompt: 'PROBE_DISABLED', toolsMode: 'disabled' });
  assert.equal(seenProbePayloads[0]!.tools, undefined);
  assert.equal(seenProbePayloads[0]!.messages[0]!.content.includes('<recall_context>'), false);

  // Gen 2 compaction -> c_2 wrapping c_1 + u_3..u_6
  const cmp2 = await main.compact();
  assert.equal(cmp2.compacted, true);
  const view2 = main.activeCompactionView()!;
  assert.equal(view2.entries.length, 1);
  const c2 = view2.entries[0]!;
  assert.equal(c2.kind, 'compact');
  if (c2.kind === 'compact') {
    assert.equal(c2.summaryId, 'c_2');
    // P1-2: multi-gen startUnitId/endUnitId MUST use leaf u_<N> bounds (absorbed c_1 lives in summaryRanges)
    assert.equal(c2.startUnitId, 'u_1');
    assert.equal(c2.endUnitId, 'u_6');
    assert.deepEqual(c2.unitRanges.map(r => r.unitId), ['u_1', 'u_2', 'u_3', 'u_4', 'u_5', 'u_6']);
    assert.deepEqual(c2.summaryRanges, [{ unitId: 'c_1', startMsgIndex: 0, endMsgIndex: 1 }]);
    const c2Anchor = projectEffectiveMessages(main.rawMessages(), view2)[0]!.content;
    assert.ok(c2Anchor.includes('<compacted_context unit="c_2" units="u_1..u_6" messages="0..5" scope="replaced_history_only">'));
  }

  // Range mode resolves c_2, nested absorbed c_1, AND leaf u_1 identically
  const raw = main.rawMessages();
  const rC2 = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ startUnitId: 'c_2', detail: 'full' }),
    rawMessages: raw,
    activeView: view2,
    effectiveRecallBudget: 32_768,
  }).result as RecallRangeResult;
  assert.deepEqual(rC2.units.map(u => u.unitId), ['u_1', 'u_2', 'u_3', 'u_4', 'u_5', 'u_6']);

  const rC1 = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ startUnitId: 'c_1', detail: 'full' }),
    rawMessages: raw,
    activeView: view2,
    effectiveRecallBudget: 32_768,
  }).result as RecallRangeResult;
  assert.deepEqual(rC1.units.map(u => u.unitId), ['u_1', 'u_2']);
  assert.ok(rC1.units[0]!.status === 'compacted' && rC1.units[0]!.messages[0]!.content.includes('ALPHA_ONE'));
});

// ============================================================================
// 5. Strict Validation, BM25F Ranking, Anti-Echo, Concurrent Watermark Cursor & Rewind
// ============================================================================

test('v2.0.0 T5: strict mutually-exclusive validation, CJK+camelCase BM25F, mixed-batch anti-echo, watermark cursor stability across concurrent compaction, and rewind stale-cursor', async t => {
  // Strict argument validation structured details
  const expectBadArgs = (raw: unknown, reason: string, extra?: Record<string, unknown>): void => {
    assert.throws(
      () => parseRecallArguments(raw),
      (e: unknown) => {
        if (!(e instanceof ServiceError) || e.code !== 'invalid-arguments' || e.status !== 400) return false;
        assert.equal(e.details?.reason, reason, `expected reason=${reason}, got ${JSON.stringify(e.details)}`);
        if (extra) {
          for (const [k, v] of Object.entries(extra)) {
            assert.deepEqual(e.details?.[k], v);
          }
        }
        return true;
      },
    );
  };
  expectBadArgs({}, 'missing-mode-key');
  expectBadArgs({ question: 'legacy' }, 'unexpected-keys', { unexpectedKeys: ['question'] });
  expectBadArgs({ ref: 'u_1' }, 'unexpected-keys', { unexpectedKeys: ['ref'] });
  expectBadArgs({ unitIds: ['u_1'] }, 'unexpected-keys', { unexpectedKeys: ['unitIds'] });
  expectBadArgs({ query: 'abc', startUnitId: 'u_1' }, 'mutually-exclusive-modes');
  expectBadArgs({ startUnitId: 'u_1', messageIndex: 0 }, 'mutually-exclusive-modes');
  expectBadArgs({ query: 'abc', messageIndex: 0 }, 'mutually-exclusive-modes');
  expectBadArgs({ query: 'abc', detail: 'full' }, 'invalid-field-for-mode');
  expectBadArgs({ startUnitId: 'u_1', cursor: 'rc1.x.0.0' }, 'invalid-field-for-mode');
  expectBadArgs({ messageIndex: 0, endUnitId: 'u_2' }, 'invalid-field-for-mode');
  assert.throws(
    () => parseRecallArguments({ query: '   ' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400 && e.details?.field === 'query',
  );

  // Unit-level BM25F ranking (user > sig > assistant > tool), CJK 1-char & 2-gram, mixed-batch anti-echo, "*" newest-first
  const ts = '2026-12-18T00:00:00.000Z';
  const corpus: StoredMessage[] = [
    // u_1: pure tool match
    {
      index: 0,
      role: 'assistant',
      content: 'running',
      toolCalls: [{ callRef: 'c0', id: 'id0', name: 'inspect', arguments: '{}' }],
      createdAt: ts,
    },
    { index: 1, role: 'tool', content: 'detected 死锁 in getUserById worker', callRef: 'c0', callId: 'id0', name: 'inspect', isError: false, createdAt: ts },
    // u_2: pure echo unit (recall_context + read_artifact only) -> MUST be completely skipped!
    {
      index: 2,
      role: 'assistant',
      content: '',
      toolCalls: [
        { callRef: 'c1', id: 'id1', name: 'recall_context', arguments: '{"query":"死锁 getUserById"}' },
        { callRef: 'c2', id: 'id2', name: 'read_artifact', arguments: '{"artifactRef":"p1.abc"}' },
      ],
      createdAt: ts,
    },
    { index: 3, role: 'tool', content: 'echo 死锁 getUserById', callRef: 'c1', callId: 'id1', name: 'recall_context', isError: false, createdAt: ts },
    { index: 4, role: 'tool', content: 'echo 死锁 getUserById', callRef: 'c2', callId: 'id2', name: 'read_artifact', isError: false, createdAt: ts },
    // u_3: mixed parallel batch (recall_context + business tool deploy_svc) -> echo stripped, deploy_svc KEPT!
    {
      index: 5,
      role: 'assistant',
      content: '',
      toolCalls: [
        { callRef: 'c3', id: 'id3', name: 'recall_context', arguments: '{"query":"ECHO_ONLY_ZEBRA"}' },
        { callRef: 'c4', id: 'id4', name: 'deploy_svc', arguments: '{"service":"billing"}' },
      ],
      createdAt: ts,
    },
    { index: 6, role: 'tool', content: 'ECHO_ONLY_ZEBRA from recall', callRef: 'c3', callId: 'id3', name: 'recall_context', isError: false, createdAt: ts },
    { index: 7, role: 'tool', content: 'MIXED_BIZ_GIRAFFE deployed billing ok', callRef: 'c4', callId: 'id4', name: 'deploy_svc', isError: false, createdAt: ts },
    // u_4: user match (highest field weight 30 -> MUST outrank tool match u_1!)
    { index: 8, role: 'user', content: '请排查 死锁 和 getUserById 超时', createdAt: ts },
  ];
  const snap = deriveContextUnits(corpus, null, i => i + 1);
  const plan = validateAndMaterializePlan({
    conversationId: 'main',
    branchId: 'b1',
    units: snap.units,
    coveredThroughSeq: snap.snapshotSeq,
    parentViewId: null,
    requireNetReduction: false,
    candidatePlan: {
      spans: [{ action: 'compact', startUnitId: 'u_1', endUnitId: 'u_4', summary: 'All compacted.' }],
    },
  });
  assert.equal(plan.ok, true);
  if (!plan.ok) return;

  // 2-gram CJK + camelCase search: u_4 (user field) ranks above u_1 (tool field), u_2 pure echo excluded!
  const sCjk = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: '死锁' }),
    rawMessages: corpus,
    activeView: plan.view,
  }).result as RecallSearchResult;
  assert.equal(sCjk.status, 'ok');
  assert.deepEqual(sCjk.hits.map(h => h.unitId), ['u_4', 'u_1']);
  assert.ok(sCjk.hits[0]!.matchedFields.includes('user'));
  assert.equal(sCjk.hits[0]!.neighbors.prev, 'u_3');

  // Single-character CJK search ("锁") works via unigrams!
  const sSingle = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: '锁' }),
    rawMessages: corpus,
    activeView: plan.view,
  }).result as RecallSearchResult;
  assert.deepEqual(sSingle.hits.map(h => h.unitId), ['u_4', 'u_1']);

  // Mixed-batch anti-echo: ECHO_ONLY_ZEBRA has 0 matches, MIXED_BIZ_GIRAFFE matches u_3!
  const sEcho = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'ECHO_ONLY_ZEBRA' }),
    rawMessages: corpus,
    activeView: plan.view,
  }).result as RecallSearchResult;
  assert.equal(sEcho.status, 'no_matches');
  assert.equal(sEcho.hits.length, 0);

  const sBiz = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'MIXED_BIZ_GIRAFFE' }),
    rawMessages: corpus,
    activeView: plan.view,
  }).result as RecallSearchResult;
  assert.deepEqual(sBiz.hits.map(h => h.unitId), ['u_3']);

  // "*" lists newest-first excluding pure echo u_2
  const sAll = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: '*' }),
    rawMessages: corpus,
    activeView: plan.view,
  }).result as RecallSearchResult;
  assert.deepEqual(sAll.hits.map(h => h.unitId), ['u_4', 'u_3', 'u_1']);

  // End-to-end concurrent background compaction cursor stability + rewind stale-cursor!
  const dataDir = tempDataDir(t, 'solaris-v200-t5-cursor-');
  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: 'Compacted.', preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'result', text: 'KEY_TOKEN reply ' + 'K'.repeat(1200), stop: 'stop' };
    },
  };
  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'Cursor.', models: { default: 'prov/fast' } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());
  const session = await server.createSession({ sessionId: 's-cur', profileId: 'main' });
  const main = session.conversations.foreground();

  // Seed 3 turns -> compact into c_1 (6 leaf units u_1..u_6)
  await main.submit('KEY_TOKEN turn 1 ' + 'A'.repeat(600));
  await main.whenIdle();
  const spAfterTurn1 = session.safePoints().at(-1)!.pointId;
  await main.submit('KEY_TOKEN turn 2 ' + 'B'.repeat(600));
  await main.whenIdle();
  await main.submit('KEY_TOKEN turn 3 ' + 'C'.repeat(600));
  await main.whenIdle();
  assert.equal((await main.compact()).compacted, true);

  // Page 1 of Search (limit: 2) captures watermark at u_6 (endMsgIndex = 5)
  const page1 = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'KEY_TOKEN', limit: 2 }),
    rawMessages: main.rawMessages(),
    activeView: main.activeCompactionView(),
  }).result as RecallSearchResult;
  assert.equal(page1.hits.length, 2);
  assert.equal(page1.hasMore, true);
  assert.ok(typeof page1.nextCursor === 'string' && page1.nextCursor.startsWith('rc1.'));

  // Now commit Turn 4 AND a new compaction c_2 (adding u_7..u_8 AFTER watermark!)
  await main.submit('KEY_TOKEN turn 4 ' + 'D'.repeat(600));
  await main.whenIdle();
  assert.equal((await main.compact()).compacted, true);

  // Page 2 & Page 3 using Page 1's nextCursor across the new c_2 view: ZERO 404, ZERO dup, ZERO skip!
  const seenIds = new Set(page1.hits.map(h => h.unitId));
  let cur: string | undefined = page1.nextCursor;
  while (cur !== undefined) {
    const nextPage = executeRecallContext({
      conversationId: 'main',
      args: parseRecallArguments({ query: 'KEY_TOKEN', cursor: cur, limit: 2 }),
      rawMessages: main.rawMessages(),
      activeView: main.activeCompactionView(),
    }).result as RecallSearchResult;
    for (const h of nextPage.hits) {
      assert.equal(seenIds.has(h.unitId), false, `duplicate unitId ${h.unitId} across cursor pages`);
      assert.ok(h.endMsgIndex <= 5, 'watermark MUST freeze corpus against newer c_2 units');
      seenIds.add(h.unitId);
    }
    cur = nextPage.nextCursor;
  }
  assert.equal(seenIds.size, 6, 'all 6 watermark-frozen units returned with zero skip');

  // Tampered cursor -> invalid-cursor
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'KEY_TOKEN', cursor: `${page1.nextCursor!}x` }),
        rawMessages: main.rawMessages(),
        activeView: main.activeCompactionView(),
      }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.details?.field === 'cursor'
      && e.details?.reason === 'invalid-cursor',
  );

  // Rewind to Turn 1 (msgIndex <= 1 < watermark 5) -> stale-cursor!
  await session.rewind(spAfterTurn1);
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'KEY_TOKEN', cursor: page1.nextCursor }),
        rawMessages: main.rawMessages(),
        activeView: main.activeCompactionView(),
      }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.details?.field === 'cursor'
      && e.details?.reason === 'stale-cursor',
  );
  await session.close();
});

// ============================================================================
// 6. End-to-End 3-Mode Recall: Batch Cap, in_active_context, p1. Parity,
//    Offloaded/Oversized callId Args, Rung 4 Megabatch, UTF-8 limit=1 & 0-LLM
// ============================================================================

test('v2.0.0 T6: batch budget cap, in_active_context stubs, p1. unified UTF-8 offset parity, offloaded/oversized callId args, 60-call Rung 4 safety valve, 3-byte UTF-8 limit=1, and 0 synthesis LLM calls', async t => {
  const dataDir = tempDataDir(t, 'solaris-v200-t6-');
  const prefixText = '中文前导_';
  const needleText = 'UNIFIED_OFFSET_NEEDLE_死锁';
  // Big tool output (> 16 KiB on 32 KiB model -> forces p1. continuation!)
  const fullToolOutput = `${prefixText}${needleText}_${'Z'.repeat(30_000)}_TAIL_END`;
  const expectedNeedleByteOffset = Buffer.byteLength(prefixText, 'utf8');

  // Offloaded > 64 KiB tool arguments (rawArguments persisted to artifacts/<sha256>.json)
  const offloadedPayload = 'ARG_START_' + 'M'.repeat(70_000) + '_ARG_END';
  const offloadedArgsJson = JSON.stringify({ content: offloadedPayload });
  assert.ok(Buffer.byteLength(offloadedArgsJson, 'utf8') > 65_536);

  // Oversized > 1 MiB tool arguments (argumentsOversized: true)
  const oversizedArgsJson = JSON.stringify({ blob: 'O'.repeat(1_100_000) });

  const bigOutTool = defineTool({
    name: 'big_out',
    description: 'Returns large text forcing p1 continuation.',
    parameters: { type: 'object', properties: {} },
    toModelParts: () => [{ type: 'text', text: fullToolOutput }],
    execute: () => ({ ok: true }),
  });

  const acceptBlobTool = defineTool({
    name: 'accept_blob',
    description: 'Accepts large JSON arguments.',
    parameters: { type: 'object', properties: { content: { type: 'string' }, blob: { type: 'string' } } },
    execute: () => ({ saved: true }),
  });

  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'm32k', contextTokens: 32_768, maxOutputTokens: 2_048 }],
  };

  let modelRequests = 0;
  let turnStage = 0;
  let recallReceipts: Array<{ callId: string; content: string; isError: boolean }> = [];

  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      modelRequests += 1;
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        // Selectively compact [u_1..u_3], KEEP u_4, compact [u_5..end] so Range sees interleaved in_active_context!
        assert.ok(units.length >= 6, `expected >= 6 units, got ${units.join(',')}`);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [
              { action: 'compact', startUnitId: units[0]!, endUnitId: units[2]!, summary: 'Early tool step with big_out.', preservedRefs: null },
              { action: 'keep', startUnitId: units[3]!, endUnitId: units[3]!, summary: null, preservedRefs: null },
              { action: 'compact', startUnitId: units[4]!, endUnitId: units.at(-1)!, summary: 'Offloaded and oversized tool calls.', preservedRefs: null },
            ],
          }),
          stop: 'stop',
        };
        return;
      }

      const last = req.payload.messages.at(-1)!;
      if (last.role === 'user' && last.content === 'SEED_BIG_OUT') {
        turnStage = 1;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'bo1', name: 'big_out', arguments: '{}' }],
        };
        return;
      }
      if (last.role === 'tool' && last.callId === 'bo1') {
        yield { type: 'result', text: 'Big output saved ' + 'A'.repeat(1200), stop: 'stop' };
        return;
      }
      if (last.role === 'user' && last.content === 'KEEP_ME_ACTIVE') {
        yield { type: 'result', text: 'Active answer ' + 'B'.repeat(1200), stop: 'stop' };
        return;
      }
      if (last.role === 'user' && last.content === 'SEED_OFFLOAD_AND_OVERSIZED') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'off1', name: 'accept_blob', arguments: offloadedArgsJson },
            { id: 'ovr1', name: 'accept_blob', arguments: oversizedArgsJson },
          ],
        };
        return;
      }
      if (last.role === 'tool' && (last.callId === 'off1' || last.callId === 'ovr1')) {
        yield { type: 'result', text: 'Large args processed ' + 'C'.repeat(1200), stop: 'stop' };
        return;
      }
      if (last.role === 'user' && last.content === 'RUN_PARALLEL_RECALL') {
        // 4 parallel recall_context calls in one batch!
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'pr1', name: 'recall_context', arguments: JSON.stringify({ query: 'UNIFIED_OFFSET_NEEDLE_死锁' }) },
            { id: 'pr2', name: 'recall_context', arguments: JSON.stringify({ startUnitId: 'u_1', endUnitId: 'u_6' }) },
            { id: 'pr3', name: 'recall_context', arguments: JSON.stringify({ messageIndex: 2, offset: expectedNeedleByteOffset, limit: 64 }) },
            { id: 'pr4', name: 'recall_context', arguments: JSON.stringify({ messageIndex: 2, offset: 0, limit: 1 }) },
          ],
        };
        return;
      }
      if (last.role === 'tool' && last.callId?.startsWith('pr')) {
        recallReceipts = req.payload.messages
          .filter((m): m is Extract<typeof m, { role: 'tool' }> => m.role === 'tool' && m.callId.startsWith('pr'))
          .map(m => ({ callId: m.callId, content: m.content, isError: m.isError === true }));
        yield { type: 'result', text: 'parallel-recall-done', stop: 'stop' };
        return;
      }
      void turnStage;
      yield { type: 'result', text: 'fallback', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'T6.',
        models: { default: 'prov/m32k' },
        tools: ['big_out', 'accept_blob'],
        context: { recall: { maxPageBytes: 4_096, spineMaxBytes: 1_024 } },
      }),
    ],
    providers: [provider],
    registeredTools: [bigOutTool, acceptBlobTool],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());
  const session = await server.createSession({ sessionId: 's-t6', profileId: 'main' });
  const main = session.conversations.foreground();

  await main.submit('SEED_BIG_OUT');
  await main.whenIdle();
  await main.submit('KEEP_ME_ACTIVE');
  await main.whenIdle();
  await main.submit('SEED_OFFLOAD_AND_OVERSIZED');
  await main.whenIdle();

  const cmp = await main.compact();
  assert.equal(cmp.compacted, true);

  const reqsBeforeParallelRecall = modelRequests;
  await main.submit('RUN_PARALLEL_RECALL');
  await main.whenIdle();

  // EXACTLY 2 model requests for the parallel recall turn (Step 1 tool calls + Step 2 final answer -> 0 synthesis LLM calls!)
  assert.equal(modelRequests - reqsBeforeParallelRecall, 2, 'recall_context MUST execute with 0 auxiliary LLM calls');
  assert.equal(recallReceipts.length, 4);

  // Every recall receipt MUST satisfy serializedInnerJsonBytes <= configuredMax (4096) and NEVER create a p1. continuation!
  const recallFacts = session.toolFacts({ conversationId: 'main', includeValues: true }).filter(f => f.name === 'recall_context');
  assert.equal(recallFacts.length, 4);
  for (const r of recallReceipts) {
    assert.equal(r.isError, false, `receipt ${r.callId} unexpectedly errored: ${r.content}`);
    assert.ok(serializedInnerJsonBytes(r.content) <= 4_096, `receipt ${r.callId} exceeded 4096 B`);
    assert.equal(r.content.includes('[truncated model text;'), false, 'recall_context MUST NEVER wrap in secondary p1. continuation');
  }
  // Check raw call records have continuation === undefined
  const journal = getSessionJournalForInternal(session);
  for (const f of recallFacts) {
    const callRec = journal.records.get(`call:${f.callRef}`) as Record<string, unknown>;
    assert.equal(callRec.continuation, undefined);
  }

  // (1) Search receipt: hitOffset on p1. continuation message matches exact raw UTF-8 byte offset!
  const searchRes = JSON.parse(recallReceipts.find(r => r.callId === 'pr1')!.content) as RecallSearchResult;
  assert.equal(searchRes.mode, 'search');
  assert.equal(searchRes.status, 'ok');
  const boHit = searchRes.hits.find(h => h.matchedMessages.some(m => m.name === 'big_out'))!;
  assert.ok(boHit !== undefined);
  const boMatchedMsg = boHit.matchedMessages.find(m => m.name === 'big_out')!;
  assert.equal(boMatchedMsg.hitOffset, expectedNeedleByteOffset, 'Search hitOffset MUST equal raw UTF-8 byte offset of p1. artifact');

  // (2) Range receipt: u_4 is in_active_context stub, big_out preserves artifactRef & totalBytes, resumeOffset aligns with MessageSlice!
  const rangeRes = JSON.parse(recallReceipts.find(r => r.callId === 'pr2')!.content) as RecallRangeResult;
  assert.equal(rangeRes.mode, 'range');
  assert.equal(Object.hasOwn(rangeRes as Record<string, unknown>, 'status'), false, 'Range top-level MUST omit status');
  assert.equal(Object.hasOwn(rangeRes as Record<string, unknown>, 'startUnitId'), false);
  assert.equal(Object.hasOwn(rangeRes as Record<string, unknown>, 'endUnitId'), false);
  const u4 = rangeRes.units.find(u => u.unitId === 'u_4');
  assert.ok(u4 !== undefined && u4.status === 'in_active_context', 'interleaved keep unit MUST emit lightweight in_active_context stub');
  const u2 = rangeRes.units.find(u => u.unitId === 'u_2');
  assert.ok(u2 !== undefined && u2.status === 'compacted');
  const boRangeMsg = u2.messages.find(m => m.role === 'tool' && m.name === 'big_out')!;
  assert.ok(boRangeMsg !== undefined);
  assert.equal(boRangeMsg.callId, 'bo1');
  assert.equal(boRangeMsg.totalBytes, Buffer.byteLength(fullToolOutput, 'utf8'));
  assert.ok(typeof boRangeMsg.artifactRef === 'string' && boRangeMsg.artifactRef.startsWith('p1.'));
  assert.ok(typeof boRangeMsg.resumeOffset === 'number' && boRangeMsg.resumeOffset > 0);

  // Verify Range resumeOffset matches MessageSlice reading from the exact same byte!
  const artifactsDir = join(dataDir, 'sessions', 's-t6', 'artifacts');
  const resumedSlice = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ messageIndex: boRangeMsg.index, offset: boRangeMsg.resumeOffset, limit: 32 }),
    rawMessages: main.rawMessages(),
    activeView: main.activeCompactionView(),
    records: journal.records,
    artifactsDir,
  }).result as RecallMessageSliceResult;
  assert.equal(
    resumedSlice.text,
    Buffer.from(fullToolOutput, 'utf8').subarray(boRangeMsg.resumeOffset, boRangeMsg.resumeOffset + 32).toString('utf8'),
    'Range resumeOffset MUST align byte-for-byte with MessageSlice on p1. artifact',
  );

  // (3) MessageSlice pr3 using hitOffset returns exact needle from p1. artifact (and omits top-level status)
  const sliceAtHit = JSON.parse(recallReceipts.find(r => r.callId === 'pr3')!.content) as RecallMessageSliceResult;
  assert.equal(sliceAtHit.mode, 'message_slice');
  assert.equal(Object.hasOwn(sliceAtHit as Record<string, unknown>, 'status'), false, 'MessageSlice top-level MUST omit status');
  assert.equal(sliceAtHit.offset, expectedNeedleByteOffset);
  assert.ok(sliceAtHit.text.startsWith(needleText));
  assert.equal(sliceAtHit.totalBytes, Buffer.byteLength(fullToolOutput, 'utf8'));

  // (4) MessageSlice pr4 with 3-byte UTF-8 char ("中") and limit=1 MUST advance 3 bytes (never stall)!
  const sliceUtf8 = JSON.parse(recallReceipts.find(r => r.callId === 'pr4')!.content) as RecallMessageSliceResult;
  assert.equal(sliceUtf8.text, '中');
  assert.equal(sliceUtf8.nextOffset, 3);
  assert.equal(sliceUtf8.done, false);

  // (5) MessageSlice with callId on offloaded (>64 KiB) AND oversized (>1 MiB) tool arguments!
  const rawMsgs = main.rawMessages();
  const largeAsst = rawMsgs.find(m => m.role === 'assistant' && m.toolCalls?.some(tc => tc.id === 'off1'))!;
  assert.ok(largeAsst !== undefined);

  const offloadedSlice = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'off1', offset: 0, limit: 128 }),
    rawMessages: rawMsgs,
    activeView: main.activeCompactionView(),
    records: journal.records,
    artifactsDir,
  }).result as RecallMessageSliceResult;
  assert.equal(offloadedSlice.callId, 'off1');
  assert.equal(offloadedSlice.totalBytes, Buffer.byteLength(offloadedArgsJson, 'utf8'));
  assert.ok(offloadedSlice.text.includes('ARG_START_'));
  assert.equal(offloadedSlice.oversized, undefined);

  const offloadedTailOffset = Buffer.byteLength(offloadedArgsJson, 'utf8') - 32;
  const offloadedTail = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'off1', offset: offloadedTailOffset, limit: 64 }),
    rawMessages: rawMsgs,
    activeView: main.activeCompactionView(),
    records: journal.records,
    artifactsDir,
  }).result as RecallMessageSliceResult;
  assert.ok(offloadedTail.text.includes('_ARG_END'));
  assert.equal(offloadedTail.done, true);

  const oversizedSlice = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'ovr1', offset: 128, limit: 128 }),
    rawMessages: rawMsgs,
    activeView: main.activeCompactionView(),
    records: journal.records,
    artifactsDir,
  }).result as RecallMessageSliceResult;
  assert.equal(oversizedSlice.oversized, true);
  assert.equal(oversizedSlice.offset, 128);
  assert.equal(oversizedSlice.nextOffset, 128);
  assert.equal(oversizedSlice.text, '');
  assert.equal(oversizedSlice.done, true);
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'ovr1', offset: oversizedSlice.totalBytes + 1 }),
        rawMessages: rawMsgs,
        activeView: main.activeCompactionView(),
        records: journal.records,
        artifactsDir,
      }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.details?.field === 'offset'
      && e.details?.totalBytes === oversizedSlice.totalBytes,
  );
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'ovr1', offset: 0 }),
        rawMessages: rawMsgs,
        activeView: main.activeCompactionView(),
        records: journal.records,
        artifactsDir,
        effectiveRecallBudget: 80,
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.details?.reason === 'budget-too-small',
  );

  // (6) Tampered p1. continuation artifact & offloaded arguments artifact -> 503 artifact-unavailable!
  const boCallRec = journal.records.get(`call:${boRangeMsg.callRef!}`) as { continuation?: { digest: string } };
  assert.ok(typeof boCallRec.continuation?.digest === 'string');
  const p1Path = join(artifactsDir, `${boCallRec.continuation.digest}.json`);
  chmodSync(p1Path, 0o600);
  writeFileSync(p1Path, 'TAMPERED_CONTENT', 'utf8');
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ messageIndex: boRangeMsg.index, offset: 0, limit: 64 }),
        rawMessages: rawMsgs,
        activeView: main.activeCompactionView(),
        records: journal.records,
        artifactsDir,
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );

  // Symlink replacement on offloaded arguments artifact -> 503 artifact-unavailable!
  assert.ok(typeof offloadedSlice.artifactRef === 'string' && /^[0-9a-f]{64}$/.test(offloadedSlice.artifactRef));
  const argArtPath = join(artifactsDir, `${offloadedSlice.artifactRef}.json`);
  const decoyPath = join(dataDir, 'decoy.json');
  writeFileSync(decoyPath, JSON.stringify({ rawArguments: offloadedArgsJson }), 'utf8');
  chmodSync(argArtPath, 0o600);
  rmSync(argArtPath);
  symlinkSync(decoyPath, argArtPath);
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ messageIndex: largeAsst.index, callId: 'off1', offset: 0, limit: 64 }),
        rawMessages: rawMsgs,
        activeView: main.activeCompactionView(),
        records: journal.records,
        artifactsDir,
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
  );

  // (7) 60-parallel-tool-call megabatch under tight 2048 B budget -> Rung 4 safety valve!
  const ts = '2026-12-18T00:00:00.000Z';
  const megaCalls = Array.from({ length: 60 }, (_, idx) => ({
    callRef: `mc_${idx}`,
    id: `call_mega_${idx}`,
    name: `mega_tool_${idx}`,
    arguments: JSON.stringify({ idx, payload: 'X'.repeat(120) }),
  }));
  const megaMsgs: StoredMessage[] = [
    { index: 0, role: 'assistant', content: 'Launching 60 parallel tools', toolCalls: megaCalls, createdAt: ts },
    ...megaCalls.map((tc, idx): StoredMessage => ({
      index: idx + 1,
      role: 'tool',
      content: `Result_${idx}: ` + 'Y'.repeat(180),
      callRef: tc.callRef,
      callId: tc.id,
      name: tc.name,
      isError: false,
      createdAt: ts,
    })),
    { index: 61, role: 'assistant', content: 'All 60 finished.', createdAt: ts },
  ];
  const megaView: CompactionViewRecord = {
    viewId: 'v-mega',
    conversationId: 'main',
    branchId: 'b1',
    coveredThroughSeq: 62,
    coveredThroughMsgIndex: 61,
    parentViewId: null,
    beforeTokens: 20_000,
    afterTokens: 200,
    createdAt: ts,
    entries: [
      {
        kind: 'compact',
        summaryId: 'c_1',
        startUnitId: 'u_1',
        endUnitId: 'u_2',
        startMsgIndex: 0,
        endMsgIndex: 61,
        summary: 'Ran 60 parallel calls.',
        unitRanges: [
          { unitId: 'u_1', startMsgIndex: 0, endMsgIndex: 60 },
          { unitId: 'u_2', startMsgIndex: 61, endMsgIndex: 61 },
        ],
      },
    ],
  };

  const megaOutcome = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ startUnitId: 'u_1', endUnitId: 'u_2', detail: 'compact' }),
    rawMessages: megaMsgs,
    activeView: megaView,
    effectiveRecallBudget: 2_048,
  });
  assert.ok(serializedInnerJsonBytes(megaOutcome.content) <= 2_048, 'Rung 4 output MUST stay <= 2048 B');
  const megaRes = megaOutcome.result as RecallRangeResult;
  assert.equal(megaRes.mode, 'range');
  assert.equal(megaRes.units.length, 1, 'Rung 4 MUST advance >= 1 unit and push u_2 to next page');
  const megaU1 = megaRes.units[0]!;
  assert.equal(megaU1.status, 'compacted');
  if (megaU1.status === 'compacted') {
    assert.equal(megaU1.unitPartial, true);
    assert.ok(
      megaU1.omittedMessageRange !== undefined
      && megaU1.omittedMessageRange.startMsgIndex <= megaU1.omittedMessageRange.endMsgIndex,
    );
    if (megaU1.messages.length > 0 && megaU1.messages[0]!.toolCalls !== undefined) {
      assert.equal(Object.hasOwn(megaU1.messages[0]! as Record<string, unknown>, 'toolCallsOmittedCount'), false);
      assert.ok(typeof megaU1.messages[0]!.omittedToolCallsCount === 'number' && megaU1.messages[0]!.omittedToolCallsCount > 0);
    }
  }
  assert.equal(megaRes.hasMore, true);
  assert.equal(megaRes.nextStartUnitId, 'u_2');
  assert.equal(megaRes.remainingUnits, 1);

  // Batch budget formula direct verification
  assert.equal(
    computeEffectiveRecallBudget({
      configuredMaxPageBytes: 16_384,
      effectiveToolLimit: 32_768,
      batchSize: 4,
      recallBatchCount: 4,
      remainingInputTokens: 40_000,
    }),
    7_500,
  );
  assert.equal(
    computeEffectiveRecallBudget({
      configuredMaxPageBytes: 16_384,
      effectiveToolLimit: 32_768,
      batchSize: 1,
      recallBatchCount: 1,
      remainingInputTokens: 100,
    }),
    2_048,
  );

  await session.close();
});

// ============================================================================
// 7. Cross-Language Golden Parity: 5-Part Cursor, 3-Doc BM25F Corpus,
//    Query 512B Cap, Budget-Too-Small & Pre-Compaction Range
// ============================================================================

test('v2.0.0 T7: golden 5-part 128-bit cursor, 3-doc BM25F scores, anti-echo assistant prose retention, 512B query cap, budget-too-small, and pre-compaction/unknown Range', () => {
  assert.equal(DEFAULT_RECALL_SEARCH_LIMIT, 8);

  // (a) Golden 5-part cursor vectors (64-bit wmTag11 + 128-bit mac22 + canonical base36)
  const wmTag = computeWatermarkTag({
    role: 'assistant',
    createdAt: '2026-12-18T00:00:00.000Z',
    turnId: 't_1',
    content: 'done',
  });
  assert.equal(wmTag, 'XkVpuNpSv34');
  const encoded = encodeRecallCursor('main', wmTag, 'deadlock_fix', 42, 8);
  assert.equal(encoded, 'rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.8');
  assert.deepEqual(decodeRecallCursor('main', 'deadlock_fix', encoded), {
    wmTag11: 'XkVpuNpSv34',
    watermarkMsgIndex: 42,
    nextRank: 8,
  });
  // Leading-zero base36 rejected with 400 invalid-cursor
  assert.throws(
    () => decodeRecallCursor('main', 'deadlock_fix', 'rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.016.8'),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.status === 400
      && e.details?.field === 'cursor'
      && e.details?.reason === 'invalid-cursor',
  );

  // (b) Golden 3-doc BM25F corpus (exact integer parity across TypeScript/Python/Rust/Go)
  const ts = '2026-12-18T00:00:00.000Z';
  const goldenMsgs: StoredMessage[] = [
    { index: 0, role: 'user', content: 'investigate parse_HTTPResponse2 deadlock', createdAt: ts },
    {
      index: 1,
      role: 'assistant',
      content: 'checking logs',
      toolCalls: [
        { callRef: 'cref_1', id: 'call_1', name: 'grep_logs', arguments: '{"pattern":"deadlock"}' },
      ],
      createdAt: ts,
    },
    {
      index: 2,
      role: 'tool',
      callRef: 'cref_1',
      callId: 'call_1',
      name: 'grep_logs',
      content: 'found HTTPResponse2 timeout in worker',
      isError: false,
      createdAt: ts,
    },
    {
      index: 3,
      role: 'event',
      event: 'delegation_settled',
      content: 'child finished café check',
      createdAt: ts,
    },
  ];
  const goldenView: CompactionViewRecord = {
    viewId: 'v-golden',
    conversationId: 'main',
    branchId: 'b-golden',
    coveredThroughSeq: 4,
    coveredThroughMsgIndex: 3,
    parentViewId: null,
    beforeTokens: 500,
    afterTokens: 100,
    createdAt: ts,
    entries: [
      {
        kind: 'compact',
        summaryId: 'c_1',
        startUnitId: 'u_1',
        endUnitId: 'u_3',
        startMsgIndex: 0,
        endMsgIndex: 3,
        summary: 'Golden 3-doc summary.',
        unitRanges: [
          { unitId: 'u_1', startMsgIndex: 0, endMsgIndex: 0 },
          { unitId: 'u_2', startMsgIndex: 1, endMsgIndex: 2 },
          { unitId: 'u_3', startMsgIndex: 3, endMsgIndex: 3 },
        ],
      },
    ],
  };

  const expectedQueries: ReadonlyArray<readonly [string, ReadonlyArray<readonly [string, number, readonly string[]]>]> = [
    ['deadlock', [['u_1', 5166, ['user']], ['u_2', 2776, ['tool']]]],
    ['HTTPResponse2', [['u_1', 15498, ['user']], ['u_2', 14126, ['tool']]]],
    ['u_3', [['u_3', 15661, ['sig']]]],
    ['call_1', [['u_2', 12837, ['sig']]]],
    ['grep', [['u_2', 12837, ['sig']]]],
    ['café', [['u_3', 11444, ['assistant']]]],
  ];
  for (const [q, expected] of expectedQueries) {
    const res = executeRecallContext({
      conversationId: 'main',
      args: parseRecallArguments({ query: q }),
      rawMessages: goldenMsgs,
      activeView: goldenView,
    }).result as RecallSearchResult;
    assert.equal(res.status, 'ok', `query=${q} expected status=ok`);
    assert.deepEqual(
      res.hits.map(h => [h.unitId, h.score, h.matchedFields]),
      expected,
      `BM25F golden mismatch for query="${q}"`,
    );
  }
  // Canonical 4-value leaf unit kind (`user` | `tool_step` | `assistant` | `event`)
  const starRes = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: '*' }),
    rawMessages: goldenMsgs,
    activeView: goldenView,
  }).result as RecallSearchResult;
  assert.deepEqual(
    starRes.hits.map(h => [h.unitId, h.kind, h.matchedFields]),
    [
      ['u_3', 'event', ['sig', 'assistant']],
      ['u_2', 'tool_step', ['sig', 'assistant', 'tool']],
      ['u_1', 'user', ['user', 'sig']],
    ],
  );

  // (c) Anti-echo retains non-empty assistant prose even when all toolCalls in the batch are echo tools!
  const echoWithProseMsgs: StoredMessage[] = [
    {
      index: 0,
      role: 'assistant',
      content: 'Important prose about QUARTZ_DIAGNOSTIC before recall',
      toolCalls: [{ callRef: 'ec1', id: 'eid1', name: 'recall_context', arguments: '{"query":"ECHO_ARG_DROP"}' }],
      createdAt: ts,
    },
    { index: 1, role: 'tool', callRef: 'ec1', callId: 'eid1', name: 'recall_context', content: 'ECHO_RECEIPT_DROP', isError: false, createdAt: ts },
  ];
  const echoProseView: CompactionViewRecord = {
    viewId: 'v-ep',
    conversationId: 'main',
    branchId: 'b1',
    coveredThroughSeq: 2,
    coveredThroughMsgIndex: 1,
    parentViewId: null,
    beforeTokens: 200,
    afterTokens: 50,
    createdAt: ts,
    entries: [
      {
        kind: 'compact',
        summaryId: 'c_1',
        startUnitId: 'u_1',
        endUnitId: 'u_1',
        startMsgIndex: 0,
        endMsgIndex: 1,
        summary: 'Prose + echo.',
        unitRanges: [{ unitId: 'u_1', startMsgIndex: 0, endMsgIndex: 1 }],
      },
    ],
  };
  const proseHit = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'QUARTZ_DIAGNOSTIC' }),
    rawMessages: echoWithProseMsgs,
    activeView: echoProseView,
  }).result as RecallSearchResult;
  assert.equal(proseHit.status, 'ok');
  assert.deepEqual(proseHit.hits.map(h => [h.unitId, h.matchedFields]), [['u_1', ['assistant']]]);
  const droppedEcho = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'ECHO_RECEIPT_DROP' }),
    rawMessages: echoWithProseMsgs,
    activeView: echoProseView,
  }).result as RecallSearchResult;
  assert.equal(droppedEcho.status, 'no_matches');

  // (d) P0-3: High-escape query > 512 serializedInnerJsonBytes -> 400 invalid-query; tight budget -> 400 budget-too-small
  assert.throws(
    () => parseRecallArguments({ query: '"'.repeat(260) }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.status === 400
      && e.details?.field === 'query'
      && e.details?.reason === 'invalid-query',
  );
  for (const call of [
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'deadlock' }),
        rawMessages: goldenMsgs,
        activeView: null,
        effectiveRecallBudget: 40,
      }),
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'no_such_term_xyz' }),
        rawMessages: goldenMsgs,
        activeView: goldenView,
        effectiveRecallBudget: 40,
      }),
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'deadlock' }),
        rawMessages: goldenMsgs,
        activeView: goldenView,
        effectiveRecallBudget: 80,
      }),
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ startUnitId: 'u_1' }),
        rawMessages: goldenMsgs,
        activeView: goldenView,
        effectiveRecallBudget: 80,
      }),
  ]) {
    assert.throws(
      call,
      (e: unknown) =>
        e instanceof ServiceError
        && e.code === 'invalid-arguments'
        && e.status === 400
        && e.details?.reason === 'budget-too-small',
    );
  }

  // (e) Pre-compaction Search returns `no_compacted_history`; pre-compaction Range returns `in_active_context`; unknown unit ID returns 404 recall-not-found!
  const preSearch = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'deadlock' }),
    rawMessages: goldenMsgs,
    activeView: null,
  }).result as RecallSearchResult;
  assert.equal(preSearch.status, 'no_compacted_history');
  assert.equal(preSearch.hits.length, 0);

  const preRange = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ startUnitId: 'u_1' }),
    rawMessages: goldenMsgs,
    activeView: null,
  }).result as RecallRangeResult;
  assert.equal(preRange.mode, 'range');
  assert.equal(Object.hasOwn(preRange as Record<string, unknown>, 'status'), false);
  assert.deepEqual(preRange.units, [
    { unitId: 'u_1', kind: 'user', status: 'in_active_context', startMsgIndex: 0, endMsgIndex: 0 },
  ]);

  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ startUnitId: 'nonexistent' }),
        rawMessages: goldenMsgs,
        activeView: goldenView,
      }),
    (e: unknown) => e instanceof ServiceError && e.code === 'recall-not-found' && e.status === 404,
  );
});

// ============================================================================
// 8. Branch-Lineage Stale-Cursor After Rewind + New RawTail / Re-Compaction &
//    Warm BranchMetaView vs Cold StoredMessage[] <unit_spine> Image/Parts Parity
// ============================================================================

test('v2.0.0 T8: rewind + new RawTail AND rewind + new compaction past watermark both return 400 stale-cursor; warm/cold <unit_spine> parity on parts-only text and [image] messages', async t => {
  const dataDir = tempDataDir(t, 'solaris-v200-t8-');
  const tinyPngB64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [{ id: 'mm', contextTokens: 64_000, maxOutputTokens: 2_048, inputModalities: ['text', 'image'] }],
  };

  let branchTag = 'BRANCH_A';
  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- ((?:u|c)_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0]!, endUnitId: units.at(-1)!, summary: `Compacted ${branchTag}.`, preservedRefs: null }],
          }),
          stop: 'stop',
        };
        return;
      }
      yield { type: 'result', text: `LINEAGE_KEY ${branchTag} reply ` + 'L'.repeat(1200), stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({ id: 'main', instructions: 'T8.', models: { default: 'prov/mm' } })],
    providers: [provider],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-t8', profileId: 'main' });
  const main = session.conversations.foreground();

  // Turn 1 (multi-part text) + Turn 2 (image-only) so we test BOTH lineage rewind AND <unit_spine> warm/cold parity!
  await main.submit([
    { type: 'text', text: 'LINEAGE_KEY parts line 1\n' },
    { type: 'text', text: 'parts line 2 ' + 'P'.repeat(400) },
  ]);
  await main.whenIdle();
  const spAfterTurn1 = session.safePoints().at(-1)!.pointId;

  // Turn 2: image-only user message (`content === ""`, `parts: [{ type: 'image', ... }]`) -> renders `"[image]"` in <unit_spine>!
  await main.submit([{ type: 'image', mediaType: 'image/png', data: tinyPngB64 }]);
  await main.whenIdle();

  // Turn 3: seed third turn on Branch A -> compact into c_1 covering msgs 0..5 (watermark = 5)
  await main.submit('LINEAGE_KEY turn 3 ' + 'A'.repeat(600));
  await main.whenIdle();
  assert.equal((await main.compact()).compacted, true);

  // Verify warm BranchMetaView vs cold StoredMessage[] <unit_spine> parity on reopened session (incl. image-only `[image]`)!
  await session.close();
  const reopened = await server.openSession('s-t8');
  const mainRe = reopened.conversations.foreground();
  const viewA = mainRe.activeCompactionView()!;
  const entryA = viewA.entries[0] as Extract<CompactionViewEntry, { kind: 'compact' }>;
  const journalRe = getSessionJournalForInternal(reopened);
  const warmAnchor = formatCompactedSummaryMessages(entryA, { conversationId: 'main', records: journalRe.records }, 2_048)[0]!.content;
  const coldAnchor = formatCompactedSummaryMessages(entryA, mainRe.rawMessages(), 2_048)[0]!.content;
  assert.equal(warmAnchor, coldAnchor, 'warm BranchMetaView and cold StoredMessage[] <unit_spine> MUST be bit-exact');
  assert.ok(warmAnchor.includes('u_1 [user] "LINEAGE_KEY parts line 1 parts line 2'), 'multi-part text MUST project into <unit_spine>');
  assert.ok(warmAnchor.includes('u_3 [user] "[image]"'), 'image-only message MUST project as "[image]" in <unit_spine>');

  // Also verify genuine `content: ""` + `parts`-only text AND image-only messages via BranchMetaView vs StoredMessage[]!
  const tsParts = '2026-12-18T00:00:00.000Z';
  const partsOnlyMsgs: StoredMessage[] = [
    {
      index: 0,
      role: 'user',
      content: '',
      parts: [
        { type: 'text', text: 'parts-only alpha' },
        { type: 'text', text: 'parts-only beta ' + 'W'.repeat(500) },
      ],
      createdAt: tsParts,
    },
    {
      index: 1,
      role: 'user',
      content: '',
      parts: [{ type: 'image', mediaType: 'image/png', data: tinyPngB64, bytes: 68, sha256: 'a'.repeat(64) }],
      createdAt: tsParts,
    },
    {
      index: 2,
      role: 'assistant',
      content: 'Ack ' + 'R'.repeat(800),
      createdAt: tsParts,
    },
  ];
  const partsEntry: Extract<CompactionViewEntry, { kind: 'compact' }> = {
    kind: 'compact',
    summaryId: 'c_1',
    startUnitId: 'u_1',
    endUnitId: 'u_3',
    startMsgIndex: 0,
    endMsgIndex: 2,
    summary: 'Parts and image.',
    unitRanges: [
      { unitId: 'u_1', startMsgIndex: 0, endMsgIndex: 0 },
      { unitId: 'u_2', startMsgIndex: 1, endMsgIndex: 1 },
      { unitId: 'u_3', startMsgIndex: 2, endMsgIndex: 2 },
    ],
  };
  const syntheticRecords = new Map<string, unknown>();
  const slots: IndexedMessageSlot[] = [];
  for (const m of partsOnlyMsgs) {
    syntheticRecords.set(messageKey('main', m.index), m);
    const extracted = extractMessagePreviewAndBytes(m as unknown as Record<string, unknown>);
    slots.push({
      seq: m.index + 1,
      meta: {
        cid: 'main',
        index: m.index,
        role: m.role,
        turnId: null,
        createdAt: m.createdAt,
        contentBytes: extracted.contentBytes,
        preview: extracted.preview,
        hasToolCalls: false,
        toolCallCount: 0,
        ...(extracted.imageArtifactRefs.length > 0 ? { imageArtifactRefs: extracted.imageArtifactRefs } : {}),
      },
    });
  }
  const fakeMetaView = {
    messagesForConversation: (cid: string) => (cid === 'main' ? slots : []),
    callByRef: () => undefined,
  } as unknown as BranchMetaView;
  attachBranchMetaView(syntheticRecords, fakeMetaView);
  const partsWarm = formatCompactedSummaryMessages(partsEntry, { conversationId: 'main', records: syntheticRecords }, 2_048)[0]!.content;
  const partsCold = formatCompactedSummaryMessages(partsEntry, partsOnlyMsgs, 2_048)[0]!.content;
  assert.equal(partsWarm, partsCold, 'parts-only text & image-only warm/cold <unit_spine> MUST be bit-exact');
  assert.ok(partsWarm.includes('u_1 [user] "parts-only alpha parts-only beta'));
  assert.ok(partsWarm.includes('u_2 [user] "[image]"'));

  // Capture Branch A watermark cursor at msg index 5
  const page1A = executeRecallContext({
    conversationId: 'main',
    args: parseRecallArguments({ query: 'LINEAGE_KEY', limit: 2 }),
    rawMessages: mainRe.rawMessages(),
    activeView: viewA,
  }).result as RecallSearchResult;
  assert.equal(page1A.status, 'ok');
  assert.equal(page1A.hasMore, true);
  const cursorA = page1A.nextCursor!;
  assert.equal(cursorA.split('.').length, 5);

  // Rewind before watermark (to after Turn 1 -> msgs 0..1) and append RawTail messages PAST msg index 5 (no compaction yet)
  await reopened.rewind(spAfterTurn1);
  branchTag = 'BRANCH_B';
  await mainRe.submit('LINEAGE_KEY branch B turn 2 ' + 'B'.repeat(600));
  await mainRe.whenIdle();
  await mainRe.submit('LINEAGE_KEY branch B turn 3 ' + 'C'.repeat(600));
  await mainRe.whenIdle();
  assert.ok(mainRe.rawMessages().length >= 6);
  assert.equal(mainRe.activeCompactionView(), null);

  // Cursor from Branch A against Branch B RawTail past watermark -> MUST fail with 400 stale-cursor!
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'LINEAGE_KEY', cursor: cursorA }),
        rawMessages: mainRe.rawMessages(),
        activeView: mainRe.activeCompactionView(),
      }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.status === 400
      && e.details?.field === 'cursor'
      && e.details?.reason === 'stale-cursor',
  );

  // Now compact Branch B past msg index 5 (so msg index 5 IS compacted on Branch B, but has a different wmTag11!)
  assert.equal((await mainRe.compact()).compacted, true);
  assert.ok((mainRe.activeCompactionView()?.coveredThroughMsgIndex ?? -1) >= 5);

  // Cursor from Branch A against Branch B compacted view covering same index 5 -> MUST STILL fail with 400 stale-cursor via wmTag11!
  assert.throws(
    () =>
      executeRecallContext({
        conversationId: 'main',
        args: parseRecallArguments({ query: 'LINEAGE_KEY', cursor: cursorA }),
        rawMessages: mainRe.rawMessages(),
        activeView: mainRe.activeCompactionView(),
      }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'invalid-arguments'
      && e.status === 400
      && e.details?.field === 'cursor'
      && e.details?.reason === 'stale-cursor',
  );

  await reopened.close();
});
