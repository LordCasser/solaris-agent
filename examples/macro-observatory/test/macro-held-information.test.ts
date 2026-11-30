import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MacroStore } from '../src/macro/store.js';
import { parseRoundOutput } from '../src/macro/report.js';
import type { Draft, Information, Snapshot, Source } from '../src/macro/types.js';

const now = Date.UTC(2026, 9, 26, 12);
const source = (overrides: Partial<Source> = {}): Source => ({
  id: 'source-1', region: 'US', title: 'Policy change', url: 'https://example.invalid/story',
  excerpt: 'A new policy fact.', publishedAt: new Date(now - 30 * 60_000).toISOString(), retrievedAt: now, ...overrides,
});
const information = (sourceId = 'source-1', overrides: Partial<Information> = {}): Information => ({
  region: 'US', domain: 'monetary_fiscal', headline: 'Policy change', detail: 'A policy development may affect the outlook.', sourceIds: [sourceId], ...overrides,
});
const snapshot = (overrides: Partial<Snapshot> = {}): Snapshot => ({
  id: 'snapshot-1', kind: 'hourly', scheduledAt: now, collectedAt: now, day: '2026-10-26', timezone: 'UTC',
  sources: [source()], quotes: [], indicators: [], knowledge: [], activeThreads: [], gaps: [],
  history: { total: 0, previousId: null, memory: '', briefMemory: '', recent: [], calibration: null }, evaluations: [],
  changes: { baselineId: null, since: null, newsSourceIds: ['source-1'], unverifiedSourceIds: [], marketMoves: [] },
  market: { closed: false, reason: 'open', nextOpenAt: null },
  heldInformation: [], reopeningObservations: [],
  ...overrides,
});
const draft = (id: string, overrides: Partial<Draft> = {}): Draft => ({
  snapshotId: id, title: 'Macro update', summary: 'Summary', regime: 'steady',
  structuralBackdrop: [{ region: 'US', issue: 'Fiscal constraint', interaction: 'Policy watch', pressure: 'elevated', sourceIds: ['source-1'] }],
  developments: [information()], transmission: [],
  threads: [{ id: 'us-policy-watch', title: 'US Policy Watch', domain: 'monetary_fiscal', status: 'monitoring', hypothesis: 'Track reopening', latestEvidence: 'Held item', falsificationTriggers: 'Reversal', watchSymbols: [], watchQueries: [], sourceIds: ['source-1'] }],
  charts: [], outlook: 'Outlook', forecasts: [], risks: ['Risk'], memory: '', calibrationNotes: [], heldReviews: [], ...overrides,
});
const heldRound = (id: string, development: Information) => ({ snapshotId: id, held: true as const, developments: [development] });

function withStore(run: (store: MacroStore) => void) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-held-'));
  const store = new MacroStore(join(directory, 'macro.sqlite'));
  try { run(store); }
  finally { store.close(); rmSync(directory, { recursive: true, force: true }); }
}

test('held news deduplicates by source URL and publishedAt despite changed identifiers, titles, or text', () => {
  withStore(store => {
    const first = snapshot();
    assert.equal(store.holdInformation([information()], first), 1);
    const sameStory = snapshot({ id: 'snapshot-2', sources: [source({ id: 'source-2', title: 'Rewritten title', excerpt: 'Expanded commentary.' })] });
    assert.equal(store.holdInformation([information('source-2', { headline: 'Different headline', detail: 'Different wording.' })], sameStory), 0);
    const tracked=snapshot({id:'snapshot-tracking',sources:[source({id:'tracked-source',url:'https://example.invalid/story?utm_source=search#top'})]});
    assert.equal(store.holdInformation([information('tracked-source')],tracked),0);
    assert.equal(store.heldInformation().length, 1);
    assert.match(store.heldInformation()[0].id, /^held-/);
    assert.ok(store.heldInformation()[0].sources[0].id.startsWith(`${store.heldInformation()[0].id}-`));
  });
});

test('an existing baseline excludes old information, and citations absent from retained evidence are rejected', () => {
  withStore(store => {
    const old = source({ publishedAt: new Date(now - 2 * 86_400_000).toISOString() });
    const base = snapshot({ sources: [old], changes: { baselineId: 'prior', since: now - 86_400_000, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] } });
    assert.equal(store.holdInformation([information()], base), 0);
    assert.throws(() => store.holdInformation([information('not-retained')], snapshot()), /unknown-citation/);
  });
});

test('untimed information can be held for review without inventing a publication time and deduplicates on recollection', () => {
  withStore(store => {
    const untimed = snapshot({ sources: [source({ publishedAt: null })] });
    const pending = information('source-1', { detail: '发布时间待核实；这项材料可能影响政策判断。' });
    assert.equal(store.holdInformation([pending], untimed), 1);
    const saved = store.heldInformation()[0];
    assert.equal(saved.sources[0].publishedAt, null);
    assert.match(saved.detail, /发布时间待核实/);

    const recollected = snapshot({
      id: 'snapshot-2',
      collectedAt: now + 60 * 60_000,
      sources: [source({ id: 'source-2', publishedAt: null, retrievedAt: now + 60 * 60_000 })],
      changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: ['source-2'], marketMoves: [] },
    });
    assert.equal(store.holdInformation([information('source-2', { detail: '再次检索；发布时间待核实。' })], recollected), 0);
    assert.deepEqual(store.heldInformation(), [saved]);

    const withBaseline = snapshot({
      id: 'snapshot-3', sources: [source({ publishedAt: null })],
      changes: { baselineId: 'prior', since: now, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
    });
    assert.equal(store.holdInformation([information()], withBaseline), 0);
    const verifiedCandidate = snapshot({
      ...withBaseline,
      id: 'snapshot-4',
      sources: [source({ id: 'source-3', url: 'https://example.invalid/unverified', publishedAt: null })],
      changes: { ...withBaseline.changes, unverifiedSourceIds: ['source-3'] },
    });
    assert.equal(store.holdInformation([information('source-3')], verifiedCandidate), 1);
  });
});

test('pending held information survives reopening the store', () => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-held-reopen-'));
  const path = join(directory, 'macro.sqlite');
  try {
    const first = new MacroStore(path);
    first.holdInformation([information()], snapshot());
    const held = first.heldInformation();
    first.close();
    const reopened = new MacroStore(path);
    try { assert.deepEqual(reopened.heldInformation(), held); }
    finally { reopened.close(); }
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('held sources are attached to an open snapshot and failed, daily, or uncited publications do not consume them', () => {
  withStore(store => {
    store.holdInformation([information()], snapshot({ market: { closed: true, reason: 'closed', nextOpenAt: now + 1 } }));
    const held = store.heldInformation();
    assert.equal(held.length, 1);
    const openSnapshot = (id: string, kind: Snapshot['kind'] = 'hourly'): Snapshot => snapshot({
      id, kind, market: { closed: false, reason: '全球交易周内', nextOpenAt: null },
      sources: [source(), ...held.flatMap(item => item.sources)], heldInformation: held,
    });

    const failed = openSnapshot('failed');
    assert.throws(() => store.publish(draft(failed.id, { developments: [information('missing')] }), failed), /unknown-citation/);
    assert.equal(store.heldInformation().length, 1);

    const daily = openSnapshot('daily', 'daily');
    store.publish(draft(daily.id, { developments: [information(held[0]!.sourceIds[0])] }), daily);
    assert.equal(store.heldInformation().length, 1);

    const uncited = openSnapshot('uncited');
    assert.throws(() => store.publish(draft(uncited.id), uncited), /missing-held-review/);
    assert.equal(store.heldInformation().length, 1);

    const cited = openSnapshot('cited');
    assert.throws(() => store.publish(draft(cited.id, { developments: [information(held[0]!.sourceIds[0])] }), cited), /missing-held-review/);
    assert.equal(store.heldInformation().length, 1);
    const pending = openSnapshot('pending');
    pending.reopeningObservations = [];
    store.publish(
      draft(pending.id, {
        developments: [information(held[0]!.sourceIds[0])],
        heldReviews: [{ informationId: held[0]!.id, reaction: 'insufficient', symbols: [], analysis: '相关市场尚无新报价。' }],
      }),
      pending,
    );
    assert.equal(store.heldInformation().length, 1);
    const observed=openSnapshot('observed');observed.collectedAt=now+3_600_000;
    observed.quotes=[{symbol:'GOLD',name:'Gold',group:'commodity',currency:'USD',unit:'USD/oz',instrument:'gold',price:102,previousClose:100,changePct:2,asOf:now+60_000,status:'reference',series:[],sourceUrl:'https://market.example/gold'}];
    observed.reopeningObservations=[{informationId:held[0].id,symbol:'GOLD',baselinePrice:100,baselineAt:now-60_000,changePct:2}];
    store.publish(draft(observed.id,{developments:[information(held[0].sourceIds[0])],heldReviews:[{informationId:held[0].id,reaction:'consistent',symbols:['GOLD'],analysis:'新行情上涨2%，不能据此核实新闻或证明因果。'}]}),observed);
    assert.deepEqual(store.heldInformation(), []);
  });
});

test('publishing a closed-market snapshot is rejected and the stored snapshot remains unchanged', () => {
  withStore(store => {
    const closed = snapshot({ market: { closed: true, reason: '休市', nextOpenAt: now + 1 } });
    const saved = store.saveSnapshot(closed);
    assert.throws(() => store.publish(draft(closed.id), saved), /market-closed/);
    assert.deepEqual(store.snapshot(closed.id), closed);
    assert.equal(store.latest(), undefined);
  });
});

test('held round schema is strict and rejects report fields such as forecasts', () => {
  const valid = { snapshotId: 'closed', held: true, developments: [information()] };
  assert.deepEqual(parseRoundOutput(JSON.stringify(valid)), valid);
  assert.throws(() => parseRoundOutput(JSON.stringify({ ...valid, forecasts: [] })), /invalid-macro-report/);
  assert.throws(() => parseRoundOutput(JSON.stringify({ ...valid, summary: 'Should not publish' })), /invalid-macro-report/);
});
