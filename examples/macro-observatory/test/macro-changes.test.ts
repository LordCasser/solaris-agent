import test from 'node:test';
import assert from 'node:assert/strict';
import { assessChanges, skipReason } from '../src/macro/changes.js';
import { parseRoundOutput } from '../src/macro/report.js';
import type { Draft, Quote, Report, Snapshot, Source } from '../src/macro/types.js';

const now = Date.UTC(2026, 9, 25, 10);
const hour = 3_600_000;
const quote = (more: Partial<Quote> = {}): Quote => ({
  symbol: 'GC=F',
  name: 'COMEX 黄金期货',
  group: 'commodity',
  currency: 'USD',
  unit: 'USD/oz',
  instrument: 'gold-futures',
  price: 100,
  previousClose: 95,
  changePct: 5.26,
  asOf: now - 2 * hour,
  status: 'reference',
  series: [],
  sourceUrl: 'https://market.example/gold',
  ...more,
});
const source = (more: Partial<Source> = {}): Source => ({
  id: 'old-news',
  region: 'US',
  title: 'Policy',
  url: 'https://news.example/policy',
  excerpt: 'Policy fact',
  publishedAt: new Date(now - 2 * hour).toISOString(),
  retrievedAt: now,
  ...more,
});
const snapshot = (more: Partial<Snapshot> = {}): Snapshot => ({
  id: 'current',
  kind: 'hourly',
  scheduledAt: now,
  collectedAt: now,
  day: '2026-10-25',
  timezone: 'UTC',
  sources: [source()],
  quotes: [quote()],
  indicators: [],
  knowledge: [],
  activeThreads: [],
  gaps: [],
  history: { total: 1, previousId: 'baseline', memory: 'previous', briefMemory: 'previous', recent: [], calibration: null },
  evaluations: [],
  changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
  market: { closed: false, reason: 'open', nextOpenAt: null },
  heldInformation: [],
  reopeningObservations: [],
  ...more,
});
const draft = (more: Partial<Draft> = {}): Draft => ({
  snapshotId: 'current',
  title: 'Brief',
  summary: 'Facts',
  regime: 'Mixed',
  structuralBackdrop: [
    { region: 'US', issue: 'Fiscal term premium', interaction: 'Steady rates', pressure: 'elevated', sourceIds: ['old-news'] },
  ],
  developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'Steady', detail: 'Unchanged', sourceIds: ['old-news'] }],
  transmission: [],
  threads: [
    {
      id: 'us-rates-watch',
      title: 'US Rates Watch',
      domain: 'monetary_fiscal',
      status: 'monitoring',
      hypothesis: 'Rates stay higher for longer',
      latestEvidence: 'No new move',
      falsificationTriggers: 'CPI surprise',
      watchSymbols: ['TLT'],
      watchQueries: [],
      sourceIds: ['old-news'],
    },
  ],
  charts: [],
  outlook: 'Conditional',
  forecasts: [],
  risks: ['Tail shock'],
  memory: 'Previous',
  calibrationNotes: [],
  heldReviews: [],
  ...more,
});
const previous = (): Report => ({
  ...draft({ snapshotId: 'baseline' }),
  id: 'baseline',
  kind: 'hourly',
  publishedAt: now - hour,
  scheduledAt: now - hour,
  snapshot: snapshot({ id: 'baseline', collectedAt: now - hour }),
});
function checked(more: Partial<Snapshot> = {}) {
  const value = snapshot(more);
  value.changes = assessChanges(value, previous());
  return value;
}

test('unchanged closing prices and old stories never become new movement from daily changePct or reordered search', () => {
  const value = checked({ sources: [source({ id: 'old-other', url: 'https://news.example/old' })] });
  assert.deepEqual(value.changes.marketMoves, []);
  assert.deepEqual(value.changes.newsSourceIds, []);
  assert.match(skipReason(draft(), value)!, /有效简报/);
  const refreshed = checked({ quotes: [quote({ asOf: now - 1000 })] });
  assert.deepEqual(refreshed.changes.marketMoves, []);
});

test('fresh comparable quotes trigger at group thresholds and watched single stocks use 2% threshold', () => {
  for (const [symbol, group, threshold] of [
    ['EURUSD=X', 'fx', 0.35],
    ['^GSPC', 'equity', 1],
    ['NVDA', 'equity', 2],
    ['GC=F', 'commodity', 1.5],
  ] as const) {
    const base = previous();
    base.snapshot.quotes = [quote({ symbol, group })];
    const small = snapshot({ quotes: [quote({ symbol, group, price: 100 + threshold / 2, asOf: now - 1000 })] });
    const large = snapshot({ quotes: [quote({ symbol, group, price: 100 - threshold, asOf: now - 500 })] });
    assert.equal(assessChanges(small, base).marketMoves.length, 0);
    const changes = assessChanges(large, base);
    assert.equal(changes.marketMoves.length, 1);
    assert.equal(changes.marketMoves[0]!.thresholdPct, threshold);
    large.changes = changes;
    assert.equal(skipReason(draft(), large), undefined);
    assert.throws(() => skipReason({ snapshotId: 'current', skipped: true, reason: 'Quiet' }, large), /invalid-skipped-round/);
  }
});

test('stale, future, same-time, changed contract and changed unit quotes cannot trigger movement', () => {
  for (const more of [
    { status: 'stale' as const },
    { asOf: now + 1 },
    { asOf: now - 2 * hour },
    { instrument: 'different-contract' },
    { unit: 'cents/oz' },
    { currency: 'EUR' },
  ]) {
    const value = checked({ quotes: [quote({ price: 200, asOf: now - 100, ...more })] });
    assert.deepEqual(value.changes.marketMoves, []);
  }
});

test('source dates are compared to the publication evidence time; missing dates stay explicitly unverified', () => {
  const sources = [
    source({ id: 'fresh', url: 'https://news.example/fresh', publishedAt: new Date(now - 1000).toISOString() }),
    source({ id: 'future', url: 'https://news.example/future', publishedAt: new Date(now + 1).toISOString() }),
    source({ id: 'old', url: 'https://news.example/old' }),
    source({ id: 'unknown', url: 'https://news.example/unknown', publishedAt: null }),
    source({ id: 'rediscovered', url: 'https://news.example/policy?utm_source=search#top', publishedAt: null }),
  ];
  const value = checked({ sources });
  assert.deepEqual(value.changes.newsSourceIds, ['fresh']);
  assert.deepEqual(value.changes.unverifiedSourceIds, ['unknown']);
  assert.ok(skipReason(draft(), value));
  assert.equal(
    skipReason(
      draft({
        developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'New decision', detail: 'Changes the outlook', sourceIds: ['fresh'] }],
      }),
      value,
    ),
    undefined,
  );
  assert.equal(
    skipReason({ snapshotId: 'current', skipped: true, reason: 'New story has no macro relevance' }, value),
    'New story has no macro relevance',
  );
});

test('an updated existing news URL can trigger and a changed retrieval time alone cannot', () => {
  const value = checked({ sources: [source({ publishedAt: new Date(now - 100).toISOString() })] });
  assert.deepEqual(value.changes.newsSourceIds, ['old-news']);
  assert.deepEqual(checked({ sources: [source({ retrievedAt: now + 1 })] }).changes.newsSourceIds, []);
});

test('fresh ETF holding changes are measured against retained observations, not inferred cash flows', () => {
  const item = {
    id: 'GLD_TONNES',
    name: 'Gold tonnes',
    unit: 'tonnes',
    value: 1000,
    asOf: now - 2 * hour,
    sourceName: 'SPDR',
    sourceUrl: 'https://fund.example/gld',
    series: [],
  };
  const base = previous();
  base.snapshot.indicators = [item];
  const value = snapshot({ indicators: [{ ...item, value: 1005, asOf: now - 100 }] });
  assert.deepEqual(assessChanges(value, base).marketMoves.map(m => m.id), ['GLD_TONNES']);
  assert.deepEqual(assessChanges(snapshot({ indicators: [{ ...item, value: 1005 }] }), base).marketMoves, []);
});

test('initial baseline and daily calibration cannot skip; skipped output is strict and bound to its snapshot', () => {
  const output = { snapshotId: 'current', skipped: true as const, reason: 'No material update' };
  assert.deepEqual(parseRoundOutput(JSON.stringify(output)), output);
  assert.throws(() => parseRoundOutput(JSON.stringify({ ...output, forecasts: [] })), /invalid-macro-report/);
  assert.throws(() => parseRoundOutput(JSON.stringify({ ...output, reason: '' })), /invalid-macro-report/);
  const initial = snapshot();
  initial.changes = assessChanges(initial);
  assert.equal(skipReason(draft(), initial), undefined);
  assert.throws(() => skipReason(output, initial), /invalid-skipped-round/);
  const daily = checked({ kind: 'daily' });
  assert.equal(skipReason(draft(), daily), undefined);
  assert.throws(() => skipReason(output, daily), /invalid-skipped-round/);
  assert.throws(() => skipReason({ ...output, snapshotId: 'forged' }, checked()), /snapshot-mismatch/);
});
