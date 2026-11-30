import test from 'node:test';
import assert from 'node:assert/strict';
import { reopeningObservations } from '../src/macro/held-review.js';
import { parseDraft, validateEvidence } from '../src/macro/report.js';
import type { Draft, HeldInformation, Quote, Report, Snapshot } from '../src/macro/types.js';

const t = Date.UTC(2026, 9, 20, 12); // Tuesday, during the global open session.
const quote = (overrides: Partial<Quote> = {}): Quote => ({
  symbol: 'GOLD',
  name: 'Gold',
  group: 'commodity',
  currency: 'USD',
  instrument: 'Gold spot',
  unit: 'USD/oz',
  price: 110,
  previousClose: null,
  changePct: null,
  asOf: t + 2_000,
  sourceUrl: 'https://example.invalid',
  status: 'reference',
  series: [],
  ...overrides,
});
const held = (overrides: Partial<HeldInformation> = {}): HeldInformation => ({
  id: 'held-1',
  snapshotId: 'prior',
  recordedAt: t,
  region: 'US',
  domain: 'geopolitics_energy',
  headline: 'Supply disruption',
  detail: 'Could reduce supply',
  sourceIds: ['held-source-1'],
  sources: [],
  ...overrides,
});
const snapshot = (overrides: Partial<Snapshot> = {}): Snapshot => ({
  id: 'r1',
  kind: 'hourly',
  scheduledAt: t + 3_000,
  collectedAt: t + 4_000,
  day: '2026-10-20',
  timezone: 'UTC',
  sources: [{ id: 'held-source-1', region: 'US', title: 'Supply', url: 'https://example.invalid', excerpt: '', publishedAt: null, retrievedAt: t }],
  quotes: [quote()],
  indicators: [],
  knowledge: [],
  activeThreads: [],
  gaps: [],
  history: { total: 0, previousId: null, memory: '', briefMemory: '', recent: [], calibration: null },
  evaluations: [],
  changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
  market: { closed: false, reason: 'open', nextOpenAt: null },
  heldInformation: [held()],
  reopeningObservations: [],
  ...overrides,
});
const draft = (overrides: Partial<Draft> = {}): Draft => ({
  snapshotId: 'r1',
  title: 'Rates',
  summary: 'Summary',
  regime: 'steady',
  structuralBackdrop: [
    { region: 'US', issue: 'Inflation sticky', interaction: 'Supply shock', pressure: 'elevated', sourceIds: ['held-source-1'] },
  ],
  developments: [{ region: 'US', domain: 'geopolitics_energy', headline: 'Supply', detail: 'Disruption', sourceIds: ['held-source-1'] }],
  transmission: [],
  threads: [
    {
      id: 'gold-supply-shock',
      title: 'Gold Supply Shock',
      domain: 'geopolitics_energy',
      status: 'monitoring',
      hypothesis: 'Supply tightness lifts gold',
      latestEvidence: 'Reopening jump',
      falsificationTriggers: 'Supply restored',
      watchSymbols: ['GOLD'],
      watchQueries: [],
      sourceIds: ['held-source-1'],
    },
  ],
  charts: [],
  outlook: 'Outlook',
  forecasts: [],
  risks: ['Reversal'],
  memory: 'Track supply',
  calibrationNotes: [],
  heldReviews: [],
  ...overrides,
});
const observation = { informationId: 'held-1', symbol: 'GOLD', baselinePrice: 100, baselineAt: t - 1_000, changePct: 10 };
const validReview = {
  informationId: 'held-1',
  reaction: 'consistent' as const,
  symbols: ['GOLD'],
  analysis: 'Gold rose 10% after reopening, consistent with the supply channel.',
};

test('reopening observations use only comparable pre-hold baselines and new open-session quotes', () => {
  const result = reopeningObservations(snapshot({ quotes: [quote({ series: [{ at: t - 1_000, close: 100 }, { at: t + 1_000, close: 105 }] })] }));
  assert.equal(result.length, 1);
  assert.equal(result[0]!.baselinePrice, 100);
  assert.equal(result[0]!.baselineAt, t - 1_000);
  assert.ok(Math.abs(result[0]!.changePct - 10) < 1e-10);

  const invalidQuotes = [
    quote({ asOf: t - 1, series: [{ at: t - 2_000, close: 100 }] }),
    quote({ asOf: t + 5_000 }),
    quote({ price: NaN }),
    quote({ price: 0 }),
    quote({ price: -1 }),
    quote({ status: 'stale' }),
  ];
  for (const bad of invalidQuotes) assert.deepEqual(reopeningObservations(snapshot({ quotes: [bad] })), []);

  const closure = [{ start: t + 1_000, end: t + 3_000, reason: 'special closure' }];
  assert.deepEqual(
    reopeningObservations(snapshot({ quotes: [quote({ asOf: t + 2_000, series: [{ at: t - 1_000, close: 100 }] })] }), undefined, closure),
    [],
  );
  assert.deepEqual(
    reopeningObservations(
      snapshot({
        market: { closed: true, reason: 'global closed', nextOpenAt: t + 10_000 },
        quotes: [quote({ series: [{ at: t - 1_000, close: 100 }] })],
      }),
    ),
    [],
  );
});

test('reopening baseline requires same instrument, currency, and unit, but may use a true series point', () => {
  const priorQuote = quote({ price: 100, asOf: t - 1_000 });
  const prior = { snapshot: { quotes: [priorQuote], reopeningObservations: [] } } as unknown as Report;
  for (const changed of [{ instrument: 'Gold future' }, { currency: 'EUR' }, { unit: 'USD/g' }]) {
    assert.deepEqual(reopeningObservations(snapshot({ quotes: [quote({ ...changed, series: [] })] }), prior), []);
    assert.equal(
      reopeningObservations(snapshot({ quotes: [quote({ ...changed, series: [{ at: t - 2_000, close: 90 }] })] }), prior)[0]?.baselinePrice,
      90,
    );
  }
});

test('a previously retained reopening baseline does not roll forward with a later quote', () => {
  const prior = { snapshot: { quotes: [quote({ price: 105, asOf: t + 1_000 })], reopeningObservations: [observation] } } as unknown as Report;
  const result = reopeningObservations(snapshot({ quotes: [quote({ price: 120, series: [{ at: t + 1_000, close: 105 }] })] }), prior);
  assert.equal(result.length, 1);
  assert.equal(result[0]!.baselinePrice, 100);
  assert.equal(result[0]!.baselineAt, t - 1_000);
  assert.ok(Math.abs(result[0]!.changePct - 20) < 1e-10);
});

test('held reviews bind a cited held source and actual reopening observation to the snapshot', () => {
  const snap = snapshot({ reopeningObservations: [observation] });
  assert.doesNotThrow(() => validateEvidence(draft({ heldReviews: [validReview] }), snap));
  assert.throws(() => validateEvidence(draft({ snapshotId: 'wrong', heldReviews: [validReview] }), snap), /snapshot-mismatch/);
  const withOtherSource: Snapshot = {
    ...snap,
    sources: [...snap.sources, { id: 'other', region: 'US', title: 'Other', url: 'https://example.invalid/other', excerpt: '', publishedAt: null, retrievedAt: t }],
  };
  assert.throws(
    () =>
      validateEvidence(
        draft({
          structuralBackdrop: [{ region: 'US', issue: 'Other', interaction: 'Other', pressure: 'stable', sourceIds: ['other'] }],
          developments: [{ region: 'US', domain: 'geopolitics_energy', headline: 'Supply', detail: 'Disruption', sourceIds: ['other'] }],
          threads: [{ ...draft().threads[0]!, sourceIds: ['other'] }],
          heldReviews: [validReview],
        }),
        withOtherSource,
      ),
    /uncited-held-review/,
  );
  assert.throws(() => validateEvidence(draft({ heldReviews: [{ ...validReview, symbols: ['OTHER'] }] }), snap), /invalid-held-observation/);
  assert.throws(() => validateEvidence(draft({ heldReviews: [{ ...validReview, informationId: 'unknown' }] }), snap), /invalid-held-review/);
  assert.throws(() => validateEvidence(draft({ heldReviews: [validReview, validReview] }), snap), /invalid-held-review/);
  assert.throws(
    () => validateEvidence(draft({ heldReviews: [{ ...validReview, reaction: 'consistent', symbols: ['GOLD'] }] }), snapshot({ reopeningObservations: [] })),
    /invalid-held-observation/,
  );
  assert.throws(
    () => validateEvidence(draft({ heldReviews: [{ ...validReview, symbols: ['GOLD'] }] }), snapshot({ quotes: [quote({ asOf: t - 1 })], reopeningObservations: [observation] })),
    /invalid-held-observation/,
  );
  assert.throws(
    () => validateEvidence(draft({ heldReviews: [{ ...validReview, symbols: ['GOLD'] }] }), snapshot({ quotes: [quote({ asOf: t + 5_000 })], reopeningObservations: [observation] })),
    /invalid-held-observation/,
  );
  assert.doesNotThrow(() =>
    validateEvidence(
      draft({ heldReviews: [{ informationId: 'held-1', reaction: 'insufficient', symbols: [], analysis: 'No comparable new quote yet.' }] }),
      snapshot({ reopeningObservations: [] }),
    ),
  );
  assert.throws(
    () =>
      validateEvidence(
        draft({ heldReviews: [{ informationId: 'held-1', reaction: 'insufficient', symbols: ['GOLD'], analysis: 'No data.' }] }),
        snap,
      ),
    /invalid-held-observation/,
  );
});

test('hourly rounds require a held review when heldInformation is present; daily rounds may omit it', () => {
  const snap = snapshot({ reopeningObservations: [] });
  assert.throws(() => validateEvidence(draft(), snap), /missing-held-review/);
  assert.doesNotThrow(() => validateEvidence(draft({ snapshotId: 'daily' }), { ...snap, id: 'daily', kind: 'daily' }));
  assert.doesNotThrow(() => validateEvidence(draft(), snapshot({ heldInformation: [], reopeningObservations: [] })));
});

test('parseDraft validates held review fields, enums, and unique symbols strictly', () => {
  const base = draft({ heldReviews: [{ ...validReview }] });
  assert.deepEqual(parseDraft(JSON.stringify(base)).heldReviews, base.heldReviews);
  assert.throws(() => parseDraft(JSON.stringify({ ...base, heldReviews: [{ ...validReview, extra: true }] })), /invalid-macro-report/);
  assert.throws(() => parseDraft(JSON.stringify({ ...base, heldReviews: [{ ...validReview, reaction: 'maybe' }] })), /invalid-macro-report/);
  assert.throws(() => parseDraft(JSON.stringify({ ...base, heldReviews: [{ ...validReview, symbols: ['GOLD', 'GOLD'] }] })), /invalid-macro-report/);
});
