import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseDraft, validateEvidence } from '../src/macro/report.js';
import { collectEvidence, fetchJson, instruments, parseQuote, parseFmpQuote } from '../src/macro/sources.js';
import { MacroStore } from '../src/macro/store.js';
import { DAY, WEEK } from '../src/macro/types.js';
import type { Draft, Evaluation, Quote, Snapshot } from '../src/macro/types.js';

const now = Date.UTC(2026, 9, 24, 12);
const quote = (overrides: Partial<Quote> = {}): Quote => ({
  symbol: 'EURUSD=X',
  name: '欧元 / 美元',
  group: 'fx',
  currency: 'USD',
  instrument: 'EUR/USD',
  price: 1.1,
  previousClose: 1.09,
  changePct: 0.9,
  asOf: now - 60_000,
  sourceUrl: 'https://example.invalid',
  status: 'reference',
  series: [],
  ...overrides,
});
const snapshot = (overrides: Partial<Snapshot> = {}): Snapshot => ({
  id: 'r1',
  kind: 'hourly',
  scheduledAt: now - 10_000,
  collectedAt: now - 5_000,
  day: '2026-10-24',
  timezone: 'UTC',
  sources: [{ id: 's1', region: 'US', title: 'Fed', url: 'https://example.invalid', excerpt: '', publishedAt: null, retrievedAt: now }],
  quotes: [quote()],
  indicators: [],
  knowledge: [],
  activeThreads: [],
  gaps: [],
  history: { total: 0, previousId: null, memory: '', briefMemory: '', recent: [], calibration: null },
  evaluations: [],
  changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
  market: { closed: false, reason: 'open', nextOpenAt: null },
  heldInformation: [],
  reopeningObservations: [],
  ...overrides,
});
const draft = (overrides: Partial<Draft> = {}): Draft => ({
  snapshotId: 'r1',
  title: 'Rates',
  summary: 'Summary',
  regime: 'steady',
  structuralBackdrop: [
    { region: 'US', issue: 'Fiscal term premium', interaction: 'High real yield', pressure: 'elevated', sourceIds: ['s1'] },
  ],
  developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'Fed update', detail: 'Fact', sourceIds: ['s1'] }],
  transmission: [],
  threads: [
    {
      id: 'us-real-rate-anchor',
      title: 'US Real Rate Anchor',
      domain: 'monetary_fiscal',
      status: 'monitoring',
      hypothesis: 'Real yields cap multiples',
      latestEvidence: 'Steady',
      falsificationTriggers: 'Core PCE drop',
      watchSymbols: ['EURUSD=X'],
      watchQueries: [],
      sourceIds: ['s1'],
    },
  ],
  charts: [],
  outlook: 'Outlook',
  forecasts: [],
  risks: ['Tail risk'],
  memory: 'Keep watching rates',
  calibrationNotes: [],
  heldReviews: [],
  ...overrides,
});
const forecast: Draft['forecasts'][number] = {
  symbol: 'EURUSD=X',
  direction: 'up',
  thresholdPct: 1,
  confidence: 0.8,
  thesis: 'Rates rise',
  invalidation: 'Rates fall',
};

test('parseDraft rejects malformed JSON, extra keys, non-finite confidence, and unknown enums', () => {
  assert.throws(() => parseDraft('{'), SyntaxError);
  const valid = draft();
  assert.throws(() => parseDraft(JSON.stringify({ ...valid, unexpected: true })), /invalid-macro-report/);
  for (const confidence of [NaN, Infinity, -Infinity]) {
    assert.throws(() => parseDraft(JSON.stringify({ ...valid, forecasts: [{ ...forecast, confidence }] })), /invalid-macro-report/);
  }
  assert.throws(() => parseDraft(JSON.stringify({ ...valid, forecasts: [{ ...forecast, direction: 'sideways' }] })), /invalid-macro-report/);
});

test('validateEvidence rejects unretained citations, duplicate structural regions/threads, missing baselines, and daily rewrites', () => {
  const base = snapshot();
  assert.throws(
    () => validateEvidence(draft({ developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'x', detail: 'y', sourceIds: ['missing'] }] }), base),
    /unknown-citation/,
  );
  assert.throws(
    () =>
      validateEvidence(
        draft({
          structuralBackdrop: [
            { region: 'US', issue: 'a', interaction: 'b', pressure: 'elevated', sourceIds: ['s1'] },
            { region: 'US', issue: 'c', interaction: 'd', pressure: 'stable', sourceIds: ['s1'] },
          ],
        }),
        base,
      ),
    /duplicate-structural-region/,
  );
  assert.throws(
    () =>
      validateEvidence(
        draft({
          threads: [draft().threads[0]!, draft().threads[0]!],
        }),
        base,
      ),
    /duplicate-thread-id/,
  );
  assert.throws(() => validateEvidence(draft({ forecasts: [forecast] }), snapshot({ quotes: [] })), /invalid-forecast-baseline/);
  assert.throws(() => validateEvidence(draft({ forecasts: [forecast] }), snapshot({ quotes: [quote({ status: 'stale' })] })), /invalid-forecast-baseline/);
  assert.throws(() => validateEvidence(draft({ forecasts: [forecast, { ...forecast }] }), base), /invalid-forecast-baseline/);
  assert.throws(() => validateEvidence(draft({ forecasts: [forecast] }), snapshot({ kind: 'daily' })), /calibration-cannot-rewrite-forecasts/);
});

test('historical knowledge citations are allowed for structuralBackdrop, transmission, and threads, but forbidden for developments', () => {
  const document = {
    id: 'k'.repeat(64),
    path: 'rates/overview.md',
    title: 'Rates',
    excerpt: 'Historical rate transmission',
    modifiedAt: '2026-10-20T00:00:00.000Z',
  };
  const retained = snapshot({ knowledge: [document] });
  assert.doesNotThrow(() =>
    validateEvidence(
      draft({
        structuralBackdrop: [{ region: 'JP', issue: 'Debt vs normalization', interaction: 'Carry unwind risk', pressure: 'elevated', sourceIds: [document.id] }],
        transmission: [{ from: 'rates', to: 'FX', channel: 'fx_carry', mechanism: 'Higher yields may support the currency', confidence: 'medium', sourceIds: [document.id] }],
        threads: [{ ...draft().threads[0]!, sourceIds: [document.id] }],
      }),
      retained,
    ),
  );
  assert.throws(
    () => validateEvidence(draft({ developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'Historical note', detail: 'This is not current news', sourceIds: [document.id] }] }), retained),
    /unknown-citation/,
  );
});

test('SQLite memory store publishes idempotently, persists tracking_threads across updates, and migrates pre-v2 tables non-destructively', () => {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-v2-migrate-'));
  const dbPath = join(dir, 'observatory.sqlite');
  try {
    const legacyDb = new DatabaseSync(dbPath);
    legacyDb.exec(`
      CREATE TABLE snapshots(id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE reports(seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, at INTEGER NOT NULL, body TEXT NOT NULL);
      INSERT INTO reports(id, kind, at, body) VALUES ('legacy-1', 'hourly', 1000, '{"legacy":true}');
    `);
    legacyDb.close();

    const store = new MacroStore(dbPath);
    try {
      const backupCount = Number(store.db.prepare('SELECT COUNT(*) AS n FROM reports_v1_backup').get()!.n);
      assert.equal(backupCount, 1);
      assert.equal(store.list({ limit: 10 }).items.length, 0);

      const first = store.publish(draft({ snapshotId: 'one', memory: 'First memory' }), snapshot({ id: 'one', scheduledAt: now - 3000 }));
      const duplicate = store.publish(draft({ snapshotId: 'one', title: 'ignored' }), snapshot({ id: 'one', scheduledAt: now - 3000 }));
      assert.deepEqual(duplicate, first);
      store.publish(draft({ snapshotId: 'two', title: 'Second' }), snapshot({ id: 'two', scheduledAt: now - 2000 }));
      store.publish(draft({ snapshotId: 'three', title: 'Third' }), snapshot({ id: 'three', scheduledAt: now - 1000 }));

      const active = store.activeThreads();
      assert.equal(active.length, 1);
      assert.equal(active[0]!.id, 'us-real-rate-anchor');
      assert.equal(active[0]!.updateCount, 3);
      assert.equal(active[0]!.createdAt, now - 3000);
      assert.equal(active[0]!.lastReportId, 'three');

      const history = store.history('hourly', now);
      assert.equal(history.total, 3);
      assert.equal(history.previousId, 'three');
      assert.equal(history.memory, 'Keep watching rates');
      const page = store.list({ limit: 2 });
      assert.deepEqual(page.items.map(x => x.id), ['three', 'two']);
      assert.ok(page.next);
      assert.deepEqual(store.list({ limit: 2, before: page.next! }).items.map(x => x.id), ['one']);
      assert.equal(store.list({ kind: 'daily', limit: 2 }).items.length, 0);
    } finally {
      store.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('forecast evaluation waits for a valid seven-day observation and refuses future or changed contracts', () => {
  const store = new MacroStore(':memory:');
  try {
    const issued = store.publish(draft({ snapshotId: 'issued', forecasts: [forecast] }), snapshot({ id: 'issued', quotes: [quote({ asOf: now - 1000 })] }));
    const dueAt = issued.publishedAt + WEEK;
    const future = quote({ asOf: dueAt + 60_000, price: 1.2 });
    let result = store.evaluations([future], dueAt);
    assert.equal(result[0]!.status, 'pending');
    assert.equal(result[0]!.observed, null);
    const changed = quote({ asOf: dueAt + 60_000, price: 1.2, instrument: 'EUR/USD CFD' });
    result = store.evaluations([changed], dueAt + 2 * 60_000);
    assert.equal(result[0]!.status, 'pending');
    assert.equal(result[0]!.observed, null);
    result = store.evaluations([quote({ asOf: dueAt + 60_000, price: 1.2 })], dueAt + 2 * 60_000);
    assert.equal(result[0]!.status, 'hit');
    assert.equal(result[0]!.observed, 1.2);
    assert.ok(Math.abs(result[0]!.brier! - 0.04) < 1e-12);
    const dailyEvaluation: Evaluation = { ...result[0]! };
    store.publish(
      draft({ snapshotId: 'calibration', forecasts: [], calibrationNotes: ['one settled forecast'] }),
      snapshot({ id: 'calibration', kind: 'daily', scheduledAt: dueAt + 3 * 60_000, evaluations: [dailyEvaluation] }),
    );
    assert.deepEqual(store.evaluations([quote({ asOf: dueAt + DAY, price: 0.9 })], dueAt + DAY), []);
    const second = store.publish(draft({ snapshotId: 'second', forecasts: [forecast] }), snapshot({ id: 'second', quotes: [quote({ asOf: now - 1000 })] }));
    const secondDue = second.publishedAt + WEEK;
    assert.equal(store.evaluations([], secondDue + DAY + 1)[0]!.status, 'unavailable');
  } finally {
    store.close();
  }
});

test('parseQuote rejects mismatched symbols, future times, provider errors, and does not treat chart range start as yesterday', () => {
  const instrument = instruments[0];
  const payload = (meta: Record<string, unknown>, timestamps: number[] = [], closes: (number | null)[] = []) => ({
    chart: {
      result: [
        {
          meta: {
            symbol: instrument[0],
            currency: 'USD',
            regularMarketPrice: 1.2,
            regularMarketTime: Math.floor(now / 1000),
            ...meta,
          },
          timestamp: timestamps,
          indicators: { quote: [{ close: closes }] },
        },
      ],
    },
  });
  assert.throws(() => parseQuote(payload({ symbol: 'UNKNOWN' }), instrument, now), /invalid-quote/);
  assert.throws(() => parseQuote(payload({ regularMarketTime: Math.ceil((now + 120_000) / 1000) }), instrument, now), /invalid-quote-time/);
  assert.throws(() => parseQuote({ chart: { error: { code: 'Not Found' } } }, instrument, now), /invalid-quote/);
  const quoteWithoutPrevious = parseQuote(payload({ chartPreviousClose: 1.05 }), instrument, now);
  assert.equal(quoteWithoutPrevious.previousClose, null);
  assert.equal(quoteWithoutPrevious.changePct, null);
  assert.deepEqual(parseQuote(payload({}), instrument, now).series, []);
});

test('calibration scores a miss, a down move and a range boundary without early verdicts', () => {
  const store = new MacroStore(':memory:');
  try {
    for (const [id, direction] of [
      ['up', 'up'],
      ['down', 'down'],
      ['range', 'range'],
    ] as const) {
      store.publish(draft({ snapshotId: id, forecasts: [{ ...forecast, direction }] }), snapshot({ id, quotes: [quote({ price: 100, asOf: now - 1000 })] }));
    }
    const due = store.latest()!.publishedAt + WEEK;
    const observations = [quote({ price: 99, asOf: due + 60_000 })];
    const result = store.evaluations(observations, due + 120_000);
    assert.equal(result.find(e => e.reportId === 'up')!.status, 'miss');
    assert.equal(result.find(e => e.reportId === 'down')!.status, 'hit');
    assert.equal(result.find(e => e.reportId === 'range')!.status, 'miss');
    assert.ok(store.evaluations([quote({ price: 110, asOf: now })], now).every(e => e.status === 'pending'));
    const history = store.history('daily', due);
    assert.equal(history.recent.length, 0);
    assert.ok(history.briefMemory);
  } finally {
    store.close();
  }
});

test('fetchJson caps response bytes and reports HTTP failures', async () => {
  const oversized = async () => new Response(new Uint8Array(2_000_001), { status: 200 });
  await assert.rejects(fetchJson('https://example.invalid', {}, oversized), /upstream-response-too-large/);
  await assert.rejects(fetchJson('https://example.invalid', {}, async () => new Response('no', { status: 503 })), /upstream-http-503/);
});

test('DeepSeek search uses its official request contract and covers every official domain in bounded queries', async () => {
  const requests: Array<{ query: string; count: number; need_content: boolean }> = [];
  const domains = [
    'federalreserve.gov',
    'treasury.gov',
    'whitehouse.gov',
    'bls.gov',
    'bea.gov',
    'gov.cn',
    'pbc.gov.cn',
    'mof.gov.cn',
    'stats.gov.cn',
    'ndrc.gov.cn',
    'ecb.europa.eu',
    'ec.europa.eu',
    'consilium.europa.eu',
    'eurostat.ec.europa.eu',
    'imf.org',
    'worldbank.org',
    'boj.or.jp',
    'bankofengland.co.uk',
    'opec.org',
    'un.org',
    'bis.org',
  ];
  const result = await collectEvidence({
    deepseekKey: 'search-secret',
    day: '2026-10-25',
    signal: new AbortController().signal,
    monitorOnly: true,
    fetcher: async (url, init) => {
      assert.equal(String(url), 'https://api.deepseek.com/v1/tools/search');
      assert.equal((init!.headers as Record<string, string>).authorization, 'Bearer search-secret');
      assert.equal((init!.headers as Record<string, string>)['content-type'], 'application/json');
      assert.equal(init!.method, 'POST');
      const body = JSON.parse(String(init!.body));
      requests.push(body);
      return Response.json({ results: [] });
    },
  });
  assert.equal(requests.length, 21);
  assert.deepEqual(result.sources, []);
  assert.deepEqual(result.quotes, []);
  assert.ok(requests.every(body => body.count === 5 && body.need_content === false && [...body.query].length <= 128));
  for (const domain of domains) assert.ok(requests.some(body => body.query.includes(`site:${domain}`)), `missing ${domain}`);
  for (const topic of ['tariffs', 'sanctions', 'geopolitics', 'carry', 'semiconductor', 'IPO', 'sovereign']) {
    assert.ok(requests.some(body => body.query.includes(topic)), `missing ${topic}`);
  }
  assert.ok(requests.every(body => body.query.includes('after:2026-10-24') && body.query.includes('before:2026-10-26')));
  assert.ok(requests.every(body => !('time_range' in body) && !('include_domains' in body)));
  await assert.rejects(
    collectEvidence({
      deepseekKey: 'unused',
      day: '2026-10-25',
      signal: new AbortController().signal,
      monitorOnly: true,
      fetcher: async () => {
        throw new Error('offline');
      },
    }),
    /all-sources-unavailable/,
  );
});

test('a failed official domain batch does not discard a successful batch from the same region', async () => {
  const evidence = await collectEvidence({
    deepseekKey: 'unused',
    day: '2026-10-24',
    signal: new AbortController().signal,
    monitorOnly: true,
    now,
    fetcher: async (_input, init) => {
      const { query } = JSON.parse(String(init!.body));
      if (query.includes('site:federalreserve.gov')) return new Response('down', { status: 503 });
      if (query.includes('site:treasury.gov')) {
        return Response.json({ results: [{ url: 'https://treasury.gov/news', title: 'Treasury update', summary: 'Evidence', date: '2026-10-24T11:00:00Z' }] });
      }
      return Response.json({ results: [] });
    },
  });
  assert.equal(evidence.sources.length, 1);
  assert.equal(evidence.sources[0]!.region, 'US');
  assert.ok(evidence.gaps.includes('US 政策检索不可用'));
});

test('official FMP adapter checks symbol and timestamps and keeps its key out of stored source URLs', async () => {
  const value = { symbol: 'EURUSD', name: 'EUR/USD', price: 1.1, previousClose: 1, timestamp: now / 1000 };
  const q = parseFmpQuote([value], instruments[0], now);
  assert.equal(q.symbol, 'EURUSD=X');
  assert.ok(Math.abs(q.changePct! - 10) < 1e-9);
  assert.match(q.instrument, /^FMP:/);
  assert.throws(() => parseFmpQuote([{ ...value, symbol: 'GBPUSD' }], instruments[0], now), /invalid-quote/);
  assert.throws(() => parseFmpQuote([{ ...value, timestamp: now / 1000 + 120 }], instruments[0], now), /invalid-quote-time/);
  const evidence = await collectEvidence({
    deepseekKey: 'search-secret',
    fmpKey: 'market-secret',
    day: '2026-10-24',
    signal: new AbortController().signal,
    now,
    fetcher: async (url, init) => {
      assert.ok(!String(url).includes('secret'));
      if (String(url).includes('qt.gtimg.cn') || String(url).includes('hq.sinajs.cn')) return new Response('offline', { status: 503 });
      if (String(url).includes('financialmodelingprep.com')) {
        assert.equal((init!.headers as Record<string, string>).apikey, 'market-secret');
        return Response.json([value]);
      }
      assert.equal((init!.headers as Record<string, string>).authorization, 'Bearer search-secret');
      return Response.json({ results: [] });
    },
  });
  assert.equal(evidence.quotes.length, 1);
  assert.ok(!JSON.stringify(evidence).includes('secret'));
});

test('collectEvidence rejects total outage but returns useful partial evidence and explicit gaps', async () => {
  const signal = new AbortController().signal;
  const allFail = async () => new Response('down', { status: 503 });
  await assert.rejects(collectEvidence({ deepseekKey: 'unused', day: '2026-10-24', signal, fetcher: allFail }), /all-sources-unavailable/);
  const partial = await collectEvidence({
    deepseekKey: 'unused',
    day: '2026-10-24',
    signal,
    now,
    fetcher: async input => {
      const url = String(input);
      if (url.includes('api.deepseek.com')) {
        return new Response(JSON.stringify({ results: [{ url: 'https://news.example/story', title: 'News', summary: 'evidence' }] }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response('down', { status: 503 });
    },
  });
  assert.equal(partial.sources.length, 1);
  assert.equal(partial.quotes.length, 0);
  assert.ok(partial.gaps.length > 0);
});

test('DeepSeek maps summary and publication dates and excludes future results', async () => {
  let first = true;
  const evidence = await collectEvidence({
    deepseekKey: 'unused',
    day: '2026-10-24',
    signal: new AbortController().signal,
    now,
    monitorOnly: true,
    fetcher: async () => {
      if (first) {
        first = false;
        return Response.json({
          results: [
            { url: 'https://news.example/dated', title: 'Dated', summary: 'Long summary', snippet: 'Short snippet', content: 'Ignored content', date: '2026-10-24T11:00:00Z' },
            { url: 'https://news.example/null', title: 'Unknown date', summary: '', snippet: 'Snippet fallback', content: 'Ignored content', date: null },
            { url: 'https://news.example/old', title: 'Outside 24 hours', summary: 'Old text', date: new Date(now - 24 * 60 * 60_000 - 1).toISOString() },
            { url: 'https://news.example/future', title: 'Future', summary: 'Future text', date: new Date(now + 1).toISOString() },
          ],
        });
      }
      return Response.json({ results: [] });
    },
  });
  assert.deepEqual(evidence.sources.map(source => source.url).sort(), ['https://news.example/dated', 'https://news.example/null']);
  assert.equal(evidence.sources.find(source => source.url.endsWith('/dated'))!.excerpt, 'Long summary');
  const unknown = evidence.sources.find(source => source.url.endsWith('/null'))!;
  assert.equal(unknown.excerpt, 'Snippet fallback');
  assert.equal(unknown.publishedAt, null);
  assert.equal(evidence.sources.find(source => source.url.endsWith('/dated'))!.publishedAt, '2026-10-24T11:00:00.000Z');
});

test('empty daily policy searches retain the gap and use a one-week fallback without inventing publication dates', async () => {
  const queriesSeen: string[] = [];
  const evidence = await collectEvidence({
    deepseekKey: 'unused',
    fmpKey: 'unused',
    day: '2026-10-24',
    signal: new AbortController().signal,
    now,
    fetcher: async (input, init) => {
      if (String(input).includes('qt.gtimg.cn') || String(input).includes('hq.sinajs.cn')) return new Response('offline', { status: 503 });
      if (String(input).includes('financialmodelingprep.com')) return new Response('subscription required', { status: 402 });
      const body = JSON.parse(String(init!.body));
      queriesSeen.push(body.query);
      if (body.query.includes('after:2026-10-23')) return Response.json({ results: [] });
      const domain = body.query.match(/site:([^ ]+)/)?.[1] ?? `market-${queriesSeen.length}.example`;
      return Response.json({ results: [{ url: `https://${domain}/policy`, title: `Background ${queriesSeen.length}`, summary: 'Policy background' }] });
    },
  });
  assert.equal(queriesSeen.filter(query => query.includes('after:2026-10-23')).length, 21);
  assert.equal(queriesSeen.filter(query => query.includes('after:2026-10-18')).length, 21);
  assert.ok(queriesSeen.every(query => [...query].length <= 128));
  assert.ok(queriesSeen.filter(query => query.includes('after:2026-10-18')).every(query => query.includes('before:2026-10-25')));
  assert.equal(evidence.sources.length, 21);
  assert.ok(evidence.sources.every(s => s.publishedAt === null));
  assert.equal(evidence.gaps.filter(g => g.includes('最近 24 小时')).length, 10);
  assert.equal(evidence.gaps.filter(g => g.includes('订阅权限')).length, 18);
});
