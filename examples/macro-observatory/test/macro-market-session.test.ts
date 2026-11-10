import test from 'node:test';
import assert from 'node:assert/strict';
import { crossedMarketClosure, marketSession, parseMarketClosures } from '../src/macro/market-session.js';

test('global weekend boundaries follow New York time in summer and winter', () => {
  const summerStart = Date.UTC(2026, 6, 10, 21); // Saturday 05:00 Beijing
  const summerEnd = Date.UTC(2026, 6, 12, 21, 5); // Monday 05:05 Beijing
  assert.equal(marketSession(summerStart - 1).closed, false);
  assert.deepEqual(marketSession(summerStart), {
    closed: true, reason: '全球周末休市', nextOpenAt: summerEnd,
  });
  assert.equal(marketSession(summerEnd).closed, false);

  const winterStart = Date.UTC(2026, 0, 9, 22); // Saturday 06:00 Beijing
  const winterEnd = Date.UTC(2026, 0, 11, 22, 5); // Monday 06:05 Beijing
  assert.equal(marketSession(winterStart - 1).closed, false);
  assert.equal(marketSession(winterStart).nextOpenAt, winterEnd);
  assert.equal(marketSession(winterEnd).closed, false);
});

test('Sunday 17:04 is closed and Sunday 17:05 is open', () => {
  assert.equal(marketSession(Date.UTC(2026, 6, 12, 21, 4)).closed, true);
  assert.equal(marketSession(Date.UTC(2026, 6, 12, 21, 5)).closed, false);
});

test('the next opening uses the actual DST offset across the spring transition', () => {
  const friday = Date.UTC(2026, 2, 6, 22); // Friday 17:00 EST
  const monday = Date.UTC(2026, 2, 8, 21, 5); // Sunday 17:05 EDT
  assert.equal(marketSession(friday).nextOpenAt, monday);
});

test('the next opening uses the actual DST offset across the autumn transition', () => {
  const friday = Date.UTC(2026, 9, 30, 21); // Friday 17:00 EDT
  const monday = Date.UTC(2026, 10, 1, 22, 5); // Sunday 17:05 EST
  assert.equal(marketSession(friday).nextOpenAt, monday);
});

test('a weekday daytime is open', () => {
  assert.deepEqual(marketSession(Date.UTC(2026, 9, 28, 16)), {
    closed: false, reason: '全球交易周内', nextOpenAt: null,
  });
});

test('crossedMarketClosure detects a weekend between two open times and not a same-week interval', () => {
  const beforeFridayClose = Date.UTC(2026, 6, 10, 20); // Friday 16:00 EDT
  const afterMondayOpen = Date.UTC(2026, 6, 13, 14); // Monday 10:00 EDT
  assert.equal(marketSession(beforeFridayClose).closed, false);
  assert.equal(marketSession(afterMondayOpen).closed, false);
  assert.equal(crossedMarketClosure(beforeFridayClose, afterMondayOpen), true);

  const monday = Date.UTC(2026, 6, 13, 14);
  const thursday = Date.UTC(2026, 6, 16, 14);
  assert.equal(crossedMarketClosure(monday, thursday), false);
});

test('crossedMarketClosure catches a special closure between open endpoints', () => {
  const from = Date.UTC(2026, 6, 14, 12);
  const to = Date.UTC(2026, 6, 14, 16);
  const closures = [{ start: Date.UTC(2026, 6, 14, 14), end: Date.UTC(2026, 6, 14, 15), reason: 'maintenance' }];
  assert.equal(crossedMarketClosure(from, to, closures), true);
  assert.equal(crossedMarketClosure(from, closures[0].start, closures), true);
});

test('crossedMarketClosure treats a legacy Sunday snapshot followed by Monday as crossing closure', () => {
  const sundayClosed = Date.UTC(2026, 6, 12, 21, 4);
  const mondayOpen = Date.UTC(2026, 6, 13, 12);
  assert.equal(crossedMarketClosure(sundayClosed, mondayOpen), true);
});

test('crossedMarketClosure uses half-open close boundaries and rejects backward clocks conservatively', () => {
  const fridayBeforeClose = Date.UTC(2026, 6, 10, 20, 59);
  const fridayClose = Date.UTC(2026, 6, 10, 21);
  const sundayOpen = Date.UTC(2026, 6, 12, 21, 5);
  const monday = Date.UTC(2026, 6, 13, 12);
  assert.equal(crossedMarketClosure(fridayBeforeClose, fridayClose), true);
  assert.equal(crossedMarketClosure(sundayOpen, monday), false);
  assert.equal(crossedMarketClosure(monday, sundayOpen), true);
});

test('crossedMarketClosure catches a DST-transition weekend while both endpoints are open', () => {
  const beforeFridayClose = Date.UTC(2026, 2, 6, 21, 59); // Friday 16:59 EST
  const afterSundayOpen = Date.UTC(2026, 2, 8, 21, 6); // Sunday 17:06 EDT
  assert.equal(marketSession(beforeFridayClose).closed, false);
  assert.equal(marketSession(afterSundayOpen).closed, false);
  assert.equal(crossedMarketClosure(beforeFridayClose, afterSundayOpen), true);
});

test('overlapping and touching extra closures join weekends into one closed interval', () => {
  const sundayOpen = Date.UTC(2026, 6, 12, 21, 5);
  const mondayClose = Date.UTC(2026, 6, 13, 12);
  const tuesdayOpen = Date.UTC(2026, 6, 14, 12);
  const closures = [
    { start: sundayOpen, end: Date.UTC(2026, 6, 13, 10), reason: 'maintenance' },
    { start: Date.UTC(2026, 6, 13, 10), end: mondayClose, reason: 'follow-up' },
    { start: mondayClose - 1, end: tuesdayOpen, reason: 'incident' },
  ];
  const result = marketSession(Date.UTC(2026, 6, 12, 21, 4), closures);
  assert.equal(result.closed, true);
  assert.equal(result.nextOpenAt, tuesdayOpen);
  assert.equal(marketSession(tuesdayOpen, closures).closed, false);
});

test('market closure config requires a bounded JSON array of zoned ISO timestamps', () => {
  assert.deepEqual(parseMarketClosures(undefined), []);
  assert.deepEqual(parseMarketClosures('[{"reason":"  holiday  ","end":"2026-12-25T18:00:00-05:00","start":"2026-12-25T17:00:00-05:00"}]'), [
    { reason: 'holiday', start: Date.parse('2026-12-25T17:00:00-05:00'), end: Date.parse('2026-12-25T18:00:00-05:00') },
  ]);
  for (const value of [
    '{',
    '{}',
    '[{"start":"2026-12-25T17:00:00","end":"2026-12-25T18:00:00Z","reason":"x"}]',
    '[{"start":"2026-02-30T12:00:00Z","end":"2026-03-01T12:00:00Z","reason":"x"}]',
    '[{"start":"2026-12-25T18:00:00Z","end":"2026-12-25T17:00:00Z","reason":"x"}]',
    JSON.stringify([{ start: '2026-12-25T17:00:00Z', end: '2026-12-25T18:00:00Z', reason: 'x'.repeat(201) }]),
    JSON.stringify(Array.from({ length: 101 }, () => ({ start: '2026-12-25T17:00:00Z', end: '2026-12-25T18:00:00Z', reason: 'x' }))),
  ]) assert.throws(() => parseMarketClosures(value), { message: 'Invalid SOLARIS_MARKET_CLOSURES' });
});
