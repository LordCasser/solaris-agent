import { instruments } from './sources.js';
import type { Changes, Report, RoundOutput, Snapshot } from './types.js';

const BASELINE_SYMBOLS = new Set<string>(instruments.map(item => item[0]));

// Compare with the last published brief so several quiet hours cannot reset the baseline.
export const moveThresholds = {
  fx: 0.35,
  equity: 1,
  watchedStock: 2,
  commodity: 1.5,
  holdings: 0.5,
  volatility: 8,
  rateBp: 0.08,
  spreadBp: 0.15,
};

export function canonicalSourceUrl(url: string) {
  const value = new URL(url);
  value.hash = '';
  for (const key of [...value.searchParams.keys()]) {
    if (/^utm_/i.test(key) || ['fbclid', 'gclid'].includes(key)) value.searchParams.delete(key);
  }
  value.searchParams.sort();
  return value.href;
}

export function assessChanges(snapshot: Snapshot, previous?: Report): Changes {
  const changes: Changes = {
    baselineId: previous?.id ?? null,
    since: previous?.snapshot.collectedAt ?? null,
    newsSourceIds: [],
    unverifiedSourceIds: [],
    marketMoves: [],
  };
  if (!previous) return changes;
  const seen = new Map(previous.snapshot.sources.map(source => [canonicalSourceUrl(source.url), source]));
  for (const source of snapshot.sources) {
    const old = seen.get(canonicalSourceUrl(source.url));
    const publishedAt = source.publishedAt === null ? NaN : Date.parse(source.publishedAt);
    if (Number.isFinite(publishedAt)) {
      if (
        publishedAt > previous.snapshot.collectedAt &&
        publishedAt <= snapshot.collectedAt &&
        source.publishedAt !== old?.publishedAt
      ) {
        changes.newsSourceIds.push(source.id);
      }
    } else if (!old) {
      changes.unverifiedSourceIds.push(source.id);
    }
  }
  for (const quote of snapshot.quotes) {
    const old = previous.snapshot.quotes.find(
      q =>
        q.symbol === quote.symbol &&
        q.instrument === quote.instrument &&
        q.currency === quote.currency &&
        q.unit === quote.unit,
    );
    if (
      !old ||
      quote.status === 'stale' ||
      old.status === 'stale' ||
      quote.asOf <= old.asOf ||
      quote.asOf > snapshot.collectedAt ||
      old.price <= 0 ||
      quote.price <= 0
    ) {
      continue;
    }
    const changePct = (quote.price / old.price - 1) * 100;
    const thresholdPct =
      quote.group === 'equity' && !BASELINE_SYMBOLS.has(quote.symbol)
        ? moveThresholds.watchedStock
        : moveThresholds[quote.group];
    if (Number.isFinite(changePct) && Math.abs(changePct) + 1e-9 >= thresholdPct) {
      changes.marketMoves.push({ id: quote.symbol, changePct, thresholdPct });
    }
  }
  for (const item of snapshot.indicators) {
    const old = previous.snapshot.indicators.find(
      q => q.id === item.id && q.unit === item.unit && q.sourceUrl === item.sourceUrl,
    );
    if (!old || item.asOf <= old.asOf || item.asOf > snapshot.collectedAt) continue;
    if (item.unit === '%') {
      const diff = item.value - old.value;
      const thresholdPct = item.id === 'US_HY_OAS' ? moveThresholds.spreadBp : moveThresholds.rateBp;
      if (Number.isFinite(diff) && Math.abs(diff) + 1e-9 >= thresholdPct) {
        changes.marketMoves.push({ id: item.id, changePct: diff, thresholdPct });
      }
      continue;
    }
    if (old.value <= 0 || item.value <= 0) continue;
    const changePct = (item.value / old.value - 1) * 100;
    const thresholdPct =
      item.id === 'GLD_TONNES'
        ? moveThresholds.holdings
        : item.id === 'GLD_NAV'
          ? moveThresholds.commodity
          : item.id === 'VIX'
            ? moveThresholds.volatility
            : moveThresholds.equity;
    if (Number.isFinite(changePct) && Math.abs(changePct) + 1e-9 >= thresholdPct) {
      changes.marketMoves.push({ id: item.id, changePct, thresholdPct });
    }
  }
  return changes;
}

// A quiet round is a successful check, not a publication error or a new forecast baseline.
export function skipReason(output: RoundOutput, snapshot: Snapshot): string | undefined {
  if (output.snapshotId !== snapshot.id) throw new Error('snapshot-mismatch');
  if ('held' in output) throw new Error('invalid-held-round');
  if ('skipped' in output) {
    if (snapshot.kind !== 'hourly' || !snapshot.changes.baselineId || snapshot.changes.marketMoves.length) {
      throw new Error('invalid-skipped-round');
    }
    return output.reason;
  }
  const changes = snapshot.changes;
  if (snapshot.kind !== 'hourly' || !changes.baselineId || changes.marketMoves.length) return;
  const candidates = new Set([...changes.newsSourceIds, ...changes.unverifiedSourceIds]);
  const cited = [
    ...output.developments,
    ...output.transmission,
    ...output.structuralBackdrop,
    ...output.threads,
  ].flatMap(item => item.sourceIds);
  if (!cited.some(id => candidates.has(id))) {
    return '未发现新增且影响宏观与产业判断的新闻或显著行情异动，沿用最近有效简报。';
  }
}
