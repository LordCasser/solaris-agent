import { marketSession, type MarketClosure } from './market-session.js';
import type { Draft, ReopeningObservation, Report, Snapshot } from './types.js';

// All numbers come from saved observations of the same instrument, currency and unit.
export function reopeningObservations(
  snapshot: Snapshot,
  previous?: Report,
  closures?: MarketClosure[],
): ReopeningObservation[] {
  if (snapshot.market.closed) return [];
  const result: ReopeningObservation[] = [];
  for (const held of snapshot.heldInformation) {
    for (const quote of snapshot.quotes) {
      if (
        quote.status === 'stale' ||
        !Number.isFinite(quote.price) ||
        quote.price <= 0 ||
        !Number.isFinite(quote.asOf) ||
        quote.asOf <= held.recordedAt ||
        quote.asOf > snapshot.collectedAt ||
        marketSession(quote.asOf, closures).closed
      ) {
        continue;
      }
      const old = previous?.snapshot.quotes.find(
        q =>
          q.symbol === quote.symbol &&
          q.instrument === quote.instrument &&
          q.currency === quote.currency &&
          q.unit === quote.unit,
      );
      const retained = old
        ? previous?.snapshot.reopeningObservations.find(
            o => o.informationId === held.id && o.symbol === quote.symbol,
          )
        : undefined;
      const points = retained
        ? [{ at: retained.baselineAt, close: retained.baselinePrice }]
        : [...(old ? [{ at: old.asOf, close: old.price }] : []), ...quote.series];
      const baseline = points
        .filter(p => Number.isFinite(p.at) && Number.isFinite(p.close) && p.close > 0 && p.at < held.recordedAt)
        .sort((a, b) => b.at - a.at)[0];
      if (!baseline) continue;
      const changePct = (quote.price / baseline.close - 1) * 100;
      if (Number.isFinite(changePct)) {
        result.push({
          informationId: held.id,
          symbol: quote.symbol,
          baselinePrice: baseline.close,
          baselineAt: baseline.at,
          changePct,
        });
      }
    }
  }
  return result;
}

export function validateHeldReviews(draft: Draft, snapshot: Snapshot) {
  const information = snapshot.heldInformation;
  const reviews = draft.heldReviews;
  if (snapshot.kind === 'hourly' && information.length > 0 && !reviews.length) {
    throw new Error('missing-held-review');
  }
  const cited = new Set(
    [...draft.developments, ...draft.transmission, ...draft.structuralBackdrop, ...draft.threads].flatMap(
      item => item.sourceIds,
    ),
  );
  const seen = new Set<string>();
  for (const review of reviews) {
    const held = information.find(item => item.id === review.informationId);
    if (!held || seen.has(held.id)) throw new Error('invalid-held-review');
    seen.add(held.id);
    if (!held.sourceIds.some(id => cited.has(id))) throw new Error('uncited-held-review');
    if (review.reaction === 'insufficient' ? review.symbols.length !== 0 : review.symbols.length === 0) {
      throw new Error('invalid-held-observation');
    }
    for (const symbol of review.symbols) {
      const observation = snapshot.reopeningObservations.find(
        o => o.informationId === held.id && o.symbol === symbol,
      );
      const quote = snapshot.quotes.find(q => q.symbol === symbol);
      if (
        !observation ||
        !quote ||
        quote.status === 'stale' ||
        !Number.isFinite(quote.price) ||
        quote.price <= 0 ||
        !Number.isFinite(quote.asOf) ||
        quote.asOf <= held.recordedAt ||
        quote.asOf > snapshot.collectedAt ||
        marketSession(quote.asOf).closed ||
        !Number.isFinite(observation.baselineAt) ||
        observation.baselineAt >= held.recordedAt ||
        !Number.isFinite(observation.baselinePrice) ||
        observation.baselinePrice <= 0 ||
        !Number.isFinite(observation.changePct) ||
        Math.abs(observation.changePct - (quote.price / observation.baselinePrice - 1) * 100) > 1e-8
      ) {
        throw new Error('invalid-held-observation');
      }
    }
  }
}
