import { defineTool, type ToolContext } from 'solaris-agent';
import { REGIONS, type KnowledgeDocument, type Quote, type Region, type Snapshot, type Source } from './types.js';

export type PursueQuery = { region: Region; query: string };
export type PursueArgs = {
  queries?: PursueQuery[];
  symbols?: string[];
  knowledgeQuery?: string;
};
export type PursueResult = {
  snapshotId: string;
  frozen: boolean;
  remainingCalls: number;
  addedSources: Source[];
  addedQuotes: {
    symbol: string;
    name: string;
    price: number;
    previousClose: number | null;
    changePct: number | null;
    change7dPct: number | null;
    change30dPct: number | null;
    unit: string;
    asOf: number;
    status: Quote['status'];
    observations: number;
  }[];
  existingSymbols: string[];
  addedKnowledge: KnowledgeDocument[];
  notes: string[];
};

const REGION_SET = new Set<string>(REGIONS);

export function parsePursueArgs(raw: unknown): PursueArgs {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('invalid-pursue-arguments');
  const value = raw as Record<string, unknown>;
  for (const key of Object.keys(value)) {
    if (!['queries', 'symbols', 'knowledgeQuery'].includes(key)) throw new Error(`unknown-pursue-field:${key}`);
  }
  let queries: PursueQuery[] | undefined;
  if (value.queries !== undefined) {
    if (!Array.isArray(value.queries) || value.queries.length > 4) throw new Error('invalid-pursue-queries');
    queries = value.queries.map(item => {
      if (!item || typeof item !== 'object' || Array.isArray(item)) throw new Error('invalid-pursue-query');
      const entry = item as Record<string, unknown>;
      if (typeof entry.region !== 'string' || !REGION_SET.has(entry.region) || typeof entry.query !== 'string') {
        throw new Error('invalid-pursue-query');
      }
      const trimmed = entry.query.trim();
      if (!trimmed || trimmed.length > 100) throw new Error('invalid-pursue-query-length');
      return { region: entry.region as Region, query: trimmed };
    });
  }
  let symbols: string[] | undefined;
  if (value.symbols !== undefined) {
    if (!Array.isArray(value.symbols) || value.symbols.length > 8) throw new Error('invalid-pursue-symbols');
    const normalized = value.symbols.map(item => {
      if (typeof item !== 'string') throw new Error('invalid-pursue-symbol');
      const clean = item.trim().toUpperCase();
      if (!/^[A-Z^][A-Z0-9.^=-]{0,11}$/.test(clean)) throw new Error('invalid-pursue-symbol');
      return clean;
    });
    symbols = [...new Set(normalized)];
  }
  let knowledgeQuery: string | undefined;
  if (value.knowledgeQuery !== undefined) {
    if (typeof value.knowledgeQuery !== 'string') throw new Error('invalid-pursue-knowledge-query');
    const trimmed = value.knowledgeQuery.trim();
    if (!trimmed || trimmed.length > 160) throw new Error('invalid-pursue-knowledge-query');
    knowledgeQuery = trimmed;
  }
  return {
    ...(queries ? { queries } : {}),
    ...(symbols ? { symbols } : {}),
    ...(knowledgeQuery ? { knowledgeQuery } : {}),
  };
}

export function macroPursueTool(
  executePursue: (context: ToolContext, args: PursueArgs) => Promise<PursueResult>,
) {
  return defineTool<PursueArgs, PursueResult>({
    name: 'macro_pursue',
    description:
      'Follow up on macro, sovereign structural, capital-market (IPO/insider cash-out/deleveraging), geopolitical, or industry-chain leads (such as AI & semiconductor supply chains: NVDA, TSM, ASML, AVGO, AMD, MU, MSFT, META, GOOGL, AMZN, SMH) after reading macro_snapshot. Appends verified news, live quotes with 30-day history, and finance knowledge mechanisms into this round’s snapshot.',
    parameters: {
      type: 'object',
      properties: {
        queries: {
          type: 'array',
          maxItems: 4,
          items: {
            type: 'object',
            properties: {
              region: { type: 'string', enum: [...REGIONS] },
              query: { type: 'string', minLength: 1, maxLength: 100 },
            },
            required: ['region', 'query'],
            additionalProperties: false,
          },
        },
        symbols: {
          type: 'array',
          maxItems: 8,
          uniqueItems: true,
          items: { type: 'string', minLength: 1, maxLength: 12 },
        },
        knowledgeQuery: { type: 'string', minLength: 1, maxLength: 160 },
      },
      additionalProperties: false,
    },
    parse: parsePursueArgs,
    replay: 'safe',
    execute: (args, context) => executePursue(context, args),
    toModel: value =>
      JSON.stringify({
        ...value,
        addedSources: value.addedSources.map(s => ({ ...s, excerpt: s.excerpt.slice(0, 700) })),
        addedKnowledge: value.addedKnowledge.map(k => ({ ...k, excerpt: k.excerpt.slice(0, 1200) })),
      }),
  });
}

function windowReturnPct(points: { at: number; close: number }[], currentPrice: number, daysBack: number, asOf: number): number | null {
  const target = asOf - daysBack * 86_400_000;
  const anchor = points.filter(p => p.close > 0 && p.at <= target).at(-1) ?? (daysBack >= 20 ? points[0] : undefined);
  if (!anchor || anchor.close <= 0) return null;
  const pct = (currentPrice / anchor.close - 1) * 100;
  return Number.isFinite(pct) ? Math.round(pct * 100) / 100 : null;
}

export function summarizeAddedQuote(quote: Quote): PursueResult['addedQuotes'][number] {
  return {
    symbol: quote.symbol,
    name: quote.name,
    price: quote.price,
    previousClose: quote.previousClose,
    changePct: quote.changePct !== null ? Math.round(quote.changePct * 100) / 100 : null,
    change7dPct: windowReturnPct(quote.series, quote.price, 7, quote.asOf),
    change30dPct: windowReturnPct(quote.series, quote.price, 30, quote.asOf),
    unit: quote.unit ?? quote.currency,
    asOf: quote.asOf,
    status: quote.status,
    observations: quote.series.length,
  };
}

export function existingSymbolMatches(snapshot: Snapshot, symbols: string[]): string[] {
  const known = new Set([
    ...snapshot.quotes.map(q => q.symbol),
    ...snapshot.indicators.map(i => i.id),
  ]);
  return symbols.filter(symbol => known.has(symbol));
}
