import { createHash } from 'node:crypto';
import type { Quote, Region, Source } from './types.js';
import { DAY } from './types.js';
import { fetchPublicMarketQuote, KNOWN_EQUITY_NAMES, probeUsEquityQuote } from './market-data.js';

export const instruments = [
  ['EURUSD=X', '欧元 / 美元', 'fx'],
  ['CNY=X', '美元 / 人民币', 'fx'],
  ['JPY=X', '美元 / 日元', 'fx'],
  ['GBPUSD=X', '英镑 / 美元', 'fx'],
  ['^GSPC', '标普 500', 'equity'],
  ['^IXIC', '纳斯达克综合', 'equity'],
  ['000300.SS', '沪深 300', 'equity'],
  ['^HSI', '恒生指数', 'equity'],
  ['^STOXX50E', '欧元区 STOXX 50', 'equity'],
  ['^N225', '日经 225', 'equity'],
  ['QQQ', '纳斯达克 100 ETF', 'equity'],
  ['SOXX', '费城半导体 ETF', 'equity'],
  ['TLT', '20年期美债 ETF', 'equity'],
  ['HYG', '高收益企业债 ETF', 'equity'],
  ['GC=F', 'COMEX 黄金期货', 'commodity'],
  ['CL=F', 'WTI 原油期货', 'commodity'],
  ['BZ=F', '布伦特原油期货', 'commodity'],
  ['HG=F', 'COMEX 铜期货', 'commodity'],
] as const;

const PUBLIC_FIRST_SYMBOLS = new Set(['000300.SS', 'CL=F', 'HG=F', 'QQQ', 'SOXX', 'TLT', 'HYG']);
const isEquityIndexSymbol = (symbol: string) => symbol.startsWith('^') || symbol === '000300.SS';
export type Fetch = typeof fetch;

const fmpSymbols: Record<string, string> = {
  'EURUSD=X': 'EURUSD',
  'CNY=X': 'USDCNY',
  'JPY=X': 'USDJPY',
  'GBPUSD=X': 'GBPUSD',
  'GC=F': 'GCUSD',
  'CL=F': 'CLUSD',
  'BZ=F': 'BZUSD',
  'HG=F': 'HGUSD',
};

const number = (n: unknown): n is number => typeof n === 'number' && Number.isFinite(n);

export function parseFmpQuote(
  data: any,
  instrument: readonly [string, string, 'fx' | 'equity' | 'commodity'],
  now: number,
): Quote {
  const symbol = fmpSymbols[instrument[0]] ?? instrument[0];
  const value = Array.isArray(data) ? data.find(q => q?.symbol === symbol) : undefined;
  if (!value || !number(value.price) || value.price <= 0 || !number(value.timestamp) || typeof value.name !== 'string') {
    throw new Error('invalid-quote');
  }
  const asOf = value.timestamp * 1000;
  if (asOf > now + 60_000 || asOf < 0) throw new Error('invalid-quote-time');
  const previousClose = number(value.previousClose) && value.previousClose > 0 ? value.previousClose : null;
  const indexLike = instrument[2] === 'equity' && isEquityIndexSymbol(instrument[0]);
  const currency = indexLike
    ? 'points'
    : instrument[0] === 'CNY=X'
      ? 'CNY'
      : instrument[0] === 'JPY=X'
        ? 'JPY'
        : 'USD';
  return {
    symbol: instrument[0],
    name: instrument[1] || KNOWN_EQUITY_NAMES[instrument[0]] || value.name,
    group: instrument[2],
    currency,
    instrument: `FMP:${symbol}:${value.name}`,
    price: value.price,
    previousClose,
    changePct: previousClose ? (value.price / previousClose - 1) * 100 : null,
    asOf: Math.min(asOf, now),
    status: now - asOf > 4 * DAY ? 'stale' : 'reference',
    sourceUrl: `https://financialmodelingprep.com/stable/quote?symbol=${encodeURIComponent(symbol)}`,
    series: [],
    sourceName: 'Financial Modeling Prep',
    unit: indexLike
      ? 'index points'
      : instrument[2] === 'equity'
        ? 'USD/share'
        : instrument[2] === 'fx'
          ? `${currency} per ${symbol.slice(0, 3)}`
          : instrument[0] === 'CL=F' || instrument[0] === 'BZ=F'
            ? 'USD/barrel'
            : instrument[0] === 'HG=F'
              ? 'USD/lb'
              : 'USD/oz',
    ...(indexLike
      ? { marketType: 'index' as const }
      : instrument[2] === 'fx'
        ? { marketType: 'fx' as const }
        : instrument[2] === 'commodity'
          ? { marketType: 'futures' as const }
          : {}),
  };
}

export async function fetchJson(url: string, init: RequestInit, fetcher: Fetch = fetch): Promise<any> {
  const response = await fetcher(url, {
    ...init,
    redirect: 'error',
    signal: AbortSignal.any([init.signal ?? new AbortController().signal, AbortSignal.timeout(15_000)]),
  });
  if (!response.ok) throw new Error(`upstream-http-${response.status}`);
  if (!response.body) throw new Error('empty-response');
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > 2_000_000) throw new Error('upstream-response-too-large');
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

export function parseQuote(
  data: any,
  instrument: readonly [string, string, 'fx' | 'equity' | 'commodity'],
  now: number,
): Quote {
  const value = data?.chart?.result?.[0];
  const meta = value?.meta;
  if (
    data?.chart?.error ||
    !meta ||
    meta.symbol !== instrument[0] ||
    !number(meta.regularMarketPrice) ||
    meta.regularMarketPrice <= 0 ||
    !number(meta.regularMarketTime) ||
    !meta.currency
  ) {
    throw new Error('invalid-quote');
  }
  const asOf = meta.regularMarketTime * 1000;
  if (asOf > now + 60_000 || asOf < 0) throw new Error('invalid-quote-time');
  const closes = value.indicators?.quote?.[0]?.close ?? [];
  const series = (value.timestamp ?? []).flatMap((t: unknown, index: number) =>
    number(t) && t * 1000 <= now && number(closes[index]) ? [{ at: t * 1000, close: closes[index] }] : [],
  );
  // chartPreviousClose is the start of a requested range, not necessarily yesterday.
  const previous = series
    .filter((p: { at: number }) => new Date(p.at).toISOString().slice(0, 10) < new Date(asOf).toISOString().slice(0, 10))
    .at(-1)?.close;
  const previousClose =
    number(meta.previousClose) && meta.previousClose > 0
      ? meta.previousClose
      : number(previous) && previous > 0
        ? previous
        : null;
  const indexLike = instrument[2] === 'equity' && isEquityIndexSymbol(instrument[0]);
  return {
    symbol: instrument[0],
    name:
      instrument[1] ||
      KNOWN_EQUITY_NAMES[instrument[0]] ||
      (typeof meta.shortName === 'string' ? meta.shortName : instrument[0]),
    group: instrument[2],
    currency: indexLike ? 'points' : meta.currency,
    instrument: typeof meta.shortName === 'string' ? meta.shortName : instrument[0],
    price: meta.regularMarketPrice,
    previousClose,
    changePct: previousClose === null ? null : (meta.regularMarketPrice / previousClose - 1) * 100,
    asOf: Math.min(asOf, now),
    sourceUrl: `https://finance.yahoo.com/quote/${encodeURIComponent(instrument[0])}/`,
    status: now - asOf > 4 * DAY ? 'stale' : 'reference',
    series: series.slice(-30),
    sourceName: 'Yahoo Finance',
    unit: indexLike
      ? 'index points'
      : instrument[2] === 'equity'
        ? 'USD/share'
        : instrument[2] === 'fx'
          ? 'currency pair'
          : instrument[0] === 'CL=F' || instrument[0] === 'BZ=F'
            ? 'USD/barrel'
            : instrument[0] === 'HG=F'
              ? 'USD/lb'
              : instrument[2] === 'commodity'
                ? 'USD/oz'
                : '',
    ...(indexLike
      ? { marketType: 'index' as const }
      : instrument[2] === 'fx'
        ? { marketType: 'fx' as const }
        : instrument[2] === 'commodity'
          ? { marketType: 'futures' as const }
          : {}),
  };
}

const safeUrl = (url: unknown): url is string => {
  try {
    return typeof url === 'string' && ['https:', 'http:'].includes(new URL(url).protocol);
  } catch {
    return false;
  }
};

const CENTRAL_CN_GOV_HOST = /^(?:www\.)?(?:gov|pbc|mof|stats|ndrc|mofcom|csrc|safe|customs|miit|mohrss|nfra)\.gov\.cn$/i;
const allowedSourceUrl = (url: string) => {
  try {
    const host = new URL(url).hostname.toLowerCase();
    if (host === 'gov.cn' || host.endsWith('.gov.cn')) {
      return host === 'gov.cn' || CENTRAL_CN_GOV_HOST.test(host);
    }
    return true;
  } catch {
    return false;
  }
};

export const queries: readonly {
  region: Region;
  label: string;
  query: string;
  domains: readonly string[];
}[] = [
  {
    region: 'US',
    label: 'US 政策',
    query: 'Fed Treasury fiscal monetary tariffs sanctions inflation',
    domains: ['federalreserve.gov', 'treasury.gov', 'whitehouse.gov', 'bls.gov', 'bea.gov'],
  },
  {
    region: 'US',
    label: 'US 财政信用与科技资本市场',
    query: 'US Treasury deficit credit Nasdaq IPO insider selling AI capex',
    domains: [],
  },
  {
    region: 'CN',
    label: 'CN 政策',
    query: '国务院 人民银行 财政部 货币 财政 消费 房地产 外贸 经济数据',
    domains: ['gov.cn', 'pbc.gov.cn', 'mof.gov.cn', 'stats.gov.cn', 'ndrc.gov.cn'],
  },
  {
    region: 'CN',
    label: 'CN 结构内需与外贸产业',
    query: '中国 宏观 内需 房地产 地方债 制造业 半导体 外贸 关税',
    domains: [],
  },
  {
    region: 'EU',
    label: 'EU 政策',
    query: 'ECB economy inflation interest rates fiscal trade sanctions',
    domains: ['ecb.europa.eu', 'ec.europa.eu', 'consilium.europa.eu', 'eurostat.ec.europa.eu'],
  },
  {
    region: 'EU',
    label: 'EU 欧洲工业能源与主权财政',
    query: 'Eurozone UK BOE manufacturing energy fiscal debt stagflation',
    domains: [],
  },
  {
    region: 'JP',
    label: 'JP 日银政策与套息交易传导',
    query: 'BOJ Japan bond yield inflation yen carry trade Nikkei fiscal',
    domains: [],
  },
  {
    region: 'Global',
    label: 'Global 政策',
    query: 'global economy geopolitics oil supply rates debt',
    domains: ['imf.org', 'worldbank.org', 'boj.or.jp', 'bankofengland.co.uk', 'opec.org', 'un.org', 'bis.org'],
  },
  {
    region: 'Global',
    label: 'Global AI半导体与全球产业周期',
    query: 'AI semiconductor NVIDIA TSMC ASML HBM hyperscaler capex IPO valuation',
    domains: [],
  },
  {
    region: 'Global',
    label: 'Global 地缘航道与新兴市场债务',
    query: 'geopolitics shipping oil copper emerging markets sovereign debt dollar',
    domains: [],
  },
];

const dateOffset = (day: string, offset: number) => {
  const date = new Date(`${day}T00:00:00Z`);
  date.setUTCDate(date.getUTCDate() + offset);
  return date.toISOString().slice(0, 10);
};
const searchQuery = (query: string, after: string, before: string, domains: readonly string[]) =>
  `${query} after:${after} before:${before}${domains.length ? ` ${domains.map(domain => `site:${domain}`).join(' OR ')}` : ''}`;
const boundedTargetedQuery = (query: string, after: string, before: string) => {
  const suffix = ` after:${after} before:${before}`;
  return `${[...query.trim()].slice(0, Math.max(12, 128 - [...suffix].length)).join('').trim()}${suffix}`;
};
const domainBatches = (query: string, after: string, before: string, domains: readonly string[]) => {
  const batches: string[][] = [];
  for (const domain of domains) {
    const current = batches.at(-1);
    if (current && current.length < 2 && [...searchQuery(query, after, before, [...current, domain])].length <= 128) {
      current.push(domain);
    } else {
      batches.push([domain]);
    }
  }
  return batches.length ? batches : [[]];
};

const normalizeTitle = (title: string) => title.trim().replace(/\s+/g, ' ').toLowerCase();

function parseSearchResults(
  groups: unknown[][],
  region: Region,
  after: string,
  recent: boolean,
  now: number,
  sources: Source[],
): number {
  let count = 0;
  for (const group of groups) {
    for (const raw of group) {
      const result = raw as Record<string, unknown>;
      if (!safeUrl(result?.url) || !allowedSourceUrl(result.url) || typeof result.title !== 'string') continue;
      const rawDate = typeof result.date === 'string' ? result.date.trim() : '';
      const dateOnly = /^\d{4}-\d{2}-\d{2}$/.test(rawDate);
      const publishedAt = rawDate && Number.isFinite(Date.parse(rawDate)) ? new Date(rawDate).toISOString() : null;
      if (
        publishedAt &&
        (Date.parse(publishedAt) > now || (recent && (dateOnly ? rawDate < after : Date.parse(publishedAt) <= now - DAY)))
      ) {
        continue;
      }
      const excerpt =
        typeof result.summary === 'string' && result.summary
          ? result.summary
          : typeof result.snippet === 'string' && result.snippet
            ? result.snippet
            : typeof result.content === 'string'
              ? result.content
              : '';
      const id = createHash('sha256').update(result.url).digest('hex').slice(0, 16);
      const title = result.title.slice(0, 250);
      const norm = normalizeTitle(title);
      if (!sources.some(s => s.id === id || (norm.length >= 20 && normalizeTitle(s.title) === norm))) {
        sources.push({
          id,
          region,
          title,
          url: result.url,
          excerpt: excerpt.slice(0, 1400),
          publishedAt,
          retrievedAt: now,
        });
      }
      count++;
    }
  }
  return count;
}

export async function searchTargetedSources(options: {
  deepseekKey: string;
  queries: { region: Region; query: string }[];
  day: string;
  signal: AbortSignal;
  fetcher?: Fetch;
  now?: number;
}): Promise<{ sources: Source[]; errors: string[] }> {
  const { deepseekKey, day, signal, fetcher = fetch } = options;
  const now = options.now ?? Date.now();
  const sources: Source[] = [];
  const errors: string[] = [];
  const after = dateOffset(day, -6);
  const before = dateOffset(day, 1);
  for (const item of options.queries.slice(0, 4)) {
    const clean = item.query.replace(/\s+/g, ' ').trim();
    if (!clean) continue;
    try {
      const data = await fetchJson(
        'https://api.deepseek.com/v1/tools/search',
        {
          method: 'POST',
          headers: { authorization: `Bearer ${deepseekKey}`, 'content-type': 'application/json' },
          signal,
          body: JSON.stringify({ query: boundedTargetedQuery(clean, after, before), count: 6, need_content: false }),
        },
        fetcher,
      );
      if (!Array.isArray(data.results)) throw new Error('invalid-search-response');
      parseSearchResults([data.results], item.region, after, false, now, sources);
    } catch {
      signal.throwIfAborted();
      errors.push(`${item.region} 专题追索检索失败：${clean.slice(0, 40)}`);
    }
  }
  return { sources: sources.sort((a, b) => a.id.localeCompare(b.id)), errors };
}

export async function probeSymbolQuote(options: {
  symbol: string;
  fmpKey?: string;
  now?: number;
  signal: AbortSignal;
  fetcher?: Fetch;
}): Promise<{ quote?: Quote; error?: string }> {
  const { fmpKey, signal, fetcher = fetch } = options;
  const now = options.now ?? Date.now();
  const symbol = options.symbol.trim().toUpperCase();
  if (!/^[A-Z^][A-Z0-9.^=-]{0,11}$/.test(symbol)) return { error: `不支持的代码格式：${options.symbol}` };
  const known = instruments.find(item => item[0] === symbol);
  const displayName = known?.[1] ?? KNOWN_EQUITY_NAMES[symbol];
  const descriptor: readonly [string, string, 'fx' | 'equity' | 'commodity'] = known ?? [
    symbol,
    displayName ?? symbol,
    'equity',
  ];
  if (/^[A-Z][A-Z0-9.-]{0,9}$/.test(symbol)) {
    try {
      const res = await probeUsEquityQuote(symbol, now, signal, fetcher, displayName);
      return { quote: res.quote };
    } catch {
      signal.throwIfAborted();
    }
  }
  try {
    if (fmpKey) {
      const fmpSym = fmpSymbols[symbol] ?? symbol;
      const data = await fetchJson(
        `https://financialmodelingprep.com/stable/quote?symbol=${encodeURIComponent(fmpSym)}`,
        { signal, headers: { apikey: fmpKey } },
        fetcher,
      );
      return { quote: parseFmpQuote(data, descriptor, now) };
    }
    const data = await fetchJson(
      `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=1d&range=1mo`,
      { signal, headers: { 'user-agent': 'Solaris-Macro/0.1' } },
      fetcher,
    );
    return { quote: parseQuote(data, descriptor, now) };
  } catch {
    signal.throwIfAborted();
    return { error: `${symbol} 追索行情不可用` };
  }
}

export type Evidence = { sources: Source[]; quotes: Quote[]; gaps: string[] };

export async function collectEvidence(options: {
  deepseekKey: string;
  fmpKey?: string;
  day: string;
  signal: AbortSignal;
  fetcher?: Fetch;
  now?: number;
  monitorOnly?: boolean;
}): Promise<Evidence> {
  const { signal, deepseekKey, day, fetcher = fetch } = options;
  const now = options.now ?? Date.now();
  const sources: Source[] = [];
  const quotes: Quote[] = [];
  const gaps: string[] = [];
  let searches = 0;

  for (let qIndex = 0; qIndex < queries.length; qIndex += 4) {
    await Promise.all(
      queries.slice(qIndex, qIndex + 4).map(async ({ region, label, query, domains }) => {
        try {
          const search = async (after: string, recent = false) => {
            const before = dateOffset(day, 1);
            const batches = domainBatches(query, after, before, domains);
            const results = await Promise.all(
              batches.map(async batch => {
                try {
                  const data = await fetchJson(
                    'https://api.deepseek.com/v1/tools/search',
                    {
                      method: 'POST',
                      headers: { authorization: `Bearer ${deepseekKey}`, 'content-type': 'application/json' },
                      signal,
                      body: JSON.stringify({ query: searchQuery(query, after, before, batch), count: 5, need_content: false }),
                    },
                    fetcher,
                  );
                  if (!Array.isArray(data.results)) throw new Error('invalid-search-response');
                  searches++;
                  return data.results as unknown[];
                } catch {
                  signal.throwIfAborted();
                  gaps.push(`${label}检索不可用`);
                  return [];
                }
              }),
            );
            return parseSearchResults(results, region, after, recent, now, sources);
          };
          if (!(await search(dateOffset(day, -1), true))) {
            gaps.push(`${label} 最近 24 小时未检索到可用证据`);
            if (!options.monitorOnly && !(await search(dateOffset(day, -6), false))) {
              gaps.push(`${label} 最近一周也未检索到可用背景`);
            }
          }
        } catch {
          signal.throwIfAborted();
          gaps.push(`${label}检索不可用`);
        }
      }),
    );
  }

  if (options.monitorOnly) {
    if (!searches) throw new Error('all-sources-unavailable');
    return { sources: sources.sort((a, b) => a.id.localeCompare(b.id)), quotes, gaps };
  }

  for (let index = 0; index < instruments.length; index += 5) {
    await Promise.all(
      instruments.slice(index, index + 5).map(async instrument => {
        const quoteNow = options.now ?? Date.now();
        try {
          if (PUBLIC_FIRST_SYMBOLS.has(instrument[0])) {
            try {
              const result = await fetchPublicMarketQuote(instrument, quoteNow, signal, fetcher);
              quotes.push(result.quote);
              if (result.historyError) gaps.push(`${instrument[1]} 日K历史行情不可用`);
              return;
            } catch {
              signal.throwIfAborted();
            }
          }
          if (options.fmpKey) {
            const symbol = fmpSymbols[instrument[0]] ?? instrument[0];
            const data = await fetchJson(
              `https://financialmodelingprep.com/stable/quote?symbol=${encodeURIComponent(symbol)}`,
              { signal, headers: { apikey: options.fmpKey } },
              fetcher,
            );
            quotes.push(parseFmpQuote(data, instrument, quoteNow));
          } else {
            const data = await fetchJson(
              `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(instrument[0])}?interval=1d&range=1mo`,
              { signal, headers: { 'user-agent': 'Solaris-Macro/0.1' } },
              fetcher,
            );
            quotes.push(parseQuote(data, instrument, quoteNow));
          }
        } catch (error) {
          signal.throwIfAborted();
          const reason =
            error instanceof Error && ['upstream-http-402', 'upstream-http-403'].includes(error.message)
              ? '（数据商拒绝访问，请核对订阅权限）'
              : error instanceof Error && error.message === 'upstream-http-429'
                ? '（数据商限流或额度不足）'
                : '';
          gaps.push(`${instrument[1]} 行情不可用${reason}`);
        }
      }),
    );
  }

  if (!sources.length && !quotes.length) throw new Error('all-sources-unavailable');
  return {
    sources: sources.sort((a, b) => a.id.localeCompare(b.id)),
    quotes: quotes.sort((a, b) => {
      const ia = instruments.findIndex(i => i[0] === a.symbol);
      const ib = instruments.findIndex(i => i[0] === b.symbol);
      return (ia < 0 ? 999 : ia) - (ib < 0 ? 999 : ib) || a.symbol.localeCompare(b.symbol);
    }),
    gaps,
  };
}
