import type { Quote } from './types.js';
import { DAY } from './types.js';
import type { Fetch } from './sources.js';

type Instrument = readonly [string, string, 'fx' | 'equity' | 'commodity'];
type QuoteMeta = Quote & {
  sourceName?: string;
  unit?: string;
  marketType?: 'index' | 'fx' | 'futures' | 'cfd';
  timeZone?: string;
  timeNote?: string;
};
type PublicSymbolMeta = {
  provider: 'tencent' | 'sina' | 'tencent-us';
  code: string;
  unit: string;
  name: string;
  marketType?: 'index' | 'cfd';
};

const META: Record<string, PublicSymbolMeta> = {
  '000300.SS': { provider: 'tencent', code: 'sh000300', unit: 'index points', name: '沪深 300', marketType: 'index' },
  'CL=F': { provider: 'sina', code: 'CL', unit: 'USD/barrel', name: 'WTI 原油 CFD（连续参考）', marketType: 'cfd' },
  'HG=F': { provider: 'sina', code: 'HG', unit: 'USD/lb', name: 'COMEX 铜 CFD（连续参考）', marketType: 'cfd' },
  QQQ: { provider: 'tencent-us', code: 'usQQQ', unit: 'USD/share', name: '纳斯达克 100 ETF' },
  SOXX: { provider: 'tencent-us', code: 'usSOXX', unit: 'USD/share', name: '费城半导体 ETF' },
  TLT: { provider: 'tencent-us', code: 'usTLT', unit: 'USD/share', name: '20年期美债 ETF' },
  HYG: { provider: 'tencent-us', code: 'usHYG', unit: 'USD/share', name: '高收益企业债 ETF' },
};

export const KNOWN_EQUITY_NAMES: Readonly<Record<string, string>> = {
  QQQ: '纳斯达克 100 ETF',
  SOXX: '费城半导体 ETF',
  SMH: 'VanEck 半导体 ETF',
  TLT: '20年期美债 ETF',
  HYG: '高收益企业债 ETF',
  LQD: '投资级企业债 ETF',
  NVDA: 'NVIDIA（AI 算力芯片）',
  TSM: '台积电 ADR（晶圆代工/CoWoS）',
  ASML: 'ASML（极紫外光刻设备）',
  AVGO: '博通（定制 AI ASIC/网络）',
  AMD: 'AMD（数据中心 GPU/CPU）',
  ARM: 'Arm Holdings（芯片架构）',
  MU: '美光科技（HBM 存储芯片）',
  AMAT: '应用材料（半导体设备）',
  LRCX: '泛林集团（刻蚀与沉积设备）',
  MSFT: '微软（云与 AI 资本开支）',
  META: 'Meta（AI 基础设施与广告）',
  GOOGL: 'Alphabet（云与自研 TPU）',
  AMZN: '亚马逊（AWS 云资本开支）',
  AAPL: '苹果（终端生态）',
  ORCL: '甲骨文（AI 算力云租赁）',
  XLK: '标普科技板块 ETF',
  XLF: '标普金融板块 ETF',
  XLE: '标普能源板块 ETF',
  XLI: '标普工业板块 ETF',
  IWM: '罗素 2000 小盘股 ETF',
  EWJ: 'MSCI 日本 ETF',
  EEM: 'MSCI 新兴市场 ETF',
  KWEB: '中概互联网 ETF',
  FXI: '中国大盘股 ETF',
};

const finite = (value: unknown): number | null => {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value !== 'string' || value.trim() === '') return null;
  const result = Number(value);
  return Number.isFinite(result) ? result : null;
};

function validDateParts(year: number, month: number, day: number, hour = 0, minute = 0, second = 0) {
  const value = new Date(Date.UTC(year, month - 1, day, hour, minute, second));
  if (
    value.getUTCFullYear() !== year ||
    value.getUTCMonth() !== month - 1 ||
    value.getUTCDate() !== day ||
    value.getUTCHours() !== hour ||
    value.getUTCMinutes() !== minute ||
    value.getUTCSeconds() !== second
  ) {
    return null;
  }
  return value;
}

function zonedTimestamp(parts: [number, number, number, number, number, number], zone: string): number {
  const target = Date.UTC(parts[0], parts[1] - 1, parts[2], parts[3], parts[4], parts[5]);
  const formatter = new Intl.DateTimeFormat('en-GB', {
    timeZone: zone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  let result = target;
  for (let i = 0; i < 2; i++) {
    const values = Object.fromEntries(
      formatter.formatToParts(new Date(result)).map(part => [part.type, part.value]),
    );
    const represented = Date.UTC(
      Number(values.year),
      Number(values.month) - 1,
      Number(values.day),
      Number(values.hour),
      Number(values.minute),
      Number(values.second),
    );
    result += target - represented;
  }
  return result;
}

function parseZonedTime(value: string, zone: string): number | null {
  const match = /^(\d{4})[-/]?(\d{2})[-/]?(\d{2})[ T]?(\d{2}):?(\d{2}):?(\d{2})$/.exec(value.trim());
  if (!match) return null;
  const parts = match.slice(1).map(Number) as [number, number, number, number, number, number];
  return validDateParts(...parts) ? zonedTimestamp(parts, zone) : null;
}

function parseBjt(value: string): number | null {
  return parseZonedTime(value, 'Asia/Shanghai');
}

function parseDate(value: unknown): [number, number, number] | null {
  if (typeof value !== 'string') return null;
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (!match) return null;
  const parts = match.slice(1).map(Number) as [number, number, number];
  return validDateParts(...parts) ? parts : null;
}

function zonedClose(parts: [number, number, number], hour: number, minute: number, zone: string): number {
  return zonedTimestamp([parts[0], parts[1], parts[2], hour, minute, 0], zone);
}

async function boundedDecodedText(
  url: string,
  init: RequestInit,
  fetcher: Fetch,
  fallbackCharset: 'utf-8' | 'gbk' | 'gb18030' = 'gbk',
) {
  const response = await fetcher(url, {
    ...init,
    redirect: 'error',
    signal: AbortSignal.any([init.signal ?? new AbortController().signal, AbortSignal.timeout(15_000)]),
  });
  if (!response.ok) throw new Error(`upstream-http-${response.status}`);
  if (!response.body) throw new Error('empty-response');
  const contentType = response.headers.get('content-type') ?? '';
  const charset: 'utf-8' | 'gbk' | 'gb18030' = /charset\s*=\s*utf-?8/i.test(contentType)
    ? 'utf-8'
    : fallbackCharset;
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > 4_000_000) throw new Error('upstream-response-too-large');
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
  }
  return new TextDecoder(charset).decode(Buffer.concat(chunks));
}

function getVariable(text: string, name: string) {
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const match = new RegExp(`(?:^|\\n)\\s*(?:var\\s+)?${escaped}="([^"]*)";?`).exec(text);
  if (!match || !match[1]) throw new Error('invalid-market-response');
  return match[1];
}

function metadata(
  quote: Quote,
  values: Pick<QuoteMeta, 'sourceName' | 'unit' | 'marketType' | 'timeZone' | 'timeNote'>,
): Quote {
  return { ...quote, ...values } as Quote;
}

export function parseTencentIndexQuote(
  text: string,
  instrument: Instrument,
  now: number,
): { quote: Quote; asOf: number } {
  const item = META[instrument[0]];
  if (!item || item.provider !== 'tencent') throw new Error('unsupported-public-market-symbol');
  const fields = getVariable(text, `v_${item.code}`).split('~');
  if (fields[2] !== '000300') throw new Error('invalid-market-symbol');
  const price = finite(fields[3]);
  const previousClose = finite(fields[4]);
  const rawAsOf = parseBjt(fields[30] ?? '');
  if (price === null || price <= 0 || previousClose === null || previousClose <= 0 || rawAsOf === null) {
    throw new Error('invalid-market-quote');
  }
  if (rawAsOf > now + 60_000) throw new Error('invalid-market-quote-time');
  const asOf = Math.min(rawAsOf, now);
  const quote = metadata(
    {
      symbol: instrument[0],
      name: instrument[1],
      group: 'equity',
      currency: 'points',
      instrument: `Tencent:${item.code}`,
      price,
      previousClose,
      changePct: (price / previousClose - 1) * 100,
      asOf,
      status: now - asOf > 4 * DAY ? 'stale' : 'reference',
      sourceUrl: `https://qt.gtimg.cn/q=${item.code}`,
      series: [],
    },
    {
      sourceName: 'Tencent Finance',
      unit: item.unit,
      marketType: 'index',
      timeZone: 'Asia/Shanghai',
      timeNote: 'Quote timestamp is vendor time; daily bars use China market close.',
    },
  );
  return { quote, asOf };
}

function parseSinaQuote(text: string, instrument: Instrument, now: number): { quote: Quote; asOf: number } {
  const item = META[instrument[0]];
  if (!item || item.provider !== 'sina') throw new Error('unsupported-public-market-symbol');
  const fields = getVariable(text, `hq_str_hf_${item.code}`).split(',');
  const price = finite(fields[0]);
  const date = fields[12];
  const time = fields[6];
  const rawAsOf = typeof date === 'string' && typeof time === 'string' ? parseBjt(`${date} ${time}`) : null;
  if (price === null || price <= 0 || rawAsOf === null) throw new Error('invalid-market-quote');
  if (rawAsOf > now + 60_000) throw new Error('invalid-market-quote-time');
  const asOf = Math.min(rawAsOf, now);
  const quote = metadata(
    {
      symbol: instrument[0],
      name: item.name,
      group: 'commodity',
      currency: 'USD',
      instrument: `SINA:CFD:${item.code}:continuous-reference`,
      price: item.code === 'HG' ? price / 100 : price,
      previousClose: null,
      changePct: null,
      asOf,
      status: now - asOf > 4 * DAY ? 'stale' : 'reference',
      sourceUrl: `https://hq.sinajs.cn/list=hf_${item.code}`,
      series: [],
    },
    {
      sourceName: 'Sina Finance',
      unit: item.unit,
      marketType: 'cfd',
      timeZone: 'Asia/Shanghai',
      timeNote: 'Sina date/time; daily CFD bars are timestamped at the Chicago session close.',
    },
  );
  return { quote, asOf };
}

function parseTencentUsQuote(
  text: string,
  symbol: string,
  code: string,
  displayName: string | undefined,
  now: number,
): { quote: Quote; asOf: number; klineCode: string } {
  const fields = getVariable(text, `v_${code}`).split('~');
  const rawCode = (fields[2] ?? '').trim();
  if (!rawCode || rawCode.split('.')[0]?.toUpperCase() !== symbol.toUpperCase()) {
    throw new Error('invalid-market-symbol');
  }
  const price = finite(fields[3]);
  const previousClose = finite(fields[4]);
  const rawAsOf = parseZonedTime(fields[30] ?? '', 'America/New_York');
  if (price === null || price <= 0 || rawAsOf === null) throw new Error('invalid-market-quote');
  if (rawAsOf > now + 60_000) throw new Error('invalid-market-quote-time');
  const asOf = Math.min(rawAsOf, now);
  const validPrev = previousClose !== null && previousClose > 0 ? previousClose : null;
  const vendorName = (fields[1] ?? '').trim();
  const resolvedName = displayName || KNOWN_EQUITY_NAMES[symbol] || vendorName || symbol;
  const quote = metadata(
    {
      symbol,
      name: resolvedName,
      group: 'equity',
      currency: 'USD',
      instrument: `Tencent:us${rawCode}`,
      price,
      previousClose: validPrev,
      changePct: validPrev === null ? null : (price / validPrev - 1) * 100,
      asOf,
      status: now - asOf > 4 * DAY ? 'stale' : 'reference',
      sourceUrl: `https://qt.gtimg.cn/q=${code}`,
      series: [],
    },
    {
      sourceName: 'Tencent Finance',
      unit: 'USD/share',
      timeZone: 'America/New_York',
      timeNote: 'Quote timestamp is US Eastern time; daily bars use US market close.',
    },
  );
  return { quote, asOf, klineCode: `us${rawCode}` };
}

function closeSeries(
  rows: unknown,
  kind: 'tencent' | 'sina' | 'tencent-us',
  asOf: number,
  now: number,
  symbol: string,
): Quote['series'] {
  if (!Array.isArray(rows)) return [];
  const points = rows.flatMap((row: unknown) => {
    let date: unknown;
    let close: unknown;
    if ((kind === 'tencent' || kind === 'tencent-us') && Array.isArray(row)) {
      [date, , close] = row;
    } else if (kind === 'sina' && row && typeof row === 'object') {
      date = (row as Record<string, unknown>).date;
      close = (row as Record<string, unknown>).close;
    }
    const parts = parseDate(date);
    const price = finite(close);
    if (!parts || price === null || price <= 0) return [];
    const at =
      kind === 'tencent'
        ? zonedClose(parts, 15, 0, 'Asia/Shanghai')
        : kind === 'tencent-us'
          ? zonedClose(parts, 16, 0, 'America/New_York')
          : zonedClose(parts, 16, 0, 'America/Chicago');
    return at <= asOf && at <= now ? [{ at, close: symbol === 'HG=F' ? price / 100 : price }] : [];
  });
  const deduped = new Map(points.map(point => [point.at, point.close]));
  return [...deduped]
    .sort(([a], [b]) => a - b)
    .slice(-30)
    .map(([at, close]) => ({ at, close }));
}

function parseSinaDaily(text: string): unknown[] {
  const match = /^\s*(?:\/\*.*?\*\/\s*)?(?:[\w$]+\s*=)?\s*\((\[.*\]|null)\)\s*;?\s*$/.exec(text);
  if (!match || match[1] === 'null') throw new Error('invalid-market-history');
  const rows = JSON.parse(match[1]);
  if (!Array.isArray(rows)) throw new Error('invalid-market-history');
  return rows;
}

async function attachTencentHistory(
  quote: Quote,
  asOf: number,
  klineCode: string,
  kind: 'tencent' | 'tencent-us',
  now: number,
  signal: AbortSignal,
  fetcher: Fetch,
): Promise<{ quote: Quote; historyError?: string }> {
  const historyUrl = `https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=${encodeURIComponent(klineCode)},day,,,45,qfq`;
  try {
    const response = await boundedDecodedText(
      historyUrl,
      { signal, headers: { 'user-agent': 'Solaris-Macro/0.1' } },
      fetcher,
      'utf-8',
    );
    const data = JSON.parse(response);
    const bucket = data?.data?.[klineCode];
    const history = bucket?.day ?? bucket?.qfqday;
    if (data?.code !== 0 || !Array.isArray(history)) throw new Error('invalid-market-history');
    quote.series = closeSeries(history, kind, asOf, now, quote.symbol);
    return { quote };
  } catch (error) {
    signal.throwIfAborted();
    return { quote, historyError: error instanceof Error ? error.message : 'history-unavailable' };
  }
}

export async function probeUsEquityQuote(
  rawSymbol: string,
  now: number,
  signal: AbortSignal,
  fetcher: Fetch = fetch,
  displayName?: string,
): Promise<{ quote: Quote; historyError?: string }> {
  const symbol = rawSymbol.trim().toUpperCase();
  if (!/^[A-Z][A-Z0-9.-]{0,9}$/.test(symbol)) throw new Error('unsupported-public-market-symbol');
  const code = `us${symbol}`;
  const decoded = await boundedDecodedText(
    `https://qt.gtimg.cn/q=${encodeURIComponent(code)}`,
    { signal, headers: { 'user-agent': 'Solaris-Macro/0.1' } },
    fetcher,
    'gbk',
  );
  const parsed = parseTencentUsQuote(decoded, symbol, code, displayName, now);
  return attachTencentHistory(parsed.quote, parsed.asOf, parsed.klineCode, 'tencent-us', now, signal, fetcher);
}

export async function fetchPublicMarketQuote(
  instrument: Instrument,
  now: number,
  signal: AbortSignal,
  fetcher: Fetch = fetch,
): Promise<{ quote: Quote; historyError?: string }> {
  const item = META[instrument[0]];
  if (!item) throw new Error('unsupported-public-market-symbol');
  if (item.provider === 'tencent-us') {
    return probeUsEquityQuote(instrument[0], now, signal, fetcher, item.name);
  }
  const quoteUrl =
    item.provider === 'tencent'
      ? `https://qt.gtimg.cn/q=${item.code}`
      : `https://hq.sinajs.cn/list=hf_${item.code}`;
  const decoded = await boundedDecodedText(
    quoteUrl,
    {
      signal,
      headers: {
        'user-agent': 'Solaris-Macro/0.1',
        ...(item.provider === 'sina' ? { referer: 'https://finance.sina.com.cn/' } : {}),
      },
    },
    fetcher,
    item.provider === 'sina' ? 'gb18030' : 'gbk',
  );
  const parsed =
    item.provider === 'tencent'
      ? parseTencentIndexQuote(decoded, instrument, now)
      : parseSinaQuote(decoded, instrument, now);
  if (item.provider === 'tencent') {
    return attachTencentHistory(parsed.quote, parsed.asOf, item.code, 'tencent', now, signal, fetcher);
  }
  const historyUrl = `https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=${item.code}`;
  try {
    const response = await boundedDecodedText(
      historyUrl,
      { signal, headers: { 'user-agent': 'Solaris-Macro/0.1', referer: 'https://finance.sina.com.cn/' } },
      fetcher,
      'gbk',
    );
    const rows = parseSinaDaily(response);
    parsed.quote.series = closeSeries(rows, 'sina', parsed.asOf, now, item.code === 'HG' ? 'HG=F' : instrument[0]);
    return { quote: parsed.quote };
  } catch (error) {
    signal.throwIfAborted();
    return { quote: parsed.quote, historyError: error instanceof Error ? error.message : 'history-unavailable' };
  }
}
