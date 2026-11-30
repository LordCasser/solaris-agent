import { createHash } from 'node:crypto';
import { mkdir, readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  ServiceError,
  createAgentServer,
  defineTool,
  type Provider,
  type Session,
  type StorageOptions,
  type ToolContext,
  type TurnListEntry,
} from 'solaris-agent';
import type { ProviderProtocol } from './protocol.js';
import { buildRoundPrompt, macroProfiles } from './channels.js';
import { MacroStore } from './store.js';
import { parseRoundOutput, validateRoundEvidence, validateInformation } from './report.js';
import { collectFinanceKnowledge } from './knowledge.js';
import { collectIndicators } from './indicators.js';
import { assessChanges, canonicalSourceUrl } from './changes.js';
import { crossedMarketClosure, marketSession, type MarketClosure } from './market-session.js';
import { reopeningObservations } from './held-review.js';
import { collectEvidence, probeSymbolQuote, searchTargetedSources, type Evidence } from './sources.js';
import { existingSymbolMatches, macroPursueTool, summarizeAddedQuote, type PursueArgs } from './pursue.js';
import {
  DAY,
  HOUR,
  type Draft,
  type Information,
  type Kind,
  type KnowledgeDocument,
  type MacroIndicator,
  type Quote,
  type RoundOutput,
  type Snapshot,
  type Source,
  type TrackingThread,
  type WatchQuery,
} from './types.js';

type MacroProvider = Provider;
type JobSchedule = {
  status: 'running' | 'waiting' | 'stopped';
  nextAt?: string;
  timer?: ReturnType<typeof setTimeout>;
  activeRun?: Promise<void>;
};

export type MacroOptions = {
  dataDir: string;
  storage?: StorageOptions;
  implementationHash: string;
  provider: MacroProvider;
  modelId: string;
  maxOutputTokens: number;
  resolveKey: () => string;
  deepseekKey: string;
  fmpKey?: string;
  timezone: string;
  protocol?: ProviderProtocol;
  intervals?: { hourly: number; daily: number };
  collect?: (args: { day: string; signal: AbortSignal }) => Promise<Evidence & Partial<Pick<Snapshot, 'indicators'>>>;
  pursue?: (
    args: PursueArgs & { day: string; signal: AbortSignal },
  ) => Promise<{ sources?: Source[]; quotes?: Quote[]; errors?: string[] }>;
  now?: () => number;
  marketClosures?: MarketClosure[];
  knowledge?: { url: string; token: string; documentCount: number };
};

const kinds: Kind[] = ['hourly', 'daily'];

function rootProfileKind(session: Session): Kind | undefined {
  const root = session.conversations.list().find(conv => conv.parentId === null);
  if (root?.profileKey === 'macro-hourly') return 'hourly';
  if (root?.profileKey === 'macro-daily') return 'daily';
  return undefined;
}

function parseRoundMessage(content: string): { task?: Kind; scheduledAt?: number } | undefined {
  try {
    const parsed = JSON.parse(content) as { task?: unknown; scheduledAt?: unknown };
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const task = parsed.task === 'hourly' || parsed.task === 'daily' ? parsed.task : undefined;
      const scheduledAt =
        typeof parsed.scheduledAt === 'number' && Number.isFinite(parsed.scheduledAt) ? parsed.scheduledAt : undefined;
      if (task !== undefined || scheduledAt !== undefined) return { task, scheduledAt };
    }
  } catch {
    /* non-JSON user input */
  }
  return undefined;
}

export function roundMetaForTurn(session: Session, turnId: string): { kind: Kind; scheduledAt: number } | undefined {
  const messages = session.conversations.foreground().rawMessages();
  const userMessage = messages.find(message => message.role === 'user' && message.turnId === turnId);
  const parsed = userMessage ? parseRoundMessage(userMessage.content) : undefined;
  const kind = parsed?.task ?? rootProfileKind(session);
  if (!kind || parsed?.scheduledAt === undefined) return undefined;
  return { kind, scheduledAt: parsed.scheduledAt };
}

function failedSubmissionCount(session: Session, scheduledAt: number, excludeCallRef?: string): number {
  const messages = session.conversations.foreground().rawMessages();
  const roundTurnIds = new Set<string>();
  for (const message of messages) {
    if (message.role === 'user' && message.turnId) {
      const parsed = parseRoundMessage(message.content);
      if (parsed?.scheduledAt === scheduledAt) roundTurnIds.add(message.turnId);
    }
  }
  let count = 0;
  for (const message of messages) {
    if (
      message.role === 'tool' &&
      message.name === 'submit_turn_output' &&
      message.isError === true &&
      message.turnId !== undefined &&
      roundTurnIds.has(message.turnId) &&
      message.callRef !== excludeCallRef
    ) {
      count += 1;
    }
  }
  return count;
}

export const snapshotId = (sessionId: string, at: number) => `${sessionId}:${at}`;

function sessionId(seed: string) {
  const h = createHash('sha256').update(seed).digest('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(12, 15)}-a${h.slice(15, 18)}-${h.slice(18, 30)}`;
}

const round2 = (n: number) => Math.round(n * 100) / 100;

type SeriesStats = {
  observations: number;
  windowStart: string | null;
  windowEnd: string | null;
  change7d: number | null;
  change30d: number | null;
  changeMode: 'pct' | 'pp';
  low30d: number | null;
  high30d: number | null;
  rangePercentile: number | null;
};

function computeSeriesStats(
  points: { at: number; close: number }[],
  currentValue: number,
  currentAt: number,
  collectedAt: number,
  isPercentUnit: boolean,
): SeriesStats {
  const cutoff = collectedAt - 30 * DAY;
  const byDay = new Map<string, { at: number; close: number }>();
  for (const p of [...points, { at: currentAt, close: currentValue }]) {
    if (!Number.isFinite(p.at) || !Number.isFinite(p.close) || p.at > collectedAt || p.at < cutoff) continue;
    if (!isPercentUnit && p.close <= 0) continue;
    const d = new Date(p.at).toISOString().slice(0, 10);
    const prev = byDay.get(d);
    if (!prev || p.at >= prev.at) byDay.set(d, p);
  }
  const ordered = [...byDay.entries()].sort(([a], [b]) => a.localeCompare(b));
  if (!ordered.length) {
    return {
      observations: 0,
      windowStart: null,
      windowEnd: null,
      change7d: null,
      change30d: null,
      changeMode: isPercentUnit ? 'pp' : 'pct',
      low30d: null,
      high30d: null,
      rangePercentile: null,
    };
  }
  const values = ordered.map(([, p]) => p.close);
  const low = Math.min(...values);
  const high = Math.max(...values);
  const anchor7 = ordered.filter(([, p]) => p.at <= currentAt - 7 * DAY).at(-1)?.[1];
  const anchor30 = ordered[0]?.[1];
  const delta = (anchor: { close: number } | undefined) => {
    if (!anchor) return null;
    if (isPercentUnit) return round2(currentValue - anchor.close);
    return anchor.close > 0 ? round2((currentValue / anchor.close - 1) * 100) : null;
  };
  return {
    observations: ordered.length,
    windowStart: ordered[0]![0],
    windowEnd: ordered.at(-1)![0],
    change7d: delta(anchor7),
    change30d: ordered.length >= 2 ? delta(anchor30) : null,
    changeMode: isPercentUnit ? 'pp' : 'pct',
    low30d: round2(low),
    high30d: round2(high),
    rangePercentile: high > low ? Math.round(((currentValue - low) / (high - low)) * 100) : null,
  };
}

function buildMacroPulse(
  quotes: Quote[],
  indicators: MacroIndicator[],
  quoteStats: Map<string, SeriesStats>,
  indicatorStats: Map<string, SeriesStats>,
) {
  const ind = (id: string) => indicators.find(i => i.id === id)?.value ?? null;
  const us10y = ind('US10Y');
  const us2y = ind('US2Y');
  const sp7d = quoteStats.get('^GSPC')?.change7d ?? indicatorStats.get('SP500')?.change7d ?? null;
  const ix7d = quoteStats.get('^IXIC')?.change7d ?? indicatorStats.get('NASDAQ')?.change7d ?? quoteStats.get('QQQ')?.change7d ?? null;
  const soxx7d = quoteStats.get('SOXX')?.change7d ?? null;
  return {
    usYieldCurve2s10sBp: us10y !== null && us2y !== null ? Math.round((us10y - us2y) * 100) : null,
    us10yNominalPct: us10y,
    us10yRealPct: ind('US10Y_REAL'),
    us10yBreakevenPct: ind('US10Y_BEI'),
    usHyOasPct: ind('US_HY_OAS'),
    vix: ind('VIX'),
    nasdaqVsSp500_7dSpreadPct: ix7d !== null && sp7d !== null ? round2(ix7d - sp7d) : null,
    soxxVsSp500_7dSpreadPct: soxx7d !== null && sp7d !== null ? round2(soxx7d - sp7d) : null,
    watchedSymbolsInSnapshot: quotes.filter(q => q.watchedByThreadIds?.length).map(q => q.symbol),
  };
}

export function snapshotMaterial(snapshot: Snapshot, evidenceBudget: number) {
  const counts = Object.fromEntries(
    ['pending', 'hit', 'miss', 'unavailable'].map(status => [
      status,
      snapshot.evaluations.filter(e => e.status === status).length,
    ]),
  );
  const scored = snapshot.evaluations.filter(e => e.brier !== null);
  const quoteStats = new Map<string, SeriesStats>(
    snapshot.quotes.map(q => [
      q.symbol,
      computeSeriesStats(q.series, q.price, q.asOf, snapshot.collectedAt, false),
    ]),
  );
  const indicatorStats = new Map<string, SeriesStats>(
    snapshot.indicators.map(i => [
      i.id,
      computeSeriesStats(i.series, i.value, i.asOf, snapshot.collectedAt, i.unit === '%'),
    ]),
  );
  const macroPulse = buildMacroPulse(snapshot.quotes, snapshot.indicators, quoteStats, indicatorStats);
  const candidateIds = new Set([
    ...snapshot.changes.newsSourceIds,
    ...snapshot.changes.unverifiedSourceIds,
  ]);
  const chartGuide = {
    changeEligibleSymbols: snapshot.quotes
      .filter(q => q.previousClose !== null && q.previousClose > 0 && q.price > 0)
      .map(q => q.symbol),
    percentUnitIds: [
      ...snapshot.quotes.filter(q => (q.unit ?? q.currency) === '%').map(q => q.symbol),
      ...snapshot.indicators.filter(i => i.unit === '%').map(i => i.id),
    ],
    scatterEligibleIds: [
      ...snapshot.quotes.filter(q => (quoteStats.get(q.symbol)?.observations ?? 0) >= 7).map(q => q.symbol),
      ...snapshot.indicators.filter(i => (indicatorStats.get(i.id)?.observations ?? 0) >= 7).map(i => i.id),
    ],
    fxInvertForUsdStrength: ['EURUSD=X', 'GBPUSD=X'],
  };

  for (const scale of [1, 0.6, 0.35, 0.2, 0.1]) {
    const take = (text: string, max: number) => text.slice(0, Math.max(40, Math.floor(max * scale)));
    const examples = (pending: boolean) =>
      snapshot.evaluations
        .filter(e => (e.status === 'pending') === pending)
        .slice(-Math.max(3, Math.floor(12 * scale)))
        .map(e => ({
          ...e,
          thesis: take(e.thesis, 360),
          invalidation: take(e.invalidation, 360),
        }));
    const text = JSON.stringify({
      ...snapshot,
      macroPulse,
      chartGuide,
      quotes: snapshot.quotes.map(q => ({
        ...q,
        changePct: q.changePct !== null ? round2(q.changePct) : null,
        series: [],
        stats30d: quoteStats.get(q.symbol)!,
      })),
      indicators: snapshot.indicators.map(i => ({
        ...i,
        series: [],
        stats30d: indicatorStats.get(i.id)!,
      })),
      sources: snapshot.sources.map(s => ({
        ...s,
        excerpt: take(s.excerpt, candidateIds.has(s.id) ? 680 : 380),
      })),
      heldInformation: snapshot.heldInformation.map(item => ({
        ...item,
        detail: take(item.detail, 800),
        sources: item.sources.map(({ excerpt, ...source }) => source),
      })),
      knowledge: snapshot.knowledge.map(document => ({
        ...document,
        excerpt: take(document.excerpt, 2400),
      })),
      activeThreads: snapshot.activeThreads.map(thread => ({
        ...thread,
        hypothesis: take(thread.hypothesis, 450),
        latestEvidence: take(thread.latestEvidence, 450),
        falsificationTriggers: take(thread.falsificationTriggers, 450),
      })),
      history: {
        ...snapshot.history,
        recent: snapshot.history.recent.map(r => ({
          ...r,
          title: take(r.title, 120),
          regime: take(r.regime, 80),
          summary: take(r.summary, 240),
          outlook: take(r.outlook, 260),
        })),
      },
      evaluations: examples(false),
      pendingExamples: examples(true),
      evaluationSummary: {
        ...counts,
        total: snapshot.evaluations.length,
        brier: scored.length ? round2(scored.reduce((n, e) => n + e.brier!, 0) / scored.length) : null,
      },
      contextCompression: {
        excerptScale: scale,
        historyItems: snapshot.history.recent.length,
        evaluationExamplesOnly: true,
      },
    });
    if (Buffer.byteLength(text) <= evidenceBudget) return text;
  }
  throw new Error('macro-context-budget');
}

export function macroSnapshotTool(
  evidenceBudget: number,
  load: (context: ToolContext) => Promise<Snapshot> | Snapshot,
) {
  return defineTool<Record<string, never>, Snapshot>({
    name: 'macro_snapshot',
    description:
      'Collect this scheduled round’s multi-domain macro, capital-market, sovereign-structural, and industry-chain evidence snapshot, including active tracking threads, macroPulse spreads, and 30-day asset analytics.',
    parameters: { type: 'object', properties: {}, additionalProperties: false },
    replay: 'safe',
    idempotent: true,
    execute: (_args, context) => load(context),
    toModel: value => snapshotMaterial(value, evidenceBudget),
  });
}

async function hashArtifacts(paths: string[]) {
  const hash = createHash('sha256');
  const files: string[] = [];
  async function walk(path: string) {
    try {
      for (const item of (await readdir(path, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
        if (item.isDirectory()) await walk(join(path, item.name));
        else if (item.isFile()) files.push(join(path, item.name));
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOTDIR') throw error;
      files.push(path);
    }
  }
  for (const path of paths) await walk(path);
  for (const path of files) {
    const bytes = await readFile(path);
    hash.update(String(bytes.length)).update(':').update(bytes);
  }
  return hash.digest('hex');
}

export function macroImplementationHash() {
  return hashArtifacts([
    fileURLToPath(new URL('./', import.meta.url)),
    fileURLToPath(new URL('./', import.meta.resolve('solaris-agent'))),
    fileURLToPath(new URL('../../../package-lock.json', import.meta.url)),
  ]);
}

function collectWatchTargets(activeThreads: TrackingThread[], existingQuotes: Quote[]): {
  symbolThreadMap: Map<string, string[]>;
  missingSymbols: string[];
  watchQueries: WatchQuery[];
} {
  const symbolThreadMap = new Map<string, string[]>();
  const queryMap = new Map<string, WatchQuery>();
  for (const thread of activeThreads) {
    if (thread.status === 'resolved') continue;
    for (const sym of thread.watchSymbols) {
      const list = symbolThreadMap.get(sym) ?? [];
      if (!list.includes(thread.id)) list.push(thread.id);
      symbolThreadMap.set(sym, list);
    }
    for (const q of thread.watchQueries) {
      const key = `${q.region}:${q.query.toLowerCase()}`;
      if (!queryMap.has(key) && queryMap.size < 4) queryMap.set(key, q);
    }
  }
  const existingSet = new Set(existingQuotes.map(q => q.symbol));
  const missingSymbols = [...symbolThreadMap.keys()].filter(sym => !existingSet.has(sym)).slice(0, 8);
  return { symbolThreadMap, missingSymbols, watchQueries: [...queryMap.values()] };
}

export async function createMacroService(options: MacroOptions) {
  await mkdir(options.dataDir, { recursive: true, mode: 0o700 });
  const dayFormat = new Intl.DateTimeFormat('en-CA', {
    timeZone: options.timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  });
  const store = new MacroStore(join(options.dataDir, 'observatory.sqlite'));
  const sessions = new Map<Kind, Session>();
  const schedules = new Map<Kind, JobSchedule>();
  const publicationErrors = new Map<string, string>();
  const skipped = new Map<string, string>();
  const heldRounds = new Set<string>();
  const imported = new Set<string>();
  const frozenSnapshots = new Set<string>();
  const pursueCounts = new Map<string, number>();
  const pursueLocks = new Map<string, Promise<void>>();
  const intervals = options.intervals ?? { hourly: HOUR, daily: DAY };
  const now = options.now ?? Date.now;
  const marketAt = (at: number) => marketSession(at, options.marketClosures);
  const contextTokens = options.provider.models.find(
    (model: { id: string; contextTokens: number }) => model.id === options.modelId,
  )!.contextTokens;
  const evidenceBudget = Math.min(48_000, (contextTokens - options.maxOutputTokens - 12_000) * 3);
  const fingerprint = JSON.stringify([
    'v2',
    options.implementationHash,
    options.provider,
    options.modelId,
    options.maxOutputTokens,
    options.timezone,
    intervals,
    options.fmpKey ? 'fmp' : 'yahoo',
    options.knowledge?.url ?? null,
    options.marketClosures ?? [],
  ]);
  const currentIds = new Map(kinds.map(kind => [kind, sessionId(`${kind}:${fingerprint}`)]));
  let syncing: Promise<void> | undefined;
  let closing = false;

  const backfillQuoteSeries = (quotes: Quote[], scheduledAt: number) => {
    if (!quotes.some(q => !q.series.length)) return;
    const previous = store.db
      .prepare("SELECT body FROM reports WHERE kind='hourly' AND at<? ORDER BY at DESC LIMIT 30")
      .all(scheduledAt);
    for (const quote of quotes) {
      if (!quote.series.length) {
        const points = new Map<number, number>();
        for (const row of previous.toReversed()) {
          const old = (JSON.parse(String(row.body)) as { snapshot: Snapshot }).snapshot.quotes.find(
            q =>
              q.symbol === quote.symbol &&
              q.instrument === quote.instrument &&
              q.currency === quote.currency &&
              q.unit === quote.unit,
          );
          if (old && old.asOf <= quote.asOf) points.set(old.asOf, old.price);
        }
        points.set(quote.asOf, quote.price);
        quote.series = [...points].sort(([a], [b]) => a - b).map(([at, close]) => ({ at, close }));
      }
    }
  };

  const runPursueFetch = async (args: PursueArgs & { day: string; signal: AbortSignal; pursueNow: number }) => {
    if (options.pursue) {
      return options.pursue({
        ...(args.queries ? { queries: args.queries } : {}),
        ...(args.symbols ? { symbols: args.symbols } : {}),
        ...(args.knowledgeQuery ? { knowledgeQuery: args.knowledgeQuery } : {}),
        day: args.day,
        signal: args.signal,
      });
    }
    const [searchRes, quoteRes] = await Promise.all([
      args.queries?.length
        ? searchTargetedSources({
            deepseekKey: options.deepseekKey,
            queries: args.queries,
            day: args.day,
            now: args.pursueNow,
            signal: args.signal,
          })
        : Promise.resolve({ sources: [], errors: [] }),
      Promise.all(
        (args.symbols ?? []).map(symbol =>
          probeSymbolQuote({ symbol, fmpKey: options.fmpKey, now: args.pursueNow, signal: args.signal }),
        ),
      ),
    ]);
    const quotes = quoteRes.flatMap(item => (item.quote ? [item.quote] : []));
    const errors = [...searchRes.errors, ...quoteRes.flatMap(item => (item.error ? [item.error] : []))];
    return { sources: searchRes.sources, quotes, errors };
  };

  function roundForContext(ctx: { sessionId: string; turnId: string }) {
    for (const [kind, session] of sessions) {
      if (session.sessionId !== ctx.sessionId) continue;
      const meta = roundMetaForTurn(session, ctx.turnId);
      if (!meta) return undefined;
      return { kind: meta.kind ?? kind, session, scheduledAt: meta.scheduledAt };
    }
    return undefined;
  }

  let core: Awaited<ReturnType<typeof createAgentServer>>;
  try {
    core = await createAgentServer({
      dataDir: join(options.dataDir, 'runtime'),
      ...(options.storage ? { storage: options.storage } : {}),
      providers: [options.provider],
      profiles: macroProfiles(options.modelId, options.maxOutputTokens, {
        enablePursue: true,
        resolveRound: ctx => {
          const bound = roundForContext(ctx);
          return bound ? { kind: bound.kind, scheduledAt: bound.scheduledAt } : undefined;
        },
        onValidationStart: ctx => {
          frozenSnapshots.add(snapshotId(ctx.sessionId, ctx.scheduledAt));
        },
        getFailedAttempts: ctx => {
          const bound = roundForContext(ctx);
          return bound ? failedSubmissionCount(bound.session, ctx.scheduledAt, ctx.callRef) : 0;
        },
        getSnapshot: ctx => store.snapshot(snapshotId(ctx.sessionId, ctx.scheduledAt)),
      }),
      registeredTools: [
        macroSnapshotTool(evidenceBudget, async context => {
          await sync();
          const bound = roundForContext(context);
          if (!bound) throw new Error('missing-schedule');
          const { kind, session, scheduledAt } = bound;
          const id = snapshotId(session.sessionId, scheduledAt);
          const saved = store.snapshot(id);
          if (saved) return saved;
          const market = marketAt(now());
          const day = dayFormat.format(now());
          const signal = AbortSignal.any([context.signal, AbortSignal.timeout(120_000)]);
          const activeThreads = market.closed ? [] : store.activeThreads(6);
          context.reportProgress?.(`Collecting ${kind} market & news evidence (${day})`);
          context.heartbeat?.();

          const evidence: Evidence & { indicators: MacroIndicator[] } = await (async () => {
            if (options.collect) {
              const custom = await options.collect({ day, signal });
              return { ...custom, indicators: custom.indicators ?? [] };
            }
            const [baseEvidence, indicatorResult] = await Promise.all([
              collectEvidence({
                day,
                signal,
                deepseekKey: options.deepseekKey,
                fmpKey: options.fmpKey,
                now: now(),
                monitorOnly: market.closed,
              }),
              market.closed ? Promise.resolve({ indicators: [], gaps: [] }) : collectIndicators({ now: now(), signal }),
            ]);
            return {
              sources: baseEvidence.sources,
              quotes: baseEvidence.quotes,
              indicators: indicatorResult.indicators,
              gaps: [...baseEvidence.gaps, ...indicatorResult.gaps],
            };
          })();

          // Closed-loop active thread harvesting: automatically probe watched tickers and follow-up queries.
          const { symbolThreadMap, missingSymbols, watchQueries } = collectWatchTargets(activeThreads, evidence.quotes);
          if (!market.closed && (missingSymbols.length > 0 || watchQueries.length > 0) && (!options.collect || Boolean(options.pursue))) {
            const watchNow = now();
            try {
              const watched = await runPursueFetch({
                ...(watchQueries.length ? { queries: watchQueries } : {}),
                ...(missingSymbols.length ? { symbols: missingSymbols } : {}),
                day,
                signal,
                pursueNow: watchNow,
              });
              const seenUrls = new Set(evidence.sources.map(s => canonicalSourceUrl(s.url)));
              const seenIds = new Set(evidence.sources.map(s => s.id));
              for (const src of watched.sources ?? []) {
                const canon = canonicalSourceUrl(src.url);
                if (seenIds.has(src.id) || seenUrls.has(canon) || evidence.sources.length >= 56) continue;
                seenIds.add(src.id);
                seenUrls.add(canon);
                evidence.sources.push(src);
              }
              const indicatorSet = new Set(evidence.indicators.map(i => i.id));
              const quoteSet = new Set(evidence.quotes.map(q => q.symbol));
              for (const q of watched.quotes ?? []) {
                if (quoteSet.has(q.symbol) || indicatorSet.has(q.symbol) || evidence.quotes.length >= 34) continue;
                quoteSet.add(q.symbol);
                evidence.quotes.push(q);
              }
              for (const err of watched.errors ?? []) {
                if (!evidence.gaps.includes(err) && evidence.gaps.length < 32) evidence.gaps.push(err);
              }
            } catch {
              signal.throwIfAborted();
            }
          }

          for (const quote of evidence.quotes) {
            const watchedBy = symbolThreadMap.get(quote.symbol);
            if (watchedBy?.length) quote.watchedByThreadIds = watchedBy;
          }

          const gaps = [...evidence.gaps];
          let knowledge: KnowledgeDocument[] = [];
          if (options.knowledge && !market.closed) {
            context.heartbeat?.();
            context.reportProgress?.('Querying finance knowledge MCP');
            const themes = '利率 美元 汇率 资金流 通胀预期 股票 黄金 原油 半导体 估值 信用利差 传导机制';
            const threadTitles = activeThreads
              .slice(0, 2)
              .map(t => t.title)
              .join(' ');
            const headlines = evidence.sources
              .filter(source => {
                if (!source.publishedAt) return false;
                const publishedAt = Date.parse(source.publishedAt);
                return Number.isFinite(publishedAt) && dayFormat.format(publishedAt) === day;
              })
              .slice(0, 4)
              .map(source => source.title)
              .join(' ');
            const prefix = [headlines, threadTitles].filter(Boolean).join(' ').slice(0, 256 - themes.length - 1);
            const query = prefix ? `${prefix} ${themes}` : themes;
            try {
              knowledge = await collectFinanceKnowledge({
                url: options.knowledge.url,
                token: options.knowledge.token,
                query,
                signal,
              });
            } catch {
              signal.throwIfAborted();
              gaps.push('金融知识库检索不可用');
            }
          }

          const collectedAt = now();
          backfillQuoteSeries(evidence.quotes, scheduledAt);
          const heldInformation = !market.closed && kind === 'hourly' ? store.heldInformation().slice(0, 12) : [];
          const heldSources = heldInformation.flatMap(item => item.sources);
          const baseline = store.latest('hourly');
          const snapshot: Snapshot = {
            id,
            kind,
            scheduledAt,
            collectedAt,
            day,
            timezone: options.timezone,
            sources: [...evidence.sources, ...heldSources],
            quotes: evidence.quotes,
            indicators: evidence.indicators,
            knowledge,
            activeThreads,
            gaps,
            market,
            heldInformation,
            reopeningObservations: [],
            history: store.history(kind, scheduledAt),
            evaluations: kind === 'daily' && !market.closed ? store.evaluations(evidence.quotes, collectedAt) : [],
            changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
          };
          snapshot.changes = assessChanges(snapshot, baseline);
          if (heldSources.length) snapshot.changes.newsSourceIds.push(...heldSources.map(s => s.id));
          if (heldInformation.length) {
            snapshot.reopeningObservations = reopeningObservations(snapshot, baseline, options.marketClosures);
          }
          return store.saveSnapshot(snapshot);
        }),
        macroPursueTool(async (context, args) => {
          await sync();
          const bound = roundForContext(context);
          if (!bound) throw new Error('missing-schedule');
          const { session, scheduledAt } = bound;
          const id = snapshotId(session.sessionId, scheduledAt);

          const prevLock = pursueLocks.get(id) ?? Promise.resolve();
          let releaseLock!: () => void;
          pursueLocks.set(
            id,
            new Promise<void>(resolve => {
              releaseLock = resolve;
            }),
          );

          try {
            await prevLock;
            const current = store.snapshot(id);
            if (!current) throw new Error('missing-evidence-snapshot');
            const used = pursueCounts.get(id) ?? 0;
            const isFrozen =
              frozenSnapshots.has(id) ||
              failedSubmissionCount(session, scheduledAt) > 0 ||
              Boolean(store.report(id)) ||
              current.market.closed;
            if (isFrozen || used >= 3) {
              return {
                snapshotId: id,
                frozen: isFrozen,
                remainingCalls: Math.max(0, 3 - used),
                addedSources: [],
                addedQuotes: [],
                existingSymbols: args.symbols ? existingSymbolMatches(current, args.symbols) : [],
                addedKnowledge: [],
                notes: [
                  isFrozen
                    ? '本轮证据快照已锁定（纠偏阶段或休市期间不再追加外部采集），请直接使用已有快照完成修订。'
                    : '本轮 macro_pursue 已达 3 次上限，请基于当前已采集证据收敛分析。',
                ],
              };
            }
            pursueCounts.set(id, used + 1);
            const pursueNow = now();
            const existingSymbols = args.symbols ? existingSymbolMatches(current, args.symbols) : [];
            const missingSymbols = (args.symbols ?? []).filter(symbol => !existingSymbols.includes(symbol));
            const signal = AbortSignal.any([context.signal, AbortSignal.timeout(45_000)]);
            const collected = await runPursueFetch({
              ...(args.queries ? { queries: args.queries } : {}),
              symbols: missingSymbols,
              ...(args.knowledgeQuery ? { knowledgeQuery: args.knowledgeQuery } : {}),
              day: current.day,
              signal,
              pursueNow,
            });
            let knowledge: KnowledgeDocument[] = [];
            const notes = [...(collected.errors ?? [])];
            if (args.knowledgeQuery && options.knowledge) {
              try {
                knowledge = await collectFinanceKnowledge({
                  url: options.knowledge.url,
                  token: options.knowledge.token,
                  query: args.knowledgeQuery,
                  signal,
                });
              } catch {
                signal.throwIfAborted();
                notes.push('金融知识库专题检索不可用');
              }
            }
            const quotes = [...(collected.quotes ?? [])];
            backfillQuoteSeries(quotes, scheduledAt);
            const merged = store.appendPursueEvidence(id, {
              collectedAt: pursueNow,
              sources: collected.sources,
              quotes,
              knowledge,
              gaps: notes,
            });
            return {
              snapshotId: id,
              frozen: false,
              remainingCalls: Math.max(0, 3 - (used + 1)),
              addedSources: merged.addedSources,
              addedQuotes: merged.addedQuotes.map(summarizeAddedQuote),
              existingSymbols,
              addedKnowledge: merged.addedKnowledge,
              notes,
            };
          } finally {
            releaseLock();
          }
        }),
      ],
      resolveCredential: () => options.resolveKey(),
      ...(options.protocol ? { protocol: options.protocol } : {}),
    });
  } catch (error) {
    store.close();
    throw error;
  }

  function noteFailure(
    session: Session,
    turn: Extract<TurnListEntry, { status: 'failed' }>,
    scheduledAtIso: string,
  ) {
    console.error(
      `macro-observatory failed round sessionId=${session.sessionId} requestId=${turn.requestId} code=${turn.code} scheduledAt=${scheduledAtIso} retryable=${turn.retryable === undefined ? 'absent' : String(turn.retryable)}`,
    );
  }

  async function syncSession(session: Session) {
    const metadata = session.view().metadata;
    if (metadata?.version !== undefined && metadata.version !== '2') return;
    for (const turn of session.turns()) {
      const key = `${session.sessionId}:${turn.turnId}`;
      if (imported.has(key)) continue;
      if (turn.status === 'running') return;
      const meta = roundMetaForTurn(session, turn.turnId);
      if (turn.status === 'failed') {
        if (turn.code !== 'recovered-interrupted') {
          const scheduledAtIso = meta ? new Date(meta.scheduledAt).toISOString() : turn.startedAt;
          noteFailure(session, turn, scheduledAtIso);
        }
      }
      if (turn.status === 'completed' && meta !== undefined) {
        const id = snapshotId(session.sessionId, meta.scheduledAt);
        if (!store.report(id)) {
          const snapshot = store.snapshot(id);
          let valid = true;
          let held: Information[] | undefined;
          let output: RoundOutput | undefined;
          try {
            if (!snapshot) throw new Error('missing-evidence-snapshot');
            output = typeof turn.output === 'string' ? parseRoundOutput(turn.output) : (turn.output as RoundOutput);
            if (output.snapshotId !== snapshot.id) throw new Error('snapshot-mismatch');
            if (snapshot.market.closed || crossedMarketClosure(snapshot.collectedAt, now(), options.marketClosures)) {
              held = 'skipped' in output ? [] : output.developments;
              validateInformation(held, snapshot);
              valid = false;
            } else {
              const reason = validateRoundEvidence(output, snapshot);
              if (reason) {
                skipped.set(id, reason);
                valid = false;
              }
            }
          } catch (error) {
            valid = false;
            held = undefined;
            publicationErrors.set(id, error instanceof Error ? error.message : 'publication-failed');
          }
          if (held !== undefined) {
            store.holdInformation(held, snapshot!);
            heldRounds.add(id);
          }
          if (valid && output !== undefined) store.publish(output as Draft, snapshot!);
        }
      }
      imported.add(key);
    }
  }

  function sync() {
    if (!syncing) {
      syncing = (async () => {
        for (const session of sessions.values()) await syncSession(session);
        publicationErrors.delete('archive');
      })().finally(() => {
        syncing = undefined;
      });
    }
    return syncing;
  }

  function armNextTick(kind: Kind, session: Session, anchorScheduledAt: number) {
    const job = schedules.get(kind);
    if (!job) return;
    if (job.timer) {
      clearTimeout(job.timer);
      job.timer = undefined;
    }
    if (closing) {
      job.status = 'stopped';
      return;
    }
    const intervalMs = intervals[kind];
    const currentNow = now();
    const elapsed = Math.max(0, currentNow - anchorScheduledAt);
    const steps = Math.floor(elapsed / intervalMs) + 1;
    const nextScheduledAt = anchorScheduledAt + steps * intervalMs;
    job.nextAt = new Date(nextScheduledAt).toISOString();
    const waitMs = Math.min(Math.max(1, nextScheduledAt - currentNow), 2_147_483_647);
    job.timer = setTimeout(() => {
      job.timer = undefined;
      if (closing) return;
      if (now() < nextScheduledAt) {
        armNextTick(kind, session, anchorScheduledAt);
        return;
      }
      void startRound(kind, session, `${kind}:${nextScheduledAt}`, nextScheduledAt).catch(() => {
        publicationErrors.set('archive', 'schedule-submit-failed');
      });
    }, waitMs);
    job.timer.unref();
  }

  async function startRound(
    kind: Kind,
    session: Session,
    requestId: string,
    scheduledAt: number,
    resumedFrom?: string,
  ) {
    const job = schedules.get(kind)!;
    if (job.timer) {
      clearTimeout(job.timer);
      job.timer = undefined;
    }
    job.status = 'running';
    await session.submit(buildRoundPrompt(kind, scheduledAt, true, resumedFrom), { requestId });
    const run = (async () => {
      try {
        await session.whenIdle();
      } catch {
        /* session closed during shutdown */
      } finally {
        if (closing) {
          job.status = 'stopped';
        } else {
          job.status = 'waiting';
          armNextTick(kind, session, scheduledAt);
        }
      }
    })();
    job.activeRun = run;
  }

  try {
    const currentIdSet = new Set(currentIds.values());
    for (const existingSessionId of core.listSessions()) {
      if (currentIdSet.has(existingSessionId)) continue;
      let oldSession: Session;
      try {
        oldSession = await core.openSession(existingSessionId);
      } catch (error) {
        if (error instanceof ServiceError && error.code === 'session-schema-unsupported') {
          console.warn(
            `macro-observatory skipped legacy session=${existingSessionId} (${error.code})`,
          );
          continue;
        }
        throw error;
      }
      try {
        if (rootProfileKind(oldSession) === undefined) continue;
        await syncSession(oldSession);
        const root = oldSession.conversations.list().find(conv => conv.parentId === null);
        if (root && root.lifecycle !== 'closed') {
          const view = oldSession.view();
          if (view.implementation && !view.implementation.compatible) {
            await oldSession.recover();
            await oldSession.rebind();
          }
          await oldSession.directive('cancel', undefined, { closeConversation: true, reclaimQueuedInputs: true });
        }
      } finally {
        await oldSession.close();
      }
    }

    const existingSessions = new Set(core.listSessions());
    for (const kind of kinds) {
      const id = currentIds.get(kind)!;
      const existing = existingSessions.has(id);
      const session = existing
        ? await core.openSession(id)
        : await core.createSession({
            profileId: `macro-${kind}`,
            sessionId: id,
            metadata: { kind, fingerprint, version: '2' },
          });
      sessions.set(kind, session);
      schedules.set(kind, { status: 'waiting' });
      if (existing) await session.recover();
      const turns = session.turns();
      const latest = turns.at(-1);
      if (!latest) {
        await startRound(kind, session, `${kind}-start`, now());
      } else if (latest.status === 'failed' && latest.code === 'recovered-interrupted') {
        const meta = roundMetaForTurn(session, latest.turnId);
        const scheduledAt = meta?.scheduledAt ?? Date.parse(latest.startedAt);
        const baseRequestId = latest.requestId.replace(/:resume:\d+$/, '');
        const priorForRound = turns.filter(t => roundMetaForTurn(session, t.turnId)?.scheduledAt === scheduledAt).length;
        await startRound(kind, session, `${baseRequestId}:resume:${priorForRound}`, scheduledAt, latest.turnId);
      } else {
        const meta = roundMetaForTurn(session, latest.turnId);
        const anchor = meta?.scheduledAt ?? Date.parse(latest.startedAt);
        armNextTick(kind, session, Number.isFinite(anchor) ? anchor : now());
      }
    }
  } catch (error) {
    closing = true;
    for (const job of schedules.values()) {
      if (job.timer) clearTimeout(job.timer);
      job.status = 'stopped';
    }
    await core.close();
    store.close();
    throw error;
  }

  const timer = setInterval(() => {
    void sync().catch(() => publicationErrors.set('archive', 'archive-sync-failed'));
  }, 2000);
  timer.unref();

  return {
    core,
    store,
    sessions,
    sync,
    async status() {
      const visibleErrors = new Set<string>();
      const jobs = await Promise.all(
        [...sessions].map(async ([kind, session]) => {
          const job = schedules.get(kind);
          const latest = session.turns().at(-1);
          const convActivity = session.activity('main').conversations[0];
          const toolViews = session.listTools('main');
          const toolSummary = {
            active: toolViews.filter(t => t.owner === 'registered' && t.status === 'active').length,
            deferred: toolViews.filter(t => t.status === 'deferred').length,
            disabled: toolViews.filter(
              t => t.status === 'disabled_by_session' || t.status === 'disabled_by_server',
            ).length,
            system: toolViews.filter(t => t.owner === 'system').length,
          };
          const meta = latest ? roundMetaForTurn(session, latest.turnId) : undefined;
          const id = meta === undefined ? undefined : snapshotId(session.sessionId, meta.scheduledAt);
          if (id) visibleErrors.add(id);
          return {
            kind,
            status: job?.status ?? 'unknown',
            nextAt: job?.nextAt,
            lastStatus: latest?.status,
            reason: latest?.status === 'failed' ? latest.code : undefined,
            activeHeadline: convActivity?.activeHeadline ?? null,
            tools: toolSummary,
            ...(convActivity?.taskBoard ? { taskBoard: convActivity.taskBoard } : {}),
            ...(id
              ? {
                  checkedAt: store.snapshot(id)?.collectedAt,
                  publication: heldRounds.has(id)
                    ? 'held'
                    : skipped.has(id)
                      ? 'skipped'
                      : publicationErrors.has(id)
                        ? 'rejected'
                        : store.report(id)
                          ? 'published'
                          : undefined,
                  skipReason: skipped.get(id),
                  publicationError: publicationErrors.get(id),
                }
              : {}),
          };
        }),
      );
      const errors = [...publicationErrors.entries()]
        .filter(([id]) => id === 'archive' || visibleErrors.has(id))
        .map(([id, error]) => `${id}: ${error}`);
      return {
        timezone: options.timezone,
        mode: 'live' as const,
        jobs,
        market: { ...marketAt(now()), pendingInformation: store.heldInformation().length },
        activeThreadCount: store.activeThreads(24).length,
        toolCatalogCount: core.listTools().length,
        knowledge: { enabled: Boolean(options.knowledge), documentCount: options.knowledge?.documentCount ?? 0 },
        publicationErrors: errors,
      };
    },
    async close() {
      if (closing) return;
      closing = true;
      clearInterval(timer);
      for (const job of schedules.values()) {
        if (job.timer) {
          clearTimeout(job.timer);
          job.timer = undefined;
        }
        job.status = 'stopped';
      }
      await core.close();
      await Promise.all([...schedules.values()].map(job => job.activeRun?.catch(() => undefined)));
      await syncing;
      store.close();
    },
  };
}
