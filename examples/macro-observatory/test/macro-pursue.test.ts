import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { assessChanges } from '../src/macro/changes.js';
import { prepareChart } from '../src/macro/charts.js';
import { createFinanceKnowledgeServer } from '../src/macro/knowledge.js';
import { probeUsEquityQuote } from '../src/macro/market-data.js';
import { parsePursueArgs } from '../src/macro/pursue.js';
import { collectEvidence } from '../src/macro/sources.js';
import { createMacroService, snapshotMaterial, type MacroOptions } from '../src/macro/service.js';
import type { ModelEvent, ProviderProtocol } from '../src/macro/protocol.js';
import type { Draft, Quote, Report, Snapshot } from '../src/macro/types.js';

const now = Date.UTC(2026, 10, 23, 2); // 2026-11-23T02:00:00Z (Monday morning BJT, trading open)

test('parsePursueArgs validates bounded queries across all 7 v2 regions, deduplicates symbols, and rejects unknown fields', () => {
  const parsed = parsePursueArgs({
    queries: [
      { region: 'US', query: '  Anthropic IPO insider selling Nasdaq  ' },
      { region: 'JP', query: 'BOJ yen carry unwind semiconductor' },
    ],
    symbols: ['nvda', 'TSM', 'NVDA', 'ASML'],
    knowledgeQuery: ' 估值泡沫 去杠杆 ',
  });
  assert.deepEqual(parsed, {
    queries: [
      { region: 'US', query: 'Anthropic IPO insider selling Nasdaq' },
      { region: 'JP', query: 'BOJ yen carry unwind semiconductor' },
    ],
    symbols: ['NVDA', 'TSM', 'ASML'],
    knowledgeQuery: '估值泡沫 去杠杆',
  });
  assert.throws(() => parsePursueArgs({ extra: true }), /unknown-pursue-field/);
  assert.throws(() => parsePursueArgs({ symbols: ['BAD SYMBOL!'] }), /invalid-pursue-symbol/);
  assert.throws(() => parsePursueArgs({ queries: [{ region: 'MARS', query: 'BOJ' }] }), /invalid-pursue-query/);
});

test('probeUsEquityQuote parses US Eastern vendor timestamps, previous close, and daily K-lines', async () => {
  const quoteLine =
    'v_usNVDA="200~英伟达~NVDA.OQ~125.53~145.98~140.00~100000~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~0~2026-11-20 16:00:04~-20.45~-14.01~146.50~124.80~";';
  const result = await probeUsEquityQuote('nvda', now, new AbortController().signal, async input => {
    const url = String(input);
    if (url.includes('qt.gtimg.cn')) return new Response(quoteLine, { status: 200 });
    assert.ok(url.includes('param=usNVDA.OQ,day,,,45,qfq'));
    return Response.json({
      code: 0,
      data: {
        'usNVDA.OQ': {
          qfqday: [
            ['2026-11-19', '144.0', '145.98', '147.0', '143.0', '1000'],
            ['2026-11-20', '140.0', '125.53', '141.0', '124.8', '2000'],
          ],
        },
      },
    });
  });
  assert.equal(result.quote.symbol, 'NVDA');
  assert.equal(result.quote.price, 125.53);
  assert.equal(result.quote.previousClose, 145.98);
  assert.equal(result.quote.unit, 'USD/share');
  assert.equal(result.quote.asOf, Date.UTC(2026, 10, 20, 21, 0, 4));
  assert.deepEqual(result.quote.series.map(p => p.close), [145.98, 125.53]);
});

test('collectEvidence keeps central gov.cn ministries, drops local municipal spam, and retains date-only 24h stories', async () => {
  let called = false;
  const evidence = await collectEvidence({
    deepseekKey: 'unused',
    day: '2026-11-23',
    now,
    monitorOnly: true,
    signal: new AbortController().signal,
    fetcher: async () => {
      if (called) return Response.json({ results: [] });
      called = true;
      return Response.json({
        results: [
          {
            url: 'https://www.stats.gov.cn/sj/zxfb/202611/t20261122.html',
            title: '十月份国民经济运行情况官方通报',
            summary: '消费与工业数据',
            date: '2026-11-22',
          },
          { url: 'https://credit.yibin.gov.cn/repost/123.html', title: '地方转载噪音', summary: '市县政务转载', date: '2026-11-22' },
          { url: 'https://cktsycsb.jilin.chinatax.gov.cn/local/1.html', title: '地方税务宣传', summary: '地方宣传', date: '2026-11-22' },
        ],
      });
    },
  });
  assert.deepEqual(evidence.sources.map(s => s.url), ['https://www.stats.gov.cn/sj/zxfb/202611/t20261122.html']);
});

test('assessChanges triggers on meaningful yield/spread basis-point shifts and VIX spikes without 1bp noise', () => {
  const baseSnap: Snapshot = {
    id: 'base',
    kind: 'hourly',
    scheduledAt: now - 3_600_000,
    collectedAt: now - 3_600_000,
    day: '2026-11-23',
    timezone: 'UTC',
    sources: [{ id: 's1', region: 'US', title: 'Base', url: 'https://example.invalid/base', excerpt: '', publishedAt: null, retrievedAt: now }],
    quotes: [],
    knowledge: [],
    activeThreads: [],
    gaps: [],
    evaluations: [],
    changes: { baselineId: null, since: null, newsSourceIds: [], unverifiedSourceIds: [], marketMoves: [] },
    market: { closed: false, reason: 'open', nextOpenAt: null },
    heldInformation: [],
    reopeningObservations: [],
    history: { total: 1, previousId: null, memory: '', briefMemory: '', recent: [], calibration: null },
    indicators: [
      { id: 'US10Y_REAL', name: '10Y Real', unit: '%', value: 2.8, asOf: now - 7_200_000, sourceName: 'FRED', sourceUrl: 'https://fred.example/dfii10', series: [] },
      { id: 'US_HY_OAS', name: 'HY OAS', unit: '%', value: 3.4, asOf: now - 7_200_000, sourceName: 'FRED', sourceUrl: 'https://fred.example/hy', series: [] },
      { id: 'VIX', name: 'VIX', unit: 'index points', value: 28.0, asOf: now - 7_200_000, sourceName: 'FRED', sourceUrl: 'https://fred.example/vix', series: [] },
    ],
  };
  const prevReport: Report = {
    snapshotId: 'base',
    id: 'base',
    kind: 'hourly',
    scheduledAt: baseSnap.scheduledAt,
    publishedAt: baseSnap.collectedAt,
    title: 'Base',
    summary: 'Base',
    regime: 'Base',
    structuralBackdrop: [{ region: 'US', issue: 'Rates', interaction: 'Base', pressure: 'elevated', sourceIds: ['s1'] }],
    developments: [{ region: 'US', domain: 'monetary_fiscal', headline: 'Base', detail: 'Base', sourceIds: ['s1'] }],
    transmission: [],
    threads: [
      {
        id: 'base-thread',
        title: 'Base Thread',
        domain: 'monetary_fiscal',
        status: 'monitoring',
        hypothesis: 'Base',
        latestEvidence: 'Base',
        falsificationTriggers: 'Base',
        watchSymbols: [],
        watchQueries: [],
        sourceIds: ['s1'],
      },
    ],
    charts: [],
    outlook: 'Base',
    forecasts: [],
    risks: ['Base'],
    memory: 'Base',
    calibrationNotes: [],
    heldReviews: [],
    snapshot: baseSnap,
  };
  const quiet = assessChanges(
    {
      ...baseSnap,
      id: 'next',
      collectedAt: now,
      indicators: [
        { ...baseSnap.indicators[0]!, value: 2.83, asOf: now - 100 },
        { ...baseSnap.indicators[1]!, value: 3.48, asOf: now - 100 },
        { ...baseSnap.indicators[2]!, value: 29.0, asOf: now - 100 },
      ],
    },
    prevReport,
  );
  assert.deepEqual(quiet.marketMoves, []);

  const shocked = assessChanges(
    {
      ...baseSnap,
      id: 'shock',
      collectedAt: now,
      indicators: [
        { ...baseSnap.indicators[0]!, value: 2.9, asOf: now - 100 },
        { ...baseSnap.indicators[1]!, value: 3.6, asOf: now - 100 },
        { ...baseSnap.indicators[2]!, value: 35.89, asOf: now - 100 },
      ],
    },
    prevReport,
  );
  assert.deepEqual(shocked.marketMoves.map(m => m.id), ['US10Y_REAL', 'US_HY_OAS', 'VIX']);
});

test('macro_pursue chases industry-chain leads, freezes on correction, and auto-harvests activeThreads on the next round', async (t: TestContext) => {
  const dataDir = await mkdtemp(join(tmpdir(), 'solaris-pursue-'));
  const kbRoot = join(dataDir, 'kb');
  await mkdir(kbRoot);
  await writeFile(join(kbRoot, 'bubble-deleveraging.md'), '# 科技估值泡沫与流动性去杠杆\n\n高估值板块与信用利差传导机制。');
  await writeFile(join(kbRoot, 'asic-packaging-cowos.md'), '# 先进封装 CoWoS 产能与硅中介层良率瓶颈\n\n硅中介层排产周期与高带宽存储封装折损分析。');
  const kbToken = 'pursue-test-token-at-least-24-bytes';
  const kbServer = await createFinanceKnowledgeServer({ root: kbRoot, token: kbToken });
  const openServices: Awaited<ReturnType<typeof createMacroService>>[] = [];
  t.after(async () => {
    for (const svc of openServices) await svc.close();
    await kbServer.close();
    await rm(dataDir, { recursive: true, force: true });
  });

  const makeSeries = (base: number, drop: number): Quote['series'] => [
    { at: now - 8 * 86_400_000, close: base },
    { at: now - 3 * 86_400_000, close: base * 0.99 },
    { at: now - 2 * 86_400_000, close: base * 0.98 },
    { at: now - 86_400_000, close: base * (1 - drop) },
  ];
  let pursueExecutions = 0;
  let correctionPursueFrozen = false;
  let clock = now;
  const finish = (text: string, id = 'submit'): ModelEvent => ({
    type: 'result',
    stop: 'tools',
    text: '',
    toolCalls: [{ id, name: 'submit_turn_output', arguments: JSON.stringify({ text }) }],
  });

  const protocolRound1: ProviderProtocol = {
    async *stream(request) {
      const material = JSON.parse(request.payload.messages.find(m => m.role === 'user')!.content) as {
        task: Snapshot['kind'];
      };
      const callsById = new Map<string, string>();
      for (const message of request.payload.messages) {
        if (message.role === 'assistant') {
          for (const call of message.toolCalls ?? []) callsById.set(call.id, call.name);
        }
      }
      const toolMessages = request.payload.messages.filter(
        (m): m is Extract<typeof m, { role: 'tool' }> => m.role === 'tool',
      );
      const snapshotReceipts = toolMessages.filter(m => callsById.get(m.callId) === 'macro_snapshot');
      if (!snapshotReceipts.length) {
        yield { type: 'result', stop: 'tools', text: '', toolCalls: [{ id: 'snap-1', name: 'macro_snapshot', arguments: '{}' }] };
        return;
      }
      const snapshot = JSON.parse(snapshotReceipts.at(-1)!.content.split(/\n\[(?:truncated|artifact:)/)[0]!) as Snapshot;
      if (material.task === 'daily') {
        const dailyDraft: Draft = {
          snapshotId: snapshot.id,
          title: '每日归因校准',
          summary: '校准摘要',
          regime: '观察',
          structuralBackdrop: [{ region: 'US', issue: '财政与实际利率约束', interaction: '贴现率高企', pressure: 'elevated', sourceIds: ['base-src'] }],
          developments: [{ region: 'US', domain: 'monetary_fiscal', headline: '基准政策', detail: '事实', sourceIds: ['base-src'] }],
          transmission: [],
          threads: [
            {
              id: 'us-real-rate-watch',
              title: '美债实际利率跟踪',
              domain: 'monetary_fiscal',
              status: 'monitoring',
              hypothesis: '高实际利率延续',
              latestEvidence: '2.88%',
              falsificationTriggers: '通胀快速回落',
              watchSymbols: [],
              watchQueries: [],
              sourceIds: ['base-src'],
            },
          ],
          charts: [],
          outlook: '观察',
          forecasts: [],
          risks: ['外生冲击'],
          memory: '滚动记忆',
          calibrationNotes: ['样本重叠需审慎'],
          heldReviews: [],
        };
        yield finish(JSON.stringify(dailyDraft), 'submit-daily');
        return;
      }
      const pursueReceipts = toolMessages.filter(m => callsById.get(m.callId) === 'macro_pursue');
      const submitReceipts = toolMessages.filter(m => callsById.get(m.callId) === 'submit_turn_output');
      if (!pursueReceipts.length) {
        yield {
          type: 'result',
          stop: 'tools',
          text: '',
          toolCalls: [
            {
              id: 'pursue-1',
              name: 'macro_pursue',
              arguments: JSON.stringify({
                queries: [{ region: 'US', query: 'Anthropic IPO insider selling semiconductor capex' }],
                symbols: ['NVDA', 'TSM'],
                knowledgeQuery: 'CoWoS 硅中介层 良率折损',
              }),
            },
          ],
        };
        return;
      }
      const firstPursueReceipt = JSON.parse(pursueReceipts[0]!.content) as {
        frozen: boolean;
        addedSources: { id: string }[];
        addedQuotes: { symbol: string; change7dPct: number | null }[];
        addedKnowledge: { id: string }[];
      };
      if (!submitReceipts.length) {
        assert.equal(firstPursueReceipt.frozen, false);
        assert.equal(firstPursueReceipt.addedSources.length, 1);
        assert.deepEqual(firstPursueReceipt.addedQuotes.map(q => q.symbol), ['NVDA', 'TSM']);
        assert.equal(typeof firstPursueReceipt.addedQuotes[0]!.change7dPct, 'number');
        assert.equal(firstPursueReceipt.addedKnowledge.length, 1);
        // Deliberately trigger one citation correction on attempt 0 to verify pursue is frozen during attempt 1!
        const invalidDraft: Draft = {
          snapshotId: snapshot.id,
          title: '初稿待纠偏',
          summary: '初稿',
          regime: '去泡沫检验',
          structuralBackdrop: [{ region: 'US', issue: 'AI集中度高', interaction: '回调', pressure: 'escalating', sourceIds: ['base-src'] }],
          developments: [{ region: 'US', domain: 'capital_markets', headline: 'Anthropic 上市套现与芯片链承压', detail: '追索证据', sourceIds: ['nonexistent-id'] }],
          transmission: [],
          threads: [
            {
              id: 'ai-bubble-semiconductor-capex',
              title: 'AI 估值与半导体周期检验',
              domain: 'industry_supply_chain',
              status: 'escalating',
              hypothesis: '检验局部消化还是CapEx拐点',
              latestEvidence: '芯片回撤',
              falsificationTriggers: 'CoWoS砍单',
              watchSymbols: ['NVDA', 'TSM'],
              watchQueries: [{ region: 'Global', query: 'TSMC CoWoS Nvidia capex orders' }],
              sourceIds: ['base-src'],
            },
          ],
          charts: [],
          outlook: '继续观察',
          forecasts: [],
          risks: ['信用传染'],
          memory: '记忆',
          calibrationNotes: [],
          heldReviews: [],
        };
        yield finish(JSON.stringify(invalidDraft), 'submit-0');
        return;
      }
      if (pursueReceipts.length === 1) {
        yield {
          type: 'result',
          stop: 'tools',
          text: '',
          toolCalls: [
            {
              id: 'pursue-2',
              name: 'macro_pursue',
              arguments: JSON.stringify({
                queries: [{ region: 'US', query: 'Should stay frozen during correction' }],
                symbols: ['AVGO'],
              }),
            },
          ],
        };
        return;
      }
      if (snapshotReceipts.length === 1) {
        yield { type: 'result', stop: 'tools', text: '', toolCalls: [{ id: 'snap-2', name: 'macro_snapshot', arguments: '{}' }] };
        return;
      }
      const secondPursueReceipt = JSON.parse(pursueReceipts[1]!.content) as { frozen: boolean };
      correctionPursueFrozen = secondPursueReceipt.frozen;
      const chasedSource = snapshot.sources.find(s => s.id === 'chased-ai-ipo')!;
      const kbDoc = snapshot.knowledge[0]!;
      assert.ok(chasedSource, 'chased source must already be persisted in the round snapshot');
      const validDraft: Draft = {
        snapshotId: snapshot.id,
        title: 'AI独角兽套现叠加半导体急跌：局部去泡沫而非系统性信用冻结',
        summary: '纳指与半导体链同步急挫，但实际利率与信用框架下更偏局部估值挤压。',
        regime: 'AI资本周期重估与局部估值去泡沫',
        structuralBackdrop: [
          {
            region: 'US',
            issue: '高实际利率与美股权重高度集中于 AI 科技龙头的脆弱结构',
            interaction: '头部 AI 独角兽上市与内部人套现分流二级市场边际流动性，放大芯片权重回撤。',
            pressure: 'escalating',
            sourceIds: [chasedSource.id, kbDoc.id],
          },
        ],
        developments: [
          {
            region: 'US',
            domain: 'capital_markets',
            headline: 'Anthropic 上市老股套现引发流动性抽水担忧',
            detail: '一级半与二级科技筹码承压。',
            sourceIds: [chasedSource.id],
          },
        ],
        transmission: [
          {
            from: 'AI上市抽水与资本开支回报审视',
            to: '算力与晶圆代工链估值压缩',
            channel: 'capex_supply_chain',
            mechanism: '筹码供给增加叠加高实际利率约束，高估值硬件先行杀估值。',
            confidence: 'medium',
            sourceIds: [chasedSource.id, kbDoc.id],
          },
        ],
        threads: [
          {
            id: 'ai-bubble-semiconductor-capex',
            title: 'AI 泡沫检验与半导体资本开支追踪',
            domain: 'industry_supply_chain',
            status: 'escalating',
            hypothesis: '检验纳指下跌与独角兽套现是否传导至晶圆代工与HBM实质砍单',
            latestEvidence: 'NVDA 与 TSM 同步急挫，待核实下游云厂 CapEx 指引。',
            falsificationTriggers: '台积电 CoWoS 排产下修或 US_HY_OAS 突破 4.0%',
            watchSymbols: ['NVDA', 'TSM'],
            watchQueries: [{ region: 'Global', query: 'TSMC CoWoS Nvidia capex orders' }],
            sourceIds: [chasedSource.id, kbDoc.id],
          },
        ],
        outlook: '观察云厂资本开支指引与高收益债利差是否跟进走阔。',
        forecasts: [
          {
            symbol: 'NVDA',
            direction: 'down',
            thresholdPct: 4,
            confidence: 0.58,
            thesis: '短期筹码消化未完',
            invalidation: '放量收复前高且大厂上修资本开支',
          },
        ],
        risks: ['信用利差若突破走阔则升级为跨资产去杠杆'],
        memory: '持续追踪 AI 泡沫检验与半导体订单库存周期。',
        calibrationNotes: ['仅在置信度高于 0.52 时给出方向判断'],
        heldReviews: [],
        charts: [
          {
            title: '英伟达与台积电同步回调及实际利率背景',
            question: '算力龙头与代工环节是否同步回撤，实际利率是否构成额外挤压？',
            kind: 'indexed',
            symbols: ['NVDA', 'TSM'],
            invert: [],
            context: 'US10Y_REAL',
            days: 30,
            takeaway: '两家半导体核心标的同步下挫，长端实际利率维持高位限制估值弹性。',
            caveat: '短期样本受事件冲击主导，相关不直接等同因果。',
          },
        ],
      };
      yield finish(JSON.stringify(validDraft), 'submit-1');
    },
  };

  const baseOptions: MacroOptions = {
    dataDir,
    implementationHash: 'd'.repeat(64),
    modelId: 'test',
    maxOutputTokens: 8192,
    deepseekKey: 'unused',
    resolveKey: () => 'unused',
    timezone: 'Asia/Shanghai',
    now: () => clock,
    knowledge: { url: kbServer.url, token: kbToken, documentCount: kbServer.documentCount },
    provider: {
      id: 'primary',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'test' },
      models: [{ id: 'test', contextTokens: 131072, maxOutputTokens: 8192 }],
    },
    protocol: protocolRound1,
    collect: async () => ({
      sources: [
        {
          id: 'base-src',
          region: 'US',
          title: 'Fed steady',
          url: 'https://federalreserve.gov/1',
          excerpt: 'rates',
          publishedAt: new Date(clock - 3600_000).toISOString(),
          retrievedAt: clock,
        },
      ],
      quotes: [
        {
          symbol: '^IXIC',
          name: '纳斯达克综合',
          group: 'equity',
          currency: 'points',
          unit: 'index points',
          marketType: 'index',
          instrument: '^IXIC',
          price: 22617,
          previousClose: 23879,
          changePct: -5.28,
          asOf: clock - 1800_000,
          sourceUrl: 'https://example.invalid/ixic',
          status: 'reference',
          series: makeSeries(24000, 0.05),
        },
      ],
      indicators: [
        {
          id: 'US10Y_REAL',
          name: '美国10年期TIPS实际利率',
          unit: '%',
          value: 2.88,
          asOf: clock - 1800_000,
          sourceName: 'FRED',
          sourceUrl: 'https://fred.stlouisfed.org/series/DFII10',
          series: [
            { at: clock - 8 * 86_400_000, close: 2.75 },
            { at: clock - 3 * 86_400_000, close: 2.82 },
            { at: clock - 2 * 86_400_000, close: 2.85 },
            { at: clock - 86_400_000, close: 2.88 },
          ],
        },
      ],
      gaps: [],
    }),
    pursue: async args => {
      pursueExecutions++;
      return {
        sources: [
          {
            id: 'chased-ai-ipo',
            region: args.queries?.[0]?.region ?? 'US',
            title: 'Anthropic secondary offering and IPO lockup dynamics',
            url: `https://market.example/anthropic-ipo-${pursueExecutions}`,
            excerpt: 'Insider liquidity sale details',
            publishedAt: new Date(clock - 500_000).toISOString(),
            retrievedAt: clock,
          },
        ],
        quotes: [
          {
            symbol: 'NVDA',
            name: '英伟达',
            group: 'equity',
            currency: 'USD',
            unit: 'USD/share',
            instrument: 'Tencent:usNVDA.OQ',
            price: pursueExecutions >= 2 ? 119.0 : 125.53,
            previousClose: 145.98,
            changePct: -14.01,
            asOf: clock - 300_000,
            sourceUrl: 'https://qt.gtimg.cn/q=usNVDA',
            status: 'reference',
            series: makeSeries(148, 0.15),
          },
          {
            symbol: 'TSM',
            name: '台积电',
            group: 'equity',
            currency: 'USD',
            unit: 'USD/share',
            instrument: 'Tencent:usTSM.N',
            price: 318.71,
            previousClose: 352.09,
            changePct: -9.48,
            asOf: clock - 300_000,
            sourceUrl: 'https://qt.gtimg.cn/q=usTSM',
            status: 'reference',
            series: makeSeries(355, 0.1),
          },
        ],
        errors: [],
      };
    },
  };

  const service1 = await createMacroService(baseOptions);
  openServices.push(service1);
  let settled = false;
  for (let i = 0; i < 600; i++) {
    const status = await service1.status();
    const views = [...service1.sessions].map(([kind, s]) => ({
      job: status.jobs.find(item => item.kind === kind),
      turn: s.turns().at(-1),
    }));
    if (
      views.every(
        v => ['completed', 'failed'].includes(v.turn?.status ?? '') && ['waiting', 'stopped'].includes(v.job?.status ?? ''),
      )
    ) {
      for (const v of views) assert.equal(v.turn?.status, 'completed', JSON.stringify(v));
      await service1.sync();
      settled = true;
      break;
    }
    await delay(10);
  }
  assert.equal(settled, true, 'service rounds did not settle');
  assert.equal(pursueExecutions, 1, 'pursue should run once during attempt 0 and stay frozen during correction');
  assert.equal(correctionPursueFrozen, true);
  assert.deepEqual((await service1.status()).publicationErrors, []);
  const published = service1.store.latest('hourly')!;
  assert.ok(published, 'hourly report with chased evidence must publish cleanly');
  assert.equal(published.forecasts[0]?.symbol, 'NVDA');
  assert.equal(service1.store.activeThreads()[0]?.id, 'ai-bubble-semiconductor-capex');
  const prepared = prepareChart(published.charts[0]!, published.snapshot);
  assert.equal(prepared.status, 'ready');
  assert.equal(prepared.contextSeries?.id, 'US10Y_REAL');

  // Verify analytical pre-computation in snapshotMaterial
  const projected = JSON.parse(snapshotMaterial(published.snapshot, 48_000));
  assert.equal(projected.macroPulse.us10yRealPct, 2.88);
  assert.ok(projected.chartGuide.changeEligibleSymbols.includes('NVDA'));
  assert.equal(projected.quotes.find((q: Quote) => q.symbol === 'NVDA').series.length, 0);
  assert.ok(projected.quotes.find((q: any) => q.symbol === 'NVDA').stats30d.observations >= 3);
  await service1.close();

  // Round 2 (new deployment hash 1 hour later): verify macro_snapshot AUTOMATICALLY harvests activeThreads' watchSymbols & watchQueries!
  clock = now + 3_600_000;
  let sawAutoWatchedSymbolsInSnapshot = false;
  const service2 = await createMacroService({
    ...baseOptions,
    implementationHash: 'e'.repeat(64),
    protocol: {
      async *stream(request) {
        const toolMessages = request.payload.messages.filter(m => m.role === 'tool');
        if (!toolMessages.length) {
          yield { type: 'result', stop: 'tools', text: '', toolCalls: [{ id: 'snap', name: 'macro_snapshot', arguments: '{}' }] };
          return;
        }
        const snap = JSON.parse(toolMessages[0]!.content.split(/\n\[(?:truncated|artifact:)/)[0]!) as Snapshot & {
          macroPulse: { watchedSymbolsInSnapshot: string[] };
        };
        const nvda = snap.quotes.find(q => q.symbol === 'NVDA');
        if (nvda?.watchedByThreadIds?.includes('ai-bubble-semiconductor-capex')) {
          sawAutoWatchedSymbolsInSnapshot = true;
        }
        const material = JSON.parse(request.payload.messages.find(m => m.role === 'user')!.content) as { task: Snapshot['kind'] };
        const round2Draft: Draft = {
          snapshotId: snap.id,
          title: '第二轮自动接力追踪：NVDA 继续回撤触发盯盘异动',
          summary: '无需模型手动发起追索，快照采集阶段已自动探针获取主线标的。',
          regime: '持续盯盘验证',
          structuralBackdrop: [{ region: 'US', issue: 'AI集中度', interaction: '持续消化', pressure: 'elevated', sourceIds: ['base-src'] }],
          developments: [{ region: 'US', domain: 'industry_supply_chain', headline: '自动接力跟踪', detail: 'NVDA 跌至 119', sourceIds: [snap.sources[0]!.id] }],
          transmission: [],
          threads: [
            {
              id: 'ai-bubble-semiconductor-capex',
              title: 'AI 泡沫检验与半导体资本开支追踪',
              domain: 'industry_supply_chain',
              status: 'monitoring',
              hypothesis: '继续观察排产',
              latestEvidence: 'NVDA 进一步回撤超过 2% 盯盘阈值',
              falsificationTriggers: '企稳回升',
              watchSymbols: ['NVDA', 'TSM'],
              watchQueries: [],
              sourceIds: ['base-src'],
            },
          ],
          charts: [],
          outlook: '继续盯盘',
          forecasts: material.task === 'daily' ? [] : [],
          risks: ['信用利差'],
          memory: '第2轮记忆',
          calibrationNotes: material.task === 'daily' ? ['核验正常'] : [],
          heldReviews: [],
        };
        yield finish(JSON.stringify(round2Draft));
      },
    },
  });
  openServices.push(service2);
  for (let i = 0; i < 600; i++) {
    const status = await service2.status();
    const views = [...service2.sessions].map(([kind, s]) => ({
      job: status.jobs.find(item => item.kind === kind),
      turn: s.turns().at(-1),
    }));
    if (
      views.every(
        v => ['completed', 'failed'].includes(v.turn?.status ?? '') && ['waiting', 'stopped'].includes(v.job?.status ?? ''),
      )
    ) {
      await service2.sync();
      break;
    }
    await delay(10);
  }
  assert.equal(sawAutoWatchedSymbolsInSnapshot, true, 'macro_snapshot must automatically probe watchSymbols from activeThreads');
  const latestHourly = service2.store.latest('hourly')!;
  assert.ok(latestHourly.snapshot.changes.marketMoves.some(m => m.id === 'NVDA'), 'watched stock >=2% move must trigger marketMoves');
});
