import type { Draft, Snapshot } from './types.js';
import { DAY, HOUR, WEEK } from './types.js';
import { MacroStore } from './store.js';

// Explicit offline UI fixture. It never shares a database or credentials with the live service.
export function demoStore(now = Date.now()) {
  const store = new MacroStore(':memory:');
  for (let index = 0; index < 4; index++) {
    const at = now - (3 - index) * HOUR;
    const id = `demo-hourly-${index}`;
    const snapshot: Snapshot = {
      id,
      kind: 'hourly',
      scheduledAt: at,
      collectedAt: at,
      day: new Date(at).toISOString().slice(0, 10),
      timezone: 'Asia/Shanghai',
      sources: [
        {
          id: 'demo-source-us',
          region: 'US',
          title: '离线演示材料：假设头部 AI 独角兽上市募资与云资本开支指引分化',
          url: 'https://example.com/us-ai',
          excerpt: '虚构材料：仅用于演示跨领域事件、各国内生结构矛盾与半导体产业链追踪账本布局，不描述真实市场。',
          publishedAt: new Date(at - 1800_000).toISOString(),
          retrievedAt: at,
        },
        {
          id: 'demo-source-global',
          region: 'Global',
          title: '离线演示材料：假设美债实际利率维持高位与全球制造业补库放缓',
          url: 'https://example.com/global-rates',
          excerpt: '虚构材料：用于验证宏观脉冲、传导通道与跨资产图表联动展示。',
          publishedAt: new Date(at - 3600_000).toISOString(),
          retrievedAt: at,
        },
      ],
      quotes: [
        ['EURUSD=X', '欧元 / 美元', 1.1, 'fx', 'USD per EUR'],
        ['JPY=X', '美元 / 日元', 155, 'fx', 'JPY per USD'],
        ['^GSPC', '标普 500', 5800, 'equity', 'index points'],
        ['^IXIC', '纳斯达克综合', 18400, 'equity', 'index points'],
        ['QQQ', '纳斯达克 100 ETF', 495, 'equity', 'USD/share'],
        ['SOXX', '费城半导体 ETF', 218, 'equity', 'USD/share'],
        ['TLT', '20年期美债 ETF', 88, 'equity', 'USD/share'],
        ['HYG', '高收益企业债 ETF', 78, 'equity', 'USD/share'],
        ['NVDA', 'NVIDIA（AI 算力芯片）', 132, 'equity', 'USD/share'],
        ['TSM', '台积电 ADR（晶圆代工/CoWoS）', 186, 'equity', 'USD/share'],
        ['GC=F', 'COMEX 黄金期货', 2650, 'commodity', 'USD/oz'],
        ['CL=F', 'WTI 原油期货', 74, 'commodity', 'USD/barrel'],
        ['HG=F', 'COMEX 铜期货', 4.35, 'commodity', 'USD/lb'],
      ].map(([symbol, name, price, group, unitName], i) => ({
        symbol: String(symbol),
        name: `${name}（演示）`,
        group: group as 'fx' | 'equity' | 'commodity',
        currency: String(unitName) === 'index points' ? 'points' : 'USD',
        sourceName: '离线演示',
        unit: String(unitName),
        instrument: String(symbol),
        price: Number(price) * (1 + (index - 2) * 0.004),
        previousClose: Number(price),
        changePct: (index - 2) * 0.4,
        asOf: at,
        sourceUrl: 'https://example.com/',
        status: 'reference' as const,
        ...(symbol === 'NVDA' || symbol === 'TSM' ? { watchedByThreadIds: ['ai-capex-semiconductor-cycle'] } : {}),
        series: Array.from({ length: 16 }, (_, j) => ({
          at: at - (15 - j) * DAY,
          close: Number(price) * (1 + Math.sin(j * 0.7 + i) * 0.018 + j * 0.001),
        })),
      })),
      indicators: [
        ['US10Y', '美国10年期国债名义收益率', '%', 4.42],
        ['US2Y', '美国2年期国债名义收益率', '%', 4.25],
        ['US10Y_REAL', '美国10年期TIPS实际利率', '%', 2.12],
        ['US10Y_BEI', '美国10年期盈亏平衡通胀预期', '%', 2.3],
        ['US_HY_OAS', '美国高收益企业债利差（OAS）', '%', 3.18],
        ['VIX', 'CBOE标普500波动率指数（VIX）', 'index points', 19.6],
      ].map(([indId, name, unitName, val], i) => ({
        id: String(indId),
        name: `${name}（演示）`,
        unit: String(unitName),
        value: Number(val),
        asOf: at,
        sourceName: '离线演示',
        sourceUrl: 'https://example.com/',
        timePrecision: 'date' as const,
        series: Array.from({ length: 16 }, (_, j) => ({
          at: at - (15 - j) * DAY,
          close: Number(val) + Math.sin(j * 0.5 + i) * 0.08,
        })),
      })),
      knowledge: [
        {
          id: 'kb-demo-bubble',
          path: 'tech-capex-cycle.md',
          title: '科技资本开支周期与流动性估值传导框架（演示）',
          excerpt: '虚构参考框架：区分贴现率挤压、局部估值消化与系统性信用传染三类情形。',
          modifiedAt: new Date(at).toISOString(),
        },
      ],
      activeThreads: store.activeThreads(6),
      gaps: ['离线演示：全部事件、报价、指标与研判均为虚构材料，未连接真实模型或外部数据源。'],
      history: store.history('hourly', at),
      evaluations: [],
      changes: { baselineId: null, since: null, newsSourceIds: ['demo-source-us'], unverifiedSourceIds: [], marketMoves: [] },
      market: { closed: false, reason: '演示交易时段', nextOpenAt: null },
      heldInformation: [],
      reopeningObservations: [],
    };
    const draft: Draft = {
      snapshotId: id,
      title: '演示简报｜高实际利率约束下的 AI 资本市场抽水与半导体周期检验',
      summary:
        '虚构演示情景：假设美债实际利率维持高位，同时头部科技独角兽上市募资及老股减持引发二级市场科技股回调。对比长端美债（TLT）与高收益信用利差（US_HY_OAS）可见，当前更接近局部高估值板块筹码消化而非系统性信用危机，后续关键取决于云巨头 CapEx 与晶圆排产指引。',
      regime: '演示 · 高实际利率约束与科技估值拥挤度检验',
      structuralBackdrop: [
        {
          region: 'US',
          issue: '财政赤字滚续推升长端期限溢价，且股指市值与企业资本开支高度集中于 AI 科技龙头。',
          interaction: '虚构情景下，一级半大额募资抽水叠加高实际利率贴现约束，放大科技权重股回调对整体风险偏好的扰动。',
          pressure: 'elevated',
          sourceIds: ['demo-source-us', 'kb-demo-bubble'],
        },
        {
          region: 'CN',
          issue: '地产资产负债表修复与内需温和复苏并存，制造业出口链面临外部贸易政策不确定性。',
          interaction: '外部无风险利率偏高制约全球宽松幅度，国内政策更侧重内需托底与高技术产业链自主韧性。',
          pressure: 'stable',
          sourceIds: ['demo-source-global'],
        },
        {
          region: 'JP',
          issue: '货币政策正常化与庞大公债付息约束并存，日元套息头寸对美日利差及美股波动高度敏感。',
          interaction: '若美股科技板块波动率放大，需防范日元被动升值触发跨市场杠杆头寸平仓。',
          pressure: 'elevated',
          sourceIds: ['demo-source-global'],
        },
      ],
      developments: [
        {
          region: 'US',
          domain: 'capital_markets',
          headline: '演示情景 A：头部 AI 独角兽上市募资与二级科技板块筹码再平衡',
          detail: '假设一级市场大型融资与老股套现预期升温，机构风险预算向新发供给倾斜，短期压制纳指与高估值软件标的。',
          sourceIds: ['demo-source-us'],
        },
        {
          region: 'Global',
          domain: 'industry_supply_chain',
          headline: '演示情景 B：半导体先进封装与算力芯片订单进入业绩验证窗口',
          detail: '假设下游云厂商开始审视 AI 商业化 ROI，需跟踪晶圆代工、HBM 存储与光刻设备排产是否出现边际放缓。',
          sourceIds: ['demo-source-us', 'demo-source-global'],
        },
      ],
      transmission: [
        {
          from: '科技大型 IPO 抽水与内部人减持预期',
          to: '纳指与半导体链（SOXX / NVDA / TSM）估值折价',
          channel: 'liquidity_crowding',
          mechanism: '虚构推演：边际增量资金被大型新股发行分流，叠加拥挤多头获利了结；但高收益债利差稳定表明尚未演变为系统性流动性枯竭。',
          confidence: 'medium',
          sourceIds: ['demo-source-us', 'kb-demo-bubble'],
        },
        {
          from: '10年期实际利率（US10Y_REAL）高位粘性',
          to: '长久期成长资产贴现率与企业再融资成本',
          channel: 'valuation_rates',
          mechanism: '虚构推演：分母端实际利率居高不下限制估值扩张上限，市场对远期盈利兑现周期的容忍度下降。',
          confidence: 'high',
          sourceIds: ['demo-source-global'],
        },
      ],
      threads: [
        {
          id: 'ai-capex-semiconductor-cycle',
          title: 'AI 估值泡沫检验与半导体全产业链资本开支追踪',
          domain: 'industry_supply_chain',
          status: 'escalating',
          hypothesis: '检验纳指与芯片回调究竟是 IPO 抽水引发的阶段性估值消化，还是云巨头削减 CapEx 导致的算力周期见顶。',
          latestEvidence: '演示数据：SOXX 随纳指波动，但 TLT 与 HYG 尚未出现系统性失序信号。',
          falsificationTriggers: '跟踪云大厂季度资本开支指引、台积电 CoWoS 排产利用率，以及 US_HY_OAS 是否突破 4.0%。',
          watchSymbols: ['NVDA', 'TSM', 'SOXX', 'QQQ'],
          watchQueries: [{ region: 'Global', query: 'TSMC CoWoS HBM Nvidia hyperscaler capex guidance' }],
          sourceIds: ['demo-source-us', 'kb-demo-bubble'],
        },
        {
          id: 'us-fiscal-real-rate-anchor',
          title: '美国财政赤字滚续与长端实际利率约束',
          domain: 'monetary_fiscal',
          status: 'monitoring',
          hypothesis: '长债供给与通胀粘性使实际利率难以快速回落，持续压制高杠杆部门与长久期估值。',
          latestEvidence: '演示数据：10Y 名义与实际收益率处于近月区间偏高位置。',
          falsificationTriggers: '观察美债标售倍数、核心通胀斜率及美联储资产负债表政策表态。',
          watchSymbols: ['TLT', 'HYG'],
          watchQueries: [{ region: 'US', query: 'US Treasury auction term premium real yield' }],
          sourceIds: ['demo-source-global'],
        },
      ],
      charts: [
        {
          title: '演示｜半导体、纳指100与长债信用相对走势',
          question: '芯片与科技波动期间，美债与高收益债如何表现？',
          kind: 'indexed',
          symbols: ['SOXX', 'QQQ', 'TLT', 'HYG'],
          invert: [],
          context: 'US10Y_REAL',
          days: 30,
          takeaway: '虚构情景展示同基日相对表现与实际利率独立背景轴。',
          caveat: '演示数据随机生成，不代表真实市场相关性或投资建议。',
        },
        {
          title: '演示｜美债名义、短端与实际利率结构',
          question: '曲线斜率与实际利率中枢如何演化？',
          kind: 'levels',
          symbols: ['US10Y', 'US2Y', 'US10Y_REAL', 'US_HY_OAS'],
          invert: [],
          context: null,
          days: 30,
          takeaway: '同为百分比口径的利率与信用利差序列可直接对比绝对水平。',
          caveat: '全部读数仅为离线演示样本。',
        },
      ],
      outlook:
        '演示展望：未来一周重点跟踪科技龙头财报资本开支指引与长端美债标售情况。若算力上下游排产稳健且信用利差受控，科技回调更偏估值消化；若高收益债利差与波动率同步跳升，则需警惕跨资产去杠杆传染。',
      forecasts: [
        {
          symbol: 'SOXX',
          direction: 'range',
          thresholdPct: 4,
          confidence: 0.62,
          thesis: '演示：估值消化压力与算力硬件既有订单支撑相互拉锯。',
          invalidation: '云大厂意外下调资本开支指引或实际利率再度急升。',
        },
      ],
      risks: ['演示材料不构成任何真实市场信号。', '单一资本市场事件不能脱离信用利差与实体订单孤立外推。'],
      memory: '演示累计记忆：持续检验 AI 资本开支周期、美债实际利率约束与日元套息流动性三条主线。',
      calibrationNotes: [],
      heldReviews: [],
    };
    store.saveSnapshot(snapshot);
    store.publish(draft, snapshot);
  }
  const previous = store.latest('hourly')!;
  const id = 'demo-daily';
  const snapshot: Snapshot = {
    ...previous.snapshot,
    id,
    kind: 'daily',
    history: store.history('daily', now),
    evaluations: [
      {
        id: 'demo-evaluation',
        reportId: previous.id,
        symbol: 'SOXX',
        direction: 'range',
        confidence: 0.62,
        thresholdPct: 4,
        thesis: '演示：估值消化与硬件订单支撑拉锯。',
        invalidation: '资本开支指引下调。',
        issuedAt: now,
        dueAt: now + WEEK,
        baseline: 218,
        observed: 218,
        observedAt: now,
        changePct: 0,
        status: 'pending',
        brier: null,
        reason: '演示：尚未满七天观察期，不提前结算评分',
      },
    ],
  };
  store.saveSnapshot(snapshot);
  store.publish(
    {
      ...previous,
      snapshotId: id,
      title: '演示每日校准｜区分未到期观察与到期四维归因',
      summary: '演示校准：未满七天的预测仅展示过程偏离度，满七天后按同口径基线结算 Brier 分数并执行四象限归因。',
      forecasts: [],
      calibrationNotes: [
        '未满七天的预测不提前计入命中率或 Brier 评分。',
        '校准结论仅指导后续主观概率与阈值设定，历史简报与基线永久冻结不可篡改。',
      ],
    },
    snapshot,
  );
  return store;
}
