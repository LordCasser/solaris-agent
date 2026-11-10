import * as React from 'react';
import { defineCatalog } from '@json-render/core';
import { createRenderer, schema } from '@json-render/react';
import { z } from 'zod';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Line,
  LineChart,
  ReferenceLine,
  Scatter,
  ScatterChart,
  Tooltip as RechartsTooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { prepareChart, prepareMarketTrends, type PreparedChart } from '../../src/macro/charts';
import type { ChartPlan, MarketSnapshot, Report } from '../../src/macro/types';
import { ChartContainer } from './ui/chart';
import { Card, CardContent, CardHeader, CardTitle } from './ui/card';

const planIndex = z.number().int().min(0).max(2);

// This catalog is the complete vocabulary accepted by the persisted chart spec.
// It deliberately has no actions: chart plans describe static evidence only.
const chartCatalog = defineCatalog(schema, {
  components: {
    ChartGrid: {
      props: z.object({}),
      slots: ['default'],
      description: 'Container for the report charts.',
    },
    IndexChart: {
      props: z.object({ planIndex }),
      description: 'Render one indexed time-series plan from the report.',
    },
    LevelsChart: {
      props: z.object({ planIndex }),
      description: 'Render one same-unit level time-series plan from the report.',
    },
    ScatterChart: {
      props: z.object({ planIndex }),
      description: 'Render one return scatter plan from the report.',
    },
    ChangeChart: {
      props: z.object({ planIndex }),
      description: 'Render one price-versus-previous-close change plan.',
    },
  },
  actions: {},
});

const ChartReportContext = React.createContext<Report | null>(null);

function planComponent(kind: ChartPlan['kind']) {
  switch (kind) {
    case 'indexed':
      return 'IndexChart';
    case 'levels':
      return 'LevelsChart';
    case 'scatter':
      return 'ScatterChart';
    case 'change':
      return 'ChangeChart';
    default:
      return 'IndexChart';
  }
}

function makeSpec(plans: ChartPlan[]) {
  const elements: Record<
    string,
    { type: string; props: Record<string, unknown>; children: string[] }
  > = {
    root: { type: 'ChartGrid', props: {}, children: [] },
  };
  plans.slice(0, 3).forEach((plan, planIndex) => {
    const key = `chart-${planIndex}`;
    elements.root!.children.push(key);
    elements[key] = { type: planComponent(plan.kind), props: { planIndex }, children: [] };
  });
  return { root: 'root', elements };
}

const dateNumber = (date: string) => Date.parse(`${date}T00:00:00.000Z`);
const utcDay = (value: unknown) => {
  const millis = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(millis)
    ? new Date(millis).toISOString().slice(0, 10)
    : String(value ?? '');
};
const formatNumber = (value: unknown, digits = 2) => {
  const numeric = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(numeric)
    ? new Intl.NumberFormat('zh-CN', { maximumFractionDigits: digits }).format(numeric)
    : '—';
};
type SeriesTimeMeta = { timePrecision?: 'date' | 'timestamp'; timeNote?: string };
function formatAsOf(item: { asOf: number } & SeriesTimeMeta): string {
  if (item.timePrecision === 'date') {
    return `${new Date(item.asOf).toISOString().slice(0, 10)}（日期）`;
  }
  const date = new Intl.DateTimeFormat('zh-CN', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  }).format(new Date(item.asOf));
  return `${date}（北京时间）`;
}

function safeHttpUrl(value: string): string | null {
  try {
    const parsed = new URL(value);
    return parsed.protocol === 'http:' || parsed.protocol === 'https:' ? parsed.toString() : null;
  } catch {
    return null;
  }
}

function Sources({
  series,
  context = false,
}: {
  series: PreparedChart['series'];
  context?: boolean;
}) {
  if (!series.length) return null;
  return (
    <ul className="chart-source-list">
      {series.map((item, index) => {
        const href = safeHttpUrl(item.sourceUrl);
        return (
          <li className="chart-source" key={`${item.id}-${index}`}>
            <span
              className="chart-source-dot"
              style={{ backgroundColor: context ? 'var(--chart-5)' : `var(--chart-${index + 1})` }}
              aria-hidden="true"
            />
            <span>{item.name}</span>
            <span>·</span>
            {href ? (
              <a href={href} target="_blank" rel="noreferrer">
                {item.sourceName}
              </a>
            ) : (
              <span>{item.sourceName}</span>
            )}
            <time dateTime={new Date(item.asOf).toISOString()} title={item.timeNote || undefined}>
              {formatAsOf(item)}
            </time>
          </li>
        );
      })}
    </ul>
  );
}

function BarSources({ bars }: { bars: PreparedChart['bars'] }) {
  return (
    <ul className="chart-source-list">
      {bars.map((item) => {
        const href = safeHttpUrl(item.sourceUrl);
        return (
          <li className="chart-source" key={item.id}>
            <span
              className="chart-source-dot"
              style={{ backgroundColor: item.value >= 0 ? 'var(--positive)' : 'var(--negative)' }}
              aria-hidden="true"
            />
            <span>{item.name}</span>
            <span>·</span>
            {href ? (
              <a href={href} target="_blank" rel="noreferrer">
                {item.sourceName}
              </a>
            ) : (
              <span>{item.sourceName}</span>
            )}
            <time dateTime={new Date(item.asOf).toISOString()}>{formatAsOf(item)}</time>
          </li>
        );
      })}
    </ul>
  );
}

type TooltipEntry = {
  dataKey?: string | number;
  value?: unknown;
  color?: string;
  payload?: Record<string, unknown>;
};
function ChartValueTooltip({
  active,
  payload,
  kind,
  series,
  context,
  contextUnit,
}: {
  active?: boolean;
  payload?: TooltipEntry[];
  kind: ChartPlan['kind'];
  series: PreparedChart['series'];
  context?: boolean;
  contextUnit?: string;
}) {
  if (!active || !payload?.length) return null;
  const date = payload[0]?.payload?.date;
  const scatter = kind === 'scatter' ? payload[0]?.payload : null;
  return (
    <div className="rounded-md border bg-background px-2.5 py-1.5 text-xs shadow-lg">
      {typeof date === 'string' && <div className="mb-1 font-medium">{date}</div>}
      {scatter && series.length === 2
        ? series.map((item, index) => {
            const value = scatter[index === 0 ? 'x' : 'y'];
            return (
              <div className="flex items-center gap-2" key={item.key}>
                <span
                  className="h-2 w-2 shrink-0 rounded-full"
                  style={{ backgroundColor: `var(--chart-${index + 1})` }}
                  aria-hidden="true"
                />
                <span>{item.name} 相邻观测变动</span>
                <span className="font-medium tabular-nums">{formatNumber(value)}%</span>
              </div>
            );
          })
        : payload.map((entry, index) => {
            const key = String(entry.dataKey ?? 's0');
            const item = context ? null : series.find((candidate) => candidate.key === key);
            const label = context
              ? '背景序列'
              : kind === 'change'
                ? String(entry.payload?.name ?? '变化')
                : (item?.name ?? '数值');
            const unit =
              kind === 'change' || kind === 'scatter'
                ? '%'
                : kind === 'indexed'
                  ? '指数'
                  : context
                    ? (contextUnit ?? '')
                    : (item?.unit ?? '');
            const value = `${formatNumber(entry.value)}${unit ? ` ${unit}` : ''}`;
            return (
              <div className="flex items-center gap-2" key={`${key}-${index}`}>
                <span
                  className="h-2 w-2 shrink-0 rounded-full"
                  style={{ backgroundColor: entry.color ?? 'var(--chart-1)' }}
                  aria-hidden="true"
                />
                <span>{label}</span>
                <span className="font-medium tabular-nums">{value}</span>
              </div>
            );
          })}
    </div>
  );
}

function CardFrame({
  chart,
  children,
}: {
  chart: Pick<PreparedChart, 'title' | 'question' | 'takeaway' | 'caveat'>;
  children: React.ReactNode;
}) {
  return (
    <Card className="analysis-card">
      <CardHeader>
        <CardTitle role="heading" aria-level={3}>
          {chart.title}
        </CardTitle>
        <p className="analysis-question">{chart.question}</p>
      </CardHeader>
      <CardContent>
        {children}
        <p className="analysis-caption">{chart.takeaway}</p>
        <p className="analysis-caveat">{chart.caveat}</p>
      </CardContent>
    </Card>
  );
}

function Insufficient({ plan, prepared }: { plan: ChartPlan; prepared: PreparedChart }) {
  let reason = '可用观测不足，无法绘制图表。';
  if (plan.kind === 'scatter')
    reason = `共同相邻观测仅 ${prepared.sampleCount} 组，至少需要 5 组。`;
  else if (plan.kind === 'change') reason = '当前价格或前收盘价不足，无法计算变化。';
  else reason = `共同日期点仅 ${prepared.count} 个，至少需要 2 个。`;
  return (
    <div className="chart-empty" role="status">
      {reason}
    </div>
  );
}

const lineConfig = {
  s0: { label: '序列 1', color: 'var(--chart-1)' },
  s1: { label: '序列 2', color: 'var(--chart-2)' },
  s2: { label: '序列 3', color: 'var(--chart-3)' },
  s3: { label: '序列 4', color: 'var(--chart-4)' },
  s4: { label: '序列 5', color: 'var(--chart-5)' },
};

function Legend({ series }: { series: PreparedChart['series'] }) {
  return (
    <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs" aria-label="图例">
      {series.map((item, index) => (
        <span className="inline-flex min-w-0 items-center gap-1.5" key={item.key}>
          <span
            className="h-2 w-2 shrink-0 rounded-full"
            style={{ backgroundColor: `var(--chart-${index + 1})` }}
            aria-hidden="true"
          />
          <span className="truncate">{item.name}</span>
        </span>
      ))}
    </div>
  );
}

function ContextPlot({ chart }: { chart: PreparedChart }) {
  const item = chart.contextSeries;
  if (!item || !chart.start || !chart.end) return null;
  if (chart.contextRows.length < 2)
    return (
      <p className="small-note">
        {item.name} 只有 {chart.contextRows.length} 个可用日期，暂不绘制趋势。
      </p>
    );
  const domain: [number, number] = [dateNumber(chart.start), dateNumber(chart.end)];
  return (
    <section className="analysis-context">
      <div className="text-xs text-muted-foreground">
        背景序列：{item.name}（{item.unit}）
      </div>
      <ChartContainer
        config={{ s0: { label: item.name, color: 'var(--chart-5)' } }}
        className="analysis-plot h-[110px] w-full min-w-0 aspect-auto"
        initialDimension={{ width: 375, height: 110 }}
      >
        <LineChart
          data={chart.contextRows.map((row) => ({ ...row, at: dateNumber(row.date) }))}
          margin={{ top: 8, right: 12, bottom: 4, left: 0 }}
        >
          <CartesianGrid vertical={false} />
          <XAxis
            dataKey="at"
            type="number"
            scale="time"
            domain={domain}
            tickFormatter={(value: number) => utcDay(value).slice(5)}
            tickLine={false}
            axisLine={false}
            minTickGap={24}
          />
          <YAxis
            domain={paddedDomain}
            width={54}
            tickLine={false}
            axisLine={false}
            tickFormatter={(value: number) => formatNumber(value, 1)}
          />
          <RechartsTooltip
            content={
              <ChartValueTooltip kind="levels" series={[]} context contextUnit={item.unit} />
            }
          />
          <Line
            type="linear"
            dataKey="value"
            name={item.name}
            stroke="var(--color-s0)"
            strokeWidth={1.5}
            dot={{ r: 1.5 }}
            isAnimationActive={false}
            connectNulls={false}
          />
        </LineChart>
      </ChartContainer>
      <Sources series={[item]} context />
    </section>
  );
}

function paddedDomain([min, max]: readonly [number, number]): [number, number] {
  const pad = Math.max((max - min) * 0.12, Math.abs(max) * 0.0005, 0.001);
  return [min - pad, max + pad];
}

function TimeSeriesPlot({ chart, indexed,connectObservations=false }: { chart: PreparedChart; indexed: boolean;connectObservations?:boolean }) {
  const data = chart.rows.map((row) => ({ ...row, at: dateNumber(row.date) }));
  const domain: [number, number] = [dateNumber(chart.start!), dateNumber(chart.end!)];
  const unit = indexed ? '指数（共同基日=100）' : (chart.series[0]?.unit ?? '');
  return (
    <>
      <Legend series={chart.series} />
      <ChartContainer
        config={lineConfig}
        className="analysis-plot h-[280px] w-full min-w-0 aspect-auto"
        initialDimension={{ width: 375, height: 280 }}
      >
        <LineChart data={data} margin={{ top: 12, right: 12, bottom: 8, left: 0 }}>
          <CartesianGrid vertical={false} />
          <XAxis
            dataKey="at"
            type="number"
            scale="time"
            domain={domain}
            tickFormatter={(value: number) => utcDay(value).slice(5)}
            tickLine={false}
            axisLine={false}
            minTickGap={24}
          />
          <YAxis
            domain={paddedDomain}
            width={54}
            tickLine={false}
            axisLine={false}
            tickFormatter={(value: number) => formatNumber(value, 1)}
          />
          <RechartsTooltip
            content={<ChartValueTooltip kind={chart.kind} series={chart.series} />}
          />
          {chart.series.map((item, index) => (
            <Line
              key={item.key}
              type="linear"
              dataKey={item.key}
              name={item.name}
              stroke={`var(--color-${item.key})`}
              strokeWidth={2}
              dot={connectObservations&&chart.rows.filter(row=>typeof row[item.key]==='number').length===1?{r:3}:false}
              activeDot={{ r: 3 }}
              isAnimationActive={false}
              connectNulls={connectObservations}
            />
          ))}
        </LineChart>
      </ChartContainer>
      <p className="text-xs text-muted-foreground">{unit} · {chart.start} — {chart.end}</p>
      <Sources series={chart.series} />
      <ContextPlot chart={chart} />
    </>
  );
}

function ScatterPlot({ chart }: { chart: PreparedChart }) {
  const [x, y] = chart.series;
  const config = {
    s0: { label: x?.name ?? '序列 1', color: 'var(--chart-1)' },
  };
  const data = chart.rows.map((row) => ({ ...row, x: row.x, y: row.y }));
  return (
    <>
      <ChartContainer
        config={config}
        className="analysis-plot h-[280px] w-full min-w-0 aspect-auto"
        initialDimension={{ width: 375, height: 280 }}
      >
        <ScatterChart margin={{ top: 12, right: 12, bottom: 24, left: 8 }}>
          <CartesianGrid />
          <ReferenceLine x={0} stroke="var(--border)" />
          <ReferenceLine y={0} stroke="var(--border)" />
          <XAxis
            type="number"
            domain={paddedDomain}
            dataKey="x"
            name={`${x?.name ?? '序列 1'} 相邻观测变动%`}
            tickFormatter={(value: number) => formatNumber(value, 1)}
            tickLine={false}
            axisLine={false}
            tick={{ fontSize: 10 }}
            label={{
              value: `${x?.name ?? '序列 1'} 相邻观测变动%`,
              position: 'insideBottom',
              offset: -16,
              fontSize: 10,
            }}
          />
          <YAxis
            type="number"
            dataKey="y"
            domain={paddedDomain}
            name={`${y?.name ?? '序列 2'} 相邻观测变动%`}
            tickFormatter={(value: number) => formatNumber(value, 1)}
            tickLine={false}
            axisLine={false}
            tick={{ fontSize: 10 }}
            width={56}
            label={{
              value: `${y?.name ?? '序列 2'} 相邻观测变动%`,
              angle: -90,
              position: 'insideLeft',
              fontSize: 10,
            }}
          />
          <RechartsTooltip content={<ChartValueTooltip kind="scatter" series={chart.series} />} />
          <Scatter
            name={x?.name ?? '相邻观测变动'}
            data={data}
            fill="var(--color-s0)"
            isAnimationActive={false}
          />
        </ScatterChart>
      </ChartContainer>
      <div className="chart-stat">
        {chart.correlation === null
          ? `样本 ${chart.sampleCount} 组；相关系数需至少 10 组有效样本。`
          : `样本 ${chart.sampleCount} 组；Pearson r=${formatNumber(chart.correlation, 2)}（相关不等于因果）。`}
      </div>
      <Sources series={chart.series} />
      <ContextPlot chart={chart} />
    </>
  );
}

function ChangePlot({ chart }: { chart: PreparedChart }) {
  const data = chart.bars.map((item) => ({ name: item.name, s0: item.value }));
  return (
    <>
      <ChartContainer
        config={{ s0: { label: '变化', color: 'var(--chart-1)' } }}
        className="analysis-plot h-[280px] w-full min-w-0 aspect-auto"
        initialDimension={{ width: 375, height: 280 }}
      >
        <BarChart data={data} layout="vertical" margin={{ top: 12, right: 20, bottom: 8, left: 6 }}>
          <CartesianGrid horizontal={false} />
          <XAxis
            type="number"
            dataKey="s0"
            tickFormatter={(value: number) => `${formatNumber(value, 1)}%`}
            tickLine={false}
            axisLine={false}
          />
          <YAxis
            type="category"
            dataKey="name"
            width={72}
            tickLine={false}
            axisLine={false}
            tick={{ fontSize: 11 }}
          />
          <ReferenceLine x={0} stroke="currentColor" />
          <RechartsTooltip content={<ChartValueTooltip kind="change" series={chart.series} />} />
          <Bar dataKey="s0" name="变化" radius={3} isAnimationActive={false}>
            {chart.bars.map((item) => (
              <Cell key={item.id} fill={item.value >= 0 ? 'var(--positive)' : 'var(--negative)'} />
            ))}
          </Bar>
        </BarChart>
      </ChartContainer>
      <p className="text-xs text-muted-foreground">变化百分比；正值与负值分别表示上涨与下跌</p>
      <BarSources bars={chart.bars} />
      <ContextPlot chart={chart} />
    </>
  );
}

function PreparedChartView({ planIndex: index }: { planIndex: number }) {
  const report = React.useContext(ChartReportContext);
  if (!report) throw new Error('missing-report-context');
  const plan = report.charts?.[index];
  if (!plan) throw new Error('missing-chart-plan');
  const chart = prepareChart(plan, report.snapshot);
  return (
    <CardFrame chart={chart}>
      {chart.status !== 'ready' ? (
        <Insufficient plan={plan} prepared={chart} />
      ) : (
        <>
          {chart.kind === 'indexed' && <TimeSeriesPlot chart={chart} indexed />}
          {chart.kind === 'levels' && <TimeSeriesPlot chart={chart} indexed={false} />}
          {chart.kind === 'scatter' && <ScatterPlot chart={chart} />}
          {chart.kind === 'change' && <ChangePlot chart={chart} />}
        </>
      )}
    </CardFrame>
  );
}

class ChartErrorBoundary extends React.Component<
  { title: string; children: React.ReactNode },
  { failed: boolean }
> {
  state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  render() {
    if (this.state.failed)
      return (
        <div className="chart-empty" role="status">
          “{this.props.title}”图表暂不可用。
        </div>
      );
    return this.props.children;
  }
}

function ChartAtIndex({ planIndex: index }: { planIndex: number }) {
  const report = React.useContext(ChartReportContext);
  const title = report?.charts?.[index]?.title ?? '图表';
  return (
    <ChartErrorBoundary title={title}>
      <PreparedChartView planIndex={index} />
    </ChartErrorBoundary>
  );
}

const ChartRenderer = createRenderer(chartCatalog, {
  ChartGrid: ({ children }) => <section className="analysis-grid">{children}</section>,
  IndexChart: ({ element }) => <ChartAtIndex planIndex={element.props.planIndex} />,
  LevelsChart: ({ element }) => <ChartAtIndex planIndex={element.props.planIndex} />,
  ScatterChart: ({ element }) => <ChartAtIndex planIndex={element.props.planIndex} />,
  ChangeChart: ({ element }) => <ChartAtIndex planIndex={element.props.planIndex} />,
});

export function ReportCharts({ report }: { report: Report }) {
  const plans = report.charts;
  if (!plans?.length) return <p className="chart-empty">该归档未保存图表方案</p>;
  const spec = makeSpec(plans);
  return (
    <ChartReportContext.Provider value={report}>
      <ChartRenderer key={report.id} spec={spec} />
    </ChartReportContext.Provider>
  );
}

export function MarketTrends({snapshot}:{snapshot:MarketSnapshot}) {
  const charts=prepareMarketTrends(snapshot);
  return <div className="market-trend-grid">
    {charts.map(chart=><ChartErrorBoundary key={`${snapshot.id}:${chart.title}`} title={chart.title}>
      <CardFrame chart={chart}>
        {chart.status==='ready' ? <TimeSeriesPlot chart={chart} indexed connectObservations /> :
          <p className="chart-empty" role="status">可比观测不足，尚不能绘制趋势。等待有效历史与共同基日。</p>}
      </CardFrame>
    </ChartErrorBoundary>)}
  </div>;
}
