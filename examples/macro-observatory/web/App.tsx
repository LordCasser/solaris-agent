import { lazy, Suspense, useEffect, useRef, useState, type FormEvent, type ReactNode } from 'react';
import { ArrowClockwise, ArrowUpRight, Moon, SignOut, Sun } from '@phosphor-icons/react';
import type { HeldInformation, Kind, MarketSnapshot, Quote, Report, ReportSummary } from '../src/macro/types';
import { HeldInformationFeed, HeldReviewPanel } from './components/held-information';
import { Card } from './components/ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from './components/ui/table';

const ReportCharts = lazy(() =>
  import('./components/report-charts').then((module) => ({ default: module.ReportCharts })),
);
const MarketTrends = lazy(() =>
  import('./components/report-charts').then((module) => ({ default: module.MarketTrends })),
);
type Status = {
  timezone: string;
  mode: 'demo' | 'live';
  jobs: { kind: Kind; status: string; nextAt?: number; lastStatus?: string; reason?: string; checkedAt?:number; publication?:'published'|'skipped'|'rejected'|'held';skipReason?:string;publicationError?:string }[];
  market?:{closed:boolean;reason:string;nextOpenAt:number|null;pendingInformation:number};
  publicationErrors: string[];
  knowledge?: { enabled: boolean; documentCount: number };
};
type Latest = { hourly: Report | null; daily: Report | null;market:MarketSnapshot|null;heldInformation:HeldInformation[] };
type Archive = { items: ReportSummary[]; next: number | null };
const timezone = 'Asia/Shanghai';
function date(value: number, onlyDate = false) {
  return Number.isFinite(value)
    ? new Intl.DateTimeFormat('zh-CN', {
        timeZone: timezone,
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        ...(onlyDate ? {} : { hour: '2-digit', minute: '2-digit', hour12: false }),
      }).format(value)
    : '未提供时间';
}
function number(value: number, digits = 2) {
  return value.toLocaleString('zh-CN', {
    maximumFractionDigits: digits,
    minimumFractionDigits: digits,
  });
}
function pct(value: number | null) {
  return value === null ? '—' : `${value > 0 ? '+' : ''}${number(value)}%`;
}
function provider(quote: Quote) {
  return (
    quote.sourceName ??
    (quote.instrument.startsWith('FMP:')
      ? 'FMP'
      : quote.sourceUrl.includes('yahoo')
        ? 'Yahoo Finance'
        : '来源参考报价')
  );
}
function unit(quote: Quote) {
  return quote.unit ?? (quote.currency === 'points' ? '指数点' : quote.currency);
}
function errorText(error: unknown) {
  return error instanceof Error ? error.message : '无法获取数据，请重试。';
}
type ApiCall = { method?: 'GET' | 'POST'; body?: unknown; signal?: AbortSignal };
async function api<T>(path: string, token: string, call: ApiCall = {}): Promise<T> {
  const method = call.method ?? 'GET';
  const response = await fetch(path, {
    method,
    headers: {
      ...(token ? { authorization: `Bearer ${token}` } : {}),
      ...(method === 'POST' ? { 'content-type': 'application/json' } : {}),
    },
    ...(method === 'POST' ? { body: JSON.stringify(call.body ?? {}) } : {}),
    signal: AbortSignal.any([AbortSignal.timeout(20000), ...(call.signal ? [call.signal] : [])]),
  });
  if (!response.ok) throw new Error(await failureText(response));
  return response.json();
}
async function failureText(response: Response) {
  const code = await errorCode(response);
  if (code === 'unauthorized' || response.status === 401) return '访问令牌无效，请重新登录。';
  if (code === 'not-found' || response.status === 404) return '未找到对应数据。';
  if (code === 'unknown-field' || code === 'invalid-value' || response.status === 422)
    return '请求条件无效，请调整后重试。';
  return `数据请求失败（${response.status}）。`;
}
async function errorCode(response: Response) {
  try {
    const payload: unknown = await response.json();
    if (!payload || typeof payload !== 'object' || !('error' in payload)) return;
    const error = payload.error;
    if (!error || typeof error !== 'object' || !('code' in error)) return;
    return typeof error.code === 'string' ? error.code : undefined;
  } catch {
    return;
  }
}
function Panel({ children, className = '' }: { children: ReactNode; className?: string }) {
  return <Card className={`research-card ${className}`}>{children}</Card>;
}
function Brand() {
  return (
    <span className="brand">
      <span className="brand-symbol">S</span>
      <strong>Solaris</strong>
      <span className="brand-divider" />
      <span>宏观研究</span>
    </span>
  );
}
function Theme({ dark, toggle }: { dark: boolean; toggle: () => void }) {
  return (
    <button
      className="icon-button"
      onClick={toggle}
      aria-label={dark ? '切换浅色主题' : '切换深色主题'}
    >
      {dark ? <Sun size={18} /> : <Moon size={18} />}
    </button>
  );
}

export default function App() {
  const [access, setAccess] = useState<{ token: string } | null>(null);
  const [dark, setDark] = useState(() => {
    try {
      const stored = localStorage.getItem('solaris-theme');
      return stored ? stored === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
    } catch {
      return false;
    }
  });
  useEffect(() => {
    document.documentElement.classList.toggle('dark', dark);
    try {
      localStorage.setItem('solaris-theme', dark ? 'dark' : 'light');
    } catch {}
  }, [dark]);
  const theme = { dark, toggle: () => setDark((value) => !value) };
  return access ? (
    <Workspace token={access.token} theme={theme} logout={() => setAccess(null)} />
  ) : (
    <Login connect={(token) => setAccess({ token })} theme={theme} />
  );
}
function Login({
  connect,
  theme,
}: {
  connect: (token: string) => void;
  theme: { dark: boolean; toggle: () => void };
}) {
  const [token, setToken] = useState(''),
    [error, setError] = useState(''),
    [busy, setBusy] = useState(false),
    [demo, setDemo] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    void fetch('/healthz', { signal: controller.signal })
      .then((r) => r.json())
      .then((r) => setDemo(r.mode === 'demo'))
      .catch(() => {});
    return () => controller.abort();
  }, []);
  async function submit(event: FormEvent) {
    event.preventDefault();
    setBusy(true);
    setError('');
    try {
      await api('/api/status', token.trim());
      connect(token.trim());
    } catch (error) {
      setError(errorText(error));
    } finally {
      setBusy(false);
    }
  }
  return (
    <div className="login-page">
      <header>
        <Brand />
        <Theme {...theme} />
      </header>
      <main className="login-main">
        <Panel>
          <h1>连接研究工作台</h1>
          <p className="muted">全球宏观简报与跨资产分析</p>
          <form onSubmit={submit}>
            <label htmlFor="access-token">访问令牌</label>
            <input
              id="access-token"
              name="token"
              type="password"
              autoComplete="off"
              required={!demo}
              value={token}
              onChange={(e) => setToken(e.target.value)}
              placeholder={demo ? '演示环境可留空' : '输入服务端访问令牌'}
            />
            <p className="field-note">仅在当前页面内存中保存。</p>
            {error && (
              <p role="alert" className="error-text">
                {error}
              </p>
            )}
            <button className="button primary" disabled={busy}>
              {busy ? '正在连接…' : demo ? '查看演示' : '进入工作台'}
            </button>
          </form>
        </Panel>
      </main>
    </div>
  );
}

function Workspace({
  token,
  theme,
  logout,
}: {
  token: string;
  theme: { dark: boolean; toggle: () => void };
  logout: () => void;
}) {
  const [tab, setTab] = useState<'research' | 'archive'>('research'),
    [status, setStatus] = useState<Status | null>(null),
    [latest, setLatest] = useState<Latest>({ hourly: null, daily: null,market:null,heldInformation:[] });
  const [selected, setSelected] = useState<Report | null>(null),
    [error, setError] = useState(''),
    [busy, setBusy] = useState(true),
    [refresh, setRefresh] = useState(0);
  const opening = useRef<AbortController | null>(null);
  useEffect(() => () => opening.current?.abort(), []);
  useEffect(() => {
    const controller = new AbortController();
    async function load() {
      try {
        const [s, l] = await Promise.all([
          api<Status>('/api/status', token, { signal: controller.signal }),
          api<Latest>('/api/latest', token, { signal: controller.signal }),
        ]);
        if (!controller.signal.aborted) {
          setStatus(s);
          setLatest(l);
          setError('');
        }
      } catch (error) {
        if (!controller.signal.aborted) setError(errorText(error));
      } finally {
        if (!controller.signal.aborted) setBusy(false);
      }
    }
    void load();
    const timer = setInterval(() => void load(), 60000);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, [token, refresh]);
  async function open(id: string) {
    opening.current?.abort();
    const controller = new AbortController();
    opening.current = controller;
    try {
      const report = await api<Report>('/api/reports/lookups', token, {
        method: 'POST',
        body: { id },
        signal: controller.signal,
      });
      if (!controller.signal.aborted) {
        setSelected(report);
        setTab('research');
        window.scrollTo({ top: 0 });
      }
    } catch (error) {
      if (!controller.signal.aborted) setError(errorText(error));
    }
  }
  const report = selected ?? latest.hourly,
    hourly = status?.jobs.find((job) => job.kind === 'hourly');
  const working = status?.jobs.some((job) => job.status === 'working');
  return (
    <div className="workbench">
      <a className="skip-link" href="#research-content">
        跳到正文
      </a>
      <header className="app-header">
        <Brand />
        <nav aria-label="工作台导航">
          <button
            aria-current={tab === 'research' ? 'page' : undefined}
            onClick={() => setTab('research')}
          >
            简报与分析
          </button>
          <button
            aria-current={tab === 'archive' ? 'page' : undefined}
            onClick={() => setTab('archive')}
          >
            历史简报
          </button>
        </nav>
        <div className="header-actions">
          <button
            className="icon-button"
            aria-label="刷新简报"
            onClick={() => setRefresh((value) => value + 1)}
          >
            <ArrowClockwise size={18} />
          </button>
          <Theme {...theme} />
          <button className="icon-button" aria-label="退出工作台" onClick={logout}>
            <SignOut size={18} />
          </button>
        </div>
      </header>
      <main id="research-content" className="research-content">
        <div className="workspace-heading">
          <div>
            <h1>{tab === 'archive' ? '历史简报' : '宏观分析工作台'}</h1>
            <p className="muted">
              {tab === 'archive'
                ? '查看当时保留的证据、判断和专属图表。'
                : '当前简报与证据聚焦 · 持续更新的跨市场趋势'}
            </p>
          </div>
          <div className="service-state">
            <span className={`status-dot ${error ? 'error' : ''}`} />
            {status?.mode === 'demo' ? '演示环境' : status?.market?.closed ? '休市 · 仅监测留档' : working ? '本轮研究中' : '定时研究运行中'}
            <span className="muted">北京时间</span>
          </div>
        </div>
        {error && (
          <div role="alert" className="notice error-text">
            {error}
            <button className="text-button" onClick={() => setRefresh((value) => value + 1)}>
              重试
            </button>
          </div>
        )}
        {status?.mode === 'demo' && <div className="notice">演示数据为虚构材料。</div>}
        {!!status?.publicationErrors.length && (
          <div role="alert" className="notice error-text">
            {status.jobs.filter(job=>job.publication==='rejected').map(job=>`${job.kind==='hourly'?'小时简报':'每日校准'}未通过归档校验${job.publicationError?.startsWith('invalid-chart-')?'（图表方案不符合数据规则）':job.publicationError?.startsWith('unknown-citation')?'（引用未匹配本轮证据）':''}。`).join('') || '本轮结果归档异常。'}继续显示最近的有效结果。
          </div>
        )}
        {status?.market?.closed && (
          <div role="status" className="notice">
            {status.market.reason}：暂停新增预测及简报发布，仅留档有影响的信息（待分析 {status.market.pendingInformation} 条）。{status.market.nextOpenAt ? `交易周预计 ${date(status.market.nextOpenAt)} 恢复，随后一轮复核留档信息。` : ''}
          </div>
        )}
        {hourly?.publication==='skipped' && !status?.market?.closed && (
          <div role="status" className="notice" title={hourly.skipReason}>
            {hourly.checkedAt ? `${date(hourly.checkedAt)} 检查完成 · ` : ''}本轮未新增简报，沿用最近有效判断。整体趋势和报价按最新采集结果展示。
          </div>
        )}
        {tab==='research'&&!selected&&!busy&&<HeldInformationFeed items={latest.heldInformation??[]} formatDate={date} />}
        {selected && (
          <div className="notice archive-notice">
            <span>归档 · {date(selected.publishedAt)} · 图表与数据固定在当时快照</span>
            <button className="text-button" onClick={() => setSelected(null)}>
              返回最新简报
            </button>
          </div>
        )}
        {tab === 'archive' ? (
          <ArchiveView token={token} open={open} refresh={refresh} />
        ) : busy ? (
          <Panel>
            <p className="empty" role="status">
              正在读取简报…
            </p>
          </Panel>
        ) : report ? (
          <>
            <div className="brief-layout">
              <Panel className="brief-card">
                <div className="section-heading">
                  <h2>{report.kind === 'hourly' ? '宏观简报' : '每日校准'}</h2>
                  <time>{date(report.publishedAt)}</time>
                </div>
                <h3 className="brief-title">{report.title}</h3>
                <p className="regime">{report.regime}</p>
                <p className="brief-body">{report.summary}</p>
                <div className="brief-meta">
                  <span>
                    {report.snapshot.sources.length} 条来源 · {report.snapshot.quotes.length} 项报价
                    · 已回顾 {report.snapshot.history.total} 份简报
                  </span>
                  <a href="#brief-evidence">简报证据</a>
                </div>
              </Panel>
              <Panel className="outlook-card">
                <h2>{report.kind === 'daily' ? '判断校准' : '未来七天'}</h2>
                <p className="outlook-text">{report.outlook}</p>
                {report.kind === 'daily' ? (
                  <Calibration report={report} />
                ) : (
                  <Forecasts report={report} />
                )}
              </Panel>
            </div>
            <div className="analysis-heading">
              <h2>简报聚焦</h2>
              <span className="muted">
                与本篇简报一同留存 · 数据采集于 {date(report.snapshot.collectedAt)}
              </span>
            </div>
            <Suspense
              fallback={
                <Panel>
                  <p className="empty" role="status">
                    正在载入分析图表…
                  </p>
                </Panel>
              }
            >
              <ReportCharts report={report} />
            </Suspense>
            <HeldReviewPanel report={report} formatDate={date} />
            {selected && <Quotes snapshot={report.snapshot} archived />}
            <Evidence report={report} />
            {report.kind === 'hourly' && latest.daily && (
              <details className="review-details">
                <summary>最近每日校准 · {date(latest.daily.publishedAt)}</summary>
                <p>{latest.daily.summary}</p>
                <Calibration report={latest.daily} />
              </details>
            )}
          </>
        ) : (
          <Panel>
            <p className="empty">首份研究正在生成。完成后自动显示。</p>
          </Panel>
        )}
        {tab==='research'&&!selected&&!busy&&(
          <section className="market-overview" aria-labelledby="market-overview-title">
            <div className="analysis-heading">
              <h2 id="market-overview-title">整体趋势</h2>
              <span className="muted">{latest.market ? `最近采集 ${date(latest.market.collectedAt)} · 各市场观测时间见图下来源` : '等待市场观测'}</span>
            </div>
            <p className="market-overview-note">固定观察股市、黄金与商品、主要汇率。使用近30日内已有观测；各序列按自身发布时间更新，缺失日期不补值。</p>
            {latest.market ? <>
              <Suspense fallback={<Panel><p className="empty" role="status">正在载入整体趋势…</p></Panel>}>
                <MarketTrends snapshot={latest.market} />
              </Suspense>
              <Quotes snapshot={latest.market} />
            </> : <Panel><p className="empty">尚未取得可用行情。取得观测后自动显示。</p></Panel>}
          </section>
        )}
        <footer className="workspace-footer">
          <span>
            Solaris · 每小时研究 / 每日校准{hourly?.nextAt ? ` · 下轮 ${date(hourly.nextAt)}` : ''}
          </span>
          <span>
            {status?.knowledge?.enabled ? `知识库 ${status.knowledge.documentCount} 篇` : ''}
          </span>
        </footer>
      </main>
    </div>
  );
}

function Forecasts({ report }: { report: Report }) {
  return (
    <div className="forecasts">
      {report.forecasts.length ? (
        <>
          <div className="forecast-head">
            <span>七天阈值事件</span>
            <span>模型概率</span>
          </div>
          {report.forecasts.map((f) => {
            const quote = report.snapshot.quotes.find((q) => q.symbol === f.symbol);
            const event =
              f.direction === 'range'
                ? `绝对变动 < ${f.thresholdPct}%`
                : `${f.direction === 'up' ? '上涨' : '下跌'} ≥ ${f.thresholdPct}%`;
            return (
              <div className="forecast-row" key={f.symbol}>
                <div>
                  <strong>{quote?.name ?? f.symbol}</strong>
                  <span>{event}</span>
                </div>
                <div className="probability">
                  <span>{Math.round(f.confidence * 100)}%</span>
                  <div className="probability-track">
                    <i style={{ width: `${f.confidence * 100}%` }} />
                  </div>
                </div>
              </div>
            );
          })}
          <p className="small-note">
            基线为本次报价，七天后核验。到期 {date(report.publishedAt + 7 * 86400000)}。
          </p>
          <details className="forecast-details">
            <summary>依据与失效条件</summary>
            {report.forecasts.map((f) => (
              <div key={f.symbol}>
                <strong>
                  {report.snapshot.quotes.find((q) => q.symbol === f.symbol)?.name ?? f.symbol}
                </strong>
                <p>{f.thesis}</p>
                <p className="muted">失效条件：{f.invalidation}</p>
              </div>
            ))}
          </details>
        </>
      ) : (
        <p className="small-note">本轮未给出有充分证据的量化预测。</p>
      )}
    </div>
  );
}
function Calibration({ report }: { report: Report }) {
  const values = report.snapshot.evaluations,
    scored = values.filter((value) => value.status === 'hit' || value.status === 'miss');
  return (
    <div className="calibration">
      <p className="calibration-meta">
        已到期核验 {scored.length} 项 · 观察中{' '}
        {values.filter((value) => value.status === 'pending').length} 项
        {scored.length
          ? ` · Brier ${number(scored.reduce((n, v) => n + (v.brier ?? 0), 0) / scored.length, 3)}`
          : ''}
      </p>
      <ul>
        {report.calibrationNotes.map((note, index) => (
          <li key={index}>{note}</li>
        ))}
      </ul>
    </div>
  );
}
function Quotes({ snapshot,archived=false }: { snapshot:MarketSnapshot;archived?:boolean }) {
  return (
    <Panel className="quotes-card">
      <div className="section-heading" id="data-sources">
        <h2>{archived?'简报留存报价':'市场报价与来源'}</h2>
        <span className="muted">采集于 {date(snapshot.collectedAt)} · 报价时间为北京时间</span>
      </div>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>品种</TableHead>
            <TableHead className="align-right">参考报价</TableHead>
            <TableHead className="align-right">日变动</TableHead>
            <TableHead>报价时间</TableHead>
            <TableHead>来源 / 性质</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {snapshot.quotes.map((q) => (
            <TableRow key={q.symbol}>
              <TableCell>
                <strong>{q.name}</strong>
                <small>{q.symbol}</small>
              </TableCell>
              <TableCell className="align-right numeric">
                {number(q.price, q.group === 'fx' ? 4 : q.symbol === 'HG=F' ? 4 : 2)}
                <small>{unit(q)}</small>
              </TableCell>
              <TableCell
                className={`align-right numeric ${q.changePct !== null ? (q.changePct >= 0 ? 'positive' : 'negative') : 'muted'}`}
              >
                {pct(q.changePct)}
              </TableCell>
              <TableCell className="quote-time">
                {date(q.asOf)}
                {q.status === 'stale' && <small className="negative">陈旧观测</small>}
              </TableCell>
              <TableCell>
                <a href={q.sourceUrl} target="_blank" rel="noreferrer">
                  {provider(q)}
                  <ArrowUpRight size={12} />
                </a>
                <small>
                  {q.marketType === 'cfd'
                    ? 'CFD连续参考 · 合约月未知'
                    : q.marketType === 'futures'
                      ? '期货参考序列'
                      : '参考行情'}
                </small>
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {(snapshot.indicators?.length ?? 0) > 0 && (
        <p className="small-note">
          图表另使用 {snapshot.indicators!.map((value) => value.name).join('、')}
          。各图注明实际使用日期和原始来源。
        </p>
      )}
      {!!snapshot.gaps.length && (
        <details className="data-gaps">
          <summary>数据覆盖与缺口（{snapshot.gaps.length}）</summary>
          <ul>
            {snapshot.gaps.map((gap, index) => (
              <li key={index}>{gap}</li>
            ))}
          </ul>
        </details>
      )}
    </Panel>
  );
}
function References({ report, ids }: { report: Report; ids: string[] }) {
  return (
    <span className="references">
      {ids.map((id) => {
        const source = report.snapshot.sources.find((s) => s.id === id);
        const knowledge = report.snapshot.knowledge?.find((s) => s.id === id);
        return source ? (
          <a href={source.url} target="_blank" rel="noreferrer" key={id} title={source.title}>
            [{report.snapshot.sources.indexOf(source) + 1}]
          </a>
        ) : knowledge ? (
          <span title={knowledge.title} key={id}>
            [知识库]
          </span>
        ) : null;
      })}
    </span>
  );
}
function Evidence({ report }: { report: Report }) {
  return (
    <Panel className="evidence-card">
      <details id="brief-evidence">
        <summary className="evidence-summary">
          <h2>政策证据与传导依据</h2>
          <span className="muted">
            {report.snapshot.sources.length} 条来源 / {report.snapshot.knowledge?.length ?? 0}{' '}
            篇参考知识
          </span>
        </summary>
        <div className="evidence-content">
          <h3>传导机制</h3>
          {report.transmission.map((item, index) => (
            <article key={index}>
              <h4>
                {item.from} → {item.to}
              </h4>
              <p>
                {item.mechanism} <References report={report} ids={item.sourceIds} />
              </p>
            </article>
          ))}
          <h3>政策进展</h3>
          {report.developments.map((item, index) => (
            <article key={index}>
              <h4>
                {item.region} · {item.headline}
              </h4>
              <p>
                {item.detail} <References report={report} ids={item.sourceIds} />
              </p>
            </article>
          ))}
          {report.risks.length > 0 && (
            <>
              <h3>风险与反证</h3>
              <ul>
                {report.risks.map((risk, index) => (
                  <li key={index}>{risk}</li>
                ))}
              </ul>
            </>
          )}
          <h3>来源</h3>
          <ol>
            {report.snapshot.sources.map((source) => (
              <li key={source.id}>
                <a href={source.url} rel="noreferrer" target="_blank">
                  {source.title}
                </a>
                <small>
                  {source.publishedAt ? date(Date.parse(source.publishedAt)) : '发布时间未提供'}
                </small>
              </li>
            ))}
          </ol>
          {!!report.snapshot.knowledge?.length && (
            <>
              <h3>知识库参考</h3>
              {report.snapshot.knowledge.map((item) => (
                <details className="knowledge-document" key={item.id}>
                  <summary>{item.title}</summary>
                  <p>{item.excerpt}</p>
                  <small>{item.path}</small>
                </details>
              ))}
            </>
          )}
        </div>
      </details>
    </Panel>
  );
}
function ArchiveView({
  token,
  open,
  refresh,
}: {
  token: string;
  open: (id: string) => Promise<void>;
  refresh: number;
}) {
  const [day, setDay] = useState(''),
    [kind, setKind] = useState<Kind>('hourly'),
    [before, setBefore] = useState<number | null>(null),
    [data, setData] = useState<Archive>({ items: [], next: null }),
    [error, setError] = useState(''),
    [busy, setBusy] = useState(false);
  useEffect(() => {
    setBefore(null);
    setData({ items: [], next: null });
  }, [day, kind]);
  useEffect(() => {
    const controller = new AbortController();
    setBusy(true);
    setError('');
    api<Archive>('/api/reports/queries', token, {
      method: 'POST',
      body: { kind, limit: 20, ...(day ? { day } : {}), ...(before !== null ? { before } : {}) },
      signal: controller.signal,
    })
      .then((result) => {
        if (!controller.signal.aborted)
          setData((previous) =>
            before
              ? {
                  items: [
                    ...previous.items.filter(
                      (item) => !result.items.some((next) => next.id === item.id),
                    ),
                    ...result.items,
                  ],
                  next: result.next,
                }
              : result,
          );
      })
      .catch((error) => {
        if (!controller.signal.aborted) setError(errorText(error));
      })
      .finally(() => {
        if (!controller.signal.aborted) setBusy(false);
      });
    return () => controller.abort();
  }, [day, kind, before, token, refresh]);
  return (
    <Panel>
      <div className="archive-toolbar">
        <div className="segmented">
          <button aria-pressed={kind === 'hourly'} onClick={() => setKind('hourly')}>
            小时简报
          </button>
          <button aria-pressed={kind === 'daily'} onClick={() => setKind('daily')}>
            每日校准
          </button>
        </div>
        <label>
          日期
          <input type="date" value={day} onChange={(event) => setDay(event.target.value)} />
        </label>
        {day && (
          <button className="text-button" onClick={() => setDay('')}>
            全部日期
          </button>
        )}
      </div>
      {error && (
        <p role="alert" className="error-text">
          {error}
        </p>
      )}
      <div className="archive-list">
        {data.items.map((item) => (
          <button className="archive-row" key={item.id} onClick={() => void open(item.id)}>
            <time>{date(item.publishedAt)}</time>
            <div>
              <h2>{item.title}</h2>
              <p>{item.summary}</p>
            </div>
            <ArrowUpRight size={18} />
          </button>
        ))}
      </div>
      {!data.items.length && <p className="empty">{busy ? '读取中…' : '暂无符合条件的简报。'}</p>}
      {data.next && (
        <button className="button load-more" disabled={busy} onClick={() => setBefore(data.next)}>
          {busy ? '载入中…' : '更早简报'}
        </button>
      )}
    </Panel>
  );
}
