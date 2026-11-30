export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;
export const WEEK = 7 * DAY;

export type Kind = 'hourly' | 'daily';

export const REGIONS = ['US', 'CN', 'EU', 'JP', 'UK', 'EM', 'Global'] as const;
export type Region = (typeof REGIONS)[number];

export const SOVEREIGN_REGIONS = ['US', 'CN', 'EU', 'JP', 'UK', 'EM'] as const;
export type SovereignRegion = (typeof SOVEREIGN_REGIONS)[number];

export const EVENT_DOMAINS = [
  'monetary_fiscal',
  'structural_economy',
  'capital_markets',
  'industry_supply_chain',
  'geopolitics_energy',
] as const;
export type EventDomain = (typeof EVENT_DOMAINS)[number];

export const TRANSMISSION_CHANNELS = [
  'liquidity_crowding',
  'valuation_rates',
  'capex_supply_chain',
  'credit_contagion',
  'fx_carry',
  'inflation_energy',
] as const;
export type TransmissionChannel = (typeof TRANSMISSION_CHANNELS)[number];

export const STRUCTURAL_PRESSURES = ['escalating', 'elevated', 'stable', 'easing'] as const;
export type StructuralPressure = (typeof STRUCTURAL_PRESSURES)[number];

export const THREAD_STATUSES = ['escalating', 'monitoring', 'cooling', 'resolved'] as const;
export type ThreadStatus = (typeof THREAD_STATUSES)[number];

export type Source = {
  id: string;
  region: Region;
  title: string;
  url: string;
  excerpt: string;
  publishedAt: string | null;
  retrievedAt: number;
};

export type KnowledgeDocument = {
  id: string;
  path: string;
  title: string;
  excerpt: string;
  modifiedAt: string;
};

export type Quote = {
  symbol: string;
  name: string;
  group: 'fx' | 'equity' | 'commodity';
  currency: string;
  instrument: string;
  price: number;
  previousClose: number | null;
  changePct: number | null;
  asOf: number;
  sourceUrl: string;
  status: 'reference' | 'stale';
  series: { at: number; close: number }[];
  sourceName?: string;
  unit?: string;
  marketType?: 'index' | 'fx' | 'futures' | 'cfd';
  timeZone?: string;
  timeNote?: string;
  watchedByThreadIds?: string[];
};

export type MacroIndicator = {
  id: string;
  name: string;
  unit: string;
  value: number;
  asOf: number;
  sourceName: string;
  sourceUrl: string;
  timePrecision?: 'date' | 'timestamp';
  timeNote?: string;
  series: { at: number; close: number }[];
};

export type ChartPlan = {
  title: string;
  question: string;
  kind: 'indexed' | 'levels' | 'scatter' | 'change';
  symbols: string[];
  invert: string[];
  context: string | null;
  days: 7 | 30;
  takeaway: string;
  caveat: string;
};

export type Forecast = {
  symbol: string;
  direction: 'up' | 'down' | 'range';
  thresholdPct: number;
  confidence: number;
  thesis: string;
  invalidation: string;
};

export type StructuralDiagnosis = {
  region: SovereignRegion;
  issue: string;
  interaction: string;
  pressure: StructuralPressure;
  sourceIds: string[];
};

export type Development = {
  region: Region;
  domain: EventDomain;
  headline: string;
  detail: string;
  sourceIds: string[];
};

export type TransmissionLink = {
  from: string;
  to: string;
  channel: TransmissionChannel;
  mechanism: string;
  confidence: 'low' | 'medium' | 'high';
  sourceIds: string[];
};

export type WatchQuery = {
  region: Region;
  query: string;
};

export type ThreadDraft = {
  id: string;
  title: string;
  domain: EventDomain;
  status: ThreadStatus;
  hypothesis: string;
  latestEvidence: string;
  falsificationTriggers: string;
  watchSymbols: string[];
  watchQueries: WatchQuery[];
  sourceIds: string[];
};

export type TrackingThread = ThreadDraft & {
  createdAt: number;
  updatedAt: number;
  updateCount: number;
  lastReportId: string;
};

export type HeldReview = {
  informationId: string;
  reaction: 'consistent' | 'not_observed' | 'insufficient';
  symbols: string[];
  analysis: string;
};

export type Draft = {
  snapshotId: string;
  title: string;
  summary: string;
  regime: string;
  structuralBackdrop: StructuralDiagnosis[];
  developments: Development[];
  transmission: TransmissionLink[];
  threads: ThreadDraft[];
  charts: ChartPlan[];
  outlook: string;
  forecasts: Forecast[];
  risks: string[];
  memory: string;
  calibrationNotes: string[];
  heldReviews: HeldReview[];
};

export type SkippedRound = { snapshotId: string; skipped: true; reason: string };
export type Information = Development;
export type HeldRound = { snapshotId: string; held: true; developments: Information[] };
export type HeldInformation = Information & {
  id: string;
  snapshotId: string;
  recordedAt: number;
  sources: Source[];
};
export type ReopeningObservation = {
  informationId: string;
  symbol: string;
  baselinePrice: number;
  baselineAt: number;
  changePct: number;
};
export type RoundOutput = Draft | SkippedRound | HeldRound;

export type Changes = {
  baselineId: string | null;
  since: number | null;
  newsSourceIds: string[];
  unverifiedSourceIds: string[];
  marketMoves: { id: string; changePct: number; thresholdPct: number }[];
};

export type Evaluation = {
  id: string;
  reportId: string;
  symbol: string;
  direction: Forecast['direction'];
  confidence: number;
  thresholdPct: number;
  thesis: string;
  invalidation: string;
  issuedAt: number;
  dueAt: number;
  baseline: number;
  observed: number | null;
  observedAt: number | null;
  changePct: number | null;
  status: 'pending' | 'hit' | 'miss' | 'unavailable';
  brier: number | null;
  reason: string;
};

export type History = {
  total: number;
  previousId: string | null;
  memory: string;
  briefMemory: string;
  recent: { id: string; at: number; title: string; regime: string; summary: string; outlook: string }[];
  calibration: { id: string; at: number; summary: string; notes: string[] } | null;
};

export type Snapshot = {
  id: string;
  kind: Kind;
  scheduledAt: number;
  collectedAt: number;
  day: string;
  timezone: string;
  sources: Source[];
  quotes: Quote[];
  indicators: MacroIndicator[];
  knowledge: KnowledgeDocument[];
  activeThreads: TrackingThread[];
  gaps: string[];
  history: History;
  evaluations: Evaluation[];
  changes: Changes;
  market: { closed: boolean; reason: string; nextOpenAt: number | null };
  heldInformation: HeldInformation[];
  reopeningObservations: ReopeningObservation[];
};

export type MarketSnapshot = Pick<
  Snapshot,
  'id' | 'collectedAt' | 'timezone' | 'quotes' | 'indicators' | 'gaps'
>;
export type Report = Draft & {
  id: string;
  kind: Kind;
  scheduledAt: number;
  publishedAt: number;
  snapshot: Snapshot;
};
export type ReportSummary = Pick<
  Report,
  'id' | 'kind' | 'title' | 'summary' | 'regime' | 'scheduledAt' | 'publishedAt'
>;
