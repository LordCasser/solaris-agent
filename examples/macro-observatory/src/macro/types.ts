export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;
export const WEEK = 7 * DAY;
export type Kind = 'hourly' | 'daily';
export type Source = {id:string; region:string; title:string; url:string; excerpt:string; publishedAt:string|null; retrievedAt:number};
export type KnowledgeDocument = {id:string;path:string;title:string;excerpt:string;modifiedAt:string};
export type Quote = {
  symbol:string; name:string; group:'fx'|'equity'|'commodity'; currency:string; instrument:string;
  price:number; previousClose:number|null; changePct:number|null; asOf:number;
  sourceUrl:string; status:'reference'|'stale'; series:{at:number;close:number}[];
  sourceName?:string; unit?:string; marketType?:'index'|'fx'|'futures'|'cfd';timeZone?:string;timeNote?:string;
};
export type MacroIndicator = {id:string;name:string;unit:string;value:number;asOf:number;sourceName:string;sourceUrl:string;timePrecision?:'date'|'timestamp';timeNote?:string;series:{at:number;close:number}[]};
export type ChartPlan = {title:string;question:string;kind:'indexed'|'levels'|'scatter'|'change';symbols:string[];invert:string[];context:string|null;days:7|30;takeaway:string;caveat:string};
export type Forecast = {symbol:string; direction:'up'|'down'|'range'; thresholdPct:number; confidence:number; thesis:string; invalidation:string};
export type Draft = {
  snapshotId:string; title:string; summary:string; regime:string;
  developments:{region:string;headline:string;detail:string;sourceIds:string[]}[];
  transmission:{from:string;to:string;mechanism:string;confidence:'low'|'medium'|'high';sourceIds:string[]}[];
  outlook:string; forecasts:Forecast[]; risks:string[]; memory:string; calibrationNotes:string[];
  charts?:ChartPlan[];
  heldReviews?:HeldReview[];
};
export type SkippedRound = {snapshotId:string;skipped:true;reason:string};
export type Information = Draft['developments'][number];
export type HeldRound = {snapshotId:string;held:true;developments:Information[]};
export type HeldInformation = Information & {id:string;snapshotId:string;recordedAt:number;sources:Source[]};
export type HeldReview = {informationId:string;reaction:'consistent'|'not_observed'|'insufficient';symbols:string[];analysis:string};
export type ReopeningObservation = {informationId:string;symbol:string;baselinePrice:number;baselineAt:number;changePct:number};
export type RoundOutput = Draft | SkippedRound | HeldRound;
export type Changes = {
  baselineId:string|null;since:number|null;newsSourceIds:string[];unverifiedSourceIds:string[];
  marketMoves:{id:string;changePct:number;thresholdPct:number}[];
};
export type Evaluation = {
  id:string; reportId:string; symbol:string; direction:Forecast['direction']; confidence:number;
  issuedAt:number; dueAt:number; baseline:number; observed:number|null; observedAt:number|null;
  changePct:number|null; status:'pending'|'hit'|'miss'|'unavailable'; brier:number|null; reason:string;
  thresholdPct?:number; thesis?:string; invalidation?:string;
};
export type History = {
  total:number; previousId:string|null; memory:string;
  briefMemory?:string;
  recent:{id:string;at:number;title:string;summary:string;outlook:string}[];
  calibration:{id:string;at:number;summary:string;notes:string[]}|null;
};
export type Snapshot = {
  id:string;kind:Kind;scheduledAt:number;collectedAt:number;day:string;timezone:string;
  sources:Source[];quotes:Quote[];gaps:string[];history:History;evaluations:Evaluation[];
  knowledge?:KnowledgeDocument[];
  indicators?:MacroIndicator[];
  changes?:Changes;
  market?:{closed:boolean;reason:string;nextOpenAt:number|null};
  heldInformation?:HeldInformation[];
  reopeningObservations?:ReopeningObservation[];
};
export type MarketSnapshot = Pick<Snapshot,'id'|'collectedAt'|'timezone'|'quotes'|'indicators'|'gaps'>;
export type Report = Draft & {id:string;kind:Kind;scheduledAt:number;publishedAt:number;snapshot:Snapshot};
export type ReportSummary = Pick<Report,'id'|'kind'|'title'|'summary'|'regime'|'scheduledAt'|'publishedAt'>;
