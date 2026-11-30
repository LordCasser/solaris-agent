import { Ajv } from 'ajv';
import {
  EVENT_DOMAINS,
  REGIONS,
  SOVEREIGN_REGIONS,
  STRUCTURAL_PRESSURES,
  THREAD_STATUSES,
  TRANSMISSION_CHANNELS,
  type Draft,
  type Information,
  type RoundOutput,
  type Snapshot,
} from './types.js';
import { chartPlanSchema, validateCharts } from './charts.js';
import { validateHeldReviews } from './held-review.js';
import { skipReason } from './changes.js';

const str = (maxLength: number, minLength = 1) => ({ type: 'string', minLength, maxLength });
const list = (items: object, maxItems: number, minItems = 0) => ({
  type: 'array',
  items,
  maxItems,
  minItems,
});
const obj = (properties: Record<string, object>) => ({
  type: 'object',
  properties,
  required: Object.keys(properties),
  additionalProperties: false,
});

const symbolSchema = {
  type: 'string',
  minLength: 1,
  maxLength: 12,
  pattern: '^[A-Z^][A-Z0-9.^=-]{0,11}$',
};

const threadIdSchema = {
  type: 'string',
  minLength: 3,
  maxLength: 64,
  pattern: '^[a-z0-9]+(?:-[a-z0-9]+){1,7}$',
};

const developmentItemSchema = obj({
  region: { enum: [...REGIONS] },
  domain: { enum: [...EVENT_DOMAINS] },
  headline: str(160),
  detail: str(1200),
  sourceIds: list(str(100), 8, 1),
});

const structuralItemSchema = obj({
  region: { enum: [...SOVEREIGN_REGIONS] },
  issue: str(400),
  interaction: str(800),
  pressure: { enum: [...STRUCTURAL_PRESSURES] },
  sourceIds: list(str(100), 8, 1),
});

const transmissionItemSchema = obj({
  from: str(120),
  to: str(120),
  channel: { enum: [...TRANSMISSION_CHANNELS] },
  mechanism: str(900),
  confidence: { enum: ['low', 'medium', 'high'] },
  sourceIds: list(str(100), 8, 1),
});

const threadItemSchema = obj({
  id: threadIdSchema,
  title: str(120),
  domain: { enum: [...EVENT_DOMAINS] },
  status: { enum: [...THREAD_STATUSES] },
  hypothesis: str(600),
  latestEvidence: str(800),
  falsificationTriggers: str(600),
  watchSymbols: { ...list(symbolSchema, 6), uniqueItems: true },
  watchQueries: list(
    obj({
      region: { enum: [...REGIONS] },
      query: str(90, 2),
    }),
    2,
  ),
  sourceIds: list(str(100), 8, 1),
});

const reportProperties = {
  snapshotId: str(100),
  title: str(140),
  summary: str(1200),
  regime: str(120),
  structuralBackdrop: list(structuralItemSchema, 6, 1),
  developments: list(developmentItemSchema, 12, 1),
  transmission: list(transmissionItemSchema, 8),
  threads: list(threadItemSchema, 6, 1),
  charts: chartPlanSchema,
  outlook: str(1800),
  forecasts: list(
    obj({
      symbol: str(40),
      direction: { enum: ['up', 'down', 'range'] },
      thresholdPct: { type: 'number', exclusiveMinimum: 0, maximum: 25 },
      confidence: { type: 'number', minimum: 0, maximum: 1 },
      thesis: str(600),
      invalidation: str(600),
    }),
    8,
  ),
  risks: list(str(500), 8),
  memory: str(2400),
  calibrationNotes: list(str(700), 12),
  heldReviews: list(
    obj({
      informationId: str(100),
      reaction: { enum: ['consistent', 'not_observed', 'insufficient'] },
      symbols: { ...list(str(40), 5), uniqueItems: true },
      analysis: str(1000),
    }),
    12,
  ),
};

export const reportSchema = obj(reportProperties);
const validate = new Ajv({ strict: true }).compile(reportSchema);

export const skippedRoundSchema = obj({
  snapshotId: str(100),
  skipped: { const: true },
  reason: str(500),
});

export const heldRoundSchema = obj({
  snapshotId: str(100),
  held: { const: true },
  developments: list(developmentItemSchema, 6),
});

export const roundSchema = { anyOf: [reportSchema, skippedRoundSchema, heldRoundSchema] };
const validateRound = new Ajv({ strict: true }).compile(roundSchema);

function unwrapFence(text: string): unknown {
  return JSON.parse(text.trim().replace(/^```(?:json)?\s*\n([\s\S]*?)\n```$/, '$1'));
}

export function parseRoundOutput(text: string): RoundOutput {
  const value = unwrapFence(text);
  if (!validateRound(value)) {
    throw new Error(`invalid-macro-report: ${JSON.stringify(validateRound.errors)}`);
  }
  return value as RoundOutput;
}

export function parseDraft(text: string): Draft {
  const value = unwrapFence(text);
  if (!validate(value)) throw new Error('invalid-macro-report');
  return value as Draft;
}

// Publication, not model text, binds citations and numeric baselines to retained evidence.
export function validateInformation(items: Information[], snapshot: Snapshot) {
  const sources = new Set(snapshot.sources.map(s => s.id));
  for (const [index, item] of items.entries()) {
    for (const id of item.sourceIds) {
      if (!sources.has(id)) {
        throw new Error(`unknown-citation: developments[${index}].sourceIds contains ${JSON.stringify(id)}`);
      }
    }
  }
}

export function validateRoundEvidence(output: RoundOutput, snapshot: Snapshot): string | undefined {
  if (output.snapshotId !== snapshot.id) throw new Error('snapshot-mismatch');
  if (snapshot.market.closed) {
    if (!('held' in output)) throw new Error('invalid-held-round');
    validateInformation(output.developments, snapshot);
    return;
  }
  const reason = skipReason(output, snapshot);
  if (!reason) validateEvidence(output as Draft, snapshot);
  return reason;
}

export function validateEvidence(draft: Draft, snapshot: Snapshot) {
  if (draft.snapshotId !== snapshot.id) throw new Error('snapshot-mismatch');
  if (snapshot.market.closed) throw new Error('market-closed');
  const sources = new Set(snapshot.sources.map(s => s.id));
  const knowledge = new Set(snapshot.knowledge.map(document => document.id));
  const validAnalyticalCitation = (id: string) => sources.has(id) || knowledge.has(id);

  validateInformation(draft.developments, snapshot);

  const seenStructuralRegions = new Set<string>();
  for (const [index, item] of draft.structuralBackdrop.entries()) {
    if (seenStructuralRegions.has(item.region)) {
      throw new Error(`duplicate-structural-region: ${item.region}`);
    }
    seenStructuralRegions.add(item.region);
    for (const id of item.sourceIds) {
      if (!validAnalyticalCitation(id)) {
        throw new Error(
          `unknown-citation: structuralBackdrop[${index}].sourceIds contains ${JSON.stringify(id)}`,
        );
      }
    }
  }

  for (const [index, item] of draft.transmission.entries()) {
    for (const id of item.sourceIds) {
      if (!validAnalyticalCitation(id)) {
        throw new Error(`unknown-citation: transmission[${index}].sourceIds contains ${JSON.stringify(id)}`);
      }
    }
  }

  const seenThreadIds = new Set<string>();
  for (const [index, thread] of draft.threads.entries()) {
    if (seenThreadIds.has(thread.id)) {
      throw new Error(`duplicate-thread-id: ${thread.id}`);
    }
    seenThreadIds.add(thread.id);
    for (const id of thread.sourceIds) {
      if (!validAnalyticalCitation(id)) {
        throw new Error(`unknown-citation: threads[${index}].sourceIds contains ${JSON.stringify(id)}`);
      }
    }
  }

  const symbols = new Set<string>();
  for (const forecast of draft.forecasts) {
    const quote = snapshot.quotes.find(q => q.symbol === forecast.symbol);
    if (!quote || quote.status === 'stale' || symbols.has(forecast.symbol)) {
      throw new Error('invalid-forecast-baseline');
    }
    symbols.add(forecast.symbol);
  }
  if (snapshot.kind === 'daily' && draft.forecasts.length) {
    throw new Error('calibration-cannot-rewrite-forecasts');
  }
  validateHeldReviews(draft, snapshot);
  validateCharts(draft.charts, snapshot);
}
