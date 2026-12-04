/** Usage statistics projected directly from persisted attempt records across session/conversation/purpose scopes. */
import { ServiceError } from '../errors/serviceError.js';
import type { UsageField } from '../llm/types.js';
import { usageFields } from '../llm/usage.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import { isJsonObject } from '../util/json.js';

const ATTEMPT_STATUSES: readonly string[] = ['pending', 'succeeded', 'failed', 'cancelled'];
const TOTALS: readonly UsageField[] = ['input', 'output'];
const SAMPLE: readonly UsageField[] = ['input', 'cacheRead'];

export type UsageQuery = {
  readonly conversationId?: string;
  readonly turnId?: string;
  readonly purpose?: string;
};

export type UsageMetric = {
  readonly observed: number | null;
  readonly reportedAttempts: number;
  readonly finalAttempts: number;
};

export type UsageTokens = {
  readonly input: UsageMetric;
  readonly output: UsageMetric;
  readonly cacheRead: UsageMetric;
  readonly cacheWrite: UsageMetric;
  readonly reasoning: UsageMetric;
  readonly total: number | null;
};

export type UsageCache = {
  readonly eligibleAttempts: number;
  readonly eligibleInputTokens: number;
  readonly hitTokens: number;
  readonly hitRate: number | null;
  readonly attemptCoverage: number | null;
  readonly inputCoverage: number | null;
  readonly nonReadInputTokens: number | null;
};

export type UsageTotals = {
  readonly attempts: number;
  readonly incompleteAttempts: number;
  readonly tokens: UsageTokens;
  readonly cache: UsageCache;
};

export type UsageModelGroup = { readonly model: string; readonly usage: UsageTotals };
export type UsagePurposeGroup = { readonly purpose: string; readonly usage: UsageTotals };
export type UsageConversationGroup = { readonly conversationId: string; readonly usage: UsageTotals };

export type UsageView = {
  readonly scope: UsageQuery;
  readonly snapshot: { readonly commitSeq: number };
  readonly totals: UsageTotals;
  readonly byModel: UsageModelGroup[];
  readonly byPurpose: UsagePurposeGroup[];
  readonly byConversation: UsageConversationGroup[];
};

type UsageRow = {
  readonly conversationId: string | null;
  readonly turnId: string | null;
  readonly model: string;
  readonly purpose: string;
  readonly values: ReadonlyMap<UsageField, number>;
  readonly final: ReadonlySet<UsageField>;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function add(values: readonly number[]): number {
  let sum = 0;
  for (const v of values) sum += v;
  if (!Number.isSafeInteger(sum) || sum < 0) throw new ServiceError('usage-overflow', 503);
  return sum;
}

function extractRows(records: ReadonlyMap<string, unknown>): UsageRow[] {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    // Aggregate across ALL physical branches (per usage-statistics/spec.md: rewind preserves actual spend) with 0 preads.
    const forms: Array<{
      id: string;
      requestRef: string;
      number: number;
      value: { status: string; digest: string };
      model: string;
      purpose: string;
      conversationId: string | null;
      turnId: string | null;
      values: ReadonlyMap<UsageField, number>;
      final: ReadonlySet<UsageField>;
    }> = [];

    for (const slot of metaView.allPhysicalAttempts()) {
      const m = slot.meta;
      if (m.malformed || m.number < 1 || !ATTEMPT_STATUSES.includes(m.status)) throw corrupt();
      const values = new Map<UsageField, number>();
      if (m.usage !== undefined) {
        for (const field of usageFields) {
          const v = m.usage[field];
          if (v === undefined) continue;
          if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) throw corrupt();
          values.set(field, v);
        }
      }
      const final = new Set<UsageField>();
      if (m.finalFields !== undefined) {
        for (const field of m.finalFields) {
          if (!usageFields.includes(field as UsageField) || !values.has(field as UsageField)) throw corrupt();
          final.add(field as UsageField);
        }
      }
      forms.push({
        id: m.key,
        requestRef: m.ref,
        number: m.number,
        value: { status: m.status, digest: slot.digest },
        model: m.model,
        purpose: m.purpose,
        conversationId: m.conversationId,
        turnId: m.turnId,
        values,
        final,
      });
    }

    return uniqueAttemptForms(forms).map(form => {
      if (form.model === '' || form.purpose === '') {
        // Fallback check if an attempt had no matching request record in a corrupted journal.
        const req = records.get(`request:${form.requestRef}`);
        if (!isJsonObject(req) || typeof req.model !== 'string' || typeof req.purpose !== 'string') throw corrupt();
        const conversationId = isJsonObject(req.owner) && typeof req.owner.conversationId === 'string'
          ? req.owner.conversationId
          : null;
        const turnId = isJsonObject(req.owner) && typeof req.owner.turnId === 'string'
          ? req.owner.turnId
          : null;
        return {
          conversationId,
          turnId,
          model: req.model,
          purpose: req.purpose,
          values: form.values,
          final: form.final,
        };
      }
      return {
        conversationId: form.conversationId,
        turnId: form.turnId,
        model: form.model,
        purpose: form.purpose,
        values: form.values,
        final: form.final,
      };
    });
  }

  const forms: Array<{
    id: string;
    requestRef: string;
    number: number;
    value: Record<string, unknown>;
    values: ReadonlyMap<UsageField, number>;
    final: ReadonlySet<UsageField>;
  }> = [];

  for (const key of records.keys()) {
    if (!key.startsWith(ATTEMPT_PREFIX)) continue;
    const raw = records.get(key);
    const identity = parseAttemptKey(key);
    if (identity === null || !isJsonObject(raw)) throw corrupt();
    if (!Number.isSafeInteger(raw.number) || (raw.number as number) < 1) throw corrupt();
    if (identity.number !== null && identity.number !== raw.number) throw corrupt();
    if (typeof raw.status !== 'string' || !ATTEMPT_STATUSES.includes(raw.status)) throw corrupt();

    const values = new Map<UsageField, number>();
    if (raw.usage !== undefined && raw.usage !== null) {
      if (!isJsonObject(raw.usage)) throw corrupt();
      for (const field of usageFields) {
        const v = raw.usage[field];
        if (v === undefined) continue;
        if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) throw corrupt();
        values.set(field, v);
      }
    }
    const final = new Set<UsageField>();
    if (raw.finalFields !== undefined && raw.finalFields !== null) {
      if (!Array.isArray(raw.finalFields)) throw corrupt();
      for (const field of raw.finalFields) {
        if (typeof field !== 'string' || !usageFields.includes(field as UsageField) || !values.has(field as UsageField)) {
          throw corrupt();
        }
        final.add(field as UsageField);
      }
    }
    forms.push({
      id: key,
      requestRef: identity.requestRef,
      number: raw.number as number,
      value: raw,
      values,
      final,
    });
  }

  return uniqueAttemptForms(forms).map(form => {
    const req = records.get(`request:${form.requestRef}`);
    if (!isJsonObject(req) || typeof req.model !== 'string' || typeof req.purpose !== 'string') throw corrupt();
    const conversationId = isJsonObject(req.owner) && typeof req.owner.conversationId === 'string'
      ? req.owner.conversationId
      : null;
    const turnId = isJsonObject(req.owner) && typeof req.owner.turnId === 'string'
      ? req.owner.turnId
      : null;
    return {
      conversationId,
      turnId,
      model: req.model,
      purpose: req.purpose,
      values: form.values,
      final: form.final,
    };
  });
}

function metricOf(rows: readonly UsageRow[], field: UsageField): UsageMetric {
  const reported: number[] = [];
  let finalAttempts = 0;
  for (const row of rows) {
    const v = row.values.get(field);
    if (v !== undefined) reported.push(v);
    if (row.final.has(field)) finalAttempts += 1;
  }
  return {
    observed: reported.length > 0 || rows.length === 0 ? add(reported) : null,
    reportedAttempts: reported.length,
    finalAttempts,
  };
}

function aggregate(rows: readonly UsageRow[]): UsageTotals {
  const incompleteAttempts = rows.filter(r => !TOTALS.every(f => r.final.has(f))).length;
  const input = metricOf(rows, 'input');
  const output = metricOf(rows, 'output');
  const cacheRead = metricOf(rows, 'cacheRead');
  const cacheWrite = metricOf(rows, 'cacheWrite');
  const reasoning = metricOf(rows, 'reasoning');
  const total = incompleteAttempts === 0 ? add([input.observed ?? 0, output.observed ?? 0]) : null;
  const eligible = rows.filter(r => SAMPLE.every(f => r.final.has(f)));
  const eligibleInputTokens = add(eligible.map(r => r.values.get('input') ?? 0));
  const hitTokens = add(eligible.map(r => r.values.get('cacheRead') ?? 0));
  const everyInput = input.finalAttempts === rows.length;
  const everyRead = cacheRead.finalAttempts === rows.length;
  return {
    attempts: rows.length,
    incompleteAttempts,
    tokens: { input, output, cacheRead, cacheWrite, reasoning, total },
    cache: {
      eligibleAttempts: eligible.length,
      eligibleInputTokens,
      hitTokens,
      hitRate: eligibleInputTokens === 0 ? null : hitTokens / eligibleInputTokens,
      attemptCoverage: rows.length === 0 ? null : eligible.length / rows.length,
      inputCoverage: everyInput && input.observed !== null && input.observed > 0 ? eligibleInputTokens / input.observed : null,
      nonReadInputTokens: everyInput && everyRead
        ? add(rows.map(r => (r.values.get('input') ?? 0) - (r.values.get('cacheRead') ?? 0)))
        : null,
    },
  };
}

/** Compute deterministic true Unicode scalar code-point ascending comparator (locale-independent,
 *  matching Python `str` and Rust UTF-8 byte order so e.g. `U+E000 < U+10000`). */
function compareCodePointAsc(a: string, b: string): number {
  let ia = 0;
  let ib = 0;
  while (ia < a.length && ib < b.length) {
    const ca = a.codePointAt(ia)!;
    const cb = b.codePointAt(ib)!;
    if (ca !== cb) return ca < cb ? -1 : 1;
    ia += ca > 0xffff ? 2 : 1;
    ib += cb > 0xffff ? 2 : 1;
  }
  return ia < a.length ? 1 : ib < b.length ? -1 : 0;
}

/** Independent confirmed lower-bound token accumulator for `maxSessionTokens` watermark protection:
 *  traverses ALL unique physical attempts across all branches and sums ONLY `finalFields`-confirmed
 *  `input` and `output` tokens (never reads `totals.tokens.total`; unconfirmed snapshots contribute `0`;
 *  throws `503 usage-overflow` if the running sum exceeds `Number.MAX_SAFE_INTEGER`). */
export function confirmedSessionTokensLowerBound(records: ReadonlyMap<string, unknown>): number {
  const rows = extractRows(records);
  const confirmed: number[] = [];
  for (const row of rows) {
    if (row.final.has('input')) {
      const v = row.values.get('input');
      if (v !== undefined) confirmed.push(v);
    }
    if (row.final.has('output')) {
      const v = row.values.get('output');
      if (v !== undefined) confirmed.push(v);
    }
  }
  return add(confirmed);
}

/** Compute observed cumulative session tokens (input + output across ALL attempts including sideband & compaction). */
export function cumulativeSessionTokens(records: ReadonlyMap<string, unknown>): number {
  const rows = extractRows(records);
  const terms: number[] = [];
  for (const row of rows) {
    const inp = row.values.get('input');
    const out = row.values.get('output');
    if (inp !== undefined) terms.push(inp);
    if (out !== undefined) terms.push(out);
  }
  return add(terms);
}

/** Project usage statistics over one fixed journal snapshot. */
export function projectUsageView(
  records: ReadonlyMap<string, unknown>,
  commitSeq: number,
  query: UsageQuery = {},
): UsageView {
  const rows = extractRows(records).filter(row => {
    if (query.conversationId !== undefined && row.conversationId !== query.conversationId) return false;
    if (query.turnId !== undefined && row.turnId !== query.turnId) return false;
    if (query.purpose !== undefined && row.purpose !== query.purpose) return false;
    return true;
  });

  const byModelMap = new Map<string, UsageRow[]>();
  const byPurposeMap = new Map<string, UsageRow[]>();
  const byConversationMap = new Map<string, UsageRow[]>();
  for (const row of rows) {
    const m = byModelMap.get(row.model) ?? [];
    m.push(row);
    byModelMap.set(row.model, m);
    const p = byPurposeMap.get(row.purpose) ?? [];
    p.push(row);
    byPurposeMap.set(row.purpose, p);
    if (row.conversationId !== null) {
      const c = byConversationMap.get(row.conversationId) ?? [];
      c.push(row);
      byConversationMap.set(row.conversationId, c);
    }
  }

  return {
    scope: { ...query },
    snapshot: { commitSeq },
    totals: aggregate(rows),
    byModel: [...byModelMap.entries()]
      .sort(([a], [b]) => compareCodePointAsc(a, b))
      .map(([model, group]) => ({ model, usage: aggregate(group) })),
    byPurpose: [...byPurposeMap.entries()]
      .sort(([a], [b]) => compareCodePointAsc(a, b))
      .map(([purpose, group]) => ({ purpose, usage: aggregate(group) })),
    byConversation: [...byConversationMap.entries()]
      .sort(([a], [b]) => compareCodePointAsc(a, b))
      .map(([conversationId, group]) => ({ conversationId, usage: aggregate(group) })),
  };
}
