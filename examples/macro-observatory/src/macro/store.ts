import { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';
import type {
  Draft,
  Evaluation,
  HeldInformation,
  History,
  Information,
  Kind,
  KnowledgeDocument,
  MarketSnapshot,
  Quote,
  Report,
  ReportSummary,
  Snapshot,
  Source,
  TrackingThread,
} from './types.js';
import { DAY, HOUR, WEEK } from './types.js';
import { validateEvidence, validateInformation } from './report.js';
import { assessChanges, canonicalSourceUrl } from './changes.js';

const SCHEMA_VERSION = 2;
const visible = 'id NOT IN (SELECT report_id FROM report_duplicates)';
const LEGACY_TABLES = ['report_duplicates', 'held_information', 'verdicts', 'reports', 'snapshots'] as const;

export class MacroStore {
  readonly db: DatabaseSync;

  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec('PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=OFF;');
    const versionRow = this.db.prepare('PRAGMA user_version').get() as { user_version?: number } | undefined;
    const currentVersion = Number(versionRow?.user_version ?? 0);
    if (currentVersion < SCHEMA_VERSION) {
      const existing = new Set(
        this.db
          .prepare("SELECT name FROM sqlite_master WHERE type='table'")
          .all()
          .map(row => String(row.name)),
      );
      const hasLegacyData = LEGACY_TABLES.some(table => existing.has(table));
      this.db.exec('BEGIN IMMEDIATE');
      try {
        if (hasLegacyData) {
          this.db.exec('DROP INDEX IF EXISTS reports_time;');
          for (const table of LEGACY_TABLES) {
            if (existing.has(table) && !existing.has(`${table}_v1_backup`)) {
              this.db.exec(`ALTER TABLE ${table} RENAME TO ${table}_v1_backup;`);
            } else if (existing.has(table)) {
              this.db.exec(`DROP TABLE ${table};`);
            }
          }
        }
        this.createSchema();
        this.db.exec(`PRAGMA user_version=${SCHEMA_VERSION};`);
        this.db.exec('COMMIT');
      } catch (error) {
        this.db.exec('ROLLBACK');
        throw error;
      }
    } else {
      this.createSchema();
    }
    this.db.exec('PRAGMA foreign_keys=ON;');
  }

  private createSchema() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS reports(
        seq INTEGER PRIMARY KEY,
        id TEXT UNIQUE NOT NULL,
        kind TEXT NOT NULL,
        at INTEGER NOT NULL,
        body TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS reports_time ON reports(at);
      CREATE TABLE IF NOT EXISTS verdicts(id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS report_duplicates(
        report_id TEXT PRIMARY KEY REFERENCES reports(id),
        retained_id TEXT NOT NULL REFERENCES reports(id),
        reason TEXT NOT NULL,
        marked_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS held_information(
        id TEXT PRIMARY KEY,
        at INTEGER NOT NULL,
        body TEXT NOT NULL,
        report_id TEXT REFERENCES reports(id)
      );
      CREATE TABLE IF NOT EXISTS tracking_threads(
        id TEXT PRIMARY KEY,
        status TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        body TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS tracking_threads_status ON tracking_threads(status, updated_at DESC);
    `);
  }

  close() {
    this.db.close();
  }

  snapshot(id: string): Snapshot | undefined {
    const row = this.db.prepare('SELECT body FROM snapshots WHERE id=?').get(id);
    return row ? JSON.parse(String(row.body)) : undefined;
  }

  latestMarket(): MarketSnapshot | undefined {
    const row = this.db
      .prepare(
        `SELECT body FROM snapshots
         WHERE json_extract(body,'$.market.closed') IS NOT 1
           AND (COALESCE(json_array_length(body,'$.quotes'),0)>0 OR COALESCE(json_array_length(body,'$.indicators'),0)>0)
         ORDER BY CAST(json_extract(body,'$.collectedAt') AS INTEGER) DESC LIMIT 1`,
      )
      .get();
    if (!row) return undefined;
    const snapshot = JSON.parse(String(row.body)) as Snapshot;
    const { id, collectedAt, timezone, quotes, indicators, gaps } = snapshot;
    return { id, collectedAt, timezone, quotes, indicators, gaps };
  }

  saveSnapshot(snapshot: Snapshot) {
    this.db.prepare('INSERT OR IGNORE INTO snapshots VALUES (?,?)').run(snapshot.id, JSON.stringify(snapshot));
    return this.snapshot(snapshot.id)!;
  }

  appendPursueEvidence(
    id: string,
    extra: {
      collectedAt?: number;
      sources?: Source[];
      quotes?: Quote[];
      knowledge?: KnowledgeDocument[];
      gaps?: string[];
    },
  ): {
    snapshot: Snapshot;
    addedSources: Source[];
    addedQuotes: Quote[];
    addedKnowledge: KnowledgeDocument[];
  } {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const current = this.snapshot(id);
      if (!current) throw new Error('missing-evidence-snapshot');
      const alreadyHeld = Boolean(
        this.db
          .prepare("SELECT 1 FROM held_information WHERE json_extract(body,'$.snapshotId')=? LIMIT 1")
          .get(id),
      );
      if (this.report(id) || alreadyHeld || current.market.closed) {
        this.db.exec('COMMIT');
        return { snapshot: current, addedSources: [], addedQuotes: [], addedKnowledge: [] };
      }
      const collectedAt =
        extra.collectedAt && Number.isFinite(extra.collectedAt)
          ? Math.max(current.collectedAt, extra.collectedAt)
          : current.collectedAt;
      const seenIds = new Set(current.sources.map(s => s.id));
      const seenUrls = new Set(current.sources.map(s => canonicalSourceUrl(s.url)));
      const addedSources: Source[] = [];
      for (const source of extra.sources ?? []) {
        if (current.sources.length + addedSources.length >= 64) break;
        const canonical = canonicalSourceUrl(source.url);
        if (seenIds.has(source.id) || seenUrls.has(canonical)) continue;
        seenIds.add(source.id);
        seenUrls.add(canonical);
        addedSources.push({ ...source, retrievedAt: Math.min(source.retrievedAt, collectedAt) });
      }
      const seenSymbols = new Set(current.quotes.map(q => q.symbol));
      const indicatorIds = new Set(current.indicators.map(item => item.id));
      const addedQuotes: Quote[] = [];
      for (const quote of extra.quotes ?? []) {
        if (current.quotes.length + addedQuotes.length >= 36) break;
        if (seenSymbols.has(quote.symbol) || indicatorIds.has(quote.symbol) || quote.asOf > collectedAt) continue;
        seenSymbols.add(quote.symbol);
        const series = quote.series.length
          ? quote.series.filter(p => p.at <= collectedAt)
          : [{ at: quote.asOf, close: quote.price }];
        addedQuotes.push({ ...quote, series });
      }
      const existingKnowledge = current.knowledge;
      const seenKb = new Set(existingKnowledge.map(k => k.id));
      const addedKnowledge: KnowledgeDocument[] = [];
      for (const doc of extra.knowledge ?? []) {
        if (existingKnowledge.length + addedKnowledge.length >= 14) break;
        if (seenKb.has(doc.id)) continue;
        seenKb.add(doc.id);
        addedKnowledge.push(doc);
      }
      const heldIds = current.changes.newsSourceIds.filter(item => item.startsWith('held-'));
      const gapSet = new Set(current.gaps);
      for (const gap of extra.gaps ?? []) {
        if (gapSet.size < 36) gapSet.add(gap);
      }
      const updated: Snapshot = {
        ...current,
        collectedAt,
        sources: [...current.sources, ...addedSources],
        quotes: [...current.quotes, ...addedQuotes],
        knowledge: [...existingKnowledge, ...addedKnowledge],
        gaps: [...gapSet],
      };
      const baseline = this.latest('hourly');
      updated.changes = assessChanges(updated, baseline);
      for (const heldId of heldIds) {
        if (!updated.changes.newsSourceIds.includes(heldId)) updated.changes.newsSourceIds.push(heldId);
      }
      this.db.prepare('UPDATE snapshots SET body=? WHERE id=?').run(JSON.stringify(updated), id);
      this.db.exec('COMMIT');
      return { snapshot: updated, addedSources, addedQuotes, addedKnowledge };
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }

  report(id: string): Report | undefined {
    const row = this.db.prepare('SELECT body FROM reports WHERE id=?').get(id);
    return row ? JSON.parse(String(row.body)) : undefined;
  }

  activeThreads(limit = 6): TrackingThread[] {
    return this.db
      .prepare(
        `SELECT body FROM tracking_threads
         WHERE status IN ('escalating','monitoring','cooling')
         ORDER BY CASE status WHEN 'escalating' THEN 0 WHEN 'monitoring' THEN 1 ELSE 2 END, updated_at DESC, id ASC
         LIMIT ?`,
      )
      .all(limit)
      .map(row => JSON.parse(String(row.body)) as TrackingThread);
  }

  listThreads(limit = 24): TrackingThread[] {
    return this.db
      .prepare(
        `SELECT body FROM tracking_threads
         ORDER BY CASE status WHEN 'escalating' THEN 0 WHEN 'monitoring' THEN 1 WHEN 'cooling' THEN 2 ELSE 3 END, updated_at DESC, id ASC
         LIMIT ?`,
      )
      .all(limit)
      .map(row => JSON.parse(String(row.body)) as TrackingThread);
  }

  heldInformation(): HeldInformation[] {
    return this.db
      .prepare('SELECT body FROM held_information WHERE report_id IS NULL ORDER BY at,id')
      .all()
      .map(row => JSON.parse(String(row.body)));
  }

  holdInformation(items: Information[], snapshot: Snapshot): number {
    validateInformation(items, snapshot);
    const candidates = new Set(
      snapshot.changes.baselineId
        ? [...snapshot.changes.newsSourceIds, ...snapshot.changes.unverifiedSourceIds]
        : snapshot.sources
            .filter(
              s =>
                !s.publishedAt ||
                (Date.parse(s.publishedAt) > snapshot.collectedAt - DAY &&
                  Date.parse(s.publishedAt) <= snapshot.collectedAt),
            )
            .map(s => s.id),
    );
    const sourceKey = (s: Snapshot['sources'][number]) => JSON.stringify([canonicalSourceUrl(s.url), s.publishedAt]);
    let count = 0;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const known = new Set(
        this.db
          .prepare('SELECT body FROM held_information')
          .all()
          .flatMap(row => (JSON.parse(String(row.body)) as HeldInformation).sources.map(sourceKey)),
      );
      for (const item of items) {
        if (!item.sourceIds.some(id => candidates.has(id))) continue;
        const sources = item.sourceIds.map(id => snapshot.sources.find(s => s.id === id)!);
        const keys = sources.map(sourceKey);
        if (keys.every(key => known.has(key))) continue;
        const id = `held-${createHash('sha256').update(JSON.stringify(keys.sort())).digest('hex').slice(0, 16)}`;
        const retained = sources.map(source => ({ ...source, id: `${id}-${source.id}` }));
        const held: HeldInformation = {
          ...item,
          id,
          snapshotId: snapshot.id,
          recordedAt: snapshot.collectedAt,
          sources: retained,
          sourceIds: retained.map(s => s.id),
        };
        const inserted = this.db
          .prepare('INSERT OR IGNORE INTO held_information VALUES (?,?,?,NULL)')
          .run(id, snapshot.collectedAt, JSON.stringify(held));
        count += Number(inserted.changes);
        keys.forEach(key => known.add(key));
      }
      this.db.exec('COMMIT');
      return count;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }

  latest(kind?: Kind): Report | undefined {
    const row = kind
      ? this.db
          .prepare(`SELECT body FROM reports WHERE kind=? AND ${visible} ORDER BY at DESC,seq DESC LIMIT 1`)
          .get(kind)
      : this.db.prepare(`SELECT body FROM reports WHERE ${visible} ORDER BY seq DESC LIMIT 1`).get();
    return row ? JSON.parse(String(row.body)) : undefined;
  }

  // Keep issued forecasts and their evidence immutable; only retire duplicate brief projections.
  markDuplicates(items: { id: string; retainedId: string; reason: string }[]) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const ids = new Set(items.map(item => item.id));
      if (ids.size !== items.length) throw new Error('invalid-duplicate-reports');
      for (const item of items) {
        const report = this.report(item.id);
        const retained = this.report(item.retainedId);
        const existing = this.db
          .prepare('SELECT retained_id FROM report_duplicates WHERE report_id=?')
          .get(item.id);
        if (
          !report ||
          !retained ||
          report.kind !== 'hourly' ||
          retained.kind !== 'hourly' ||
          ids.has(item.retainedId) ||
          !item.reason.trim() ||
          this.db
            .prepare('SELECT 1 FROM report_duplicates WHERE report_id=? OR retained_id=?')
            .get(item.retainedId, item.id) ||
          (existing && existing.retained_id !== item.retainedId)
        ) {
          throw new Error('invalid-duplicate-reports');
        }
        this.db
          .prepare('INSERT OR IGNORE INTO report_duplicates VALUES (?,?,?,?)')
          .run(item.id, item.retainedId, item.reason, Date.now());
      }
      this.db.exec('COMMIT');
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }

  history(kind: Kind, at: number): History {
    const total = Number(
      this.db.prepare(`SELECT COUNT(*) AS n FROM reports WHERE kind=? AND at<? AND ${visible}`).get(kind, at)!.n,
    );
    const rows = this.db
      .prepare(`SELECT body FROM reports WHERE kind=? AND at<? AND ${visible} ORDER BY at DESC LIMIT 48`)
      .all(kind, at);
    const reports: Report[] = rows.map(r => JSON.parse(String(r.body)));
    const previous = reports[0];
    const briefs: Report[] =
      kind === 'hourly'
        ? reports
        : this.db
            .prepare(`SELECT body FROM reports WHERE kind='hourly' AND at<? AND ${visible} ORDER BY at DESC LIMIT 48`)
            .all(at)
            .map(r => JSON.parse(String(r.body)));
    const calibration = this.latest('daily');
    return {
      total,
      previousId: previous?.id ?? null,
      memory: previous?.memory ?? '',
      briefMemory: briefs[0]?.memory ?? '',
      recent: briefs
        .filter(r => r.scheduledAt >= at - WEEK)
        .slice(0, 12)
        .reverse()
        .map(r => ({
          id: r.id,
          at: r.scheduledAt,
          title: r.title,
          regime: r.regime,
          summary: r.summary.slice(0, 280),
          outlook: r.outlook.slice(0, 320),
        })),
      calibration:
        calibration && calibration.scheduledAt < at
          ? {
              id: calibration.id,
              at: calibration.scheduledAt,
              summary: calibration.summary,
              notes: calibration.calibrationNotes,
            }
          : null,
    };
  }

  publish(draft: Draft, snapshot: Snapshot): Report {
    const existing = this.report(snapshot.id);
    if (existing) return existing;
    validateEvidence(draft, snapshot);
    const report: Report = {
      ...draft,
      id: snapshot.id,
      kind: snapshot.kind,
      scheduledAt: snapshot.scheduledAt,
      publishedAt: Date.now(),
      snapshot,
    };
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db
        .prepare('INSERT INTO reports(id,kind,at,body) VALUES (?,?,?,?)')
        .run(report.id, report.kind, report.scheduledAt, JSON.stringify(report));
      for (const thread of draft.threads) {
        const prevRow = this.db.prepare('SELECT body FROM tracking_threads WHERE id=?').get(thread.id);
        const prev = prevRow ? (JSON.parse(String(prevRow.body)) as TrackingThread) : undefined;
        const stored: TrackingThread = {
          ...thread,
          createdAt: prev?.createdAt ?? report.scheduledAt,
          updatedAt: report.scheduledAt,
          updateCount: (prev?.updateCount ?? 0) + 1,
          lastReportId: report.id,
        };
        this.db
          .prepare(
            `INSERT INTO tracking_threads(id,status,updated_at,body) VALUES (?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET status=excluded.status, updated_at=excluded.updated_at, body=excluded.body`,
          )
          .run(stored.id, stored.status, stored.updatedAt, JSON.stringify(stored));
      }
      if (snapshot.kind === 'hourly') {
        for (const review of draft.heldReviews) {
          if (review.reaction !== 'insufficient' && review.symbols.length) {
            this.db
              .prepare('UPDATE held_information SET report_id=? WHERE id=? AND report_id IS NULL')
              .run(report.id, review.informationId);
          }
        }
      }
      if (snapshot.kind === 'daily') {
        for (const e of snapshot.evaluations) {
          if (e.status !== 'pending') {
            this.db.prepare('INSERT OR IGNORE INTO verdicts VALUES (?,?)').run(e.id, JSON.stringify(e));
          }
        }
      }
      this.db.exec('COMMIT');
      return report;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }

  list(options: { kind?: Kind; before?: number; limit: number }) {
    const rows = this.db
      .prepare(`SELECT seq,body FROM reports WHERE seq<? AND (? IS NULL OR kind=?) AND ${visible} ORDER BY seq DESC LIMIT ?`)
      .all(options.before ?? Number.MAX_SAFE_INTEGER, options.kind ?? null, options.kind ?? null, options.limit + 1);
    const items: ReportSummary[] = rows.slice(0, options.limit).map(row => {
      const { id, kind, title, summary, regime, scheduledAt, publishedAt } = JSON.parse(String(row.body)) as Report;
      return { id, kind, title, summary, regime, scheduledAt, publishedAt };
    });
    return { items, next: rows.length > options.limit ? Number(rows[options.limit - 1].seq) : null };
  }

  listByDay(options: { kind?: Kind; before?: number; limit: number; day: string; timezone: string }) {
    const dateFormat = localDayFormatter(options.timezone);
    const rows = this.db
      .prepare(`SELECT seq,id,at,kind FROM reports WHERE seq<? AND (? IS NULL OR kind=?) AND ${visible} ORDER BY seq DESC`)
      .all(options.before ?? Number.MAX_SAFE_INTEGER, options.kind ?? null, options.kind ?? null)
      .filter(row => dateFormat.format(new Date(Number(row.at))) === options.day)
      .slice(0, options.limit + 1);
    const items: ReportSummary[] = rows.slice(0, options.limit).map(row => {
      const report = this.report(String(row.id))!;
      const { id, kind, title, summary, regime, scheduledAt, publishedAt } = report;
      return { id, kind, title, summary, regime, scheduledAt, publishedAt };
    });
    return { items, next: rows.length > options.limit ? Number(rows[options.limit - 1].seq) : null };
  }

  activity(options: { now: number; timezone: string; days: number }) {
    const dayFormat = localDayFormatter(options.timezone);
    const today = dayFormat.format(new Date(options.now));
    const firstDay = new Date(`${today}T00:00:00.000Z`);
    firstDay.setUTCDate(firstDay.getUTCDate() - (options.days - 1));
    const first = firstDay.toISOString().slice(0, 10);
    const rows = this.db
      .prepare(`SELECT kind,at FROM reports WHERE kind IN ('hourly','daily') AND at>=? AND at<=? AND ${visible}`)
      .all(options.now - options.days * DAY - 2 * HOUR, options.now);
    const counts = new Map<string, { hourly: number; daily: number }>();
    for (const row of rows) {
      const date = dayFormat.format(new Date(Number(row.at)));
      if (date < first || date > today) continue;
      const count = counts.get(date) ?? { hourly: 0, daily: 0 };
      if (row.kind === 'hourly') count.hourly++;
      else count.daily++;
      counts.set(date, count);
    }
    const days = [...counts.entries()]
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([date, count]) => ({ date, ...count }));
    return { days, total: days.reduce((sum, day) => sum + day.hourly + day.daily, 0) };
  }

  marketHistory(options: { symbol: string; days: number; now: number }) {
    const rows = this.db.prepare("SELECT body FROM reports WHERE kind='hourly' ORDER BY seq DESC").iterate();
    let canonical: { instrument: string; currency: string } | undefined;
    const cutoff = options.now - options.days * DAY;
    const points = new Map<number, number>();
    for (const row of rows) {
      const report = JSON.parse(String(row.body)) as Report;
      const quote = report.snapshot.quotes.find(item => item.symbol === options.symbol);
      if (!quote) continue;
      if (!canonical) canonical = { instrument: quote.instrument, currency: quote.currency };
      if (quote.instrument !== canonical.instrument || quote.currency !== canonical.currency) continue;
      const reportPoints = new Map<number, number>();
      for (const point of quote.series) {
        if (Number.isFinite(point.at) && Number.isFinite(point.close) && point.at >= cutoff && point.at <= options.now) {
          reportPoints.set(point.at, point.close);
        }
      }
      if (Number.isFinite(quote.asOf) && Number.isFinite(quote.price) && quote.asOf >= cutoff && quote.asOf <= options.now) {
        reportPoints.set(quote.asOf, quote.price);
      }
      for (const [at, close] of reportPoints) {
        if (!points.has(at)) points.set(at, close);
      }
    }
    if (!canonical) return undefined;
    return {
      symbol: options.symbol,
      ...canonical,
      points: [...points.entries()].sort(([a], [b]) => a - b).map(([at, close]) => ({ at, close })),
    };
  }

  evaluations(quotes: Quote[], at: number): Evaluation[] {
    const result: Evaluation[] = [];
    const rows = this.db.prepare("SELECT body FROM reports WHERE kind='hourly' AND at<? ORDER BY at").all(at);
    for (const row of rows) {
      const report = JSON.parse(String(row.body)) as Report;
      for (const [index, forecast] of report.forecasts.entries()) {
        const id = `${report.id}:${index}`;
        if (this.db.prepare('SELECT 1 FROM verdicts WHERE id=?').get(id)) continue;
        const baseline = report.snapshot.quotes.find(q => q.symbol === forecast.symbol)!;
        const quote = quotes.find(q => q.symbol === forecast.symbol);
        const dueAt = report.publishedAt + WEEK;
        let status: Evaluation['status'] = 'pending';
        let reason = '七天观察期尚未结束';
        let changePct: number | null = null;
        let brier: number | null = null;
        const usable =
          quote &&
          quote.instrument === baseline.instrument &&
          quote.currency === baseline.currency &&
          quote.asOf > baseline.asOf &&
          quote.asOf <= at &&
          quote.status !== 'stale';
        if (usable) changePct = (quote.price / baseline.price - 1) * 100;
        if (at >= dueAt) {
          if (usable && quote.asOf >= dueAt && quote.asOf <= dueAt + DAY) {
            const hit =
              forecast.direction === 'up'
                ? changePct! >= forecast.thresholdPct
                : forecast.direction === 'down'
                  ? changePct! <= -forecast.thresholdPct
                  : Math.abs(changePct!) < forecast.thresholdPct;
            status = hit ? 'hit' : 'miss';
            reason = '使用到期后 24 小时内取得的首个可用观测核验';
            brier = (forecast.confidence - Number(hit)) ** 2;
          } else if (at > dueAt + DAY) {
            status = 'unavailable';
            reason = '到期窗口缺少可比行情，未事后补造评分';
          } else {
            reason = '已到期，等待到期后的有效报价';
          }
        }
        result.push({
          id,
          reportId: report.id,
          symbol: forecast.symbol,
          direction: forecast.direction,
          confidence: forecast.confidence,
          thresholdPct: forecast.thresholdPct,
          thesis: forecast.thesis,
          invalidation: forecast.invalidation,
          issuedAt: report.publishedAt,
          dueAt,
          baseline: baseline.price,
          observed: usable ? quote.price : null,
          observedAt: usable ? quote.asOf : null,
          changePct,
          status,
          brier,
          reason,
        });
      }
    }
    return result;
  }
}

function localDayFormatter(timezone: string) {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: timezone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  });
}
