import { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';
import type { Draft, Evaluation, HeldInformation, History, Information, Kind, MarketSnapshot, Quote, Report, ReportSummary, Snapshot } from './types.js';
import { DAY, HOUR, WEEK } from './types.js';
import { validateEvidence, validateInformation } from './report.js';
import { canonicalSourceUrl } from './changes.js';

const visible='id NOT IN (SELECT report_id FROM report_duplicates)';
export class MacroStore {
  readonly db:DatabaseSync;
  constructor(path:string) {
    this.db=new DatabaseSync(path);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS reports(seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, at INTEGER NOT NULL, body TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS reports_time ON reports(at);
      CREATE TABLE IF NOT EXISTS verdicts(id TEXT PRIMARY KEY, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS report_duplicates(
        report_id TEXT PRIMARY KEY REFERENCES reports(id), retained_id TEXT NOT NULL REFERENCES reports(id),
        reason TEXT NOT NULL, marked_at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS held_information(id TEXT PRIMARY KEY, at INTEGER NOT NULL, body TEXT NOT NULL, report_id TEXT REFERENCES reports(id));`);
  }
  close(){this.db.close();}
  snapshot(id:string):Snapshot|undefined {
    const row=this.db.prepare('SELECT body FROM snapshots WHERE id=?').get(id);
    return row?JSON.parse(String(row.body)):undefined;
  }
  latestMarket():MarketSnapshot|undefined {
    const row=this.db.prepare(`SELECT body FROM snapshots
      WHERE json_extract(body,'$.market.closed') IS NOT 1
        AND (COALESCE(json_array_length(body,'$.quotes'),0)>0 OR COALESCE(json_array_length(body,'$.indicators'),0)>0)
      ORDER BY CAST(json_extract(body,'$.collectedAt') AS INTEGER) DESC LIMIT 1`).get();
    if(!row)return undefined;
    const snapshot=JSON.parse(String(row.body)) as Snapshot;
    const {id,collectedAt,timezone,quotes,indicators,gaps}=snapshot;
    return {id,collectedAt,timezone,quotes,indicators,gaps};
  }
  saveSnapshot(snapshot:Snapshot) {
    this.db.prepare('INSERT OR IGNORE INTO snapshots VALUES (?,?)').run(snapshot.id,JSON.stringify(snapshot));
    return this.snapshot(snapshot.id)!;
  }
  report(id:string):Report|undefined {
    const row=this.db.prepare('SELECT body FROM reports WHERE id=?').get(id);
    return row?JSON.parse(String(row.body)):undefined;
  }
  heldInformation():HeldInformation[] {
    return this.db.prepare('SELECT body FROM held_information WHERE report_id IS NULL ORDER BY at,id').all().map(row=>JSON.parse(String(row.body)));
  }
  holdInformation(items:Information[],snapshot:Snapshot):number {
    validateInformation(items,snapshot);
    const candidates=new Set(snapshot.changes?.baselineId?[...snapshot.changes.newsSourceIds,...snapshot.changes.unverifiedSourceIds]:snapshot.sources.filter(s=>!s.publishedAt||Date.parse(s.publishedAt)>snapshot.collectedAt-DAY&&Date.parse(s.publishedAt)<=snapshot.collectedAt).map(s=>s.id));
    const sourceKey=(s:Snapshot['sources'][number])=>JSON.stringify([canonicalSourceUrl(s.url),s.publishedAt]);
    let count=0;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const known=new Set(this.db.prepare('SELECT body FROM held_information').all().flatMap(row=>(JSON.parse(String(row.body)) as HeldInformation).sources.map(sourceKey)));
      for(const item of items) {
        if(!item.sourceIds.some(id=>candidates.has(id)))continue;
        const sources=item.sourceIds.map(id=>snapshot.sources.find(s=>s.id===id)!);
        const keys=sources.map(sourceKey);
        if(keys.every(key=>known.has(key)))continue;
        const id=`held-${createHash('sha256').update(JSON.stringify(keys.sort())).digest('hex').slice(0,16)}`;
        const retained=sources.map(source=>({...source,id:`${id}-${source.id}`}));
        const held:HeldInformation={...item,id,snapshotId:snapshot.id,recordedAt:snapshot.collectedAt,sources:retained,sourceIds:retained.map(s=>s.id)};
        const inserted=this.db.prepare('INSERT OR IGNORE INTO held_information VALUES (?,?,?,NULL)').run(id,snapshot.collectedAt,JSON.stringify(held));
        count+=Number(inserted.changes);keys.forEach(key=>known.add(key));
      }
      this.db.exec('COMMIT');return count;
    }catch(error){this.db.exec('ROLLBACK');throw error;}
  }
  latest(kind?:Kind):Report|undefined {
    const row=kind?this.db.prepare(`SELECT body FROM reports WHERE kind=? AND ${visible} ORDER BY at DESC,seq DESC LIMIT 1`).get(kind):this.db.prepare(`SELECT body FROM reports WHERE ${visible} ORDER BY seq DESC LIMIT 1`).get();
    return row?JSON.parse(String(row.body)):undefined;
  }
  // Keep issued forecasts and their evidence immutable; only retire duplicate brief projections.
  markDuplicates(items:{id:string;retainedId:string;reason:string}[]) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const ids=new Set(items.map(item=>item.id));
      if(ids.size!==items.length)throw new Error('invalid-duplicate-reports');
      for(const item of items) {
        const report=this.report(item.id),retained=this.report(item.retainedId);
        const existing=this.db.prepare('SELECT retained_id FROM report_duplicates WHERE report_id=?').get(item.id);
        if(!report||!retained||report.kind!=='hourly'||retained.kind!=='hourly'||ids.has(item.retainedId)||!item.reason.trim()
          ||this.db.prepare('SELECT 1 FROM report_duplicates WHERE report_id=? OR retained_id=?').get(item.retainedId,item.id)
          ||existing&&existing.retained_id!==item.retainedId)throw new Error('invalid-duplicate-reports');
        this.db.prepare('INSERT OR IGNORE INTO report_duplicates VALUES (?,?,?,?)').run(item.id,item.retainedId,item.reason,Date.now());
      }
      this.db.exec('COMMIT');
    }catch(error){this.db.exec('ROLLBACK');throw error;}
  }
  history(kind:Kind,at:number):History {
    const total=Number(this.db.prepare(`SELECT COUNT(*) AS n FROM reports WHERE kind=? AND at<? AND ${visible}`).get(kind,at)!.n);
    const rows=this.db.prepare(`SELECT body FROM reports WHERE kind=? AND at<? AND ${visible} ORDER BY at DESC LIMIT 168`).all(kind,at);
    const reports:Report[]=rows.map(r=>JSON.parse(String(r.body)));
    const previous=reports[0];
    const briefs:Report[]=kind==='hourly'?reports:this.db.prepare(`SELECT body FROM reports WHERE kind='hourly' AND at<? AND ${visible} ORDER BY at DESC LIMIT 168`).all(at).map(r=>JSON.parse(String(r.body)));
    const calibration=this.latest('daily');
    return {total,previousId:previous?.id??null,memory:previous?.memory??'',briefMemory:briefs[0]?.memory??'',
      recent:briefs.filter(r=>r.scheduledAt>=at-WEEK).reverse().map(r=>({id:r.id,at:r.scheduledAt,title:r.title,summary:r.summary.slice(0,280),outlook:r.outlook.slice(0,350)})),
      calibration:calibration&&calibration.scheduledAt<at?{id:calibration.id,at:calibration.scheduledAt,summary:calibration.summary,notes:calibration.calibrationNotes}:null};
  }
  publish(draft:Draft,snapshot:Snapshot):Report {
    const existing=this.report(snapshot.id);if(existing)return existing;
    validateEvidence(draft,snapshot);
    const report:Report={...draft,id:snapshot.id,kind:snapshot.kind,scheduledAt:snapshot.scheduledAt,publishedAt:Date.now(),snapshot};
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db.prepare('INSERT INTO reports(id,kind,at,body) VALUES (?,?,?,?)').run(report.id,report.kind,report.scheduledAt,JSON.stringify(report));
      if(snapshot.kind==='hourly') {
        for(const review of draft.heldReviews??[])if(review.reaction!=='insufficient'&&review.symbols.length)this.db.prepare('UPDATE held_information SET report_id=? WHERE id=? AND report_id IS NULL').run(report.id,review.informationId);
      }
      if(snapshot.kind==='daily')for(const e of snapshot.evaluations)if(e.status!=='pending')this.db.prepare('INSERT OR IGNORE INTO verdicts VALUES (?,?)').run(e.id,JSON.stringify(e));
      this.db.exec('COMMIT');return report;
    }catch(error){this.db.exec('ROLLBACK');throw error;}
  }
  list(options:{kind?:Kind;before?:number;limit:number}) {
    const rows=this.db.prepare(`SELECT seq,body FROM reports WHERE seq<? AND (? IS NULL OR kind=?) AND ${visible} ORDER BY seq DESC LIMIT ?`).all(options.before??Number.MAX_SAFE_INTEGER,options.kind??null,options.kind??null,options.limit+1);
    const items:ReportSummary[]=rows.slice(0,options.limit).map(row=>{
      const {id,kind,title,summary,regime,scheduledAt,publishedAt}=JSON.parse(String(row.body)) as Report;
      return {id,kind,title,summary,regime,scheduledAt,publishedAt};
    });
    return {items,next:rows.length>options.limit?Number(rows[options.limit-1].seq):null};
  }
  listByDay(options:{kind?:Kind;before?:number;limit:number;day:string;timezone:string}) {
    // Filter lightweight index metadata first; only load report bodies that can be returned.
    const dateFormat=localDayFormatter(options.timezone);
    const rows=this.db.prepare(`SELECT seq,id,at,kind FROM reports WHERE seq<? AND (? IS NULL OR kind=?) AND ${visible} ORDER BY seq DESC`).all(
      options.before??Number.MAX_SAFE_INTEGER,options.kind??null,options.kind??null,
    ).filter(row=>dateFormat.format(new Date(Number(row.at)))===options.day).slice(0,options.limit+1);
    const items:ReportSummary[]=rows.slice(0,options.limit).map(row=>{
      const report=this.report(String(row.id))!;
      const {id,kind,title,summary,regime,scheduledAt,publishedAt}=report;
      return {id,kind,title,summary,regime,scheduledAt,publishedAt};
    });
    return {items,next:rows.length>options.limit?Number(rows[options.limit-1].seq):null};
  }
  activity(options:{now:number;timezone:string;days:number}) {
    const dayFormat=localDayFormatter(options.timezone),today=dayFormat.format(new Date(options.now));
    const firstDay=new Date(`${today}T00:00:00.000Z`);
    firstDay.setUTCDate(firstDay.getUTCDate()-(options.days-1));
    const first=firstDay.toISOString().slice(0,10);
    const rows=this.db.prepare(`SELECT kind,at FROM reports WHERE kind IN ('hourly','daily') AND at>=? AND at<=? AND ${visible}`).all(options.now-options.days*DAY-2*HOUR,options.now);
    const counts=new Map<string,{hourly:number;daily:number}>();
    for(const row of rows) {
      const date=dayFormat.format(new Date(Number(row.at)));
      if(date<first||date>today)continue;
      const count=counts.get(date)??{hourly:0,daily:0};
      if(row.kind==='hourly')count.hourly++;else count.daily++;
      counts.set(date,count);
    }
    const days=[...counts.entries()].sort(([a],[b])=>a.localeCompare(b)).map(([date,count])=>({date,...count}));
    return {days,total:days.reduce((sum,day)=>sum+day.hourly+day.daily,0)};
  }
  marketHistory(options:{symbol:string;days:number;now:number}) {
    // Retired briefs still carry genuine observations and forecast evidence.
    const rows=this.db.prepare("SELECT body FROM reports WHERE kind='hourly' ORDER BY seq DESC").iterate();
    let canonical:{instrument:string;currency:string}|undefined;
    const cutoff=options.now-options.days*DAY,points=new Map<number,number>();
    for(const row of rows) {
      const report=JSON.parse(String(row.body)) as Report;
      const quote=report.snapshot.quotes.find(item=>item.symbol===options.symbol);
      if(!quote)continue;
      if(!canonical)canonical={instrument:quote.instrument,currency:quote.currency};
      if(quote.instrument!==canonical.instrument||quote.currency!==canonical.currency)continue;
      const reportPoints=new Map<number,number>();
      for(const point of quote.series)if(Number.isFinite(point.at)&&Number.isFinite(point.close)&&point.at>=cutoff&&point.at<=options.now)reportPoints.set(point.at,point.close);
      if(Number.isFinite(quote.asOf)&&Number.isFinite(quote.price)&&quote.asOf>=cutoff&&quote.asOf<=options.now)reportPoints.set(quote.asOf,quote.price);
      // Rows are newest first, so the first published source for a timestamp wins.
      for(const [at,close] of reportPoints)if(!points.has(at))points.set(at,close);
    }
    if(!canonical)return undefined;
    return {symbol:options.symbol,...canonical,points:[...points.entries()].sort(([a],[b])=>a-b).map(([at,close])=>({at,close}))};
  }
  evaluations(quotes:Quote[],at:number):Evaluation[] {
    const result:Evaluation[]=[];
    // Include retired duplicate briefs: their already-issued forecasts and deadlines remain binding.
    // Settled forecasts are immutable. Overdue forecasts remain visible after long downtime.
    const rows=this.db.prepare("SELECT body FROM reports WHERE kind='hourly' AND at<? ORDER BY at").all(at);
    for(const row of rows) {
      const report=JSON.parse(String(row.body)) as Report;
      for(const [index,forecast] of report.forecasts.entries()) {
        const id=`${report.id}:${index}`;
        if(this.db.prepare('SELECT 1 FROM verdicts WHERE id=?').get(id))continue;
        const baseline=report.snapshot.quotes.find(q=>q.symbol===forecast.symbol)!;
        const quote=quotes.find(q=>q.symbol===forecast.symbol);
        const dueAt=report.publishedAt+WEEK;
        let status:Evaluation['status']='pending',reason='七天观察期尚未结束',changePct:number|null=null,brier:number|null=null;
        const usable=quote&&quote.instrument===baseline.instrument&&quote.currency===baseline.currency&&quote.asOf>baseline.asOf&&quote.asOf<=at&&quote.status!=='stale';
        if(usable)changePct=(quote.price/baseline.price-1)*100;
        if(at>=dueAt) {
          if(usable&&quote.asOf>=dueAt&&quote.asOf<=dueAt+DAY) {
            const hit=forecast.direction==='up'?changePct!>=forecast.thresholdPct:forecast.direction==='down'?changePct!<=-forecast.thresholdPct:Math.abs(changePct!)<forecast.thresholdPct;
            status=hit?'hit':'miss';reason='使用到期后 24 小时内取得的首个可用观测核验';brier=(forecast.confidence-Number(hit))**2;
          } else if(at>dueAt+DAY) {status='unavailable';reason='到期窗口缺少可比行情，未事后补造评分';}
          else reason='已到期，等待到期后的有效报价';
        }
        result.push({id,reportId:report.id,symbol:forecast.symbol,direction:forecast.direction,confidence:forecast.confidence,thresholdPct:forecast.thresholdPct,thesis:forecast.thesis,invalidation:forecast.invalidation,issuedAt:report.publishedAt,dueAt,baseline:baseline.price,observed:usable?quote.price:null,observedAt:usable?quote.asOf:null,changePct,status,brier,reason});
      }
    }
    return result;
  }
}

function localDayFormatter(timezone:string) {
  return new Intl.DateTimeFormat('en-CA',{timeZone:timezone,year:'numeric',month:'2-digit',day:'2-digit'});
}
