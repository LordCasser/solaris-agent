import { createHash } from 'node:crypto';
import { readFile, readdir } from 'node:fs/promises';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createAgentServer, defineTool, type InputView } from 'solaris-agent';
import type { ProviderProtocol } from './protocol.js';
import { macroChannels } from './channels.js';
import { MacroStore } from './store.js';
import { validateRoundEvidence, validateInformation } from './report.js';
import { collectFinanceKnowledge } from './knowledge.js';
import { collectIndicators } from './indicators.js';
import { assessChanges } from './changes.js';
import { crossedMarketClosure, marketSession, type MarketClosure } from './market-session.js';
import { reopeningObservations } from './held-review.js';
import { collectEvidence, type Evidence } from './sources.js';
import { DAY, HOUR, type Draft, type Information, type Kind, type KnowledgeDocument, type RoundOutput, type Snapshot } from './types.js';

type MacroProvider = {id:string;type?:'chat-completions';baseUrl:string;auth:{scheme:'bearer'|'x-api-key';credentialRef:string};models:{id:string;wireModelId?:string;contextTokens:number;maxOutputTokens:number}[];outputLimitField?:'max_tokens'|'max_completion_tokens'};
type MacroSession = ReturnType<ReturnType<typeof createAgentServer>['createSession']>;
export type MacroOptions = {
  dataDir:string;implementationHash:string;provider:MacroProvider;modelId:string;maxOutputTokens:number;
  resolveKey:()=>string; deepseekKey:string;fmpKey?:string;timezone:string;
  protocol?:ProviderProtocol; intervals?:{hourly:number;daily:number};
  collect?:(args:{day:string;signal:AbortSignal})=>Promise<Evidence>;
  now?:()=>number;marketClosures?:MarketClosure[];
  knowledge?:{url:string;token:string;documentCount:number};
};
const principal={namespace:'solaris',id:'macro-observatory',scope:'research'};
const kinds:Kind[]=['hourly','daily'];
export const snapshotId=(sessionId:string,at:number)=>`${sessionId}:${at}`;
function sessionId(seed:string) {
  const h=createHash('sha256').update(seed).digest('hex');
  return `${h.slice(0,8)}-${h.slice(8,12)}-4${h.slice(12,15)}-a${h.slice(15,18)}-${h.slice(18,30)}`;
}
export function snapshotMaterial(snapshot:Snapshot,evidenceBudget:number) {
  // Keep full evaluations in the archive; supply aggregate scores and bounded examples to the model.
  const counts=Object.fromEntries(['pending','hit','miss','unavailable'].map(status=>[status,snapshot.evaluations.filter(e=>e.status===status).length]));
  const scored=snapshot.evaluations.filter(e=>e.brier!==null);
  for(const scale of [1,.5,.25,.125]) {
    const take=(text:string,max:number)=>text.slice(0,Math.max(40,Math.floor(max*scale)));
    const examples=(pending:boolean)=>snapshot.evaluations.filter(e=>(e.status==='pending')===pending).slice(-Math.max(4,Math.floor(20*scale))).map(e=>({...e,thesis:take(e.thesis??'',600),invalidation:take(e.invalidation??'',600)}));
    const text=JSON.stringify({...snapshot,
      chartData:[...snapshot.quotes.map(q=>({id:q.symbol,name:q.name,unit:q.unit??q.currency,observations:q.series.length,marketType:q.marketType})),...(snapshot.indicators??[]).map(q=>({id:q.id,name:q.name,unit:q.unit,observations:q.series.length}))],
      sources:snapshot.sources.map(s=>({...s,excerpt:take(s.excerpt,1400)})),
      heldInformation:snapshot.heldInformation?.map(item=>({...item,detail:take(item.detail,1200),sources:item.sources.map(({excerpt,...source})=>source)})),
      ...(snapshot.knowledge?{knowledge:snapshot.knowledge.map(document=>({...document,excerpt:take(document.excerpt,2400)}))}:{}),
      history:{...snapshot.history,recent:snapshot.history.recent.map(r=>({...r,title:take(r.title,120),summary:take(r.summary,280),outlook:take(r.outlook,350)}))},
      evaluations:examples(false),pendingExamples:examples(true),
      evaluationSummary:{...counts,total:snapshot.evaluations.length,brier:scored.length?scored.reduce((n,e)=>n+e.brier!,0)/scored.length:null},
      contextCompression:{excerptScale:scale,historyItems:snapshot.history.recent.length,evaluationExamplesOnly:true}});
    if(Buffer.byteLength(text)<=evidenceBudget)return text;
  }
  throw new Error('macro-context-budget');
}

export function macroSnapshotTool(evidenceBudget:number, load:(requestId:string)=>Promise<Snapshot>|Snapshot) {
  return defineTool<Record<string,never>,Snapshot>({
    name:'macro_snapshot',description:'Collect this scheduled round’s policy and market evidence, all-history rolling memory, recent briefs and calibration observations. No arguments; repeated calls return the same saved snapshot.',
    parameters:{type:'object',properties:{},additionalProperties:false},parse:value=>value as Record<string,never>,
    replay:'safe',sources:['public-macro-data','macro-archive'],
    execute:(_,context)=>load(context.requestId),toModel:value=>snapshotMaterial(value,evidenceBudget),
  });
}

async function hashArtifacts(paths:string[]) {
  const hash=createHash('sha256');
  const files:string[]=[];
  async function walk(path:string) {
    try {
      for(const item of (await readdir(path,{withFileTypes:true})).sort((a,b)=>a.name.localeCompare(b.name))) {
        if(item.isDirectory())await walk(join(path,item.name));
        else if(item.isFile())files.push(join(path,item.name));
      }
    } catch(error) {
      if((error as NodeJS.ErrnoException).code!=='ENOTDIR')throw error;
      files.push(path);
    }
  }
  for(const path of paths)await walk(path);
  for(const path of files){const bytes=await readFile(path);hash.update(String(bytes.length)).update(':').update(bytes);}
  return hash.digest('hex');
}

export function macroImplementationHash() {
  return hashArtifacts([
    fileURLToPath(new URL('./',import.meta.url)),
    fileURLToPath(new URL('./',import.meta.resolve('solaris-agent'))),
    fileURLToPath(new URL('../../../package-lock.json',import.meta.url)),
  ]);
}



export async function createMacroService(options:MacroOptions) {
  await mkdir(options.dataDir,{recursive:true,mode:0o700});
  const dayFormat=new Intl.DateTimeFormat('en-CA',{timeZone:options.timezone,year:'numeric',month:'2-digit',day:'2-digit'});
  const store=new MacroStore(join(options.dataDir,'observatory.sqlite'));
  const sessions=new Map<Kind,MacroSession>();
  const publicationErrors=new Map<string,string>();
  const skipped=new Map<string,string>();
  const heldRounds=new Set<string>();
  const imported=new Set<string>();
  const intervals=options.intervals??{hourly:HOUR,daily:DAY};
  const now=options.now??Date.now;
  const marketAt=(at:number)=>marketSession(at,options.marketClosures);
  const contextTokens=options.provider.models.find((model:{id:string;contextTokens:number})=>model.id===options.modelId)!.contextTokens;
  const evidenceBudget=Math.min(210_000,(contextTokens-options.maxOutputTokens-12_000)*3);
  const fingerprint=JSON.stringify([options.implementationHash,options.provider,options.modelId,options.maxOutputTokens,options.timezone,intervals,options.fmpKey?'fmp':'yahoo',options.knowledge?.url??null,options.marketClosures??[]]);
  const currentIds=new Map(kinds.map(kind=>[kind,sessionId(`${kind}:${fingerprint}`)]));
  let syncing:Promise<void>|undefined,closing=false;
  const core=createAgentServer({
    dataDir:join(options.dataDir,'runtime'),
    providers:[options.provider],channels:macroChannels(options.modelId,options.maxOutputTokens,intervals,(kind,at)=>store.snapshot(snapshotId(currentIds.get(kind)!,at))),
    registeredTools:[macroSnapshotTool(evidenceBudget,
      async requestId=>{
        await sync();
        // Request ids are only unique inside one session (`start` and `loop-<instant>`), so the
        // round is the single live session that actually admitted this id.
        const bound=roundFor(requestId);
        if(!bound?.input.scheduledAt)throw new Error('missing-schedule');
        const scheduledAt=Date.parse(bound.input.scheduledAt);
        if(!Number.isFinite(scheduledAt))throw new Error('missing-schedule');
        const id=snapshotId(bound.session.sessionId,scheduledAt),saved=store.snapshot(id);
        if(saved)return saved;
        const kind=bound.kind;
        const market=marketAt(now()),day=dayFormat.format(now());
        const signal=AbortSignal.timeout(120_000);
        const evidence:Evidence&Pick<Snapshot,'indicators'>=await (options.collect??(async args=>{
          const [evidence,indicators]=await Promise.all([
            collectEvidence({...args,deepseekKey:options.deepseekKey,fmpKey:options.fmpKey,now:now(),monitorOnly:market.closed}),
            market.closed?Promise.resolve({indicators:[],gaps:[]}):collectIndicators({now:now(),signal:args.signal}),
          ]);
          return {...evidence,indicators:indicators.indicators,gaps:[...evidence.gaps,...indicators.gaps]};
        }))({day,signal});
        signal.throwIfAborted();
        let knowledge:KnowledgeDocument[]|undefined;
        if(options.knowledge&&!market.closed) {
          const themes='利率 美元 汇率 资金流 通胀预期 股票 黄金 原油 传导机制';
          const headlines=evidence.sources.filter(source=>{
            if(!source.publishedAt)return false;
            const publishedAt=Date.parse(source.publishedAt);
            return Number.isFinite(publishedAt)&&dayFormat.format(publishedAt)===day;
          }).slice(0,4).map(source=>source.title).join(' ');
          const query=`${headlines.slice(0,256-themes.length-1)} ${themes}`;
          try {knowledge=await collectFinanceKnowledge({url:options.knowledge.url,token:options.knowledge.token,query,signal});}
          catch {signal.throwIfAborted();evidence.gaps.push('金融知识库检索不可用');}
        }
        signal.throwIfAborted();
        const collectedAt=now();
        const previous=store.db.prepare("SELECT body FROM reports WHERE kind='hourly' AND at<? ORDER BY at DESC LIMIT 30").all(scheduledAt);
        for(const quote of evidence.quotes)if(!quote.series.length) {
          const points=new Map<number,number>();
          for(const row of previous.toReversed()) {
            const old=(JSON.parse(String(row.body)) as {snapshot:Snapshot}).snapshot.quotes.find(q=>q.symbol===quote.symbol&&q.instrument===quote.instrument&&q.currency===quote.currency&&q.unit===quote.unit);
            if(old&&old.asOf<=quote.asOf)points.set(old.asOf,old.price);
          }
          points.set(quote.asOf,quote.price);quote.series=[...points].sort(([a],[b])=>a-b).map(([at,close])=>({at,close}));
        }
        const snapshot:Snapshot={id,kind,scheduledAt,collectedAt,day,timezone:options.timezone,...evidence,
          ...(knowledge?{knowledge}:{}),market,heldInformation:store.heldInformation().slice(0,12),history:store.history(kind,scheduledAt),evaluations:kind==='daily'?store.evaluations(evidence.quotes,collectedAt):[]};
        const baseline=store.latest('hourly');
        snapshot.changes=assessChanges(snapshot,baseline);
        if(!market.closed) {
          snapshot.reopeningObservations=reopeningObservations(snapshot,baseline,options.marketClosures);
          for(const held of snapshot.heldInformation!) {
            snapshot.sources.push(...held.sources);
            const available=snapshot.reopeningObservations.filter(o=>o.informationId===held.id);
            const prior=baseline?.heldReviews?.find(r=>r.informationId===held.id);
            const previousSymbols=new Set(baseline?.snapshot.reopeningObservations?.filter(o=>o.informationId===held.id).map(o=>o.symbol));
            if(available.length&&(!prior||available.some(o=>!previousSymbols.has(o.symbol))))snapshot.changes.newsSourceIds.push(...held.sourceIds);
          }
        }
        return store.saveSnapshot(snapshot);
      },
    )],
    authorize:access=>{
      const actor=access.principal as {namespace?:string;id?:string;scope?:string};
      const allowedPrincipal=actor?.namespace===principal.namespace&&actor?.id===principal.id&&actor?.scope===principal.scope;
      const allowedChannel=['macro-hourly','macro-daily'].includes(access.channel);
      const sources=access.sources??[];
      const allowedSources=sources.every(source=>['public-macro-data','macro-archive'].includes(source));
      if(!allowedPrincipal||!allowedChannel||!allowedSources)return false;
      if(access.action==='create'||access.action==='read'||access.action==='submit'||access.action==='cancel'||access.action==='delete')return true;
      if(access.action==='execute')return !access.model||access.model===`primary/${options.modelId}`;
      return false;
    },
    resolveCredential:()=>options.resolveKey(),...(options.protocol?{protocol:options.protocol}:{}),
  });
  function roundFor(requestId:string) {
    const matches:[Kind,MacroSession,InputView][]=[];
    for(const [kind,session] of sessions) {
      const input=inputsOf(session).find(item=>item.requestId===requestId);
      if(input)matches.push([kind,session,input]);
    }
    if(matches.length!==1)return undefined;
    const [kind,session,input]=matches[0];
    return {kind,session,input};
  }
  function inputsOf(session:MacroSession) {
    const items:InputView[]=[];
    let cursor:string|undefined;
    for(;;) {
      const page=session.listInputs({limit:200,...(cursor?{cursor}:{})});
      items.push(...page.items);
      if(!page.nextCursor)return items;
      cursor=page.nextCursor;
    }
  }
  async function syncSession(session:MacroSession) {
    for(const input of inputsOf(session)) {
        const key=`${session.sessionId}:${input.requestId}`;
        if(imported.has(key))continue;
        if(!['completed','failed','cancelled','discarded'].includes(input.status))return;
        if(input.status==='failed')await noteFailure(session,input);
        if(input.status==='completed'&&input.scheduledAt!==undefined) {
          const scheduledAt=Date.parse(input.scheduledAt);
          const id=snapshotId(session.sessionId,scheduledAt);
          if(!store.report(id)) {
            const snapshot=store.snapshot(id),output=input.output as unknown as RoundOutput;
            let valid=true;
            let held:Information[]|undefined;
            try {
              if(!snapshot)throw new Error('missing-evidence-snapshot');
              if(output.snapshotId!==snapshot.id)throw new Error('snapshot-mismatch');
              if(snapshot.market?.closed||crossedMarketClosure(snapshot.collectedAt,now(),options.marketClosures)) {
                // Legacy failed outputs were never selected as material closure news; keep only their Runtime audit.
                held='skipped' in output||!snapshot.market?[]:output.developments;
                validateInformation(held,snapshot);valid=false;
              } else {
                const reason=validateRoundEvidence(output,snapshot);
                if(reason){skipped.set(id,reason);valid=false;}
              }
            }
            catch(error){valid=false;held=undefined;publicationErrors.set(id,error instanceof Error?error.message:'publication-failed');}
            // Storage failure must leave this input unmarked so the next sync can retry.
            if(held!==undefined){store.holdInformation(held,snapshot!);heldRounds.add(id);}
            if(valid)store.publish(output as Draft,snapshot!);
          }
        }
        imported.add(key);
    }
  }
  // A loop session admits one external input. A second submit is input-limit and cannot reuse this round's scheduledAt, so a retryable failure is only reported; the next fixed point is the recovery.
  async function noteFailure(session:MacroSession,input:InputView) {
    const code=input.error?.code??'unknown';
    let retryable:boolean|undefined;
    try {
      const result=await (await session.submit(input.requestId,'.')).wait();
      if(result.status==='failed')retryable=result.retryable;
    } catch { /* a refused classification read must not stall the archive pass */ }
    console.error(`macro-observatory failed round sessionId=${session.sessionId} requestId=${input.requestId} code=${code} scheduledAt=${input.scheduledAt??''} retryable=${retryable===undefined?'absent':String(retryable)}`);
  }
  function sync() {
    if(!syncing)syncing=(async()=>{for(const session of sessions.values())await syncSession(session);publicationErrors.delete('archive');})().finally(()=>{syncing=undefined;});
    return syncing;
  }
  try {
    // Import successful results before retiring a previous deployment. Only the current pair is resumed.
    for(const kind of kinds) {
      const channel=`macro-${kind}`;
      for(const record of core.listSessions({channel,principal})) {
        const session=core.openSession({channel,sessionId:record.sessionId,principal});
        await syncSession(session);
        const loop=record.loop as {status?:string}|undefined;
        if(record.sessionId!==currentIds.get(kind)&&loop?.status!=='stopped')await session.cancel();
      }
    }
    for(const kind of kinds) {
      const channel=`macro-${kind}`;
      const sessionId=currentIds.get(kind)!;
      const existing=core.listSessions({channel,principal}).some(record=>record.sessionId===sessionId);
      const session=existing?core.openSession({channel,sessionId,principal}):core.createSession({channel,sessionId,principal,metadata:{kind,fingerprint}});
      sessions.set(kind,session);
      if(existing)session.recover();
      // Kind-scoped so the two schedules never share the external id the tool uses to find its round.
      const requestId=`${kind}-start`;
      if(!inputsOf(session).some(input=>input.requestId===requestId))await session.submit(requestId,'持续跟踪全球宏观变化，以可追溯证据更新判断。');
    }
  } catch(error) {await core.close();store.close();throw error;}
  const timer=setInterval(()=>{void sync().catch(()=>publicationErrors.set('archive','archive-sync-failed'));},2000);timer.unref();
  return {
    core,store,sessions,sync,
    async status() {
      // Read the projection only. Publication and cancellation stay on startup import, explicit sync(), and the 2s timer.
      const visibleErrors=new Set<string>();
      const jobs=await Promise.all([...sessions].map(async ([kind,session])=>{
        const view=session.view(),latest=inputsOf(session).at(-1);
        const scheduledAt=latest?.scheduledAt===undefined?undefined:Date.parse(latest.scheduledAt);
        const id=scheduledAt===undefined||!Number.isFinite(scheduledAt)?undefined:snapshotId(session.sessionId,scheduledAt);
        if(id)visibleErrors.add(id);
        const loop=view.loop as {status?:string;nextAt?:string;blocked?:string}|undefined;
        return {kind,status:loop?.status??'unknown',nextAt:loop?.nextAt,lastStatus:latest?.status,reason:loop?.blocked??latest?.error?.code,
          ...(id?{checkedAt:store.snapshot(id)?.collectedAt,publication:heldRounds.has(id)?'held':skipped.has(id)?'skipped':publicationErrors.has(id)?'rejected':store.report(id)?'published':undefined,
            skipReason:skipped.get(id),publicationError:publicationErrors.get(id)}:{})};
      }));
      const errors=[...publicationErrors.entries()].filter(([id])=>id==='archive'||visibleErrors.has(id)).map(([id,error])=>`${id}: ${error}`);
      return {timezone:options.timezone,mode:'live' as const,jobs,market:{...marketAt(now()),pendingInformation:store.heldInformation().length},knowledge:{enabled:Boolean(options.knowledge),documentCount:options.knowledge?.documentCount??0},publicationErrors:errors};
    },
    async close() {if(closing)return;closing=true;clearInterval(timer);await core.close();await syncing;store.close();},
  };
}
