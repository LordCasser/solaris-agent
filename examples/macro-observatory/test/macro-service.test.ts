import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { request as httpRequest } from 'node:http';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createMacroService, roundMetaForTurn, snapshotMaterial, type MacroOptions } from '../src/macro/service.js';
import { createMacroHttpServer } from '../src/macro/http.js';
import { demoStore } from '../src/macro/demo.js';
import { createFinanceKnowledgeServer } from '../src/macro/knowledge.js';
import type { Draft, Snapshot } from '../src/macro/types.js';
import { ModelError } from 'solaris-agent';
import type { ModelEvent, ProviderProtocol } from '../src/macro/protocol.js';

const finish=(text:string,id='finish'):ModelEvent=>({type:'result',stop:'tools',text:'',toolCalls:[{id,name:'submit_turn_output',arguments:JSON.stringify({text})}]});
function answer(snapshot:Snapshot):Draft {
  const sourceId=snapshot.sources[0]?.id??'source';
  return {
    snapshotId:snapshot.id,title:'测试简报',summary:'证据驱动',regime:'观察',
    structuralBackdrop:[{region:'US',issue:'财政与利率约束',interaction:'持续验证',pressure:'elevated',sourceIds:[sourceId]}],
    developments:[{region:'US',domain:'monetary_fiscal',headline:'事件',detail:'受控证据',sourceIds:[sourceId]}],
    transmission:[],
    threads:[{id:'us-macro-watch',title:'美国宏观主线',domain:'monetary_fiscal',status:'monitoring',hypothesis:'观察政策传导',latestEvidence:'受控证据',falsificationTriggers:'利率反转',watchSymbols:[],watchQueries:[],sourceIds:[sourceId]}],
    charts:[],outlook:'等待验证',forecasts:[],risks:['尾部扰动'],memory:`前轮 ${snapshot.history.total}`,calibrationNotes:[],heldReviews:[],
  };
}
const protocol=(mutate?:(draft:Draft)=>void):ProviderProtocol=>({async *stream(request){
  const tool=request.payload.messages.find(m=>m.role==='tool');
  if(!tool){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
  const snapshot=JSON.parse(tool.content.split('\n[artifact:')[0]) as Snapshot;
  const draft=answer(snapshot);mutate?.(draft);
  yield finish(JSON.stringify(draft));
}});
type CorrectionPlan={citationErrors?:Partial<Record<Snapshot['kind'],number>>;schemaErrors?:Partial<Record<Snapshot['kind'],number>>;largeOutput?:Partial<Record<Snapshot['kind'],boolean>>;waitForCorrection?:Snapshot['kind']};
function correctionProtocol(plan:CorrectionPlan={}) {
  const candidates=new Map<string,number>(),toolRequests=new Map<string,number>(),snapshots=new Map<string,string[]>();
  const corrections:{kind:Snapshot['kind'];previousOutput:string;feedback:{error:string;sources:{id:string;region:string;title:string}[]}}[]=[];
  let waitingResolve!:()=>void,waited=false;
  const waiting=new Promise<void>(resolve=>{waitingResolve=resolve;});
  const protocol:ProviderProtocol={async *stream(request,signal){
    const material=JSON.parse(request.payload.messages.find(m=>m.role==='user')!.content) as {task:Snapshot['kind'];scheduledAt:number};
    const key=`${material.task}:${material.scheduledAt}`;
    const callsById=new Map<string,{name:string;arguments:string}>();
    for(const message of request.payload.messages) {
      if(message.role==='assistant') {
        for(const call of message.toolCalls??[])callsById.set(call.id,{name:call.name,arguments:call.arguments});
      }
    }
    const toolMessages=request.payload.messages.filter((m):m is Extract<typeof m,{role:'tool'}>=>m.role==='tool');
    const snapshotReceipt=toolMessages.find(m=>callsById.get(m.callId)?.name==='macro_snapshot');
    if(!snapshotReceipt){toolRequests.set(key,(toolRequests.get(key)??0)+1);yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
    const snapshot=JSON.parse(snapshotReceipt.content.split('\n[artifact:')[0]) as Snapshot;
    const values=snapshots.get(key)??[];values.push(JSON.stringify(snapshot));snapshots.set(key,values);
    const submitReceipts=toolMessages.filter(m=>callsById.get(m.callId)?.name==='submit_turn_output');
    const attempt=(candidates.get(key)??0)+1;
    if(submitReceipts.length>0) {
      const lastReceipt=submitReceipts.at(-1)!;
      const prevCall=callsById.get(lastReceipt.callId)!;
      const previousOutput=(JSON.parse(prevCall.arguments) as {text:string}).text;
      const parsedReceipt=JSON.parse(lastReceipt.content) as {accepted:boolean;feedback:string};
      assert.equal(parsedReceipt.accepted,false);
      assert.equal(typeof parsedReceipt.feedback,'string');
      corrections.push({kind:material.task,previousOutput,feedback:JSON.parse(parsedReceipt.feedback)});
    }
    if(plan.waitForCorrection===material.task&&submitReceipts.length>0&&attempt===2&&!waited) {
      waited=true;waitingResolve();await delay(60_000,undefined,{signal});
    }
    candidates.set(key,attempt);
    const schemaFailures=plan.schemaErrors?.[material.task]??0,citationFailures=plan.citationErrors?.[material.task]??0;
    let output:any=answer(snapshot);
    if(plan.largeOutput?.[material.task])output={...output,
      summary:'策'.repeat(1000),outlook:'判'.repeat(1800),memory:'史'.repeat(2400),risks:Array.from({length:8},()=> '险'.repeat(500)),
      transmission:Array.from({length:8},()=>({from:'起'.repeat(100),to:'终'.repeat(100),channel:'valuation_rates',mechanism:'因'.repeat(800),confidence:'medium',sourceIds:['source']})),
    };
    if(attempt<=schemaFailures)delete output.title;
    else if(attempt<=schemaFailures+citationFailures)output.developments[0].sourceIds=['invented'];
    yield finish(JSON.stringify(output),`finish-${attempt}`);
  }};
  return {protocol,candidates,toolRequests,snapshots,corrections,waiting};
}
async function fixture(t:TestContext,overrides:Partial<MacroOptions>={}) {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-macro-'));
  const options:MacroOptions={dataDir,implementationHash:'b'.repeat(64),modelId:'test',maxOutputTokens:8192,deepseekKey:'unused',resolveKey:()=> 'unused',timezone:'Asia/Shanghai',now:()=>Date.UTC(2026,9,26,12),
    provider:{id:'primary',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'test',contextTokens:131072,maxOutputTokens:8192}]},
    protocol:protocol(),collect:async()=>({sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[],gaps:['No market data']}),...overrides};
  const services:Awaited<ReturnType<typeof createMacroService>>[]=[];
  const open=async(extra:Partial<MacroOptions>={})=>{const service=await createMacroService({...options,...extra});services.push(service);return service;};
  t.after(async()=>{for(const service of services)await service.close();await rm(dataDir,{recursive:true,force:true});});
  return {open,options};
}
async function settle(service:Awaited<ReturnType<typeof createMacroService>>) {
  for(let i=0;i<500;i++) {
    const status=await service.status();
    const views=[...service.sessions].map(([kind,session])=>({job:status.jobs.find(item=>item.kind===kind),turn:session.turns().at(-1)}));
    if(views.length===2&&views.every(v=>['completed','failed'].includes(v.turn?.status??'')&&['waiting','stopped'].includes(v.job?.status??''))){await service.sync();return;}
    await delay(5);
  }
  throw new Error('Macro rounds did not finish');
}

test('status reads a completed round without publishing it',async t=>{
  const f=await fixture(t),service=await f.open();
  const deadline=Date.now()+1500;
  let ready=false;
  while(Date.now()<deadline) {
    const views=[...service.sessions.values()].map(session=>session.turns().at(-1)?.status);
    if(views.length===2&&views.every(status=>status==='completed'||status==='failed')){ready=true;break;}
    await delay(5);
  }
  assert.equal(ready,true);
  assert.equal(service.store.list({limit:100}).items.length,0);
  await service.status();
  assert.equal(service.store.list({limit:100}).items.length,0);
  await service.sync();
  assert.equal(service.store.list({limit:100}).items.length,2);
});

test('host starts one pair, persists evidence, and restarts without duplicate rounds or reports',async t=>{
  const f=await fixture(t);const first=await f.open();await settle(first);
  assert.equal(first.store.list({limit:100}).items.length,2);
  const ids=[...first.sessions.values()].map(s=>s.sessionId);
  const report=first.store.latest('hourly')!;assert.equal(report.snapshot.sources[0].id,'source');
  await first.close();
  const second=await f.open();await settle(second);
  assert.deepEqual([...second.sessions.values()].map(s=>s.sessionId),ids);
  assert.equal(second.store.list({limit:100}).items.length,2);
  const status=await second.status();
  for(const [kind,session] of second.sessions){assert.equal(session.turns().length,1);assert.equal(status.jobs.find(j=>j.kind===kind)?.status,'waiting');}
});

test('rebuild imports saved results and retires previous schedules before creating the next pair',async t=>{
  const f=await fixture(t);const first=await f.open();await settle(first);
  const old=[...first.sessions.values()].map(s=>s.sessionId),firstHourly=first.store.latest('hourly')!.id;await first.close();
  const next=await f.open({implementationHash:'c'.repeat(64)});await settle(next);
  assert.equal(next.store.list({limit:100}).items.length,3);
  assert.ok(!old.includes(next.sessions.get('hourly')!.sessionId));
  assert.equal(next.store.latest('hourly')!.id,firstHourly);
  const status=await next.status();
  assert.equal(status.jobs.find(job=>job.kind==='hourly')!.publication,'skipped');
  assert.equal(status.jobs.find(job=>job.kind==='daily')!.publication,'published');
  assert.deepEqual(status.publicationErrors,[]);
  await next.close();
  const restarted=await f.open({implementationHash:'c'.repeat(64)});await settle(restarted);
  assert.equal(restarted.store.latest('hourly')!.id,firstHourly);
  assert.equal(restarted.store.list({limit:100}).items.length,3);
  assert.equal((await restarted.status()).jobs.find(job=>job.kind==='hourly')!.publication,'skipped');
});

test('rebuild retires old schedules beyond the first public session-list page',async t=>{
  const f=await fixture(t),first=await f.open();await settle(first);
  const oldIds=Array.from({length:201},()=>randomUUID());
  for(const sessionId of oldIds){const session=await first.core.createSession({profileId:'macro-hourly',sessionId});await session.close();}
  await first.close();
  const next=await f.open({implementationHash:'c'.repeat(64)});await settle(next);
  for(const sessionId of oldIds) {
    const session=await next.core.openSession(sessionId);
    const root=session.conversations.list().find(conv=>conv.parentId===null);
    assert.equal(root?.lifecycle,'closed');
    await session.close();
  }
  assert.equal(next.sessions.size,2);
});

test('an explicit quiet result retains the check but creates no report or forecast',async t=>{
  const f=await fixture(t),first=await f.open();await settle(first);
  const baseline=first.store.latest('hourly')!.id;await first.close();
  const service=await f.open({implementationHash:'c'.repeat(64),protocol:{async *stream(request){
    const tool=request.payload.messages.find(m=>m.role==='tool');
    if(!tool){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
    const snapshot=JSON.parse(tool.content.split('\n[artifact:')[0]) as Snapshot;
    yield finish(JSON.stringify(snapshot.kind==='hourly'?{snapshotId:snapshot.id,skipped:true,reason:'闭市，无重要更新。'}:answer(snapshot)));
  }}});await settle(service);
  const hourlySession=service.sessions.get('hourly')!;
  const turn=hourlySession.turns().at(-1)!;
  assert.equal(turn.status,'completed');assert.equal((turn.output as any).skipped,true);
  const meta=roundMetaForTurn(hourlySession,turn.turnId)!;
  const saved=service.store.snapshot(`${hourlySession.sessionId}:${meta.scheduledAt}`)!;
  assert.equal(saved.changes!.baselineId,baseline);assert.equal(service.store.report(saved.id),undefined);
  assert.equal(service.store.latest('hourly')!.id,baseline);
  assert.equal(service.store.list({limit:100}).items.length,3);
  const status=await service.status();assert.deepEqual(status.publicationErrors,[]);
  assert.equal(status.jobs.find(job=>job.kind==='hourly')!.skipReason,'闭市，无重要更新。');
});

test('fabricated citation cannot publish even if model output passed JSON schema',async t=>{
  const f=await fixture(t,{protocol:protocol(draft=>{draft.developments[0].sourceIds=['invented'];})});
  const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,0);
  assert.equal((await service.status()).publicationErrors.length,2);
});

test('citation errors receive up to two corrections against the same snapshot',async t=>{
  const plan=correctionProtocol({citationErrors:{hourly:1,daily:2}});let collections=0;
  const f=await fixture(t,{protocol:plan.protocol,collect:async()=>{collections++;return {sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[],gaps:[]};}});
  const service=await f.open();await settle(service);
  assert.equal(collections,2);assert.equal(service.store.list({limit:100}).items.length,2);
  for(const kind of ['hourly','daily'] as const) {
    const rows=[...plan.candidates].filter(([key])=>key.startsWith(`${kind}:`));
    assert.equal(rows.length,1);assert.equal(rows[0][1],kind==='hourly'?2:3);
    assert.equal(new Set(plan.snapshots.get(rows[0][0])).size,1);
    assert.equal(plan.snapshots.get(rows[0][0])!.length,rows[0][1]);
  }
  assert.equal(plan.corrections.filter(item=>item.kind==='hourly').length,1);
  assert.equal(plan.corrections.filter(item=>item.kind==='daily').length,2);
  for(const correction of plan.corrections) {
    assert.match(correction.feedback.error,/unknown-citation/);
    assert.match(correction.feedback.error,/developments\[0\]\.sourceIds/);
    assert.match(correction.feedback.error,/invented/);
    assert.deepEqual(correction.feedback.sources,[{id:'source',region:'US',title:'source'}]);
    assert.ok(correction.previousOutput.includes('invented'));
  }
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('large investigation candidates are paged for evidence correction and archive publication',async t=>{
  const plan=correctionProtocol({citationErrors:{hourly:1},largeOutput:{hourly:true}}),f=await fixture(t,{protocol:plan.protocol});
  const service=await f.open();await settle(service);
  const correction=plan.corrections.find(item=>item.kind==='hourly')!;
  assert.ok(Buffer.byteLength(correction.previousOutput)>8192);
  assert.match(correction.previousOutput,/invented/);
  const report=service.store.latest('hourly')!;
  assert.equal(report.summary,'策'.repeat(1000));assert.equal(report.outlook,'判'.repeat(1800));assert.equal(report.memory,'史'.repeat(2400));
  assert.equal(report.risks.length,8);assert.equal(report.transmission.length,8);
  assert.equal(service.store.list({limit:100}).items.length,2);
});

test('schema-invalid output is corrected before strict archive validation',async t=>{
  const plan=correctionProtocol({schemaErrors:{hourly:1}}),f=await fixture(t,{protocol:plan.protocol});
  const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,2);
  const hourly=plan.corrections.find(item=>item.kind==='hourly')!;
  assert.equal(JSON.parse(hourly.previousOutput).title,undefined);
  assert.match(hourly.feedback.error,/invalid-macro-report/);
  assert.deepEqual(hourly.feedback.sources,[{id:'source',region:'US',title:'source'}]);
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('three invalid candidates are retained and restart does not resample or recollect',async t=>{
  const plan=correctionProtocol({citationErrors:{hourly:3,daily:3}});let collections=0;
  const f=await fixture(t,{protocol:plan.protocol,collect:async()=>{collections++;return {sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[],gaps:[]};}});
  const first=await f.open();await settle(first);
  assert.equal(collections,2);assert.equal(first.store.list({limit:100}).items.length,0);
  assert.equal([...plan.candidates.values()].reduce((sum,count)=>sum+count,0),6);
  assert.equal((await first.status()).publicationErrors.length,2);await first.close();
  const restarted=await f.open();await settle(restarted);
  assert.equal(collections,2);assert.equal([...plan.candidates.values()].reduce((sum,count)=>sum+count,0),6);
  assert.equal(restarted.store.list({limit:100}).items.length,0);
  for(const session of restarted.sessions.values()) {
    const turn=session.turns().at(-1)!;
    assert.equal(turn.status,'completed');
    assert.equal((turn.output as Draft).developments[0]?.sourceIds[0],'invented');
  }
  assert.equal((await restarted.status()).publicationErrors.length,2);
});

test('restart during a correction reuses its returned snapshot tool result',async t=>{
  const plan=correctionProtocol({citationErrors:{hourly:1},waitForCorrection:'hourly'});let collections=0;
  const f=await fixture(t,{protocol:plan.protocol,collect:async()=>{collections++;return {sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[],gaps:[]};}});
  const first=await f.open();await plan.waiting;assert.equal(collections,2);await first.close();
  assert.equal(plan.candidates.get([...plan.candidates.keys()].find(key=>key.startsWith('hourly:'))!),1);
  const resumed=await f.open();await settle(resumed);
  assert.equal(collections,2);assert.equal(resumed.store.list({limit:100}).items.length,2);
  const hourlyKey=[...plan.candidates.keys()].find(key=>key.startsWith('hourly:'))!;
  assert.equal(plan.candidates.get(hourlyKey),2);assert.equal(plan.snapshots.get(hourlyKey)!.length,3);
  // Conversation history retains both the snapshot tool receipt and prior validation feedback across restart.
  assert.equal(plan.toolRequests.get(hourlyKey),1);
  assert.equal(new Set(plan.snapshots.get(hourlyKey)).size,1);
  assert.equal(plan.corrections.filter(item=>item.kind==='hourly').length,2);
  assert.deepEqual((await resumed.status()).publicationErrors,[]);
});

test('old invalid model output remains journaled without polluting current deployment errors',async t=>{
  const f=await fixture(t,{protocol:protocol(draft=>{draft.developments[0].sourceIds=['invented'];})});
  const first=await f.open();await settle(first);
  const oldHourly=first.sessions.get('hourly')!.sessionId;
  assert.equal((await first.status()).publicationErrors.length,2);
  await first.close();

  const current=await f.open({implementationHash:'c'.repeat(64),protocol:protocol()});await settle(current);
  assert.equal(current.store.list({limit:100}).items.length,2);
  assert.deepEqual((await current.status()).publicationErrors,[]);
  const archived=await current.core.openSession(oldHourly);
  const oldTurn=archived.turns().at(-1);
  assert.equal(oldTurn?.status,'completed');
  const oldDraft=oldTurn.output as Draft;
  assert.equal(oldDraft.developments[0]?.sourceIds[0],'invented');
  await archived.close();
});

test('restart after evidence collection reuses snapshots and retained tool results',async t=>{
  let collections=0,waiting=0;
  const f=await fixture(t,{collect:async()=>{collections++;return {sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[],gaps:[]};},
    protocol:{async *stream(request,signal){
      if(!request.payload.messages.some(m=>m.role==='tool')) {yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
      waiting++;await delay(60_000,undefined,{signal});
    }}});
  const first=await f.open();
  for(let i=0;i<500&&waiting<2;i++)await delay(5);
  assert.equal(waiting,2);assert.equal(collections,2);assert.equal(first.store.list({limit:100}).items.length,0);
  await first.close();
  const resumed=await f.open({protocol:protocol()});await settle(resumed);
  assert.equal(collections,2);assert.equal(resumed.store.list({limit:100}).items.length,2);
});

test('each macro snapshot collects bounded historical knowledge through the MCP endpoint',async t=>{
  const f=await fixture(t),root=join(f.options.dataDir,'finance');await mkdir(root);
  await writeFile(join(root,'rates.md'),'# 利率与汇率传导\n\n利率 美元 汇率 资金流 通胀预期 股票 黄金 原油。');
  const token='macro-knowledge-test-token-at-least-24';
  const knowledge=await createFinanceKnowledgeServer({root,token});t.after(knowledge.close);
  const service=await f.open({knowledge:{url:knowledge.url,token,documentCount:knowledge.documentCount},collect:async()=>({sources:[{id:'source',region:'US',title:'invalid date headline',url:'https://example.invalid',excerpt:'facts',publishedAt:'not a date',retrievedAt:Date.now()}],quotes:[],gaps:[]})});await settle(service);
  for(const kind of ['hourly','daily'] as const) {
    const snapshot=service.store.latest(kind)!.snapshot;
    assert.equal(snapshot.knowledge?.length,1);
    assert.equal(snapshot.knowledge?.[0]?.path,'rates.md');
    assert.equal(snapshot.knowledge?.[0]?.excerpt.length!<=2400,true);
  }
  const status=await service.status();assert.deepEqual(status.knowledge,{enabled:true,documentCount:1});
  const snapshot=service.store.latest('hourly')!.snapshot;
  const modelInput=JSON.parse(snapshotMaterial(snapshot,Math.min(210_000,(f.options.provider.models[0].contextTokens-f.options.maxOutputTokens-12000)*3)));
  assert.equal(modelInput.knowledge[0].excerpt,snapshot.knowledge![0]!.excerpt);
});

test('a snapshot larger than the tool projection completes through artifact paging',async t=>{
  const sources=Array.from({length:50},(_,index)=>({id:index===0?'source':`filler-${index}`,region:'US' as const,title:`source ${index}`,url:`https://example.invalid/${index}`,excerpt:'证'.repeat(1400),publishedAt:null,retrievedAt:Date.UTC(2026,9,26,12)}));
  const f=await fixture(t,{
    collect:async()=>({sources,quotes:[],gaps:[]}),
    protocol:{async *stream(request){
      const [receipt,...pages]=request.payload.messages.filter(message=>message.role==='tool');
      if(!receipt) {
        yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;
      }
      const marker=/\nread_artifact\((\{[^\n]+\})\)$/.exec(receipt.content);
      assert.ok(marker,'oversized snapshot should advertise a continuation');
      const {artifactRef,limit}=JSON.parse(marker[1]);
      const chunks:string[]=[];
      let offset=0,done=false;
      for(const pageReceipt of pages) {
        const page=JSON.parse(pageReceipt.content);
        assert.equal(page.artifactRef,artifactRef);
        assert.equal(typeof page.done,'boolean');
        assert.equal(page.nextOffset,offset+Buffer.byteLength(page.text));
        assert.ok(page.nextOffset>offset);
        chunks.push(page.text);offset=page.nextOffset;done=page.done;
      }
      if(!done) {
        yield {type:'result',stop:'tools',text:'',toolCalls:[{id:`read-${offset}`,name:'read_artifact',arguments:JSON.stringify({artifactRef,offset,limit})}]};return;
      }
      const snapshot=JSON.parse(chunks.join('')) as Snapshot;
      assert.ok(pages.length>1);assert.equal(snapshot.sources.at(-1)?.id,sources.at(-1)!.id);
      yield finish(JSON.stringify(answer(snapshot)));
    }},
  });
  const service=await f.open();await settle(service);
  for(const session of service.sessions.values())assert.equal(session.turns().at(-1)?.status,'completed');
});

test('knowledge retrieval failures become an explicit snapshot gap',async t=>{
  const f=await fixture(t);
  const service=await f.open({knowledge:{url:'http://127.0.0.1:1/mcp',token:'macro-knowledge-test-token-at-least-24',documentCount:4}});await settle(service);
  for(const kind of ['hourly','daily'] as const)assert.ok(service.store.latest(kind)!.snapshot.gaps.includes('金融知识库检索不可用'));
  const status=await service.status();assert.deepEqual(status.knowledge,{enabled:true,documentCount:4});
});

test('data outage leaves visible failure and no synthetic report, preserving future schedule',async t=>{
  const f=await fixture(t,{collect:async()=>{throw new Error('outage');}});
  const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,0);
  const status=await service.status();
  for(const [kind,session] of service.sessions){assert.equal(session.turns().at(-1)?.status,'failed');assert.equal(status.jobs.find(j=>j.kind===kind)?.status,'waiting');}
});

test('historical quotes without matching units cannot be spliced into a reopening baseline',async t=>{
  const quote={symbol:'GOLD',name:'Gold',group:'commodity' as const,currency:'USD',instrument:'gold',price:100,previousClose:null,changePct:null,asOf:Date.UTC(2026,9,26,11),status:'reference' as const,sourceUrl:'https://market.example/gold',series:[]};
  const f=await fixture(t,{collect:async()=>({sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[{...quote}],gaps:[]})});
  const first=await f.open();await settle(first);await first.close();
  const current=await f.open({implementationHash:'c'.repeat(64),collect:async()=>({sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:Date.now()}],quotes:[{...quote,unit:'USD/oz',price:1,asOf:Date.UTC(2026,9,26,11,59)}],gaps:[]})});await settle(current);
  const session=current.sessions.get('hourly')!,turn=session.turns().at(-1)!,meta=roundMetaForTurn(session,turn.turnId)!;
  const saved=current.store.snapshot(`${session.sessionId}:${meta.scheduledAt}`)!;
  assert.deepEqual(saved.quotes[0].series,[{at:Date.UTC(2026,9,26,11,59),close:1}]);
});

test('closed rounds retain material information once, survive restart, and hand it to the next open brief',async t=>{
  const closed=Date.UTC(2026,9,25,12),opened=Date.UTC(2026,9,26,12);
  const restProtocol:ProviderProtocol={async *stream(request){
    const tool=request.payload.messages.find(m=>m.role==='tool');
    if(!tool){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
    const snapshot=JSON.parse(tool.content.split('\n[artifact:')[0]) as Snapshot;
    const item={region:'US' as const,domain:'monetary_fiscal' as const,headline:'重大政策变化',detail:'新增政策可能影响开市后的宏观判断。',sourceIds:['source']};
    const output=snapshot.market.closed?{snapshotId:snapshot.id,held:true,developments:[item]}:answer(snapshot);
    if(!snapshot.market.closed&&snapshot.heldInformation.length) {
      output.developments[0].sourceIds=snapshot.heldInformation[0].sourceIds;
      (output as Draft).heldReviews=[{informationId:snapshot.heldInformation[0].id,reaction:'consistent',symbols:['GOLD'],analysis:'新报价较留档前100升至102，走势与假设一致，不能证明新闻已核实或构成唯一驱动。'}];
    }
    yield finish(JSON.stringify(output));
  }};
  const f=await fixture(t,{now:()=>closed,protocol:restProtocol});
  const first=await f.open();await settle(first);
  assert.equal(first.store.list({limit:100}).items.length,0);
  assert.equal(first.store.heldInformation().length,1);
  assert.ok((await first.status()).jobs.every(job=>job.publication==='held'));
  assert.deepEqual((await first.status()).publicationErrors,[]);await first.close();
  const restarted=await f.open();await settle(restarted);
  assert.equal(restarted.store.heldInformation().length,1);assert.equal(restarted.store.list({limit:100}).items.length,0);await restarted.close();
  const active=await f.open({implementationHash:'c'.repeat(64),now:()=>opened,collect:async()=>({sources:[{id:'source',region:'US',title:'source',url:'https://example.invalid',excerpt:'facts',publishedAt:null,retrievedAt:opened}],quotes:[{symbol:'GOLD',name:'Gold',group:'commodity',currency:'USD',unit:'USD/oz',instrument:'gold',price:102,previousClose:100,changePct:2,asOf:opened-60_000,status:'reference',sourceUrl:'https://market.example/gold',series:[{at:Date.UTC(2026,9,23,20,30),close:100}]}],gaps:[]})});await settle(active);
  assert.equal(active.store.list({limit:100}).items.length,2);
  const report=active.store.latest('hourly')!;
  assert.equal(report.snapshot.heldInformation.length,1);
  assert.ok(report.developments[0].sourceIds[0].startsWith('held-'));
  assert.equal(active.store.heldInformation().length,0);
  assert.equal((await active.status()).market.closed,false);
  assert.deepEqual((await active.status()).publicationErrors,[]);
});

test('the host withholds a complete draft and unissued forecasts if the model disregards closure',async t=>{
  const f=await fixture(t,{now:()=>Date.UTC(2026,9,25,12),protocol:protocol(draft=>{
    draft.forecasts=[{symbol:'INVENTED',direction:'up',thresholdPct:1,confidence:.7,thesis:'Not issued',invalidation:'Not issued'}];
  })});const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,0);
  assert.deepEqual(service.store.evaluations([],Date.now()),[]);
  assert.equal(service.store.heldInformation().length,1);
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('a round collected before closure cannot publish after the closing boundary',async t=>{
  let clock=Date.UTC(2026,9,26,12);
  const f=await fixture(t,{now:()=>clock,protocol:protocol(()=>{clock=Date.UTC(2026,9,31,12);})});
  const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,0);
  assert.equal((await service.status()).market.closed,true);
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('an old open-market result replayed after a weekend is held for fresh analysis instead of issuing stale forecasts',async t=>{
  let clock=Date.UTC(2026,9,26,12),waiting=0,release!:()=>void;
  const gate=new Promise<void>(resolve=>{release=resolve;});
  const f=await fixture(t,{now:()=>clock,protocol:{async *stream(request){
    const tool=request.payload.messages.find(m=>m.role==='tool');
    if(!tool){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
    const snapshot=JSON.parse(tool.content.split('\n[artifact:')[0]) as Snapshot;
    if(++waiting===2){clock=Date.UTC(2026,10,2,12);release();}
    await gate;yield finish(JSON.stringify(answer(snapshot)));
  }}});
  const service=await f.open();await settle(service);
  assert.equal(service.store.list({limit:100}).items.length,0);
  assert.equal((await service.status()).market.closed,false);
  assert.ok((await service.status()).jobs.every(job=>job.publication==='held'));
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('a failed private archive write retries the same retained result without consuming its cursor',async t=>{
  let waiting=0,release!:()=>void;const gate=new Promise<void>(resolve=>{release=resolve;});
  const f=await fixture(t,{now:()=>Date.UTC(2026,9,25,12),protocol:{async *stream(request){
    const tool=request.payload.messages.find(m=>m.role==='tool');
    if(!tool){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'snapshot',name:'macro_snapshot',arguments:'{}'}]};return;}
    const snapshot=JSON.parse(tool.content.split('\n[artifact:')[0]) as Snapshot;
    waiting++;await gate;yield finish(JSON.stringify({snapshotId:snapshot.id,held:true,developments:answer(snapshot).developments}));
  }}});
  const service=await f.open();for(let n=0;n<500&&waiting<2;n++)await delay(5);assert.equal(waiting,2);
  const original=service.store.holdInformation.bind(service.store);
  service.store.holdInformation=()=>{throw new Error('temporary-write-failure');};release();
  for(let n=0;n<500;n++){if([...service.sessions.values()].every(session=>session.turns().at(-1)?.status==='completed'))break;await delay(5);}
  await assert.rejects(service.sync(),/temporary-write-failure/);
  assert.equal(service.store.heldInformation().length,0);
  service.store.holdInformation=original;await service.sync();
  assert.equal(service.store.heldInformation().length,1);
  assert.equal(service.store.list({limit:100}).items.length,0);
  assert.deepEqual((await service.status()).publicationErrors,[]);
});

test('a full week of Chinese briefs fits the smallest supported context without dropping history IDs',async t=>{
  const f=await fixture(t,{provider:{id:'primary',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'test',contextTokens:65536,maxOutputTokens:8192}]}});
  const service=await f.open();await settle(service);
  const snapshot=structuredClone(service.store.latest('hourly')!.snapshot);
  snapshot.history.recent=Array.from({length:168},(_,i)=>({id:`report-${i}`,at:i,title:'政'.repeat(120),regime:'范式'.repeat(20),summary:'策'.repeat(280),outlook:'判'.repeat(350)}));
  snapshot.sources=Array.from({length:25},(_,i)=>({...snapshot.sources[0],id:`source-${i}`,excerpt:'证'.repeat(1400)}));
  snapshot.knowledge=Array.from({length:6},(_,i)=>({id:`knowledge-${i}`,path:`rates/${i}.md`,title:`知识 ${i}`,excerpt:'利率与汇率传导'.repeat(160),modifiedAt:new Date().toISOString()}));
  const text=snapshotMaterial(snapshot,Math.min(210_000,(f.options.provider.models[0].contextTokens-f.options.maxOutputTokens-12000)*3)),value=JSON.parse(text);
  assert.ok(Buffer.byteLength(text)<=(65536-8192-12000)*3);
  assert.equal(value.history.recent.length,168);assert.equal(value.sources.length,25);assert.ok(value.contextCompression.excerptScale<1);
  assert.equal(value.knowledge.length,6);assert.ok(value.knowledge.every((document:any)=>document.excerpt.length>0));
});

test('web API requires bearer auth, rejects parameterized reads and bad pagination, serves CSP-protected assets',async t=>{
  const store=demoStore(),token='test-access-token-with-enough-length';
  let statusCalls=0;
  const server=await createMacroHttpServer({store,token,status:async()=>{statusCalls++;return {timezone:'Asia/Shanghai',mode:'live'};}});
  await new Promise<void>(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(async()=>{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));store.close();});
  const address=server.address() as {port:number},base=`http://127.0.0.1:${address.port}`,headers={authorization:`Bearer ${token}`};
  const unauthorized=await fetch(`${base}/api/latest`);
  assert.equal(unauthorized.status,401);
  assert.equal(unauthorized.headers.get('www-authenticate'),'Bearer');
  assert.deepEqual(await unauthorized.json(),{error:{code:'unauthorized',message:'Unauthorized'}});
  const wrongMethod=await fetch(`${base}/api/reports`,{method:'POST',headers});
  assert.equal(wrongMethod.status,405);
  assert.equal(wrongMethod.headers.get('allow'),'GET');
  assert.equal((await wrongMethod.json()).error.code,'method-not-allowed');
  const negative=await fetch(`${base}/api/reports?limit=-1`,{headers});
  assert.equal(negative.status,400);
  assert.equal((await negative.json()).error.code,'invalid-query');
  const bogusKind=await fetch(`${base}/api/reports?kind=bogus`,{headers});
  assert.equal(bogusKind.status,400);
  assert.equal((await bogusKind.json()).error.code,'invalid-query');
  const latestResponse=await fetch(`${base}/api/latest`,{headers});
  assert.equal(latestResponse.headers.get('cache-control'),'no-store');
  const latest=await latestResponse.json();
  assert.equal(latest.hourly.kind,'hourly');assert.equal(latest.daily.kind,'daily');
  assert.equal(statusCalls,0);
  const listed=await (await fetch(`${base}/api/reports`,{headers})).json();
  assert.equal(listed.items.length<=30,true);
  assert.ok(listed.items.some((item:{id:string})=>item.id===latest.hourly.id));
  assert.equal(statusCalls,0);
  const lookedUp=await postJson(base,headers,'/api/reports/lookups',{id:latest.hourly.id});
  assert.equal(lookedUp.status,200);
  assert.equal((await lookedUp.json()).id,latest.hourly.id);
  assert.equal((await fetch(`${base}/api/reports/${encodeURIComponent(latest.hourly.id)}`,{headers})).status,404);
  const missing=await postJson(base,headers,'/api/reports/lookups',{id:'missing-report'});
  assert.equal(missing.status,404);
  assert.equal((await missing.json()).error.code,'not-found');
  const badLimit=await postJson(base,headers,'/api/reports/queries',{limit:-1});
  assert.equal(badLimit.status,422);
  assert.equal((await badLimit.json()).error.code,'invalid-value');
  const badKind=await postJson(base,headers,'/api/reports/queries',{kind:'bogus'});
  assert.equal(badKind.status,422);
  assert.equal((await badKind.json()).error.code,'invalid-value');
  const unknownField=await postJson(base,headers,'/api/reports/queries',{limit:1,extra:true});
  assert.equal(unknownField.status,422);
  assert.deepEqual(await unknownField.json(),{error:{code:'unknown-field',message:'Unknown field',details:['extra']}});
  const media=await fetch(`${base}/api/reports/queries`,{method:'POST',headers,body:'{}'});
  assert.equal(media.status,415);
  assert.equal((await media.json()).error.code,'unsupported-media-type');
  const arrayBody=await postJson(base,headers,'/api/reports/queries',[]);
  assert.equal(arrayBody.status,400);
  assert.equal((await arrayBody.json()).error.code,'invalid-body');
  const nullBody=await postJson(base,headers,'/api/reports/queries',null);
  assert.equal(nullBody.status,400);
  assert.equal((await nullBody.json()).error.code,'invalid-body');
  const scalar=await postJson(base,headers,'/api/reports/queries',1);
  assert.equal(scalar.status,400);
  assert.equal((await scalar.json()).error.code,'invalid-body');
  const syntax=await fetch(`${base}/api/reports/lookups`,{method:'POST',headers:{...headers,'content-type':'application/json'},body:'{'});
  assert.equal(syntax.status,400);
  assert.equal((await syntax.json()).error.code,'invalid-body');
  const postedQuery=await fetch(`${base}/api/reports/queries?limit=1`,{method:'POST',headers:{...headers,'content-type':'application/json'},body:'{}'});
  assert.equal(postedQuery.status,400);
  assert.equal((await postedQuery.json()).error.code,'invalid-query');
  const getBody=await rawRequest(base,'/api/reports',{method:'GET',headers:{...headers,'content-type':'application/json'},body:'{}'});
  assert.equal(getBody.status,400);
  assert.equal(getBody.json.error.code,'invalid-query');
  const exactLimit=await fetch(`${base}/api/reports/queries`,{method:'POST',headers:{...headers,'content-type':'application/json; charset=utf-8'},body:`${' '.repeat(64*1024-2)}{}`});
  assert.equal(exactLimit.status,200);
  const oversized=await fetch(`${base}/api/market-history/queries`,{method:'POST',headers:{...headers,'content-type':'application/json'},body:Buffer.alloc(64*1024+1,0x20)});
  assert.equal(oversized.status,413);
  assert.equal((await oversized.json()).error.code,'body-too-large');
  const health=await fetch(`${base}/healthz`);
  assert.equal(health.status,200);
  assert.deepEqual(await health.json(),{status:'ok',mode:'live'});
  const html=await fetch(base);assert.equal(html.status,200);assert.match(html.headers.get('content-security-policy')!,/frame-ancestors 'none'/);
  assert.equal(html.headers.get('cache-control'),'no-store');
  assert.equal((await fetch(`${base}/.env`)).status,404);
  assert.equal((await (await fetch(`${base}/api/status`,{headers})).json()).mode,'live');
  assert.equal(statusCalls,1);
  await assert.rejects(createMacroHttpServer({store,status:async()=>({})}),/invalid-access-token/);
});

test('a failed round warns with the public retryable class and does not admit another input',async t=>{
  const lines:string[]=[];
  const original=console.error;
  console.error=(...args:unknown[])=>{
    const line=args.map(String).join(' ');
    if(line.startsWith('macro-observatory failed round '))lines.push(line);
    else original.apply(console,args);
  };
  t.after(()=>{console.error=original;});
  const failing:ProviderProtocol={async *stream(request){
    const task=request.payload.messages.find(message=>message.role==='user')?.content.match(/"task":"(hourly|daily)"/)?.[1];
    if(task==='hourly')throw new ModelError('transport',true);
    if(task==='daily')throw new ModelError('model-error');
    throw new ModelError('model-error');
  }};
  const f=await fixture(t,{protocol:failing});
  const first=await f.open();
  await settle(first);
  const hourly=first.sessions.get('hourly')!,daily=first.sessions.get('daily')!;
  assert.equal(hourly.turns().length,1);
  assert.equal(daily.turns().length,1);
  const hourlyLine=lines.filter(line=>line.includes(`sessionId=${hourly.sessionId}`));
  const dailyLine=lines.filter(line=>line.includes(`sessionId=${daily.sessionId}`));
  assert.equal(hourlyLine.length,1);
  assert.equal(dailyLine.length,1);
  assert.match(hourlyLine[0],/requestId=hourly-start code=transport scheduledAt=\d{4}-\d{2}-\d{2}T\S+ retryable=true$/);
  assert.match(dailyLine[0],/requestId=daily-start code=model-error scheduledAt=\d{4}-\d{2}-\d{2}T\S+ retryable=false$/);
  await first.close();
  lines.length=0;
  const second=await f.open();
  await settle(second);
  const nextHourly=second.sessions.get('hourly')!,nextDaily=second.sessions.get('daily')!;
  assert.equal(nextHourly.turns().length,1);
  assert.equal(nextDaily.turns().length,1);
  assert.equal(lines.filter(line=>line.includes(`sessionId=${nextHourly.sessionId}`)&&line.includes('code=transport')).length,1);
  assert.equal(lines.filter(line=>line.includes(`sessionId=${nextDaily.sessionId}`)&&line.includes('code=model-error')).length,1);
});

function postJson(base:string,headers:Record<string,string>,path:string,body:unknown) {
  return fetch(`${base}${path}`,{method:'POST',headers:{...headers,'content-type':'application/json'},body:JSON.stringify(body)});
}

function rawRequest(base:string,path:string,options:{method:string;headers:Record<string,string>;body?:string}) {
  const target=new URL(base),headers={...options.headers};
  if(options.body!==undefined)headers['content-length']=String(Buffer.byteLength(options.body));
  return new Promise<{status:number;json:{error:{code:string}}}>((resolve,reject)=>{
    const request=httpRequest({hostname:target.hostname,port:target.port,path,method:options.method,headers},response=>{
      const chunks:Buffer[]=[];
      response.on('data',chunk=>chunks.push(Buffer.from(chunk)));
      response.once('end',()=>resolve({status:response.statusCode??0,json:JSON.parse(Buffer.concat(chunks).toString())}));
    });
    request.once('error',reject);
    request.end(options.body);
  });
}
