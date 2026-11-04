import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, readFile, appendFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { createAgentServer, defineGenerationChannel, defineWorkflowChannel, defineInteractiveChannel, ModelError } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { Provider, ProviderProtocol, UsageField, Principal } from '../src/types.js';
import type { ServerOptions } from '../src/core.js';
import {validateSessionRecordsFull} from '../src/core/records/validation.js';
import type {Attempt} from '../src/core/records/records.js';
import { mergeUsage } from '../src/util.js';
import { usageTotals } from '../src/usage.js';

const principal:Principal={namespace:'test',id:'usage',scope:'all'};
const provider:Provider={id:'gateway',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'org/Model',wireModelId:'same-wire',contextTokens:8192,maxOutputTokens:256},{id:'alias',wireModelId:'same-wire',contextTokens:8192,maxOutputTokens:256}]};
const role=(model='gateway/org/Model')=>({model,instructions:'Answer.',sampling:{maxOutputTokens:128}});
const generation=(model='gateway/org/Model')=>defineGenerationChannel({name:'usage',version:'1',generate:role(model),readOutput:text=>text});
const successful:ProviderProtocol={async *stream(){yield {type:'result',text:'ok',stop:'stop',usage:{input:100,output:20,cacheRead:90,cacheWrite:5,reasoning:3},finalFields:['input','output','cacheRead','cacheWrite','reasoning']};}};
async function fixture(t:test.TestContext,options:Partial<ServerOptions>={}) {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-usage-'));
  const channels=options.channels??[generation()];
  const base:ServerOptions={dataDir,implementationHashes:options.implementationHashes??Object.fromEntries(channels.map(channel=>[channel.name,'e'.repeat(64)])),channels,providers:[provider],authorize:()=>true,resolveCredential:()=> 'secret',protocol:successful,...options};
  const servers:Awaited<ReturnType<typeof createAgentServer>>[]=[];
  const open=async(overrides:Partial<ServerOptions>={})=>{const server=await createAgentServer({...base,...overrides});servers.push(server);return server;};
  const server=await open();t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await server.createSession({channel:'usage',sessionId:randomUUID(),principal});
  return {server,session,dataDir,open};
}
const attempt=(usage:Attempt['usage'],finalFields:UsageField[]=Object.keys(usage) as UsageField[]):Attempt=>({requestRef:'r',number:1,recordedAt:1,usage,finalFields});
const gate=()=>{let resolve!:()=>void;return {promise:new Promise<void>(r=>{resolve=r;}),resolve:()=>resolve()};};

test('provider/model strings select exact catalog identities independently of shared wire names',async t=>{
  const seen:string[]=[],access:string[]=[],other={...provider,id:'other'};
  const workflow=defineWorkflowChannel({name:'usage',version:'1',readOutput:text=>text,execute:{configurations:{a:role(),b:role('gateway/alias'),c:role('other/org/Model')},initial:():number=>0,async advance(index,ctx){
    const name=['a','b','c'][index],answer=await ctx.request(name,name,'question');if(answer.status!=='completed')return;
    if(index<2)await ctx.save(index+1);else await ctx.finish('done');
  }}});
  const f=await fixture(t,{channels:[workflow],providers:[provider,other],authorize:a=>{if(a.model)access.push(a.model);return true;},protocol:{async *stream(request){seen.push(request.payload.model);yield* successful.stream(request,new AbortController().signal);}}});
  await(await f.session.submit({branchId:'main',requestId:'one',content:'question'})).wait();
  const usage=await f.session.usage();assert.deepEqual(seen,['same-wire','same-wire','same-wire']);
  assert.deepEqual(usage.byModel.map(row=>row.model),['gateway/alias','gateway/org/Model','other/org/Model']);
  assert.equal(usage.totals.tokens.total,360);assert.ok(access.includes('gateway/org/Model'));assert.ok(access.includes('other/org/Model'));
  const text=await readFile(join(f.dataDir,'usage','sessions',f.session.sessionId,'main.jsonl'),'utf8');assert.match(text,/"model":"gateway\/org\/Model"/);assert.match(text,/"model":"same-wire"/);
  assert.equal(usage.totals.cache.hitRate,.9);
});

test('catalog rejects malformed, duplicate and approximate identities without fallback',async t=>{
  for(const key of ['Model','gateway/','/Model'])assert.throws(()=>generation(key),/invalid-model/);
  const f=await fixture(t);await f.server.close();
  for(const key of ['Gateway/org/Model','gateway/org/model','gateway/org%2FModel',' gateway/org/Model','gateway/same-wire'])await assert.rejects(f.open({channels:[generation(key)]}),/unknown-model/);
  await assert.rejects(f.open({providers:[provider,provider]}),/duplicate-provider/);
  await assert.rejects(f.open({providers:[{...provider,models:[provider.models[0],provider.models[0]]}]}),/invalid-models/);
  await assert.rejects(f.open({providers:[{...provider,id:'with/slash'}]}),/invalid-provider/);
});

test('per-field final confirmation preserves observations, accepts correction and rejects the entire conflicting event',()=>{
  const temporary=mergeUsage({usage:{},finalFields:[]},{input:100,cacheRead:200,output:12});
  const final=mergeUsage(temporary,{input:100,output:10},['input','output']);
  assert.deepEqual(final,{usage:{input:100,cacheRead:200,output:10},finalFields:['input','output']});
  assert.deepEqual(mergeUsage(final,{cacheRead:60},['cacheRead']),{usage:{input:100,cacheRead:60,output:10},finalFields:['input','output','cacheRead']});
  assert.deepEqual(mergeUsage(final,{output:10}),final);
  for(const [value,fields] of [[{total:1},[]],[{output:11,cacheWrite:5},[]],[{},['input']],[{cacheRead:200},['cacheRead']],[{reasoning:11},['reasoning']],[{input:-1},[]],[{output:1.5},[]],[{input:Number.MAX_SAFE_INTEGER+1},[]],[{input:1},['unknown']]] as const)assert.throws(()=>mergeUsage(final,value as Attempt['usage'],fields as unknown as UsageField[]),/invalid-usage/);
  assert.deepEqual(mergeUsage({usage:{},finalFields:[]},{input:1},['input','input']),{usage:{input:1},finalFields:['input']});
  assert.equal(usageTotals([attempt({input:1},['input','input'])]).tokens.input.finalAttempts,1);
  assert.equal(final.usage.cacheWrite,undefined);
});

test('Metric, cache coverage, zero and overflow use the common arithmetic contract',()=>{
  const first=attempt({input:100,output:20,cacheRead:90}),second=attempt({input:900,output:30});
  let totals=usageTotals([first,second]);assert.equal(totals.tokens.total,1050);assert.deepEqual(totals.cache,{eligibleAttempts:1,eligibleInputTokens:100,hitTokens:90,hitRate:.9,attemptCoverage:.5,inputCoverage:.1,nonReadInputTokens:null});
  totals=usageTotals([first,attempt({input:900,output:30,cacheRead:0})]);assert.equal(totals.cache.hitRate,.09);assert.equal(totals.cache.nonReadInputTokens,910);
  assert.equal(usageTotals([]).tokens.cacheWrite.observed,0);assert.equal(usageTotals([attempt({})]).tokens.input.observed,null);assert.equal(usageTotals([attempt({})]).tokens.total,null);
  assert.deepEqual(usageTotals([attempt({input:0,cacheRead:0})]).cache,{eligibleAttempts:1,eligibleInputTokens:0,hitTokens:0,hitRate:null,attemptCoverage:1,inputCoverage:null,nonReadInputTokens:0});
  assert.throws(()=>usageTotals([attempt({input:Number.MAX_SAFE_INTEGER}),attempt({input:1})]),/usage-overflow/);
  assert.throws(()=>usageTotals([attempt({input:Number.MAX_SAFE_INTEGER,output:1})]),/usage-overflow/);
});

test('invalid usage events preserve earlier confirmed values and do not adopt another field',async t=>{
  const f=await fixture(t,{protocol:{async *stream(){yield {type:'usage',usage:{input:100,output:10},finalFields:['input','output']};yield {type:'usage',usage:{output:11,cacheWrite:5},finalFields:['output','cacheWrite']};yield {type:'result',text:'unreachable',stop:'stop'};}}});
  assert.deepEqual(await(await f.session.submit({requestId:'one',content:'question'})).wait(),{status:'failed',code:'invalid-usage'});
  const usage=await f.session.usage();assert.equal(usage.totals.tokens.total,110);assert.equal(usage.totals.tokens.cacheWrite.observed,null);assert.equal(usage.totals.attempts,1);
});

test('usage scopes and HTTP reject unsupported parameters and keep explicit nulls',async t=>{
  const f=await fixture(t);const http=createHttpServer(f.server,()=>principal);http.listen(0,'127.0.0.1');await once(http,'listening');t.after(()=>new Promise<void>(resolve=>http.close(()=>resolve())));
  const url=`http://127.0.0.1:${(http.address() as {port:number}).port}/channels/usage/sessions/${f.session.sessionId}/usage`;
  assert.equal((await f.session.usage()).totals.attempts,0);
  await(await f.session.submit({requestId:'one',content:'question'})).wait();
  const usage=await f.session.usage({requestId:'one'});assert.equal(usage.totals.tokens.total,120);
  assert.deepEqual(await (await fetch(url+'?requestId=one')).json(),usage);
  for(const query of ['?investigationRef=conversation:scan','?from=0','?branch=main','?groupBy=model','?requestId=one&requestId=one']){const response=await fetch(url+query);assert.equal(response.status,400);assert.equal((await response.json()).error.code,'invalid-usage-scope');}
  for(const query of ['?requestId=missing','?requestId=one&investigationRef=conversation:missing']){const response=await fetch(url+query);assert.equal(response.status,404);assert.equal((await response.json()).error.code,'usage-scope-not-found');}
});

test('read statistics survive missing catalog and implementation without touching credentials or evidence authorization',async t=>{
  const f=await fixture(t);await(await f.session.submit({requestId:'one',content:'question'})).wait();const original=await f.session.usage();await f.server.close();
  let checks=0;const restored=await f.open({channels:[],providers:[],implementationHashes:{},authorize:access=>{checks++;assert.equal(access.tool,undefined);return true;},resolveCredential:()=>{throw new Error('credential read');},protocol:{async *stream(){throw new Error('resumed');}}});
  const session=await restored.openSession({channel:'usage',sessionId:f.session.sessionId,principal});assert.deepEqual(await session.usage(),original);assert.ok(checks>=3);
  const file=join(f.dataDir,'usage','sessions',session.sessionId,'main.jsonl');await restored.close();await appendFile(file,'{"version":1');
  const readOnly=await f.open({channels:[],providers:[]});const handle=await readOnly.openSession({channel:'usage',sessionId:session.sessionId,principal});assert.deepEqual(await handle.usage(),original);assert.ok((await readFile(file,'utf8')).endsWith('{"version":1'));
});

test('usage binds an immutable snapshot before authorization and rechecks permission and close before delivery',async t=>{
  let block=false,deny=false,entered=gate(),release=gate();
  const f=await fixture(t,{protocol:{async *stream(){yield {type:'result',text:'ok',stop:'stop',usage:{input:100,output:20,cacheRead:90},finalFields:['input','output']};}},authorize:async access=>{if(block&&access.action==='read'){entered.resolve();await release.promise;}return !deny;}});
  await(await f.session.submit({requestId:'one',content:'question'})).wait();
  const stored=(f.session as any).stored,journal=stored.journal;const [id,value]=[...journal.records].find(([id]:[string,unknown])=>id.startsWith('attempt:')) as [string,Attempt];
  block=true;const oldSeq=journal.seq,pending=f.session.usage();await entered.promise;
  await journal.commit(()=>[{id,value:{...value,usage:{...value.usage,cacheRead:95}}}]);
  block=false;release.resolve();const snapshot=await pending;assert.equal(snapshot.snapshot.commitSeq,oldSeq);assert.equal(snapshot.totals.tokens.cacheRead.observed,90);const newer=await f.session.usage();assert.equal(newer.snapshot.commitSeq,oldSeq+1);assert.equal(newer.totals.tokens.cacheRead.observed,95);
  entered=gate();release=gate();block=true;const forbidden=f.session.usage();await entered.promise;deny=true;block=false;release.resolve();await assert.rejects(forbidden,/forbidden/);
  deny=false;entered=gate();release=gate();block=true;const closed=f.session.usage();await entered.promise;await f.session.close();block=false;release.resolve();await assert.rejects(closed,/session-closed/);
});

test('rewind retains physical attempts exactly once and read indexes rebuild from JSONL',async t=>{
  const channel=defineInteractiveChannel({name:'usage',version:'1',conversation:role()});
  const f=await fixture(t,{channels:[channel]});const point=(await f.session.safePoints()).items[0];
  await(await f.session.submit({branchId:'main',requestId:'one',content:'question'})).wait();
  const rewind=await f.session.rewind({operationId:'fork',pointId:point.pointId,expectedHead:(await f.session.view()).branch!});
  assert.equal((await f.session.usage()).totals.attempts,1);
  await(await f.session.submit({branchId:rewind.branch.branchId,requestId:'two',content:'question'})).wait();
  const all=await f.session.usage();assert.equal(all.totals.attempts,2);assert.equal(all.totals.tokens.total,240);
  assert.equal((await f.session.usage({requestId:'one'})).totals.attempts,1);assert.equal((await f.session.usage({requestId:'two'})).totals.attempts,1);
  await assert.rejects(f.session.usage({requestId:'two',investigationRef:'conversation:main'}),/usage-scope-not-found/);
  await f.server.close();const restored=await f.open();const handle=await restored.openSession({channel:'usage',sessionId:f.session.sessionId,principal});assert.deepEqual(await handle.usage(),all);
});

test('same catalog key with a changed wire mapping blocks resume while old identity stays readable',async t=>{
  const started=gate(),release=gate();let calls=0;
  const f=await fixture(t,{protocol:{async *stream(){calls++;started.resolve();await release.promise;yield {type:'result',text:'late',stop:'stop'};}}});
  await f.session.submit({requestId:'one',content:'question'});await started.promise;await f.server.close();release.resolve();
  const changed={...provider,models:provider.models.map(model=>({...model,wireModelId:'different-wire'}))};
  const restored=await f.open({providers:[changed]});const handle=await restored.openSession({channel:'usage',sessionId:f.session.sessionId,principal});await handle.resume();
  assert.equal((await handle.view()).latestInput?.progress.phase,'implementation-unavailable');
  const usage=await handle.usage();assert.equal(usage.byModel[0].model,'gateway/org/Model');assert.equal(usage.totals.attempts,1);assert.equal(usage.totals.tokens.total,null);assert.equal(calls,1);
});

test('failed retries each retain confirmed usage and aggregate overflow is a public 503',async t=>{
  let calls=0;
  const f=await fixture(t,{protocol:{async *stream(){calls++;yield {type:'usage',usage:{input:calls===1?Number.MAX_SAFE_INTEGER:1,output:0},finalFields:['input','output']};if(calls===1)throw new ModelError('transport',true);yield {type:'result',text:'ok',stop:'stop'};}}});
  assert.equal((await(await f.session.submit({requestId:'one',content:'question'})).wait()).status,'completed');assert.equal(calls,2);
  await assert.rejects(f.session.usage(),error=>error instanceof Error&&'status' in error&&error.status===503&&error.message==='usage-overflow');
  const http=createHttpServer(f.server,()=>principal);http.listen(0,'127.0.0.1');await once(http,'listening');t.after(()=>new Promise<void>(resolve=>http.close(()=>resolve())));
  const response=await fetch(`http://127.0.0.1:${(http.address() as {port:number}).port}/channels/usage/sessions/${f.session.sessionId}/usage`);assert.equal(response.status,503);assert.equal((await response.json()).error.code,'usage-overflow');
});

test('base numeric access opens a handle and reads usage when model and knowledge reads are denied',async t=>{
  let restricted=false;
  const channel=defineGenerationChannel({name:'usage',version:'1',knowledge:[{source:'private',text:'private body'}],generate:role(),readOutput:text=>text});
  const f=await fixture(t,{channels:[channel],authorize:access=>!restricted||access.action!=='read'||access.sources.length===0&&access.model===undefined});
  await(await f.session.submit({requestId:'one',content:'question'})).wait();const result=await f.session.usage();restricted=true;
  const handle=await f.server.openSession({channel:'usage',sessionId:f.session.sessionId,principal});assert.deepEqual(await handle.usage(),result);await assert.rejects(handle.view(),/forbidden/);
});


test('full replay and hot candidates reject missing identity, orphan attempts and dropped observations',async t=>{
  const f=await fixture(t,{protocol:{async *stream(){yield {type:'result',text:'ok',stop:'stop',usage:{input:100,output:20,cacheRead:90},finalFields:['input','output']};}}});
  await(await f.session.submit({requestId:'one',content:'question'})).wait();
  const journal=(f.session as any).stored.journal,records=journal.records as ReadonlyMap<string,unknown>,request=records.get('request') as any,attempt=records.get('attempt:1') as Attempt;
  for(const [id,value] of [
    ['request',(({model,...value})=>value)(request)],
    ['request',{...request,model:'gateway/alias'}],
    ['attempt:1',{...attempt,usage:{input:100,output:20}}],
    ['attempt:1',{...attempt,requestRef:'missing'}],
    ['attempt:1',(({finalFields,...value})=>({...value,usageFinal:true}))(attempt)],
  ] as [string,unknown][]) {
    const changed=new Map(records);changed.set(id,value);assert.throws(()=>validateSessionRecordsFull(changed,records),/corrupt-session/);
    await assert.rejects(journal.commit(()=>[{id,value}]),/corrupt-session/);
  }
  assert.equal((await f.session.usage()).totals.tokens.cacheRead.observed,90);
});

test('same wire model cannot bypass authorization of the selected catalog key',async t=>{
  let denied=false,calls=0;
  const f=await fixture(t,{channels:[generation('gateway/alias')],authorize:access=>!(denied&&access.model==='gateway/alias'),protocol:{async *stream(){calls++;yield {type:'result',text:'ok',stop:'stop'};}}});denied=true;
  await assert.rejects(f.session.submit({requestId:'one',content:'question'}),/forbidden/);assert.equal(calls,0);assert.equal((await f.session.usage()).totals.attempts,0);
});

test('input final confirmation survives transport failure and a valueless declaration is invalid usage',async t=>{
  for(const invalid of [false,true]) {
    const f=await fixture(t,{protocol:{async *stream(){yield {type:'usage',usage:{input:100,cacheRead:60},finalFields:['input','cacheRead']};if(invalid)yield {type:'result',text:'no',stop:'stop',finalFields:['output']};else throw new ModelError('transport');}}});
    assert.deepEqual(await(await f.session.submit({requestId:'one',content:'question'})).wait(),{status:'failed',code:invalid?'invalid-usage':'transport'});
    const usage=await f.session.usage();assert.equal(usage.totals.tokens.input.finalAttempts,1);assert.equal(usage.totals.tokens.output.observed,null);assert.equal(usage.totals.cache.hitRate,.6);assert.equal(usage.totals.tokens.total,null);
  }
});
