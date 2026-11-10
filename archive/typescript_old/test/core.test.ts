import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, appendFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { createServer } from 'node:http';
import { createAgentServer, chatCompletions, defineGenerationChannel, defineTool, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import type { ServerOptions, AgentServer } from '../src/core.js';
import type { Provider, ProviderProtocol, ModelEvent, ModelRequest, Principal, Json } from '../src/types.js';

const owner:Principal={namespace:'test',id:'a',scope:'team'};
const other:Principal={namespace:'test',id:'b',scope:'team'};
const hash='a'.repeat(64);
const provider:Provider={id:'primary',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:8192,maxOutputTokens:1024}]};
const makeChannel=(extra:Record<string,unknown>={})=>defineGenerationChannel({name:'text',version:'1',knowledge:[{source:'manual',text:'Fixed knowledge'}],generate:{model:'primary/text',instructions:'Original instructions',sampling:{maxOutputTokens:256}},readOutput:(text:string)=>{if(!text.trim())throw 0;return {text};},...extra});
const success:ProviderProtocol={async *stream(){yield {type:'result',text:'answer',stop:'stop'};}};
async function until(predicate:()=>boolean|Promise<boolean>) {for(let i=0;i<400;i++){if(await predicate())return;await delay(5);}throw new Error('Condition timed out');}
async function setup(t:test.TestContext, options:Partial<ServerOptions>={}) {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-core-'));
  const channels=options.channels??[makeChannel()];
  const defaults:ServerOptions={dataDir,channels,providers:[provider],implementationHashes:options.implementationHashes??Object.fromEntries(channels.map(channel=>[channel.name,hash])),authorize:()=>true,resolveCredential:()=> 'not-a-real-secret',protocol:success,...options};
  const servers:AgentServer[]=[];
  async function open(overrides:Partial<ServerOptions>={}) {const merged={...defaults,...overrides};merged.implementationHashes=overrides.implementationHashes??Object.fromEntries(merged.channels.map(channel=>[channel.name,hash]));const server=await createAgentServer(merged);servers.push(server);return server;}
  const core=await open();
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  return {core,dataDir,open};
}
async function create(core:AgentServer,principal=owner) {return core.createSession({channel:'text',sessionId:randomUUID(),principal});}
function deferred() {let resolve!:()=>void;const promise=new Promise<void>(r=>resolve=r);return {promise,resolve};}

test('one durable generation; duplicate IDs and normal reads do not resample',async t=>{
  let calls=0,parses=0;
  const {core,dataDir}=await setup(t,{channels:[makeChannel({parseInput:(value:unknown)=>{parses++;return String(value);}})],protocol:{async *stream(){calls++;yield {type:'usage',usage:{input:11,output:1}};yield {type:'usage',usage:{input:11,output:5},finalFields:['input', 'output']};yield {type:'result',text:'ok',stop:'stop',usage:{input:11,output:5},finalFields:['input', 'output']};}}});
  const session=await create(core);
  const receipt=await session.submit({requestId:'q1',content:'hello'});
  assert.equal(receipt.input?.status,'accepted');
  assert.deepEqual(await receipt.wait(),{status:'completed',output:{text:'ok'}});
  const again=await session.submit({requestId:'q1',content:'different'});
  assert.equal(again.created,false);assert.equal(again.input?.status,'completed');
  assert.equal(calls,1);assert.equal(parses,1);
  await assert.rejects(session.submit({requestId:'q2',content:'new'}),/input-limit/);
  const lines=(await readFile(join(dataDir,'text','sessions',session.sessionId,'main.jsonl'),'utf8')).trim().split('\n').map(s=>JSON.parse(s));
  const attempts=lines.flatMap(row=>row.changes).filter(change=>change.id==='attempt:1');
  assert.deepEqual(attempts.at(-1).value.usage,{input:11,output:5});
  assert.deepEqual(attempts.at(-1).value.finalFields,['input','output']);
  assert.equal(new Set(attempts.map(a=>a.value.recordedAt)).size,1);
  assert.ok(!JSON.stringify(lines).includes('not-a-real-secret'));
});

test('response and context check basic read before locating a request reference',async t=>{
  let denyAll=false,denyMaterial=false;
  const {core}=await setup(t,{authorize:access=>access.action!=='read'||!(denyAll||denyMaterial&&access.sources.includes('manual'))});
  const session=await create(core);await(await session.submit({requestId:'reference-order',content:'hello'})).wait();
  const known=(await session.activity()).requests[0]!.requestRef,unknown=randomUUID();
  denyMaterial=true;
  for(const ref of [known,unknown])for(const method of ['response','context'] as const) {
    if(ref===known)await assert.rejects(session[method](ref),error=>(error as ServiceError).code==='forbidden');
    else await assert.rejects(session[method](ref),error=>(error as ServiceError).code==='response-not-found'||(error as ServiceError).code==='request-not-found');
  }
  denyAll=true;
  for(const ref of [known,unknown])for(const method of ['response','context'] as const)
    await assert.rejects(session[method](ref),error=>(error as ServiceError).code==='forbidden');
});

test('two identities cannot share a session; concurrent create preserves owner',async t=>{
  const {core}=await setup(t);const id=randomUUID();
  const results=await Promise.allSettled([core.createSession({channel:'text',sessionId:id,principal:owner}),core.createSession({channel:'text',sessionId:id,principal:other})]);
  assert.equal(results.filter(r=>r.status==='fulfilled').length,1);
  const result=results.find(r=>r.status==='fulfilled')!;
  if(result.status==='fulfilled')assert.equal((await result.value.view()).sessionId,id);
});

test('invalid input does not occupy the only input slot',async t=>{
  const {core}=await setup(t);const session=await create(core);
  await assert.rejects(session.submit({requestId:'bad',content:''}),/invalid-input/);
  assert.equal((await(await session.submit({requestId:'good',content:'valid'})).wait()).status,'completed');
});

test('session pagination follows creation order and omits sessions outside current read access',async t=>{
  let denyOldContent=false;
  const {core}=await setup(t,{authorize:a=>!(denyOldContent&&a.action==='read'&&a.sources.includes('manual'))});
  const first=await core.createSession({channel:'text',sessionId:'ffffffff-ffff-4fff-8fff-ffffffffffff',principal:owner});
  await delay(2);
  const second=await core.createSession({channel:'text',sessionId:'00000000-0000-4000-8000-000000000000',principal:owner});
  await create(core,other);
  const page=await core.listSessions({channel:'text',principal:owner,limit:1});
  assert.deepEqual(page.items.map(v=>v.sessionId),[first.sessionId]);assert.equal(page.cursor,first.sessionId);
  const next=await core.listSessions({channel:'text',principal:owner,cursor:page.cursor,limit:200});
  assert.deepEqual(next.items.map(v=>v.sessionId),[second.sessionId]);assert.equal(next.cursor,undefined);
  denyOldContent=true;
  assert.deepEqual((await core.listSessions({channel:'text',principal:owner})).items,[]);
  await assert.rejects(core.listSessions({channel:'text',principal:owner,cursor:randomUUID()}),/invalid-cursor/);
  await assert.rejects(core.listSessions({channel:'text',principal:owner,limit:201}),/invalid-limit/);
});

test('model tools, truncation, and invalid output fail without repair calls',async t=>{
  for(const mode of ['tools','length','empty'] as const) {
    let calls=0;
    const {core}=await setup(t,{protocol:{async *stream(){calls++;yield {type:'result',text:mode==='empty'?'':'text',stop:mode==='empty'?'stop':mode};}}});
    const session=await create(core);const result=await(await session.submit({requestId:'q',content:'x'})).wait();
    assert.equal(result.status,'failed');assert.equal(calls,1);
  }
});

test('wire tool calls paired with a stop finish fail the request without executing tools',async t=>{
  let executions=0;
  const probe=defineTool<Record<string,never>,Json>({
    name:'probe',description:'Count executions.',
    parameters:{type:'object',properties:{},additionalProperties:false},
    sources:[],
    parseArguments:value=>value as Record<string,never>,
    execute:()=>{executions++;return {data:{executed:true}};},
  });
  const channel=defineWorkflowChannel<string,{report:string},{phase:'ask'}>({
    name:'probe-wire',version:'1',tools:['probe'],
    readOutput:text=>({report:text}),
    execute:{
      configurations:{responder:{model:'primary/text',instructions:'Answer directly.',sampling:{maxOutputTokens:64}}},
      initial:()=>({phase:'ask'}),
      advance:async(_checkpoint,ctx)=>{await ctx.request('answer','responder',ctx.input);},
    },
  });
  const server=createServer((_request,response)=>{
    response.writeHead(200,{'content-type':'text/event-stream'});
    response.end([
      'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-1","function":{"name":"probe","arguments":"{}"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''));
  });
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert(address&&typeof address!=='string');
  t.after(async()=>{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));});
  const {core}=await setup(t,{channels:[channel],registeredTools:[probe],protocol:chatCompletions,providers:[{...provider,baseUrl:`http://127.0.0.1:${address.port}/v1`}]});
  const session=await core.createSession({channel:'probe-wire',sessionId:randomUUID(),principal:owner});
  const result=await(await session.submit({branchId:'main',requestId:'wire-stop-tools',content:'x'})).wait();
  assert.deepEqual(result,{status:'failed',code:'unexpected-tool-call'});
  assert.equal(executions,0);
});

test('full context budget rejects before sampling',async t=>{
  let calls=0;const {core}=await setup(t,{protocol:{async *stream(){calls++;yield {type:'result',text:'x',stop:'stop'};}}});
  const session=await create(core);
  assert.deepEqual(await(await session.submit({requestId:'q',content:'长'.repeat(9000)})).wait(),{status:'failed',code:'context-budget'});
  assert.equal(calls,0);
});

test('structured ServiceError details persist to result, history, watch, and cold reads',async t=>{
  const details={constraint:'material-read',conversationId:'c-1'};
  const channel=makeChannel({readOutput:()=>{throw new ServiceError('conversation-forbidden',403,details);}});
  const {core,open}=await setup(t,{channels:[channel]});const session=await create(core);
  const receipt=await session.submit({requestId:'structured',content:'x'});
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'conversation-forbidden',details});
  assert.deepEqual((await session.findInput('structured'))?.error,{code:'conversation-forbidden',message:'conversation-forbidden',details});
  const events=[];for await(const event of session.watch({requestId:'structured'}))events.push(event);
  assert.deepEqual(events.at(-1)?.input.error,{code:'conversation-forbidden',message:'conversation-forbidden',details});
  const terminalCommit=(await session.findInput('structured'))!.commitSeq;
  assert.equal((await session.cancel()).status,'failed');
  assert.equal((await session.findInput('structured'))!.commitSeq,terminalCommit);
  await core.close();const recovered=await open();const cold=await recovered.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.deepEqual((await cold.findInput('structured'))?.error,{code:'conversation-forbidden',message:'conversation-forbidden',details});
  assert.deepEqual(await cold.submission('structured').wait(),{status:'failed',code:'conversation-forbidden',details});
});

test('finite retries use frozen payload and separate attempts',async t=>{
  const payloads:unknown[]=[];let calls=0;
  const {core}=await setup(t,{protocol:{async *stream(request){payloads.push(request.payload);calls++;if(calls===1)throw new ModelError('transport',true);yield {type:'result',text:'ok',stop:'stop'};}}});
  const session=await create(core);assert.equal((await(await session.submit({requestId:'q',content:'x'})).wait()).status,'completed');
  assert.equal(calls,2);assert.deepEqual(payloads[0],payloads[1]);
});

test('cancel beats late success/tools and does not require material read permission',async t=>{
  const started=deferred(),release=deferred();let readable=true;
  const {core}=await setup(t,{authorize:a=>a.action==='read'?readable:true,protocol:{async *stream(){started.resolve();await release.promise;yield {type:'result',text:'late',stop:'tools'};}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;
  readable=false;
  const cancellation=await core.openSession({channel:'text',sessionId:session.sessionId,principal:owner,access:'cancel'});
  const stopped=await cancellation.cancel();assert.equal(stopped.status,'cancelled');
  release.resolve();readable=true;await delay(5);
  assert.equal((await session.findInput('q'))?.error?.code,'cancelled');
});

test('success before cancellation remains success without rewriting the log',async t=>{
  const {core}=await setup(t);const session=await create(core);await(await session.submit({requestId:'q',content:'x'})).wait();
  const seq=(await session.view()).commitSeq;assert.equal((await session.cancel()).status,'completed');assert.equal((await session.view()).commitSeq,seq);
});

test('reading a saved result can be denied without changing its terminal state',async t=>{
  let readable=true;
  const {core}=await setup(t,{authorize:a=>a.action==='read'?readable:true});const session=await create(core);
  await(await session.submit({requestId:'q',content:'x'})).wait();readable=false;
  await assert.rejects(session.findInput('q'),/forbidden/);readable=true;
  assert.equal((await session.findInput('q'))?.status,'completed');
});

test('unknown authorization blocks; only explicit resume continues and duplicates do not fork',async t=>{
  let execute:boolean|'unknown'=true,calls=0;
  const started=deferred(),release=deferred();
  const {core}=await setup(t,{authorize:a=>a.action==='execute'?execute:true,protocol:{async *stream(){calls++;started.resolve();await release.promise;yield {type:'result',text:'ok',stop:'stop'};}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;
  execute='unknown';release.resolve();await until(async()=>(await session.findInput('q'))?.status==='blocked');
  execute=true;
  await session.findInput('q');await session.submit({requestId:'q',content:'changed'});assert.equal(calls,1);assert.equal((await session.findInput('q'))?.status,'blocked');
  await Promise.all([session.resume(),session.resume()]);
  assert.equal((await session.submission('q').wait()).status,'completed');assert.equal(calls,1);
});

test('confirmed execution revocation fails and reauthorization cannot revive it',async t=>{
  let execute=true,calls=0;const started=deferred(),release=deferred();
  const {core}=await setup(t,{authorize:a=>a.action==='execute'?execute:true,protocol:{async *stream(){calls++;started.resolve();await release.promise;yield {type:'result',text:'secret result',stop:'stop'};}}});
  const session=await create(core);const receipt=await session.submit({requestId:'q',content:'x'});await started.promise;execute=false;release.resolve();
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'authorization-revoked'});execute=true;await session.resume();assert.equal(calls,1);
});

test('close is not cancellation; restored work uses frozen content and the original deadline',async t=>{
  const started=deferred();let first:ModelRequest|undefined;
  const {core,open,dataDir}=await setup(t,{protocol:{async *stream(request,signal){first=request;started.resolve();await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const session=await create(core);await session.submit({requestId:'q',content:'original'});await started.promise;
  const path=join(dataDir,'text','sessions',session.sessionId,'main.jsonl');const before=await readFile(path,'utf8');
  await core.close();let seen:ModelRequest|undefined;
  const restored=await open({channels:[makeChannel({version:'2',instructions:'Changed default'})],protocol:{async *stream(request){seen=request;yield {type:'result',text:'resumed',stop:'stop'};}}});
  const handle=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await handle.findInput('q'))?.status,'blocked');assert.equal(Boolean(seen),false);
  await restored.recover();assert.equal((await handle.submission('q').wait()).status,'completed');
  assert.deepEqual(seen?.payload,first?.payload);assert.equal((await handle.findInput('q'))?.contentVersion,'1');
  const inputs=(await readFile(path,'utf8')).trim().split('\n').flatMap(line=>JSON.parse(line).changes).filter((c:any)=>c.id==='input');
  assert.equal(new Set(inputs.map((c:any)=>c.value.deadlineAt)).size,1);assert.ok(before.includes('attempt:1'));
});

test('missing implementation blocks execution but allows generic cancellation and saved reads',async t=>{
  const started=deferred();
  const {core,open}=await setup(t,{protocol:{async *stream(_request,signal){started.resolve();await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;await core.close();
  const restored=await open({channels:[],providers:[],implementationHashes:{},resolveCredential:()=>{throw new Error('must not resolve');}});await restored.recover();
  const handle=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await handle.findInput('q'))?.status,'blocked');assert.equal((await handle.cancel()).status,'cancelled');await handle.resume();assert.equal((await handle.findInput('q'))?.status,'cancelled');
});

test('deadlines keep advancing while blocked and win over later manual cancellation',async t=>{
  let execute:boolean|'unknown'=true;const started=deferred(),release=deferred();
  const {core}=await setup(t,{channels:[makeChannel({limits:{timeoutMs:120,requestTimeoutMs:100,maxAttempts:2}})],authorize:a=>a.action==='execute'?execute:true,protocol:{async *stream(){started.resolve();await release.promise;yield {type:'result',text:'ok',stop:'stop'};}}});
  const session=await create(core);const receipt=await session.submit({requestId:'q',content:'x'});await started.promise;execute='unknown';release.resolve();
  assert.deepEqual(await receipt.wait(),{status:'cancelled',code:'deadline'});execute=true;await session.cancel();await session.resume();assert.equal((await session.findInput('q'))?.error?.code,'deadline');
});

test('replacing a channel provider blocks old work without preventing cancellation',async t=>{
  const started=deferred();
  const {core,open}=await setup(t,{protocol:{async *stream(_request,signal){started.resolve();await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;await core.close();
  const restored=await open({
    providers:[{...provider,id:'replacement'}],
    channels:[makeChannel({generate:{model:'replacement/text',instructions:'New default',sampling:{maxOutputTokens:256}}})],
    resolveCredential:()=>{throw new Error('old work must not use the new provider');},
  });
  await restored.recover();
  const handle=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await handle.findInput('q'))?.progress.phase,'implementation-unavailable');
  assert.equal((await handle.cancel()).status,'cancelled');
});

test('two servers cannot own one volume; logging failure never retries a request',async t=>{
  let calls=0;const {core,open}=await setup(t,{log:()=>{throw new Error('log offline');},protocol:{async *stream(){calls++;yield {type:'result',text:'ok',stop:'stop'};}}});
  await assert.rejects(open(),error=>error instanceof ServiceError&&error.code==='volume-already-open'&&error.status===409&&error.details?.constraint==='storage-owner');
  const session=await create(core);await(await session.submit({requestId:'q',content:'x'})).wait();assert.equal(calls,1);
});

test('constructor validation failure releases the OS volume owner',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-owner-constructor-'));
  const options:ServerOptions={dataDir,channels:[makeChannel()],providers:[provider],implementationHashes:{text:hash},authorize:()=>true,resolveCredential:()=> 'fixture'};
  t.after(async()=>{await rm(dataDir,{recursive:true,force:true});});
  await assert.rejects(createAgentServer({...options,implementationHashes:{text:'invalid'}}),/invalid-implementation-hash/);
  const core=await createAgentServer(options);t.after(()=>core.close());await core.close();
  const reopened=await createAgentServer(options);t.after(()=>reopened.close());
});

test('read-only open never repairs an incomplete tail; explicit recovery does',async t=>{
  const {core,open,dataDir}=await setup(t);const session=await create(core);await(await session.submit({requestId:'q',content:'x'})).wait();await core.close();
  const path=join(dataDir,'text','sessions',session.sessionId,'main.jsonl');await appendFile(path,'{"incomplete":');const length=(await readFile(path)).length;
  const restored=await open();const handle=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await handle.findInput('q'))?.status,'completed');assert.equal((await readFile(path)).length,length);
  await restored.recover();assert.ok((await readFile(path)).length<length);
});

test('SIGKILL after durable attempt registration resumes under a new process owner',async t=>{
  const {fork}=await import('node:child_process');
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-crash-')),sessionId=randomUUID();
  const child=fork(new URL('./fixtures/crash-child.js',import.meta.url),[dataDir,sessionId],{stdio:['ignore','ignore','pipe','ipc']});
  t.after(async()=>{if(child.exitCode===null && child.signalCode===null)child.kill('SIGKILL');await rm(dataDir,{recursive:true,force:true});});
  const started=await Promise.race([once(child,'message'),once(child,'exit').then(()=>{throw new Error('child exited before checkpoint');})]);
  assert.deepEqual(started[0],{started:true});
  const contender=fork(new URL('./fixtures/storage-owner-child.js',import.meta.url),['try',dataDir],{stdio:['ignore','ignore','pipe','ipc']});
  const contenderExit=once(contender,'exit'),[denied]=await once(contender,'message');
  assert.deepEqual(denied,{status:'error',code:'volume-already-open',statusCode:409,details:{constraint:'storage-owner'}});await contenderExit;
  const exit=once(child,'exit');child.kill('SIGKILL');await exit;
  let calls=0;
  const core=await createAgentServer({dataDir,channels:[makeChannel()],providers:[provider],implementationHashes:{text:hash},authorize:()=>true,resolveCredential:()=> 'test',protocol:{async *stream(){calls++;yield {type:'result',text:'recovered',stop:'stop'};}}});
  t.after(()=>core.close());await core.recover();
  const session=await core.openSession({channel:'text',sessionId,principal:owner});assert.equal((await session.submission('q').wait()).status,'completed');assert.equal(calls,1);
  const rows=(await readFile(join(dataDir,'text','sessions',sessionId,'main.jsonl'),'utf8')).trim().split('\n').map(s=>JSON.parse(s));
  const attempts=rows.flatMap(row=>row.changes).filter(change=>change.id.startsWith('attempt:'));assert.ok(attempts.some(a=>a.id==='attempt:1'));assert.ok(attempts.some(a=>a.id==='attempt:2'));
});

test('write outcome unknown stops dispatch and reads until a fresh open resolves the log',async t=>{
  const {core,open}=await setup(t);const session=await create(core);
  // Inject a real write followed by an I/O error, as if the acknowledgement were lost.
  const journal=(session as any).stored.journal;
  const handle=journal.handle;const original=handle.write.bind(handle);
  let once=true;
  handle.write=async(...args:any[])=>{const result=await original(...args);if(once){once=false;throw new Error('simulated write acknowledgement loss');}return result;};
  await assert.rejects(session.submit({requestId:'q',content:'x'}),/storage-failed/);
  await assert.rejects(session.findInput('q'),/storage-failed/);
  await core.close();
  const restored=await open();const reread=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await reread.findInput('q'))?.status,'blocked');
  await restored.recover();assert.equal((await reread.submission('q').wait()).status,'completed');
});

test('reasoning blocks commit atomically with the result and recover without resampling after lost write acknowledgement',async t=>{
  let calls=0;
  const {core,open}=await setup(t,{protocol:{async *stream(){calls++;yield {type:'delta',kind:'reasoning',text:'plan'};yield {type:'delta',kind:'text',text:'answer'};yield {type:'result',text:'answer',blocks:[{type:'reasoning',text:'plan'},{type:'text',text:'answer'}],stop:'stop'};}}});
  const session=await create(core),journal=(session as any).stored.journal,handle=journal.handle,original=handle.write.bind(handle);let failed=false;
  handle.write=async(...args:any[])=>{const result=await original(...args);const bytes=args[0] as Buffer;if(!failed&&bytes.toString().includes('"resultBody"')){failed=true;throw new Error('lost acknowledgement after full response record');}return result;};
  const submission=await session.submit({requestId:'reasoning-write',content:'question'});
  await assert.rejects(submission.wait(),/storage-failed/);assert.equal(failed,true);assert.equal(calls,1);
  await core.close();const restored=await open();await restored.recover();
  const reopened=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  const ref=(await reopened.activity()).requests[0].requestRef,response=await reopened.response(ref);
  assert.equal(response.text,'answer');assert.deepEqual(response.blocks,[{type:'reasoning',text:'plan'},{type:'text',text:'answer'}]);assert.equal(calls,1);
});

test('response artifact failure blocks storage without disguising it as a model retry',async t=>{
  let calls=0;
  const {core,dataDir}=await setup(t,{protocol:{async *stream(){calls++;yield {type:'result',text:'answer',blocks:[{type:'reasoning',text:'plan'},{type:'text',text:'answer'}],stop:'stop'};}}});
  const session=await create(core);
  await writeFile(join(dataDir,'text','sessions',session.sessionId,'artifacts'),'not a directory');
  const receipt=await session.submit({requestId:'artifact-failure',content:'question'});
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'storage-failed'});
  assert.equal(calls,1);
  assert.equal((await session.findInput('artifact-failure'))?.status,'failed');
  await core.close();
});

test('cancel during a recovery authorization check prevents late resume success',async t=>{
  let waiting=false,calls=0;const check=deferred(),entered=deferred(),started=deferred();
  const {core}=await setup(t,{authorize:async a=>{if(waiting&&a.action==='execute'){entered.resolve();await check.promise;}return true;},protocol:{async *stream(_request,signal){calls++;started.resolve();await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;await session.close();waiting=true;
  const resume=session.resume();await entered.promise;
  assert.equal((await session.cancel()).status,'cancelled');check.resolve();await resume;
  assert.equal((await session.findInput('q'))?.status,'cancelled');assert.equal(calls,1);
});

test('completed output and unknown usage remain readable without old code or credentials',async t=>{
  const {core,open,dataDir}=await setup(t);const session=await create(core);
  await(await session.submit({requestId:'q',content:'x'})).wait();await core.close();
  const rows=(await readFile(join(dataDir,'text','sessions',session.sessionId,'main.jsonl'),'utf8')).trim().split('\n').map(s=>JSON.parse(s));
  const attempt=rows.flatMap(row=>row.changes).filter(c=>c.id==='attempt:1').at(-1).value;
  assert.deepEqual(attempt.usage,{});assert.deepEqual(attempt.finalFields,[]);
  const restored=await open({channels:[],providers:[],implementationHashes:{},resolveCredential:()=>{throw new Error('must not resolve');}});
  await restored.recover();const handle=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.deepEqual(await handle.submission('q').wait(),{status:'completed',output:{text:'answer'}});
});

test('generation configuration rejects tool and later-stage capabilities',()=>{
  for(const field of ['tools','skills','communication','delegateTargets']) {
    assert.throws(()=>makeChannel({[field]:[]}),/unsupported-configuration/);
  }
  assert.throws(()=>defineGenerationChannel({name:'bad',version:'1',generate:{model:'primary/text',instructions:'',sampling:{maxOutputTokens:20},tools:[]} as any,readOutput:text=>text}),/unsupported-configuration/);
});

test('closed server handles cannot cancel work owned by a reopened server',async t=>{
  const started=deferred();
  const {core,open,dataDir}=await setup(t,{protocol:{async *stream(_request,signal){started.resolve();await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;await core.close();
  const restored=await open();
  const file=join(dataDir,'text','sessions',session.sessionId,'main.jsonl');const before=await readFile(file,'utf8');
  await assert.rejects(session.cancel(),/server-closed/);
  await assert.rejects(session.view(),/server-closed/);
  await assert.rejects(session.findInput('q'),/server-closed/);
  await assert.rejects(session.submit({requestId:'q',content:'x'}),/server-closed/);
  await assert.rejects(session.watch({requestId:'q'}).next(),/server-closed/);
  await assert.rejects(session.resume(),/server-closed/);
  assert.equal(await readFile(file,'utf8'),before);
  const current=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.equal((await current.findInput('q'))?.cancelRequested,false);
});

test('close while resume waits for the journal cannot re-enable execution',async t=>{
  const {core}=await setup(t);const session=await create(core);await session.close();
  const stored=(session as any).stored,entered=deferred(),release=deferred();
  const repair=stored.journal.repairTail.bind(stored.journal);
  stored.journal.repairTail=async()=>{entered.resolve();await release.promise;await repair();};
  const resuming=session.resume();await entered.promise;await session.close();release.resolve();await resuming;
  await assert.rejects(session.submit({requestId:'q',content:'x'}),/session-blocked/);
});

test('failure persisting stop cleanup is contained and resumes from the saved stop',async t=>{
  const started=deferred(),release=deferred();
  const details={constraint:'material-read',conversationId:'c-2'};
  const {core,open}=await setup(t,{channels:[makeChannel({readOutput:()=>{throw new ServiceError('conversation-forbidden',403,details);}})],protocol:{async *stream(){started.resolve();await release.promise;yield {type:'result',text:'answer',stop:'stop'};}}});
  const session=await create(core);await session.submit({requestId:'q',content:'x'});await started.promise;
  const stored=(session as any).stored,handle=stored.journal.handle,write=handle.write.bind(handle);
  handle.write=async(buffer:Buffer,...args:any[])=>{
    if(buffer.toString().includes('"terminal":'))throw new Error('disk error during cleanup');
    return write(buffer,...args);
  };
  const job=stored.job;release.resolve();
  await assert.doesNotReject(job);
  assert.equal(stored.job,undefined);
  await assert.rejects(session.view(),/storage-failed/);
  await core.close();const restored=await open();await restored.recover();
  const current=await restored.openSession({channel:'text',sessionId:session.sessionId,principal:owner});
  assert.deepEqual(await current.submission('q').wait(),{status:'failed',code:'conversation-forbidden',details});
});

test('permission revoked while an attempt is written prevents network dispatch',async t=>{
  let execute=true,calls=0;const entered=deferred(),release=deferred();
  const {core}=await setup(t,{authorize:a=>a.action==='execute'?execute:true,protocol:{async *stream(){calls++;yield {type:'result',text:'must not send',stop:'stop'};}}});
  const session=await create(core);const handle=(session as any).stored.journal.handle,write=handle.write.bind(handle);
  handle.write=async(buffer:Buffer,...args:any[])=>{
    if(buffer.toString().includes('"id":"attempt:1"')){entered.resolve();await release.promise;}
    return write(buffer,...args);
  };
  const receipt=await session.submit({requestId:'q',content:'private'});await entered.promise;
  execute=false;release.resolve();
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'authorization-revoked'});
  assert.equal(calls,0);
});

test('concurrent server close calls wait for the same storage shutdown',async t=>{
  const {core,open}=await setup(t);const session=await create(core);
  const journal=(session as any).stored.journal,close=journal.close.bind(journal);
  const entered=deferred(),release=deferred();
  journal.close=async()=>{entered.resolve();await release.promise;await close();};
  const first=core.close();await entered.promise;
  let secondFinished=false;const second=core.close().then(()=>{secondFinished=true;});
  try {
    await delay(0);
    assert.equal(secondFinished,false);
    await assert.rejects(open(),/volume-already-open/);
  } finally {release.resolve();await Promise.all([first,second]);}
  await open();
});

test('a failed journal close does not skip other sessions and repeated close reports the failure',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-close-'));
  const options:ServerOptions={dataDir,channels:[makeChannel()],providers:[provider],implementationHashes:{text:hash},authorize:()=>true,resolveCredential:()=> 'secret',protocol:success};
  const core=await createAgentServer(options);
  t.after(async()=>{await core.close().catch(()=>{});await rm(dataDir,{recursive:true,force:true});});
  const first=await create(core),second=await create(core);
  const handle=(first as any).stored.journal.handle,close=handle.close.bind(handle);
  handle.close=async()=>{await close();throw new Error('close failed');};
  await assert.rejects(core.close(),/storage-failed/);
  await assert.rejects((second as any).stored.journal.repairTail(),/session-closed/);
  await assert.rejects(core.close(),/storage-failed/);
  const reopened=await createAgentServer(options);
  try {assert.equal((await reopened.listSessions({channel:'text',principal:owner})).items.length,2);}
  finally {await reopened.close();}
});

test('close during the final recovery stop check cannot restore readiness',async t=>{
  const {core}=await setup(t);const session=await create(core);await session.close();
  const stored=(session as any).stored,stopped=stored.stopped.bind(stored);
  const entered=deferred(),release=deferred();let checks=0;
  stored.stopped=async()=>{const result=await stopped();if(++checks===2){entered.resolve();await release.promise;}return result;};
  const resuming=session.resume();await entered.promise;await session.close();release.resolve();await resuming;
  await assert.rejects(session.submit({requestId:'q',content:'x'}),/session-blocked/);
  stored.stopped=stopped;await session.resume();
  assert.equal((await(await session.submit({requestId:'q',content:'x'})).wait()).status,'completed');
});

test('an accepted submission finishing after close does not restart its deadline timer',async t=>{
  let calls=0;
  const {core,dataDir}=await setup(t,{channels:[makeChannel({limits:{timeoutMs:60}})],protocol:{async *stream(){calls++;yield {type:'result',text:'x',stop:'stop'};}}});
  const session=await create(core),stored=(session as any).stored;
  const commit=stored.commit.bind(stored),entered=deferred(),release=deferred();
  stored.commit=async(make:any)=>{const seq=await commit(make);if(stored.state.input&&!stored.state.request){entered.resolve();await release.promise;}return seq;};
  const submitting=session.submit({requestId:'q',content:'x'});await entered.promise;await session.close();
  const file=join(dataDir,'text','sessions',session.sessionId,'main.jsonl'),before=await readFile(file,'utf8');
  release.resolve();const receipt=await submitting;
  assert.equal(receipt.input?.status,'accepted');
  assert.equal(receipt.input?.commitSeq,2);
  await delay(90);
  assert.equal(await readFile(file,'utf8'),before);assert.equal(calls,0);
  stored.commit=commit;await session.resume();
  assert.deepEqual(await session.submission('q').wait(),{status:'cancelled',code:'deadline'});
});

test('session close discards a terminal event still buffered by an existing observer',async t=>{
  const {core}=await setup(t);const session=await create(core);
  await(await session.submit({requestId:'q',content:'x'})).wait();
  const observer=session.watch({requestId:'q'});
  assert.equal((await observer.next()).value?.type,'snapshot');
  await session.close();
  await assert.rejects(observer.next(),/session-closed/);
  assert.equal((await session.submission('q').wait()).status,'completed');
});

test('an empty closed server rejects list and recovery operations',async t=>{
  const {core}=await setup(t);await core.close();
  await assert.rejects(core.listSessions({channel:'text',principal:owner}),/server-closed/);
  await assert.rejects(core.recover(),/server-closed/);
});

test('a new explicit resume after close does not join the invalidated recovery',async t=>{
  let hold=false;
  const entered=deferred(),release=deferred();
  const {core}=await setup(t,{authorize:async a=>{if(hold&&a.action==='execute'){entered.resolve();await release.promise;}return true;}});
  const session=await create(core);await session.close();hold=true;
  const oldResume=session.resume();await entered.promise;await session.close();hold=false;
  const newResume=session.resume();release.resolve();await Promise.all([oldResume,newResume]);
  assert.equal((await(await session.submit({requestId:'q',content:'x'})).wait()).status,'completed');
});

test('closing and resuming cannot adopt a submission still awaiting authorization',async t=>{
  let hold=false;
  const entered=deferred(),release=deferred();
  const {core}=await setup(t,{authorize:async a=>{if(hold&&a.action==='execute'){entered.resolve();await release.promise;}return true;}});
  const session=await create(core);hold=true;
  const submitting=session.submit({requestId:'q',content:'x'});await entered.promise;
  await session.close();hold=false;await session.resume();release.resolve();
  await assert.rejects(submitting,/session-blocked/);
  assert.equal((await session.view()).latestInput,undefined);
  assert.equal((await(await session.submit({requestId:'q',content:'x'})).wait()).status,'completed');
});
