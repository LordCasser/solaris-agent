import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile, writeFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { defineInteractiveChannel, defineTool, ModelError } from '../src/index.js';
import type { InteractiveConfig, ModelPayload, WatchEvent } from '../src/index.js';
import { setup, owner, role, provider, query, deferred, until, values } from './workflow-fixture.js';
import { readPayload } from '../src/core/context/history.js';

const chat=(options:Partial<InteractiveConfig>={})=>defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:10_000},...options});
const path=(dir:string,id:string)=>join(dir,'investigation','sessions',id,'main.jsonl');

test('interactive rejects unavailable controls and workflow-only limits while channel tools cap selections',()=>{
  assert.throws(()=>chat({input:{interrupt:true}} as any),/unsupported-configuration/);
  assert.throws(()=>chat({limits:{maxTransitions:4} as any}),/unsupported-configuration/);
  assert.doesNotThrow(()=>chat({conversation:{...role,tools:['query']}}));
});

test('empty main has no turn; concurrent inputs remain FIFO in one conversation and keep locked context after reopening',async t=>{
  const started=deferred(),release=deferred();const payloads:ModelPayload[]=[];
  const f=await setup(t,{channels:[chat({instructions:'locked instructions'})],protocol:{async *stream(r){payloads.push(r.payload);if(payloads.length===1){started.resolve();await release.promise;}yield {type:'result',text:`answer ${payloads.length}`,stop:'stop'};}}});
  const s=await f.create(),initial=await s.view();
  assert.ok(initial.conversationId);assert.equal(initial.activeTurnId,undefined);assert.deepEqual((await s.messages()).items,[]);
  assert.equal(values(await f.records(s.sessionId),'conversation:')[0].turn,undefined);
  const a=await s.submit({branchId:'main',requestId:'a',content:'first'});await started.promise;
  const [b,c]=await Promise.all([s.submit({branchId:'main',requestId:'b',content:'second'}),s.submit({branchId:'main',requestId:'c',content:'third'})]);
  assert.equal(b.input?.delivery,'queued');assert.equal(b.input?.turnId,undefined);
  assert.equal(c.input?.delivery,'queued');release.resolve();
  for(const receipt of [a,b,c])assert.equal((await receipt.wait()).status,'completed');
  assert.deepEqual(payloads[2].messages.filter(m=>m.role!=='system').map(m=>m.content),['first','answer 1','second','answer 2','third']);
  const before=await s.view();assert.equal(before.conversationId,initial.conversationId);assert.equal(before.active,false);
  await delay(10);assert.equal(payloads.length,3);
  await f.core.close();
  const core=await f.open({channels:[chat({version:'2',instructions:'new instructions'})]});await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  const next=await reopened.submit({branchId:'main',requestId:'d',content:'fourth'});assert.equal((await next.wait()).status,'completed');
  assert.match(payloads[3].messages[0].content,/locked instructions/);assert.doesNotMatch(payloads[3].messages[0].content,/new instructions/);
  assert.equal(payloads[3].messages.filter(m=>m.role==='assistant').length,3);
  assert.equal((await reopened.view()).conversationId,initial.conversationId);
  assert.equal((await reopened.listInputs()).items.length,4);
  assert.equal(new Set((await reopened.messages()).items.map(m=>m.messageId)).size,8);
});

test('an accepted receipt remains its original snapshot if close overtakes its return',async t=>{
  let calls=0;const f=await setup(t,{channels:[chat()],protocol:{async *stream(){calls++;yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create(),stored=(s as any).stored,commit=stored.commit.bind(stored);let closed=false;
  stored.commit=async(make:any)=>{const seq=await commit(make);if(!closed&&stored.state.input){closed=true;await s.close();}return seq;};
  const accepted=await s.submit({branchId:'main',requestId:'a',content:'question'});
  assert.equal(accepted.input?.status,'accepted');assert.equal(accepted.input?.delivery,'included');assert.equal(calls,0);assert.equal(stored.deadline,undefined);
  await s.resume();assert.equal((await accepted.wait()).status,'completed');assert.equal(calls,1);
});

test('fixed history pages exclude later turns and recheck current read permission',async t=>{
  let readable=true;const f=await setup(t,{channels:[chat()],authorize:a=>a.action!=='read'||readable,protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'a',content:'first'})).wait();
  const page=await s.messages({limit:1});assert.ok(page.cursor);
  await(await s.submit({branchId:'main',requestId:'b',content:'second'})).wait();
  const next=await s.messages({cursor:page.cursor,limit:1});assert.equal(next.untilCommit,page.untilCommit);assert.equal(next.cursor,undefined);assert.equal(next.items[0].content,'answer');
  assert.equal((await s.messages()).items.length,4);
  await assert.rejects(s.messages({cursor:page.cursor,untilCommit:page.untilCommit+1}),/invalid-cursor/);
  readable=false;await assert.rejects(s.messages({cursor:page.cursor}),/forbidden/);
});

test('tools share the current turn, publish message before partial clear and preserve paired model history',async t=>{
  const start=deferred(),release=deferred(),toolStart=deferred(),toolRelease=deferred();let calls=0;
  const sent:ModelPayload[]=[];
  const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[defineTool({...query(),execute:async()=>{toolStart.resolve();await toolRelease.promise;return {data:'private evidence'};}})],protocol:{async *stream(r){
    sent.push(r.payload);if(++calls===1){start.resolve();await release.promise;yield {type:'delta',text:'Investigating.'};yield {type:'result',text:'Investigating.',stop:'tools',toolCalls:[{id:'call1',name:'query',arguments:'{"caseId":"42"}'}]};}
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create();const receipt=await s.submit({branchId:'main',requestId:'a',content:'investigate'});await start.promise;
  const events:WatchEvent[]=[];const observation=(async()=>{for await(const event of s.watch({requestId:'a'}))events.push(event);})();
  await until(()=>events.length>0);release.resolve();await toolStart.promise;
  await until(()=>events.some(e=>e.type==='message'));
  const index=events.findIndex(e=>e.message?.content==='Investigating.');assert.ok(index>0);
  assert.equal(events[index+1].partial,null);assert.equal(events[index+1].input.status,'working');
  assert.equal(events.some(e=>e.type==='result'),false);toolRelease.resolve();await observation;
  assert.equal((await receipt.wait()).status,'completed');
  assert.equal(events.find(e=>e.type==='delta')?.delta?.messageId,events[index].message?.messageId);
  await(await s.submit({branchId:'main',requestId:'b',content:'continue'})).wait();
  assert.equal(sent[2].messages.filter(m=>m.role==='tool')[0].content,'private evidence');
  assert.equal((await s.messages()).items.some(m=>m.content.includes('private evidence')),false);
  assert.equal(JSON.stringify(sent[2]).includes('messageId'),false);
});

test('cancel and queued discard are one commit; stopped tool receipts and stop reason survive restart without reviving the old goal',async t=>{
  const start=deferred(),release=deferred();let calls=0;const payloads:ModelPayload[]=[];
  const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[defineTool({...query(),execute:async()=>{start.resolve();await release.promise;return {data:'late evidence'};}})],protocol:{async *stream(r){payloads.push(r.payload);if(++calls===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'c',name:'query',arguments:'{"caseId":"42"}'}]};else yield {type:'result',text:'new answer',stop:'stop'};}}});
  const s=await f.create();const a=await s.submit({branchId:'main',requestId:'a',content:'old goal'});await start.promise;
  const b=await s.submit({branchId:'main',requestId:'b',content:'discard me'});const turnId=(await s.findInput('a'))!.turnId!;
  const before=await f.records(s.sessionId),request=values(before,'request:')[0];
  const frozen=readPayload(before,request.payload);
  assert.equal((await s.cancel({branchId:'main',turnId})).status,'cancelled');
  assert.deepEqual(await b.wait(),{status:'discarded',code:'cancelled'});assert.equal((await a.wait()).status,'cancelled');
  const log=(await readFile(path(f.dataDir,s.sessionId),'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const stop=log.find(row=>row.changes.some((c:any)=>c.id==='input:a'&&c.value.stop));
  assert.ok(stop.changes.some((c:any)=>c.id==='input:b'&&c.value.delivery==='discarded'));
  const cleanup=log.find(row=>row.changes.some((c:any)=>c.id.startsWith('message:')&&c.value.role==='tool'));
  assert.ok(cleanup.changes.some((c:any)=>c.id.startsWith('call:')&&c.value.outcome==='cancelled'));
  assert.ok(cleanup.changes.some((c:any)=>c.id==='conversation:main'&&c.value.turn.terminal?.status==='cancelled'));
  assert.ok(cleanup.changes.some((c:any)=>c.id==='input:a'&&c.value.terminal?.status==='cancelled'));
  release.resolve();await f.core.close();const core=await f.open();await core.recover();
  const h=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await(await h.submit({branchId:'main',requestId:'c',content:'new goal'})).wait()).status,'completed');
  const history=payloads.at(-1)!.messages;
  assert.ok(history.some(m=>m.role==='tool'&&m.content.includes('outcome unknown')));
  assert.ok(history.some(m=>m.role==='system'&&m.content.includes('unfinished goal is not a pending instruction')));
  assert.equal(history.some(m=>m.content.includes('discard me')||m.content.includes('late evidence')),false);
  assert.equal((await h.cancel({branchId:'main',turnId})).status,'cancelled');assert.equal(calls,2);
  assert.deepEqual(readPayload(await f.records(s.sessionId),request.payload),frozen);
});

test('target cancellation cannot reach a newer turn if completion wins while cancellation waits to commit',async t=>{
  const first=deferred(),second=deferred(),cancelEntered=deferred(),allowCancel=deferred();let calls=0;
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){if(++calls===1)await first.promise;else await second.promise;yield {type:'result',text:'ok',stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'first'});await until(()=>calls===1);
  const turnId=(await s.findInput('a'))!.turnId!;await s.submit({branchId:'main',requestId:'b',content:'next'});
  const stored=(s as any).stored,repair=stored.journal.repairTail.bind(stored.journal);
  stored.journal.repairTail=async()=>{cancelEntered.resolve();await allowCancel.promise;await repair();};
  const cancelling=s.cancel({branchId:'main',turnId});await cancelEntered.promise;first.resolve();await until(()=>calls===2);
  allowCancel.resolve();assert.equal((await cancelling).status,'completed');assert.equal((await s.findInput('b'))!.status,'working');
  second.resolve();assert.equal((await s.submission('b').wait()).status,'completed');
});

test('session cancellation returns the stopped input even when a new input is accepted before its reply',async t=>{
  const closed=deferred(),reply=deferred(),second=deferred();let calls=0;
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){if(++calls===1)await new Promise(()=>{});else await second.promise;yield {type:'result',text:'new answer',stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'old'});await until(()=>calls===1);
  const stored=(s as any).stored,finish=stored.finishStop.bind(stored);let held=false;
  stored.finishStop=async()=>{await finish();if(!held){held=true;closed.resolve();await reply.promise;}};
  const cancel=s.cancel({branchId:'main'});await closed.promise;
  await s.submit({branchId:'main',requestId:'b',content:'new'});reply.resolve();
  assert.equal((await cancel).status,'cancelled');await until(()=>calls===2);
  assert.equal((await s.findInput('b'))?.status,'working');second.resolve();await s.submission('b').wait();
});

test('recovery finishes an expired turn and its queue before allowing a genuinely new input',async t=>{
  const start=deferred();let calls=0;
  const f=await setup(t,{channels:[chat({limits:{timeoutMs:60}})],protocol:{async *stream(){calls++;start.resolve();await new Promise(()=>{});}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'old'});await start.promise;
  await s.submit({branchId:'main',requestId:'b',content:'queued'});await f.core.close();await delay(65);
  const core=await f.open({protocol:{async *stream(){calls++;yield {type:'result',text:'fresh',stop:'stop'};}}});await core.recover();
  const h=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual(await h.submission('a').wait(),{status:'cancelled',code:'deadline'});
  assert.deepEqual(await h.submission('b').wait(),{status:'discarded',code:'deadline'});
  assert.equal((await(await h.submit({branchId:'main',requestId:'c',content:'new'})).wait()).status,'completed');assert.equal(calls,2);
});

test('a restarted completed session blocks on unreadable historic evidence and permits new input only after authorization returns',async t=>{
  let modelCalls=0,toolCalls=0,readAllowed=true;const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[defineTool({...query(),execute:()=>{toolCalls++;return {data:'protected'};}})],authorize:a=>a.action==='read'&&a.tool?readAllowed:true,protocol:{async *stream(){if(++modelCalls===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'x',name:'query',arguments:'{"caseId":"42"}'}]};else yield {type:'result',text:'done',stop:'stop'};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'a',content:'investigate'})).wait();await f.core.close();readAllowed=false;
  const core=await f.open();await core.recover();const h=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner,access:'cancel'});
  await assert.rejects(h.messages(),/forbidden/);await assert.rejects(h.submit({branchId:'main',requestId:'b',content:'continue'}),/forbidden/);
  assert.equal(modelCalls,2);assert.equal(toolCalls,1);
  readAllowed=true;await h.resume();await(await h.submit({branchId:'main',requestId:'b',content:'continue'})).wait();assert.equal(modelCalls,3);assert.equal(toolCalls,1);
});

test('retry clears failed attempt partial; only the adopted answer has a persistent message',async t=>{
  const start=deferred(),release=deferred();let calls=0;const events:WatchEvent[]=[];
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){if(++calls===1){start.resolve();await release.promise;yield {type:'delta',text:'old draft'};throw new ModelError('temporary',true);}yield {type:'delta',text:'new answer'};yield {type:'result',text:'new answer',stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'question'});await start.promise;
  const observing=(async()=>{for await(const e of s.watch({requestId:'a'}))events.push(e);})();await until(()=>events.length>0);release.resolve();await observing;
  const old=events.findIndex(e=>e.delta?.text==='old draft'),next=events.findIndex(e=>e.delta?.text==='new answer');
  assert.ok(events.slice(old+1,next).some(e=>e.type==='snapshot'&&e.partial===null));
  assert.equal(events[next].delta!.attempt,2);assert.equal(events[next].delta!.sequence,1);
  assert.deepEqual((await s.messages()).items.map(m=>m.content),['question','new answer']);
});

test('context overflow closes the turn and discards the queue instead of truncating history',async t=>{
  const start=deferred(),release=deferred();let calls=0;
  const f=await setup(t,{channels:[chat()],providers:[{...provider,models:[{id:'text',contextTokens:2300,maxOutputTokens:1024}]}],protocol:{async *stream(){calls++;start.resolve();await release.promise;yield {type:'result',text:'x'.repeat(4000),stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'first'});await start.promise;
  await s.submit({branchId:'main',requestId:'b',content:'second'});await s.submit({branchId:'main',requestId:'c',content:'third'});release.resolve();
  assert.deepEqual(await s.submission('b').wait(),{status:'failed',code:'context-budget'});
  assert.deepEqual(await s.submission('c').wait(),{status:'discarded',code:'context-budget'});
  assert.equal(calls,1);assert.equal((await s.messages()).items.length,3);
});

test('queue capacity and input modes are explicit; input text does not invoke cancellation',async t=>{
  const release=deferred();const f=await setup(t,{channels:[chat({limits:{timeoutMs:10_000,maxQueuedInputs:1}})],protocol:{async *stream(){await release.promise;yield {type:'result',text:'ok',stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'停止'});const queued=await s.submit({branchId:'main',requestId:'b',content:'next'});
  await assert.rejects(s.submit({branchId:'main',requestId:'c',content:'overflow'}),/queue-full/);
  await assert.rejects(s.submit({branchId:'main',requestId:'c',content:'interrupt',mode:'interrupt' as any}),/unsupported-input-mode/);
  assert.equal((await s.submit({branchId:'main',requestId:'b',content:'different'})).created,false);
  assert.equal((await s.findInput('b'))?.deadlineAt,queued.input?.deadlineAt);assert.equal((await s.findInput('a'))?.cancelRequested,false);
  release.resolve();await s.submission('b').wait();
});

test('recovery discards only an expired queued item, preserving the next queued deadline',async t=>{
  const start=deferred();const f=await setup(t,{channels:[chat()],protocol:{async *stream(){start.resolve();await new Promise(()=>{});}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'a',content:'first'});await start.promise;
  const b=await s.submit({branchId:'main',requestId:'b',content:'expired'}),c=await s.submit({branchId:'main',requestId:'c',content:'valid'});await f.core.close();
  // Keep the saved queue order but simulate one caller's original deadline already elapsed.
  const rows=(await readFile(path(f.dataDir,s.sessionId),'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  for(const row of rows)for(const change of row.changes)if(change.id==='input:b'){change.value.acceptedAt=Date.now()-2000;change.value.deadlineAt=Date.now()-1000;}
  await writeFile(path(f.dataDir,s.sessionId),rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
  const core=await f.open({protocol:{async *stream(){yield {type:'result',text:'ok',stop:'stop'};}}});await core.recover();
  const h=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual(await h.submission('b').wait(),{status:'discarded',code:'deadline'});
  assert.equal((await h.submission('c').wait()).status,'completed');
  assert.equal((await h.findInput('c'))?.deadlineAt,c.input?.deadlineAt);assert.notEqual((await h.findInput('b'))?.deadlineAt,b.input?.deadlineAt);
  assert.equal((await h.messages()).items.some(m=>m.content==='expired'),false);
});

test('recovery rejects missing public message positions instead of silently losing saved history',async t=>{
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'a',content:'question'})).wait();await f.core.close();
  const rows=(await readFile(path(f.dataDir,s.sessionId),'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const message=rows.at(-1).changes.find((c:any)=>c.id.startsWith('message:')).value;delete message.position;
  await writeFile(path(f.dataDir,s.sessionId),rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
  const core=await f.open();await assert.rejects(core.recover(),/corrupt-session/);
});

test('near-limit escaped response is stored once and restored into response, history and the next payload',async t=>{
  const text='\u0001'.repeat(900_000),payloads:ModelPayload[]=[];
  const largeProvider={...provider,models:[{...provider.models[0],contextTokens:4_000_000}]};
  const f=await setup(t,{channels:[chat()],providers:[largeProvider],protocol:{async *stream(request){payloads.push(request.payload);yield {type:'result',text,blocks:[{type:'text',text}],stop:'stop'};}}});
  const s=await f.create(),first=await s.submit({branchId:'main',requestId:'near-limit',content:'question'});
  assert.equal((await first.wait()).status,'completed');
  const activity=await s.activity(),ref=activity.requests[0].requestRef;
  assert.equal((await s.response(ref)).text,text);
  assert.equal((await s.messages()).items.find(message=>message.role==='assistant')?.content,text);
  const rows=(await readFile(path(f.dataDir,s.sessionId),'utf8')).trim().split('\n');
  assert.ok(rows.every(line=>Buffer.byteLength(line+'\n')<=1024*1024));
  await f.core.close();
  const core=await f.open({channels:[chat()],providers:[largeProvider]});await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await reopened.response(ref)).text,text);
  const next=await reopened.submit({branchId:'main',requestId:'next-after-near-limit',content:'follow'});
  assert.equal((await next.wait()).status,'completed');
  assert.equal(payloads.length,2);assert.equal(payloads[1].messages.find(message=>message.role==='assistant')?.content,text);
  await core.close();
});

test('cold replay rejects a response reference that also carries inline body fields',async t=>{
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'conflict',content:'question'})).wait();await f.core.close();
  const file=path(f.dataDir,s.sessionId),rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const saved=rows.flatMap((row:any)=>row.changes).find((change:any)=>change.id.startsWith('message:')&&change.value.role==='assistant');
  assert.ok(saved.value.responseRef);assert.equal(Object.hasOwn(saved.value,'content'),false);
  saved.value.content='conflicting body';
  await writeFile(file,rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
  const core=await f.open({channels:[chat()]});await assert.rejects(core.recover(),/corrupt-session/);
});

test('cold replay treats a missing canonical response artifact as journal corruption',async t=>{
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'missing-body',content:'question'})).wait();await f.core.close();
  const file=path(f.dataDir,s.sessionId),rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const request=rows.flatMap((row:any)=>row.changes).find((change:any)=>change.id.startsWith('request:')&&change.value.resultBody)?.value;
  assert.ok(request?.resultBody?.ref);
  await rm(join(f.dataDir,'investigation','sessions',s.sessionId,'artifacts',`${request.resultBody.ref}.json`));
  const core=await f.open({channels:[chat()]});await assert.rejects(core.recover(),/corrupt-session/);
});
