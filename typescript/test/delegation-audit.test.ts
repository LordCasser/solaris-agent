import test from 'node:test';
import type {ModelEvent,ModelPayload} from '../src/index.js';
import {validateSessionRecordsFull} from '../src/session-records.js';
import {owner,until,provider} from './workflow-fixture.js';
import assert from 'node:assert/strict';
import {defineInteractiveChannel,defineTool} from '../src/index.js';
import {setup,role,query,deferred,values} from './workflow-fixture.js';
const invoke=(name:string,args:unknown):ModelEvent=>({type:'result',text:'',stop:'tools',toolCalls:[{id:name,name,arguments:JSON.stringify(args)}]});
const receipts=(p:ModelPayload):any[]=>p.messages.filter(m=>m.role==='tool').map(m=>{try{return JSON.parse(m.content);}catch{return m.content;}});
const channel=(childTools:string[])=>defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT',tools:['query']},delegation:{targets:{child:{...role,instructions:'CHILD',tools:childTools}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:5000,maxModelCalls:15,maxToolCalls:20}});
test('creation materials cannot drop source restrictions',async t=>{
 let received=false;
 const f=await setup(t,{channels:[channel([])],protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){received=p.messages.some(m=>m.content.includes('secret-from-query'));yield invoke('end',{text:'done'});return;}
  if(!results.length){yield invoke('query',{caseId:'private'});return;}
  if(results.length===1){yield invoke('conversation_create',{key:'child',target:'child',material:'secret-from-query'});return;}
  yield {type:'result',text:'finished',stop:'stop'};
 }},tools:[defineTool({...query(),execute:()=>({data:'secret-from-query'})})]});
 const s=await f.create();await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
 assert.equal(received,false,'restricted child received query-derived material without source ceiling');
});
test('send rechecks tool authorization after source authorization awaits',async t=>{
 let armed=false,revoked=false;const release=deferred();
 const f=await setup(t,{channels:[channel(['query'])],authorize(a){
  if(a.action==='tool'&&a.tool?.name==='conversation_message'){if(revoked)return false;armed=true;}
  if(armed&&a.action==='read'&&a.tool?.name==='query')revoked=true;
  return true;
 },protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){await release.promise;yield invoke('end',{text:'child'});return;}
  if(!results.length){yield invoke('query',{caseId:'private'});return;}
  if(results.length===1){yield invoke('conversation_create',{key:'child',target:'child',material:'task'});return;}
  if(results.length===2){yield invoke('conversation_message',{mode:'send',conversationId:results[1].conversationId,content:'material'});return;}
  release.resolve();yield {type:'result',text:'done',stop:'stop'};
 }}});
 const s=await f.create();await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
 const records=await f.records(s.sessionId);assert.equal(revoked,true);assert.equal(values(records,'inbox:').length,0,'send accepted despite revoked tool permission');
});
test('ask adoption uses frozen target sources, not subsequent target evidence',async t=>{
 let parentId='',answer:any;const started=deferred(),release=deferred();
 const f=await setup(t,{channels:[channel([])],maxConcurrentRequests:3,protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(!p.tools?.length){started.resolve();await release.promise;yield {type:'result',text:'frozen answer',stop:'stop'};return;}
  if(p.messages[0].content.includes('CHILD')){
   if(!results.length){yield invoke('conversation_message',{mode:'ask',conversationId:parentId,content:'summarize earlier task'});return;}
   answer=results[0];yield invoke('end',{text:'child'});return;
  }
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'ask parent'});return;}
  if(results.length===1){await started.promise;yield invoke('query',{caseId:'later-evidence'});return;}
  release.resolve();yield {type:'result',text:'done',stop:'stop'};
 }}});
 const s=await f.create();parentId=(await s.view()).conversationId!;await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
 assert.equal(answer?.answer,'frozen answer',JSON.stringify(answer));
});
test('a restricted child can send information upward without reading parent history',async t=>{
 let parentId='',sendResult:any;const parentRead=deferred();
 const f=await setup(t,{channels:[channel([])],protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){
   if(!results.length){await parentRead.promise;yield invoke('conversation_message',{mode:'send',conversationId:parentId,content:'progress only'});return;}
   sendResult=results[0];yield invoke('end',{text:'done'});return;
  }
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'report progress'});return;}
  if(results.length===1){yield invoke('query',{caseId:'parent-private'});return;}
  parentRead.resolve();yield {type:'result',text:'parent',stop:'stop'};
 }}});
 const s=await f.create();parentId=(await s.view()).conversationId!;await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
 assert.equal(sendResult?.accepted,true,JSON.stringify(sendResult));
});

for(const timing of ['before','after'] as const)test(`IDLE sees child completion ${timing} listener registration`,async t=>{
 const release=deferred();let childCalls=0,hooked=false;
 const f=await setup(t,{channels:[channel([])],protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){childCalls++;await release.promise;yield invoke('end',{text:'child'});return;}
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'work'});return;}
  if(results.length===1){yield invoke('conversation_observe',{wait:true});return;}
  assert.equal(results[1].reason,'completed');yield {type:'result',text:'done',stop:'stop'};
 }}});
 const s=await f.create(),stored=(s as any).stored,original=stored.untilChanged.bind(stored);
 stored.untilChanged=async(check:()=>boolean,signal:AbortSignal,deadline:number)=>{
  if(!hooked&&stored.execution.getStore()?.key==='main'){
   hooked=true;
   if(timing==='before'){release.resolve();await until(()=>[...stored.records.values()].some((c:any)=>c.parent&&c.turn.terminal));}
   const wait=original(check,signal,deadline);release.resolve();return wait;
  }
  return original(check,signal,deadline);
 };
 assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
 assert.equal(hooked,true);assert.equal(childCalls,1);
 validateSessionRecordsFull(await f.records(s.sessionId));
});

test('child birth ceiling survives close and broader authorization on recovery',async t=>{
 let broadened=false,samples=0;const started=deferred();
 const f=await setup(t,{channels:[channel(['query'])],authorize:a=>a.action!=='tool'||a.tool?.name!=='query'||broadened,
 protocol:{async *stream({payload:p},signal){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){
   samples++;assert.equal(p.tools?.some(t=>t.name==='query'),false);
   if(!broadened){started.resolve();await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));return;}
   if(!results.length){yield invoke('query',{caseId:'forged'});return;}
   assert.match(String(results[0]),/tool-not-allowed/);yield invoke('end',{text:'child'});return;
  }
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'work'});return;}
  if(results.length===1){yield invoke('conversation_observe',{wait:true});return;}
  yield {type:'result',text:'done',stop:'stop'};
 }}});
 const s=await f.create();
 await s.submit({branchId:'main',requestId:'r',content:'root'});await started.promise;
 const before=values(await f.records(s.sessionId),'conversation:').find(c=>c.parent);
 await f.core.close();broadened=true;const core=await f.open();await core.recover();
 const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
 assert.equal((await reopened.submission('r').wait()).status,'completed');
 const after=values(await f.records(s.sessionId),'conversation:').find(c=>c.parent);
 assert.deepEqual([after.id,after.tools,after.modelTools,after.turn.deadlineAt],[before.id,before.tools,before.modelTools,before.turn.deadlineAt]);
 assert.equal(samples,3);validateSessionRecordsFull(await f.records(s.sessionId));
});

test('created material preserves query source through recovery and blocks unauthorized sampling',async t=>{
 const started=deferred();let childSamples=0;
 const f=await setup(t,{channels:[channel(['query'])],protocol:{async *stream({payload:p},signal){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){childSamples++;started.resolve();await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));return;}
  if(!results.length){yield invoke('query',{caseId:'private'});return;}
  if(results.length===1){yield invoke('conversation_create',{key:'child',target:'child',material:'derived'});return;}
  yield invoke('conversation_observe',{wait:true});
 }}});
 const s=await f.create();await s.submit({branchId:'main',requestId:'r',content:'root'});await started.promise;
 const before=await f.records(s.sessionId),child=values(before,'conversation:').find(c=>c.parent),source=values(before,'call:').find(c=>c.name==='query');
 assert.deepEqual(child.materialSources,[source.callRef]);
 const forged=new Map(before);forged.set(`conversation:${child.key}`,{...child,materialSources:['missing']});assert.throws(()=>validateSessionRecordsFull(forged),/corrupt-session/);
 await f.core.close();const core=await f.open({authorize:a=>!(a.action==='read'&&a.tool?.name==='query')});await core.recover();
 const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
 assert.equal((reopened as any).stored.ready,false);assert.equal((reopened as any).stored.blocked,'authorization-unavailable');
 assert.equal(childSamples,1);assert.deepEqual(values(await f.records(s.sessionId),'conversation:').find(c=>c.parent).materialSources,[source.callRef]);
});

test('parent cancellation after saved child result stays cancelled after recovery',async t=>{
 const ready=deferred();let childSamples=0;
 const f=await setup(t,{channels:[channel([])],protocol:{async *stream({payload:p},signal){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){childSamples++;yield invoke('end',{text:'saved'});return;}
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'work'});return;}
  if(results.length===1){yield invoke('conversation_observe',{wait:true});return;}
  ready.resolve();await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));yield {type:'result',text:'late parent',stop:'stop'};
 }}});
 const s=await f.create(),receipt=await s.submit({branchId:'main',requestId:'r',content:'root'});await ready.promise;
 await s.abort({branchId:'main'});assert.equal((await receipt.wait()).status,'cancelled');
 const before=values(await f.records(s.sessionId),'conversation:').find(c=>c.parent);assert.equal(before.turn.terminal.status,'completed');
 await f.core.close();const core=await f.open();await core.recover();const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
 assert.equal((await reopened.submission('r').wait()).status,'cancelled');assert.equal(childSamples,1);
 assert.deepEqual(values(await f.records(s.sessionId),'conversation:').find(c=>c.parent),before);validateSessionRecordsFull(await f.records(s.sessionId));
});

test('real sibling and previous-submission identities do not grant lifecycle control',async t=>{
 let childIds:string[]=[],next=false;const identities=deferred();
 const f=await setup(t,{channels:[channel([])],maxConcurrentRequests:4,protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){
   const self=/Conversation identity: ([^ .]+)/.exec(p.messages[0].content)![1];
   if(!results.length){await identities.promise;const other=childIds.find(id=>id!==self)!;yield {type:'result',text:'',stop:'tools',toolCalls:['conversation_observe','conversation_cancel'].map(name=>({id:name,name,arguments:JSON.stringify(name==='conversation_observe'?{conversationIds:[other]}:{conversationId:other})}))};return;}
   assert.equal(results.length,2);for(const result of results)assert.match(String(result),/conversation-forbidden/);
   yield invoke('end',{text:'child'});return;
  }
  if(next){
   const prior=results.slice(-2);
   if(!prior.every(value=>String(value).includes('conversation-forbidden'))){yield {type:'result',text:'',stop:'tools',toolCalls:['conversation_observe','conversation_cancel'].map(name=>({id:name,name,arguments:JSON.stringify(name==='conversation_observe'?{conversationIds:[childIds[0]]}:{conversationId:childIds[0]})}))};return;}
   yield {type:'result',text:'new input isolated',stop:'stop'};return;
  }
  if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:['a','b'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'child',material:key})}))};return;}
  childIds=results.filter(value=>value.conversationId).map(value=>value.conversationId);identities.resolve();
  const observed=new Map<string,string>();for(const result of results)for(const item of result.items??[])observed.set(item.conversationId,item.status);
  const pending=childIds.filter(id=>observed.get(id)!=='completed');
  if(pending.length){yield invoke('conversation_observe',{conversationIds:pending,wait:true});return;}
  yield {type:'result',text:'first input done',stop:'stop'};
 }}});
 const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'first',content:'root'})).wait()).status,'completed');
 next=true;assert.equal((await(await s.submit({branchId:'main',requestId:'second',content:'new'})).wait()).status,'completed');
 assert.equal(values(await f.records(s.sessionId),'conversation:').filter(c=>c.parent).length,2);validateSessionRecordsFull(await f.records(s.sessionId));
});


test('adopting child output rechecks inherited source arguments with its selected model',async t=>{
 let denied=false;
 const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT',tools:['query']},delegation:{targets:{child:{...role,model:'model/worker',instructions:'CHILD',tools:['query']}},maxGeneration:1,maxChildren:1},limits:{timeoutMs:5000,maxModelCalls:10}});
 const f=await setup(t,{channels:[configured],providers:[{...provider,models:[...provider.models,{id:'worker',contextTokens:16384,maxOutputTokens:1024}]}],authorize:a=>!(denied&&a.action==='read'&&a.model==='model/worker'&&a.tool?.name==='query'),protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){denied=true;yield invoke('end',{text:'must not adopt'});return;}
  if(!results.length){yield invoke('query',{caseId:'private'});return;}
  if(results.length===1){yield invoke('conversation_create',{key:'child',target:'child',material:'query-derived'});return;}
  if(results.length===2){yield invoke('conversation_observe',{wait:true});return;}
  yield {type:'result',text:'parent',stop:'stop'};
 }}});
 const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
 const child=values(await f.records(s.sessionId),'conversation:').find(c=>c.parent);assert.equal(child.turn.terminal.status,'failed');assert.equal(child.turn.terminal.code,'authorization-revoked');
});

test('child execution does not authorize unread parent history against the child model',async t=>{
 let parentId='',accepted=false;const read=deferred();
 const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT',tools:['query']},delegation:{targets:{child:{...role,model:'model/worker',instructions:'CHILD',tools:[]}},maxGeneration:1,maxChildren:1},limits:{timeoutMs:5000,maxModelCalls:12}});
 const f=await setup(t,{channels:[configured],providers:[{...provider,models:[...provider.models,{id:'worker',contextTokens:16384,maxOutputTokens:1024}]}],authorize:a=>!(a.action==='read'&&a.model==='model/worker'&&a.tool?.name==='query'),protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){
   if(!results.length){await read.promise;yield invoke('conversation_message',{mode:'send',conversationId:parentId,content:'progress'});return;}
   accepted=results[0].accepted;yield invoke('end',{text:'child'});return;
  }
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'child',material:'explicit task'});return;}
  if(results.length===1){yield invoke('query',{caseId:'parent-private'});return;}
  read.resolve();yield {type:'result',text:'parent',stop:'stop'};
 }}});
 const s=await f.create();parentId=(await s.view()).conversationId!;
 assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');assert.equal(accepted,true);
 assert.equal(values(await f.records(s.sessionId),'conversation:').find(c=>c.parent).turn.terminal.status,'completed');
});
