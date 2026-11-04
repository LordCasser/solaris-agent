import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { defineInteractiveChannel, defineWorkflowChannel, defineTool, ModelError } from '../src/index.js';
import type { ModelEvent, ModelPayload, ConversationConfig, ServerOptions } from '../src/index.js';
import { setup, owner, provider, role, deferred, until, values, query } from './workflow-fixture.js';
import { validateSessionRecordsFull } from '../src/core/records/validation.js';
import { conversationTool } from '../src/definitions/tools.js';

const invoke=(name:string,args:unknown,id=name):ModelEvent=>({type:'result',text:'',stop:'tools',toolCalls:[{id,name,arguments:JSON.stringify(args)}]});
const end=(text:string)=>invoke('end',{text});
const worker:ConversationConfig={...role,instructions:'WORKER'};
const parent:ConversationConfig={...role,instructions:'PARENT'};
function channel(kind:'workflow'|'interactive',options:{maxGeneration?:number;maxChildren?:number;maxModelCalls?:number;tools?:string[];worker?:ConversationConfig;parent?:ConversationConfig}={}) {
  const delegation={targets:{worker:options.worker??worker},maxGeneration:options.maxGeneration??1,maxChildren:options.maxChildren??4};
  const common={name:'investigation',version:'1',delegation,tools:options.tools??[],limits:{timeoutMs:10_000,maxModelCalls:options.maxModelCalls??20,maxToolCalls:30,toolTimeoutMs:5000}};
  if(kind==='interactive')return defineInteractiveChannel({...common,conversation:options.parent??parent});
  return defineWorkflowChannel<string,string,{}>({...common,readOutput:text=>text,execute:{configurations:{parent:options.parent??parent},initial:()=>({}),async advance(_c,ctx){const result=await ctx.investigate('parent','parent',ctx.input);if(result.status==='completed')await ctx.finish(JSON.stringify(result.candidate));}}});
}
const isWorker=(p:ModelPayload)=>p.messages[0].content.includes('WORKER');
const receipts=(p:ModelPayload)=>p.messages.filter(m=>m.role==='tool').map(m=>{try{return JSON.parse(m.content);}catch{return m.content;}});

test('ask uses the sender model-call budget before any sideband sampling',async t=>{
  let asks=0;
  const f=await setup(t,{channels:[channel('interactive',{maxModelCalls:2})],protocol:{async *stream(r){
    const p=r.payload,results=receipts(p);
    if(!p.tools?.length){asks++;yield {type:'result',text:'unexpected',stop:'stop'};return;}
    if(isWorker(p)){yield end('child');return;}
    if(!results.length){yield invoke('conversation_create',{key:'a',target:'worker',material:'child'});return;}
    yield invoke('conversation_message',{mode:'ask',conversationId:results[0].conversationId,content:'summarize'});
  }}});
  const s=await f.create(),result=await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
  assert.equal(result.status,'failed');assert.equal(asks,0);
  const records=await f.records(s.sessionId),call=values(records,'call:').find(call=>call.name==='conversation_message');
  assert.equal(call.reason,'model-call-limit');assert.equal(call.factStatus,'not-executed');
});

for(const kind of ['workflow','interactive'] as const)test(`${kind}: parallel children, free idle observation, send at safe boundary and frozen ask`,async t=>{
  const release=deferred();let childCalls=0,parentCalls=0,asks=0;const sent:ModelPayload[]=[];
  const f=await setup(t,{channels:[channel(kind,{worker:{...worker,model:'model/worker'}})],providers:[{...provider,models:[...provider.models.map(m=>({...m,wireModelId:'same-wire'})),{...provider.models[0],id:'worker',wireModelId:'same-wire'}]}],maxConcurrentRequests:3,maxConcurrentTools:1,protocol:{async *stream(r,signal){
    const p=r.payload;sent.push(p);assert.equal(p.model,'same-wire');
    yield {type:'usage',usage:{input:10,output:2,cacheRead:5},finalFields:['input','output','cacheRead']};
    if(!p.tools?.length){asks++;assert.match(p.messages.at(-1)!.content,/summarize/);yield {type:'result',text:'verified child result',stop:'stop'};return;}
    if(isWorker(p)){
      childCalls++;assert.ok(!p.tools.some(t=>t.name==='conversation_create'));
      if(!p.messages.some(m=>m.role==='tool'))await Promise.race([release.promise,new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}))]);
      yield {type:'delta',text:'PRIVATE CHILD DELTA'};yield end(p.messages.some(m=>m.content.includes('new evidence'))?'revised child':'original child');return;
    }
    parentCalls++;
    const results=receipts(p),ids=results.filter(value=>value&&typeof value==='object'&&'conversationId' in value).map(value=>value.conversationId);
    if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'a',name:'conversation_create',arguments:JSON.stringify({key:'a',target:'worker',material:'A'})},{id:'b',name:'conversation_create',arguments:JSON.stringify({key:'b',target:'worker',material:'B'})}]};return;}
    if(!results.some(value=>value.accepted)){yield invoke('conversation_message',{mode:'send',conversationId:ids[1],content:'new evidence'});return;}
    if(!results.some(value=>value.items)){yield invoke('conversation_observe',{conversationIds:ids,wait:true});return;}
    if(!results.some(value=>value.answer)){yield invoke('conversation_message',{mode:'ask',conversationId:ids[0],content:'summarize the result'});return;}
    yield kind==='interactive'?{type:'result',text:'parent finished',stop:'stop'}:end('parent finished');
  }}});
  const s=await f.create(),receipt=await s.submit({branchId:'main',requestId:'first',content:'coordinate'});
  await until(async()=>childCalls===2&&values(await f.records(s.sessionId),'call:').some(call=>call.name==='conversation_observe'&&call.prepared&&!call.outcome));
  const calls=sent.length;await delay(35);assert.equal(sent.length,calls);assert.equal(parentCalls,3);
  release.resolve();assert.equal((await receipt.wait()).status,'completed');assert.equal(asks,1);assert.equal(childCalls,3);
  const records=await f.records(s.sessionId),children=values(records,'conversation:').filter(c=>c.parent);
  assert.equal(children.length,2);assert.equal(children.every(c=>c.turn.terminal.status==='completed'),true);
  assert.equal(values(records,'inbox:').every(m=>m.consumed),true);assert.equal(values(records,'call:').some(call=>call.reason==='pending-parent-message'),true);
  validateSessionRecordsFull(records);
  const inbox=[...records].find(([id])=>id.startsWith('inbox:'))!;
  const wrongChild=children.find(child=>child.key!==inbox[1].targetKey)!;
  assert.throws(()=>validateSessionRecordsFull(new Map([...records,[inbox[0],{...inbox[1],targetKey:wrongChild.key,targetTurnId:wrongChild.turn.id}]])),/corrupt-session/);
  const usage=await s.usage({requestId:'first'});assert.equal(usage.totals.attempts,sent.length);assert.equal(usage.byPurpose.find(row=>row.purpose==='ask')?.usage.attempts,1);
  assert.deepEqual(usage.byModel.map(row=>row.model),['model/text','model/worker']);
  assert.equal(usage.totals.tokens.total,sent.length*12);assert.equal(usage.totals.cache.hitRate,.5);
  const all=await s.usage();assert.deepEqual(all.totals,usage.totals);
  if(kind==='workflow') {
    assert.deepEqual((await s.usage({requestId:'first',investigationRef:'conversation:parent'})).totals,usage.totals);
    for(const ref of [`conversation:${children[0].key}`,children[0].id])await assert.rejects(s.usage({requestId:'first',investigationRef:ref}),error=>error instanceof Error&&'status' in error&&error.status===404);
  }
  if(kind==='interactive')assert.equal(JSON.stringify(await s.messages()).includes('PRIVATE CHILD'),false);
  await f.core.close();const reopened=await f.open();await reopened.recover();
  const handle=await reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await handle.submission('first').wait()).status,'completed');
  assert.deepEqual(await handle.usage(),all);
  const point=(await handle.safePoints()).items[0],fork=await handle.rewind({operationId:'usage-fork',pointId:point.pointId,expectedHead:(await handle.view()).branch!});
  assert.deepEqual((await handle.usage()).totals,all.totals);await handle.resume();
  assert.equal((await(await handle.submit({branchId:fork.branch.branchId,requestId:'fork',...(kind==='workflow'?{continuation:true}:{content:'coordinate'})})).wait()).status,'completed');
  assert.equal((await handle.usage()).totals.attempts,sent.length);
  assert.deepEqual((await handle.usage({requestId:'first'})).totals,usage.totals);
  const beforeCold=await handle.usage();await reopened.close();
  let readable=true;const numeric=await f.open({channels:[],providers:[],authorize:a=>readable&&a.action==='read'&&a.sources.length===0&&a.model===undefined,resolveCredential:()=>{throw new Error('usage resolved credential');}});
  const numericHandle=await numeric.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual(await numericHandle.usage(),beforeCold);readable=false;await assert.rejects(numericHandle.usage(),/forbidden/);
});

test('generation boundary hides further delegation while each child uses its configured tools; one permit never deadlocks',async t=>{
  const seen:ModelPayload[]=[];let forbidden=0;
  const f=await setup(t,{channels:[channel('workflow',{tools:['query'],worker:{...worker,tools:['query']}})],maxConcurrentRequests:1,maxConcurrentTools:1,registeredTools:[defineTool({...query(),execute:()=>{forbidden++;return {data:'bad'};}})],protocol:{async *stream(r){
    const p=r.payload;seen.push(p);const results=receipts(p);
    if(isWorker(p)){
      assert.ok(!p.tools?.some(t=>['query','conversation_create'].includes(t.name)));
      if(!results.length){yield invoke('conversation_create',{key:'escape',target:'worker',material:'escape'});return;}
      assert.match(JSON.stringify(results),/delegation-generation-limit/);yield end('restricted');return;
    }
    if(!results.length){yield invoke('conversation_create',{key:'one',target:'worker',material:'one'});return;}
    if(!results.some(value=>value.items)){yield invoke('conversation_observe',{wait:true});return;}
    yield end('done');
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  assert.equal(forbidden,0);assert.equal(values(await f.records(s.sessionId),'conversation:').filter(c=>c.parent).length,1);
});

test('child cancellation is local',async t=>{
  let childStarted=false;const f=await setup(t,{channels:[channel('interactive')],protocol:{async *stream(r,signal){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)) {childStarted=true;await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));yield end('late');return;}
    if(!results.length){yield invoke('conversation_create',{key:'cancel',target:'worker',material:'wait'});return;}
    if(!results.some(value=>value.status==='cancelled')){yield invoke('conversation_cancel',{conversationId:results[0].conversationId});return;}
    yield {type:'result',text:'parent survived',stop:'stop'};
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  const records=await f.records(s.sessionId);assert.equal(values(records,'conversation:').find(c=>c.parent).turn.terminal.status,'cancelled');
  assert.equal((records.get('conversation:main') as any).turn.terminal.text,'parent survived');
  assert.equal(childStarted,true);validateSessionRecordsFull(records);
});

test('same-tree observe accepts an ID, rejects snapshot self, exposes reusable wait parameters, and detects an implicit ancestor cycle',async t=>{
 let childId='',parentId='',cycleCode='',cycleDetails:unknown,childGuidance=false,snapshotSelfDenied=false;
 const childReady=deferred();
 const f=await setup(t,{channels:[channel('interactive',{maxGeneration:2})],maxConcurrentRequests:2,protocol:{async *stream(r){
  const p=r.payload,results=receipts(p);
  if(isWorker(p)) {
   childGuidance=p.messages[0].content.includes('use conversation_observe with wait=true');
   if(!results.length){await childReady.promise;parentId=/Parent conversation: ([^. ]+)/.exec(p.messages[0].content)?.[1]??'';yield invoke('conversation_observe',{conversationIds:[parentId],wait:true});return;}
   const failure=results.find(value=>value?.error?.code==='wait-deadlock')?.error;
   const selfDenied=results.some(value=>String(value).includes('conversation-forbidden'));
   if(failure&&!selfDenied){cycleCode=failure.code;cycleDetails=failure.details;yield invoke('conversation_observe',{conversationIds:[childId]});return;}
   if(failure){snapshotSelfDenied=selfDenied;yield end('cycle rejected');return;}
   yield end('unexpected');return;
  }
  if(!results.length){yield invoke('conversation_create',{key:'child',target:'worker',material:'work'});return;}
  const created=results.find(value=>value.conversationId);
  if(created&&!results.some(value=>value.items)) {childId=created.conversationId;childReady.resolve();assert.deepEqual(created.wait,{conversationIds:[childId],wait:true});yield invoke('conversation_observe',created.wait);return;}
  const failed=results.find(value=>value?.error?.code);
  if(failed)throw new Error(JSON.stringify(failed));
  yield {type:'result',text:'finished',stop:'stop'};
 }}});
 const s=await f.create(),result=await(await s.submit({branchId:'main',requestId:'same-tree-wait',content:'root'})).wait();
 const finalCalls=values(await f.records(s.sessionId),'call:');assert.equal(result.status,'completed');assert.ok(childId,JSON.stringify({result,calls:finalCalls}));assert.ok(parentId);assert.equal(childGuidance,true);assert.equal(snapshotSelfDenied,true,JSON.stringify(finalCalls.filter(call=>call.name==='conversation_observe')));
 assert.equal(cycleCode,'wait-deadlock');assert.deepEqual(cycleDetails,{constraint:'wait-cycle',conversationId:childId,targetConversationId:parentId});
 const records=await f.records(s.sessionId),observer=values(records,'call:').find(call=>call.name==='conversation_observe'&&call.conversationKey!=='main'&&call.prepared?.wait);
 assert.equal(observer.attempts,0,'rejected wait was not durably dispatched as a blocking edge');
 assert.equal(observer.details.constraint,'wait-cycle');validateSessionRecordsFull(records);
});

test('finite recursive delegation and upward communication cannot grant lifecycle control',async t=>{
  let parentId='',siblingId='';
  const f=await setup(t,{channels:[channel('interactive',{maxGeneration:2,maxChildren:6})],maxConcurrentRequests:1,maxConcurrentTools:1,protocol:{async *stream(r){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)) {
      const level=Number(/Generation: (\d+)/.exec(p.messages[0].content)?.[1]);
      if(level===2){assert.ok(!p.tools?.some(t=>t.name==='conversation_create'));yield end('leaf');return;}
      if(!results.length){yield invoke('conversation_cancel',{conversationId:parentId});return;}
      if(results.length===1){assert.match(String(results[0]),/conversation-forbidden/);yield invoke('conversation_observe',{conversationIds:[parentId]});return;}
      if(results.length===2){assert.equal(results[1]?.reason,'snapshot');assert.ok(results[1]?.items?.some((item:any)=>item.conversationId===parentId));yield invoke('conversation_create',{key:'leaf',target:'worker',material:'leaf'});return;}
      if(!results.some(value=>value.items)){yield invoke('conversation_observe',{wait:true});return;}
      yield end('child');return;
    }
    if(!results.length){yield invoke('conversation_create',{key:'a',target:'worker',material:'a'});return;}
    siblingId=results[0].conversationId;
    if(!results.some(value=>value.items)){yield invoke('conversation_observe',{wait:true});return;}
    yield {type:'result',text:'finished',stop:'stop'};
  }}});
  const s=await f.create();parentId=(await s.view()).conversationId!;
  assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  const records=await f.records(s.sessionId);assert.deepEqual(values(records,'conversation:').filter(c=>c.parent).map(c=>c.generation).sort(),[1,2]);
  validateSessionRecordsFull(records);
  for(const change of ['generation','tools','parent','deadline','identity']) {
    const forged=new Map(records),entry=[...records].find(([key,c])=>key.startsWith('conversation:')&&c.generation===2)!;const c=structuredClone(entry[1]);
    if(change==='generation')c.generation=1;if(change==='tools')c.tools.push('outside');if(change==='parent')c.parent.key='missing';
    if(change==='deadline')c.turn.deadlineAt--;if(change==='identity')c.id='00000000-0000-4000-8000-000000000000';
    forged.set(entry[0],c);assert.throws(()=>validateSessionRecordsFull(forged),/corrupt-session/);
  }
});

test('nested ask and send require current source read authorization independently of tool execution',async t=>{
  let parentId='',bridgeId='',askCalls=0;const bridgeAnswered=deferred(),sendAccepted=deferred(),parentRead=deferred();
  const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...parent,tools:['query']},
    delegation:{targets:{bridge:{...worker,instructions:'BRIDGE',tools:['query']},restricted:{...worker,instructions:'RESTRICTED',tools:[]}},maxGeneration:1,maxChildren:2},
    limits:{timeoutMs:10000,maxModelCalls:20,maxToolCalls:30}});
  const f=await setup(t,{channels:[configured],protocol:{async *stream(r){
    const p=r.payload,results=receipts(p),system=p.messages[0].content;
    if(!p.tools?.length){askCalls++;yield {type:'result',text:'private query summary',stop:'stop'};return;}
    if(system.includes('BRIDGE')) {
      if(!results.length){await parentRead.promise;yield invoke('conversation_message',{mode:'ask',conversationId:parentId,content:'summarize query'});return;}
      bridgeAnswered.resolve();yield end('bridge finished');return;
    }
    if(system.includes('RESTRICTED')) {
      assert.ok(!p.tools?.some(tool=>tool.name==='query'),'read access to parent material does not add query execution authority');
      if(!results.length){await bridgeAnswered.promise;yield invoke('conversation_message',{mode:'ask',conversationId:bridgeId,content:'summarize what you learned'});return;}
      if(!p.messages.some(m=>m.content.includes('Internal conversation message'))){await sendAccepted.promise;yield {type:'result',text:'ready to finish',stop:'stop'};return;}
      yield end('restricted');return;
    }
    if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:['bridge','restricted'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:key,material:'coordinate'})}))};return;}
    const children=results.filter(value=>value.conversationId);bridgeId=children[0].conversationId;
    if(results.length===2){yield invoke('query',{caseId:'private'});return;}
    parentRead.resolve();await bridgeAnswered.promise;
    if(!results.some(value=>value.accepted===true)){yield invoke('conversation_message',{mode:'send',conversationId:children[1].conversationId,content:'private query summary'});return;}
    sendAccepted.resolve();
    const observation=results.findLast(value=>Array.isArray(value.items));
    if(!observation||observation.items.some((item:{status:string})=>item.status!=='completed')){yield invoke('conversation_observe',{wait:true});return;}
    yield {type:'result',text:'complete',stop:'stop'};
  }}});
  const s=await f.create();parentId=(await s.view()).conversationId!;
  const result=await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
  assert.equal(result.status,'completed');assert.equal(askCalls,2);
  validateSessionRecordsFull(await f.records(s.sessionId));
});

for(const kind of ['workflow','interactive'] as const)test(`${kind}: child ask of an idle parent is independent and send wakes the pending observation`,async t=>{
  let parentId='',answered=false,sampled=0;
  const f=await setup(t,{channels:[channel(kind)],maxConcurrentRequests:1,maxConcurrentTools:1,protocol:{async *stream(r,signal){
    const p=r.payload,results=receipts(p);sampled++;yield {type:'usage',usage:{input:10,output:2},finalFields:['input','output']};
    if(!p.tools?.length){answered=true;yield {type:'result',text:'continue safely',stop:'stop'};return;}
    if(isWorker(p)) {
      if(!results.length){yield invoke('conversation_message',{mode:'ask',conversationId:parentId,content:'clarify scope'});return;}
      if(results.length===1){yield invoke('conversation_message',{mode:'send',conversationId:parentId,content:'need parent coordination'});return;}
      yield end('child complete');return;
    }
    if(!results.length){parentId=/Conversation identity: ([^ .]+)/.exec(p.messages[0].content)?.[1]??parentId;yield invoke('conversation_create',{key:'a',target:'worker',material:'child'});return;}
    if(!results.some(value=>value.reason==='message')){yield invoke('conversation_observe',{wait:true});return;}
    assert.ok(p.messages.some(m=>m.content.includes('need parent coordination')));
    yield kind==='interactive'?{type:'result',text:'coordinated',stop:'stop'}:end('coordinated');
  }}});
  const s=await f.create();parentId=(await s.view()).conversationId!;
  assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');assert.equal(answered,true);
  const usage=await s.usage({requestId:'r'});assert.equal(usage.totals.attempts,sampled);assert.equal(usage.totals.tokens.total,sampled*12);assert.equal(usage.byPurpose.find(row=>row.purpose==='ask')?.usage.attempts,1);
  assert.deepEqual(usage.totals,(await s.usage()).totals);
  if(kind==='workflow')assert.deepEqual((await s.usage({requestId:'r',investigationRef:'conversation:parent'})).totals,usage.totals);
  else assert.ok((await s.messages()).items.some(m=>m.senderConversationId&&m.content.includes('need parent coordination')));
  validateSessionRecordsFull(await f.records(s.sessionId));
});

test('close and explicit recovery restore child identity and original idle wait',async t=>{
  const release=deferred();let paused=true,childAttempts=0;
  const protocol:NonNullable<ServerOptions['protocol']>={async *stream(r,signal){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)){childAttempts++;if(paused)await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));yield end('saved child');return;}
    if(!results.length){yield invoke('conversation_create',{key:'original',target:'worker',material:'child'});return;}
    if(!results.some(value=>value.items)){yield invoke('conversation_observe',{wait:true});return;}
    yield {type:'result',text:'resumed',stop:'stop'};
  }};
  const f=await setup(t,{channels:[channel('interactive')],protocol});
  const s=await f.create();await s.submit({branchId:'main',requestId:'r',content:'root'});
  await until(async()=>values(await f.records(s.sessionId),'call:').some(call=>call.name==='conversation_observe'&&call.prepared&&!call.outcome));
  const before=await f.records(s.sessionId),original=values(before,'conversation:').find(c=>c.parent).id,waitCall=values(before,'call:').find(call=>call.name==='conversation_observe')!;
  assert.equal(waitCall.attempts,1);assert.equal(typeof waitCall.startedAt,'number');
  await f.core.close();paused=false;
  const core=await f.open();await core.recover();const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await reopened.submission('r').wait()).status,'completed');
  const records=await f.records(s.sessionId);assert.deepEqual(values(records,'conversation:').filter(c=>c.parent).map(c=>c.id),[original]);assert.equal(childAttempts,2);const restored=values(records,'call:').find(call=>call.callRef===waitCall.callRef)!;assert.equal(restored.attempts,1);assert.equal(restored.startedAt,waitCall.startedAt);validateSessionRecordsFull(records);
  // A new main input must not adopt or control the previous turn's child.
  const next=await reopened.submit({branchId:'main',requestId:'next',content:'new root'});assert.equal((await next.wait()).status,'completed');
});

test('system names are reserved and channel recursion limits are validated',()=>{
  const empty=conversationTool('conversation_create',[]);
  assert.throws(()=>empty.parseArguments({key:'a',target:'missing',material:'child'}));
  assert.throws(()=>channel('workflow',{maxGeneration:-1}),/invalid-limit/);
  assert.throws(()=>channel('workflow',{maxChildren:0}),/invalid-limit|invalid-configuration/);
  for(const name of ['conversation_create','conversation_observe','conversation_cancel','conversation_message'])assert.throws(()=>defineTool({...query(),name}),/reserved-tool-name/);
});

test('a failing child preserves the sibling and parent execution',async t=>{
  const seen=new Map<string,string>();const f=await setup(t,{channels:[channel('workflow')],protocol:{async *stream(r){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)){if(p.messages.some(m=>m.content==='failure'))throw new ModelError('child-model-failed');yield end('sibling success');return;}
    if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:['failure','success'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'worker',material:key})}))};return;}
    for(const result of results)for(const item of result.items??[])seen.set(item.conversationId,item.status);
    const pending=results.filter(value=>value.conversationId&&!['completed','failed'].includes(seen.get(value.conversationId)??'')).map(value=>value.conversationId);
    if(pending.length){yield invoke('conversation_observe',{conversationIds:pending,wait:true});return;}
    yield end('parent adopted partial success');
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  assert.deepEqual([...seen.values()].sort(),['completed','failed']);validateSessionRecordsFull(await f.records(s.sessionId));
});

test('cancelled non-cooperative child tool cannot publish late evidence',async t=>{
  const started=deferred(),release=deferred();
  const f=await setup(t,{channels:[channel('interactive',{tools:['query'],parent:{...parent,tools:['query']},worker:{...worker,tools:['query']}})],registeredTools:[defineTool({...query(),execute:async()=>{started.resolve();await release.promise;return {data:'LATE EVIDENCE'};}})],protocol:{async *stream(r){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)){if(!results.length){yield invoke('query',{caseId:'child'});return;}yield end('late');return;}
    if(!results.length){yield invoke('conversation_create',{key:'a',target:'worker',material:'a'});return;}
    if(!results.some(value=>value.status==='cancelled')){await started.promise;yield invoke('conversation_cancel',{conversationId:results[0].conversationId});return;}
    yield {type:'result',text:'parent alive',stop:'stop'};
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  const before=await f.records(s.sessionId),call=values(before,'call:').find(call=>call.name==='query');assert.equal(call.outcome,'cancelled');assert.equal(call.evidence,undefined);
  release.resolve();await delay(25);assert.deepEqual(await f.records(s.sessionId),before);
});

test('active child capacity is checked at creation and released after cancellation',async t=>{
  const f=await setup(t,{channels:[channel('interactive',{maxChildren:1})],protocol:{async *stream(r,signal){
    const p=r.payload,results=receipts(p);
    if(isWorker(p)){await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));yield end('late');return;}
    if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:['a','b'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'worker',material:key})}))};return;}
    assert.equal(results[1]?.error?.code,'delegation-capacity');assert.equal(results[1]?.error?.details?.constraint,'capacity');
    if(!results.some(value=>value.status==='cancelled')){yield invoke('conversation_cancel',{conversationId:results[0].conversationId});return;}
    yield {type:'result',text:'bounded',stop:'stop'};
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait()).status,'completed');
  assert.equal(values(await f.records(s.sessionId),'conversation:').filter(c=>c.parent).length,1);
});
