import test from 'node:test';
import type {ModelEvent,ModelPayload} from '../src/index.js';
import {validateSessionRecordsFull} from '../src/core/records/validation.js';
import {owner,until,provider} from './workflow-fixture.js';
import assert from 'node:assert/strict';
import {defineInteractiveChannel,defineTool} from '../src/index.js';
import {setup,role,query,deferred,values} from './workflow-fixture.js';
const invoke=(name:string,args:unknown):ModelEvent=>({type:'result',text:'',stop:'tools',toolCalls:[{id:name,name,arguments:JSON.stringify(args)}]});
const receipts=(p:ModelPayload):any[]=>p.messages.filter(m=>m.role==='tool').map(m=>{try{return JSON.parse(m.content);}catch{return m.content;}});
const channel=(childTools:string[],childModel='model/text')=>defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT',tools:['query']},delegation:{targets:{child:{...role,model:childModel,instructions:'CHILD',tools:childTools}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:5000,maxModelCalls:15,maxToolCalls:20}});
test('child material requires current source read authorization, independent of its execution tools',async t=>{
 let received=false,readDenied=false;
 const f=await setup(t,{channels:[channel([],'model/denied')],providers:[{...provider,models:[...provider.models,{id:'denied',contextTokens:16_384,maxOutputTokens:1024}]}],authorize:a=>{
  if(a.action==='read'&&a.model==='model/denied'&&a.tool?.name==='query'){readDenied=true;return false;}
  return true;
 },protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){received=p.messages.some(m=>m.content.includes('secret-from-query'));yield invoke('end',{text:'done'});return;}
  if(!results.length){yield invoke('query',{caseId:'private'});return;}
  if(results.length===1){yield invoke('conversation_create',{key:'child',target:'child',material:'secret-from-query'});return;}
  yield {type:'result',text:'finished',stop:'stop'};
 }},registeredTools:[defineTool({...query(),execute:()=>({data:'secret-from-query'})})]});
 const s=await f.create();await(await s.submit({branchId:'main',requestId:'r',content:'root'})).wait();
 assert.equal(readDenied,true,'child material was checked against current source read authorization');
 const creation=values(await f.records(s.sessionId),'call:').find(call=>call.name==='conversation_create');
 assert.equal(creation.reason,'conversation-forbidden','denied source read prevents child creation');
 assert.equal(creation.details.constraint,'material-read');assert.equal(creation.details.sourceTool,'query');
 assert.equal(typeof creation.details.sourceCallRef,'string');assert.equal(typeof creation.details.conversationId,'string');
 assert.equal(creation.factStatus,'not-executed');
 assert.equal(received,false,'the child never received source material after read was denied');
 assert.equal(values(await f.records(s.sessionId),'conversation:').filter(value=>value.parent).length,0);
});
test('a target source-read denial fails only that creation and the parent can create an allowed sibling',async t=>{
 let deniedRead=false;
 const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT',tools:['query']},
  delegation:{targets:{denied:{...role,model:'model/denied',instructions:'DENIED',tools:['query']},worker:{...role,instructions:'WORKER CHILD',tools:[]}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:10_000,maxModelCalls:12,maxToolCalls:16}});
 const f=await setup(t,{channels:[configured],registeredTools:[defineTool({...query(),execute:()=>({data:{finding:'secret-from-query'}})})],providers:[{...provider,models:[...provider.models,{id:'denied',contextTokens:16_384,maxOutputTokens:1024}]}],authorize:a=>{
  if(a.action==='read'&&a.model==='model/denied'&&a.tool?.name==='query'){deniedRead=true;return false;}
  return true;
 },protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('WORKER CHILD')){yield invoke('end',{text:'sibling completed'});return;}
  if(!results.some(value=>value.finding==='secret-from-query')){yield invoke('query',{caseId:'private'});return;}
  if(!results.some(value=>value?.error?.code==='conversation-forbidden')){yield invoke('conversation_create',{key:'denied-child',target:'denied',material:'private evidence'});return;}
  if(!results.some(value=>value.conversationId)){yield invoke('conversation_create',{key:'allowed-child',target:'worker',material:'private evidence'});return;}
  if(!results.some(value=>value.items?.some((item:any)=>item.status==='completed'))){
   const child=results.find(value=>value.conversationId)!;
   yield invoke('conversation_observe',{conversationIds:[child.conversationId],wait:true});return;
  }
  yield {type:'result',text:'parent continued',stop:'stop'};
 }}});
 const session=await f.create();
 const receipt=await session.submit({branchId:'main',requestId:'target-read-denied',content:'root'});
 const result=await receipt.wait();
 assert.equal(result.status,'completed',JSON.stringify({result,calls:values(await f.records(session.sessionId),'call:'),children:values(await f.records(session.sessionId),'conversation:').filter(value=>value.parent)}));
 assert.equal(deniedRead,true,'the denied target was checked against source read authorization');
 const records=await f.records(session.sessionId),calls=values(records,'call:'),denied=calls.find(call=>call.name==='conversation_create'&&call.prepared?.target==='denied');
 assert.equal(denied.reason,'conversation-forbidden');
 assert.equal(denied.details.constraint,'material-read');assert.equal(denied.details.sourceTool,'query');
 assert.equal(typeof denied.details.sourceCallRef,'string');assert.equal(typeof denied.details.conversationId,'string');
 assert.equal(denied.factStatus,'not-executed');
 const children=values(records,'conversation:').filter(value=>value.parent);
 assert.equal(children.length,1);
 assert.equal(children[0].configurationKey,'delegate:worker');
 assert.equal(children[0].turn.terminal.status,'completed');
 validateSessionRecordsFull(records);
});
test('heterogeneous child reads parent evidence without inheriting its execution tool',async t=>{
 const toolContexts:{name:string;configurationKey:string;generation:number;parentConversationId:string|null}[]=[];
 let sourceRead=false;
 const source=defineTool({...query(),name:'tool-a',sources:['source-a'],execute:(_args,ctx)=>{toolContexts.push({name:'tool-a',configurationKey:ctx.configurationKey,generation:ctx.generation,parentConversationId:ctx.parentConversationId});return {data:'evidence from A'};}});
 const childTool=defineTool({...query(),name:'tool-b',sources:['source-b'],execute:(_args,ctx)=>{toolContexts.push({name:'tool-b',configurationKey:ctx.configurationKey,generation:ctx.generation,parentConversationId:ctx.parentConversationId});return {data:'evidence from B'};}});
 const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:['tool-a','tool-b'],conversation:{...role,instructions:'PARENT'},
  delegation:{targets:{worker:{...role,model:'model/child',instructions:'CHILD',tools:['tool-b']}},maxGeneration:1,maxChildren:1},limits:{timeoutMs:10_000,maxModelCalls:12,maxToolCalls:16}});
 const f=await setup(t,{channels:[configured],registeredTools:[source,childTool],providers:[{...provider,models:[...provider.models,{id:'child',contextTokens:16_384,maxOutputTokens:1024}]}],authorize:a=>{
  if(a.action==='read'&&a.model==='model/child'&&a.tool?.name==='tool-a'){sourceRead=true;return true;}
  return true;
 },protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){
   assert.ok(p.tools?.some(tool=>tool.name==='tool-b'),'child may execute its configured tool');
   assert.ok(!p.tools?.some(tool=>tool.name==='tool-a'),'parent source tool is not child execution authority');
   if(!results.length){yield invoke('tool-b',{caseId:'child'});return;}
   yield invoke('end',{text:'child completed'});return;
  }
  if(!results.length){yield invoke('tool-a',{caseId:'parent'});return;}
  if(!results.some(value=>value.conversationId)){yield invoke('conversation_create',{key:'child',target:'worker',material:'analyze parent evidence'});return;}
  if(!results.some(value=>value.items?.some((item:any)=>item.status==='completed'))){
   const child=results.find(value=>value.conversationId)!;
   yield invoke('conversation_observe',{conversationIds:[child.conversationId],wait:true});return;
  }
  yield {type:'result',text:'finished',stop:'stop'};
 }}});
 const session=await f.create();const rootConversationId=(await session.view()).conversationId;
 assert.equal((await(await session.submit({branchId:'main',requestId:'heterogeneous-tools',content:'investigate'})).wait()).status,'completed');
 assert.equal(sourceRead,true,'child creation checked read permission for its retained source');
 assert.deepEqual(toolContexts,[
  {name:'tool-a',configurationKey:'main',generation:0,parentConversationId:null},
  {name:'tool-b',configurationKey:'delegate:worker',generation:1,parentConversationId:rootConversationId},
 ]);
});

test('interactive child tool facts use their own turn and retain the originating input scope',async t=>{
 const configured=defineInteractiveChannel({name:'investigation',version:'1',tools:[],conversation:{...role,instructions:'PARENT'},
  delegation:{targets:{child:{...role,instructions:'CHILD',tools:['query']}},maxGeneration:1,maxChildren:1},limits:{timeoutMs:10_000,maxModelCalls:12,maxToolCalls:16}});
 const f=await setup(t,{channels:[configured],registeredTools:[defineTool(query())],protocol:{async *stream({payload:p}){
  const results=receipts(p);
  if(p.messages[0].content.includes('CHILD')){if(!results.length)yield invoke('query',{caseId:'child'});else yield invoke('end',{text:'child done'});return;}
  if(!results.some(value=>value.conversationId)){yield invoke('conversation_create',{key:'child',target:'child',material:'work'});return;}
  if(!results.some(value=>value.items?.some((item:any)=>item.status==='completed'))){const child=results.find(value=>value.conversationId)!;yield invoke('conversation_observe',{conversationIds:[child.conversationId],wait:true});return;}
  yield {type:'result',text:'parent done',stop:'stop'};
 }}});
 const session=await f.create();
 assert.equal((await(await session.submit({branchId:'main',requestId:'child-facts',content:'root'})).wait()).status,'completed');
 const child=session.activity().then(value=>value.conversations.find(conversation=>conversation.parentConversationId)!);
 const childConversation=await child;
 const page=await session.toolFacts({requestId:'child-facts',conversationId:childConversation.conversationId});
 assert.deepEqual(page.items.map(fact=>fact.name),['query','end']);
 assert.ok(page.items.every(fact=>fact.conversationId===childConversation.conversationId));
 assert.ok(page.items.every(fact=>fact.investigationRef===undefined));
 const endFact=page.items.find(fact=>fact.name==='end')!;
 assert.deepEqual(JSON.parse((await session.readToolValue({requestId:'child-facts',conversationId:childConversation.conversationId,callRef:endFact.callRef,field:'evidence',offset:0,maxBytes:256})).text),{text:'child done'});
 assert.equal((await(await session.submit({branchId:'main',requestId:'next-input',content:'next'})).wait()).status,'completed');
 await assert.rejects(session.toolFacts({requestId:'next-input',conversationId:childConversation.conversationId}),/investigation-forbidden/);
 await assert.rejects(session.toolFacts({requestId:'unknown-input',conversationId:childConversation.conversationId}),/investigation-forbidden/);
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
   assert.equal(results[0]?.error?.code,'tool-not-allowed');assert.equal(results[0]?.error?.details?.constraint,'conversation-tools');yield invoke('end',{text:'child'});return;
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
 assert.deepEqual([after.id,after.tools,after.turn.deadlineAt],[before.id,before.tools,before.turn.deadlineAt]);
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
 await s.cancel({branchId:'main'});assert.equal((await receipt.wait()).status,'cancelled');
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
   assert.equal(results.length,2);assert.equal(results[0]?.reason,'snapshot');assert.equal(results[0]?.items?.[0]?.conversationId,childIds.find(id=>id!==self));assert.match(String(results[1]),/conversation-forbidden/);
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
