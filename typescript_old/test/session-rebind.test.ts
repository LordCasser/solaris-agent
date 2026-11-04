import assert from 'node:assert/strict';
import test from 'node:test';
import { defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelPayload, ProviderProtocol } from '../src/types.js';
import { setup, owner, provider, query, values, deferred } from './workflow-fixture.js';

const hashA='a'.repeat(64),hashB='b'.repeat(64);
const channel=(version:string,model:string,tool:string)=>defineInteractiveChannel({
  name:'investigation',version,tools:[tool],
  conversation:{model:`model/${model}`,instructions:`${version} instructions`,sampling:{maxOutputTokens:128},tools:[tool]},
  limits:{timeoutMs:20_000,maxModelCalls:4,maxQueuedInputs:4},
});
const secondTool=()=>defineTool({name:'lookup_new',description:'Read updated case evidence.',parameters:{type:'object',properties:{caseId:{type:'string'}},required:['caseId'],additionalProperties:false},sources:['cases-new'],parseArguments:v=>v as {caseId:string},execute:()=>({data:'new evidence'})});
const protocolFor=(payloads:ModelPayload[]):ProviderProtocol=>({async *stream(request){
  payloads.push(request.payload);
  const hasCurrentToolResult=request.payload.messages.some(message=>message.role==='tool'&&message.content.includes('new evidence'));
  if(!hasCurrentToolResult&&request.payload.tools?.some(tool=>tool.name==='lookup_new'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:`new-${payloads.length}`,name:'lookup_new',arguments:'{"caseId":"43"}'}]};
  else if(request.payload.messages.some(message=>message.role==='tool'))yield {type:'result',text:'finished',stop:'stop'};
  else yield {type:'result',text:'',stop:'tools',toolCalls:[{id:`old-${payloads.length}`,name:'query',arguments:'{"caseId":"42"}'}]};
}});

test('cold idle rebind applies new tools to future input and preserves old paired history without old tool registration',async t=>{
  const payloads:ModelPayload[]=[];
  const f=await setup(t,{channels:[channel('old','text','query')],implementationHashes:{investigation:hashA},protocol:protocolFor(payloads)});
  const old=await f.create();
  assert.equal((await(await old.submit({branchId:'main',requestId:'old-turn',content:'old question'})).wait()).status,'completed');
  const before=await old.messages();
  const beforeHistory=before.items.map(({role,content})=>({role,content}));
  await f.core.close();

  const core=await f.open({channels:[channel('new','new','lookup_new')],providers:[{...provider,models:[...provider.models,{id:'new',contextTokens:16_384,maxOutputTokens:1024}]}],registeredTools:[secondTool()],implementationHashes:{investigation:hashB},protocol:protocolFor(payloads)});
  const session=await core.openSession({channel:'investigation',sessionId:old.sessionId,principal:owner});
  const initial=await session.view();
  assert.deepEqual(initial.implementation,{boundHash:hashA,availableHash:hashB,compatible:false});
  assert.deepEqual((await session.messages()).items.map(({role,content})=>({role,content})),beforeHistory);
  const rebound=await session.rebind({expectedHead:initial.branch!,implementationHash:hashB});
  assert.deepEqual(rebound.implementation,{boundHash:hashB,availableHash:hashB,compatible:true});

  const receipt=await session.submit({branchId:'main',requestId:'new-turn',content:'new question'});
  assert.equal((await receipt.wait()).status,'completed');
  const requests=payloads.filter(payload=>payload.model==='new');
  assert.equal(requests.length,2);
  assert.ok(requests[0].tools?.some(tool=>tool.name==='lookup_new'));
  assert.ok(requests[0].messages.some(message=>message.role==='assistant'&&message.toolCalls?.some(call=>call.name==='query')));
  assert.ok(requests[0].messages.some(message=>message.role==='tool'&&message.content.includes('observed')));
  assert.ok(requests[1].messages.some(message=>message.role==='tool'&&message.content==='new evidence'));
  const records=await f.records(old.sessionId),binding=values(records,'binding:').at(-1);
  assert.equal(records.get('input:old-turn').bindingId,undefined);
  assert.equal(records.get('input:new-turn').bindingId,binding.id);
});

test('rebind rejects stale heads and wrong implementation hashes without changing the binding',async t=>{
  const f=await setup(t,{channels:[channel('old','text','query')],implementationHashes:{investigation:hashA}});
  const session=await f.create(),initial=await session.view();
  await assert.rejects(session.rebind({expectedHead:initial.branch!,implementationHash:hashB}),/implementation-conflict/);
  await assert.rejects(session.rebind({expectedHead:{...initial.branch!,head:'stale'},implementationHash:hashA}),/stale-branch/);
  assert.equal((await session.view()).implementation.boundHash,hashA);
});

test('a submit whose execute authorization overlaps rebind retries against the new binding',async t=>{
  const oldProtocol:ProviderProtocol={async *stream(){yield {type:'result',text:'old answer',stop:'stop'};}};
  const f=await setup(t,{channels:[channel('old','text','query')],implementationHashes:{investigation:hashA},protocol:oldProtocol});
  const old=await f.create();await(await old.submit({branchId:'main',requestId:'old-turn',content:'old'})).wait();await f.core.close();
  const entered=deferred(),release=deferred(),executeChecks:any[]=[];let hold=true,calls=0;
  const newProtocol:ProviderProtocol={async *stream(){calls++;yield {type:'result',text:'new answer',stop:'stop'};}};
  const core=await f.open({channels:[channel('new','new','lookup_new')],providers:[{...provider,models:[...provider.models,{id:'new',contextTokens:16_384,maxOutputTokens:1024}]}],registeredTools:[secondTool()],implementationHashes:{investigation:hashB},authorize:async access=>{
    if(access.action==='execute'){executeChecks.push(access);if(hold){hold=false;entered.resolve();await release.promise;}}
    return true;
  },protocol:newProtocol});
  const session=await core.openSession({channel:'investigation',sessionId:old.sessionId,principal:owner}),view=await session.view();
  const pending=session.submit({branchId:'main',requestId:'raced',content:'new'});await entered.promise;
  await session.rebind({expectedHead:view.branch!,implementationHash:hashB});release.resolve();
  assert.equal((await(await pending).wait()).status,'completed');
  assert.ok(executeChecks.length>=2,'binding change must rerun execute authorization');
  assert.equal(calls,1);
});

test('new model read denial for an old tool source prevents sampling',async t=>{
  const payloads:ModelPayload[]=[];
  const f=await setup(t,{channels:[channel('old','text','query')],implementationHashes:{investigation:hashA},protocol:protocolFor(payloads)});
  const old=await f.create();await(await old.submit({branchId:'main',requestId:'old-turn',content:'old'})).wait();
  assert.equal(values(await f.records(old.sessionId),'call:').length,1);
  await f.core.close();
  let newModelCalls=0;
  const deniedProtocol:ProviderProtocol={async *stream(){newModelCalls++;yield {type:'result',text:'should not run',stop:'stop'};}};
  const readChecks:any[]=[];
  const core=await f.open({channels:[channel('new','new','lookup_new')],providers:[{...provider,models:[...provider.models,{id:'new',contextTokens:16_384,maxOutputTokens:1024}]}],registeredTools:[secondTool()],implementationHashes:{investigation:hashB},authorize:access=>{if(access.action==='read')readChecks.push(access);return !(access.action==='read'&&access.model==='model/new'&&access.sources.includes('cases'));},protocol:deniedProtocol});
  const session=await core.openSession({channel:'investigation',sessionId:old.sessionId,principal:owner}),view=await session.view();
  await session.rebind({expectedHead:view.branch!,implementationHash:hashB});
  const receipt=await session.submit({branchId:'main',requestId:'blocked-new-source',content:'new'});
  const result=await receipt.wait();
  assert.ok(readChecks.some(access=>access.model==='model/new'&&access.sources.includes('cases')));
  assert.notEqual(result.status,'completed');
  assert.equal(newModelCalls,0);
});

test('view compatibility checks do not assemble a channel snapshot',async t=>{
  const f=await setup(t,{channels:[channel('old','text','query')],implementationHashes:{investigation:hashA}});
  const session=await f.create(),runtime=f.core as any,original=runtime.snapshot;
  runtime.snapshot=()=>{throw new Error('snapshot must not run for view');};
  assert.equal((await session.view()).implementation.boundHash,hashA);
  runtime.snapshot=original;
});

test('closing while configure authorization waits prevents a late rebind commit',async t=>{
  const entered=deferred(),release=deferred();let hold=true;
  const f=await setup(t,{channels:[channel('old','text','query')],authorize:async access=>{
    if(access.action==='configure'&&hold){hold=false;entered.resolve();await release.promise;}
    return true;
  }});
  const session=await f.create(),view=await session.view(),pending=session.rebind({expectedHead:view.branch!,implementationHash:hashA});
  await entered.promise;await session.close();release.resolve();
  await assert.rejects(pending,/session-closed/);
  assert.equal(values(await f.records(session.sessionId),'binding:').length,0);
});
