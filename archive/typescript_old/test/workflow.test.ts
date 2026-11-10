import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { join } from 'node:path';
import { readFile, writeFile } from 'node:fs/promises';
import { defineTool, ModelError, defineWorkflowChannel } from '../src/index.js';
import type { ProviderProtocol, ModelPayload, WorkflowContext } from '../src/index.js';
import { setup, workflow, owner, protocol, query, provider, role, values, deferred, until, endResult } from './workflow-fixture.js';
import { readHistory } from '../src/core/context/history.js';

test('fixed workflow adopts a closed investigation and persists only program progress',async t=>{
  let executions=0;
  const tool=defineTool({...query(),execute:()=>{executions++;return {data:'evidence'};}});
  const f=await setup(t,{registeredTools:[tool]});const s=await f.create();
  const receipt=await s.submit({branchId:'main',requestId:'case',content:'investigate 42'});
  const observed=[];for await(const e of s.watch({requestId:'case'}))observed.push(e);
  assert.deepEqual(await receipt.wait(),{status:'completed',output:{report:'validated report'}});
  assert.equal(executions,1);assert.equal(JSON.stringify(observed).includes('private investigation text'),false);
  assert.deepEqual((await s.findInput('case'))?.progress.details,{total:2,completed:1,conclusion:'evidence-based conclusion'});
  await assert.rejects(s.submit({branchId:'main',requestId:'second',content:'new'}),/input-limit/);
  assert.equal((await s.submit({branchId:'main',requestId:'case',content:'changed'})).created,false);
  const records=await f.records(s.sessionId);const [c]=values(records,'conversation:');
  assert.equal(values(records,'conversation:').length,1);assert.equal(c.input.turnId,c.turn.id);assert.equal(c.turn.terminal.status,'completed');
  assert.equal(readHistory(records,{id:c.id,count:c.messageCount}).filter(m=>m.role==='tool').length,2);
  assert.equal(values(records,'request:').length,3);
  assert.equal(values(records,'call:')[0].attempts,1);
});

test('tool failure details reach the model receipt and public ToolFact without argument leakage',async t=>{
  const receiptsSeen:any[]=[];
  const channel=defineWorkflowChannel<string,string,{}>({name:'investigation',version:'1',tools:[],limits:{timeoutMs:20_000},readOutput:text=>text,
    execute:{configurations:{investigator:role},initial:()=>({}),async advance(_checkpoint,ctx){
      const result=await ctx.investigate('step','investigator',ctx.input);
      if(result.status==='working')return;
      const facts=await ctx.toolFacts({investigationRef:result.ref});
      await ctx.finish(JSON.stringify(facts.items));
    }}});
  const f=await setup(t,{channels:[channel],registeredTools:[defineTool(query())],protocol:{async *stream(request){
    if(!request.payload.messages.some(message=>message.role==='tool')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'forged',name:'query',arguments:'{"caseId":"private-argument"}'}]};return;}
    const receipt=JSON.parse(request.payload.messages.find(message=>message.role==='tool')!.content);receiptsSeen.push(receipt);
    yield endResult('finished');
  }}});
  const session=await f.create();const result=await(await session.submit({branchId:'main',requestId:'details',content:'case'})).wait();
  assert.equal(result.status,'completed');assert.equal(receiptsSeen.length,1);
  const receipt=receiptsSeen[0];assert.equal(receipt.error.code,'tool-not-allowed');
  assert.equal(receipt.error.details.constraint,'conversation-tools');assert.equal(receipt.error.details.tool,'query');
  assert.equal(typeof receipt.error.details.conversationId,'string');assert.equal(typeof receipt.error.details.callRef,'string');
  assert.equal(JSON.stringify(receipt.error.details).includes('private-argument'),false);
  const facts=JSON.parse(result.output as string);const rejected=facts.find((fact:any)=>fact.name==='query');
  assert.equal(rejected.code,'tool-not-allowed');assert.deepEqual(rejected.details,receipt.error.details);
  assert.equal(rejected.outcome,'not-executed');
});

test('a serial batch pairs disallowed names and malformed or unauthorized arguments without execution',async t=>{
  let executions=0,active=0,peak=0;const order:string[]=[];
  const tool=defineTool({...query(),execute:async args=>{active++;peak=Math.max(peak,active);order.push(args.caseId);await delay(5);executions++;active--;return {data:'evidence'};}});
  const p:ProviderProtocol={async *stream(r,s){
    if(r.payload.tools&&!r.payload.messages.some(m=>m.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[
      {id:'a',name:'missing',arguments:'{}'}, {id:'b',name:'query',arguments:'{"caseId":4}'},
      {id:'c',name:'query',arguments:'{"caseId":"denied"}'}, {id:'d',name:'query',arguments:'{"caseId":"one"}'}, {id:'e',name:'query',arguments:'{"caseId":"two"}'},
    ]};else yield* protocol.stream(r,s);
  }};
  const f=await setup(t,{registeredTools:[tool],protocol:p,authorize:a=>!(a.action==='tool'&&a.tool?.arguments&&(a.tool.arguments as any).caseId==='denied')});
  const session=await f.create();assert.equal((await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
  assert.equal(executions,2);assert.equal(peak,1);assert.deepEqual(order,['one','two']);
  const calls=values(await f.records(session.sessionId),'call:');assert.equal(calls.length,6);
  assert.deepEqual(calls.map(c=>c.outcome),['failed','failed','failed','completed','completed','completed']);assert.ok(calls.every(c=>c.message));
});

test('cancellation closes a non-cooperative tool; its late result cannot publish evidence or progress',async t=>{
  const started=deferred(),release=deferred();
  const f=await setup(t,{registeredTools:[defineTool({...query(),execute:async()=>{started.resolve();await release.promise;return {data:'late secret'};}})]});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await started.promise;
  assert.equal((await s.cancel({branchId:'main'})).status,'cancelled');
  const before=await f.records(s.sessionId),call=values(before,'call:')[0];
  assert.equal(call.outcome,'cancelled');assert.match(call.message,/outcome unknown/);
  release.resolve();await delay(20);assert.deepEqual(await f.records(s.sessionId),before);
  assert.deepEqual((await s.findInput('q'))?.progress.details,{total:2,completed:0});
  assert.equal(values(before,'conversation:')[0].turn.terminal.status,'cancelled');
});

test('an answered child is not a public stage if cancellation wins before adoption; stale context stays unusable',async t=>{
  const answered=deferred(),release=deferred();let stale:WorkflowContext<any,any>|undefined;
  const f=await setup(t,{channels:[workflow({beforeAdopt:async ctx=>{stale=ctx;answered.resolve();await release.promise;}})]});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await answered.promise;
  await s.cancel({branchId:'main'});release.resolve();await delay(5);
  await assert.rejects(stale!.save({phase:'report',conclusion:'late'}),/stale-invocation/);
  assert.deepEqual((await s.findInput('q'))?.progress.details,{total:2,completed:0});
  assert.equal(values(await f.records(s.sessionId),'conversation:')[0].turn.terminal.status,'completed');
});

test('unknown authorization after saved evidence blocks; restoration formats evidence without calling the tool again',async t=>{
  let authorization:boolean|'unknown'=true,calls=0;
  const tool=defineTool({...query(),execute:()=>{calls++;return {data:'saved evidence'};}});
  const f=await setup(t,{registeredTools:[tool],authorize:async a=>{
    if(a.action==='tool'&&a.tool?.arguments&&calls)authorization='unknown';
    return a.action==='execute'||a.action==='tool'?authorization:true;
  }});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});
  await until(async()=> (await s.findInput('q'))?.status==='blocked');
  const before=values(await f.records(s.sessionId),'call:')[0];assert.equal(before.evidence.data,'saved evidence');assert.equal(before.outcome,undefined);
  await f.core.close();
  const restored=await f.open({authorize:()=>true});const handle=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  await handle.resume();assert.equal((await handle.submission('q').wait()).status,'completed');assert.equal(calls,1);
});

test('saved stage progress is readable without the old implementation, and generic cancellation closes it',async t=>{
  const stage=deferred();
  const f=await setup(t,{channels:[workflow({report:async()=>{stage.resolve();await new Promise(()=>{});}})]});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await stage.promise;await f.core.close();
  const restored=await f.open({channels:[],registeredTools:[],providers:[],implementationHashes:{}});
  const handle=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await handle.resume();
  const input=await handle.findInput('q');assert.equal(input?.status,'blocked');assert.deepEqual(input?.progress.details,{total:2,completed:1,conclusion:'evidence-based conclusion'});
  assert.equal((await handle.cancel({branchId:'main'})).status,'cancelled');
});

test('budget and provider context overflow preserve paired history and do not resample',async t=>{
  for(const mode of ['local','provider'] as const){
    let requests=0;
    const f=await setup(t,{providers:[{...provider,models:[{id:'text',contextTokens:mode==='local'?2100:16_384,maxOutputTokens:1024}]}],registeredTools:[defineTool({...query(),execute:()=>({data:'x'.repeat(6000)})})],protocol:{async *stream(r,s){requests++;if(mode==='provider'&&requests===2)throw new ModelError('context-overflow');yield* protocol.stream(r,s);}}});
    const session=await f.create();const result=await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait();
    assert.deepEqual(result,{status:'failed',code:'context-budget'});assert.equal(requests,mode==='local'?1:2);
    const records=await f.records(session.sessionId);assert.equal(values(records,'call:')[0].outcome,'completed');assert.equal(values(records,'conversation:')[0].turn.terminal.status,'failed');
  }
});

test('tool schema wire wrappers count toward the context budget before sampling',async t=>{
  const tools=Array.from({length:50},(_,i)=>defineTool({...query(),name:`query${i}`}));
  const names=tools.map(tool=>tool.name);
  let payload:ModelPayload|undefined;
  const probe=await setup(t,{channels:[workflow({tools:names})],registeredTools:tools,protocol:{async *stream(r){
    if(r.payload.tools)payload=r.payload;
    if(r.payload.tools?.length)yield endResult('conclusion');else yield {type:'result',text:'report',stop:'stop'};
  }}});
  const first=await probe.create();assert.equal((await(await first.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
  assert.ok(payload);
  // This budget fits the internal representation but not the protocol's function wrappers.
  const budget=Math.ceil(Buffer.byteLength(JSON.stringify({messages:payload.messages,tools:payload.tools}))/3)+1;
  let sampled=0;
  const f=await setup(t,{channels:[workflow({tools:names,limits:{headroomTokens:0}})],registeredTools:tools,
    providers:[{...provider,models:[{id:'text',contextTokens:budget+payload.maxOutputTokens,maxOutputTokens:1024}]}],
    protocol:{async *stream(){sampled++;yield endResult('conclusion');}},
  });
  const session=await f.create();
  assert.deepEqual(await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'context-budget'});
  assert.equal(sampled,0);
});

test('artifact reads retain resource read checks without requiring the source tool execution permission',async t=>{
  for(const allowArtifact of [true,false]) {
    let canExecute=true,executions=0,requests=0,resourceReads=0;
    const f=await setup(t,{channels:[workflow({tools:['query','read_artifact']})],maxModelOutputBytes:256,
      registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:'evidence'.repeat(100)};}})],
      authorize:a=>{
        if(a.action==='read'&&a.tool?.name==='query'){assert.deepEqual(a.tool.arguments,{caseId:'42'});resourceReads++;}
        if(a.action==='tool'&&a.tool?.name==='query')return canExecute;
        if(a.action==='tool'&&a.tool?.name==='read_artifact')return canExecute||allowArtifact;
        return true;
      },
      protocol:{async *stream(r,s){
        if(r.payload.tools&&++requests===2) {
          canExecute=false;
          const receipt=r.payload.messages.find(m=>m.role==='tool')!;
          const artifactRef=/artifactRef=([a-f0-9-]+)/.exec(receipt.content)![1];
          yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'page',name:'read_artifact',arguments:JSON.stringify({artifactRef,offset:0,maxBytes:120})}]};return;
        }
        yield* protocol.stream(r,s);
      }},
    });
    const session=await f.create();assert.equal((await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
    const calls=values(await f.records(session.sessionId),'call:');
    assert.equal(executions,1);assert.equal(calls[0].attempts,1);assert.ok(resourceReads>0);
    assert.equal(calls[1].outcome,allowArtifact?'completed':'failed');
    if(allowArtifact)assert.match(JSON.parse(calls[1].message).text,/evidence/);
    else assert.match(calls[1].message,/tool-permission-denied/);
  }
});

test('large evidence keeps its artifact reference even with a short formatter; bounded reads check scope and UTF-8',async t=>{
  let reference='',requests=0;
  const f=await setup(t,{channels:[workflow({tools:['query','read_artifact']})],maxModelOutputBytes:256,
    registeredTools:[defineTool({...query(),execute:()=>({data:'中'.repeat(1000)}),toModel:()=> 'short summary'})],
    protocol:{async *stream(r,s){
      if(r.payload.tools&&++requests===2){
        const message=r.payload.messages.find(m=>m.role==='tool')!;assert.ok(Buffer.byteLength(message.content)<=256);
        reference=/artifactRef=([a-f0-9-]+)/.exec(message.content)![1];
        yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'page',name:'read_artifact',arguments:JSON.stringify({artifactRef:reference,offset:0,maxBytes:120})}]};return;
      }
      yield* protocol.stream(r,s);
    }},
  });
  const session=await f.create();assert.equal((await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
  const calls=values(await f.records(session.sessionId),'call:');assert.equal(calls[1].outcome,'completed');
  assert.ok(Buffer.byteLength(calls[1].message)<=256);assert.equal(calls[1].message.includes('�'),false);
  assert.equal((await readFile(join(f.dataDir,'investigation','sessions',session.sessionId,'artifacts',`${reference}.json`),'utf8')).length,1002);
});

test('tool deadlines prevent a late permission check from marking or dispatching a call',async t=>{
  let checks=0,calls=0;const delayed=deferred(),release=deferred();
  const f=await setup(t,{channels:[workflow({limits:{toolTimeoutMs:100}})],registeredTools:[defineTool({...query(),execute:()=>{calls++;return {data:'x'};}})],authorize:async a=>{
    if(a.action==='tool'&&a.tool?.arguments&&++checks===3){delayed.resolve();await release.promise;}return true;
  }});
  const session=await f.create();const receipt=await session.submit({branchId:'main',requestId:'q',content:'x'});await delayed.promise;
  assert.equal((await receipt.wait()).status,'completed');release.resolve();await delay(30);
  const call=values(await f.records(session.sessionId),'call:')[0];assert.equal(calls,0);assert.equal(call.attempts,0);assert.equal(call.outcome,'failed');
});

test('failed result projection retains evidence and pairs an error without another action',async t=>{
  let executions=0;
  const f=await setup(t,{registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:'original'};},toModel:()=>{throw new Error('formatter');}})]});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  const call=values(await f.records(s.sessionId),'call:')[0];assert.equal(call.evidence.data,'original');assert.equal(call.outcome,'failed');assert.match(call.message,/tool-result-unavailable/);assert.equal(executions,1);
});

test('workflow keys cannot silently change role or material after restart',async t=>{
  const waiting=deferred();
  const f=await setup(t,{protocol:{async *stream(){waiting.resolve();await new Promise(()=>{});}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await waiting.promise;await f.core.close();
  const channel=workflow();const changed=defineWorkflowChannel({...(({kind,...rest})=>rest)(channel),execute:{...channel.execute,advance:async(_c,ctx)=>{await ctx.investigate('evidence.1','investigator','different');}}});
  const restored=await f.open({channels:[changed],protocol});const h=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await h.resume();
  assert.deepEqual(await h.submission('q').wait(),{status:'failed',code:'workflow-key-conflict'});
});

test('cancellation before the first child request dispatch closes the atomic input and turn without sampling',async t=>{
  const resolving=deferred();let requests=0;
  const f=await setup(t,{resolveCredential:async()=>{resolving.resolve();return new Promise(()=>{});},protocol:{async *stream(r,s){requests++;yield* protocol.stream(r,s);}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await resolving.promise;
  assert.equal((await s.cancel({branchId:'main'})).status,'cancelled');assert.equal(requests,0);
  const records=await f.records(s.sessionId),[child]=values(records,'conversation:');
  assert.equal(child.input.delivery,'included');assert.equal(child.input.turnId,child.turn.id);assert.equal(child.turn.terminal.status,'cancelled');
  assert.equal(values(records,'attempt:').length,0);
});

test('revoked evidence sources stop adoption and remain required for reading after completion or restore',async t=>{
  let permitted=true;
  const reached=deferred(),release=deferred();
  const f=await setup(t,{channels:[workflow({beforeAdopt:async()=>{reached.resolve();await release.promise;}})],authorize:a=>a.action==='cancel'||!a.sources.includes('cases')||permitted});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await reached.promise;permitted=false;release.resolve();
  await until(async()=> (await f.records(s.sessionId)).get('input').terminal?.code==='authorization-revoked');
  await assert.rejects(s.findInput('q'),/forbidden/);assert.equal((await s.cancel({branchId:'main'})).status,'failed');
  permitted=true;await s.resume();assert.deepEqual(await s.submission('q').wait(),{status:'failed',code:'authorization-revoked'});
  assert.deepEqual((await s.findInput('q'))?.progress.details,{total:2,completed:0});
});

test('unassigned artifact references and corrupted artifact contents are rejected',async t=>{
  for(const mode of ['unknown','corrupt'] as const){
    const f=await setup(t,{channels:[workflow({tools:['query','read_artifact']})],maxModelOutputBytes:256,
      registeredTools:[defineTool({...query(),execute:()=>({data:'x'.repeat(1000)})})],protocol:{async *stream(r,s){
        const previous=r.payload.messages.filter(m=>m.role==='tool');
        if(r.payload.tools&&previous.length===1){
          let reference=/artifactRef=([a-f0-9-]+)/.exec(previous[0].content)![1];
          if(mode==='unknown')reference='00000000-0000-4000-8000-000000000000';
          else await writeFile(join(f.dataDir,'investigation','sessions',session.sessionId,'artifacts',`${reference}.json`),'changed');
          yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'page',name:'read_artifact',arguments:JSON.stringify({artifactRef:reference,offset:0,maxBytes:100})}]};return;
        }yield* protocol.stream(r,s);
      }},
    });
    const session=await f.create();await(await session.submit({branchId:'main',requestId:'q',content:'x'})).wait();
    const call=values(await f.records(session.sessionId),'call:')[1];assert.equal(call.outcome,'failed');assert.match(call.message,mode==='unknown'?/artifact-forbidden/:/artifact-corrupt/);
  }
});

test('JSONL with a completed call but missing paired history is rejected rather than sent to the model',async t=>{
  const f=await setup(t);const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();await f.core.close();
  const path=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl');
  const rows=(await readFile(path,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  for(const row of rows)row.changes=row.changes.filter((change:any)=>!(change.id.startsWith('message:')&&change.value.role==='tool'));
  await writeFile(path,rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
  const restored=await f.open();await assert.rejects(restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner}),/corrupt-session/);
});

test('tool quota stops and pairs the whole requested batch before any action',async t=>{
  let executed=0;
  const f=await setup(t,{channels:[workflow({limits:{maxToolCalls:1}})],registeredTools:[defineTool({...query(),execute:()=>{executed++;return {data:'x'};}})],protocol:{async *stream(){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'a',name:'query',arguments:'{"caseId":"1"}'},{id:'b',name:'query',arguments:'{"caseId":"2"}'}]};}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'tool-call-limit'});assert.equal(executed,0);
  const records=await f.records(s.sessionId);assert.ok(values(records,'call:').every(c=>c.outcome==='failed'&&c.attempts===0));
  const conversation=values(records,'conversation:')[0];
  assert.equal(readHistory(records,{id:conversation.id,count:conversation.messageCount}).filter(m=>m.role==='tool').length,2);
});

test('retained evidence checks original resource arguments for reading without requiring tool execution permission',async t=>{
  let canRead=true,canExecute=true;
  const f=await setup(t,{authorize:a=>{
    if(a.action==='tool')return canExecute;
    if(a.action==='read'&&a.tool?.name==='query'&&(a.tool.arguments as any)?.caseId==='42')return canRead;
    return true;
  }});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  canExecute=false;assert.equal((await s.findInput('q'))?.status,'completed');
  canRead=false;await assert.rejects(s.view(),/forbidden/);await assert.rejects(s.findInput('q'),/forbidden/);
  assert.equal((await f.core.listSessions({channel:'investigation',principal:owner})).items.length,0);
  await f.core.close();const restored=await f.open();const handle=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await assert.rejects(handle.view(),/forbidden/);await assert.rejects(handle.findInput('q'),/forbidden/);
});

test('read authorization returns the captured stage even if new evidence is adopted while it waits',async t=>{
  const toolStarted=deferred(),toolRelease=deferred(),readStarted=deferred(),readRelease=deferred();let waitRead=false;
  const f=await setup(t,{registeredTools:[defineTool({...query(),execute:async()=>{toolStarted.resolve();await toolRelease.promise;return {data:'new evidence'};}})],authorize:async a=>{
    if(a.action==='read'&&waitRead){waitRead=false;readStarted.resolve();await readRelease.promise;}return true;
  }});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await toolStarted.promise;
  waitRead=true;const pending=s.view();await readStarted.promise;toolRelease.resolve();
  await until(async()=> (await f.records(s.sessionId)).get('input').terminal?.status==='completed');readRelease.resolve();
  const observed=await pending;assert.equal(observed.latestInput?.output,undefined);assert.deepEqual(observed.latestInput?.progress.details,{total:2,completed:0});
  assert.equal((await s.view()).latestInput?.status,'completed');
});

test('revoking one retained resource stops the next model request before stage adoption',async t=>{
  let readable=true,requests=0;
  const f=await setup(t,{registeredTools:[defineTool({...query(),execute:()=>({data:'retained'}),toModel:()=>{readable=false;return 'retained';}})],authorize:a=>!(a.action==='read'&&a.tool?.name==='query'&&!readable),protocol:{async *stream(r,s){requests++;yield* protocol.stream(r,s);}}});
  const session=await f.create();await session.submit({branchId:'main',requestId:'q',content:'x'});
  await until(async()=> (await f.records(session.sessionId)).get('input').terminal?.code==='authorization-revoked');
  assert.equal(requests,1);readable=true;assert.deepEqual((await session.findInput('q'))?.progress.details,{total:2,completed:0});
});
