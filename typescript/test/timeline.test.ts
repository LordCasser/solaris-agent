import test from 'node:test';
import { once } from 'node:events';
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { defineInteractiveChannel, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { ModelPayload, Json } from '../src/index.js';
import { setup, owner, role, workflow, deferred, until } from './workflow-fixture.js';
import { historyRange, historyStats, indexHistory, readPayload } from '../src/history.js';
import { compactSetup, seed, isSummary, summaryText, longAnswer } from './compaction-fixture.js';
import { RecordTree } from '../src/record-tree.js';

const chat=()=>defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:10_000}});
async function quiet(session:any){await until(()=>!session.stored.job&&!session.stored.resuming);}

test('immutable branches retain original inputs, fixed pages and frozen payloads through a second fork and reopen',async t=>{
  const payloads:ModelPayload[]=[];
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(request){payloads.push(request.payload);yield {type:'result',stop:'stop',text:`answer:${request.payload.messages.at(-1)!.content}`};}}});
  const s=await f.create(),start=(await s.safePoints()).items[0];
  await assert.rejects(s.submit({requestId:'missing',content:'x'}),/invalid-branch-id/);
  await(await s.submit({branchId:'main',requestId:'a3',content:'A3'})).wait();await quiet(s);
  const point=(await s.safePoints()).items.at(-1)!;
  const oldHead=(await s.view()).branch!,page=await s.messages({limit:1});
  await(await s.submit({branchId:'main',requestId:'a4',content:'A4'})).wait();await quiet(s);
  const original=(await s.messages()).items,old=(await s.findInput('a3'))!;
  const fork=await s.rewind({operationId:'fork-b',pointId:point.pointId,expectedHead:(await s.view()).branch!});
  assert.equal((await s.view()).latestInput,undefined);assert.equal((await s.view()).active,false);
  await s.resume();assert.equal(payloads.length,2);
  await assert.rejects(s.submit({branchId:'main',requestId:'stale',content:'bad'}),/stale-branch/);
  assert.equal((await s.submit({branchId:fork.branch.branchId,requestId:'a4',content:'ignored'})).created,false);
  assert.deepEqual((await s.messages({branchId:'main'})).items,original);
  assert.equal((await s.messages({cursor:page.cursor})).branchId,'main');
  assert.deepEqual((await s.findInput('a3'))!.historyHead,old.historyHead);
  await(await s.submit({branchId:fork.branch.branchId,requestId:'b4',content:'B4'})).wait();await quiet(s);
  assert.deepEqual(payloads[2].messages.filter(m=>m.role!=='system').map(m=>m.content),['A3','answer:A3','B4']);
  const rawRows=(await readFile(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const rawNodes=new Map(rawRows.filter(row=>row.head).map(row=>[row.head,row]));
  const chain:any[]=[];for(let head=(await s.view()).branch!.head;head;head=rawNodes.get(head)?.parent)chain.push(rawNodes.get(head));
  const oracle=new Map<string,any>();for(const row of chain.reverse())for(const change of row.changes)oracle.set(change.id,change.value);
  const main=oracle.get('conversation:main'),expected=Array.from({length:main.messageCount},(_,i)=>oracle.get(`message:${main.id}:${i}`)).filter(message=>message.position).map(message=>message.content);
  assert.deepEqual((await s.messages()).items.map(message=>message.content),expected);
  const bHead=(await s.view()).branch!,second=await s.rewind({operationId:'fork-c',pointId:start.pointId,expectedHead:bHead});
  assert.deepEqual(await s.rewind({operationId:'fork-b',pointId:point.pointId,expectedHead:fork.from}),fork);
  assert.deepEqual((await s.view()).branch,second.branch);
  await assert.rejects(s.rewind({operationId:'fork-b',pointId:start.pointId,expectedHead:fork.from}),/rewind-id-conflict/);
  await assert.rejects(s.rewind({operationId:'stale',pointId:point.pointId,expectedHead:oldHead}),/stale-branch/);
  await assert.rejects(s.messages({cursor:page.cursor,branchId:second.branch.branchId}),/invalid-cursor/);
  await f.core.close();const reopened=await f.open();const h=await reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual((await h.view()).branch,second.branch);assert.equal((await h.messages()).items.length,0);
  assert.deepEqual((await h.messages({branchId:fork.branch.branchId})).items.map(m=>m.content),['A3','answer:A3','B4','answer:B4']);
  assert.equal((await h.listInputs()).items.length,3);assert.deepEqual(await h.rewind({operationId:'fork-b',pointId:point.pointId,expectedHead:fork.from}),fork);
});

test('workflow publishes a parent checkpoint after child closure and continuation uses its original parsed input, facts and fresh budgets',async t=>{
  let parsed=0,initial=0,reports=0;const hold=deferred(),entered=deferred();
  const base=workflow({report:async ctx=>{const facts=await ctx.toolFacts({investigationRef:'conversation:evidence.1'});assert.equal(facts.items.length,2);if(++reports===1){entered.resolve();await hold.promise;}}});
  const {kind:_kind,...config}=base;
  const channel=defineWorkflowChannel({...config,parseInput:value=>{parsed++;return String(value);},execute:{...base.execute,initial:input=>{initial++;return base.execute.initial(input);}}});
  const f=await setup(t,{channels:[channel]}),s=await f.create();
  const original=await s.submit({branchId:'main',requestId:'a',content:'task'});await entered.promise;
  const points=await s.safePoints();assert.deepEqual(points.items.map(p=>p.kind),['workflow-start','workflow-checkpoint']);
  await assert.rejects(s.rewind({operationId:'busy',pointId:points.items[1].pointId,expectedHead:(await s.view()).branch!}),/rewind-busy/);
  const cancelled=s.abort({branchId:'main'});hold.resolve();await cancelled;await original.wait();await quiet(s);
  const facts=await s.toolFacts({requestId:'a',investigationRef:'conversation:evidence.1'}),point=points.items[1];
  const fork=await s.rewind({operationId:'b',pointId:point.pointId,expectedHead:(await s.view()).branch!});
  await s.resume();assert.equal(reports,1);
  await assert.rejects(s.submit({branchId:fork.branch.branchId,requestId:'new-body',content:'task'}),/invalid-input/);
  const result=await(await s.submit({branchId:fork.branch.branchId,requestId:'b',continuation:true})).wait();
  assert.equal(result.status,'completed');assert.equal(parsed,1);assert.equal(initial,1);
  const inherited=await s.toolFacts({requestId:'b',investigationRef:'conversation:evidence.1'});
  assert.deepEqual(inherited.items,facts.items);assert.equal((await s.findInput('a'))!.status,'cancelled');
  assert.notEqual((await s.findInput('b'))!.branchId,'main');
});

test('CAS checks branch identity even on an empty fork; permission waiting and old cancellation cannot cross the switch',async t=>{
  const gate=deferred(),entered=deferred();let wait=false;
  const f=await setup(t,{channels:[chat()],authorize:async access=>{if(wait&&access.action==='cancel'){entered.resolve();await gate.promise;}return true;}}),s=await f.create();
  const before=(await s.view()).branch!,point=(await s.safePoints()).items[0];wait=true;
  const cancellation=s.abort({branchId:'main'});await entered.promise;
  const [first,second]=await Promise.allSettled([s.rewind({operationId:'one',pointId:point.pointId,expectedHead:before}),s.rewind({operationId:'two',pointId:point.pointId,expectedHead:before})]);
  assert.equal([first,second].filter(r=>r.status==='fulfilled').length,1);
  assert.equal((first.status==='rejected'?first:second as PromiseRejectedResult).reason.code,'stale-branch');
  gate.resolve();await assert.rejects(cancellation,/stale-branch/);
  assert.equal((await s.view()).branch!.head,before.head);
});

test('shared message chunks preserve old roots, sparse retained inputs and logarithmic page/tail access',()=>{
  let records=new RecordTree<unknown>();indexHistory(new Map(),records,[]);
  for(let i=0;i<8192;i++){
    const next=records.set(`message:00000000-0000-4000-8000-000000000001:${i}`,{role:i===64?'user':'assistant',content:`body${i}`,...(i===64?{turnId:'turn'}:{})});
    indexHistory(records,next,[{id:`message:00000000-0000-4000-8000-000000000001:${i}`,value:next.get(`message:00000000-0000-4000-8000-000000000001:${i}`)}]);records=next;
  }
  const old=records;historyStats.reset();
  const next=records.set('message:00000000-0000-4000-8000-000000000001:8192',{role:'assistant',content:'new'});indexHistory(records,next,[{id:'message:00000000-0000-4000-8000-000000000001:8192',value:next.get('message:00000000-0000-4000-8000-000000000001:8192')}]);
  assert.ok(historyStats.allocated<30);historyStats.reset();
  assert.deepEqual([...historyRange(old,{id:'00000000-0000-4000-8000-000000000001',count:8192},8188,8192)].map(e=>e.message.content),['body8188','body8189','body8190','body8191']);
  assert.ok(historyStats.nodes<25);assert.equal(historyStats.bodies,4);historyStats.reset();
  assert.equal([...historyRange(next,{id:'00000000-0000-4000-8000-000000000001',count:8193},0,8000,true)].length,1);assert.equal(historyStats.bodies,1);assert.ok(historyStats.nodes<25);
});


test('foreign safe points and forged complete unsafe-point records are rejected on cold replay',async t=>{
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create(),other=await f.create();
  const foreign=(await other.safePoints()).items[0];
  await assert.rejects(s.rewind({operationId:'foreign',pointId:foreign.pointId,expectedHead:(await s.view()).branch!}),/rewind-point-not-found/);
  await(await s.submit({branchId:'main',requestId:'a',content:'question'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  const unsafe=rows.find(row=>row.changes.some((c:any)=>c.id==='input:a'&&!c.value.terminal));
  unsafe.point={pointId:unsafe.head,branchId:unsafe.branchId,commitSeq:unsafe.seq,kind:'interactive-turn',requestId:'a'};
  await writeFile(file,rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
  const reopened=await f.open();await assert.rejects(reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner}),/corrupt-session/);
});

for(const complete of [false,true])test(`rewind ${complete?'complete write with lost receipt':'partial write'} publishes no unconfirmed candidate and reopens atomically`,async t=>{
  const f=await setup(t,{channels:[chat()]}),s=await f.create(),before=(await s.view()).branch!,point=(await s.safePoints()).items[0],journal=(s as any).stored.journal;
  const handle=journal.handle,write=handle.write.bind(handle);let writes=0;
  Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{
    if(complete){await write(buffer,offset,length,position);throw new Error('lost receipt');}
    if(writes++)throw new Error('interrupted');return write(buffer,offset,Math.min(50,length),position);
  }});
  const args={operationId:'fault',pointId:point.pointId,expectedHead:before};
  await assert.rejects(s.rewind(args),/storage-failed/);assert.deepEqual(journal.branch,before);
  await f.core.close();const reopened=await f.open(),h=await reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  if(complete){const receipt=await h.rewind(args);assert.deepEqual((await h.view()).branch,receipt.branch);assert.notEqual(receipt.branch.branchId,'main');}
  else {assert.deepEqual((await h.view()).branch,before);await h.resume();const receipt=await h.rewind(args);assert.notEqual(receipt.branch.branchId,'main');}
});

test('rewind authorization is revalidated against the same committed state after an awaited check',async t=>{
  let hold=false;const entered=deferred(),release=deferred();
  const f=await setup(t,{channels:[chat()],authorize:async access=>{if(hold&&access.action==='rewind'){entered.resolve();await release.promise;}return true;},protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  const before=(await s.view()).branch!,point=(await s.safePoints()).items[0];hold=true;
  const fork=s.rewind({operationId:'wait',pointId:point.pointId,expectedHead:before});await entered.promise;
  await(await s.submit({branchId:'main',requestId:'new',content:'new'})).wait();await quiet(s);release.resolve();
  await assert.rejects(fork,/stale-branch/);assert.equal((await s.view()).branch!.branchId,'main');
});

test('forking inside an older summary range excludes its later adoption and rolling compaction keeps old frozen payloads',async t=>{
  const payloads:ModelPayload[]=[];let force=false;
  const f=await compactSetup(t,{protocol:{async *stream(r){if(force&&!isSummary(r.payload)){force=false;throw new ModelError('context-overflow');}payloads.push(r.payload);yield {type:'result',stop:'stop',text:isSummary(r.payload)?summaryText:longAnswer};}}}),s=await f.create();
  await seed(s,2);await quiet(s);const point=(await s.safePoints()).items.at(-1)!;
  await seedMore('main',2,5);const stored=(s as any).stored,source=stored.records;
  const originalRequests=[...source.entries()].filter(([id]:[string,unknown])=>id.startsWith('request:')).map(([,request]:[string,any])=>request);
  const frozen=originalRequests.map((request:any)=>readPayload(source,request.payload));
  assert.ok([...source.keys()].some((id:string)=>id.startsWith('compaction:')));
  for(const [id,range] of source as ReadonlyMap<string,any>)if(id.startsWith('compaction:')&&range.replacement){
    const old=source.get(`request:${range.source}`),replacement=source.get(`request:${range.replacement}`);
    assert.equal(old.payload.history.ref,replacement.payload.history.ref);assert.notDeepEqual(readPayload(source,old.payload),readPayload(source,replacement.payload));
  }
  const fork=await s.rewind({operationId:'inside',pointId:point.pointId,expectedHead:(await s.view()).branch!});
  assert.equal(stored.records.get('conversation:main').compaction,undefined);
  await seedMore(fork.branch.branchId,5,8);force=true;await seedMore(fork.branch.branchId,8,9);
  const last=payloads.filter(payload=>!isSummary(payload)).at(-1)!;
  for(const index of [0,1,5,6,7,8])assert.equal(last.messages.filter(message=>message.content.includes(`question ${index};`)).length,1);
  for(const index of [2,3,4])assert.ok(!JSON.stringify(last).includes(`question ${index};`));
  assert.deepEqual(originalRequests.map((request:any)=>readPayload(source,request.payload)),frozen);
  await f.core.close();const reopened=await f.open();const h=await reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});assert.equal((await h.messages()).items.length,12);
  async function seedMore(branchId:string,from:number,to:number){for(let i=from;i<to;i++){assert.equal((await(await s.submit({branchId,requestId:`q${i}`,content:`question ${i}; keep this exact constraint`})).wait()).status,'completed');await quiet(s);}}
});

test('summary source uses original gaps and the exact callRef even when sibling turns reuse provider IDs',async t=>{
  const {summaryPayload}=await import('../src/compaction.js');
  const {defineTool}=await import('../src/index.js');const {query}=await import('./workflow-fixture.js');
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,tools:['query']}})],tools:[defineTool(query())],protocol:{async *stream(r){
    if(r.payload.messages.at(-1)?.role==='user')yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'shared-provider-id',name:'query',arguments:JSON.stringify({caseId:r.payload.messages.at(-1)!.content})}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}}),s=await f.create();
  await(await s.submit({branchId:'main',requestId:'a3',content:'A3'})).wait();await quiet(s);const point=(await s.safePoints()).items.at(-1)!;
  await(await s.submit({branchId:'main',requestId:'a4',content:'A4'})).wait();await quiet(s);
  const stored=(s as any).stored,oldCalls=[...stored.records].filter(([id]:[string,unknown])=>id.startsWith('call:')).map(([,call]:[string,any])=>call);
  const fork=await s.rewind({operationId:'branch',pointId:point.pointId,expectedHead:(await s.view()).branch!});
  await(await s.submit({branchId:fork.branch.branchId,requestId:'b4',content:'B4'})).wait();await quiet(s);
  const records=stored.records,c=records.get('conversation:main'),payload={model:'text',maxOutputTokens:256,history:stored.modelHistory(c)};
  const material=JSON.stringify(summaryPayload(records,payload,{from:1,to:c.messageCount}));
  assert.ok(material.includes(oldCalls[0].callRef));assert.ok(!material.includes(oldCalls[1].callRef));
  const bCall=[...records].filter(([id]:[string,unknown])=>id.startsWith('call:')).map(([,call]:[string,any])=>call).find((call:any)=>call.prepared.caseId==='B4');assert.ok(material.includes(bCall.callRef));
  const notes=[{before:1,content:'FROM'},{before:2,content:'INSIDE'},{before:3,content:'TO'},{before:4,content:'COUNT'}];
  const id=c.id,raw=new Map<string,unknown>([['init',{owner,kind:'interactive'}],['conversation:main',{key:'main',id,turn:{id:'turn'}}],...['fixed','one','two','tail'].map((content,index)=>[`message:${id}:${index}`,{role:'assistant',content}] as [string,unknown])]);
  const source={model:'text',maxOutputTokens:256,history:{id,count:4,notes}},summary=summaryPayload(raw,source,{from:1,to:3});
  assert.ok(summary.messages[1].content.includes('FROM'));assert.ok(summary.messages[1].content.includes('INSIDE'));assert.ok(!summary.messages[1].content.includes('"TO"'));assert.ok(!summary.messages[1].content.includes('COUNT'));
  raw.set('request:summary',{result:{text:'saved summary'}});raw.set('compaction:range',{source:'range',summary:'summary',historyId:id,from:1,to:3,replacement:'replacement'});
  const replacement=readPayload(raw,{...source,history:{...source.history,compaction:'range'}});
  assert.ok(!replacement.messages.some(message=>['FROM','INSIDE'].includes(message.content)));assert.deepEqual(replacement.messages.slice(-3).map(message=>message.content),['TO','tail','COUNT']);
});

test('empty fork depth and non-message commits do not change fixed page access or allocate message chunks',async t=>{
  const f=await setup(t,{channels:[chat()]}),s=await f.create(),point=(await s.safePoints()).items[0];
  historyStats.reset();
  for(let i=0;i<64;i++)await s.rewind({operationId:`empty-${i}`,pointId:point.pointId,expectedHead:(await s.view()).branch!});
  assert.equal(historyStats.allocated,0);historyStats.reset();
  const page=await s.messages();assert.equal(page.items.length,0);assert.equal(historyStats.bodies,0);assert.equal(historyStats.nodes,0);
  const before=(await s.view()).branch;await f.core.close();const reopened=await f.open(),h=await reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual((await h.view()).branch,before);assert.equal((await h.messages()).items.length,0);assert.equal((await h.safePoints()).items.length,1);
});


test('cancelled non-cooperative tool callback cannot publish into either branch after rewind',async t=>{
  const {defineTool}=await import('../src/index.js');const {query}=await import('./workflow-fixture.js');
  const entered=deferred(),release=deferred();
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,tools:['query']}})],tools:[defineTool({...query(),execute:async()=>{entered.resolve();await release.promise;return {data:{late:true}};}})],protocol:{async *stream(r){if(r.payload.messages.at(-1)?.content==='A')yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'old',name:'query',arguments:'{"caseId":"A"}'}]};else yield {type:'result',stop:'stop',text:'B answer'};}}}),s=await f.create();
  const point=(await s.safePoints()).items[0];await s.submit({branchId:'main',requestId:'a',content:'A'});await entered.promise;
  await s.abort({branchId:'main'});await quiet(s);
  const old=(s as any).stored.journal.branchSnapshot('main').records,fork=await s.rewind({operationId:'late',pointId:point.pointId,expectedHead:(await s.view()).branch!});
  await(await s.submit({branchId:fork.branch.branchId,requestId:'b',content:'B'})).wait();await quiet(s);const before=(await s.view()).commitSeq;
  release.resolve();await new Promise(resolve=>setImmediate(resolve));
  assert.equal((await s.view()).commitSeq,before);assert.equal((await s.findInput('a'))!.status,'cancelled');
  assert.ok(!JSON.stringify([...old]).includes('late'));assert.deepEqual((await s.messages()).items.map(message=>message.content),['B','B answer']);
});

test('old input, SSE and duplicate admission authorize their frozen input head rather than a later suffix',async t=>{
  const {defineTool}=await import('../src/index.js');const {query}=await import('./workflow-fixture.js');let readable=true;
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,tools:['query']}})],tools:[defineTool(query())],authorize:access=>readable||(access.action==='rewind'?!access.sources.includes('cases'):access.action!=='read'||(access.tool?.arguments as any)?.caseId!=='secret'),protocol:{async *stream(r){if(r.payload.messages.at(-1)?.content==='A4')yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'secret',name:'query',arguments:'{"caseId":"secret"}'}]};else yield {type:'result',stop:'stop',text:'answer'};}}}),s=await f.create();
  await(await s.submit({branchId:'main',requestId:'a3',content:'A3'})).wait();await quiet(s);const prefix=(await s.findInput('a3'))!,point=(await s.safePoints()).items.at(-1)!;
  await(await s.submit({branchId:'main',requestId:'a4',content:'A4'})).wait();await quiet(s);const head=(await s.view()).branch!;readable=false;
  assert.equal((await s.findInput('a3'))!.status,'completed');await assert.rejects(s.findInput('a4'),/forbidden/);
  const snapshot=await s.watch({requestId:'a3'}).next();assert.equal(snapshot.value!.input.historyHead,prefix.historyHead);
  assert.equal((await s.submit({requestId:'a3',content:'ignored'})).created,false);
  assert.deepEqual((await s.messages({branchId:'main',head:prefix.historyHead,untilCommit:prefix.commitSeq})).items.map(message=>message.content),['A3','answer']);
  await s.rewind({operationId:'permitted-prefix',pointId:point.pointId,expectedHead:head});assert.equal((await s.view()).active,false);
});

test('cold rewind batches reject missing fields and mismatched outer scope',async t=>{
  const f=await setup(t,{channels:[chat()]}),s=await f.create(),point=(await s.safePoints()).items[0];
  await s.rewind({operationId:'valid',pointId:point.pointId,expectedHead:(await s.view()).branch!});await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),text=await readFile(file,'utf8'),original=text.trim().split('\n').map(line=>JSON.parse(line));
  for(const field of ['operationId','pointId','expectedHead','branchId','outer-parent']){
    const rows=structuredClone(original),row=rows.find(row=>row.rewind);
    if(field==='outer-parent')row.parent='foreign';else delete row.rewind[field];
    await writeFile(file,rows.map(row=>JSON.stringify(row)).join('\n')+'\n');const reopened=await f.open();await assert.rejects(reopened.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner}),/corrupt-session/);await reopened.close();
  }
});


test('real HTTP opens a base-authorized handle then reads old input, SSE, head, duplicate and rewind by the selected scope',async t=>{
  const {createHttpServer,defineTool}=await import('../src/index.js');const {query}=await import('./workflow-fixture.js');let readable=true;
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,tools:['query']}})],tools:[defineTool(query())],authorize:access=>readable||(access.action==='rewind'?!access.sources.includes('cases'):access.action!=='read'||(access.tool?.arguments as any)?.caseId!=='secret'),protocol:{async *stream(r){if(r.payload.messages.at(-1)?.content==='secret')yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'secret',name:'query',arguments:'{"caseId":"secret"}'}]};else yield {type:'result',stop:'stop',text:'answer'};}}}),s=await f.create();
  await(await s.submit({branchId:'main',requestId:'prefix',content:'allowed'})).wait();await quiet(s);const prefix=(await s.findInput('prefix'))!,point=(await s.safePoints()).items.at(-1)!;
  await(await s.submit({branchId:'main',requestId:'suffix',content:'secret'})).wait();await quiet(s);const expectedHead=(await s.view()).branch!;
  const http=createHttpServer(f.core,()=>owner);http.listen(0,'127.0.0.1');await once(http,'listening');t.after(async()=>{http.closeAllConnections();await new Promise<void>(resolve=>http.close(()=>resolve()));});
  const address=http.address() as {port:number},url=`http://127.0.0.1:${address.port}/channels/investigation/sessions/${s.sessionId}`;
  const post=(path:string,body:unknown)=>fetch(url+path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});readable=false;
  assert.equal((await fetch(url)).status,403);assert.equal((await fetch(url+'/inputs/suffix')).status,403);assert.equal((await fetch(url+'/messages')).status,403);
  const input=await fetch(url+'/inputs/prefix');assert.equal(input.status,200);assert.equal((await input.json() as any).historyHead,prefix.historyHead);
  const messages=await fetch(url+`/messages?branchId=main&head=${prefix.historyHead}&untilCommit=${prefix.commitSeq}`);assert.equal(messages.status,200);assert.deepEqual((await messages.json() as any).items.map((message:any)=>message.content),['allowed','answer']);
  const stream=await fetch(url+'/inputs/prefix/events');assert.equal(stream.status,200);assert.match(await stream.text(),/event: result/);
  assert.equal((await post('/inputs',{requestId:'prefix',branchId:'stale',content:'ignored'})).status,200);assert.equal((await post('/inputs',{requestId:'suffix',branchId:'main',content:'ignored'})).status,403);
  const list=await fetch(url+'/inputs');assert.equal(list.status,200);assert.deepEqual((await list.json() as any).items.map((input:any)=>input.requestId),['prefix']);
  const rewind=await post('/rewinds',{operationId:'http-prefix',pointId:point.pointId,expectedHead});assert.equal(rewind.status,201);const receipt=await rewind.json() as any;
  assert.equal((await post('/rewinds',{operationId:'http-prefix',pointId:point.pointId,expectedHead})).status,200);
  assert.equal((await s.view()).branch!.branchId,receipt.branch.branchId);assert.equal((await fetch(url)).status,200);
});
