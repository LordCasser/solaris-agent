import assert from 'node:assert/strict';
import test from 'node:test';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { defineInteractiveChannel } from '../src/index.js';
import { validateSessionRecords, validateSessionRecordsFull } from '../src/session-records.js';
import { indexHistory, historyStats } from '../src/history.js';
import { RecordTree, recordTreeStats } from '../src/record-tree.js';
import { validationStats, validationPlanStats } from '../src/record-validation.js';
import { freeze } from '../src/util.js';
import type { Change } from '../src/journal.js';
import { setup, role } from './workflow-fixture.js';
import { compactSetup, seed } from './compaction-fixture.js';
import { Journal } from '../src/journal.js';
import type { FileHandle } from 'node:fs/promises';

function error(fn:()=>void){try{fn();return undefined;}catch(value){return [(value as {code:string}).code,(value as {status:number}).status];}}
function candidate(previous:RecordTree<unknown>,changes:readonly Change[]){let next=previous;for(const {id,value} of changes)next=next.set(id,value);indexHistory(previous,next,changes);return next;}
function compare(previous:RecordTree<unknown>,changes:readonly Change[]){
  const next=candidate(previous,changes),plain=new Map(next),prior=new Map(previous);
  const full=error(()=>validateSessionRecordsFull(plain,prior));
  const incremental=error(()=>validateSessionRecords(next,previous,changes));
  assert.deepEqual(incremental,full,JSON.stringify(changes.map(({id})=>id)));
  return {next,error:full};
}
async function batches(file:string){return (await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line) as {changes:Change[]});}
function checkBatches(rows:{changes:Change[]}[]){
  let current=new RecordTree<unknown>();indexHistory(new Map(),current,[]);const snapshots:RecordTree<unknown>[]=[];
  for(const row of rows){const changes=row.changes.map(({id,value})=>({id,value:freeze(value)}));const result=compare(current,changes);assert.equal(result.error,undefined);snapshots.push(current);current=result.next;}
  assert.equal(snapshots[0].size,0);return current;
}

test('incremental validation agrees with independently materialized full records for every legal and adversarial batch',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:20_000}})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  for(let n=0;n<8;n++)await(await s.submit({branchId:'main',requestId:`r${n}`,content:`input${n}`})).wait();
  await f.core.close();const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const requests=[...current].filter(([id])=>id.startsWith('request:'));
  const [requestId,request]=requests[0] as [string,any],conversation=current.get('conversation:main') as any;
  const changes:Change[][]=[
    [{id:'unknown',value:{}}],
    [{id:requestId,value:{...request,payload:{...request.payload,history:{...request.payload.history,count:0}}}}],
    [{id:'conversation:main',value:{...conversation,id:'00000000-0000-4000-8000-000000000001'}}],
    [{id:'conversation:main',value:{...conversation,messageCount:conversation.messageCount-1}}],
    [{id:'conversation:main',value:{...conversation,role:'missing'}}],
    [{id:'conversation:main',value:{...conversation,turn:{...conversation.turn,id:'00000000-0000-4000-8000-000000000002'}}}],
    [{id:'attempt:orphan',value:{requestRef:'missing',number:1,recordedAt:0,usage:{},finalFields:[]}}],
    [{id:'attempt:old-target',value:{requestRef:request.requestRef,number:8,recordedAt:0,usage:{},finalFields:[]}}],
    [{id:`message:${conversation.id}:${conversation.messageCount}`,value:{role:'assistant',content:'orphan'}}],
    [{id:[...current.keys()].find(id=>id.startsWith('message:'))!,value:{role:'system',content:'rewrite'}}],
    [{id:'call:late',value:{callRef:'late',conversationKey:'main',turnId:conversation.turn.id,providerId:'late',name:'query',rawArguments:'{}',deadlineAt:0,attempts:0}}],
    [{id:requestId,value:{...request,result:{...request.result,text:'changed'}}}],
  ];
  for(const batch of changes){const result=compare(current,batch);assert.deepEqual(result.error,['corrupt-session',503]);assert.equal(current.get(requestId),request);}
  const [lastId,last]=requests.at(-1) as [string,any];
  // A failed candidate does not replace the verified prefix or poison its plan.
  assert.equal(compare(current,[{id:lastId,value:last}]).error,undefined);
});

test('workflow tool, evidence, parent checkpoint and compaction links retain the complete validator as oracle',async t=>{
  const f=await setup(t),s=await f.create();await(await s.submit({branchId:'main',requestId:'workflow',content:'case'})).wait();await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const [id,call]=[...current].find(([id])=>id.startsWith('call:'))! as [string,any];
  for(const value of [{...call,conversationKey:'missing'},{...call,message:'wrong receipt'},{...call,evidence:{data:'changed',isError:false}}])assert.deepEqual(compare(current,[{id,value}]).error,['corrupt-session',503]);
});

test('an attempt update avoids reprojecting unrelated frozen requests and preserves old roots',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:20_000}})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  for(let n=0;n<32;n++)await(await s.submit({branchId:'main',requestId:`r${n}`,content:'input'})).wait();await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const [id,attempt]=[...current].find(([id])=>id.startsWith('attempt:'))! as [string,any];
  const changes=[{id,value:{...attempt,usage:{input:1}}}],next=candidate(current,changes);
  historyStats.reset();validationStats.reset();recordTreeStats.reset();validateSessionRecords(next,current,changes);
  assert.equal(historyStats.bodies,0);assert.ok(validationPlanStats(current).dependencyEdges<current.size*10);assert.equal(validationPlanStats(current).reverseMemberships,validationPlanStats(current).dependencyEdges);assert.ok(validationStats.units<=4);assert.ok(validationStats.entries<=3);assert.equal((current.get(id) as any).usage.input,undefined);
});

test('compaction adoption, original inputs and old request references invalidate reverse validation dependencies',async t=>{
  const f=await compactSetup(t),s=await f.create();await seed(s,5);await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const [id,range]=[...current].find(([key])=>key.startsWith('compaction:'))! as [string,any];
  for(const value of [{...range,to:range.to+1},{...range,replacement:'missing'},{...range,historyRef:'missing'}])assert.deepEqual(compare(current,[{id,value}]).error,['corrupt-session',503]);
  const inputId='input:q0',input=current.get(inputId) as any;
  assert.deepEqual(compare(current,[{id:inputId,value:{...input,content:'changed historical source'}}]).error,['corrupt-session',503]);
});

test('validated candidates stay unpublished after validation failure and a complete write with a lost receipt',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  await(await s.submit({branchId:'main',requestId:'a',content:'input'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),journal=await Journal.open(file,validateSessionRecords);await journal.repairTail();
  const old=journal.records,seq=journal.seq,branch=journal.branch,oldUsage=journal.usageSnapshot(),bytes=await readFile(file),c=old.get('conversation:main') as any;
  await assert.rejects(journal.commit(()=>[{id:'conversation:main',value:{...c,messageCount:0}}]),/corrupt-session/);
  assert.equal(journal.records,old);assert.equal(journal.seq,seq);assert.equal(journal.usageSnapshot().facts,oldUsage.facts);assert.deepEqual(await readFile(file),bytes);
  await assert.rejects(journal.commit(records=>{(records as unknown as Map<string,unknown>).set('bad','mutation');throw new Error('callback');}),/callback/);
  assert.equal(journal.records.has('bad'),false);
  const [id,attempt]=[...old].find(([id])=>id.startsWith('attempt:'))! as [string,any];
  await journal.commit(()=>[{id,value:{...attempt,usage:{input:1}}}]);
  const confirmed=journal.records,confirmedUsage=journal.usageSnapshot(),confirmedSeq=journal.seq,handle=(journal as unknown as {handle:FileHandle}).handle,write=handle.write.bind(handle);
  Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{await write(buffer,offset,length,position);throw new Error('lost receipt');}});
  await assert.rejects(journal.commit(()=>[{id,value:{...attempt,usage:{input:2}}}]),/storage-failed/);
  assert.equal(journal.records,confirmed);assert.equal(journal.usageSnapshot().facts,confirmedUsage.facts);assert.equal(journal.seq,confirmedSeq);assert.ok(validationPlanStats(confirmed).units>0);assert.deepEqual(old.get(id),attempt);assert.equal(branch?.branchId,journal.branch?.branchId);
  delete (handle as unknown as {write?:unknown}).write;await journal.close();
  const reopened=await Journal.open(file,validateSessionRecords);assert.equal(reopened.seq,confirmedSeq+1);assert.equal((reopened.records.get(id) as any).usage.input,2);assert.equal([...reopened.usageSnapshot().facts.attempts.values()].find(candidate=>candidate.requestRef===attempt.requestRef)?.usage.input,2);await reopened.close();
});

test('attempt identity cannot move to another frozen request',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  for(const requestId of ['one','two'])await(await s.submit({branchId:'main',requestId,content:'input'})).wait();await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'))),attempts=[...current].filter(([id])=>id.startsWith('attempt:')) as [string,any][];
  const [firstId,first]=attempts[0],[secondId,second]=attempts[1];
  // Move one request's two-attempt sequence to the other, replacing its former result marker in the same batch.
  const changes=[{id:firstId,value:{...first,requestRef:second.requestRef,number:1}},{id:secondId,value:{...second,requestRef:first.requestRef,number:1}}];
  assert.deepEqual(compare(current,changes).error,['corrupt-session',503]);
});

test('published heads release old validation plans and rewind rebuilds its target plan on the first write',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  const journal=(s as any).stored.journal as Journal,old:ReadonlyMap<string,unknown>[]=[];
  const start=(await s.safePoints()).items[0];
  for(let n=0;n<4;n++){
    old.push(journal.records);await(await s.submit({branchId:'main',requestId:`r${n}`,content:'input'})).wait();
    assert.ok(validationPlanStats(journal.records).units>0);
    for(const records of old)assert.equal(validationPlanStats(records).units,0);
  }
  const leaving=journal.records,receipt=await s.rewind({operationId:'release',pointId:start.pointId,expectedHead:(await s.view()).branch!});
  assert.equal(validationPlanStats(leaving).units,0);assert.equal(validationPlanStats(journal.records).units,0);
  await(await s.submit({branchId:receipt.branch.branchId,requestId:'new',content:'new input'})).wait();
  assert.ok(validationPlanStats(journal.records).units>0);
  // An independent materialization checks the rebuilt target prefix; no former head's plan is required.
  validateSessionRecordsFull(new Map(journal.records));
});
