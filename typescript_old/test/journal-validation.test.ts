import assert from 'node:assert/strict';
import test from 'node:test';
import { appendFile,readFile,writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { defineGenerationChannel,defineInteractiveChannel,ServiceError } from '../src/index.js';
import { validateSessionRecords, validateSessionRecordsFull } from '../src/core/records/validation.js';
import { indexHistory, historyStats } from '../src/core/context/history.js';
import { RecordTree, recordTreeStats } from '../src/core/records/tree.js';
import { validationStats, validationPlanStats } from '../src/core/records/validation.js';
import { freeze } from '../src/util.js';
import { Journal } from '../src/core/storage/journal.js';
import { readArtifact } from '../src/core/storage/artifacts.js';
import { hydrateResponseChange } from '../src/core/storage/response-codec.js';
import type { Change } from '../src/core/storage/journal.js';
import { setup, role, deferred } from './workflow-fixture.js';
import { compactSetup, seed } from './compaction-fixture.js';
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
async function batches(file:string){
  const records=new Map<string,unknown>(),rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line) as {changes:Change[]});
  for(const row of rows){const changes=[];for(const change of row.changes)changes.push({...change,value:await hydrateResponseChange(dirname(file),change.id,change.value,records,readArtifact)});row.changes=changes;for(const change of changes)records.set(change.id,change.value);}
  return rows;
}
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
    [{id:'conversation:main',value:{...conversation,configurationKey:'missing'}}],
    [{id:'conversation:main',value:{...conversation,turn:{...conversation.turn,id:'00000000-0000-4000-8000-000000000002'}}}],
    [{id:'attempt:orphan',value:{requestRef:'missing',number:1,recordedAt:0,usage:{},finalFields:[]}}],
    [{id:'attempt:old-target',value:{requestRef:request.requestRef,number:8,recordedAt:0,usage:{},finalFields:[]}}],
    [{id:`message:${conversation.id}:${conversation.messageCount}`,value:{role:'assistant',content:'orphan'}}],
    [{id:[...current.keys()].find(id=>id.startsWith('message:'))!,value:{role:'system',content:'rewrite'}}],
    [{id:'call:late',value:{callRef:'late',conversationKey:'main',turnId:conversation.turn.id,providerCallId:'late',name:'query',rawArguments:'{}',deadlineAt:0,attempts:0}}],
    [{id:requestId,value:{...request,result:{...request.result,text:'changed'}}}],
  ];
  for(const batch of changes){const result=compare(current,batch);assert.deepEqual(result.error,['corrupt-session',503],JSON.stringify(batch.map(({id})=>id)));assert.equal(current.get(requestId),request);}
  const [lastId,last]=requests.at(-1) as [string,any];
  // A failed candidate does not replace the verified prefix or poison its plan.
  assert.equal(compare(current,[{id:lastId,value:last}]).error,undefined);
});

test('workflow tool, evidence, parent checkpoint and compaction links retain the complete validator as oracle',async t=>{
  const f=await setup(t),s=await f.create();await(await s.submit({branchId:'main',requestId:'workflow',content:'case'})).wait();await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const [id,call]=[...current].find(([id])=>id.startsWith('call:'))! as [string,any];
  for(const value of [{...call,conversationKey:'missing'},{...call,message:'wrong receipt'},{...call,evidence:{data:'changed',isError:false}}])assert.deepEqual(compare(current,[{id,value}]).error,['corrupt-session',503]);
  assert.ok(Number.isSafeInteger(call.startedAt));
  const {startedAt:_startedAt,...withoutStart}=call;
  for(const value of [{...call,startedAt:call.startedAt+1},{...call,startedAt:'unknown'},withoutStart])assert.deepEqual(compare(current,[{id,value}]).error,['corrupt-session',503]);
});

test('an attempt update avoids reprojecting unrelated frozen requests and preserves old roots',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:20_000}})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  for(let n=0;n<32;n++)await(await s.submit({branchId:'main',requestId:`r${n}`,content:'input'})).wait();await f.core.close();
  const current=checkBatches(await batches(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl')));
  const [id,attempt]=[...current].find(([id])=>id.startsWith('attempt:'))! as [string,any];
  const changes=[{id,value:{...attempt,usage:{input:1}}}],next=candidate(current,changes);
  historyStats.reset();validationStats.reset();recordTreeStats.reset();validateSessionRecords(next,current,changes);
  assert.equal(historyStats.bodies,0);assert.ok(validationPlanStats(current).dependencyEdges<current.size*10);assert.equal(validationPlanStats(current).reverseMemberships,validationPlanStats(current).dependencyEdges);assert.ok(validationStats.units<=4);
  // Historical request validation resolves its owner input through the turn index.
  // The extra indexed lookup stays constant as the journal grows to 32 turns above.
  assert.ok(validationStats.entries<=4,JSON.stringify(validationStats));assert.equal((current.get(id) as any).usage.input,undefined);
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

test('structured failure details are immutable for the same input through hot, full, and cold validation',async t=>{
  const details={constraint:'material-read',conversationId:'c-1'};
  const channel=defineGenerationChannel<string,string>({name:'investigation',version:'1',generate:{model:'model/text',instructions:'answer',sampling:{maxOutputTokens:128}},readOutput:()=>{throw new ServiceError('conversation-forbidden',403,details);}});
  const f=await setup(t,{channels:[channel],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}}),s=await f.create();
  assert.deepEqual(await(await s.submit({requestId:'structured',content:'case'})).wait(),{status:'failed',code:'conversation-forbidden',details});
  await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),rows=await batches(file),current=checkBatches(rows),previous=new Map(current);
  const original=previous.get('input') as any,changedDetails={...details,conversationId:'c-2'};
  const changed={...original,stop:{...original.stop,details:changedDetails},terminal:{...original.terminal,details:changedDetails}};
  const mutation=[{id:'input',value:changed}];
  assert.deepEqual(error(()=>validateSessionRecordsFull(new Map([...previous,['input',changed]]),previous)),['corrupt-session',503]);
  assert.deepEqual(error(()=>validateSessionRecords(new Map([...previous,['input',changed]]),previous,mutation)),['corrupt-session',503]);

  const noDetails={...original,stop:{...original.stop},terminal:{...original.terminal}};delete noDetails.stop.details;delete noDetails.terminal.details;
  const absentBase=new Map([...previous,['input',noDetails]]),supplemented={...noDetails,stop:{...noDetails.stop,details},terminal:{...noDetails.terminal,details}};
  assert.deepEqual(error(()=>validateSessionRecordsFull(new Map([...absentBase,['input',supplemented]]),absentBase)),['corrupt-session',503]);
  assert.deepEqual(error(()=>validateSessionRecords(new Map([...absentBase,['input',supplemented]]),absentBase,[{id:'input',value:supplemented}])),['corrupt-session',503]);

  for(const malformed of [null,'private',4,[]]) {
    const bad={...original,stop:{...original.stop,details:malformed},terminal:{...original.terminal,details:malformed}};
    assert.deepEqual(error(()=>validateSessionRecordsFull(new Map([...previous,['input',bad]]))),['corrupt-session',503]);
  }

  const requestEntry=[...previous].find(([id])=>id==='request'||id.startsWith('request:'))! as [string,any];
  const withRequestStop=new Map(previous);withRequestStop.set(requestEntry[0],{...requestEntry[1],stop:{status:'failed',code:original.stop.code,details}});
  assert.doesNotThrow(()=>validateSessionRecordsFull(withRequestStop));
  const changedRequest={...(withRequestStop.get(requestEntry[0]) as any),stop:{status:'failed',code:original.stop.code,details:changedDetails}};
  assert.deepEqual(error(()=>validateSessionRecordsFull(new Map([...withRequestStop,[requestEntry[0],changedRequest]]),withRequestStop)),['corrupt-session',503]);

  const coldPath=join(f.dataDir,'tampered-details.jsonl');await writeFile(coldPath,await readFile(file));
  await appendFile(coldPath,`${JSON.stringify({version:1,seq:rows.length+1,changes:mutation})}\n`);
  await assert.rejects(Journal.open(coldPath,validateSessionRecordsFull),/corrupt-session/);
  const malformedPath=join(f.dataDir,'malformed-details.jsonl');await writeFile(malformedPath,await readFile(file));
  const malformed={...original,stop:{...original.stop,details:'not-an-object'},terminal:{...original.terminal,details:'not-an-object'}};
  await appendFile(malformedPath,`${JSON.stringify({version:1,seq:rows.length+1,changes:[{id:'input',value:malformed}]})}\n`);
  await assert.rejects(Journal.open(malformedPath,validateSessionRecordsFull),/corrupt-session/);

  const started=deferred();
  const cancellation=await setup(t,{channels:[channel],protocol:{async *stream(_request,signal){started.resolve();await new Promise<void>((_resolve,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}}});
  const cancelled=await cancellation.create();await cancelled.submit({requestId:'cancelled',content:'case'});await started.promise;
  assert.equal((await cancelled.cancel()).status,'cancelled');
  const cancelRecords=await cancellation.records(cancelled.sessionId),cancelInput=cancelRecords.get('input') as any;
  const supplementedCancel={...cancelInput,stop:{...cancelInput.stop,details},terminal:{...cancelInput.terminal,details}};
  assert.deepEqual(error(()=>validateSessionRecordsFull(new Map([...cancelRecords,['input',supplementedCancel]]),cancelRecords)),['corrupt-session',503]);
  assert.deepEqual(error(()=>validateSessionRecords(new Map([...cancelRecords,['input',supplementedCancel]]),cancelRecords,[{id:'input',value:supplementedCancel}])),['corrupt-session',503]);
});

test('typed content blocks are well-formed and immutable in accepted request results and history',async t=>{
  const f=await setup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:20_000}})],protocol:{async *stream(){yield {type:'result',text:'answer',blocks:[{type:'reasoning',text:'plan'},{type:'text',text:'answer'}],stop:'stop'};}}}),s=await f.create();
  await(await s.submit({branchId:'main',requestId:'typed',content:'input'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),rows=await batches(file),current=checkBatches(rows),prior=new Map(current);
  const [requestId,request]=[...current].find(([id,value])=>id.startsWith('request:')&&(value as any).result?.blocks)! as [string,any];
  const messageId=[...current.keys()].find(id=>id.startsWith('message:')&&(current.get(id) as any).role==='assistant')!,message=current.get(messageId) as any;
  for(const blocks of [null,4,[],[{type:'summary',text:'x'}],[{type:'reasoning',text:'plan'},{type:'reasoning',text:'again'},{type:'text',text:'answer'}],[{type:'text',text:'wrong'}]]) {
    const bad={...request,result:{...request.result,blocks}};assert.deepEqual(compare(current,[{id:requestId,value:bad}]).error,['corrupt-session',503]);
  }
  const removedReasoning={...request,result:{...request.result,blocks:[{type:'text',text:'answer'}]}};
  assert.deepEqual(compare(current,[{id:requestId,value:removedReasoning}]).error,['corrupt-session',503]);
  const changedMessage={...message,blocks:[{type:'reasoning',text:'changed'},{type:'text',text:'answer'}]};
  assert.deepEqual(compare(current,[{id:messageId,value:changedMessage}]).error,['corrupt-session',503]);
  const changedJournal=join(f.dataDir,'tampered-blocks.jsonl');await writeFile(changedJournal,await readFile(file));
  await appendFile(changedJournal,`${JSON.stringify({version:1,seq:rows.length+1,changes:[{id:messageId,value:changedMessage}]})}\n`);
  await assert.rejects(Journal.open(changedJournal,validateSessionRecords),/corrupt-session/);
  const malformedJournal=join(f.dataDir,'malformed-blocks.jsonl');await writeFile(malformedJournal,await readFile(file));
  const malformed={...request,result:{...request.result,blocks:[{type:'opaque',text:'no'}]}};
  await appendFile(malformedJournal,`${JSON.stringify({version:1,seq:rows.length+1,changes:[{id:requestId,value:malformed}]})}\n`);
  await assert.rejects(Journal.open(malformedJournal,validateSessionRecords),/corrupt-session/);
  assert.equal(prior.get(requestId),request);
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
