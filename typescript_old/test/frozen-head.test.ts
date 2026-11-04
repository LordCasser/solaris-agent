import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { syncBuiltinESMExports } from 'node:module';
import { readFile, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { Journal, type Change } from '../src/core/storage/journal.js';
import { hydrateResponseChange } from '../src/core/storage/response-codec.js';
import { readArtifact, saveArtifact } from '../src/core/storage/artifacts.js';
import { readPayload, readHistory, storePayload, historyStats, type Compaction } from '../src/core/context/history.js';
import { validateSessionRecords, validateSessionRecordsFull } from '../src/core/records/validation.js';
import type { Attempt, Request, Input, Conversation } from '../src/core/records/records.js';
import { compactSetup, seed, isSummary, summaryText, longAnswer } from './compaction-fixture.js';
import { ModelError } from '../src/index.js';

for(const [mode,validate] of [['hot',validateSessionRecords],['full',validateSessionRecordsFull]] as const){
  test(`${mode}: a repeated persisted head cannot rebind snapshots or frozen payloads before or after compaction`,async t=>{
    const f=await compactSetup(t),session=await f.create();await seed(session,5);await f.core.close();
    const file=join(f.dataDir,'investigation','sessions',session.sessionId,'main.jsonl');
    const rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
    const origin=rows.find(row=>row.changes.some((change:Change)=>change.id.startsWith('request:')&&(change.value as Request).purpose==='answer'));
    assert.ok(origin?.head);
    let validations=0;
    const journal=await Journal.open(file,(records,previous,changes)=>{validations++;validate(records,previous,changes);});
    await journal.repairTail();t.after(()=>journal.close());
    const before=journal.records,branch=journal.branch!,seq=journal.seq,bytes=await readFile(file);
    const old=journal.at(origin.head),oldEntries=[...old];
    const oldRequest=[...old].find(([id])=>id.startsWith('request:'))![1] as Request;
    const frozenOld=readPayload(old,oldRequest.payload);
    const requests=[...before].filter(([id])=>id.startsWith('request:')).map(([,request])=>request as Request);
    const frozen=requests.map(request=>readPayload(before,request.payload));
    const [rangeId,range]=[...before].find(([id])=>id.startsWith('compaction:'))! as [string,Compaction];
    assert.ok(range.replacement);
    const original=before.get(`request:${range.source}`) as Request,replacement=before.get(`request:${range.replacement}`) as Request;
    assert.equal(original.payload.history.ref,replacement.payload.history.ref);
    assert.notDeepEqual(readPayload(before,original.payload),readPayload(before,replacement.payload));
    const attempts=[...before].filter(([id])=>id.startsWith('attempt:')).map(([,attempt])=>attempt as Attempt);
    const first=attempts[0],number=1+attempts.filter(attempt=>attempt.requestRef===first.requestRef).length;
    const added:Change={id:'attempt:after-frozen-head',value:{requestRef:first.requestRef,number,recordedAt:first.recordedAt+1,usage:{},finalFields:[]}};
    const variants:Change[][]=[
      structuredClone(origin.changes),
      [added],
      [{id:rangeId,value:structuredClone(range)},added],
      [{id:rangeId,value:{...range,to:10000}},added],
    ];
    // Only the UUID source is injected. Candidate preparation, validation and file writes use production Journal.
    const collision=t.mock.method(crypto,'randomUUID',()=>origin.head as ReturnType<typeof crypto.randomUUID>);
    try{
      syncBuiltinESMExports();
      for(const changes of variants){
        const count=validations;historyStats.reset();
        await assert.rejects(journal.commit(()=>changes),error=>{
          assert.equal((error as {code:string}).code,'corrupt-session');assert.equal((error as {status:number}).status,503);return true;
        });
        assert.equal(validations,count);assert.equal(historyStats.allocated,0);
        assert.equal(journal.seq,seq);assert.equal(journal.records,before);assert.equal(journal.branch,branch);assert.equal(journal.faulted,false);
        assert.equal(journal.at(origin.head),old);assert.deepEqual([...old],oldEntries);
        assert.deepEqual(readPayload(old,oldRequest.payload),frozenOld);
        assert.deepEqual(requests.map(request=>readPayload(before,request.payload)),frozen);
        assert.deepEqual(await readFile(file),bytes);
      }
    }finally{collision.mock.restore();syncBuiltinESMExports();}
    // The same added record succeeds under a fresh head after all rejected candidates.
    await journal.commit(()=>[added]);assert.notEqual(journal.branch!.head,origin.head);assert.equal(journal.at(origin.head),old);
    const advancing=journal.branch!,advanced=journal.records;
    const point=journal.points('main').find(point=>point.kind==='interactive-turn')!;
    const target=journal.at(point.pointId),targetEntries=[...target];
    await journal.commit(()=>[],{rewind:{operationId:'frozen-head-rewind',pointId:point.pointId,expectedHead:advancing,branchId:crypto.randomUUID()}});
    assert.equal(journal.records,target);assert.equal(journal.at(point.pointId),target);assert.deepEqual([...target],targetEntries);
    assert.deepEqual(requests.map(request=>readPayload(advanced,request.payload)),frozen);
    const current=journal.branch!;await journal.close();
    const cold=await Journal.open(file,validateSessionRecords);t.after(()=>cold.close());
    assert.deepEqual(cold.branch,current);assert.deepEqual([...cold.at(origin.head)],oldEntries);assert.deepEqual([...cold.at(point.pointId)],targetEntries);
    assert.deepEqual(readPayload(cold.at(origin.head),oldRequest.payload),frozenOld);
    assert.deepEqual(requests.map(request=>readPayload(cold.at(advancing.head),request.payload)),frozen);
    // Complete malformed rows use a valid next seq/current parent, isolating reused head identity.
    const complete=await readFile(file);
    for(const [at,changes] of variants.entries()){
      const duplicate={version:1,seq:cold.seq+1,head:origin.head,branchId:current.branchId,parent:current.head,changes};
      const damaged=join(f.dataDir,`repeated-head-${mode}-${at}.jsonl`);
      await writeFile(damaged,Buffer.concat([complete,Buffer.from(JSON.stringify(duplicate)+'\n')]));
      await assert.rejects(Journal.open(damaged,validateSessionRecords),/corrupt-session/);
      // A later complete row cannot hide an illegal intermediate rebinding attempt.
      await writeFile(damaged,Buffer.concat([await readFile(damaged),Buffer.from(JSON.stringify({...duplicate,seq:duplicate.seq+1,head:crypto.randomUUID(),parent:origin.head,changes:[]})+'\n')]));
      await assert.rejects(Journal.open(damaged,validateSessionRecordsFull),/corrupt-session/);
    }
  });
}

for(const [mode,validate] of [['hot',validateSessionRecords],['full',validateSessionRecordsFull]] as const){
  test(`${mode}: adopted summaries and accepted input sources stay frozen across candidates, forks and cold replay`,async t=>{
    let overflowed=false;
    const f=await compactSetup(t,{protocol:{async *stream(request){
      if(!isSummary(request.payload)&&request.payload.messages.at(-1)?.content==='question 6; keep this exact constraint'&&!overflowed){overflowed=true;throw new ModelError('context-overflow');}
      yield {type:'result',text:isSummary(request.payload)?summaryText:longAnswer,stop:'stop'};
    }}}),session=await f.create();await seed(session,8);await f.core.close();
    const original=join(f.dataDir,'investigation','sessions',session.sessionId,'main.jsonl');
    const rows=(await readFile(original,'utf8')).trim().split('\n').map(line=>JSON.parse(line) as {changes:Change[]});
    const adoption=rows.findIndex(row=>row.changes.some(({id,value})=>id.startsWith('compaction:')&&(value as Compaction).replacement));
    assert.ok(adoption>0);
    const file=join(dirname(original),`frozen-sources-${mode}.jsonl`);
    await writeFile(file,rows.slice(0,adoption).map(row=>JSON.stringify(row)+'\n').join(''));
    const journal=await Journal.open(file,validate);await journal.repairTail();t.after(()=>journal.close());
    const [firstId,first]=[...journal.records].find(([id])=>id.startsWith('compaction:'))! as [string,Compaction];
    assert.equal(first.replacement,undefined);
    const source=journal.records.get(`request:${first.source}`) as Request;
    const beforeAdoption=journal.records,beforeAdoptionHead=journal.branch!.head,unadopted=readPayload(beforeAdoption,source.payload);
    // Replay the real atomic adoption and rolling summaries through the selected production validator.
    for(const row of rows.slice(adoption)){const changes:Change[]=[];for(const change of row.changes)changes.push({...change,value:await hydrateResponseChange(dirname(original),change.id,change.value,journal.records,readArtifact)});await journal.commit(()=>changes);}
    assert.ok((journal.records.get(firstId) as Compaction).replacement);
    assert.equal((beforeAdoption.get(firstId) as Compaction).replacement,undefined);
    assert.deepEqual(readPayload(beforeAdoption,source.payload),unadopted);
    const ranges=[...journal.records].filter(([id])=>id.startsWith('compaction:')) as [string,Compaction][];
    const [id,range]=ranges.at(-1)!;assert.ok(range.replacement);assert.ok(range.previous);
    const requests=[...journal.records].filter(([id])=>id.startsWith('request:')).map(([,value])=>value as Request);
    const snapshot=journal.records,head=journal.branch!.head,frozen=requests.map(request=>readPayload(snapshot,request.payload));
    const summary=journal.records.get(`request:${range.summary}`) as Request;
    // A legal second saved summary for this source isolates frozen identity from missing-target checks.
    const alternateRef=crypto.randomUUID(),stored=storePayload(readPayload(snapshot,summary.payload),alternateRef);
    const alternateText=summary.result!.text+'\nAlternate valid summary.';
    const alternateBody=await saveArtifact(dirname(original),Buffer.from(JSON.stringify({blocks:[{type:'text',text:alternateText}]}),'utf8'));
    const {resultBody:_resultBody,...summaryValue}=summary;const alternate={...summaryValue,requestRef:alternateRef,payload:stored.payload,resultBody:alternateBody,result:{...summary.result!,text:alternateText,blocks:[{type:'text' as const,text:alternateText}]}};
    const attempt=[...snapshot].filter(([key])=>key.startsWith('attempt:')).map(([,value])=>value as Attempt).find(value=>value.requestRef===summary.requestRef)!;
    await journal.commit(()=>[{id:`request:${alternateRef}`,value:alternate},...stored.changes,{id:`attempt:${alternateRef}:1`,value:{...attempt,requestRef:alternateRef,number:1}}]);
    assert.deepEqual(readPayload(journal.records,alternate.payload).messages,readPayload(snapshot,summary.payload).messages);
    assert.notEqual(alternate.result.text,summary.result!.text);
    await journal.commit(()=>[{id,value:structuredClone(range)}]);
    const input=journal.records.get('input:q0') as Input;
    await journal.commit(()=>[{id:'input:q0',value:structuredClone(input)}]);
    const {previous:_previous,...withoutPrevious}=range,{replacement:_replacement,...withoutReplacement}=range;
    const variants:Change[][]=[
      ...Object.entries({source:alternateRef,summary:alternateRef,historyId:alternateRef,historyRef:alternateRef,fromMessage:alternateRef,toMessage:alternateRef,from:range.from+1,to:range.to-1,previous:alternateRef,replacement:alternateRef}).map(([field,value])=>[{id,value:{...range,[field]:value}}]),
      [{id,value:withoutPrevious}],[{id,value:withoutReplacement}],
      [{id,value:{...range,replacement:first.source}}],
      [{id:'input:alias',value:{...input,requestId:'alias',submissionId:crypto.randomUUID()}}],
      [{id:'input:missing-source',value:{...input,requestId:'missing-source',turnId:crypto.randomUUID()}}],
      [{id:'input:q0',value:{...input,submissionId:crypto.randomUUID()}}],
      [{id:'input:q0',value:{...input,content:'rewritten original input'}}],
      [{id:`request:${range.summary}`,value:{...summary,result:alternate.result}}],
    ];
    const stable=journal.records,branch=journal.branch!,seq=journal.seq,bytes=await readFile(file);
    const check=()=>{
      assert.equal(journal.records,stable);assert.equal(journal.seq,seq);assert.deepEqual(journal.branch,branch);assert.equal(journal.faulted,false);
      assert.equal(journal.at(head),snapshot);
      assert.deepEqual(requests.map(request=>readPayload(snapshot,request.payload)),frozen);
      assert.deepEqual(requests.map(request=>readPayload(journal.records,request.payload)),frozen);
      assert.deepEqual(readPayload(beforeAdoption,source.payload),unadopted);
    };
    for(const [number,changes] of variants.entries()){
      await assert.rejects(journal.commit(()=>changes),error=>(error as {code:string}).code==='corrupt-session');
      check();assert.deepEqual(await readFile(file),bytes);
      const damaged=join(dirname(file),`frozen-sources-${mode}-${number}.jsonl`);
      const row={version:1,seq:seq+1,head:crypto.randomUUID(),branchId:branch.branchId,parent:branch.head,changes};
      await writeFile(damaged,Buffer.concat([bytes,Buffer.from(JSON.stringify(row)+'\n')]));
      for(const coldValidate of [validateSessionRecordsFull,validateSessionRecords])await assert.rejects(Journal.open(damaged,coldValidate),/corrupt-session/);
    }
    // A failed alias candidate cannot poison the old index or the next successful publication.
    await journal.commit(()=>[{id:'input:q0',value:structuredClone(input)}]);
    assert.deepEqual(requests.map(request=>readPayload(journal.records,request.payload)),frozen);
    const leaving=journal.branch!,point=journal.points('main').find(point=>point.kind==='interactive-turn')!;
    const prefix=journal.at(point.pointId),conversation=prefix.get('conversation:main') as Conversation;
    const prefixMessages=readHistory(prefix,{id:conversation.id,count:conversation.messageCount});
    await journal.commit(()=>[],{rewind:{operationId:'frozen-sources',pointId:point.pointId,expectedHead:leaving,branchId:crypto.randomUUID()}});
    assert.equal(journal.records,prefix);assert.equal(prefix.has(id),false);
    assert.deepEqual(requests.map(request=>readPayload(journal.at(leaving.head),request.payload)),frozen);
    await journal.close();
    for(const coldValidate of [validateSessionRecordsFull,validateSessionRecords]){
      const cold=await Journal.open(file,coldValidate);t.after(()=>cold.close());
      assert.deepEqual(requests.map(request=>readPayload(cold.at(head),request.payload)),frozen);
      assert.deepEqual(requests.map(request=>readPayload(cold.at(leaving.head),request.payload)),frozen);
      assert.deepEqual(readHistory(cold.records,{id:conversation.id,count:conversation.messageCount}),prefixMessages);
      assert.deepEqual(readPayload(cold.at(beforeAdoptionHead),source.payload),unadopted);
      assert.equal((cold.at(beforeAdoptionHead).get(firstId) as Compaction).replacement,undefined);
    }
  });
}
