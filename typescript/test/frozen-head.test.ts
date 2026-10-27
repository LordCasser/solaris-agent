import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { syncBuiltinESMExports } from 'node:module';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import { Journal, type Change } from '../src/journal.js';
import { readPayload, historyStats, type Compaction } from '../src/history.js';
import { validateSessionRecords, validateSessionRecordsFull, type Attempt, type Request } from '../src/session-records.js';
import { compactSetup, seed } from './compaction-fixture.js';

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
    const added:Change={id:'attempt:after-frozen-head',value:{requestRef:first.requestRef,number,recordedAt:first.recordedAt+1,usage:{},usageFinal:false}};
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
