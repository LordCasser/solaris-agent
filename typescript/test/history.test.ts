import test from 'node:test';
import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { defineInteractiveChannel } from '../src/index.js';
import { setup, owner, role, deferred, until } from './workflow-fixture.js';

const chat=()=>defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:20_000}});
const path=(dir:string,id:string)=>join(dir,'investigation','sessions',id,'main.jsonl');

test('a partial history append publishes neither message nor terminal state and recovers the saved answer once',async t=>{
  const started=deferred(),release=deferred();let calls=0;
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){calls++;started.resolve();await release.promise;yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'question'});await started.promise;
  const journal=(s as any).stored.journal,commit=journal.commit.bind(journal),handle=journal.handle,write=handle.write.bind(handle);
  const before=journal.records.get('conversation:main');let injected=false,writes=0;
  journal.commit=(make:any)=>commit((records:any)=>{
    const changes=make(records);
    if(!injected&&changes.some((change:any)=>change.id.startsWith('message:')&&change.value.role==='assistant')) {
      injected=true;
      Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{
        if(writes++)throw new Error('simulated interrupted append');
        return write(buffer,offset,Math.min(64,length),position);
      }});
    }
    return changes;
  });
  release.resolve();await until(()=>journal.faulted);
  const main=journal.records.get('conversation:main');
  assert.equal(main.messageCount,before.messageCount);
  assert.equal(main.turn.terminal,undefined);assert.equal(journal.records.get('input:q').terminal,undefined);
  assert.equal(journal.records.has(`message:${main.id}:${main.messageCount}`),false);
  await f.core.close();
  const bytes=await readFile(path(f.dataDir,s.sessionId));assert.notEqual(bytes.at(-1),0x0a);
  const core=await f.open();await core.recover();
  const h=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual(await h.submission('q').wait(),{status:'completed',output:'answer'});
  assert.equal(calls,1);assert.deepEqual((await h.messages()).items.map(message=>message.content),['question','answer']);
});

test('recovery rejects rewrites of a saved message or a frozen request history prefix',async t=>{
  for(const target of ['message','request']) {
    const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
    const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'question'})).wait();await f.core.close();
    const file=path(f.dataDir,s.sessionId),rows=(await readFile(file,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
    const original=rows.flatMap(row=>row.changes).find(change=>change.id.startsWith(`${target}:`));
    const value=target==='message'?{...original.value,content:'rewritten'}:{...original.value,payload:{...original.value.payload,history:{...original.value.payload.history,count:1}}};
    rows.push({version:1,seq:rows.at(-1).seq+1,head:randomUUID(),branchId:rows.at(-1).branchId,parent:rows.at(-1).head,changes:[{id:original.id,value}]});
    await writeFile(file,rows.map(row=>JSON.stringify(row)).join('\n')+'\n');
    const core=await f.open();await assert.rejects(core.recover(),/corrupt-session/);
  }
});
