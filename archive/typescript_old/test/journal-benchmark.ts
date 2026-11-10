// Controlled fixture benchmark. Counts and file timings are deliberately separate.
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { setup, role } from './workflow-fixture.js';
import { defineInteractiveChannel } from '../src/index.js';
import { Journal, type Change } from '../src/core/storage/journal.js';
import { validateSessionRecords, validateSessionRecordsFull } from '../src/core/records/validation.js';
import { RecordTree, recordTreeStats } from '../src/core/records/tree.js';
import { historyStats, indexHistory } from '../src/core/context/history.js';
import { validationStats, validationPlanStats } from '../src/core/records/validation.js';
import { freeze } from '../src/util.js';

const rounds=Number(process.argv[2]??64);
const cleanup:(()=>Promise<void>)[]=[];
const f=await setup({after:(fn:()=>Promise<void>)=>cleanup.push(fn)} as unknown as Parameters<typeof setup>[0],{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:60_000}})],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
try{
  const s=await f.create();for(let n=0;n<rounds;n++)await(await s.submit({branchId:'main',requestId:`r${n}`,content:`input${n}`})).wait();await f.core.close();
  const bytes=await readFile(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'));
  const rows=bytes.toString().trim().split('\n').map(line=>JSON.parse(line) as {head?:string;changes:Change[]});
  let current=new RecordTree<unknown>();indexHistory(new Map(),current,[]);
  for(const row of rows){const changes=row.changes.map(({id,value})=>({id,value:freeze(value)}));let next=current;for(const change of changes)next=next.set(change.id,change.value);indexHistory(current,next,changes);validateSessionRecords(next,current,changes);current=next;}
  const [attemptId,attempt]=[...current].find(([id])=>id.startsWith('attempt:'))! as [string,Record<string,unknown>];
  const [requestId,request]=[...current].filter(([id])=>id.startsWith('request:')).at(-1)! as [string,Record<string,unknown>];
  const inputId=`input:r${rounds-1}`,input=current.get(inputId) as Record<string,unknown>;
  const plain=new Map(current),report:Record<string,unknown>={fixture:{rounds,batches:rows.length,records:current.size,bytes:bytes.length},counts:{},walltimeMs:{}};
  const mean=(fn:()=>void)=>{const at=performance.now();for(let n=0;n<100;n++)fn();return (performance.now()-at)/100;};
  const counts=report.counts as Record<string,unknown>,wall=report.walltimeMs as Record<string,unknown>;
  for(const [name,change] of Object.entries({attempt:{id:attemptId,value:{...attempt,usage:{input:1}}},result:{id:requestId,value:structuredClone(request)},terminal:{id:inputId,value:{...input,terminalAt:Number(input.terminalAt)+1}}})){
    recordTreeStats.reset();historyStats.reset();validationStats.reset();const next=current.set(change.id,change.value);indexHistory(current,next,[change]);validateSessionRecords(next,current,[change]);
    counts[name]={units:validationStats.units,reads:validationStats.reads,categoryEntries:validationStats.entries,messageBodies:historyStats.bodies,treeNodes:recordTreeStats.nodes,treeAllocated:recordTreeStats.allocated,historyAllocated:historyStats.allocated};
    wall[`${name}IncrementalValidation`]=mean(()=>validateSessionRecords(next,current,[change]));
  }
  let visits=0,reads=0;const view={get size(){return plain.size;},get:(id:string)=>(reads++,plain.get(id)),has:(id:string)=>(reads++,plain.has(id)),*entries(){for(const pair of plain){visits++;yield pair;}},[Symbol.iterator](){return this.entries();}} as ReadonlyMap<string,unknown>;
  validateSessionRecordsFull(view);counts.full={reads,entries:visits,messageBodies:'all frozen prefixes and current history'};
  counts.plan=validationPlanStats(current);
  counts.baselineCopies={recordEntries:2*current.size,timelineEntries:rows.length+1+rounds,valuesCloned:0};
  recordTreeStats.reset();current.set(attemptId,{...attempt,usage:{input:1}});counts.recordVersionUpdate={treeAllocated:recordTreeStats.allocated,treeNodes:recordTreeStats.nodes};
  wall.oneMapCopy=mean(()=>{new Map(plain);});wall.recordVersionUpdate=mean(()=>{current.set(attemptId,{...attempt,usage:{input:1}});});wall.fullValidation=mean(()=>validateSessionRecordsFull(plain));
  const root=await mkdtemp(join(tmpdir(),'solaris-dj01-wall-'));cleanup.push(()=>rm(root,{recursive:true,force:true}));
  for(const [name,validator] of [['incremental',validateSessionRecords],['full',validateSessionRecordsFull]] as const){
    const file=join(root,`${name}.jsonl`);await writeFile(file,bytes);const at=performance.now(),journal=await Journal.open(file,validator);wall[`${name}ColdOpen`]=performance.now()-at;await journal.repairTail();
    await journal.commit(records=>[{id:attemptId,value:{...(records.get(attemptId) as object),usage:{input:0}}}]);
    const start=performance.now();for(let n=0;n<40;n++)await journal.commit(records=>[{id:attemptId,value:{...(records.get(attemptId) as object),usage:{input:n}}}]);wall[`${name}FileCommitMean`]=(performance.now()-start)/40;await journal.close();
  }
  console.log(JSON.stringify(report,null,2));
}finally{for(const clean of cleanup.reverse())await clean();}
