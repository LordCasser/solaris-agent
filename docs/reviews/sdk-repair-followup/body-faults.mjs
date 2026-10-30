// Faults affect a temporary SDK copy only. No production source is patched.
import assert from 'node:assert/strict';
import {cp, mkdtemp, readFile, readdir, rm, symlink, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath, pathToFileURL} from 'node:url';
import {randomUUID} from 'node:crypto';

const base=await mkdtemp(join(tmpdir(),'solaris-body-fault-review-'));
const typescript=fileURLToPath(new URL('../../../typescript/',import.meta.url));
const deferred=()=>{let resolve;const promise=new Promise(r=>resolve=r);return {promise,resolve};};
const owner={namespace:'audit',id:'body',scope:'fixture'};
async function until(check){const end=Date.now()+5000;while(!await check()){if(Date.now()>end)throw Error('probe timeout');await new Promise(r=>setTimeout(r,5));}}
async function rows(file){const bytes=await readFile(file),end=bytes.lastIndexOf(10)+1;return bytes.subarray(0,end).toString().trim().split('\n').filter(Boolean).map(JSON.parse);}

try {
  const sdk=join(base,'sdk');
  await cp(join(typescript,'dist/src'),sdk,{recursive:true});
  await writeFile(join(base,'package.json'),'{"type":"module"}');
  await symlink(join(typescript,'node_modules'),join(base,'node_modules'),'dir');
  const artifacts=join(sdk,'artifacts.js'),journal=join(sdk,'journal.js');
  const artifactSource=await readFile(artifacts,'utf8'),journalSource=await readFile(journal,'utf8');
  const artifactAnchor='export async function saveArtifact(directory, bytes) {';
  const journalAnchor='let offset = 0;';
  assert.equal(artifactSource.split(artifactAnchor).length,2);
  assert.equal(journalSource.split(journalAnchor).length,2);
  await writeFile(artifacts,artifactSource.replace(artifactAnchor,artifactAnchor+'\n    await globalThis.__reviewBodyGate?.();'));
  await writeFile(journal,journalSource.replace(journalAnchor,'await globalThis.__reviewJournalGate?.(this.handle, persisted, bytes);\n                '+journalAnchor));
  const {createAgentServer,defineInteractiveChannel,defineGenerationChannel}=await import(pathToFileURL(join(sdk,'index.js')));

  async function fixture(label,interactive=true){
    let calls=0;
    const channel=interactive?defineInteractiveChannel({name:'chat',version:'1',conversation:{model:'model/test',instructions:'answer',sampling:{maxOutputTokens:200000}}}):defineGenerationChannel({name:'chat',version:'1',generate:{model:'model/test',instructions:'answer',sampling:{maxOutputTokens:200000}},readOutput:text=>text});
    const dataDir=join(base,label),id=randomUUID();
    const options={dataDir,implementationHashes:{chat:'a'.repeat(64)},channels:[channel],providers:[{id:'model',type:'chat-completions',baseUrl:'https://invalid.test/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'test',contextTokens:1000000,maxOutputTokens:200000}]}],authorize:()=>true,resolveCredential:()=> 'fixture',protocol:{async *stream(){calls++;yield {type:'result',text:`answer${calls}:`+'x'.repeat(300000),stop:'stop'};}}};
    const core=await createAgentServer(options),session=await core.createSession({channel:'chat',sessionId:id,principal:owner});
    return {core,session,options,id,calls:()=>calls,folder:join(dataDir,'chat/sessions',id),submit:()=>session.submit({requestId:'r',content:'question',...(interactive?{branchId:'main'}:{})})};
  }
  async function cold(f){const core=await createAgentServer(f.options);await core.recover();const s=await core.openSession({channel:'chat',sessionId:f.id,principal:owner});return {core,session:s};}

  for(const stage of ['result','final']){
    const f=await fixture(stage);let injected=false;
    globalThis.__reviewJournalGate=async(handle,row,bytes)=>{
      const target=row.changes.some(({value})=>stage==='result'?value?.resultBody:value?.responseRef||value?.turn?.terminal?.responseRef||value?.terminal?.responseRef);
      if(injected||!target)return;
      injected=true;await handle.write(bytes.subarray(0,19),0,19,null);throw Error('injected partial append');
    };
    await f.submit();await until(()=>injected);await f.core.close();
    globalThis.__reviewJournalGate=undefined;
    const saved=await rows(join(f.folder,'main.jsonl'));
    const hasResult=saved.some(row=>row.changes.some(({value})=>value?.resultBody));
    const blobs=(await readdir(join(f.folder,'artifacts'))).length;
    assert.equal(hasResult,stage==='final');assert.equal(blobs,1);
    const restored=await cold(f);
    try {
      const result=await restored.session.submission('r').wait();
      assert.equal(result.status,'completed');assert.equal(f.calls(),stage==='result'?2:1);
      assert.ok(result.output.startsWith(stage==='result'?'answer2:':'answer1:'));
      console.log(JSON.stringify({case:`partial-${stage}`,committedResult:hasResult,blobsBeforeRecovery:blobs,modelCalls:f.calls(),status:result.status,outputBytes:result.output.length}));
    } finally {await restored.core.close();}
  }

  for(const action of ['cancel','close']){
    const f=await fixture(action,false),entered=deferred(),release=deferred();
    globalThis.__reviewBodyGate=async()=>{entered.resolve();await release.promise;};
    await f.submit();await entered.promise;
    let closed=false;
    const operation=action==='cancel'?f.session.abort():f.session.close().then(()=>{closed=true;});
    if(action==='cancel')await until(async()=> (await rows(join(f.folder,'main.jsonl'))).some(row=>row.changes.some(({value})=>value?.stop?.status==='cancelled')));
    else {await new Promise(r=>setTimeout(r,20));assert.equal(closed,false);}
    release.resolve();await operation;await f.core.close();globalThis.__reviewBodyGate=undefined;
    const saved=await rows(join(f.folder,'main.jsonl'));
    assert.equal(saved.some(row=>row.changes.some(({value})=>value?.resultBody)),false);
    const restored=await cold(f);
    try {
      const result=await restored.session.submission('r').wait();
      assert.equal(result.status,action==='cancel'?'cancelled':'completed');
      assert.equal(f.calls(),action==='cancel'?1:2);
      console.log(JSON.stringify({case:`${action}-during-body-io`,modelCalls:f.calls(),status:result.status,uncommittedBodyIgnored:true}));
    } finally {await restored.core.close();}
  }
} finally {
  globalThis.__reviewBodyGate=undefined;globalThis.__reviewJournalGate=undefined;
  await rm(base,{recursive:true,force:true});
}
