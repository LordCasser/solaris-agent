import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp,rm } from 'node:fs/promises';
import * as fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer,defineGenerationChannel,defineLoopChannel } from '../src/index.js';
import type { AgentServer,ServerOptions } from '../src/core.js';
import type { Principal,Provider,ProviderProtocol } from '../src/types.js';

const owner:Principal={namespace:'test',id:'owner',scope:'team'};
const provider:Provider={id:'test',type:'chat-completions',baseUrl:'https://model.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:8192,maxOutputTokens:256}]};
const channel=()=>defineGenerationChannel({name:'text',version:'1',generate:{model:'test/text',instructions:'Answer',sampling:{maxOutputTokens:64}},readOutput:text=>({text})});
const protocol:ProviderProtocol={async *stream(){yield {type:'result',text:'answer',stop:'stop'};}};
function options(dataDir:string,authorize:ServerOptions['authorize']=()=>true,modelProtocol=protocol):ServerOptions{return {dataDir,implementationHashes:{text:'a'.repeat(64)},channels:[channel()],providers:[provider],authorize,resolveCredential:()=> 'key',protocol:modelProtocol};}
async function waitFor(predicate:()=>boolean|Promise<boolean>){for(let i=0;i<200;i++){if(await predicate())return;await delay(5);}throw new Error('condition timed out');}
async function withRm(replacement:typeof fs.promises.rm,run:()=>Promise<void>){
  const original=fs.promises.rm;fs.promises.rm=replacement;syncBuiltinESMExports();
  try{await run();}finally{fs.promises.rm=original;syncBuiltinESMExports();}
}
async function withReaddir(replacement:typeof fs.promises.readdir,run:()=>Promise<void>){
  const original=fs.promises.readdir;fs.promises.readdir=replacement;syncBuiltinESMExports();
  try{await run();}finally{fs.promises.readdir=original;syncBuiltinESMExports();}
}

test('metadata is copied into the initial commit and survives idempotent create, list and cold open',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-metadata-')),servers:AgentServer[]=[];
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const first=await createAgentServer(options(dataDir));servers.push(first);
  const sessionId=randomUUID(),metadata:{[key:string]:any}={businessId:'same-id',details:{unicode:'雪',items:[null,1,true]}};
  const created=await first.createSession({channel:'text',sessionId,principal:owner,metadata});metadata.details.unicode='mutated';
  assert.equal(created.created,true);const view=await created.view(),expected={businessId:'same-id',details:{unicode:'雪',items:[null,1,true]}};assert.deepEqual(view.metadata,expected);
  (view.metadata!.details as any).unicode='mutated-view';assert.deepEqual((await created.view()).metadata?.details,{unicode:'雪',items:[null,1,true]});
  const retry=await first.createSession({channel:'text',sessionId,principal:owner,metadata:{businessId:'replacement'}});
  assert.equal(retry.created,false);assert.deepEqual((await retry.view()).metadata,expected);
  const duplicate=await first.createSession({channel:'text',sessionId:randomUUID(),principal:owner,metadata:{businessId:'same-id'}});
  const omitted=await first.createSession({channel:'text',sessionId:randomUUID(),principal:owner});
  const listed=await first.listSessions({channel:'text',principal:owner});assert.equal(listed.items.length,3);
  assert.equal(listed.items.filter(item=>item.metadata?.businessId==='same-id').length,2);
  assert.equal(Object.hasOwn((await omitted.view()),'metadata'),false);
  await assert.rejects(first.createSession({channel:'text',sessionId:randomUUID(),principal:owner,metadata:null as any}),error=>(error as any).code==='invalid-metadata');
  await first.close();
  const reopened=await createAgentServer(options(dataDir));servers.push(reopened);
  const cold=await reopened.openSession({channel:'text',sessionId,principal:owner});assert.deepEqual((await cold.view()).metadata,expected);
});

test('delete evicts the old object before same-ID recreation and a late delete cannot remove its replacement',async t=>{
  let deleteCalls=0,entered!:()=>void,release!:()=>void;
  const started=new Promise<void>(resolve=>entered=resolve),gate=new Promise<void>(resolve=>release=resolve);
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-delete-race-')),servers:AgentServer[]=[];
  const authorize:ServerOptions['authorize']=async access=>{if(access.action==='delete'&&++deleteCalls===1){entered();await gate;}return true;};
  const core=await createAgentServer(options(dataDir,authorize));servers.push(core);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const sessionId=randomUUID(),old=await core.createSession({channel:'text',sessionId,principal:owner,metadata:{generation:'A'}});
  const lateDelete=core.deleteSession({channel:'text',sessionId,principal:owner});await started;
  await core.deleteSession({channel:'text',sessionId,principal:owner});
  const replacement=await core.createSession({channel:'text',sessionId,principal:owner,metadata:{generation:'B'}});
  assert.equal(replacement.created,true);release();
  await assert.rejects(lateDelete,error=>(error as any).code==='session-not-found');
  await assert.rejects(old.view(),error=>(error as any).code==='session-closed');
  assert.deepEqual((await (await core.openSession({channel:'text',sessionId,principal:owner})).view()).metadata,{generation:'B'});
  assert.equal((await core.listSessions({channel:'text',principal:owner})).items.find(item=>item.sessionId===sessionId)?.metadata?.generation,'B');
});

test('delete rejects an active request without stopping it, and an old submission cannot write after delete and recreation',async t=>{
  let enterModel!:()=>void,releaseModel!:()=>void,modelCalls=0;
  const modelStarted=new Promise<void>(resolve=>enterModel=resolve),modelGate=new Promise<void>(resolve=>releaseModel=resolve);
  const activeProtocol:ProviderProtocol={async *stream(){modelCalls++;enterModel();await modelGate;yield {type:'result',text:'answer',stop:'stop'};}};
  const activeDir=await mkdtemp(join(tmpdir(),'solaris-session-busy-')),activeServers:AgentServer[]=[];
  const activeCore=await createAgentServer(options(activeDir,()=>true,activeProtocol));activeServers.push(activeCore);
  t.after(async()=>{for(const server of activeServers)await server.close();await rm(activeDir,{recursive:true,force:true});});
  const active=await activeCore.createSession({channel:'text',sessionId:randomUUID(),principal:owner});
  const submitted=await active.submit({requestId:'active',content:'hello'});await modelStarted;
  await assert.rejects(activeCore.deleteSession({channel:'text',sessionId:active.sessionId,principal:owner}),error=>(error as any).code==='session-busy');
  assert.equal(modelCalls,1);releaseModel();assert.equal((await submitted.wait()).status,'completed');
  await activeCore.deleteSession({channel:'text',sessionId:active.sessionId,principal:owner});

  let blockExecute=false,authPendingUsed=false,enterAuth!:()=>void,releaseAuth!:()=>void;
  const authStarted=new Promise<void>(resolve=>enterAuth=resolve),authGate=new Promise<void>(resolve=>releaseAuth=resolve);
  const staleDir=await mkdtemp(join(tmpdir(),'solaris-session-stale-submit-')),staleServers:AgentServer[]=[];
  const authorize:ServerOptions['authorize']=async access=>{if(access.action==='execute'&&blockExecute&&!authPendingUsed){authPendingUsed=true;enterAuth();await authGate;}return true;};
  const staleCore=await createAgentServer({...options(staleDir,authorize),authorizationTimeoutMs:30_000});staleServers.push(staleCore);
  t.after(async()=>{for(const server of staleServers)await server.close();await rm(staleDir,{recursive:true,force:true});});
  const sessionId=randomUUID(),old=await staleCore.createSession({channel:'text',sessionId,principal:owner,metadata:{generation:'old'}});
  blockExecute=true;const oldSubmit=old.submit({requestId:'late',content:'must not be accepted'}),oldSubmitRejected=assert.rejects(oldSubmit,error=>(error as any).code==='session-closed');await authStarted;
  await staleCore.deleteSession({channel:'text',sessionId,principal:owner});
  const replacement=await staleCore.createSession({channel:'text',sessionId,principal:owner,metadata:{generation:'new'}});
  releaseAuth();await oldSubmitRejected;
  assert.deepEqual((await replacement.view()).metadata,{generation:'new'});assert.equal((await replacement.findInput('late')),undefined);
});

test('an unstarted loop and a fully stopped loop can be deleted, while a scheduled loop is busy',async t=>{
  const loop=defineLoopChannel<string,string,null>({name:'tick',version:'1',intervalMs:10_000,limits:{timeoutMs:20_000},readOutput:text=>text,
    execute:{initial:()=>null,async advance(_,ctx){await ctx.finish('done');}}});
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-loop-delete-')),servers:AgentServer[]=[];
  const core=await createAgentServer({...options(dataDir),channels:[loop],implementationHashes:{tick:'a'.repeat(64)}});servers.push(core);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const unstarted=await core.createSession({channel:'tick',sessionId:randomUUID(),principal:owner});
  try{await core.deleteSession({channel:'tick',sessionId:unstarted.sessionId,principal:owner});}catch(error){throw new Error('unstarted loop delete failed',{cause:error});}
  const waiting=await core.createSession({channel:'tick',sessionId:randomUUID(),principal:owner});
  const receipt=await waiting.submit({requestId:'start',content:'start'});assert.equal((await receipt.wait()).status,'completed');
  await waitFor(async()=> (await waiting.view()).loop?.status==='waiting');
  await assert.rejects(core.deleteSession({channel:'tick',sessionId:waiting.sessionId,principal:owner}),error=>(error as any).code==='session-busy');
  await waiting.cancel();await waitFor(async()=> (await waiting.view()).loop?.status==='stopped');await delay(5);
  try{await core.deleteSession({channel:'tick',sessionId:waiting.sessionId,principal:owner});}catch(error){throw new Error('stopped loop delete failed',{cause:error});}
});

test('cleanup failure after atomic rename stays invisible to list, open and recovery',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-delete-cleanup-failure-')),servers:AgentServer[]=[];
  const core=await createAgentServer(options(dataDir));servers.push(core);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await core.createSession({channel:'text',sessionId:randomUUID(),principal:owner,metadata:{id:'gone'}});
  const original=fs.promises.rm;
  const failed=async(path:fs.PathLike,options?:fs.RmOptions)=>{
    if(String(path).includes('.deleting-'))throw new Error('controlled cleanup failure');
    return original(path,options);
  };
  await withRm(failed as typeof fs.promises.rm,async()=>{
    await assert.rejects(core.deleteSession({channel:'text',sessionId:session.sessionId,principal:owner}),error=>(error as any).code==='storage-failed');
  });
  assert.equal((await core.listSessions({channel:'text',principal:owner})).items.some(item=>item.sessionId===session.sessionId),false);
  await assert.rejects(core.openSession({channel:'text',sessionId:session.sessionId,principal:owner}),error=>(error as any).code==='session-not-found');
  await core.close();
  const reopened=await createAgentServer(options(dataDir));servers.push(reopened);await reopened.recover();
  assert.equal((await reopened.listSessions({channel:'text',principal:owner})).items.length,0);
  await assert.rejects(reopened.openSession({channel:'text',sessionId:session.sessionId,principal:owner}),error=>(error as any).code==='session-not-found');
});

test('close drains a recover directory scan before releasing volume ownership',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-recover-scan-close-')),servers:AgentServer[]=[];
  const core=await createAgentServer(options(dataDir));servers.push(core);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  let entered!:()=>void,release!:()=>void;
  const started=new Promise<void>(resolve=>entered=resolve),gate=new Promise<void>(resolve=>release=resolve);
  const original=fs.promises.readdir;
  let gated=false;
  await withReaddir((async(path:any,...args:any[])=>{
    if(!gated){gated=true;entered();await gate;}
    return (original as any)(path,...args);
  }) as typeof fs.promises.readdir,async()=>{
    const recovering=core.recover();await started;
    let closed=false;const closing=core.close().then(()=>{closed=true;});
    await new Promise(resolve=>setTimeout(resolve,20));assert.equal(closed,false);
    await assert.rejects(createAgentServer(options(dataDir)),error=>(error as any).code==='volume-already-open');
    release();await assert.rejects(recovering,error=>(error as any).code==='server-closed');await closing;
    const reopened=await createAgentServer(options(dataDir));servers.push(reopened);await reopened.close();
  });
});

test('recover keeps its loaded object snapshot across authorization while replacement waits for explicit resume',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-recover-recreate-')),
    a={namespace:'test',id:'A',scope:'team'},b={namespace:'test',id:'B',scope:'team'},servers:AgentServer[]=[];
  let armed=false,closedWindow=false,ownerBExecuteCalls=0,modelCalls=0,enterAuthorization!:()=>void,releaseAuthorization!:()=>void,enterModel!:()=>void;
  const authorizationStarted=new Promise<void>(resolve=>enterAuthorization=resolve),authorizationGate=new Promise<void>(resolve=>releaseAuthorization=resolve),modelStarted=new Promise<void>(resolve=>enterModel=resolve);
  const authorize:ServerOptions['authorize']=async access=>{if(closedWindow&&access.action==='execute'&&access.owner?.id==='B')ownerBExecuteCalls++;if(armed&&access.action==='execute'&&access.owner?.id==='A'){enterAuthorization();await authorizationGate;}return true;};
  const modelProtocol:ProviderProtocol={async *stream(_request,signal){modelCalls++;if(modelCalls===1){enterModel();await new Promise<never>((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}yield {type:'result',text:'explicitly resumed',stop:'stop'};}};
  const core=await createAgentServer({...options(dataDir,authorize,modelProtocol),authorizationTimeoutMs:30_000});servers.push(core);
  t.after(async()=>{releaseAuthorization();for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const sessionA='00000000-0000-0000-0000-000000000001',sessionB='00000000-0000-0000-0000-000000000002';
  await core.createSession({channel:'text',sessionId:sessionA,principal:a});
  await core.createSession({channel:'text',sessionId:sessionB,principal:b});
  armed=true;const recovering=core.recover();await authorizationStarted;
  await core.deleteSession({channel:'text',sessionId:sessionB,principal:b});
  const replacement=await core.createSession({channel:'text',sessionId:sessionB,principal:b});
  await replacement.submit({requestId:'replacement-input',content:'continue after explicit resume'});await modelStarted;
  await replacement.close();const journal=join(dataDir,'text/sessions',sessionB,'main.jsonl'),before=await fs.promises.readFile(journal);
  closedWindow=true;releaseAuthorization();await recovering;assert.equal(ownerBExecuteCalls,0,'recovery must not authorize replacement execution before explicit resume');const after=await fs.promises.readFile(journal);
  assert.equal(modelCalls,1);assert.deepEqual(after,before,'the old recovery snapshot must not write the replacement Journal');
  await replacement.resume();assert.deepEqual(await replacement.submission('replacement-input').wait(),{status:'completed',output:{text:'explicitly resumed'}});assert.equal(modelCalls,2);
});

test('create read and execute authorization do not hold the structural storage gate',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-create-auth-gate-')),servers:AgentServer[]=[];
  const principals=Object.fromEntries(['A','B','C','D','E'].map(id=>[id,{namespace:'test',id,scope:'team'}])) as Record<string,Principal>;
  const seed=await createAgentServer(options(dataDir));servers.push(seed);
  for(const id of ['B','C','D','E'])await seed.createSession({channel:'text',sessionId:`00000000-0000-0000-0000-00000000000${id.charCodeAt(0)-64}`,principal:principals[id]!});
  await seed.close();
  let blockedAction:'read'|'execute'|undefined='read',releaseRead!:()=>void,releaseExecute!:()=>void,enterRead!:()=>void,enterExecute!:()=>void;
  const readGate=new Promise<void>(resolve=>releaseRead=resolve),executeGate=new Promise<void>(resolve=>releaseExecute=resolve),readStarted=new Promise<void>(resolve=>enterRead=resolve),executeStarted=new Promise<void>(resolve=>enterExecute=resolve);
  const authorize:ServerOptions['authorize']=async access=>{
    if(access.owner?.id==='A'&&access.action===blockedAction){
      if(access.action==='read'){enterRead();await readGate;}
      else {enterExecute();await executeGate;}
    }
    return true;
  };
  const core=await createAgentServer({...options(dataDir,authorize),authorizationTimeoutMs:30_000});servers.push(core);
  t.after(async()=>{releaseRead();releaseExecute();for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const creating=core.createSession({channel:'text',sessionId:'00000000-0000-0000-0000-000000000001',principal:principals.A!});
  await readStarted;
  const readProgress=Promise.all([
    core.openSession({channel:'text',sessionId:'00000000-0000-0000-0000-000000000002',principal:principals.B!}),
    core.deleteSession({channel:'text',sessionId:'00000000-0000-0000-0000-000000000003',principal:principals.C!}),
  ]);
  const readAdvanced=await Promise.race([readProgress.then(()=>true),delay(100).then(()=>false)]);
  releaseRead();await readProgress;assert.equal(readAdvanced,true,'cold load and delete should progress while create waits for read authorization');
  blockedAction='execute';await executeStarted;
  const executeProgress=Promise.all([
    core.openSession({channel:'text',sessionId:'00000000-0000-0000-0000-000000000004',principal:principals.D!}),
    core.deleteSession({channel:'text',sessionId:'00000000-0000-0000-0000-000000000005',principal:principals.E!}),
  ]);
  const executeAdvanced=await Promise.race([executeProgress.then(()=>true),delay(100).then(()=>false)]);
  releaseExecute();await executeProgress;assert.equal(executeAdvanced,true,'cold load and delete should progress while create waits for execute authorization');
  await creating;
});

test('delete checks current delete access and does not require historical read permission',async t=>{
  let canRead=true,deleteChecks=0;
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-delete-auth-')),core=await createAgentServer(options(dataDir,access=>{
    if(access.action==='delete'){deleteChecks++;return true;}
    return access.action!=='read'||canRead;
  }));
  t.after(async()=>{await core.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await core.createSession({channel:'text',sessionId:randomUUID(),principal:owner});canRead=false;
  await core.deleteSession({channel:'text',sessionId:session.sessionId,principal:owner});assert.equal(deleteChecks,1);
  await assert.rejects(core.openSession({channel:'text',sessionId:session.sessionId,principal:owner}),error=>(error as any).code==='session-not-found');
});

test('server close waits for deletion cleanup before releasing the volume owner',async t=>{
  let entered!:()=>void,release!:()=>void;
  const started=new Promise<void>(resolve=>entered=resolve),gate=new Promise<void>(resolve=>release=resolve);
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-session-delete-close-'));
  const optionsForVolume=options(dataDir),core=await createAgentServer(optionsForVolume);
  t.after(async()=>{await core.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await core.createSession({channel:'text',sessionId:randomUUID(),principal:owner});
  const original=fs.promises.rm;
  const gated=async(path:fs.PathLike,settings?:fs.RmOptions)=>{
    if(String(path).includes('.deleting-')){entered();await gate;}
    return original(path,settings);
  };
  let closing!:Promise<void>,deleting!:Promise<void>;
  await withRm(gated as typeof fs.promises.rm,async()=>{
    deleting=core.deleteSession({channel:'text',sessionId:session.sessionId,principal:owner});await started;
    let settled=false;closing=core.close().then(()=>{settled=true;});await delay(10);assert.equal(settled,false);
    await assert.rejects(createAgentServer(optionsForVolume),error=>(error as any).code==='volume-already-open');
    release();await deleting;await closing;assert.equal(settled,true);
  });
  const reopened=await createAgentServer(optionsForVolume);await reopened.close();
});
