import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp,rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel } from '../src/index.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { AgentServer } from '../src/core.js';
import type { ModelPayload, Principal, Provider, ProviderProtocol } from '../src/types.js';

const owner:Principal={namespace:'test',id:'owner',scope:'team'};
const provider:Provider={id:'test',type:'chat-completions',baseUrl:'https://model.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'small',contextTokens:4096,maxOutputTokens:512},{id:'large',contextTokens:16_384,maxOutputTokens:2048}]};
const channel=(model='test/small')=>defineGenerationChannel({name:'context',version:'1',knowledge:[{source:'fixture',text:'fixed material'}],generate:{model,instructions:'Answer the prompt.',sampling:{maxOutputTokens:128},context:{headroomTokens:320}},readOutput:(text:string)=>({text})});
const interactive=(version:string,model:string,headroom:number,source:string)=>defineInteractiveChannel({name:'context',version,knowledge:[{source,text:`${version} material`}],tools:[],conversation:{model,instructions:`${version} instructions`,sampling:{maxOutputTokens:version==='1'?128:512},context:{headroomTokens:headroom},tools:[]},limits:{maxQueuedInputs:4}});
async function waitFor(predicate:()=>boolean|Promise<boolean>) {for(let i=0;i<200;i++){if(await predicate())return;await delay(5);}throw new Error('condition timed out');}

test('context projects a frozen request before completion and ignores provider usage',async t=>{
  let enter!:()=>void,finish!:()=>void,calls=0;
  const started=new Promise<void>(resolve=>enter=resolve),gate=new Promise<void>(resolve=>finish=resolve),payloads:ModelPayload[]=[];
  const protocol:ProviderProtocol={async *stream(request){calls++;payloads.push(request.payload);enter();await gate;yield {type:'usage',usage:{input:900,output:27},finalFields:['input','output']};yield {type:'result',text:'answer',stop:'stop',usage:{input:900,output:27},finalFields:['input','output']};}};
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-context-')),servers:AgentServer[]=[];
  const core=await createAgentServer({dataDir,channels:[channel()],providers:[provider],implementationHashes:{context:'a'.repeat(64)},authorize:()=>true,resolveCredential:()=> 'secret',protocol});servers.push(core);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await core.createSession({channel:'context',sessionId:randomUUID(),principal:owner});
  const submission=await session.submit({requestId:'budget',content:'A fixed question.'});await started;
  const activity=await session.activity(),requestRef=activity.requests[0].requestRef,seq=activity.commitSeq;
  const budget=await session.context(requestRef);
  assert.deepEqual(budget,{sessionId:session.sessionId,requestRef,commitSeq:seq,model:'test/small',contextTokens:4096,estimatedInputTokens:estimateInputTokens(payloads[0]),reservedOutputTokens:128,headroomTokens:320,remainingInputTokens:Math.max(0,4096-estimateInputTokens(payloads[0])-128-320)});
  assert.equal(calls,1);assert.equal((await session.activity()).commitSeq,seq,'context read does not append a commit');
  finish();assert.deepEqual(await submission.wait(),{status:'completed',output:{text:'answer'}});
  const after=await session.context(requestRef);
  assert.equal(after.estimatedInputTokens,budget.estimatedInputTokens);assert.notEqual(after.estimatedInputTokens,900);
});

test('context uses the original frozen binding and current read authorization',async t=>{
  let allow=true;
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-context-rebind-')),servers:AgentServer[]=[];
  const channelA=interactive('1','test/small',320,'fixture'),channelB=interactive('2','test/large',700,'new-fixture');
  const protocol:ProviderProtocol={async *stream(request){yield {type:'result',text:request.payload.model==='large'?'new answer':'old answer',stop:'stop'};}};
  const first=await createAgentServer({dataDir,channels:[channelA],providers:[provider],implementationHashes:{context:'a'.repeat(64)},authorize:()=>allow,resolveCredential:()=> 'secret',protocol});servers.push(first);
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await first.createSession({channel:'context',sessionId:randomUUID(),principal:owner});
  await(await session.submit({branchId:'main',requestId:'old',content:'old prompt'})).wait();
  const oldRef=(await session.activity()).requests[0].requestRef,old=await session.context(oldRef);
  await first.close();
  const second=await createAgentServer({dataDir,channels:[channelB],providers:[provider],implementationHashes:{context:'b'.repeat(64)},authorize:()=>allow,resolveCredential:()=> 'secret',protocol});servers.push(second);
  const reopened=await second.openSession({channel:'context',sessionId:session.sessionId,principal:owner});
  const view=await reopened.view();await reopened.rebind({expectedHead:view.branch!,implementationHash:'b'.repeat(64)});
  await(await reopened.submit({branchId:'main',requestId:'new',content:'new prompt'})).wait();
  const refs=(await reopened.activity()).requests.map(request=>request.requestRef),newRef=refs.find(ref=>ref!==oldRef)!;
  const newBudget=await reopened.context(newRef),oldAgain=await reopened.context(oldRef);
  assert.equal(old.contextTokens,4096);assert.equal(old.headroomTokens,320);assert.equal(oldAgain.contextTokens,4096);assert.equal(oldAgain.estimatedInputTokens,old.estimatedInputTokens);
  assert.equal(newBudget.contextTokens,16_384);assert.equal(newBudget.reservedOutputTokens,512);assert.equal(newBudget.headroomTokens,700);
  allow=false;await assert.rejects(reopened.context(oldRef),/forbidden/);await assert.rejects(reopened.context('missing'),/forbidden/);
});
