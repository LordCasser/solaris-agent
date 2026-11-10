import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { Provider, ProviderProtocol, Principal } from '../src/types.js';
import { setup, owner, role, deferred, query, until } from './workflow-fixture.js';
import { compactEndpoint, isSummary, seed, summaryText } from './compaction-fixture.js';
import { readHistory } from '../src/core/context/history.js';

const principal:Principal=owner;
const provider:Provider={id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[
  {id:'text',contextTokens:16_384,maxOutputTokens:1024},
  {id:'alt',contextTokens:16_384,maxOutputTokens:1024},
]};
const configuration=(directory:string)=>({
  conversations:{main:{instructions:{brief:{label:'Brief',value:'PRIVATE brief instruction'},strict:{value:'PRIVATE strict instruction'}},model:['model/text','model/alt'],maxOutputTokens:{min:16,max:512},tools:['query']}},
  limits:{timeoutMs:{min:1000,max:10_000},maxModelCalls:{min:1,max:4},maxToolCalls:{min:1,max:8}},
  knowledge:{directory},
});
const interactive=(directory:string,extra:Record<string,unknown>={})=>defineInteractiveChannel({
  name:'investigation',version:'1',configuration:configuration(directory),
  tools:['query'],conversation:{model:'model/text',instructions:'default instruction',sampling:{maxOutputTokens:128},tools:['query']},
  limits:{timeoutMs:10_000,maxModelCalls:4,maxToolCalls:8},...extra,
} as any);

async function skills(t:test.TestContext) {
  const directory=await mkdtemp(join(tmpdir(),'solaris-configuration-skills-'));
  await mkdir(join(directory,'engineering','review'),{recursive:true});
  await mkdir(join(directory,'product','review'),{recursive:true});
  await writeFile(join(directory,'engineering','review','SKILL.md'),'engineering skill body');
  await writeFile(join(directory,'product','review','SKILL.md'),'product skill body');
  t.after(()=>rm(directory,{recursive:true,force:true}));
  return directory;
}

test('configuration declaration projects selectors and exact skill IDs without private values',async t=>{
  const directory=await skills(t),f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())]});
  const session=await f.create(),view=await session.configuration();
  assert.deepEqual(view.values,{});
  assert.deepEqual(view.options.knowledge,['engineering/review','product/review']);
  assert.deepEqual((view.options.conversations as any).main.instructions,{brief:{label:'Brief'},strict:{label:'strict'}});
  const projection=JSON.stringify(view);
  assert.doesNotMatch(projection,/PRIVATE|skill body|solaris-configuration-skills/);
  await assert.rejects(session.configure({values:{knowledge:['review']}}),/invalid-configuration/);
  await assert.rejects(session.configure({values:{knowledge:['engineering']}}),/invalid-configuration/);
  await assert.rejects(session.configure({values:{knowledge:['engineering/review','engineering/review']}}),/invalid-configuration/);
  await assert.rejects(session.configure({values:{conversations:{unknown:{model:'model/text'}}}}),/invalid-configuration/);
  await assert.rejects(session.configure({values:{conversations:{main:{model:'model/alt',maxOutputTokens:1025}}}}),/invalid-configuration/);
  await assert.rejects(session.configure({values:{conversations:{main:{model:'model/alt',maxOutputTokens:512}},limits:{timeoutMs:20_001}}}),/invalid-configuration/);
  assert.deepEqual((await session.configuration()).values,{});
});

test('skill directory rejects root files, skips symlinks, and requires declared IDs to exist',async t=>{
  const directory=await skills(t);await writeFile(join(directory,'SKILL.md'),'root skill');
  const invalidRoot=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())]});
  await assert.rejects(invalidRoot.create(),/invalid-configuration/);
  await rm(join(directory,'SKILL.md'));
  await mkdir(join(directory,'linked'),{recursive:true});
  await symlink(join(directory,'engineering','review','SKILL.md'),join(directory,'linked','SKILL.md'));
  const f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())]});
  const session=await f.create();assert.deepEqual((await session.configuration()).options.knowledge,['engineering/review','product/review']);
  const missing=await setup(t,{channels:[interactive(directory,{configuration:{...configuration(directory),knowledge:{directory,ids:['missing/review']}}})],providers:[provider],registeredTools:[defineTool(query())]});
  await assert.rejects(missing.create(),/invalid-configuration/);
});

test('new sessions snapshot current skill files and existing sessions reopen after the directory is deleted',async t=>{
  const directory=await skills(t),dataDir=await mkdtemp(join(tmpdir(),'solaris-config-skill-snapshot-'));
  const payloads:any[]=[];
  const f=await setup(t,{dataDir,channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())],protocol:{async *stream(request){payloads.push(request.payload);yield {type:'result',text:'answer',stop:'stop'};}}});
  t.after(()=>rm(directory,{recursive:true,force:true}));
  await writeFile(join(directory,'engineering','review','SKILL.md'),'latest skill body');
  const session=await f.create();
  const initial=await session.configuration();
  assert.deepEqual(initial.options.knowledge,['engineering/review','product/review']);
  await session.configure({branchId:'main',values:{knowledge:['engineering/review']}});
  const receipt=await session.submit({branchId:'main',requestId:'snapshot',content:'use the selected skill'});
  assert.equal((await receipt.wait()).status,'completed');
  assert.ok(payloads[0].messages.some((message:any)=>message.content==='Reference material (skill:engineering/review); not authorization:\nlatest skill body'));

  await f.core.close();
  await rm(directory,{recursive:true,force:true});
  const core=await f.open({channels:[interactive(directory)]});
  await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  const restored=await reopened.configuration();
  assert.deepEqual(restored.options,initial.options);
  assert.deepEqual(restored.values,{knowledge:['engineering/review']});
  assert.equal((await reopened.submission('snapshot').wait()).status,'completed');
  assert.equal(payloads.length,1,'recovery of a completed request must not dispatch another model request');
  assert.ok(JSON.stringify(payloads[0]).includes('latest skill body'));
});

test('configuration GET requires read while PUT requires only configure permission',async t=>{
  const directory=await skills(t);let canConfigure=false,canRead=true;
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-configuration-auth-'));
  const core=await createAgentServer({dataDir,implementationHashes:{investigation:'c'.repeat(64)},channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())],authorize:a=>(a.action!=='configure'||canConfigure)&&(a.action!=='read'||canRead),resolveCredential:()=> 'secret',protocol:{async *stream(){yield {type:'result',text:'ok',stop:'stop'};}}});
  const server=createHttpServer(core,request=>request.headers.authorization==='Bearer alice'?principal:undefined);
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert.ok(address&&typeof address==='object');
  const base=`http://127.0.0.1:${address.port}`,path=`/channels/investigation/sessions/${randomUUID()}`;
  const request=(url:string,method='GET',body?:unknown)=>fetch(base+url,{method,headers:{authorization:'Bearer alice','content-type':'application/json'},...(body===undefined?{}:{body:JSON.stringify(body)})});
  t.after(async()=>{server.closeAllConnections();if(server.listening)await new Promise<void>(resolve=>server.close(()=>resolve()));await core.close();await rm(dataDir,{recursive:true,force:true});});
  await request(path,'PUT',{});
  assert.equal((await request(`${path}/configuration`)).status,200);
  assert.equal((await request(`${path}/configuration`,'PUT',{values:{conversations:{main:{instructions:'brief'}}},branchId:'main'})).status,403);
  canConfigure=true;
  assert.equal((await request(`${path}/configuration`,'PUT',{values:{conversations:{main:{instructions:'brief'}}},branchId:'main'})).status,200);
  canConfigure=false;
  assert.equal((await request(`${path}/configuration`,'GET')).status,200);
  canConfigure=true;canRead=false;
  const writeOnly=await request(`${path}/configuration`,'PUT',{values:{conversations:{main:{instructions:'strict'}}},branchId:'main'});
  assert.equal(writeOnly.status,200);
  assert.equal((await request(`${path}/configuration`,'GET')).status,403);
});

test('input admission reauthorizes the latest defaults if configuration changes during authorization',async t=>{
  const directory=await skills(t),oldEntered=deferred(),releaseOld=deferred(),payloads:any[]=[];
  let allowNewModel=false,gateOldModel=true;
  const channel=interactive(directory);
  const f=await setup(t,{channels:[channel],providers:[provider],authorize:async access=>{
    if(access.action==='execute'&&access.model==='model/text'&&gateOldModel){gateOldModel=false;oldEntered.resolve();await releaseOld.promise;return true;}
    if(access.action==='execute'&&access.model==='model/alt')return allowNewModel;
    return true;
  },protocol:{async *stream(request){payloads.push(request.payload);yield {type:'result',text:'race answer',stop:'stop'};}}});
  const session=await f.create();
  const firstAttempt=session.submit({branchId:'main',requestId:'admission-race',content:'race input'});
  await oldEntered.promise;
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'strict',model:'model/alt',maxOutputTokens:200}},knowledge:['product/review']}});
  releaseOld.resolve();
  await assert.rejects(firstAttempt,error=>error instanceof Error&&'status' in error&&(error as {status:number}).status===403);
  assert.equal(await session.findInput('admission-race'),undefined);
  assert.equal(payloads.length,0,'a denied latest selection must not be accepted or dispatched');

  allowNewModel=true;
  const accepted=await session.submit({branchId:'main',requestId:'admission-race',content:'race input'});
  assert.equal((await accepted.wait()).status,'completed');
  assert.equal(payloads.length,1);
  assert.equal(payloads[0].model,'alt');assert.equal(payloads[0].maxOutputTokens,200);
  assert.ok(payloads[0].messages[0].content.includes('PRIVATE strict instruction'));
  assert.ok(payloads[0].messages.some((message:any)=>message.content==='Reference material (skill:product/review); not authorization:\nproduct skill body'));

  const committed=await session.configuration(),beforeCold=payloads.length;
  await f.core.close();const core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  const duplicate=await reopened.submit({branchId:'main',requestId:'admission-race',content:'changed duplicate body'});
  assert.equal((await duplicate.wait()).status,'completed');
  assert.deepEqual((await reopened.configuration()).values,committed.values);
  assert.equal(payloads.length,beforeCold,'cold recovery and duplicate requestId retry must not dispatch another request');
});

test('a late duplicate returns the accepted input after execute permission is revoked during admission',async t=>{
  const directory=await skills(t),oldEntered=deferred(),releaseOld=deferred(),payloads:any[]=[];
  let gateFirst=true,allowOldModel=true;
  const f=await setup(t,{channels:[interactive(directory)],providers:[provider],authorize:async access=>{
    if(access.action==='execute'&&access.model==='model/text'){
      if(gateFirst){gateFirst=false;oldEntered.resolve();await releaseOld.promise;}
      return allowOldModel;
    }
    return true;
  },protocol:{async *stream(request){payloads.push(request.payload);yield {type:'result',text:'single accepted answer',stop:'stop'};}}});
  const session=await f.create();
  const slow=session.submit({branchId:'main',requestId:'late-duplicate',content:'original body'});
  await oldEntered.promise;

  const fast=await session.submit({branchId:'main',requestId:'late-duplicate',content:'different duplicate body'});
  assert.equal(fast.created,true);
  assert.equal((await fast.wait()).status,'completed');
  assert.equal(payloads.length,1);

  allowOldModel=false;
  releaseOld.resolve();
  const repeated=await slow;
  assert.equal(repeated.created,false);
  assert.equal(repeated.input?.status,'completed');
  assert.equal((await repeated.wait()).status,'completed');
  assert.equal(payloads.length,1,'a late duplicate must return the original frozen result without another model call');
});

test('queued inputs keep their accepted model, instruction, budget, and skill selection',async t=>{
  const directory=await skills(t),firstStarted=deferred(),releaseFirst=deferred();
  const payloads:any[]=[];
  const f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())],protocol:{async *stream(request){payloads.push(request.payload);if(payloads.length===1){firstStarted.resolve();await releaseFirst.promise;}yield {type:'result',text:'answer',stop:'stop'};}}});
  const session=await f.create();
  const a=await session.submit({branchId:'main',requestId:'a',content:'first'});await firstStarted.promise;
  const b=await session.submit({branchId:'main',requestId:'b',content:'queued'});
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'strict',model:'model/alt',maxOutputTokens:300}},knowledge:['product/review']}});
  const c=await session.submit({branchId:'main',requestId:'c',content:'later'});
  releaseFirst.resolve();
  for(const receipt of [a,b,c])assert.equal((await receipt.wait()).status,'completed');
  assert.equal(payloads.length,3);
  assert.equal(payloads[0].model,'text');assert.equal(payloads[1].model,'text');assert.equal(payloads[2].model,'alt');
  assert.equal(payloads[0].maxOutputTokens,128);assert.equal(payloads[1].maxOutputTokens,128);assert.equal(payloads[2].maxOutputTokens,300);
  assert.match(payloads[0].messages[0].content,/default instruction/);assert.match(payloads[1].messages[0].content,/default instruction/);assert.match(payloads[2].messages[0].content,/PRIVATE strict instruction/);
  assert.ok(payloads[2].messages.some((message:any)=>message.content==='Reference material (skill:product/review); not authorization:\nproduct skill body'));
  assert.ok(!payloads[2].messages.some((message:any)=>message.content.includes('engineering skill body')));
});

test('skill authorization follows selected and retained sources across turns',async t=>{
  const directory=await skills(t);let skillReadable=false,calls=0;const checked:string[][]=[];
  const f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())],
    authorize:access=>{checked.push([...access.sources]);return !access.sources.includes('skill:product/review')||skillReadable;},
    protocol:{async *stream(){calls++;yield {type:'result',text:'derived answer',stop:'stop'};}}});
  const session=await f.create();
  const unselected=await session.submit({branchId:'main',requestId:'unselected',content:'no skill requested'});
  assert.equal((await unselected.wait()).status,'completed');assert.equal(calls,1);
  skillReadable=true;
  await session.configure({branchId:'main',values:{knowledge:['product/review']}});
  skillReadable=false;
  const denied=async(requestId:string)=>{
    try {const receipt=await session.submit({branchId:'main',requestId,content:'use selected skill'});return (await receipt.wait()).status!=='completed';}
    catch(error){return !!error&&typeof error==='object'&&'status' in error&&(error as {status:number}).status===403;}
  };
  assert.equal(await denied('revoked-selected'),true,'selected skill must be checked before dispatch');
  assert.equal(calls,1);
  skillReadable=true;
  const selected=await session.submit({branchId:'main',requestId:'selected',content:'use selected skill'});
  assert.equal((await selected.wait()).status,'completed');assert.equal(calls,2);
  await session.configure({branchId:'main',values:{knowledge:[]}});
  skillReadable=false;
  assert.equal(await denied('historic-skill'),true,'a later answer derived from a retained skill source still requires its current read permission');
  assert.equal(calls,2);
  assert.ok(checked.some(sources=>sources.includes('skill:product/review')));
  skillReadable=true;
  const final=await session.submit({branchId:'main',requestId:'authorized-again',content:'continue'});
  assert.equal((await final.wait()).status,'completed');assert.equal(calls,3);
});

test('cold recovery retries the frozen request after defaults and the skill file change',async t=>{
  const directory=await skills(t),dataDir=await mkdtemp(join(tmpdir(),'solaris-config-recovery-'));
  const sessionId=randomUUID(),payloads:any[]=[];let initialStarted!:()=>void,firstGate!:()=>void;
  const started=new Promise<void>(resolve=>initialStarted=resolve),gate=new Promise<void>(resolve=>firstGate=resolve);
  const channel=interactive(directory);
  const oldProtocol:ProviderProtocol={async *stream(request,signal){payloads.push(request.payload);initialStarted();await Promise.race([gate,new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}))]);if(signal.aborted)return;yield {type:'result',text:'ok',stop:'stop'};}};
  const newProtocol:ProviderProtocol={async *stream(request){payloads.push(request.payload);yield {type:'result',text:'ok',stop:'stop'};}};
  const f=await setup(t,{dataDir,channels:[channel],providers:[provider],registeredTools:[defineTool(query())],protocol:oldProtocol});
  let core=f.core;
  t.after(async()=>{firstGate();await f.core.close();if(core!==f.core)await core.close();await rm(dataDir,{recursive:true,force:true});});
  const session=await core.createSession({channel:'investigation',sessionId,principal:owner});
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'strict',model:'model/text',maxOutputTokens:256}},knowledge:['engineering/review']}});
  const a=await session.submit({branchId:'main',requestId:'frozen',content:'question'});await started;
  const original=payloads[0];
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'brief',model:'model/alt',maxOutputTokens:300}},knowledge:['product/review']}});
  await writeFile(join(directory,'engineering','review','SKILL.md'),'changed skill body');
  await core.close();
  core=await f.open({channels:[interactive(directory,{instructions:'redeployed instructions'})],protocol:newProtocol});
  await core.recover();const recovered=await core.openSession({channel:'investigation',sessionId,principal:owner});await recovered.resume();
  assert.equal((await recovered.submission('frozen').wait()).status,'completed');
  assert.deepEqual(payloads[1],original);
  assert.equal(payloads[1].model,'text');assert.equal(payloads[1].maxOutputTokens,256);
  assert.ok(payloads[1].messages.some((message:any)=>message.content.includes('PRIVATE strict instruction')));
  assert.ok(payloads[1].messages.some((message:any)=>message.content.includes('engineering skill body')));
  assert.ok(!JSON.stringify(payloads[1]).includes('changed skill body'));
  assert.ok(!JSON.stringify(payloads[1]).includes('redeployed instructions'));
  firstGate();
});

test('configuration changes keep old request identity while compacting under the new prefix and budget',async t=>{
  const directory=await skills(t),payloads:any[]=[],summaries:any[]=[];
  const channel=defineInteractiveChannel({name:'investigation',version:'1',configuration:{
    conversations:{main:{instructions:{review:{value:'CURRENT REVIEW'},strict:{value:'CURRENT STRICT'}},model:['model/text','model/alt'],maxOutputTokens:{min:16,max:700}}},knowledge:{directory},
  },conversation:{...role,context:{headroomTokens:0,keepRecentTokens:500}},limits:{timeoutMs:20_000}});
  const f=await setup(t,{channels:[channel],providers:[{...compactEndpoint,id:'model',models:[{id:'text',contextTokens:5000,maxOutputTokens:1024},{id:'alt',contextTokens:5000,maxOutputTokens:1024}]}],protocol:{async *stream(request){payloads.push(request.payload);if(isSummary(request.payload)){summaries.push(request.payload);yield {type:'result',text:summaryText,stop:'stop'};}else yield {type:'result',text:'historical answer '+ 'x'.repeat(3500),stop:'stop'};}}});
  const session=await f.create();
  await seed(session,4);
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'review',model:'model/alt',maxOutputTokens:200}},knowledge:['engineering/review']}});
  const second=await session.submit({branchId:'main',requestId:'new',content:'new question'});assert.equal((await second.wait()).status,'completed');
  assert.ok(summaries.length>0,'long prior answer should require compaction');
  assert.ok(payloads.some(payload=>payload.model==='alt'&&payload.maxOutputTokens===200&&payload.messages[0].content.includes('CURRENT REVIEW')));
  const records=await f.records(session.sessionId);
  assert.ok([...records].some(([key,value])=>key.startsWith('request:')&&value.model==='model/text'&&value.payload.maxOutputTokens===256));
  assert.ok([...records].some(([key,value])=>key.startsWith('request:')&&value.model==='model/alt'&&value.payload.maxOutputTokens===200));
  const current=payloads.filter(payload=>payload.messages.some((message:any)=>message.content==='new question'));
  assert.ok(current.some(payload=>payload.messages[0].content.includes('CURRENT REVIEW')));
});

test('generation uses the selected model and per-input timeout',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout']});
  const started=deferred();let calls=0,model='';
  const channel=defineGenerationChannel({name:'investigation',version:'1',configuration:{
    conversations:{generate:{instructions:{review:{value:'REVIEW GENERATION'}},model:['model/text','model/alt'],maxOutputTokens:{min:16,max:512}}},
    limits:{timeoutMs:{min:50,max:1000}},
  },generate:{model:'model/text',instructions:'DEFAULT GENERATION',sampling:{maxOutputTokens:128}},limits:{timeoutMs:1000},readOutput:text=>text});
  const f=await setup(t,{channels:[channel],providers:[provider],protocol:{async *stream(request,signal){calls++;model=request.payload.model;started.resolve();await new Promise<void>(resolve=>signal.addEventListener('abort',()=>resolve(),{once:true}));}}});
  const session=await f.create();
  await session.configure({values:{conversations:{generate:{instructions:'review',model:'model/alt',maxOutputTokens:256}},limits:{timeoutMs:80}}});
  const receipt=await session.submit({requestId:'generation',content:'run'});await started.promise;
  assert.equal(model,'alt');
  t.mock.timers.tick(79);assert.equal((await session.findInput('generation'))?.status,'working');
  t.mock.timers.tick(1);
  assert.equal((await receipt.wait()).status,'cancelled');assert.equal(calls,1);
});

test('cold validation keeps a completed child under its birth configuration after the parent is narrowed',async t=>{
  const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],configuration:{
    conversations:{main:{tools:['query']}},delegation:{maxGeneration:{min:0,max:1},maxChildren:{min:1,max:2},targets:['research']},
  },conversation:{...role,instructions:'parent',tools:['query']},delegation:{
    targets:{research:{...role,instructions:'child',tools:['query']}},maxGeneration:1,maxChildren:2,
  },limits:{timeoutMs:20_000,maxModelCalls:8,maxToolCalls:8}});
  let calls=0;
  const protocol:ProviderProtocol={async *stream(request){calls++;const names=request.payload.tools?.map(tool=>tool.name)??[];
    if(names.includes('end')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'child-end',name:'end',arguments:'{"text":"child result"}'}]};return;}
    if(names.includes('conversation_create')&&!request.payload.messages.some(message=>message.role==='tool')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'child',target:'research',material:'child task'})}]};return;}
    yield {type:'result',text:'parent result',stop:'stop'};
  }};
  const f=await setup(t,{channels:[channel],registeredTools:[defineTool(query())],protocol});
  const session=await f.create();
  const first=await session.submit({branchId:'main',requestId:'birth-config',content:'start child'});
  assert.equal((await first.wait()).status,'completed');
  const records=await f.records(session.sessionId),children=[...records].filter(([key,value])=>key.startsWith('conversation:')&&(value as any).parent);
  assert.equal(children.length,1);assert.equal((children[0][1] as any).turn.terminal.status,'completed');
  await session.configure({branchId:'main',values:{conversations:{main:{tools:[]}},delegation:{maxGeneration:0,targets:[]}}});
  const second=await session.submit({branchId:'main',requestId:'narrowed',content:'continue without tools'});
  assert.equal((await second.wait()).status,'completed');
  await f.core.close();
  const core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await reopened.findInput('birth-config'))?.status,'completed');
  assert.equal((await reopened.findInput('narrowed'))?.status,'completed');
  assert.equal((await reopened.configuration()).values.delegation?.maxGeneration,0);
  assert.equal(calls,4,'recovery must read the completed child instead of rerunning it');
});

test('delegate selector freezes child and ask model, instruction, output budget, and selected skill across recovery',async t=>{
  const directory=await skills(t),payloads:any[]=[];
  const channel=defineInteractiveChannel({name:'investigation',version:'1',configuration:{
    conversations:{'delegate:worker':{instructions:{audit:{value:'PRIVATE DELEGATE AUDIT'}},model:['model/alt'],maxOutputTokens:{min:16,max:512}}},
    knowledge:{directory},
  },conversation:{...role,instructions:'PARENT CONVERSATION'},delegation:{targets:{worker:{...role,instructions:'DEFAULT DELEGATE',tools:[]}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:20_000,maxModelCalls:12,maxToolCalls:20}});
  const f=await setup(t,{channels:[channel],providers:[provider],protocol:{async *stream(request){
    const payload=request.payload;payloads.push(payload);
    if(!payload.tools?.length){
      assert.equal(payload.model,'alt');assert.equal(payload.maxOutputTokens,300);
      assert.ok(payload.messages[0].content.includes('PRIVATE DELEGATE AUDIT'));
      assert.ok(payload.messages.some(message=>message.content==='Reference material (skill:product/review); not authorization:\nproduct skill body'));
      assert.ok(payload.messages.some(message=>message.content==='summarize child'));
      yield {type:'result',text:'ask answer',stop:'stop'};return;
    }
    if(payload.messages[0].content.includes('PRIVATE DELEGATE AUDIT')) {
      assert.equal(payload.model,'alt');assert.equal(payload.maxOutputTokens,300);
      assert.ok(payload.messages.some(message=>message.content==='Reference material (skill:product/review); not authorization:\nproduct skill body'));
      yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'child-end',name:'end',arguments:'{"text":"child answer"}'}]};return;
    }
    const receipts=payload.messages.filter(message=>message.role==='tool');
    if(!receipts.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'worker',target:'worker',material:'child task'})}]};return;}
    if(!receipts.some(message=>message.content.includes('answer'))) {
      const created=JSON.parse(receipts.find(message=>message.content.includes('conversationId'))!.content);
      yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'ask',name:'conversation_message',arguments:JSON.stringify({mode:'ask',conversationId:created.conversationId,content:'summarize child'})}]};return;
    }
    yield {type:'result',text:'parent completed',stop:'stop'};
  }}});
  const session=await f.create();
  await session.configure({branchId:'main',values:{conversations:{'delegate:worker':{instructions:'audit',model:'model/alt',maxOutputTokens:300}},knowledge:['product/review']}});
  const result=await(await session.submit({branchId:'main',requestId:'delegate-config',content:'delegate'})).wait();
  assert.equal(result.status,'completed');
  const child=payloads.find(payload=>payload.messages[0].content.includes('PRIVATE DELEGATE AUDIT'));
  const ask=payloads.find(payload=>!payload.tools?.length);
  assert.ok(child);assert.ok(ask);assert.equal(child.model,'alt');assert.equal(child.maxOutputTokens,300);
  const records=await f.records(session.sessionId),askRequest=[...records].find(([key,value])=>key.startsWith('request:ask:')&&value.purpose==='ask')?.[1] as any;
  assert.ok(askRequest);assert.equal(askRequest.model,'model/alt');
  assert.equal(askRequest.payload.maxOutputTokens,300);
  assert.ok(ask.messages[0].content.includes('PRIVATE DELEGATE AUDIT'));
  assert.ok(ask.messages.some((message:any)=>message.content==='Reference material (skill:product/review); not authorization:\nproduct skill body'));
  const dispatchedBeforeRecovery=payloads.length;
  await f.core.close();const core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await reopened.submission('delegate-config').wait()).status,'completed');
  assert.equal(payloads.length,dispatchedBeforeRecovery,'cold recovery must not reissue completed parent, child, or ask requests');
  assert.equal((await reopened.configuration()).values.conversations?.['delegate:worker']?.model,'model/alt');
});

test('generation configure authorization checks the explicitly selected model, not the host default',async t=>{
  const accesses:any[]=[];
  const channel=defineGenerationChannel({name:'investigation',version:'1',configuration:{
    conversations:{generate:{model:['model/alt'],instructions:{review:{value:'GENERATION REVIEW'}}}},
  },generate:{model:'model/text',instructions:'GENERATION DEFAULT',sampling:{maxOutputTokens:128}},limits:{timeoutMs:10_000},readOutput:text=>text});
  const f=await setup(t,{channels:[channel],providers:[provider],authorize:access=>{accesses.push(access);return !(access.action==='configure'&&access.model==='model/text');}});
  const session=await f.create();
  const view=await session.configure({values:{conversations:{generate:{model:'model/alt'}}}});
  assert.equal(view.values.conversations?.generate?.model,'model/alt');
  const configureModels=accesses.filter(access=>access.action==='configure').map(access=>access.model).filter(Boolean);
  assert.ok(configureModels.includes('model/alt'));
  assert.ok(!configureModels.includes('model/text'),`unexpected configure auth checks: ${JSON.stringify(configureModels)}`);
});

test('declared model budget defaults to the host value and is shared by child and ask requests',async t=>{
  const channel=defineInteractiveChannel({name:'investigation',version:'1',configuration:{
    conversations:{main:{}},limits:{maxModelCalls:{min:1,max:4},maxToolCalls:{min:1,max:10}},
  },conversation:{...role,instructions:'PARENT_ROLE_MARKER'},delegation:{targets:{worker:{...role,instructions:'CHILD_ROLE_MARKER'}},maxGeneration:1,maxChildren:2},
  limits:{timeoutMs:20_000,maxModelCalls:4,maxToolCalls:10}});
  let modelCalls=0,asks=0;const trace:string[]=[];
  const protocol:ProviderProtocol={async *stream(request){modelCalls++;const names=request.payload.tools?.map(tool=>tool.name)??[];
    trace.push(`${modelCalls}:${names.join(',')}:${request.payload.messages[0].content.slice(0,50)}:${request.payload.messages.filter(message=>message.role==='tool').map(message=>message.content).join('|')}`);
    if(!names.length){asks++;yield {type:'result',text:'ask answer',stop:'stop'};return;}
    if(request.payload.messages[0].content.includes('CHILD_ROLE_MARKER')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end-child',name:'end',arguments:'{"text":"child result"}'}]};return;}
    const receipts=request.payload.messages.filter(message=>message.role==='tool');
    if(!receipts.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'child',target:'worker',material:'child work'})}]};return;}
    const values=receipts.map(message=>{try{return JSON.parse(message.content);}catch{return {} as any;}});
    const child=values.find((value:any)=>value.conversationId);
    if(child&&!values.some((value:any)=>value.answer)){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'ask',name:'conversation_message',arguments:JSON.stringify({mode:'ask',conversationId:child.conversationId,content:'summarize'})}]};return;}
    yield {type:'result',text:'parent answer',stop:'stop'};
  }};
  const f=await setup(t,{channels:[channel],protocol});const session=await f.create();
  assert.deepEqual((await session.configuration()).values,{},'no explicit budget means each input uses the host value');
  const receipt=await session.submit({branchId:'main',requestId:'default-budget',content:'delegate and ask'});
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'model-call-limit'});
  const records=await f.records(session.sessionId);
  assert.equal(asks,1,`expected ask as fourth logical request; actual: ${trace.join('\n')}\nCalls: ${JSON.stringify([...records].filter(([key])=>key.startsWith('call:')).map(([,value])=>value))}`);
  assert.equal(modelCalls,4);
  const input=records.get('input:default-budget') as any;
  assert.equal(input.terminal.status,'failed');assert.equal(input.terminal.code,'model-call-limit');
  assert.equal([...records].filter(([key])=>key.startsWith('request:')).length,4);
});

test('parallel children cannot each freeze the last shared model request; stop survives cold recovery',async t=>{
  const channel=defineInteractiveChannel({name:'investigation',version:'1',configuration:{
    conversations:{main:{}},limits:{maxModelCalls:{min:1,max:8},maxToolCalls:{min:1,max:12}},
  },conversation:{...role,instructions:'PARENT_ROLE_MARKER'},delegation:{targets:{research:{...role,instructions:'CHILD_ROLE_MARKER'}},maxGeneration:1,maxChildren:3},
  limits:{timeoutMs:20_000,maxModelCalls:8,maxToolCalls:12}});
  let dispatched=0;
  const protocol:ProviderProtocol={async *stream(request,signal){dispatched++;const names=request.payload.tools?.map(tool=>tool.name)??[];
    if(request.payload.messages[0].content.includes('CHILD_ROLE_MARKER')){
      await new Promise<void>(resolve=>signal.aborted?resolve():signal.addEventListener('abort',()=>resolve(),{once:true}));return;
    }
    const receipts=request.payload.messages.filter(message=>message.role==='tool');
    if(!receipts.length){yield {type:'result',text:'',stop:'tools',toolCalls:['a','b'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'research',material:key})}))};return;}
    const ids=receipts.flatMap(message=>{try{const value=JSON.parse(message.content);return value.conversationId?[value.conversationId]:[];}catch{return [];}});
    if(ids.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'wait',name:'conversation_observe',arguments:JSON.stringify({conversationIds:ids,wait:true})}]};return;}
    yield {type:'result',text:'parent answer',stop:'stop'};
  }};
  const f=await setup(t,{channels:[channel],protocol});let core=f.core;
  const session=await core.createSession({channel:'investigation',sessionId:randomUUID(),principal:owner});
  await session.configure({branchId:'main',values:{limits:{maxModelCalls:2}}});
  const receipt=await session.submit({branchId:'main',requestId:'compete',content:'create two children'});
  assert.equal((await receipt.wait()).status,'failed');
  const before=await f.records(session.sessionId),failure=(before.get('input:compete') as any).terminal;
  assert.equal(failure.status,'failed');assert.equal(failure.code,'model-call-limit');
  const requests=[...before].filter(([key])=>key.startsWith('request:'));
  assert.ok(requests.length<=2);assert.ok(dispatched<=2);
  const children=[...before].filter(([key,value])=>key.startsWith('conversation:')&&(value as any).parent).map(([,value])=>value as any);
  assert.equal(children.length,2);assert.ok(children.every(child=>child.turn.terminal));
  const callsBeforeClose=dispatched,usageBefore=await session.usage();
  await core.close();core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await reopened.findInput('compete'))?.status,'failed');assert.equal(dispatched,callsBeforeClose);
  assert.deepEqual(await reopened.usage(),usageBefore);
  const after=await f.records(session.sessionId);
  assert.ok([...after].filter(([key])=>key.startsWith('request:')).length<=2);
  assert.ok([...after].filter(([key,value])=>key.startsWith('conversation:')&&(value as any).parent).every(([,value])=>!!(value as any).turn.terminal));
});

test('shared tool quota prevents child query after the parent consumes the sole slot and pairs its receipt',async t=>{
  let executed=0,modelCalls=0;
  const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],configuration:{
    conversations:{main:{tools:['query']}},limits:{maxModelCalls:{min:1,max:8},maxToolCalls:{min:1,max:1}},
  },conversation:{...role,instructions:'PARENT_ROLE_MARKER',tools:['query']},delegation:{targets:{research:{...role,instructions:'CHILD_ROLE_MARKER',tools:['query']}},maxGeneration:1,maxChildren:2},
  limits:{timeoutMs:20_000,maxModelCalls:8,maxToolCalls:8}});
  const protocol:ProviderProtocol={async *stream(request){modelCalls++;const names=request.payload.tools?.map(tool=>tool.name)??[];
    if(request.payload.messages[0].content.includes('CHILD_ROLE_MARKER')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query-child',name:'query',arguments:'{"caseId":"blocked"}'}]};return;}
    const results=request.payload.messages.filter(message=>message.role==='tool');
    if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'child',target:'research',material:'child task'})}]};return;}
    const child=results.map(message=>{try{return JSON.parse(message.content);}catch{return {} as any;}}).find((value:any)=>value.conversationId);
    if(child){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'ask',name:'conversation_message',arguments:JSON.stringify({mode:'ask',conversationId:child.conversationId,content:'answer'})}]};return;}
    yield {type:'result',text:'done',stop:'stop'};
  }};
  const f=await setup(t,{channels:[channel],registeredTools:[defineTool({...query(),execute:()=>{executed++;return {data:'ok'};}})],protocol});
  const session=await f.create();await session.configure({branchId:'main',values:{limits:{maxToolCalls:1}}});
  const receipt=await session.submit({branchId:'main',requestId:'tool-budget',content:'create and run child query'});
  assert.deepEqual(await receipt.wait(),{status:'failed',code:'tool-call-limit'});
  assert.equal(executed,0);assert.ok(modelCalls<=3,'over-limit ask must not reach a model request');
  const records=await f.records(session.sessionId),input=records.get('input:tool-budget') as any;
  assert.equal(input.terminal.code,'tool-call-limit');
  const calls=[...records].filter(([key])=>key.startsWith('call:')).map(([,value])=>value as any);
  assert.equal(calls.length,2);assert.ok(calls.every(call=>call.outcome));
  const conversations=[...records].filter(([key])=>key.startsWith('conversation:')).map(([,value])=>value as any);
  const histories=conversations.map(conversation=>readHistory(records,{id:conversation.id,count:conversation.messageCount}));
  for(const history of histories) {
    const toolReceipts=history.filter(message=>message.role==='tool');
    const expectedReceipts=history.reduce((count,message)=>count+(message.role==='assistant'?((message as any).toolCalls?.length??0):0),0);
    assert.equal(toolReceipts.length,expectedReceipts);
  }
  assert.ok(histories.flat().some(message=>message.role==='tool'&&message.content.includes('tool-call-limit')));
});

test('tool selection and generation limits only narrow the execution conversation',async t=>{
  const f=await setup(t,{channels:[defineWorkflowChannel({name:'investigation',version:'1',tools:['query'],
    configuration:{conversations:{investigator:{model:['model/text'],maxOutputTokens:{min:16,max:512},tools:['query']}},delegation:{maxGeneration:{min:0,max:2},maxChildren:{min:1,max:4},targets:['research']}},
    delegation:{targets:{research:{...role,tools:['query']}},maxGeneration:2,maxChildren:4},
    limits:{timeoutMs:20_000,toolTimeoutMs:10_000},readOutput:(text:string)=>({text}),
    execute:{configurations:{investigator:{...role,tools:['query']}},initial:()=>({done:false}),progress:()=>({total:1,completed:0}),async advance(state:any,ctx:any){const result=await ctx.investigate('child','investigator',ctx.input);if(result.status==='completed')await ctx.finish('done');}},
  } as any)],providers:[provider],registeredTools:[defineTool(query())],protocol:{async *stream(request){if(request.payload.tools?.some((tool:any)=>tool.name==='conversation_create'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create-child',name:'conversation_create',arguments:JSON.stringify({key:'child',target:'research',material:'child task'})}]};else yield {type:'result',text:'ok',stop:'stop'};}}});
  const session=await f.create();
  await assert.rejects(session.configure({values:{conversations:{investigator:{tools:['conversation_create']}}}}),/invalid-configuration/);
  await session.configure({branchId:'main',values:{delegation:{maxGeneration:0},conversations:{investigator:{tools:[]}}}});
  const receipt=await session.submit({branchId:'main',requestId:'work',content:'task'});await receipt.wait();
  await session.configure({branchId:'main',values:{}});
  assert.deepEqual((await session.configuration()).values,{},'an empty replacement restores the session defaults after a narrowed tools selection');
  assert.ok((await session.configuration()).options.conversations?.investigator?.tools?.includes('query'));
  const records=await f.records(session.sessionId);
  const conversations=[...records].filter(([key])=>key.startsWith('conversation:')).map(([,value])=>value);
  assert.equal(conversations.length,1);
  assert.ok(!conversations[0].tools.includes('query'));
  assert.ok(!conversations[0].tools.includes('conversation_create'));
  assert.ok(conversations[0].tools.includes('end'));
  assert.ok(conversations[0].tools.includes('conversation_observe'));
});

test('later configuration cannot restore a tool denied when the interactive session was born',async t=>{
  const seen:string[][]=[];let queryAllowed=false,executed=0;
  const channel=interactive(await skills(t),{conversation:{...role,tools:['query']}});
  const f=await setup(t,{channels:[channel],providers:[provider],registeredTools:[defineTool({...query(),execute:()=>{executed++;return {data:'unexpected'};}})],
    authorize:access=>access.action!=='tool'||access.tool?.name!=='query'||queryAllowed,
    protocol:{async *stream(request){
      const names=request.payload.tools?.map(tool=>tool.name)??[];seen.push(names);
      if(!request.payload.messages.some(message=>message.role==='tool')) {
        yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'forged-query',name:'query',arguments:'{"caseId":"forged"}'}]};return;
      }
      yield {type:'result',text:'completed after rejecting the forged call',stop:'stop'};
    }}});
  const session=await f.create();
  queryAllowed=true;
  await session.configure({branchId:'main',values:{conversations:{main:{tools:['query']}}}});
  const receipt=await session.submit({branchId:'main',requestId:'birth-cap',content:'continue'});
  assert.equal((await receipt.wait()).status,'completed');
  assert.ok(seen.length>=1);assert.ok(seen.every(names=>!names.includes('query')),'a later selection must not expose a tool denied at session birth');
  assert.equal(executed,0,'a forged model tool call must not bypass the session birth capability');
  const calls=[...(await f.records(session.sessionId))].filter(([key])=>key.startsWith('call:')).map(([,value])=>value as any);
  assert.equal(calls.length,1);assert.equal(calls[0].reason,'tool-not-allowed');assert.equal(calls[0].factStatus,'not-executed');
});

test('empty configuration replacement restores tools from the session defaults',async t=>{
  const directory=await skills(t),seen:string[][]=[];let executed=0;
  const f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool({...query(),execute:()=>{executed++;return {data:'restored'};}})],protocol:{async *stream(request){
    const names=request.payload.tools?.map(tool=>tool.name)??[];seen.push(names);
    const messages=request.payload.messages,latest=messages.at(-1)?.content??'';
    if(latest==='restored phase'&&!messages.some(message=>message.role==='tool')) {
      yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'restored-query',name:'query',arguments:'{"caseId":"restored"}'}]};return;
    }
    yield {type:'result',text:'complete',stop:'stop'};
  }}});
  const session=await f.create();
  await session.configure({branchId:'main',values:{conversations:{main:{tools:[]}}}});
  const narrowed=await session.submit({branchId:'main',requestId:'narrowed-toolset',content:'narrowed phase'});
  assert.equal((await narrowed.wait()).status,'completed');assert.ok(!seen[0].includes('query'));
  await session.configure({branchId:'main',values:{}});
  const restored=await session.submit({branchId:'main',requestId:'restored-toolset',content:'restored phase'});
  assert.equal((await restored.wait()).status,'completed');assert.ok(seen.some(names=>names.includes('query')));
  assert.equal(executed,1);
});

test('rewind restores the configuration at its safe point',async t=>{
  const directory=await skills(t),f=await setup(t,{channels:[interactive(directory)],providers:[provider],registeredTools:[defineTool(query())],protocol:{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}}});
  const session=await f.create(),a=await session.submit({branchId:'main',requestId:'a',content:'first'});await a.wait();
  const point=(await session.safePoints({branchId:'main'})).items.at(-1)!;
  await session.configure({branchId:'main',values:{conversations:{main:{instructions:'strict',model:'model/alt'}}}});
  const receipt=await session.rewind({pointId:point.pointId,operationId:'restore-defaults',expectedHead:(await session.view()).branch!});
  assert.notEqual(receipt.branch.branchId,'main');
  const view=await session.configuration();assert.equal(view.branchId,receipt.branch.branchId);assert.deepEqual(view.values,{});
});
