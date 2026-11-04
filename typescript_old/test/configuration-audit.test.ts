import test from 'node:test';
import assert from 'node:assert/strict';
import { defineGenerationChannel, defineInteractiveChannel, defineTool } from '../src/index.js';
import { setup, owner, role, query, deferred } from './workflow-fixture.js';

for(const cancelled of [false,true])test(cancelled?'business cancellation remains terminal when recovering a safe tool under a shared quota':'shared logical tool quota does not remove a safe replay attempt after close and recovery',async t=>{
  const started=deferred();let actions=0;
  const tool=defineTool({...query(),replay:'safe',async execute(_args,ctx){
    actions++;
    if(actions===1){started.resolve();await new Promise<void>(resolve=>ctx.signal.addEventListener('abort',()=>resolve(),{once:true}));}
    return {data:{finding:'replayed safely'}};
  }});
  const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],
    conversation:{...role,tools:['query']},limits:{timeoutMs:20_000,maxToolCalls:8,maxToolAttempts:2},
    configuration:{limits:{maxToolCalls:{min:1,max:8}}},
  });
  const f=await setup(t,{channels:[channel],registeredTools:[tool],protocol:{async *stream(request){
    if(!request.payload.messages.some(message=>message.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query-once',name:'query',arguments:'{"caseId":"42"}'}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const session=await f.create();await session.configure({branchId:'main',values:{limits:{maxToolCalls:1}}});
  await session.submit({branchId:'main',requestId:'safe-replay',content:'read evidence'});await started.promise;
  if(cancelled)await session.cancel({branchId:'main'});
  await f.core.close();const core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await reopened.submission('safe-replay').wait()).status,cancelled?'cancelled':'completed');
  assert.equal(actions,cancelled?1:2,'the original host retry limits still permit replay of the same logical ToolCall');
  const records=await f.records(session.sessionId),calls=[...records].filter(([key])=>key.startsWith('call:')).map(([,call])=>call);
  assert.equal(calls.length,1);assert.equal(calls[0].attempts,cancelled?1:2);assert.equal(calls[0].factStatus,cancelled?'cancelled':'succeeded');
});


test('generation admission and reads authorize its selected model without requiring the unused default',async t=>{
  let denyOld=false;const models:string[]=[],payloads:string[]=[];
  const channel=defineGenerationChannel({name:'investigation',version:'1',readOutput:text=>text,generate:{model:'model/text',instructions:'answer',sampling:{maxOutputTokens:256}},
    configuration:{conversations:{generate:{model:['model/alt']}}},
  });
  const f=await setup(t,{channels:[channel],providers:[{id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'text',contextTokens:16384,maxOutputTokens:1024},{id:'alt',contextTokens:16384,maxOutputTokens:1024}]}],
    authorize:access=>{if(denyOld&&access.model){models.push(access.model);if(access.model==='model/text')return false;}return true;},
    protocol:{async *stream(request){payloads.push(request.payload.model);yield {type:'result',text:'selected answer',stop:'stop'};}},
  });
  const session=await f.create();await session.configure({values:{conversations:{generate:{model:'model/alt'}}}});denyOld=true;
  const receipt=await session.submit({requestId:'selected-model',content:'question'});assert.equal((await receipt.wait()).status,'completed');
  assert.equal((await session.findInput('selected-model'))?.status,'completed');
  await f.core.close();const core=await f.open();await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await reopened.findInput('selected-model'))?.status,'completed');
  assert.deepEqual(payloads,['alt']);assert.ok(models.includes('model/alt'));assert.ok(!models.includes('model/text'));
});
