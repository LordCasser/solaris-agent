import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { InputView, Provider, ProviderProtocol, Principal } from '../src/types.js';

const principal:Principal={namespace:'configuration-contract',id:'fixture-owner',scope:'fixture'};
const sessionId='123e4567-e89b-42d3-a456-426614174001';
const provider:Provider={id:'p',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[
  {id:'old',wireModelId:'old',contextTokens:32_000,maxOutputTokens:8_000},
  {id:'new',wireModelId:'new',contextTokens:32_000,maxOutputTokens:8_000},
]};
const stableInput=(input:InputView|undefined)=>input?{
  sessionId:input.sessionId,requestId:input.requestId,branchId:input.branchId??null,contentVersion:input.contentVersion,
  status:input.status,delivery:input.delivery??null,turnId:input.turnId??null,deadlineAt:input.deadlineAt??null,
  historyHead:input.historyHead??null,source:input.source??null,scheduledAt:input.scheduledAt??null,
  cancelRequested:input.cancelRequested,progress:input.progress,output:input.output??null,error:input.error??null,
}:null;

async function main() {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-config-contract-'));
  const skills=join(dataDir,'skills');await mkdir(join(skills,'software-engineer','archtecture'),{recursive:true});
  await writeFile(join(skills,'software-engineer','archtecture','SKILL.md'),'PRIVATE_SKILL');
  const payloads:Array<{model:string;output:number;review:boolean;skill:boolean}>=[];
  let mode:'base'|'model-budget'|'tool-budget'='base',modelBudgetCalls=0,toolBudgetCalls=0,externalCalls=0;
  let release!:()=>void,started!:()=>void;
  const firstStarted=new Promise<void>(resolve=>started=resolve),firstGate=new Promise<void>(resolve=>release=resolve);
  const protocol:ProviderProtocol={async *stream(request){
    const payload=request.payload;
    if(mode==='model-budget') {
      modelBudgetCalls++;
      if(payload.messages[0].content.includes('BUDGET_CHILD_MARKER')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'child-end',name:'end',arguments:'{"text":"child result"}'}]};return;}
      const results=payload.messages.filter(message=>message.role==='tool');
      if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:['a','b'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'worker',material:key})}))};return;}
      yield {type:'result',text:'parent result',stop:'stop'};return;
    }
    if(mode==='tool-budget') {
      toolBudgetCalls++;
      if(payload.messages[0].content.includes('BUDGET_CHILD_MARKER')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'child-query',name:'query',arguments:'{"caseId":"fixture"}'}]};return;}
      const results=payload.messages.filter(message=>message.role==='tool');
      if(!results.length){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'child',target:'worker',material:'child'})}]};return;}
      yield {type:'result',text:'parent result',stop:'stop'};return;
    }
    payloads.push({model:payload.model,output:payload.maxOutputTokens,review:payload.messages.some(message=>message.content.includes('PRIVATE_REVIEW')),skill:payload.messages.some(message=>message.content.includes('PRIVATE_SKILL'))});
    if(payloads.length===1){started();await firstGate;}
    yield {type:'result',text:'ok',stop:'stop'};
  }};
  const channel=defineInteractiveChannel({name:'configuration-contract',version:'1',instructions:'OLD',configuration:{
    conversations:{main:{instructions:{review:{label:'Review',value:'PRIVATE_REVIEW'}},model:['p/old','p/new'],maxOutputTokens:{min:1,max:4000}}},
    limits:{timeoutMs:{min:1000,max:120_000}},knowledge:{directory:skills},
  },conversation:{model:'p/old',instructions:'OLD',sampling:{maxOutputTokens:1000}},limits:{timeoutMs:120_000}});
  const worker={model:'p/old',instructions:'BUDGET_CHILD_MARKER',sampling:{maxOutputTokens:1000},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
  const budgetChannel=defineInteractiveChannel({name:'configuration-budgets',version:'1',tools:['query'],configuration:{
    conversations:{main:{tools:['query']}},limits:{maxModelCalls:{min:1,max:8},maxToolCalls:{min:1,max:8}},
  },conversation:{model:'p/old',instructions:'BUDGET_PARENT_MARKER',sampling:{maxOutputTokens:1000},tools:['query']},delegation:{targets:{worker:{...worker,tools:['query']}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:120_000,maxModelCalls:8,maxToolCalls:8}});
  const queryTool=defineTool({name:'query',description:'Read fixture evidence.',parameters:{type:'object',properties:{caseId:{type:'string'}},required:['caseId'],additionalProperties:false},parseArguments:value=>value as {caseId:string},sources:[],execute:()=>{externalCalls++;return {data:'evidence'};}});
  const open=()=>createAgentServer({dataDir,implementationHashes:{'configuration-contract':'d'.repeat(64),'configuration-budgets':'d'.repeat(64)},channels:[channel,budgetChannel],providers:[provider],registeredTools:[queryTool],authorize:()=>true,resolveCredential:()=> 'fixture-secret',protocol});
  let core=await open();
  try {
    let session=await core.createSession({channel:channel.name,sessionId,principal});
    const firstView=await session.configuration();
    const privateHidden=!JSON.stringify(firstView).includes('PRIVATE_REVIEW')&&!JSON.stringify(firstView).includes('PRIVATE_SKILL')&&!JSON.stringify(firstView).includes(skills);
    let invalidAtomic=false;
    try {await session.configure({branchId:firstView.branchId,values:{conversations:{main:{maxOutputTokens:0}}}});}
    catch(error) {invalidAtomic=error instanceof Error&&error.message==='invalid-configuration'&&(await session.configuration()).values!==undefined&&Object.keys((await session.configuration()).values).length===0;}
    const a=await session.submit({branchId:firstView.branchId,requestId:'a',content:'first'});await firstStarted;
    const b=await session.submit({branchId:firstView.branchId,requestId:'b',content:'queued'});
    await session.configure({branchId:firstView.branchId,values:{conversations:{main:{instructions:'review',model:'p/new',maxOutputTokens:2000}},limits:{timeoutMs:60_000},knowledge:['software-engineer/archtecture']}});
    const c=await session.submit({branchId:firstView.branchId,requestId:'c',content:'later'});
    release();
    const statuses=[];
    for(const item of [a,b,c])statuses.push((await item.wait()).status);
    const inputs=(await session.listInputs()).items;
    const queuedModelsFrozen=payloads.length===3&&payloads.map(p=>p.model).join(',')==='old,old,new';
    const expectedPayloads=[
      {model:'old',output:1000,review:false,skill:false},
      {model:'old',output:1000,review:false,skill:false},
      {model:'new',output:2000,review:true,skill:true},
    ];
    const configuration=await session.configuration(),usage=await session.usage();
    mode='model-budget';
    const modelSession=await core.createSession({channel:budgetChannel.name,sessionId:'123e4567-e89b-42d3-a456-426614174002',principal});
    await modelSession.configure({branchId:'main',values:{limits:{maxModelCalls:2}}});
    const modelResult=await(await modelSession.submit({branchId:'main',requestId:'model-budget',content:'create parallel children'})).wait();
    const modelUsage=await modelSession.usage(),modelCallsBefore=modelBudgetCalls,modelInput=stableInput(await modelSession.findInput('model-budget'));
    mode='tool-budget';
    const toolSession=await core.createSession({channel:budgetChannel.name,sessionId:'123e4567-e89b-42d3-a456-426614174003',principal});
    await toolSession.configure({branchId:'main',values:{limits:{maxToolCalls:1}}});
    const toolResult=await(await toolSession.submit({branchId:'main',requestId:'tool-budget',content:'create child and query'})).wait();
    const toolUsage=await toolSession.usage(),toolCallsBefore=toolBudgetCalls,toolInput=stableInput(await toolSession.findInput('tool-budget'));
    const inputViews=await Promise.all(['a','b','c'].map(async requestId=>stableInput(await session.findInput(requestId))));
    await session.close();await modelSession.close();await toolSession.close();await core.close();core=await open();await core.recover();
    session=await core.openSession({channel:channel.name,sessionId,principal});
    const coldConfiguration=await session.configuration(),coldUsage=await session.usage();
    const coldInputViews=await Promise.all(['a','b','c'].map(async requestId=>stableInput(await session.findInput(requestId))));
    const coldModel=await core.openSession({channel:budgetChannel.name,sessionId:'123e4567-e89b-42d3-a456-426614174002',principal});
    const coldTool=await core.openSession({channel:budgetChannel.name,sessionId:'123e4567-e89b-42d3-a456-426614174003',principal});
    const modelAfter=await(await coldModel.submit({branchId:'main',requestId:'model-budget',content:'duplicate'})).wait();
    const toolAfter=await(await coldTool.submit({branchId:'main',requestId:'tool-budget',content:'duplicate'})).wait();
    const modelCode='code' in modelResult?modelResult.code:undefined,toolCode='code' in toolResult?toolResult.code:undefined;
    const modelInputAfter=stableInput(await coldModel.findInput('model-budget')),toolInputAfter=stableInput(await coldTool.findInput('tool-budget'));
    const modelColdStable=modelAfter.status===modelResult.status&&('code' in modelAfter?modelAfter.code:undefined)===modelCode&&(await coldModel.usage()).totals.attempts===modelUsage.totals.attempts&&JSON.stringify(modelInputAfter)===JSON.stringify(modelInput);
    const toolColdStable=toolAfter.status===toolResult.status&&('code' in toolAfter?toolAfter.code:undefined)===toolCode&&(await coldTool.usage()).totals.attempts===toolUsage.totals.attempts&&JSON.stringify(toolInputAfter)===JSON.stringify(toolInput);
    const coldStable=JSON.stringify(coldConfiguration.values)===JSON.stringify(configuration.values)&&coldUsage.totals.attempts===usage.totals.attempts&&JSON.stringify(coldInputViews)===JSON.stringify(inputViews);
    if(modelBudgetCalls!==modelCallsBefore||toolBudgetCalls!==toolCallsBefore||externalCalls!==0)throw new Error('duplicate budget submissions dispatched new work');
    const raceDataDir=join(dataDir,'admission-race');
    const racePayloads:Array<{model:string;output:number;review:boolean;skill:boolean}>=[];
    let raceAllowNew=false,raceHoldOld=true,raceEntered!:()=>void,raceRelease!:()=>void;
    const raceOldEntered=new Promise<void>(resolve=>raceEntered=resolve),raceOldGate=new Promise<void>(resolve=>raceRelease=resolve);
    const raceCore=await createAgentServer({dataDir:raceDataDir,implementationHashes:{'configuration-contract':'d'.repeat(64)},channels:[channel],providers:[provider],authorize:async access=>{
      if(access.action==='execute'&&access.model==='p/old'&&raceHoldOld){raceHoldOld=false;raceEntered();await raceOldGate;return true;}
      if(access.action==='execute'&&access.model==='p/new')return raceAllowNew;
      return true;
    },resolveCredential:()=> 'fixture-secret',protocol:{async *stream(request){
      const payload=request.payload;
      racePayloads.push({model:payload.model,output:payload.maxOutputTokens,review:payload.messages.some(message=>message.content.includes('PRIVATE_REVIEW')),skill:payload.messages.some(message=>message.content.includes('PRIVATE_SKILL'))});
      yield {type:'result',text:'race answer',stop:'stop'};
    }}});
    let admissionRace:{deniedBeforeAcceptance:boolean;latestSelection:boolean;coldStable:boolean};
    try {
      const raceSession=await raceCore.createSession({channel:channel.name,sessionId:'123e4567-e89b-42d3-a456-426614174004',principal});
      const raceView=await raceSession.configuration();
      const pending=raceSession.submit({branchId:raceView.branchId,requestId:'admission-race',content:'raced input'});
      await raceOldEntered;
      await raceSession.configure({branchId:raceView.branchId,values:{conversations:{main:{instructions:'review',model:'p/new',maxOutputTokens:2000}},knowledge:['software-engineer/archtecture']}});
      raceRelease();
      let denied=false;
      try {await pending;} catch(error) {denied=error instanceof Error&&'status' in error&&(error as {status:number}).status===403;}
      const absent=await raceSession.findInput('admission-race')===undefined;
      const deniedBeforeAcceptance=denied&&absent&&racePayloads.length===0;
      raceAllowNew=true;
      const accepted=await raceSession.submit({branchId:raceView.branchId,requestId:'admission-race',content:'raced input'});
      const acceptedResult=await accepted.wait(),configured=await raceSession.configuration(),dispatched=racePayloads.length;
      const acceptedUsage=await raceSession.usage(),acceptedInput=stableInput(await raceSession.findInput('admission-race'));
      const actual=racePayloads[0];
      const latestSelection=acceptedResult.status==='completed'&&dispatched===1&&actual.model==='new'&&actual.output===2000&&actual.review&&actual.skill;
      await raceCore.close();
      const reopenedCore=await createAgentServer({dataDir:raceDataDir,implementationHashes:{'configuration-contract':'d'.repeat(64)},channels:[channel],providers:[provider],authorize:()=>true,resolveCredential:()=> 'fixture-secret',protocol:{async *stream(){throw new Error('recovery must not dispatch');}}});
      try {
        await reopenedCore.recover();
        const reopened=await reopenedCore.openSession({channel:channel.name,sessionId:'123e4567-e89b-42d3-a456-426614174004',principal});
        const duplicate=await reopened.submit({branchId:raceView.branchId,requestId:'admission-race',content:'changed duplicate'});
        const duplicateResult=await duplicate.wait(),reopenedConfig=await reopened.configuration();
        const duplicateUsage=await reopened.usage(),duplicateInput=stableInput(await reopened.findInput('admission-race'));
        admissionRace={deniedBeforeAcceptance,latestSelection,coldStable:duplicateResult.status==='completed'&&JSON.stringify(reopenedConfig.values)===JSON.stringify(configured.values)&&duplicateUsage.totals.attempts===acceptedUsage.totals.attempts&&JSON.stringify(duplicateInput)===JSON.stringify(acceptedInput)};
        if(racePayloads.length!==dispatched)throw new Error('duplicate admission-race input dispatched new work');
      } finally {await reopenedCore.close();}
    } finally {await raceCore.close();}
    const budgets={model:{status:modelResult.status,code:modelCode,withinLimit:modelBudgetCalls<=2,coldStable:modelColdStable},tool:{status:toolResult.status,code:toolCode,externalCalls,coldStable:toolColdStable}};
    const output={skillIds:(firstView.options as any).knowledge,privateHidden,invalidAtomic,payloads,queuedModelsFrozen,coldStable,statuses,budgets,admissionRace};
    if(JSON.stringify(payloads)!==JSON.stringify(expectedPayloads)||JSON.stringify(statuses)!==JSON.stringify(['completed','completed','completed'])||inputs.length!==3)throw new Error(`configuration fixture mismatch: ${JSON.stringify(output)}`);
    if(JSON.stringify(budgets)!==JSON.stringify({model:{status:'failed',code:'model-call-limit',withinLimit:true,coldStable:true},tool:{status:'failed',code:'tool-call-limit',externalCalls:0,coldStable:true}}))throw new Error(`configuration budget fixture mismatch: ${JSON.stringify(output)}`);
    if(JSON.stringify(admissionRace)!==JSON.stringify({deniedBeforeAcceptance:true,latestSelection:true,coldStable:true}))throw new Error(`configuration admission-race fixture mismatch: ${JSON.stringify(output)}`);
    process.stdout.write(JSON.stringify(output)+'\n');
  } finally {await core.close();await rm(dataDir,{recursive:true,force:true});}
}

main().catch(error=>{process.stderr.write(String(error)+'\n');process.exitCode=1;});
