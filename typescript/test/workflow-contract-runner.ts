import { mkdtemp,rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { createAgentServer,defineTool,defineWorkflowChannel } from '../src/index.js';
import type { ModelResult,Json,ToolFactsPage,WorkflowInvestigation,ToolResult } from '../src/index.js';

let stdin='';for await(const chunk of process.stdin)stdin+=chunk;
const input=JSON.parse(stdin) as {endSchema:Record<string,Json>|null;limits?:Record<string,number>;modelTools?:string[];denyEnd?:boolean;responses:ModelResult[];toolResult:ToolResult;toolThrows?:boolean};
const correctionHistories:{role:string;content:string}[][]=[];
let modelCalls=0,toolExecutions=0,endDeclared=true,child:WorkflowInvestigation|undefined,ref:string|undefined;
const directory=await mkdtemp(join(tmpdir(),'solaris-contract-'));
const owner={namespace:'fixture',id:'owner',scope:'team'};
const role={model:{endpoint:'fixture',modelId:'model'},instructions:'Investigate.',sampling:{maxOutputTokens:256},tools:['lookup'],modelTools:input.modelTools??['lookup'],...(input.endSchema?{end:input.endSchema}:{})};
const channel=defineWorkflowChannel({name:'fixture',version:'1',tools:['lookup'],...(input.limits?{limits:input.limits}:{}),readOutput:text=>JSON.parse(text) as Json,execute:{roles:{worker:role},initial:()=>null,async advance(_,ctx){
  child=await ctx.investigate('step','worker','material');ref=child.ref;
  if(child.status==='completed')await ctx.finish(JSON.stringify('value' in child.candidate?child.candidate.value:null));
}}});
const options={dataDir:directory,implementationHash:'a'.repeat(64),channels:[channel],endpoints:[{id:'fixture',type:'chat-completions' as const,baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer' as const,credentialRef:'fixture'},models:[{id:'model',contextTokens:16000,maxOutputTokens:1000}]}],
  tools:[defineTool({name:'lookup',description:'Read evidence.',parameters:{type:'object',properties:{query:{type:'string'}},required:['query'],additionalProperties:false},parseArguments:value=>value as {query:string},execute:()=>{toolExecutions++;if(input.toolThrows)throw new Error('connection lost');return input.toolResult;}})],
  authorize:(access:{action:string;tool?:{name:string}})=>!(input.denyEnd&&access.action==='tool'&&access.tool?.name==='end'),resolveCredential:()=> 'fixture',
  protocol:{async *stream(request:any){correctionHistories.push(request.payload.messages.filter((message:any)=>message.role==='assistant'&&!message.toolCalls?.length&&message.content.trim()||message.role==='system'&&message.content.startsWith('Runtime feedback:')).map(({role,content}:any)=>({role,content})));const response=input.responses[modelCalls++];const end=request.payload.tools?.find((tool:any)=>tool.name==='end');endDeclared&&=JSON.stringify(end?.parameters)===JSON.stringify(input.endSchema)&&request.payload.messages.some((message:any)=>message.role==='system'&&message.content.includes('must call end'));if(!response)throw new Error('unexpected sample');yield {type:'result' as const,...response};}}};
try {
  const server=await createAgentServer(options);const id=randomUUID();const session=await server.createSession({channel:'fixture',sessionId:id,principal:owner});const result=await(await session.submit({branchId:'main',requestId:'fixture',content:'material'})).wait();
  const beforeReads=modelCalls;
  const facts:ToolFactsPage=ref?await session.toolFacts({requestId:'fixture',investigationRef:ref}):{items:[],untilCommit:0};
  const matches=result.status==='completed'&&child?.status==='completed'&&facts.items.some(fact=>fact.name==='end'&&fact.outcome==='succeeded'&&fact.callRef===(child as Extract<WorkflowInvestigation,{status:'completed'}>).callRef);
  await server.close();const reopened=await createAgentServer(options);let reopenStable=true;
  try {const handle=await reopened.openSession({channel:'fixture',sessionId:id,principal:owner});if(ref)reopenStable=JSON.stringify(await handle.toolFacts({requestId:'fixture',investigationRef:ref,untilCommit:facts.untilCommit}))===JSON.stringify(facts);}finally {await reopened.close();}
  process.stdout.write(JSON.stringify({status:result.status,...(result.status==='completed'?{candidate:result.output}:{code:result.code}),modelCalls,toolExecutions,correctionHistories,facts:facts.items.map(({name,outcome,code})=>({name,outcome,code:code??null})),endDeclared:modelCalls?endDeclared:false,candidateMatchesEnd:!!matches,reopenStable,readModelCalls:modelCalls-beforeReads}));
}finally {await rm(directory,{recursive:true,force:true});}
