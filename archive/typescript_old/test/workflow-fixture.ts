import { defineWorkflowChannel, defineTool } from '../src/index.js';
import { AgentRuntime } from '../src/core.js';
import { Journal } from '../src/core/storage/journal.js';
import { validateSessionRecords } from '../src/core/records/validation.js';
import type { ServerOptions, Provider, ProviderProtocol, Json, WorkflowContext, ToolConfig } from '../src/index.js';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { TestContext } from 'node:test';

export const owner={namespace:'test',id:'alice',scope:'team'};
export const provider:Provider={id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'text',contextTokens:16_384,maxOutputTokens:1024}]};
export const role={model:'model/text',instructions:'Investigate only the supplied case.',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
export type Checkpoint={phase:'investigate'|'report';conclusion:string};
export function workflow(options:{tools?:string[];limits?:Record<string,number>;beforeAdopt?:(ctx:WorkflowContext<string,Checkpoint>)=>Promise<void>;report?:(ctx:WorkflowContext<string,Checkpoint>)=>Promise<void>}={}) {
  const tools=options.tools??['query'];
  return defineWorkflowChannel<string,{report:string},Checkpoint>({
    name:'investigation',version:'1',instructions:'Keep conclusions tied to evidence.',tools,
    limits:{timeoutMs:20_000,toolTimeoutMs:10_000,...options.limits},
    readOutput:text=>{if(!text.trim())throw new Error('empty');return {report:text};},
    execute:{configurations:{investigator:{...role,tools},reporter:role},
      initial:()=>({phase:'investigate',conclusion:''}),
      progress:c=>({total:2,completed:c.phase==='report'?1:0,...(c.phase==='report'?{conclusion:c.conclusion}:{})}),
      async advance(c,ctx) {
        if(c.phase==='investigate') {
          const result=await ctx.investigate('evidence.1','investigator',ctx.input);
          if(result.status==='working')return;
          if(!('value' in result.candidate?(result.candidate.value as {text:string}).text:'').trim())throw new Error('invalid conclusion');
          await options.beforeAdopt?.(ctx);
          await ctx.save({phase:'report',conclusion:('value' in result.candidate?(result.candidate.value as {text:string}).text:'')});
        } else {
          await options.report?.(ctx);
          const result=await ctx.request('report.1','reporter',c.conclusion);
          if(result.status==='working')return;
          await ctx.finish(result.text);
        }
      },
    },
  });
}
export const query=():ToolConfig<{caseId:string},Json>=>({name:'query',description:'Read case evidence.',parameters:{type:'object',properties:{caseId:{type:'string'}},required:['caseId'],additionalProperties:false},sources:['cases'],parseArguments:v=>v as {caseId:string},execute:()=>({data:{finding:'observed'}})});
export const protocol:ProviderProtocol={async *stream(request) {
  const p=request.payload;
  if(!p.tools?.length){yield {type:'result',text:'validated report',stop:'stop'};return;}
  if(p.messages.some(m=>m.role==='tool')){yield endResult('evidence-based conclusion');return;}
  yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'tool1',name:'query',arguments:'{"caseId":"42"}'}]};
}};
export async function setup(t:TestContext,options:Partial<ServerOptions>={}) {
  const dataDir=options.dataDir??await mkdtemp(join(tmpdir(),'solaris-workflow-'));
  const channels=options.channels??[workflow()];
  const defaults:ServerOptions={dataDir,channels,providers:[provider],registeredTools:[defineTool(query())],implementationHashes:options.implementationHashes??Object.fromEntries(channels.map(channel=>[channel.name,'a'.repeat(64)])),authorize:()=>true,resolveCredential:()=> 'test-secret',protocol,...options};
  const servers:AgentRuntime[]=[];
  const open=async(extra:Partial<ServerOptions>={})=>{const merged={...defaults,...extra};merged.implementationHashes=extra.implementationHashes??defaults.implementationHashes??Object.fromEntries(merged.channels.map(channel=>[channel.name,'a'.repeat(64)]));const core=await AgentRuntime.create(merged);servers.push(core);return core;};
  const core=await open();
  t.after(async()=>{for(const server of servers)await server.close();await rm(dataDir,{recursive:true,force:true});});
  const create=()=>core.createSession({channel:'investigation',sessionId:randomUUID(),principal:owner});
  const records=async(id:string)=>readRecords(dataDir,id);
  return {core,open,create,dataDir,records};
}
export async function readRecords(dataDir:string,id:string):Promise<Map<string,any>> {
  const journal=await Journal.open(join(dataDir,'investigation','sessions',id,'main.jsonl'),validateSessionRecords);
  const records=new Map(journal.records);await journal.close();return records;
}
export const values=(records:Map<string,any>,prefix:string)=>[...records].filter(([key])=>key.startsWith(prefix)).map(([,value])=>value);
export function deferred(){let resolve!:(value?:void)=>void;const promise=new Promise<void>(r=>resolve=r);return {promise,resolve};}
export async function until(test:()=>boolean|Promise<boolean>){for(let i=0;i<400;i++){if(await test())return;await delay(5);}throw new Error('Condition timed out');}

export function endResult(text:string) {return {type:'result' as const,text:'',stop:'tools' as const,toolCalls:[{id:'end-call',name:'end',arguments:JSON.stringify({text})}]};}
