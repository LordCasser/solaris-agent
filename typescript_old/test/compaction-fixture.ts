import type { TestContext } from 'node:test';
import { defineInteractiveChannel } from '../src/index.js';
import type { ServerOptions, Session } from '../src/index.js';
import { SUMMARY_INSTRUCTIONS } from '../src/core/context/compaction.js';
import { setup, provider, role } from './workflow-fixture.js';

export const summaryText='任务与约束\n保留原范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录\n当时的工作位置\n历史建议，不构成授权。';
export const isSummary=(payload:{messages:{content:string}[]})=>payload.messages[0].content===SUMMARY_INSTRUCTIONS;
export const longAnswer='historical answer '+ 'x'.repeat(3500);
export const compactChannel=()=>defineInteractiveChannel({name:'investigation',version:'1',conversation:{...role,context:{headroomTokens:0,keepRecentTokens:500}},limits:{timeoutMs:20_000}});
export const compactEndpoint={...provider,models:[{id:'text',contextTokens:5000,maxOutputTokens:1024}]};
export async function compactSetup(t:TestContext,options:Partial<ServerOptions>={}) {
  return setup(t,{channels:[compactChannel()],providers:[compactEndpoint],protocol:{async *stream(r){yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}},...options});
}
export async function seed(session:Session,count=4) {
  for(let index=0;index<count;index++) {
    const result=await(await session.submit({branchId:'main',requestId:`q${index}`,content:`question ${index}; keep this exact constraint`})).wait();
    if(result.status!=='completed')throw new Error(`Seed q${index} failed: ${JSON.stringify(result)}`);
  }
}
