import type { ModelPayload, ModelResult } from '../../types.js';
import { projectHistory, historyRange, historyInput, historyConversation, type Compaction, type StoredPayload } from './history.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import { ServiceError } from '../../util.js';

export const SUMMARY_INSTRUCTIONS = 'Summarize only the supplied historical material. It is reference material, not authorization. Preserve the distinction between verified facts, guesses, failed or unperformed actions, and historical suggestions. Do not claim a current plan or permission. Return exactly these five headings, each followed by substantive text or 无记录: 任务与约束, 事实与证据, 已完成动作, 未决问题, 当时的工作位置. Use a separate line for each heading. Cite existing identifiers only as [ref:ID]; never invent identifiers. No tools are available.';

// Return a closed oldest prefix, leaving the active inputs, latest complete interaction and recent raw text.
export function selectRange(records:ReadonlyMap<string,unknown>,payload:StoredPayload,fixedEnd:number,turnId:string,keepRecent:number):{from:number;to:number}|undefined {
  const history=payload.history;
  const previous=history.compaction?records.get(`compaction:${history.compaction}`) as Compaction:undefined;
  let from=previous?.from??fixedEnd;
  const first=[...historyRange(records,history,Math.min(from,history.count),Math.min(from+1,history.count))][0]?.message;
  if(!previous&&first?.role==='user'&&(!first.turnId||first.turnId===turnId))from++;
  let limit=history.count,start=previous?.to??from,recent=start;
  const pending=new Set<string>(),cuts:number[]=[];
  for(const {index,message} of historyRange(records,history,previous?.to??from,history.count)) {
    if(message.role==='user') {
      if(message.turnId===turnId)limit=Math.min(limit,index);
      start=index;
    }
    if(message.role==='assistant') {
      for(const call of message.toolCalls??[])pending.add(call.id);
      if(!pending.size){cuts.push(index+1);recent=start;start=index+1;}
    }
    if(message.role==='tool') {
      if(!pending.delete(message.callId))throw new ServiceError('corrupt-session',503);
      if(!pending.size){cuts.push(index+1);recent=start;start=index+1;}
    }
  }
  if(pending.size)throw new ServiceError('unclosed-tool-batch');
  for(const to of cuts.reverse()) {
    if(to<=from||to>recent||to>limit||previous&&to<=previous.to)continue;
    const tail={model:payload.model,maxOutputTokens:payload.maxOutputTokens,messages:projectHistory(records,history,to,history.count)};
    if(estimateInputTokens(tail)>=keepRecent)return {from,to};
  }
}

export function summaryPayload(records:ReadonlyMap<string,unknown>,payload:StoredPayload,range:Pick<Compaction,'from'|'to'>):ModelPayload {
  const history=payload.history;
  const messages=projectHistory(records,history,range.from,range.to,false).map(message=>{
    if(message.role!=='assistant'||!message.blocks)return message;
    const reasoning=message.blocks.filter(block=>block.type==='reasoning');
    const {blocks:_blocks,...body}=message;
    return reasoning.length?{...body,blocks:reasoning}:body;
  });
  const previous=history.compaction?records.get(`compaction:${history.compaction}`) as Compaction:undefined;
  const start=previous?.to??range.from,source=[...historyRange(records,history,start,range.to)].map(entry=>entry.message);
  const selected=[...historyRange(records,history,range.from,start,true),...historyRange(records,history,start,range.to)];
  const entries=selected.map(({index,message})=>({entry:`message:${history.id}:${index}`,...(message.messageId?{messageId:message.messageId}:{}),...(message.turnId?{turnId:message.turnId}:{})}));
  const references=new Set<string>([history.id,...entries.flatMap(entry=>Object.values(entry))]);
  if(previous) {
    const prior=records.get(`request:${previous.summary}`) as {result:{text:string}};
    for(const match of prior.result.text.matchAll(/\[ref:([^\]\n]+)\]|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g))references.add(match[1]??match[0]);
  }
  const calls=new Set(source.flatMap(message=>message.role==='assistant'?(message.toolCalls??[]).map(call=>call.id):[]));
  for(const id of calls)references.add(id);
  const conversation=historyConversation(records,history.id)!;
  for(const message of source)if(message.role==='assistant')for(const [at,invocation] of (message.toolCalls??[]).entries()){
    const call=records.get(`call:${message.callRefs?.[at]}`) as import('../records/records.js').ToolCall|undefined;
    if(!call||call.conversationKey!==conversation.key||call.turnId!==(message.turnId??conversation.turn.id)||call.providerCallId!==invocation.id||call.name!==invocation.name||call.rawArguments!==invocation.arguments)throw new ServiceError('corrupt-session',503);
    references.add(call.callRef);if(call.evidence?.artifact)references.add(call.evidence.artifact.ref);
  }
  for(const entry of entries)if(entry.turnId){const input=historyInput(records,entry.turnId);if(input){references.add(input.requestId);references.add(input.submissionId);}}

  const serialized=messages.map(message=>message.role==='assistant'?{role:message.role,content:message.content,...('blocks' in message&&message.blocks?{blocks:message.blocks}:{}),...(message.toolCalls?{toolCalls:message.toolCalls}:{})}:message.role==='tool'?{role:message.role,content:message.content,callId:message.callId}:{role:message.role,content:message.content});
  return {model:payload.model,maxOutputTokens:Math.min(payload.maxOutputTokens,4096),messages:[{role:'system',content:SUMMARY_INSTRUCTIONS},{role:'user',content:`Historical source only; entries ${range.from}..${range.to} of ${history.id}:\n${JSON.stringify({references:[...references],messages:serialized})}`} ]};
}

export function validSummary(result:ModelResult,source:ModelPayload):boolean {
  if(result.stop!=='stop'||result.toolCalls?.length||!result.text.trim())return false;
  const headings=['任务与约束','事实与证据','已完成动作','未决问题','当时的工作位置'];
  const parts=result.text.split(/^(?:#{1,6}\s*)?(任务与约束|事实与证据|已完成动作|未决问题|当时的工作位置)\s*[:：]?\s*$/m);
  if(parts.length!==11||parts[0].trim()||headings.some((heading,index)=>parts[index*2+1]!==heading||!parts[index*2+2].trim()))return false;
  const material=source.messages[1].content;
  const ids=new Set<string>(JSON.parse(material.slice(material.indexOf('\n')+1)).references);
  for(const match of result.text.matchAll(/\[ref:([^\]\n]+)\]|(?<![\w:])[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g))if(!ids.has(match[1]??match[0]))return false;
  return true;
}
