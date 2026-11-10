import { RecordTree } from './core/records/tree.js';
import type { Attempt, Init, Input, Request } from './core/records/records.js';
import type { Change } from './core/storage/journal.js';
import type { SessionUsage, UsageOptions, UsageTotals } from './types.js';
import { ServiceError, usageFields } from './util.js';

// A derived index of physical facts: rewind never erases a consumed attempt.
// It shares original immutable records and contains no cumulative counters.
type InputScope=Pick<Input,'submissionId'|'requestId'|'turnId'|'delivery'>;
type InvestigationScope={conversationId:string;ancestors:readonly string[]};
type RequestScope={request:Request;submissionId:string;investigation?:InvestigationScope};
export type UsageFacts={inputs:RecordTree<InputScope>;requests:RecordTree<RequestScope>;attempts:RecordTree<Attempt>;investigations:RecordTree<InvestigationScope>};
export const emptyUsageFacts=():UsageFacts=>({inputs:new RecordTree(),requests:new RecordTree(),attempts:new RecordTree(),investigations:new RecordTree()});
export function indexUsage(previous:UsageFacts,before:ReadonlyMap<string,unknown>,records:ReadonlyMap<string,unknown>,changes:readonly Change[]):UsageFacts {
  let {inputs,requests,attempts,investigations}=previous;
  for(const change of changes) {
    const match=/^l:([^:]+):(.*)$/.exec(change.id),id=match?.[2]??change.id,prefix=match?`l:${match[1]}:`:'';
    if(id==='input'||id.startsWith('input:')) {
      const input=change.value as Input;
      const original=inputs.get(input.requestId);
      if(original&&original.submissionId!==input.submissionId)throw new ServiceError('corrupt-session',503);
      inputs=inputs.set(input.requestId,{submissionId:input.submissionId,requestId:input.requestId,...(input.turnId?{turnId:input.turnId}:{}),...(input.delivery?{delivery:input.delivery}:{})});
    }
    if(id==='request'||id.startsWith('request:')) {
      const request=records.get(change.id) as Request,prior=requests.get(request.requestRef);
      if(prior&&!before.has(change.id))throw new ServiceError('corrupt-session',503);
      const input=records.get(prefix+'input') as Input|undefined;
      const conversation=records.get(prefix+`conversation:${request.owner?.conversationKey??request.owner?.key}`) as {ownerSubmissionId:string}|undefined;
      const submissionId=prior?.submissionId??input?.submissionId??conversation?.ownerSubmissionId??(request.summaryFor?requests.get(request.summaryFor)?.submissionId:undefined)??'';
      const investigation=prior?.investigation??investigations.get(`${submissionId}/conversation:${request.purpose==='ask'?request.owner?.key:request.owner?.conversationKey}`);
      requests=requests.set(request.requestRef,{request,submissionId,...(investigation?{investigation}:{})});
    }
    if(id.startsWith('attempt:')) {const attempt=records.get(change.id) as Attempt;attempts=attempts.set(`${attempt.requestRef}/${attempt.number}`,attempt);}
    if(id.startsWith('conversation:')) {
      const conversation=change.value as {id:string;key:string;ownerSubmissionId?:string;parent?:{key:string;turnId:string}};
      if(conversation.ownerSubmissionId) {
        const key=`${conversation.ownerSubmissionId}/${id}`;
        if(!investigations.has(key)) {
          const parent=conversation.parent?investigations.get(`${conversation.ownerSubmissionId}/conversation:${conversation.parent.key}`):undefined;
          if(conversation.parent&&!parent)throw new ServiceError('corrupt-session',503);
          investigations=investigations.set(key,{conversationId:conversation.id,ancestors:parent?[...parent.ancestors,parent.conversationId]:[]});
        }
      }
    }
  }
  return {inputs,requests,attempts,investigations};
}
function sum(a:number,b:number):number {const result=a+b;if(!Number.isSafeInteger(result))throw new ServiceError('usage-overflow',503);return result;}
export function usageTotals(attempts:readonly Attempt[]):UsageTotals {
  const n=attempts.length,tokens={} as UsageTotals['tokens'];
  for(const field of usageFields) {
    let observed=0,reportedAttempts=0,finalAttempts=0;
    for(const attempt of attempts) {if(attempt.usage[field]!==undefined){observed=sum(observed,attempt.usage[field]!);reportedAttempts++;}if(attempt.finalFields.includes(field))finalAttempts++;}
    tokens[field]={observed:reportedAttempts||!n?observed:null,reportedAttempts,finalAttempts};
  }
  const incompleteAttempts=attempts.filter(attempt=>!attempt.finalFields.includes('input')||!attempt.finalFields.includes('output')).length;
  tokens.total=incompleteAttempts?null:sum(tokens.input.observed!,tokens.output.observed!);
  let eligibleAttempts=0,eligibleInputTokens=0,hitTokens=0;
  for(const attempt of attempts)if(attempt.finalFields.includes('input')&&attempt.finalFields.includes('cacheRead')){eligibleAttempts++;eligibleInputTokens=sum(eligibleInputTokens,attempt.usage.input!);hitTokens=sum(hitTokens,attempt.usage.cacheRead!);}
  return {attempts:n,incompleteAttempts,tokens,cache:{eligibleAttempts,eligibleInputTokens,hitTokens,hitRate:eligibleInputTokens?hitTokens/eligibleInputTokens:null,attemptCoverage:n?eligibleAttempts/n:null,inputCoverage:tokens.input.finalAttempts===n&&tokens.input.observed!>0?eligibleInputTokens/tokens.input.observed!:null,nonReadInputTokens:eligibleAttempts===n?eligibleInputTokens-hitTokens:null}};
}
export function validateUsageOptions(options:UsageOptions):void {
  if(!options||typeof options!=='object'||Array.isArray(options)||Object.keys(options).some(key=>!['requestId','investigationRef'].includes(key))||options.requestId!==undefined&&(typeof options.requestId!=='string'||!options.requestId)||options.investigationRef!==undefined&&(typeof options.investigationRef!=='string'||!options.investigationRef||options.requestId===undefined))throw new ServiceError('invalid-usage-scope');
}
export function projectUsage(facts:UsageFacts,init:Init,commitSeq:number,options:UsageOptions):SessionUsage {
  const input=options.requestId===undefined?undefined:facts.inputs.get(options.requestId);
  if(options.requestId!==undefined&&!input)throw new ServiceError('usage-scope-not-found',404);
  const investigation=options.investigationRef===undefined?undefined:facts.investigations.get(`${input!.submissionId}/${options.investigationRef}`);
  if(options.investigationRef!==undefined&&(!['workflow','loop'].includes(init.kind)||!investigation||investigation.ancestors.length!==0))throw new ServiceError('usage-scope-not-found',404);
  const scoped=(entry:RequestScope):boolean=> {
    const {request}=entry;
    if(request.purpose==='summary') {const source=facts.requests.get(request.summaryFor!);if(!source)throw new ServiceError('corrupt-session',503);return scoped(source);}
    if(!input)return true;
    if(init.kind==='interactive')return input.delivery==='included'&&(entry.submissionId===input.submissionId||!!input.turnId&&request.owner?.turnId===input.turnId);
    return entry.submissionId===input.submissionId&&(!investigation||entry.investigation?.conversationId===investigation.conversationId||entry.investigation?.ancestors.includes(investigation.conversationId)===true);
  };
  const selected=new Map<string,Request>();
  for(const [ref,entry] of facts.requests)if(scoped(entry))selected.set(ref,entry.request);
  const attempts:Attempt[]=[],byModel=new Map<string,Attempt[]>(),byPurpose=new Map<string,Attempt[]>();
  for(const attempt of facts.attempts.values()) {
    const request=facts.requests.get(attempt.requestRef)?.request;
    if(!request)throw new ServiceError('corrupt-session',503);
    if(!selected.has(attempt.requestRef))continue;
    attempts.push(attempt);
    for(const [map,key] of [[byModel,request.model],[byPurpose,request.purpose]] as const){const rows=map.get(key)??[];rows.push(attempt);map.set(key,rows);}
  }
  const sorted=(map:Map<string,Attempt[]>)=>[...map].sort(([a],[b])=>Buffer.compare(Buffer.from(a),Buffer.from(b)));
  return {scope:{channel:init.channel,sessionId:init.sessionId,...(options.requestId===undefined?{}:{requestId:options.requestId}),...(options.investigationRef===undefined?{}:{investigationRef:options.investigationRef})},snapshot:{commitSeq},totals:usageTotals(attempts),byModel:sorted(byModel).map(([model,rows])=>({model,usage:usageTotals(rows)})),byPurpose:sorted(byPurpose).map(([purpose,rows])=>({purpose,usage:usageTotals(rows)}))};
}
