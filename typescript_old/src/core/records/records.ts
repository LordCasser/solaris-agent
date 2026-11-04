import type { ConversationConfig, ConfigurationValues, Provider, GenerationChannel, Json, ModelResult, Principal, Usage, UsageField, SafePoint } from '../../types.js';
import { selectedConfiguration, type LockedConfiguration } from '../../definitions/configuration.js';
import { catalogModel } from '../../definitions/channels.js';
import type { Change } from '../storage/journal.js';
import type { ToolSpec } from '../../definitions/tools.js';
import type { Artifact } from '../storage/artifacts.js';
import { historyChanges, type StoredMessage, type StoredPayload } from '../context/history.js';
import { initForInput, requestInput } from './binding.js';
import { recordEntries } from './validation.js';
import { ServiceError } from '../../util.js';

type GenerationSnapshot = {
  name: string; version: string; instructions: string;
  configuration?:LockedConfiguration;
  knowledge: { source: string; text: string }[];
  generate: GenerationChannel['generate']; provider: Provider;
  limits: { timeoutMs: number; requestTimeoutMs: number; maxAttempts: number; headroomTokens: number };
};
export type ResolvedConversationConfig = ConversationConfig & { provider: Provider };
export type ConversationChannelSnapshot = Omit<GenerationSnapshot,'generate'|'provider'|'limits'> & {
  configurations: Record<string,ResolvedConversationConfig>; tools: ToolSpec[];
  delegation?:{targets:Record<string,string>;maxGeneration:number;maxChildren:number};
  limits: GenerationSnapshot['limits'] & { maxTransitions?: number; maxQueuedInputs?:number; maxModelCalls: number; maxToolCalls: number; maxToolAttempts: number; toolTimeoutMs: number; maxModelOutputBytes:number; maxArtifactBytes:number };
};
export type LoopSnapshot = ConversationChannelSnapshot & { intervalMs:number };
export type Snapshot = GenerationSnapshot | ConversationChannelSnapshot | LoopSnapshot;
export type Init = { sessionId: string; channel: string; owner: Principal; implementationHash: string; createdAt: number; metadata?:{[key:string]:Json} } &
  ({ kind: 'generation'; config: GenerationSnapshot } | { kind: 'workflow'; config: ConversationChannelSnapshot } | {kind:'interactive';config:ConversationChannelSnapshot} | {kind:'loop';config:LoopSnapshot});
export type Binding = {id:string;implementationHash:string;config:Snapshot;mainTools?:string[]};
export type Input = {
  submissionId: string; requestId: string; content: Json; parsed: Json; rendered?: string;
  bindingId?:string;
  configuration?:ConfigurationValues;
  acceptedAt: number; deadlineAt: number; branchId?:string; seedHead?:string;
  delivery?:'queued'|'included'|'discarded'; turnId?:string;
  source?:'external'|'schedule'; scheduledAt?:number;
  stop?: { status: 'failed' | 'cancelled'; code: string; details?:{[key:string]:Json} };
  terminal?: { status: 'completed'; output: Json; responseRef?:string } | { status: 'failed' | 'cancelled'|'discarded'; code: string; details?:{[key:string]:Json} };
  terminalAt?: number;
};
export type Request = { requestRef: string; model:string; payload: StoredPayload; estimatedInputTokens: number; result?: ModelResult; resultBody?:Artifact;
  askSources?:string[];
  messageId?:string;
  purpose:'answer'|'summary'|'ask';summaryFor?:string;attemptLimit?:number;compactionAttempted?:true;replaces?:string;replacedBy?:string;
  owner?: { key: string; revision: number; configurationKey: string; material: string; deadlineAt: number; conversationKey?: string; turnId?:string };
  stop?: { status: 'failed'|'cancelled'; code:string; details?:{[key:string]:Json} };
};
export type Attempt = { requestRef: string; number: number; recordedAt: number; usage: Usage; finalFields: UsageField[]; outcome?: 'result' | 'error'; code?: string; retryable?: boolean; retryAt?: number };
export type Workflow = { checkpoint: Json; progress: Json; revision: number; active?: { key: string; kind: 'request'|'conversation' }; candidate?: string };
export type Conversation = {
  id: string; key:string; configurationKey:string; ownerSubmissionId:string; revision:number; material:string; tools:string[];
  input: { submissionId:string; delivery:'included'; turnId:string; content:string };
  messageCount:number;
  materialSources?:string[];
  birthTools?:string[];
  parent?:{key:string;turnId:string;callRef:string;keyName:string};generation?:number;
  compaction?:string;
  turn: { id:string; inputRequestId?:string; deadlineAt:number; modelCalls:number; toolCalls:number; request?:string; batch?:string[]; tools?:string[];
    terminal?: { status:'completed'; text:string; responseRef?:string } | {status:'completed';callRef:string} | { status:'failed'|'cancelled'; code:string; details?:{[key:string]:Json} }; terminalAt?:number };
};
export type ToolCall = {
  callRef:string; conversationKey:string; turnId:string; responseRef:string; providerCallId:string; name:string; rawArguments:string;
  deadlineAt:number; attempts:number; prepared?:Json; preparedArtifact?:Artifact; evidence?: { data?:Json; artifact?:Artifact; isError:boolean };
  reason?:string; details?:{[key:string]:Json}; factStatus?:'succeeded'|'failed'|'not-executed'|'cancelled'|'unknown'; commitSeq?:number;startedAt?:number;
  message?:string; outcome?:'completed'|'failed'|'cancelled'; terminalAt?:number;
  targetKey?:string;askRef?:string;sourceCommit?:number;
};
export type SessionData = { init: Init; input?: Input; request?: Request; attempts: Attempt[]; workflow?:Workflow };
export type Inbox={senderKey:string;senderTurnId:string;targetKey:string;targetTurnId:string;sourceCallRefs:string[];consumed?:number;discarded?:true};
export const attemptsFor = (records:ReadonlyMap<string,unknown>,ref?:string) => recordEntries<Attempt>(records,`@attempt:${ref}`).map(([,v])=>v).sort((a,b)=>a.number-b.number);
export function sessionData(records: ReadonlyMap<string, unknown>): SessionData {
  const original=records.get('init') as Init,input=records.get(inputRecordId(records)) as Input|undefined;
  const bindingId=records.has('bindingHead')?records.get('bindingHead') as string:input?.bindingId;
  const binding=bindingId?records.get(`binding:${bindingId}`) as Binding|undefined:undefined;
  const init=binding?{...original,implementationHash:binding.implementationHash,config:binding.config} as Init:original;
  return { init, input, request: records.get('request') as Request | undefined,
    attempts: attemptsFor(records,(records.get('request') as Request|undefined)?.requestRef),workflow:records.get('workflow') as Workflow|undefined };
}
export function inputRecordId(records:ReadonlyMap<string,unknown>):string {
  if((records.get('init') as Init|undefined)?.kind==='interactive')return `input:${(records.get('conversation:main') as Conversation|undefined)?.turn?.inputRequestId??''}`;
  return 'input';
}
export function savedTurn(records:ReadonlyMap<string,unknown>,id:string):Conversation['turn']|undefined {
  const current=(records.get('conversation:main') as Conversation|undefined)?.turn;
  return current?.id===id?current:(records.get(`turn:${id}`) as Conversation['turn']|undefined)??recordEntries<Conversation>(records,'conversation:').find(([,c])=>c.turn?.id===id)?.[1].turn;
}
export function requestConfiguration(records:ReadonlyMap<string,unknown>,request:Request):Snapshot {
  const input=requestInput(records,request);
  const bound=initForInput(records,input);
  if(!bound.config.configuration)return bound.config;
  return selectedConfiguration(bound.config,input);
}
export function requestModel(records:ReadonlyMap<string,unknown>,request:Request):ResolvedConversationConfig {
  const config=requestConfiguration(records,request);
  return 'generate' in config?{...config.generate,provider:config.provider}:config.configurations[request.owner!.configurationKey];
}
export function contextBudget(model:ResolvedConversationConfig,limits:GenerationSnapshot['limits']) {
  const catalog=catalogModel(model.provider,model.model);
  const available=catalog.contextTokens-model.sampling.maxOutputTokens-(model.context?.headroomTokens??limits.headroomTokens);
  const recent=model.context?.keepRecentTokens??Math.floor(available*0.25);
  if(available<=0||recent<=0||recent>=available)throw new ServiceError('invalid-budget');
  return {available,recent};
}
export function conversationChanges(c:Conversation,messages:StoredMessage[]=[]):{id:string;value:unknown}[] {
  return [{id:`conversation:${c.key}`,value:{...c,messageCount:c.messageCount+messages.length}},...historyChanges(c.id,c.messageCount,messages)];
}
export const terminal = (input?: Input) => input?.terminal !== undefined;

// A safe point describes the same complete business batch on replay and on append.
export function timelinePoint(changes:readonly Change[],previous:ReadonlyMap<string,unknown>,records:ReadonlyMap<string,unknown>):Omit<SafePoint,'pointId'|'branchId'|'commitSeq'>|undefined {
  const init=records.get('init') as Init|undefined;if(!init)return;
  if(init.kind==='interactive'){
    if(!previous.has('init'))return {kind:'interactive-start'};
    const ended=changes.find(c=>c.id.startsWith('input:')&&(c.value as Input).terminal&&(c.value as Input).delivery==='included')?.value as Input|undefined;
    if(ended&&savedTurn(records,ended.turnId!)?.terminal&&!recordEntries<ToolCall>(records,'call:').some(([,call])=>call.turnId===ended.turnId&&!call.outcome))return {kind:'interactive-turn',requestId:ended.requestId};
  }
  if(init.kind==='workflow'){
    const next=changes.find(c=>c.id==='workflow')?.value as Workflow|undefined,prior=previous.get('workflow') as Workflow|undefined,input=sessionData(records).input;
    if(!input||!next||next.active||next.candidate!==undefined||prior&&next.revision<=prior.revision)return;
    if(recordEntries<Conversation>(records,'conversation:').some(([,c])=>!c.turn.terminal)||recordEntries<ToolCall>(records,'call:').some(([,call])=>!call.outcome)||recordEntries<Request>(records,'request:').some(([,request])=>!request.result&&!request.stop&&!request.replacedBy))return;
    return {kind:prior?'workflow-checkpoint':'workflow-start',requestId:input.requestId};
  }
}

export function timelineIdle(records:ReadonlyMap<string,unknown>):boolean {
  const d=sessionData(records);
  return (!d.input||!!d.input.terminal)&&!recordEntries<Input>(records,'input:').some(([,input])=>!input.terminal)&&!recordEntries<Conversation>(records,'conversation:').some(([,c])=>c.turn&&!c.turn.terminal)&&!recordEntries<ToolCall>(records,'call:').some(([,call])=>!call.outcome);
}