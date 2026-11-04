import { createHash } from 'node:crypto';
import type { ActivityConversation, ActivityRequest, BranchHead, ContentBlock, InputView, PublicMessage, SessionActivity, SessionPartial, SessionView, ToolActivityEvent, ToolFactValue } from '../../types.js';
import { sessionData, attemptsFor, type Attempt, type Conversation, type Input, type LoopSnapshot, type Request, type ToolCall } from '../records/records.js';
import { initForCall } from '../records/binding.js';
import { recordEntries } from '../records/validation.js';
import type { LoopSchedule } from '../execution/loop.js';
import type { StoredMessage } from '../context/history.js';
import { json, ServiceError } from '../../util.js';

// Projections are pure functions of stored records plus a runtime summary; they never authorize or notify.
export type ModelPartial = {requestRef:string;attempt:number;epoch:number;blocks:ContentBlock[];sequence:number;conversationId:string|null;turnId:string|null};
export type RuntimeSummary = {ready:boolean;blocked:string;epoch:number;activeRequests:ReadonlyMap<string,number>;activeToolCalls:ReadonlyMap<string,number>;modelPartials:ReadonlyMap<string,ModelPartial>};
const capabilities = { rewind:false, queue: false, steer: false, interrupt: false, textStream: false, manualCompact: false } as const;

export function publicMessage(message:StoredMessage):PublicMessage {
  return {messageId:message.messageId!,turnId:message.turnId!,position:message.position!,role:message.role as PublicMessage['role'],
    content:message.role==='tool'?'Tool response saved.':message.content,...(message.role==='assistant'&&message.blocks?{blocks:message.blocks}:{}),...(message.senderConversationId?{senderConversationId:message.senderConversationId}:{})};
}

export function inputView(input:Input,records:ReadonlyMap<string,unknown>,commitSeq:number,runtime:RuntimeSummary,historyHead:string|undefined):InputView {
  const { init, request, attempts, workflow } = sessionData(records);
  const status = input.terminal?.status ?? (input.stop ? 'working' : !runtime.ready ? 'blocked' : request||workflow||input.delivery==='included' ? 'working' : 'accepted');
  const phase = input.terminal ? status : input.stop ? 'stopping' : !runtime.ready ? runtime.blocked : input.delivery==='queued'?'queued':input.delivery==='included'?'conversation':workflow ? 'workflow' : request?.result ? 'validating' : attempts.length ? 'generating' : 'accepted';
  return json({ sessionId: init.sessionId, requestId: input.requestId, commitSeq, contentVersion: init.config.version,
    status, ...(input.branchId?{branchId:input.branchId,...(init.kind==='interactive'?{historyHead}:{})}:{}), cancelRequested: input.stop?.status === 'cancelled', progress: { phase, ...(workflow?{details:workflow.progress}:{}) },
    ...(input.delivery?{delivery:input.delivery,deadlineAt:input.deadlineAt,...(input.turnId?{turnId:input.turnId}:{})}:{}),
    ...(input.source?{source:input.source,scheduledAt:input.scheduledAt,deadlineAt:input.deadlineAt}:{}),
    ...(input.terminal?.status === 'completed' ? { output: input.terminal.output } : {}),
    ...(input.terminal && input.terminal.status !== 'completed' ? { error: { code: input.terminal.code, message: input.terminal.code, ...(input.terminal.details?{details:input.terminal.details}:{}) } } : {}) });
}

export function view(session:{records:ReadonlyMap<string,unknown>;commitSeq:number;loop:LoopSchedule|undefined;runtime:RuntimeSummary;branch:BranchHead|undefined;latestInput:InputView|undefined;queuedRequestIds:string[];implementation:{boundHash:string;availableHash:string|null;compatible:boolean}}):SessionView {
  const state=sessionData(session.records);
  const main=session.records.get('conversation:main') as Conversation|undefined;
  const interactive=state.init.kind==='interactive';
  const loop=session.loop,status:NonNullable<SessionView['loop']>['status']=loop?.stoppedAt!==undefined?(loop.active?'stopping':'stopped'):!session.runtime.ready||loop?.blocked?'blocked':loop?.active?'working':loop?.first?'waiting':'idle';
  return { sessionId: state.init.sessionId, channel: state.init.channel, kind: state.init.kind, commitSeq: session.commitSeq,...(state.init.metadata===undefined?{}:{metadata:json(state.init.metadata)}),implementation:session.implementation, ...(session.branch?{branch:session.branch}:{}), capabilities:{...capabilities,...(interactive||state.init.kind==='workflow'?{rewind:true}:{}),...(interactive?{queue:true,textStream:true}:{})},
    ...(loop?{loop:{status,intervalMs:(state.init.config as LoopSnapshot).intervalMs,...(status==='waiting'?{nextAt:loop.nextAt}:{}),...(status==='blocked'?{reason:loop.blocked??session.runtime.blocked}:{})}}:{}),
    ...(interactive?{conversationId:main!.id,...(main?.turn&&!main.turn.terminal?{activeTurnId:main.turn.id}:{}),queuedRequestIds:session.queuedRequestIds}:{}),
    active: !!state.input && state.input.terminal===undefined, cancelRequested: loop?loop.stoppedAt!==undefined:!!session.latestInput?.cancelRequested, ...(session.latestInput ? { latestInput:session.latestInput } : {}) };
}

export function activityProjection(conversationId:string|undefined,records:ReadonlyMap<string,unknown>,commitSeq:number,loop:LoopSchedule|undefined,runtime:RuntimeSummary):SessionActivity {
  const state=sessionData(records),conversations=recordEntries<Conversation>(records,'conversation:');
  const scoped=conversationId===undefined?conversations:conversations.filter(([,c])=>c.id===conversationId);
  if(conversationId!==undefined&&!scoped.length)throw new ServiceError('conversation-not-found',404);
  const conversationByKey=new Map(conversations.map(([,c])=>[c.key,c]));
  const requests:Request[]=[...(records.has('request')?[records.get('request') as Request]:[]),...recordEntries<Request>(records,'request:').map(([,r])=>r)];
  const inputsByTurn=new Map(recordEntries<Input>(records,'input:').filter(([,input])=>input.turnId).map(([,input])=>[input.turnId!,input]));
  const latestAttempts=new Map<string,Attempt>();
  const lastEventAtByConversation=new Map<string,number>();
  const recordTime=(key:string,value:number|undefined)=>{if(Number.isSafeInteger(value))lastEventAtByConversation.set(key,Math.max(lastEventAtByConversation.get(key)??0,value!));};
  const conversationKeyByTurn=new Map<string,string>();
  for(const request of requests) {
    const owner=request.owner;
    if(owner?.conversationKey&&owner.turnId)conversationKeyByTurn.set(owner.turnId,owner.conversationKey);
    const attempts=attemptsFor(records,request.requestRef),latest=attempts.at(-1);if(latest)latestAttempts.set(request.requestRef,latest);
    if(owner?.conversationKey)for(const attempt of attempts)recordTime(owner.conversationKey,attempt.recordedAt);
  }
  for(const [,call] of recordEntries<ToolCall>(records,'call:'))recordTime(call.conversationKey,call.terminalAt);
  for(const [,input] of recordEntries<Input>(records,'input:'))if(input.turnId){const owner=conversationKeyByTurn.get(input.turnId);if(owner){recordTime(owner,input.acceptedAt);recordTime(owner,input.terminalAt);}}
  const projected:ActivityConversation[]=scoped.map(([,c])=>{
    const terminal=c.turn?.terminal?.status;
    const status:ActivityConversation['status']=terminal??(!c.turn?'idle':!runtime.ready?'blocked':'working');
    const waiting=!!c.turn?.batch?.some(ref=>{const call=records.get(`call:${ref}`) as ToolCall|undefined;return call?.name==='conversation_observe'&&(call.prepared as {wait?:boolean}|undefined)?.wait;});
    const activity:ActivityConversation['activity']=status!=='working'?'idle':waiting?'waiting':c.turn?.batch?'tool':c.turn?.request?'model':'idle';
    const lastEventAt=Math.max(lastEventAtByConversation.get(c.key)??0,c.turn?.terminalAt??0)||null;
    const parent=c.parent?conversationByKey.get(c.parent.key):undefined;
    return {conversationId:c.id,parentConversationId:parent?.id??null,turnId:c.turn?.id??null,generation:c.generation??0,status,activity,
      modelCalls:c.turn?.modelCalls??0,toolCalls:c.turn?.toolCalls??0,lastEventAt};
  });
  const projectedRequests:ActivityRequest[]=[];
  for(const request of requests) {
    const conversation=request.owner?.conversationKey?conversationByKey.get(request.owner.conversationKey):undefined;
    if(conversationId!==undefined&&conversation?.id!==conversationId)continue;
    const key=records.has(`request:${request.requestRef}`)?`request:${request.requestRef}`:'request';
    const input=request.owner?.turnId?inputsByTurn.get(request.owner.turnId):undefined;
    const latest=latestAttempts.get(request.requestRef);
    const currentOwner=request.owner?.conversationKey?!!conversation&&conversation.turn?.id===request.owner.turnId&&conversation.turn.request===key:
      state.request?.requestRef===request.requestRef&&key==='request'||!!loop?.active&&state.input?.submissionId===loop.active;
    const activeRequest=runtime.ready&&runtime.activeRequests.get(request.requestRef)===runtime.epoch;
    const status:ActivityRequest['status']=request.result?'completed':request.stop?.status??input?.stop?.status??
      (latest?.outcome==='error'&&!latest.retryable?'failed':currentOwner&&activeRequest?'running':latest?'unknown':'pending');
    projectedRequests.push({requestRef:request.requestRef,purpose:request.purpose,status,conversationId:conversation?.id??null});
  }
  projectedRequests.sort((a,b)=>a.requestRef.localeCompare(b.requestRef));
  return {sessionId:state.init.sessionId,commitSeq,conversations:projected,requests:projectedRequests};
}

export function activityPartials(conversationId:string|undefined,runtime:RuntimeSummary):SessionPartial[] {
  return [...runtime.modelPartials.values()].filter(value=>runtime.ready&&value.epoch===runtime.epoch&&(conversationId===undefined||value.conversationId===conversationId))
    .map(value=>({requestRef:value.requestRef,attempt:value.attempt,conversationId:value.conversationId,turnId:value.turnId,blocks:value.blocks.map(block=>({...block}))}));
}

export function toolActivityEvents(conversationId:string|undefined,records:ReadonlyMap<string,unknown>,commitSeq:number,runtime:RuntimeSummary):ToolActivityEvent[] {
  const byKey=new Map(recordEntries<Conversation>(records,'conversation:').map(([,c])=>[c.key,c]));
  const result:ToolActivityEvent[]=[];
  for(const [,call] of recordEntries<ToolCall>(records,'call:')) {
    const conversation=byKey.get(call.conversationKey);if(!conversation||conversationId!==undefined&&conversation.id!==conversationId)continue;
    const status:ToolActivityEvent['status']=call.factStatus==='succeeded'?'completed':call.factStatus==='failed'?'failed':call.factStatus==='not-executed'?'not-executed':call.factStatus==='unknown'?'unknown':call.factStatus==='cancelled'?'cancelled':
      !call.outcome?(call.attempts?(runtime.ready&&runtime.activeToolCalls.get(call.callRef)===runtime.epoch?'running':'unknown'):'not-executed'):call.outcome==='completed'?'completed':call.outcome==='cancelled'?'cancelled':'failed';
    const startedAt=Number.isSafeInteger(call.startedAt)?call.startedAt!:null;
    result.push({type:'tool',sessionId:sessionData(records).init.sessionId,commitSeq,conversationId:conversation.id,turnId:call.turnId,callRef:call.callRef,name:call.name,status,startedAt,endedAt:call.terminalAt??null,argsDigest:typeof call.rawArguments==='string'?createHash('sha256').update(call.rawArguments,'utf8').digest('hex'):null});
  }
  return result;
}

export function valueReference(call:ToolCall,field:'arguments'|'evidence'):ToolFactValue {
  const artifact=field==='evidence'?call.evidence?.artifact:call.preparedArtifact;
  const bytes=artifact?undefined:Buffer.from(JSON.stringify(field==='arguments'?call.prepared:call.evidence!.data));
  return {ref:{callRef:call.callRef,field,bytes:artifact?.bytes??bytes!.length,sha256:artifact?.sha256??createHash('sha256').update(bytes!).digest('hex')}};
}

export function factValue(call:ToolCall,field:'arguments'|'evidence',records:ReadonlyMap<string,unknown>):ToolFactValue {
  const value=field==='arguments'?call.prepared:call.evidence?.data;
  if(field==='evidence'&&call.evidence?.artifact)return valueReference(call,field);
  const init=initForCall(records,call),limit=init.kind==='workflow'||init.kind==='interactive'?init.config.limits.maxModelOutputBytes:8192;
  return Buffer.byteLength(JSON.stringify(value))<=Math.min(8192,limit)?{value:value!}:valueReference(call,field);
}
