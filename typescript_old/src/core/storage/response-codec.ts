import { createHash } from 'node:crypto';
import type { Artifact } from './artifacts.js';
import type { Change } from './journal.js';
import type { ModelResult, ModelToolCall } from '../../types.js';
import type { ToolCall } from '../records/records.js';
import { ServiceError, validRequest } from '../../util.js';
import { loopRecords } from '../execution/loop.js';

type RequestValue={requestRef:string;result?:ModelResult;resultBody?:Artifact;owner?:{conversationKey?:string;turnId?:string}};
type ConversationValue={id:string;key:string;ownerSubmissionId:string;turn:{id:string;terminal?:{status:string;text?:string;responseRef?:string}}};
type InputValue={submissionId:string;turnId?:string;terminal?:{status:string;output?:unknown;responseRef?:string}};
type TurnValue={id:string;inputRequestId?:string;terminal?:{status:string;text?:string;responseRef?:string}};
type ResponseContent={blocks:NonNullable<ModelResult['blocks']>;toolCalls?:ModelToolCall[]};

function corrupt():ServiceError{return new ServiceError('corrupt-session',503);}
function sha256(bytes:Buffer){return createHash('sha256').update(bytes).digest('hex');}
function same(a:unknown,b:unknown){return JSON.stringify(a)===JSON.stringify(b);}
function scoped(id:string,records:ReadonlyMap<string,unknown>){
  const match=/^l:([^:]+):(.*)$/.exec(id);
  return match?{id:match[2],records:loopRecords(records,match[1])}:{id,records};
}
function response(records:ReadonlyMap<string,unknown>,reference:unknown,expected:{conversationKey?:string;turnId?:string;submissionId?:string;historyId?:string}={}) {
  if(typeof reference!=='string')throw corrupt();
  try{validRequest(reference);}catch{throw corrupt();}
  const request=records.get(`request:${reference}`) as RequestValue|undefined;
  const owner=request?.owner;
  if(!request||request.requestRef!==reference||!request.result||!owner?.conversationKey||!owner.turnId||
    expected.conversationKey!==undefined&&owner.conversationKey!==expected.conversationKey||
    expected.turnId!==undefined&&owner.turnId!==expected.turnId)throw corrupt();
  const conversation=records.get(`conversation:${owner.conversationKey}`) as ConversationValue|undefined;
  if(!conversation||conversation.key!==owner.conversationKey||conversation.id!==expected.historyId&&expected.historyId!==undefined||
    conversation.ownerSubmissionId!==expected.submissionId&&expected.submissionId!==undefined)throw corrupt();
  return {request,result:request.result,conversation};
}
function content(result:ModelResult):ResponseContent {
  const blocks=result.blocks??[];
  return {blocks,...(result.toolCalls?.length?{toolCalls:result.toolCalls}:{})};
}
function artifactMatches(artifact:Artifact,bytes:Buffer) {
  if(!artifact||typeof artifact.ref!=='string'||!Number.isSafeInteger(artifact.bytes)||artifact.bytes!==bytes.length||artifact.sha256!==sha256(bytes))throw corrupt();
}
function validateCalls(value:unknown):value is ModelToolCall[] {
  return Array.isArray(value)&&value.length>0&&value.every(call=>!!call&&typeof call==='object'&&!Array.isArray(call)&&
    Object.keys(call).sort().join(',')==='arguments,id,name'&&typeof call.id==='string'&&!!call.id&&typeof call.name==='string'&&!!call.name&&typeof call.arguments==='string')&&
    new Set(value.map(call=>call.id)).size===value.length;
}
function callSource(records:ReadonlyMap<string,unknown>,call:ToolCall) {
  const {result}=response(records,call.responseRef,{conversationKey:call.conversationKey,turnId:call.turnId});
  const calls=result.toolCalls;
  if(!calls||!validateCalls(calls))throw corrupt();
  const matches=calls.filter(item=>item.id===call.providerCallId);
  if(matches.length!==1||matches[0]!.name!==call.name||matches[0]!.arguments!==call.rawArguments)throw corrupt();
  return matches[0]!;
}
function validateContent(value:unknown):ResponseContent {
  if(!value||typeof value!=='object'||Array.isArray(value))throw corrupt();
  const object=value as Record<string,unknown>;
  if(Object.keys(object).some(key=>key!=='blocks'&&key!=='toolCalls')||!Array.isArray(object.blocks))throw corrupt();
  if(object.toolCalls!==undefined&&!validateCalls(object.toolCalls))throw corrupt();
  return object as ResponseContent;
}

export function encodeResponseChanges(changes:readonly Change[],records:ReadonlyMap<string,unknown>):Change[] {
  return changes.map(({id:physicalId,value})=>{
    const {id,records:scope}=scoped(physicalId,records);
    const object=value&&typeof value==='object'&&!Array.isArray(value)?value as Record<string,unknown>:undefined;
    if(!object)return {id:physicalId,value};
    const requestId=id==='request'||id.startsWith('request:'),messageId=id.startsWith('message:'),callId=id.startsWith('call:');
    const terminal=(object.turn as {terminal?:{responseRef?:string}}|undefined)?.terminal??object.terminal as {responseRef?:string}|undefined;
    const responseChange=requestId?object.resultBody!==undefined:messageId?object.responseRef!==undefined:callId?object.responseRef!==undefined:id.startsWith('conversation:')||id.startsWith('input:')||id.startsWith('turn:')?terminal?.responseRef!==undefined:false;
    if(!responseChange)return {id:physicalId,value};
    const encoded={...(value as Record<string,unknown>)};
    if((id==='request'||id.startsWith('request:'))&&encoded.resultBody!==undefined) {
      const result=encoded.result as ModelResult|undefined;
      if(!result||typeof result.text!=='string')throw corrupt();
      const bytes=Buffer.from(JSON.stringify(content(result)),'utf8');artifactMatches(encoded.resultBody as Artifact,bytes);
      const compact={...result} as Record<string,unknown>;delete compact.text;delete compact.blocks;delete compact.toolCalls;
      encoded.result=compact;
    } else if((id==='request'||id.startsWith('request:'))&&encoded.result!==undefined) {
      const result=encoded.result as ModelResult;
      if(result.blocks?.length||result.toolCalls?.length)throw corrupt();
    } else if(id.startsWith('message:')&&encoded.responseRef!==undefined) {
      const {result}=response(scope,encoded.responseRef,{turnId:encoded.turnId as string|undefined,historyId:id.slice(8,id.lastIndexOf(':'))});
      const hasCalls=!!result.toolCalls?.length;
      if(encoded.role!=='assistant'||encoded.content!==result.text||!same(encoded.blocks,result.blocks)||
        hasCalls!==Object.hasOwn(encoded,'toolCalls')||hasCalls&&!same(encoded.toolCalls,result.toolCalls))throw corrupt();
      delete encoded.content;delete encoded.blocks;delete encoded.toolCalls;
    } else if(callId&&encoded.responseRef!==undefined) {
      const call=encoded as unknown as ToolCall;callSource(scope,call);
      if(typeof call.rawArguments!=='string')throw corrupt();
      if(call.preparedArtifact!==undefined) {
        if(call.prepared===undefined)throw corrupt();
        const bytes=Buffer.from(JSON.stringify(call.prepared),'utf8');artifactMatches(call.preparedArtifact,bytes);
        if(bytes.length<=8192)throw corrupt();
        delete encoded.prepared;
      } else if(call.prepared!==undefined&&Buffer.byteLength(JSON.stringify(call.prepared),'utf8')>8192)throw corrupt();
      delete encoded.rawArguments;
    } else if(id.startsWith('conversation:')) {
      const conversation=encoded as unknown as ConversationValue,terminal=conversation.turn?.terminal;
      if(terminal?.responseRef!==undefined) {
        const {result}=response(scope,terminal.responseRef,{conversationKey:conversation.key,turnId:conversation.turn.id,submissionId:conversation.ownerSubmissionId});
        if(conversation.key!=='main'||terminal.status!=='completed'||terminal.text!==result.text)throw corrupt();
        const nextTerminal={...terminal};delete nextTerminal.text;
        encoded.turn={...(encoded.turn as Record<string,unknown>),terminal:nextTerminal};
      }
    } else if(id.startsWith('input:')) {
      const input=encoded as unknown as InputValue,terminal=input.terminal;
      if(terminal?.responseRef!==undefined) {
        const {result}=response(scope,terminal.responseRef,{conversationKey:'main',turnId:input.turnId});
        if(terminal.status!=='completed'||terminal.output!==result.text)throw corrupt();
        const nextTerminal={...terminal};delete nextTerminal.output;
        encoded.terminal=nextTerminal;
      }
    } else if(id.startsWith('turn:')) {
      const turn=encoded as TurnValue,terminal=turn.terminal;
      if(terminal?.responseRef!==undefined) {
        const input=turn.inputRequestId?scope.get(`input:${turn.inputRequestId}`) as InputValue|undefined:undefined;
        if(!input)throw corrupt();
        const {result}=response(scope,terminal.responseRef,{conversationKey:'main',turnId:turn.id});
        if(terminal.status!=='completed'||terminal.text!==result.text||input.terminal?.responseRef!==terminal.responseRef)throw corrupt();
        const nextTerminal={...terminal};delete nextTerminal.text;
        encoded.terminal=nextTerminal;
      }
    }
    return {id:physicalId,value:encoded};
  });
}

export async function hydrateResponseChange(directory:string,id:string,value:unknown,records:ReadonlyMap<string,unknown>,loadArtifact:(directory:string,artifact:Artifact)=>Promise<Buffer>):Promise<unknown> {
  const {id:localId,records:scope}=scoped(id,records);id=localId;records=scope;
  const object=value&&typeof value==='object'&&!Array.isArray(value)?value as Record<string,unknown>:undefined;
  if(!object)return value;
  const requestId=id==='request'||id.startsWith('request:'),messageId=id.startsWith('message:'),callId=id.startsWith('call:');
  const terminal=(object.turn as {terminal?:{responseRef?:string}}|undefined)?.terminal??object.terminal as {responseRef?:string}|undefined;
  const responseChange=requestId?object.resultBody!==undefined||object.result!==undefined:messageId?object.responseRef!==undefined:callId?object.responseRef!==undefined:id.startsWith('conversation:')||id.startsWith('input:')||id.startsWith('turn:')?terminal?.responseRef!==undefined:false;
  if(!responseChange)return value;
  const hydrated={...(value as Record<string,unknown>)};
  if((id==='request'||id.startsWith('request:'))&&hydrated.resultBody!==undefined) {
    const artifact=hydrated.resultBody as Artifact;
    const result=hydrated.result as Record<string,unknown>|undefined;
    if(!result||Object.hasOwn(result,'text')||Object.hasOwn(result,'blocks')||Object.hasOwn(result,'toolCalls'))throw corrupt();
    const bytes=await loadArtifact(directory,artifact),saved=validateContent(JSON.parse(bytes.toString('utf8')));
    const text=saved.blocks.filter(block=>block.type==='text').map(block=>block.text).join('');
    hydrated.result={...result,text,...(saved.blocks.length?{blocks:saved.blocks}:{}),...(saved.toolCalls?{toolCalls:saved.toolCalls}:{})};
  } else if((id==='request'||id.startsWith('request:'))&&hydrated.result!==undefined) {
    const result=hydrated.result as Record<string,unknown>;
    if(typeof result.text!=='string'||Object.hasOwn(result,'blocks')&&Array.isArray(result.blocks)&&(result.blocks as unknown[]).length||Object.hasOwn(result,'toolCalls')&&Array.isArray(result.toolCalls)&&(result.toolCalls as unknown[]).length)throw corrupt();
  } else if(id.startsWith('message:')&&hydrated.responseRef!==undefined) {
    const {result,conversation}=response(records,hydrated.responseRef,{turnId:hydrated.turnId as string|undefined,historyId:id.slice(8,id.lastIndexOf(':'))});
    if(hydrated.role!=='assistant'||hydrated.content!==undefined||hydrated.blocks!==undefined||hydrated.toolCalls!==undefined||conversation.key!==(records.get(`request:${String(hydrated.responseRef)}`) as RequestValue).owner!.conversationKey)throw corrupt();
    hydrated.content=result.text;if(result.blocks)hydrated.blocks=result.blocks;else delete hydrated.blocks;
    if(result.toolCalls?.length)hydrated.toolCalls=result.toolCalls;else delete hydrated.toolCalls;
  } else if(callId&&hydrated.responseRef!==undefined) {
    if(Object.hasOwn(hydrated,'rawArguments'))throw corrupt();
    const call=hydrated as unknown as ToolCall;
    const {result}=response(records,call.responseRef,{conversationKey:call.conversationKey,turnId:call.turnId});
    if(!result.toolCalls||!validateCalls(result.toolCalls))throw corrupt();
    const matches=result.toolCalls.filter(item=>item.id===call.providerCallId);
    if(matches.length!==1||matches[0]!.name!==call.name)throw corrupt();
    call.rawArguments=matches[0]!.arguments;
    if(call.preparedArtifact!==undefined) {
      if(call.prepared!==undefined)throw corrupt();
      const bytes=await loadArtifact(directory,call.preparedArtifact);
      if(bytes.length<=8192)throw corrupt();
      call.prepared=JSON.parse(bytes.toString('utf8')) as ToolCall['prepared'];
    }
    if(call.prepared!==undefined&&Buffer.byteLength(JSON.stringify(call.prepared),'utf8')>8192&&!call.preparedArtifact)throw corrupt();
  } else if(id.startsWith('conversation:')) {
    const conversation=hydrated as unknown as ConversationValue,terminal=conversation.turn?.terminal;
    if(terminal?.responseRef!==undefined) {
      const {result}=response(records,terminal.responseRef,{conversationKey:conversation.key,turnId:conversation.turn.id,submissionId:conversation.ownerSubmissionId});
      if(conversation.key!=='main'||terminal.status!=='completed'||terminal.text!==undefined)throw corrupt();
      hydrated.turn={...(hydrated.turn as Record<string,unknown>),terminal:{...terminal,text:result.text}};
    }
  } else if(id.startsWith('input:')) {
    const input=hydrated as unknown as InputValue,terminal=input.terminal;
    if(terminal?.responseRef!==undefined) {
      const {result}=response(records,terminal.responseRef,{conversationKey:'main',turnId:input.turnId});
      if(terminal.status!=='completed'||terminal.output!==undefined)throw corrupt();
      hydrated.terminal={...terminal,output:result.text};
    }
  } else if(id.startsWith('turn:')) {
    const turn=hydrated as TurnValue,terminal=turn.terminal;
    if(terminal?.responseRef!==undefined) {
      const input=turn.inputRequestId?records.get(`input:${turn.inputRequestId}`) as InputValue|undefined:undefined;
      if(!input)throw corrupt();
      const {result}=response(records,terminal.responseRef,{conversationKey:'main',turnId:turn.id});
      if(terminal.status!=='completed'||terminal.text!==undefined||input.terminal?.responseRef!==terminal.responseRef)throw corrupt();
      hydrated.terminal={...terminal,text:result.text};
    }
  }
  return hydrated;
}
