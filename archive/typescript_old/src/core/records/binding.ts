import { ServiceError } from '../../util.js';
import { recordEntries } from './validation.js';
import type { Binding, Conversation, Init, Input, Request, ToolCall } from './records.js';

// Bindings pin the implementation snapshot an input was admitted under.
export function bindingFor(records:ReadonlyMap<string,unknown>,input?:Input):Binding|undefined {
  const original=records.get('init') as Init|undefined;if(!original)return;
  const id=input?.bindingId??(!input&&records.has('bindingHead')?records.get('bindingHead') as string:undefined);
  if(!id)return;
  return records.get(`binding:${id}`) as Binding|undefined;
}
export function initForInput(records:ReadonlyMap<string,unknown>,input?:Input):Init {
  const original=records.get('init') as Init,binding=bindingFor(records,input);
  return binding?{...original,implementationHash:binding.implementationHash,config:binding.config} as Init:original;
}
function inputForOwner(records:ReadonlyMap<string,unknown>,turnId?:string,submissionId?:string):Input|undefined {
  const init=records.get('init') as Init;
  if(init.kind!=='interactive')return records.get('input') as Input|undefined;
  const byTurn=turnId?recordEntries<Input>(records,`@input-turn:${turnId}`)[0]?.[1]:undefined;
  return byTurn??(submissionId?recordEntries<Input>(records,`@input-submission:${submissionId}`)[0]?.[1]:undefined);
}
export function inputForConversation(records:ReadonlyMap<string,unknown>,conversation:Conversation,turnId?:string):Input|undefined {
  return inputForOwner(records,turnId,conversation.ownerSubmissionId);
}
export function inputForCall(records:ReadonlyMap<string,unknown>,call:ToolCall):Input {
  const conversation=records.get(`conversation:${call.conversationKey}`) as Conversation|undefined;
  const input=inputForOwner(records,call.turnId,conversation?.ownerSubmissionId);
  if(!input)throw new ServiceError('corrupt-session',503);
  return input;
}
export function initForCall(records:ReadonlyMap<string,unknown>,call:ToolCall):Init {
  return initForInput(records,inputForCall(records,call));
}
export function requestInput(records:ReadonlyMap<string,unknown>,request:Request):Input|undefined {
  const conversation=records.get(`conversation:${request.owner?.conversationKey??request.owner?.key}`) as Conversation|undefined;
  const input=inputForOwner(records,request.owner?.turnId,conversation?.ownerSubmissionId);
  if(!input&&(records.get('init') as Init).kind==='interactive')throw new ServiceError('corrupt-session',503);
  return input;
}