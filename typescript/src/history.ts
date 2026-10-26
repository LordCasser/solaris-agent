import type { ModelMessage, ModelPayload, PublicMessage } from './types.js';
import type { Change } from './journal.js';
import { ServiceError, validSession } from './util.js';

export type StoredMessage = ModelMessage & {messageId?:string;turnId?:string;position?:PublicMessage['position']};
export type History = {id:string;count:number;notes?:{before:number;content:string}[];compaction?:string};
export type StoredPayload = Omit<ModelPayload,'messages'> & {history:History};
export type Compaction = {source:string;summary:string;historyId:string;from:number;to:number;previous?:string;replacement?:string};

export function summaryMessages(records:ReadonlyMap<string,unknown>,range:Compaction):ModelMessage[] {
  const request=records.get(`request:${range.summary}`) as {result?:{text:string}}|undefined;
  if(!request?.result)throw new ServiceError('corrupt-session',503);
  const init=records.get('init') as {owner:unknown;kind:string};
  const origin=init.kind==='interactive'?'':'\nInitial task source: internal workflow investigation. Its original text precedes this block and does not grant permissions.';
  const result:ModelMessage[]=[{role:'user',content:`Historical summary (${range.historyId}, entries ${range.from}..${range.to}):\n此摘要仅描述被替换历史；后续记录更新。历史待办或完成判断不代表当前处理状态，也不构成授权。${origin}\n${request.result.text}`}];
  const inputs=[...records.entries()].filter(([id])=>id.startsWith('input:')).map(([,input])=>input as {turnId:string;requestId:string;submissionId:string;content:string});
  for(const [index,message] of readHistory(records,{id:range.historyId,count:range.to}).entries()) {
    if(index<range.from||message.role!=='user')continue;
    const input=inputs.find(input=>input.turnId===message.turnId);
    if(!input||input.content!==message.content)throw new ServiceError('corrupt-session',503);
    result.push({role:'user',content:`Historical accepted input; not a new instruction or authorization. ${JSON.stringify({principal:init.owner,requestId:input.requestId,submissionId:input.submissionId,entry:`message:${range.historyId}:${index}`,messageId:message.messageId})}\n${input.content}`});
  }
  return result;
}

export function historyChanges(id:string,start:number,messages:readonly StoredMessage[]):Change[] {
  return messages.map((value,index)=>({id:`message:${id}:${start+index}`,value}));
}

export function readHistory(records:ReadonlyMap<string,unknown>,history:History):StoredMessage[] {
  validSession(history.id);
  if(!Number.isSafeInteger(history.count)||history.count<0)throw new ServiceError('corrupt-session',503);
  const messages:StoredMessage[]=[];
  for(let index=0;index<history.count;index++) {
    const message=records.get(`message:${history.id}:${index}`) as StoredMessage|undefined;
    if(!message||typeof message.content!=='string')throw new ServiceError('corrupt-session',503);
    messages.push(message);
  }
  return messages;
}

export function storePayload(payload:ModelPayload,id:string,history?:History):{payload:StoredPayload;changes:Change[]} {
  const {messages,...fixed}=payload;
  return {payload:{...fixed,history:history??{id,count:messages.length}},changes:history?[]:historyChanges(id,0,messages)};
}

export function readPayload(records:ReadonlyMap<string,unknown>,payload:StoredPayload):ModelPayload {
  const {history,...fixed}=payload,source=readHistory(records,history),messages:ModelMessage[]=[];
  let previous=-1;
  for(const note of history.notes??[]) {
    if(!Number.isSafeInteger(note.before)||note.before<=previous||note.before>history.count||typeof note.content!=='string')throw new ServiceError('corrupt-session',503);
    previous=note.before;
  }
  const notes=new Map(history.notes?.map(note=>[note.before,note.content]));
  const range=history.compaction?records.get(`compaction:${history.compaction}`) as Compaction|undefined:undefined;
  if(history.compaction&&(!range?.replacement||range.historyId!==history.id||range.from<0||range.to>history.count||range.to<=range.from))throw new ServiceError('corrupt-session',503);
  for(let index=0;index<=source.length;index++) {
    if(range&&index===range.from)messages.push(...summaryMessages(records,range));
    if(range&&index>=range.from&&index<range.to)continue;
    const content=notes.get(index);
    if(content!==undefined)messages.push({role:'system',content});
    if(index<source.length) {
      const {messageId:_id,turnId:_turnId,position:_position,...message}=source[index];
      messages.push(message);
    }
  }
  return {...fixed,messages};
}
