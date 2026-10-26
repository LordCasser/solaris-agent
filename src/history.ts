import type { ModelMessage, ModelPayload, PublicMessage } from './types.js';
import type { Change } from './journal.js';
import { ServiceError, validSession } from './util.js';

export type StoredMessage = ModelMessage & {messageId?:string;turnId?:string;position?:PublicMessage['position']};
export type History = {id:string;count:number;notes?:{before:number;content:string}[]};
export type StoredPayload = Omit<ModelPayload,'messages'> & {history:History};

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
  for(let index=0;index<=source.length;index++) {
    const content=notes.get(index);
    if(content!==undefined)messages.push({role:'system',content});
    if(index<source.length) {
      const {messageId:_id,turnId:_turnId,position:_position,...message}=source[index];
      messages.push(message);
    }
  }
  return {...fixed,messages};
}
