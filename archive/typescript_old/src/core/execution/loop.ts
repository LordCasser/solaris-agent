import { ServiceError } from '../../util.js';

// These records share the session journal; a round is an ordinary workflow input.
export type LoopSchedule = {
  first?:string; anchorAt?:number; nextAt?:number; active?:string;
  stoppedAt?:number; blocked?:string;
};
export const loopPrefix = (submissionId:string) => `l:${submissionId}:`;
export function loopInputs<T>(records:ReadonlyMap<string,unknown>):T[] {
  return [...records].filter(([id])=>/^l:[^:]+:input$/.test(id)).map(([,v])=>v as T);
}
export function loopRecords(records:ReadonlyMap<string,unknown>,submissionId?:string):ReadonlyMap<string,unknown> {
  const result=new Map<string,unknown>([['init',records.get('init')]]);
  if(submissionId) {
    const prefix=loopPrefix(submissionId);
    for(const [id,value] of records)if(id.startsWith(prefix))result.set(id.slice(prefix.length),value);
  }
  return result;
}
export function loopTime(anchor:number,interval:number,now:number,minimum:number,future:boolean):number {
  const offset=Math.floor((now-anchor)/interval)+(future?1:0);
  const at=Math.max(minimum,anchor+Math.max(0,offset)*interval);
  if(!Number.isSafeInteger(at)||!Number.isSafeInteger(at+interval))throw new ServiceError('loop-time-overflow');
  return at;
}
