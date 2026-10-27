import { RecordTree } from './record-tree.js';
import type { Change } from './journal.js';

type Groups=RecordTree<RecordTree<unknown>>;
type Plan={units:RecordTree<readonly string[]>;reverse:RecordTree<RecordTree<boolean>>};
const groups=new WeakMap<ReadonlyMap<string,unknown>,Groups>();
const plans=new WeakMap<ReadonlyMap<string,unknown>,Plan>();
const observers=new WeakMap<ReadonlyMap<string,unknown>,(key:string)=>void>();
export const validationStats={units:0,reads:0,entries:0,reset(){this.units=0;this.reads=0;this.entries=0;}};
const prefix=(id:string)=>id.includes(':')?id.slice(0,id.indexOf(':')+1):id;
function memberships(id:string,value:unknown):string[]{const result=[prefix(id)],v=value as {requestRef?:string;conversationKey?:string;submissionId?:string;turnId?:string};if(id.startsWith('input:')){result.push(`@input-submission:${v.submissionId}`);if(v.turnId)result.push(`@input-turn:${v.turnId}`);}if(id.startsWith('l:')){const end=id.indexOf(':',2);result.push(`@loop:${id.slice(2,end)}`);if(id.slice(end+1)==='input')result.push('@loop-inputs');}if(id==='request'||id.startsWith('request:')){result.push(`@request:${v.requestRef}`);if(!(value as {owner?:{conversationKey?:string}}).owner?.conversationKey)result.push('@standaloneRequest');}if(id.startsWith('attempt:'))result.push(`@attempt:${v.requestRef}`);if(id.startsWith('call:'))result.push(`@call:${v.conversationKey}`);return result;}
function catalog(records:ReadonlyMap<string,unknown>):Groups {
  let result=groups.get(records);if(result)return result;
  result=new RecordTree();for(const [id,value] of records){for(const key of memberships(id,value))result=result.set(key,(result.get(key)??new RecordTree()).set(id,value));}groups.set(records,result);return result;
}
export function prepareRecordGroups(previous:ReadonlyMap<string,unknown>,records:ReadonlyMap<string,unknown>,changes:readonly Change[]){
  let next=catalog(previous);for(const {id,value} of changes){for(const key of memberships(id,previous.get(id)??value))if(!memberships(id,value).includes(key))next=next.set(key,next.get(key)!.delete(id));for(const key of memberships(id,value))next=next.set(key,(next.get(key)??new RecordTree()).set(id,value));}groups.set(records,next);
}
export function recordCount(records:ReadonlyMap<string,unknown>,key:string):number{observers.get(records)?.(`prefix:${key}`);return catalog(records).get(key)?.size??0;}
export function recordEntries<T>(records:ReadonlyMap<string,unknown>,key:string):[string,T][] {
  observers.get(records)?.(`prefix:${key}`);
  const values=catalog(records).get(key);const result=values?[...values] as [string,T][]:[];validationStats.entries+=result.length;return result;
}
export function validateUnits(records:ReadonlyMap<string,unknown>,previous:ReadonlyMap<string,unknown>|undefined,changes:readonly Change[]|undefined,names:()=>Iterable<string>,added:(id:string)=>Iterable<string>,run:(name:string,view:ReadonlyMap<string,unknown>)=>void,bind:(view:ReadonlyMap<string,unknown>)=>void){
  const prior=previous&&plans.get(previous);
  let units=prior?.units??new RecordTree<readonly string[]>(),reverse=prior?.reverse??new RecordTree<RecordTree<boolean>>();
  const pending=new Set<string>();
  if(!prior||!changes){for(const name of names())pending.add(name);}else{
    const invalidate=(key:string)=>{for(const [name,active] of reverse.get(key)??[])if(active)pending.add(name);};
    for(const change of changes){invalidate(`key:${change.id}`);if(!previous!.has(change.id))invalidate(`has:${change.id}`);for(const key of new Set([...memberships(change.id,change.value),...memberships(change.id,previous!.get(change.id)??change.value)]))invalidate(`prefix:${key}`);for(const name of added(change.id))if(!units.has(name))pending.add(name);}
    if(changes.some(change=>!previous!.has(change.id)))invalidate('size');
  }
  const removed=new Map<string,Set<string>>();
  for(const name of pending){
    const deps=new Set<string>();
    const view:ReadonlyMap<string,unknown>={
      get size(){deps.add('size');return records.size;},
      get(id){validationStats.reads++;deps.add(`key:${id}`);return records.get(id);},
      has(id){validationStats.reads++;deps.add(`has:${id}`);return records.has(id);},
      entries(){throw new Error('validation requires scoped record queries');},keys(){throw new Error('validation requires scoped record queries');},values(){throw new Error('validation requires scoped record queries');},[Symbol.iterator](){throw new Error('validation requires scoped record queries');},forEach(){throw new Error('validation requires scoped record queries');},
    };
    groups.set(view,catalog(records));observers.set(view,key=>deps.add(key));bind(view);validationStats.units++;run(name,view);
    const old=new Set(units.get(name));let changed=!units.has(name);
    for(const dep of old)if(!deps.has(dep)){const names=removed.get(dep)??new Set<string>();names.add(name);removed.set(dep,names);changed=true;}
    for(const dep of deps)if(!old.has(dep)){reverse=reverse.set(dep,(reverse.get(dep)??new RecordTree()).set(name,true));changed=true;}
    if(changed)units=units.set(name,[...deps]);
  }
  for(const [dep,names] of removed){
    let bucket=reverse.get(dep)!;
    if(names.size===bucket.size){reverse=reverse.delete(dep);continue;}
    for(const name of names)bucket=bucket.delete(name);
    reverse=reverse.set(dep,bucket);
  }
  plans.set(records,{units,reverse});
}
// Measurement only: cardinalities do not participate in validation decisions.
export function validationPlanStats(records:ReadonlyMap<string,unknown>){
  const plan=plans.get(records),dependencies=plan?[...plan.units.values()]:[];
  return {units:plan?.units.size??0,dependencyEdges:dependencies.reduce((sum,deps)=>sum+deps.length,0),maxUnitDependencies:Math.max(0,...dependencies.map(deps=>deps.length)),reverseMemberships:plan?[...plan.reverse.values()].reduce((sum,entries)=>sum+entries.size,0):0,reverseBuckets:plan?.reverse.size??0,catalogMemberships:[...catalog(records).values()].reduce((sum,entries)=>sum+entries.size,0)};
}
export function releaseRecordValidation(records:ReadonlyMap<string,unknown>){plans.delete(records);}
