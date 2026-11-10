import { emptyUsageFacts, indexUsage, type UsageFacts } from '../../usage.js';
import { randomUUID } from 'node:crypto';
import { timelinePoint, timelineIdle } from '../records/records.js';
import { open as openFile, mkdir, readFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { freeze, json, ServiceError, validRequest, validSession } from '../../util.js';
import { releaseRecordValidation } from '../records/validation.js';
import { RecordTree } from '../records/tree.js';
import { indexHistory } from '../context/history.js';
import { readArtifact } from './artifacts.js';
import { encodeResponseChanges, hydrateResponseChange } from './response-codec.js';
import type { BranchHead, SafePoint } from '../../types.js';

export type Change = { id: string; value: unknown };

const MAX_RECORD_BYTES = 1024 * 1024;
const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

function failure(code: string, status: number): ServiceError {
  return new ServiceError(code, status);
}

function corrupt(): ServiceError {
  return failure('corrupt-session', 503);
}

function storageFailure(): ServiceError {
  return failure('storage-failed', 503);
}

function validId(id: unknown): id is string {
  return typeof id === 'string' && VALID_ID.test(id) && id !== '.' && id !== '..';
}

function encodeChange(change: unknown): Change {
  if (!change || typeof change !== 'object' || Array.isArray(change)) throw failure('invalid-change', 400);
  const value = change as Record<string, unknown>;
  if (!validId(value.id) || !Object.hasOwn(value, 'value')) throw failure('invalid-change', 400);
  try {
    return { id: value.id, value: freeze(json(value.value)) };
  } catch {
    throw failure('invalid-json', 400);
  }
}

type Validate = (records:ReadonlyMap<string,unknown>,previous?:ReadonlyMap<string,unknown>,changes?:readonly Change[])=>void;

type Node={records:RecordTree<unknown>;parent?:string;branchId:string;seq:number;depth:number;ancestors:string[];points?:PointLink};
type PointLink={point:SafePoint;previous?:PointLink};
type Branch={branchId:string;head:string;frozen:boolean;seed?:string;createdSeq:number;records:RecordTree<unknown>};
type Rewind={operationId:string;pointId:string;expectedHead:BranchHead;branchId:string};
// The journal keeps the durable selection; whether a call created it is call-scoped and added by rewind().
export type StoredRewindReceipt={operationId:string;pointId:string;from:BranchHead;branch:BranchHead;commitSeq:number};
type Row={version:number;seq:number;changes:Change[];head?:string;branchId?:string;parent?:string;point?:SafePoint;rewind?:Rewind};
type State={usage:UsageFacts;records:ReadonlyMap<string,unknown>;version:RecordTree<unknown>;seq:number;nodes:RecordTree<Node>;branches:RecordTree<Branch>;receipts:RecordTree<StoredRewindReceipt>;inputHeads:RecordTree<string>;current?:BranchHead};
const empty=():State=>({usage:emptyUsageFacts(),records:new RecordTree(),version:new RecordTree(),seq:0,nodes:new RecordTree(),branches:new RecordTree(),receipts:new RecordTree(),inputHeads:new RecordTree()});
function forkRecords(records:RecordTree<unknown>):RecordTree<unknown>{
  const init=records.get('init') as {kind:string};
  if(init.kind!=='workflow')return records;
  let next=new RecordTree<unknown>().set('init',init);
  if(records.has('configuration'))next=next.set('configuration',records.get('configuration'));
  return next;
}
function apply(state:State,row:Row,validate?:Validate,create=false){
  if(row.version!==1||row.seq!==state.seq+1||!Array.isArray(row.changes))throw corrupt();
  if(row.rewind){
    const r=row.rewind,from=state.current;
    if(!r||typeof r!=='object'||Array.isArray(r)||!r.expectedHead||typeof r.expectedHead!=='object'||Object.keys(r.expectedHead).length!==2||!from||row.head!==undefined||row.point!==undefined||row.branchId!==from.branchId||row.parent!==from.head||!timelineIdle(state.records))throw corrupt();
    validRequest(r.operationId);validSession(r.pointId);validSession(r.branchId);
    const point=state.nodes.get(r.pointId);
    if(!from||row.changes.length||!point?.points||point.points.point.pointId!==r.pointId||state.receipts.has(r.operationId)||state.branches.has(r.branchId)||from.branchId!==r.expectedHead.branchId||from.head!==r.expectedHead.head)throw corrupt();
    const records=forkRecords(point.records),branch={branchId:r.branchId,head:r.pointId,frozen:false,seed:r.pointId,createdSeq:row.seq,records};
    indexHistory(point.records,records,[]);
    state.branches=state.branches.set(from.branchId,{...state.branches.get(from.branchId)!,frozen:true});state.branches=state.branches.set(r.branchId,branch);
    state.current=freeze({branchId:r.branchId,head:r.pointId});state.records=records;state.version=records;
    state.receipts=state.receipts.set(r.operationId,freeze({operationId:r.operationId,pointId:r.pointId,from,branch:state.current,commitSeq:row.seq}));
    state.seq=row.seq;return;
  }
  const init=row.changes.find(c=>c.id==='init')?.value as {kind?:string}|undefined;
  const timeline=state.current||init&&['interactive','workflow'].includes(init.kind!);
  if(timeline){
    if(!row.head||!validId(row.head)||state.nodes.has(row.head)||!row.branchId||row.parent!==state.current?.head||state.current&&row.branchId!==state.current.branchId)throw corrupt();
  }else if(row.head||row.branchId||row.parent||row.point)throw corrupt();
  const changed=new Set<string>(),replay=create?undefined:new Map(state.records);let version=state.version;
  for(const raw of row.changes){if(!raw||!validId(raw.id)||!Object.hasOwn(raw,'value')||changed.has(raw.id))throw corrupt();changed.add(raw.id);const value=create?raw.value:freeze(json(raw.value));version=version.set(raw.id,value);replay?.set(raw.id,value);}
  const records=replay??version;
  indexHistory(state.records,records,row.changes.map(change=>({id:change.id,value:records.get(change.id)})));
  validate?.(records,state.records,create?row.changes:undefined);
  indexHistory(records,version,[]);
  if(timeline){
    const head=row.head!,parent=state.current?.head,previous=parent?state.nodes.get(parent)?.points:undefined;
    const expected=timelinePoint(row.changes,state.records,records);
    if(create&&expected)row.point={...expected,pointId:head,branchId:row.branchId!,commitSeq:row.seq};
    if(!!row.point!==!!expected||row.point&&(row.point.pointId!==head||row.point.branchId!==row.branchId||row.point.commitSeq!==row.seq||row.point.kind!==expected!.kind||row.point.requestId!==expected!.requestId))throw corrupt();
    const ancestors:string[]=[];if(parent){ancestors.push(parent);for(let i=1;;i++){const ancestor=state.nodes.get(ancestors[i-1])?.ancestors[i-1];if(!ancestor)break;ancestors.push(ancestor);}}
    state.nodes=state.nodes.set(head,{records:version,parent,branchId:row.branchId!,seq:row.seq,depth:parent?state.nodes.get(parent)!.depth+1:0,ancestors,points:row.point?{point:freeze(row.point),previous}:previous});
    const old=state.branches.get(row.branchId!);state.branches=state.branches.set(row.branchId!,{...old,branchId:row.branchId!,head,frozen:false,createdSeq:old?.createdSeq??row.seq,records:version});state.current=freeze({branchId:row.branchId!,head});
    for(const {id,value} of row.changes)if(id==='input'||id.startsWith('input:')){const input=value as {requestId?:string};if(input.requestId)state.inputHeads=state.inputHeads.set(input.requestId,head);}
  }
  state.usage=indexUsage(state.usage,state.records,records,row.changes);
  state.records=records;state.version=version;state.seq=row.seq;
}
async function decodeLog(bytes:Buffer,directory:string,validate?:Validate){
  const completeBytes=bytes.lastIndexOf(0x0a)+1,state=empty();
  try{
    const text=new TextDecoder('utf-8',{fatal:true}).decode(bytes.subarray(0,completeBytes));
    if(text)for(const line of text.slice(0,-1).split('\n')){
      const row=JSON.parse(line) as Row;
      const changes=[];
      for(const change of row.changes)changes.push({...change,value:await hydrateResponseChange(directory,change.id,change.value,state.records,readArtifact)});
      apply(state,{...row,changes},validate);
    }
    validate?.(state.records);
  }
  catch{throw corrupt();}
  return {...state,completeBytes};
}

export class Journal {
  private state:State=empty();
  private handle?: FileHandle;
  private tail: Promise<void> = Promise.resolve();
  private isFaulted = false;
  private closed = false;
  private sealed = false;

  private constructor(private readonly file: string, private readonly validate?: Validate) {}

  static async open(file: string, validate?: Validate): Promise<Journal> {
    const journal = new Journal(file, validate);
    let bytes: Buffer;
    try { bytes = await readFile(file); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return journal;
      throw storageFailure();
    }
    const loaded = await decodeLog(bytes,dirname(file), validate);
    journal.state=loaded;
    return journal;
  }

  get records(): ReadonlyMap<string, unknown> { return this.state.records; }
  get seq(): number { return this.state.seq; }
  usageSnapshot(){return {facts:this.state.usage,commitSeq:this.state.seq};}
  get isClosed(){return this.closed;}
  seal():void{this.sealed=true;}
  get branch():BranchHead|undefined{return this.state.current;}
  get branches(){return this.state.branches as ReadonlyMap<string,Branch>;}
  receipt(operationId:string){return this.state.receipts.get(operationId);}
  at(head:string):ReadonlyMap<string,unknown>{const node=this.state.nodes.get(head);if(!node)throw new ServiceError('invalid-head',400);return node.records;}
  inputRecords(requestId:string):ReadonlyMap<string,unknown>|undefined{const head=this.state.inputHeads.get(requestId);return head?this.at(head):undefined;}
  inputHead(requestId:string){return this.state.inputHeads.get(requestId);}
  inputIds(){return this.state.inputHeads.keys();}
  points(branchId:string){const branch=this.state.branches.get(branchId);if(!branch)throw new ServiceError('branch-not-found',404);const result:SafePoint[]=[];for(let link=this.state.nodes.get(branch.head)?.points;link;link=link.previous)result.push(link.point);return result.reverse();}
  point(pointId:string){const node=this.state.nodes.get(pointId);return node?.points?.point.pointId===pointId?node.points.point:undefined;}
  branchSnapshot(branchId:string,until=this.seq,head?:string):{branch:BranchHead;records:ReadonlyMap<string,unknown>}{
    const b=this.state.branches.get(branchId);if(!b)throw new ServiceError('branch-not-found',404);
    if(until<b.createdSeq)throw new ServiceError('invalid-commit');
    let selected=head??b.head;const found=this.state.nodes.get(selected);if(!found)throw new ServiceError('invalid-head');let node:Node=found;
    if(head){let cursor=b.head,difference=this.state.nodes.get(cursor)!.depth-node.depth;if(difference<0||node.seq>until)throw new ServiceError('invalid-head');for(let bit=0;difference;bit++,difference=Math.floor(difference/2))if(difference%2)cursor=this.state.nodes.get(cursor)!.ancestors[bit];if(cursor!==head)throw new ServiceError('invalid-head');}
    if(node.seq>until){for(let i=node.ancestors.length-1;i>=0;i--){const ancestor:string|undefined=node.ancestors[i],candidate:Node|undefined=ancestor?this.state.nodes.get(ancestor):undefined;if(candidate&&candidate.seq>until){selected=ancestor;node=candidate;}}if(node.seq>until){if(!node.parent)throw new ServiceError('invalid-commit');selected=node.parent;node=this.state.nodes.get(selected)!;}}
    return {branch:{branchId,head:selected},records:!head&&until===this.seq?b.records:node.records};
  }
  get faulted(): boolean { return this.isFaulted; }

  private enqueue<T>(fn: () => Promise<T> | T): Promise<T> {
    const result = this.tail.then(fn);
    this.tail = result.then(() => undefined, () => undefined);
    return result;
  }

  async repairTail(): Promise<void> {
    return this.enqueue(async () => {
      if (this.closed||this.sealed) throw failure('session-closed', 503);
      if (this.isFaulted) throw storageFailure();
      if (this.handle) return;
      try {
        await mkdir(dirname(this.file), { recursive: true });
        const handle = await openFile(this.file, 'a+');
        this.handle = handle;
        const bytes = await readFile(this.file);
        const loaded = await decodeLog(bytes,dirname(this.file), this.validate);
        if (loaded.completeBytes !== bytes.length) await handle.truncate(loaded.completeBytes);
        this.state=loaded;
      } catch (error) {
        if (error instanceof ServiceError && error.code === 'corrupt-session') {
          await this.handle?.close().catch(() => undefined);
          this.handle = undefined;
          throw error;
        }
        this.isFaulted = true;
        await this.handle?.close().catch(() => undefined);
        this.handle = undefined;
        throw storageFailure();
      }
    });
  }

  async commit(make: (records: ReadonlyMap<string, unknown>) => Change[], options:{rewind?:Rewind}={}): Promise<number> {
    return this.enqueue(async () => {
      if (this.closed||this.sealed) throw failure('session-closed', 503);
      if (this.isFaulted) throw storageFailure();
      if (!this.handle) throw failure('session-paused', 503);

      let proposed: Change[];
      try {
        const result = make(this.state.version);
        if (!Array.isArray(result)) throw failure('invalid-change', 400);
        proposed = result.map(encodeChange);
      } catch (error) {
        throw error;
      }

      const ids = new Set<string>();
      if(proposed.length===0&&(!options.rewind||this.state.receipts.has(options.rewind.operationId)))return this.seq;
      for (const change of proposed) {
        if (ids.has(change.id)) throw failure('invalid-change', 400);
        ids.add(change.id);
      }

      const nextSeq=this.seq+1,init=proposed.find(c=>c.id==='init')?.value as {kind?:string}|undefined;
      const branchId=this.branch?.branchId??(init&&['interactive','workflow'].includes(init.kind!)?'main':undefined);
      const head=branchId&&!options.rewind?randomUUID():undefined;
      const row:Row={version:1,seq:nextSeq,changes:proposed,...(branchId?{branchId,...(head?{head}:{}),...(this.branch?{parent:this.branch.head}:{})}:{}),...(options.rewind?{rewind:options.rewind}:{})};
      // Prepare only newly copied index paths. Publication follows the complete write.
      const candidate:State={...this.state};
      apply(candidate,row,this.validate,true);
      const persisted={...row,changes:encodeResponseChanges(row.changes,this.state.records)};
      const bytes=Buffer.from(JSON.stringify(persisted)+'\n','utf8');
      if (bytes.length > MAX_RECORD_BYTES) throw failure('record-too-large', 413);

      try {
        let offset = 0;
        while (offset < bytes.length) {
          const { bytesWritten } = await this.handle.write(bytes, offset, bytes.length - offset, null);
          if (bytesWritten <= 0) throw new Error('write made no progress');
          offset += bytesWritten;
        }
      } catch {
        this.isFaulted = true;
        throw storageFailure();
      }

      const previous=this.state.records;
      this.state=candidate;
      releaseRecordValidation(previous);
      return nextSeq;
    });
  }

  async barrier<T>(fn: () => T): Promise<T> {
    return this.enqueue(fn);
  }

  async close(): Promise<void> {
    return this.enqueue(async () => {
      this.closed = true;
      const handle = this.handle;
      this.handle = undefined;
      if (!handle) return;
      try { await handle.close(); }
      catch {
        this.isFaulted = true;
        throw storageFailure();
      }
    });
  }
}
