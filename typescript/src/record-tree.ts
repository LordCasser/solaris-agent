// Immutable ordered record index. Values stay in their original committed records.
type Node<V>={key:string;value:V;left?:Node<V>;right?:Node<V>;height:number;size:number};
const height=<V>(n?:Node<V>)=>n?.height??0;
const size=<V>(n?:Node<V>)=>n?.size??0;
function node<V>(key:string,value:V,left?:Node<V>,right?:Node<V>):Node<V>{recordTreeStats.allocated++;return {key,value,left,right,height:1+Math.max(height(left),height(right)),size:1+size(left)+size(right)};}
function left<V>(n:Node<V>):Node<V>{const r=n.right!;return node(r.key,r.value,node(n.key,n.value,n.left,r.left),r.right);}
function right<V>(n:Node<V>):Node<V>{const l=n.left!;return node(l.key,l.value,l.left,node(n.key,n.value,l.right,n.right));}
function put<V>(n:Node<V>|undefined,key:string,value:V):Node<V>{
  if(!n)return node(key,value);
  if(key===n.key)return value===n.value?n:node(key,value,n.left,n.right);
  let next=key<n.key?node(n.key,n.value,put(n.left,key,value),n.right):node(n.key,n.value,n.left,put(n.right,key,value));
  if(height(next.left)-height(next.right)>1){if(key>next.left!.key)next=node(next.key,next.value,left(next.left!),next.right);return right(next);}
  if(height(next.right)-height(next.left)>1){if(key<next.right!.key)next=node(next.key,next.value,next.left,right(next.right!));return left(next);}
  return next;
}
type Order={previous?:Order;keys:readonly string[]};
export const recordTreeStats={nodes:0,allocated:0,entries:0,reset(){this.nodes=0;this.allocated=0;this.entries=0;}};
export class RecordTree<V> implements ReadonlyMap<string,V>{
  constructor(private readonly root?:Node<V>,private readonly order?:Order){}
  set(key:string,value:V):RecordTree<V>{
    const order=this.has(key)?this.order:!this.order||this.order.keys.length===32?{previous:this.order,keys:[key]}:{previous:this.order.previous,keys:[...this.order.keys,key]};
    return new RecordTree(put(this.root,key,value),order);
  }
  delete(key:string):RecordTree<V>{
    if(!this.has(key))return this;
    let next=new RecordTree<V>();for(const [id,value] of this)if(id!==key)next=next.set(id,value);return next;
  }
  get size(){return size(this.root);}
  get(key:string):V|undefined{let n=this.root;while(n){recordTreeStats.nodes++;if(key===n.key)return n.value;n=key<n.key?n.left:n.right;}return undefined;}
  has(key:string){let n=this.root;while(n){recordTreeStats.nodes++;if(key===n.key)return true;n=key<n.key?n.left:n.right;}return false;}
  *entries():Generator<[string,V]>{const blocks:Order[]=[];for(let block=this.order;block;block=block.previous)blocks.push(block);for(let i=blocks.length-1;i>=0;i--)for(const key of blocks[i].keys){recordTreeStats.entries++;yield [key,this.get(key)!];}}
  *keys():Generator<string,undefined>{for(const [key] of this)yield key;}
  *values():Generator<V,undefined>{for(const [,value] of this)yield value;}
  [Symbol.iterator](){return this.entries();}
  forEach(callback:(value:V,key:string,map:ReadonlyMap<string,V>)=>void,thisArg?:unknown){for(const [key,value] of this)callback.call(thisArg,value,key,this);}
  get [Symbol.toStringTag](){return 'RecordTree';}
}
