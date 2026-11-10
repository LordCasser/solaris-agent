import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import { setup, role, query, provider } from './workflow-fixture.js';

const registered=[
  defineTool({...query(),name:'tool-a'}),
  defineTool({...query(),name:'tool-b'}),
  defineTool({...query(),name:'tool-c'}),
];
const channel=(selection?:readonly string[])=>defineInteractiveChannel({
  name:'investigation',version:'1',tools:['tool-a','tool-b'],
  conversation:{...role,...(selection===undefined?{}:{tools:selection})},
});

test('conversation tool selection inherits, can be empty, and intersects the channel ceiling',async t=>{
  const cases:[string[]|undefined,string[]][]=[
    [undefined,['tool-a','tool-b']],
    [[],[]],
    [['tool-b','tool-c'],['tool-b']],
  ];
  for(const [selection,expected] of cases) {
    let sent:string[]=[];
    const f=await setup(t,{channels:[channel(selection)],registeredTools:registered,protocol:{async *stream(request){
      sent=request.payload.tools?.map(tool=>tool.name)??[];
      yield {type:'result',text:'done',stop:'stop'};
    }}});
    const session=await f.create();
    assert.equal((await(await session.submit({branchId:'main',requestId:'selection',content:'inspect'})).wait()).status,'completed');
    assert.deepEqual(sent,expected);
  }
});

test('global registration does not grant a channel or conversation execution authority',async t=>{
  const unrestricted=defineInteractiveChannel({name:'investigation',version:'1',conversation:role});
  let sent:string[]=[];
  const f=await setup(t,{channels:[unrestricted],registeredTools:registered,protocol:{async *stream(request){
    sent=request.payload.tools?.map(tool=>tool.name)??[];
    yield {type:'result',text:'done',stop:'stop'};
  }}});
  const session=await f.create();
  assert.equal((await(await session.submit({branchId:'main',requestId:'no-tools',content:'inspect'})).wait()).status,'completed');
  assert.deepEqual(sent,[]);
});

test('only registered tool definitions can appear in channel and conversation configuration',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-tool-authority-'));
  try {
    await assert.rejects(createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},channels:[channel(['tool-c'])],registeredTools:registered.slice(0,2),providers:[provider],authorize:()=>true,resolveCredential:()=> 'test'}),/unknown-tool/);
  } finally {await rm(dataDir,{recursive:true,force:true});}
  assert.throws(()=>defineInteractiveChannel({
    name:'invalid',version:'1',tools:['tool-a'],conversation:{...role,modelTools:['tool-a']},
  } as any),/unsupported-configuration/);
});
