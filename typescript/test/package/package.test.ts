import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { execFile } from 'node:child_process';
import { access, mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const packageRoot = fileURLToPath(new URL('../../', import.meta.resolve('solaris-agent')));

test('packed SDK runs and type-checks without MCP, then enables the explicitly installed subpath', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'solaris-package-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const archives = join(directory, 'archives'), consumer = join(directory, 'consumer');
  await mkdir(archives);
  await mkdir(consumer);
  const metadata = JSON.parse(await readFile(join(packageRoot, 'package.json'), 'utf8'));
  const packed = await execute('npm', ['pack', '--ignore-scripts', '--json', '--pack-destination', archives], { cwd: packageRoot });
  const [{ filename }] = JSON.parse(packed.stdout) as { filename: string }[];
  await writeFile(join(consumer, 'package.json'), JSON.stringify({ name: 'sdk-consumer', private: true, type: 'module' }));
  // Compiler tooling is installed in the consumer too: no repository type roots can hide a leak.
  await execute('npm', ['install', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund', join(archives, filename),
    `typescript@${metadata.devDependencies.typescript}`, `@types/node@${metadata.devDependencies['@types/node']}`], { cwd: consumer });
  await assert.rejects(access(join(consumer, 'node_modules/@modelcontextprotocol/client')), { code: 'ENOENT' });

  await writeFile(join(consumer, 'core.mjs'), `
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import * as sdk from 'solaris-agent';
assert.equal('defineMcpTool' in sdk, false);
assert.equal(typeof sdk.chatCompletions.stream, 'function');
assert.deepEqual(Object.keys(sdk).sort(), ['ModelError','ServiceError','chatCompletions','createAgentServer','createHttpServer','defineGenerationChannel','defineInteractiveChannel','defineLoopChannel','defineTool','defineWorkflowChannel','hashArtifacts'].sort());
const structuredDetails = { constraint: 'material-read', conversationId: 'conversation-1' };
assert.deepEqual(new sdk.ServiceError('conversation-forbidden', 403, structuredDetails).details, structuredDetails);
assert.equal('details' in new sdk.ServiceError('not-found'), false);
const channel = sdk.defineGenerationChannel({ name: 'text', version: '1', generate: {
  model: 'local/test', instructions: 'Reply from the fixture.', sampling: { maxOutputTokens: 64 }
}, readOutput: text => ({ text }) });
let modelCalls = 0;
const options = {
  dataDir: 'data', implementationHashes: {text:'a'.repeat(64)}, channels: [channel],
  providers: [{ id: 'local', type: 'chat-completions', baseUrl: 'https://model.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'fixture' }, models: [{ id: 'test', wireModelId:'wire-test', contextTokens: 8192, maxOutputTokens: 64 }] }],
  authorize: () => true, resolveCredential: () => 'fixture-secret',
  protocol: { async *stream(request) { modelCalls++; assert.equal(request.provider.id,'local'); assert.equal(request.payload.model,'wire-test'); yield { type: 'result', text: 'fixture', stop: 'stop',usage:{input:100,output:20,cacheRead:90},finalFields:['input','output','cacheRead'] }; } }
};
const original = { implementationHashes: options.implementationHashes, authorize: options.authorize,
  resolveCredential: options.resolveCredential, protocol: options.protocol, providers: options.providers };
const core = await sdk.createAgentServer(options);
const competing = JSON.parse(execFileSync(process.execPath, ['--input-type=module', '-e', [
  "import { createAgentServer } from 'solaris-agent';",
  "try { await createAgentServer({ dataDir: 'data', implementationHashes: {}, channels: [], providers: [], authorize: () => true, resolveCredential: () => '' }); console.log(JSON.stringify({ status: 'acquired' })); }",
  "catch (error) { console.log(JSON.stringify({ status: 'error', code: error.code, httpStatus: error.status, details: error.details })); }",
].join(' ')], { encoding: 'utf8' }).trim());
assert.deepEqual(competing, { status: 'error', code: 'volume-already-open', httpStatus: 409, details: { constraint: 'storage-owner' } });
assert.equal(Object.isFrozen(core), true);
assert.deepEqual(Object.keys(core).sort(), ['createSession','openSession','listSessions','deleteSession','recover','close'].sort());
options.implementationHashes = {text:'b'.repeat(64)};
options.authorize = () => false;
options.resolveCredential = () => { throw new Error('replacement credential callback used'); };
options.protocol = { async *stream() { throw new Error('replacement protocol used'); } };
options.providers = [];
try {
  const http = sdk.createHttpServer(core, () => ({ namespace: 'test', id: 'owner', scope: 'test' }));
  assert.equal(typeof http.listen, 'function');
  const session = await core.createSession({ channel: 'text', sessionId: randomUUID(), principal: { namespace: 'test', id: 'owner', scope: 'test' }, metadata:{businessId:'package-fixture'} });
  assert.equal((await session.view()).metadata.businessId,'package-fixture');
  assert.deepEqual(await (await session.submit({requestId: 'request', content: 'hello' })).wait(), { status: 'completed', output: { text: 'fixture' } });
  const usage=await session.usage({requestId:'request'});assert.equal(usage.totals.tokens.total,120);assert.equal(usage.totals.cache.hitRate,.9);assert.equal(usage.byModel[0].model,'local/test');
  const activity=await session.activity();assert.deepEqual(Object.keys(activity).sort(),['commitSeq','conversations','requests','sessionId']);assert.equal(activity.conversations.length,0);assert.equal(activity.requests[0].conversationId,null);
  const response=await session.response(activity.requests[0].requestRef);assert.equal(response.text,'fixture');assert.deepEqual(response.blocks,[{type:'text',text:'fixture'}]);
  const context=await session.context(activity.requests[0].requestRef);assert.equal(context.contextTokens,8192);assert.equal(context.reservedOutputTokens,64);assert.equal(context.estimatedInputTokens!==100,true);
} finally { await core.close(); }
assert.equal(modelCalls, 1);
Object.assign(options, original);
const reopened = await sdk.createAgentServer(options);
try {
  await reopened.recover();
  const session = await reopened.openSession({ channel: 'text', sessionId: (await reopened.listSessions({ channel: 'text', principal: { namespace: 'test', id: 'owner', scope: 'test' } })).items[0].sessionId, principal: { namespace: 'test', id: 'owner', scope: 'test' } });
  assert.deepEqual(await (await session.submit({requestId: 'request', content: 'different retry body' })).wait(), { status: 'completed', output: { text: 'fixture' } });
  assert.equal((await session.view()).metadata.businessId,'package-fixture');
  await reopened.deleteSession({channel:'text',sessionId:session.sessionId,principal:{namespace:'test',id:'owner',scope:'test'}});
  await assert.rejects(reopened.openSession({channel:'text',sessionId:session.sessionId,principal:{namespace:'test',id:'owner',scope:'test'}}),error=>error.code==='session-not-found');
  assert.equal(modelCalls, 1);
} finally { await reopened.close(); }
await assert.rejects(import('solaris-agent/mcp'), error => error.code === 'ERR_MODULE_NOT_FOUND' && error.message.includes('@modelcontextprotocol/client'));
`);
  await execute(process.execPath, ['core.mjs'], { cwd: consumer });
  const configurationRunner=(await readFile(join(packageRoot,'dist/test/configuration-contract-runner.js'),'utf8')).replace("'../src/index.js'","'solaris-agent'");
  await writeFile(join(consumer,'configuration.mjs'),configurationRunner);
  const configured=JSON.parse((await execute(process.execPath,['configuration.mjs'],{cwd:consumer})).stdout);
  assert.equal(configured.privateHidden,true);assert.equal(configured.invalidAtomic,true);assert.equal(configured.queuedModelsFrozen,true);assert.equal(configured.coldStable,true);
  assert.deepEqual(configured.skillIds,['software-engineer/archtecture']);
  assert.deepEqual(configured.payloads,[{model:'old',output:1000,review:false,skill:false},{model:'old',output:1000,review:false,skill:false},{model:'new',output:2000,review:true,skill:true}]);
  assert.deepEqual(configured.statuses,['completed','completed','completed']);
  assert.deepEqual(configured.admissionRace,{deniedBeforeAcceptance:true,latestSelection:true,coldStable:true});
  assert.deepEqual(configured.budgets,{model:{status:'failed',code:'model-call-limit',withinLimit:true,coldStable:true},tool:{status:'failed',code:'tool-call-limit',externalCalls:0,coldStable:true}});
  const delegationRunner=(await readFile(join(packageRoot,'dist/test/delegation-contract-runner.js'),'utf8')).replace("'../src/index.js'","'solaris-agent'");
  await writeFile(join(consumer,'delegation.mjs'),delegationRunner);
  for(const kind of ['workflow','interactive']) {
    const stdout=await new Promise<string>((resolve,reject)=>{
      const child=execFile(process.execPath,['delegation.mjs'],{cwd:consumer},(error,stdout)=>error?reject(error):resolve(stdout));
      child.stdin!.end(JSON.stringify({kind}));
    });
    const result=JSON.parse(stdout);assert.equal(result.status,'completed');assert.equal(result.parallel,true);assert.equal(result.children,2);assert.equal(result.askAnswer,'child summary');
    assert.deepEqual(result.usage,{attemptsMatchCalls:true,totalMatchesCalls:true,inputMatchesSession:true,models:['model/parent','model/worker'],workerAttempts:3,askAttempts:1,askTokens:10,cacheHitRate:2/7,cacheAttemptCoverage:1,cacheInputCoverage:1,investigationMatchesInput:kind==='workflow'?true:null,coldStable:true,readOnly:true,wireModels:['same-wire']});
  }
  await writeFile(join(consumer,'wait.mjs'),`
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {createAgentServer,defineInteractiveChannel} from 'solaris-agent';
const owner={namespace:'test',id:'owner',scope:'team'},model='local/test',sampling={maxOutputTokens:64};
const end={type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false};
const channel=defineInteractiveChannel({name:'wait',version:'1',conversation:{model,instructions:'MAIN',sampling,tools:[]},delegation:{targets:{worker:{model,instructions:'WORKER',sampling,tools:[],end}},maxGeneration:2,maxChildren:2},limits:{timeoutMs:5000,maxModelCalls:8,maxToolCalls:12}});
const invoke=(name,args)=>({type:'result',text:'',stop:'tools',toolCalls:[{id:name,name,arguments:JSON.stringify(args)}]});
const receipts=p=>p.messages.filter(m=>m.role==='tool').map(m=>JSON.parse(m.content));
let childId='',parentId='',cycle;
const core=await createAgentServer({dataDir:'data',channels:[channel],implementationHashes:{wait:'a'.repeat(64)},providers:[{id:'local',type:'chat-completions',baseUrl:'https://model.invalid/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'test',contextTokens:8192,maxOutputTokens:64}]}],authorize:()=>true,resolveCredential:()=>'fixture',maxConcurrentRequests:2,protocol:{async *stream({payload}){
 const results=receipts(payload);
 if(payload.messages[0].content.includes('WORKER')){
  if(!results.length){parentId=/Parent conversation: ([^. ]+)/.exec(payload.messages[0].content)?.[1];yield invoke('conversation_observe',{conversationIds:[parentId],wait:true});return;}
  cycle=results.find(value=>value.error?.code==='wait-deadlock')?.error;yield {type:'result',text:'done',stop:'stop'};return;
 }
 if(!results.length){yield invoke('conversation_create',{key:'worker',target:'worker',material:'work'});return;}
 const created=results.find(value=>value.conversationId);
 if(created&&!results.some(value=>value.items)){childId=created.conversationId;yield invoke('conversation_observe',created.wait);return;}
 yield {type:'result',text:'done',stop:'stop'};
}}});
try{const session=await core.createSession({channel:'wait',sessionId:randomUUID(),principal:owner});assert.deepEqual(await(await session.submit({branchId:'main',requestId:'r',content:'root'})).wait(),{status:'completed',output:'done'});assert.deepEqual(cycle.details,{constraint:'wait-cycle',conversationId:childId,targetConversationId:parentId});assert.ok(childId);}finally{await core.close();}
`);
  await execute(process.execPath,['wait.mjs'],{cwd:consumer});
  t.diagnostic('tarball consumer: create receipt wait parameters, same-tree observation and wait-cycle rejection passed');
  await writeFile(join(consumer, 'tsconfig.json'), JSON.stringify({
    compilerOptions: { target: 'ES2024', module: 'NodeNext', moduleResolution: 'NodeNext', strict: true, noEmit: true,
      skipLibCheck: false, types: ['node'] }, include: ['*.ts'],
  }));
  await writeFile(join(consumer, 'core.ts'), `
import { createAgentServer, createHttpServer, defineGenerationChannel, chatCompletions } from 'solaris-agent';
import type { AgentServer, ServerOptions, Session, Submission, ProviderProtocol, Provider, Principal, SessionUsage, UsageOptions, UsageField, ToolConfig, Json, ToolFact, ToolFactValue, WorkflowInvestigation, WorkflowRequest, BranchHead, SafePoint, RewindReceipt, DelegationConfig, ChannelConfiguration, ConfigurationValues, ConfigurationView, InputResult, InputView, SessionActivity, SessionWatchEvent, SessionResponse, SessionContext } from 'solaris-agent';
// @ts-expect-error AgentRuntime is restricted to source-level white-box tests
import type { AgentRuntime } from 'solaris-agent';
export const channel = defineGenerationChannel<string, { text: string }>({ name: 'text', version: '1',
  generate: { model: 'local/test', instructions: 'fixture', sampling: { maxOutputTokens: 64 } },
  readOutput: text => ({ text }) });
export const protocol: ProviderProtocol = chatCompletions;
export type ConsumerTypes = { options: ServerOptions; session: Session; receipt: Submission; tool: ToolConfig<Json, Json>; data: Json; fact: ToolFact; candidate: ToolFactValue; investigation: WorkflowInvestigation; request: WorkflowRequest; activity:SessionActivity; activityEvent:SessionWatchEvent; response:SessionResponse; context:SessionContext };
export type ServerContract = AgentServer;
async function deleteSession(server:AgentServer,channel:string,sessionId:string,principal:Principal):Promise<void>{await server.deleteSession({channel,sessionId,principal});}
export const structuredError:InputResult={status:'failed',code:'conversation-forbidden',details:{constraint:'material-read',conversationId:'conversation-1'}};
export const structuredInput:InputView['error']={code:'conversation-forbidden',message:'conversation-forbidden',details:{constraint:'material-read'}};
export const selectable:ChannelConfiguration={conversations:{generate:{instructions:{review:{value:'Review'}},model:['local/test'],maxOutputTokens:{min:1,max:64}}}};
async function configure(session:Session,values:ConfigurationValues):Promise<ConfigurationView>{return session.configure({values});}
export const delegation:DelegationConfig={targets:{},maxGeneration:1,maxChildren:4};
export { createAgentServer, createHttpServer };
async function readUsage(session:Session,options:UsageOptions):Promise<SessionUsage> {return session.usage(options);}
async function readContext(session:Session,requestRef:string):Promise<SessionContext>{return session.context(requestRef);}
const countField:UsageField='cacheWrite';
async function readFacts(session: Session) {
  const page = await session.toolFacts({requestId:'request',investigationRef:'conversation:step'});
  const fact:ToolFact = page.items[0];
  const conversationId:string = fact.conversationId;
  if(!fact.investigationRef)throw new Error('workflow fact has no investigationRef');
  if(!conversationId)throw new Error('workflow fact has no conversationId');
  return session.readToolValue({requestId:'request',investigationRef:fact.investigationRef,callRef:fact.callRef,field:'arguments',offset:0,maxBytes:128,untilCommit:page.untilCommit});
}
async function timeline(session:Session) {
  const page=await session.safePoints();const point:SafePoint=page.items[0];const expectedHead:BranchHead=page.branch;
  const receipt:RewindReceipt=await session.rewind({operationId:'fork',pointId:point.pointId,expectedHead});
  await session.submit({branchId:receipt.branch.branchId,requestId:'continuation',continuation:true});
  return session.messages({branchId:receipt.branch.branchId,head:receipt.branch.head});
}
async function inaccessible(server: AgentServer) {
  // @ts-expect-error runtime maps are not part of AgentServer
  server.sessions;
  // @ts-expect-error construction options are not part of AgentServer
  server.options;
  // @ts-expect-error permit pools are not part of AgentServer
  server.permits;
  // @ts-expect-error AgentServer is an interface, not a constructible runtime class
  new AgentServer();
}
`);
  const compiler = join(consumer, 'node_modules/typescript/bin/tsc');
  await execute(process.execPath, [compiler, '--project', 'tsconfig.json'], { cwd: consumer });
  t.diagnostic('tarball --omit=dev: MCP absent; core execution, HTTP/protocol imports and strict consumer types passed');

  await writeFile(join(consumer, 'workflow.mjs'), `
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createAgentServer, defineWorkflowChannel } from 'solaris-agent';
const owner = { namespace: 'test', id: 'owner', scope: 'team' };
let modelCalls = 0, toolCalls = 0, mutatedToolCalls = 0;
const authorizedToolSources = [];
const parameters = { type: 'object', properties: { needle: { type: 'string' } }, required: ['needle'], additionalProperties: false };
const sources = ['records'];
const role = { model: 'local/test', instructions: 'Use the tool result.', sampling: { maxOutputTokens: 64 } };
const end = { type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false };
const channel = defineWorkflowChannel({
  name: 'workflow', version: '1', tools: ['lookup'], readOutput: text => ({ report: text }),
  execute: {
    configurations: { investigator: { ...role, end, tools: ['lookup'] }, reporter: role },
    initial: () => ({ phase: 'investigate' }),
    async advance(checkpoint, ctx) {
      if (checkpoint.phase === 'investigate') {
        const result = await ctx.investigate('evidence', 'investigator', ctx.input);
        if (result.status === 'working') return;
        const facts = await ctx.toolFacts({investigationRef:result.ref});
        assert.equal(facts.items.find(fact=>fact.callRef===result.callRef)?.name,'end');
        assert.deepEqual(result.candidate,{value:{text:'evidence found'}});
        await ctx.save({ phase: 'report', evidence: result.candidate.value.text });
      } else {
        const result = await ctx.request('report', 'reporter', checkpoint.evidence);
        if (result.status === 'working') return;
        await ctx.finish(result.text);
      }
    },
  },
});
const tool = { name: 'lookup', description: 'Look up evidence.', parameters, replay: 'never', sources,
  parseArguments: value => value, execute: () => { toolCalls++; return { data: { found: true } }; } };
const originalExecute = tool.execute;
const options = { dataDir: 'workflow-data', implementationHashes: {workflow:'c'.repeat(64)}, channels: [channel], registeredTools: [tool],
  providers: [{ id: 'local', type: 'chat-completions', baseUrl: 'https://model.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'fixture' }, models: [{ id: 'test', wireModelId:'wire-test', contextTokens: 8192, maxOutputTokens: 64 }] }],
  authorize: access => { if (access.action === 'tool') authorizedToolSources.push([...access.sources]); return true; }, resolveCredential: () => 'fixture-secret',
  protocol: { async *stream(request) { modelCalls++; if (request.payload.tools?.length && !request.payload.messages.some(message => message.role === 'tool')) {
    assert.deepEqual(request.payload.tools[0].parameters, { type: 'object', properties: { needle: { type: 'string' } }, required: ['needle'], additionalProperties: false });
    yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'call', name: 'lookup', arguments: '{"needle":"original"}' }] };
  } else if(request.payload.tools?.length && modelCalls===2) {yield {type:'result',text:'evidence found; finishing',stop:'stop'};} else if(request.payload.tools?.length) {assert.deepEqual(request.payload.messages.slice(-2),[{role:'assistant',content:'evidence found; finishing',blocks:[{type:'text',text:'evidence found; finishing'}]},{role:'system',content:'Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.'}]);yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:JSON.stringify({text:'evidence found'})}]};} else {yield {type:'result',text:'workflow report',stop:'stop'};} } } };
const id = randomUUID();
const first = await createAgentServer(options);
tool.execute = () => { mutatedToolCalls++; return { data: { found: false } }; };
tool.parameters = { type: 'object', properties: { wrong: { type: 'number' } } };
tool.sources = ['changed-records'];
parameters.properties.needle.type = 'number';
sources[0] = 'changed-records';
try {
  const session = await first.createSession({ channel: 'workflow', sessionId: id, principal: owner });
  assert.deepEqual(await (await session.submit({branchId:'main', requestId: 'same', content: 'inspect' })).wait(), { status: 'completed', output: { report: 'workflow report' } });
} finally { await first.close(); }
assert.equal(modelCalls, 4);
assert.equal(toolCalls, 1);
assert.equal(mutatedToolCalls, 0);
assert.ok(authorizedToolSources.length > 0);
assert.ok(authorizedToolSources.some(value => JSON.stringify(value) === JSON.stringify(['records'])));
tool.execute = originalExecute;
tool.parameters = parameters;
tool.sources = sources;
parameters.properties.needle.type = 'string';
sources[0] = 'records';
const second = await createAgentServer(options);
try {
  await second.recover();
  const session = await second.openSession({ channel: 'workflow', sessionId: id, principal: owner });
  assert.deepEqual(await (await session.submit({branchId:'main', requestId: 'same', content: 'retry' })).wait(), { status: 'completed', output: { report: 'workflow report' } });
  assert.equal(modelCalls, 4);
  assert.equal(toolCalls, 1);
  const facts = await session.toolFacts({requestId:'same',investigationRef:'conversation:evidence'});
  assert.deepEqual(facts.items.map(fact=>[fact.name,fact.outcome]),[['lookup','succeeded'],['end','succeeded']]);
  assert.deepEqual(JSON.parse((await session.readToolValue({requestId:'same',investigationRef:'conversation:evidence',callRef:facts.items[1].callRef,field:'evidence',offset:0,maxBytes:1024})).text),{text:'evidence found'});
  const point=(await session.safePoints()).items.find(point=>point.kind==='workflow-checkpoint');assert.ok(point);
  const fork=await session.rewind({operationId:'consumer-fork',pointId:point.pointId,expectedHead:(await session.view()).branch});
  assert.equal((await session.view()).active,false);await session.resume();assert.equal(modelCalls,4);
  const resumed=await session.submit({requestId:'continued',branchId:fork.branch.branchId,continuation:true});
  assert.deepEqual(await resumed.wait(),{status:'completed',output:{report:'workflow report'}});
  assert.deepEqual((await session.toolFacts({requestId:'continued',investigationRef:'conversation:evidence'})).items,facts.items);
  assert.equal((await session.findInput('same')).branchId,'main');assert.equal(modelCalls,5);assert.equal(toolCalls,1);
  assert.deepEqual(await session.rewind({operationId:'consumer-fork',pointId:point.pointId,expectedHead:fork.from}),fork);
} finally { await second.close(); }
`);
  await execute(process.execPath, ['workflow.mjs'], { cwd: consumer });
  t.diagnostic('workflow consumer: corrected end, native tool once, restart, rewind/continuation with inherited facts and fresh requests, immutable old input and receipt retry passed');

  await execute('npm', ['install', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund',
    `@modelcontextprotocol/client@${metadata.peerDependencies['@modelcontextprotocol/client']}`], { cwd: consumer });
  await writeFile(join(consumer, 'mcp.mjs'), `
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {once} from 'node:events';
import {randomUUID} from 'node:crypto';
import {createAgentServer,defineWorkflowChannel} from 'solaris-agent';
import { defineMcpTool } from 'solaris-agent/mcp';
const parameters={type:'object',properties:{query:{type:'string'}},required:['query'],additionalProperties:false};
let actions=0,samples=0;
const fixture=createServer(async(request,response)=>{
  if(request.method==='GET'){response.writeHead(405).end();return;}
  if(request.method==='DELETE'){response.writeHead(200).end();return;}
  let body='';for await(const chunk of request)body+=chunk;
  const rpc=JSON.parse(body);
  if(rpc.id===undefined){response.writeHead(202).end();return;}
  let result={};
  if(rpc.method==='initialize')result={protocolVersion:'2025-11-25',capabilities:{tools:{}},serverInfo:{name:'package-fixture',version:'1'}};
  if(rpc.method==='tools/list')result={tools:[{name:'remote_lookup',description:'Read fixture.',inputSchema:parameters}]};
  if(rpc.method==='tools/call'){actions++;result={content:[{type:'text',text:'verified'}],structuredContent:{verified:true}};}
  response.writeHead(200,{'content-type':'application/json'}).end(JSON.stringify({jsonrpc:'2.0',id:rpc.id,result}));
});
fixture.listen(0,'127.0.0.1');await once(fixture,'listening');
const address=fixture.address();
const tool=defineMcpTool({name:'lookup',description:'Read fixture.',parameters,mcp:{url:'http://127.0.0.1:'+address.port+'/mcp',tool:'remote_lookup'}});
const owner={namespace:'fixture',id:'owner',scope:'team'};
const end={type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false};
const channel=defineWorkflowChannel({name:'mcp',version:'1',tools:['lookup'],readOutput:JSON.parse,execute:{configurations:{worker:{model:'fixture/test',instructions:'Read then end.',sampling:{maxOutputTokens:128},tools:['lookup'],end}},initial:()=>null,async advance(_,ctx){
  const child=await ctx.investigate('step','worker','material');if(child.status==='working')return;
  const page=await ctx.toolFacts({investigationRef:child.ref});assert.deepEqual(page.items.map(f=>[f.name,f.outcome]),[['lookup','succeeded'],['end','succeeded']]);
  assert.equal(page.items[1].callRef,child.callRef);await ctx.finish(JSON.stringify(child.candidate.value));
}}});
const options={dataDir:'mcp-data',implementationHashes:{mcp:'d'.repeat(64)},channels:[channel],registeredTools:[tool],providers:[{id:'fixture',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'test',contextTokens:8192,maxOutputTokens:128}]}],authorize:()=>true,resolveCredential:()=> 'fixture',protocol:{async *stream(r){samples++;assert.ok(r.payload.tools.some(t=>t.name==='end'));assert.match(r.payload.messages[0].content,/must call end/);yield samples===1?{type:'result',text:'',stop:'tools',toolCalls:[{id:'lookup',name:'lookup',arguments:'{"query":"fixture"}'}]}:{type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:'{"answer":"done"}'}]};}}};
let server;
try {
  server=await createAgentServer(options);const id=randomUUID();const session=await server.createSession({channel:'mcp',sessionId:id,principal:owner});
  assert.deepEqual(await(await session.submit({branchId:'main',requestId:'q',content:'material'})).wait(),{status:'completed',output:{answer:'done'}});
  const before=await session.toolFacts({requestId:'q',investigationRef:'conversation:step'});await server.close();server=await createAgentServer(options);
  const reopened=await server.openSession({channel:'mcp',sessionId:id,principal:owner});assert.deepEqual(await reopened.toolFacts({requestId:'q',investigationRef:'conversation:step',untilCommit:before.untilCommit}),before);
  assert.equal(actions,1);assert.equal(samples,2);
}finally {if(server)await server.close();fixture.closeAllConnections();await new Promise(resolve=>fixture.close(resolve));}
`);
  await execute(process.execPath, ['mcp.mjs'], { cwd: consumer });
  await writeFile(join(consumer, 'mcp.ts'), `
import { defineMcpTool } from 'solaris-agent/mcp';
import type { McpToolConfig } from 'solaris-agent/mcp';
import type { ToolDefinition } from 'solaris-agent';
export const config: McpToolConfig = { name: 'lookup', description: 'fixture', parameters: { type: 'object' },
  mcp: { url: 'http://127.0.0.1:1/mcp', tool: 'lookup' } };
export const tool: ToolDefinition = defineMcpTool(config);
`);
  await execute(process.execPath, [compiler, '--project', 'tsconfig.json'], { cwd: consumer });
  t.diagnostic('explicit MCP install: controlled HTTP MCP tool, end/facts, restart read and consumer declarations passed');
});
