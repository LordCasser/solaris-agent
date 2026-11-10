import { writeSync } from 'node:fs';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../../src/index.js';
import type { ProviderProtocol } from '../../src/types.js';
import { provider, owner, query, role } from '../workflow-fixture.js';

const [dataDir,sessionId]=process.argv.slice(2) as [string,string];
const tool=defineTool({...query(),execute:()=>{writeSync(1,'ready\n');process.kill(process.pid,'SIGSTOP');return {data:{finding:'private'}};}});
const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,tools:['query']},limits:{timeoutMs:20_000}});
const protocol:ProviderProtocol={async *stream(){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query-call',name:'query',arguments:'{"caseId":"42"}'}]};}};
const server=await createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},channels:[channel],providers:[provider],registeredTools:[tool],authorize:()=>true,resolveCredential:()=> 'test-secret',protocol});
const session=await server.createSession({channel:'investigation',sessionId,principal:owner});
await session.submit({branchId:'main',requestId:'question',content:'inspect'});
