import { writeSync, appendFileSync } from 'node:fs';
import { join } from 'node:path';
import { createAgentServer, defineTool } from '../../src/index.js';
import { workflow, query, protocol, provider, owner } from '../workflow-fixture.js';

const [dataDir,sessionId,point,replay]=process.argv.slice(2);
function pause() {
  writeSync(1,'ready\n');
  process.kill(process.pid,'SIGSTOP');
}
const server=await createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},providers:[provider],
  channels:[workflow({beforeAdopt:async()=>{if(point==='adoption')pause();},report:async()=>{if(point==='stage')pause();}})],
  registeredTools:[defineTool({...query(),replay:replay as 'safe'|'never',
    execute:()=>{appendFileSync(join(dataDir,'external-actions'),'executed\n');if(point==='call')pause();return {data:'evidence'};},
    toModel:result=>{if(point==='evidence')pause();return JSON.stringify(result);},
  })],
  authorize:()=>true,resolveCredential:()=> 'test',protocol,
});
const session=await server.createSession({channel:'investigation',sessionId,principal:owner});
await session.submit({branchId:'main',requestId:'q',content:'case 42'});
