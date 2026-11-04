import {writeSync,appendFileSync} from 'node:fs';
import {join} from 'node:path';
import {createAgentServer,defineLoopChannel,defineTool} from '../../src/index.js';
import {Journal} from '../../src/core/storage/journal.js';
import {workflow,query,protocol,provider,owner} from '../workflow-fixture.js';

const [dataDir,sessionId,point]=process.argv.slice(2);
function pause(){writeSync(1,'ready\n');process.kill(process.pid,'SIGSTOP');}
const commit=Journal.prototype.commit;
Journal.prototype.commit=async function(make) {
  let match=false;
  const seq=await commit.call(this,records=>{
    const changes=make(records);
    match=changes.some(c=>c.id.endsWith(':input')&&
      (point.startsWith('admission')?!(c.value as {terminal?:unknown}).terminal&&!records.has(c.id):!!(c.value as {terminal?:unknown}).terminal));
    if(match&&point.endsWith('-before'))pause();
    return changes;
  });
  if(match&&point.endsWith('-after'))pause();
  return seq;
};
const {kind:_,...config}=workflow();
const server=await createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},providers:[provider],
  channels:[defineLoopChannel({...config,intervalMs:60_000})],authorize:()=>true,resolveCredential:()=> 'test',protocol,
  registeredTools:[defineTool({...query(),execute:()=>{appendFileSync(join(dataDir,'external-actions'),'executed\n');return {data:'evidence'};},
    toModel:result=>{if(point==='evidence')pause();return JSON.stringify(result);}})],
});
const session=await server.createSession({channel:'investigation',sessionId,principal:owner});
await session.submit({requestId:'start',content:'case 42'});
