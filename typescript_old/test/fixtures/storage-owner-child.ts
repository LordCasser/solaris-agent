import { once } from 'node:events';
import { createAgentServer,defineGenerationChannel } from '../../src/index.js';
import type { ServerOptions } from '../../src/core.js';

const [mode,dataDir]=process.argv.slice(2);
const options:ServerOptions={dataDir,implementationHashes:{text:'a'.repeat(64)},channels:[defineGenerationChannel({name:'text',version:'1',generate:{model:'test/text',instructions:'fixture',sampling:{maxOutputTokens:64}},readOutput:text=>({text})})],providers:[{id:'test',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:4096,maxOutputTokens:128}]}],authorize:()=>true,resolveCredential:()=> 'fixture'};
const send=(value:unknown)=>new Promise<void>((resolve,reject)=>process.send?.(value,error=>error?reject(error):resolve()));

try {
  const core=await createAgentServer(options);
  if(mode==='try')await send({status:'acquired'});
  else await send({status:'acquired'});
  await once(process,'message');
  await core.close();
  await send({status:'closed'});
} catch(error) {
  const value=error as {code?:string;status?:number;details?:unknown};
  await send({status:'error',code:value.code,statusCode:value.status,details:value.details});
}
process.disconnect();
