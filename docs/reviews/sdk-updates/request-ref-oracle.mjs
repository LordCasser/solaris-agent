import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
const {createAgentServer,defineGenerationChannel}=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const directory=await mkdtemp(join(tmpdir(),'audit-ref-read-'));
const principal={namespace:'audit',id:'owner',scope:'test'};
let denyPrivate=false,denyAll=false;
const core=await createAgentServer({dataDir:directory,channels:[defineGenerationChannel({name:'gen',version:'1',knowledge:[{source:'private',text:'secret'}],generate:{model:'model/text',instructions:'Answer',sampling:{maxOutputTokens:64}},readOutput:text=>text})],providers:[{id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:4096,maxOutputTokens:256}]}],implementationHashes:{gen:'a'.repeat(64)},authorize:access=>!(access.action==='read'&&(denyAll||denyPrivate&&access.sources.length)),resolveCredential:()=> 'test',protocol:{async *stream(){yield{type:'result',text:'answer',stop:'stop'};}}});
try{
 const session=await core.createSession({channel:'gen',sessionId:randomUUID(),principal});
 await(await session.submit({requestId:'one',content:'hello'})).wait();
 const reference=(await session.activity()).requests[0].requestRef;
 denyPrivate=true;
 for(const name of ['context','response'])for(const [kind,ref] of [['known',reference],['unknown',randomUUID()]]){
  try{await session[name](ref);console.log(name,kind,'unexpected success');}
  catch(error){console.log(name,kind,error.code,error.status);}
 }
 denyAll=true;
 for(const [kind,ref] of [['known',reference],['unknown',randomUUID()]]){
  try{await session.response(ref);console.log('all-read-revoked response',kind,'unexpected success');}
  catch(error){console.log('all-read-revoked response',kind,error.code,error.status);}
 }
}finally{await core.close();await rm(directory,{recursive:true,force:true});}
