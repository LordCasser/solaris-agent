import { timingSafeEqual } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { createAgentServer, createHttpServer, defineGenerationChannel, hashArtifacts } from './index.js';

function required(name:string) {
  const value=process.env[name];
  if(!value)throw new Error(`Missing environment variable: ${name}`);
  return value;
}
async function main() {
  const token=required('SOLARIS_API_TOKEN');
  if(token.length<24)throw new Error('SOLARIS_API_TOKEN must contain at least 24 characters');
  const principal={namespace:'local',id:'demo-user',scope:'demo'};
  const modelId=required('SOLARIS_MODEL');
  const core=await createAgentServer({
    dataDir:process.env.SOLARIS_DATA_DIR??'data',
    implementationHash:await hashArtifacts([fileURLToPath(new URL('.',import.meta.url)),fileURLToPath(new URL('../../package-lock.json',import.meta.url))]),
    channels:[defineGenerationChannel({
      name:'text',version:'1',generate:{model:{endpoint:'primary',modelId},instructions:'Return a concise answer using only the supplied material.',sampling:{maxOutputTokens:Number(required('SOLARIS_MAX_OUTPUT_TOKENS'))}},
      readOutput(text) {if(!text.trim())throw new Error('Empty output');return {text};},
    })],
    endpoints:[{id:'primary',type:'chat-completions',baseUrl:required('SOLARIS_ENDPOINT'),auth:{scheme:'bearer',credentialRef:'primary-key'},models:[{id:modelId,contextTokens:Number(required('SOLARIS_CONTEXT_TOKENS')),maxOutputTokens:Number(required('SOLARIS_MAX_OUTPUT_TOKENS'))}]}],
    authorize:access=>access.principal.namespace===principal.namespace&&access.principal.id===principal.id&&access.channel==='text',
    resolveCredential:()=>required('SOLARIS_LLM_KEY'),
    log:event=>process.stderr.write(`${JSON.stringify(event)}\n`),
  });
  await core.recover();
  const server=createHttpServer(core,request=>{
    const supplied=request.headers.authorization;
    if(!supplied?.startsWith('Bearer '))return;
    const bytes=Buffer.from(supplied.slice(7)),expected=Buffer.from(token);
    if(bytes.length===expected.length&&timingSafeEqual(bytes,expected))return principal;
  });
  server.listen(Number(process.env.PORT??3000),process.env.HOST??'0.0.0.0');
  let closing=false;
  const close=async()=>{if(closing)return;closing=true;server.close();await core.close();server.closeAllConnections();};
  process.once('SIGTERM',()=>void close());process.once('SIGINT',()=>void close());
}
main().catch(()=>{process.stderr.write('Solaris startup failed; check deployment configuration and data volume.\n');process.exitCode=1;});
