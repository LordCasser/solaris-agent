import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { ModelEvent, Provider, SessionUsage } from '../src/types.js';

let stdin='';for await(const chunk of process.stdin)stdin+=chunk;
const input=JSON.parse(stdin) as {cases:{id:string;steps:{model:string;events:ModelEvent[]}[]}[]};
const principal={namespace:'fixture',id:'owner',scope:'all'};
const cases=[];
for(const fixture of input.cases) {
  const directory=await mkdtemp(join(tmpdir(),'solaris-model-usage-contract-'));
  const providers=new Map<string,Provider>(),configurations:Record<string,{model:string;instructions:string;sampling:{maxOutputTokens:number}}>={};
  fixture.steps.forEach((step,index)=>{
    const separator=step.model.indexOf('/'),providerId=step.model.slice(0,separator),modelId=step.model.slice(separator+1);
    const provider=providers.get(providerId)??{id:providerId,type:'chat-completions',baseUrl:'https://fixture.invalid/v1',auth:{scheme:'bearer',credentialRef:'fixture'},models:[]};
    if(!provider.models.some(model=>model.id===modelId))provider.models.push({id:modelId,wireModelId:'same-wire',contextTokens:8192,maxOutputTokens:256});
    providers.set(providerId,provider);configurations[`role${index}`]={model:step.model,instructions:'Answer.',sampling:{maxOutputTokens:128}};
  });
  const channel=defineWorkflowChannel<string,string,number>({name:'usage',version:'1',readOutput:text=>text,execute:{configurations,initial:()=>0,async advance(index,ctx){
    if(index===fixture.steps.length){await ctx.finish('done');return;}
    const answer=await ctx.request(`step${index}`,`role${index}`,ctx.input);
    if(answer.status==='completed')await ctx.save(index+1);
  }}});
  const wireModels:string[]=[],authorizedModels=new Set<string>();let sends=0;
  const options={dataDir:directory,implementationHashes:{usage:'a'.repeat(64)},channels:[channel],providers:[...providers.values()],authorize:(access:{model?:string})=>{if(access.model)authorizedModels.add(access.model);return true;},resolveCredential:()=> 'fixture',protocol:{async *stream(request:{payload:{model:string}}){
    wireModels.push(request.payload.model);const step=fixture.steps[sends++];
    if(!step)throw new Error('unexpected protocol call');
    for(const event of step.events)yield event;
    yield {type:'result' as const,text:'ok',stop:'stop' as const};
  }}};
  const server=await createAgentServer(options);
  let http:ReturnType<typeof createHttpServer>|undefined,cold:Awaited<ReturnType<typeof createAgentServer>>|undefined;
  try {
    const session=await server.createSession({channel:'usage',sessionId:fixture.id,principal});
    await(await session.submit({branchId:'main',requestId:'input',content:'input'})).wait();
    const file=join(directory,'usage','sessions',fixture.id,'main.jsonl'),before=await readFile(file);
    const usage=await session.usage(),scopeUsage=await session.usage({requestId:'input'});
    http=createHttpServer(server,()=>principal);http.listen(0,'127.0.0.1');await once(http,'listening');
    const url=`http://127.0.0.1:${(http.address() as {port:number}).port}/channels/usage/sessions/${fixture.id}/usage`;
    const error=async(query:string)=>{const response=await fetch(url+query),value=await response.json();return {code:value.error.code as string,status:response.status};};
    const errors={unknownQuery:await error('?branch=x'),missingScope:await error('?requestId=missing')};
    await new Promise<void>(resolve=>http!.close(()=>resolve()));http=undefined;await server.close();
    cold=await createAgentServer({...options,channels:[],providers:[],resolveCredential:()=>{throw new Error('read resolved credential');},protocol:{async *stream(){throw new Error('read resumed model');}}});
    const reopened=await cold.openSession({channel:'usage',sessionId:fixture.id,principal}),coldUsage:SessionUsage=await reopened.usage();
    const unchanged=before.equals(await readFile(file));
    cases.push({id:fixture.id,usage,coldUsage,scopeUsage,wireModels,authorizedModels:[...authorizedModels].sort((a,b)=>Buffer.compare(Buffer.from(a),Buffer.from(b))),errors,unchanged});
  } finally {
    if(http)await new Promise<void>(resolve=>http!.close(()=>resolve()));
    await server.close();await cold?.close();await rm(directory,{recursive:true,force:true});
  }
}
process.stdout.write(JSON.stringify({cases}));
