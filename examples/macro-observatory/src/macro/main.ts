import { isIP } from 'node:net';
import { createMacroService, macroImplementationHash } from './service.js';
import { createMacroHttpServer } from './http.js';
import { demoStore } from './demo.js';
import { createFinanceKnowledgeServer } from './knowledge.js';
import { parseMarketClosures } from './market-session.js';

function required(name:string) {const value=process.env[name];if(!value)throw new Error(`Missing ${name}`);return value;}
function integer(name:string,fallback:number) {const value=Number(process.env[name]??fallback);if(!Number.isSafeInteger(value)||value<=0)throw new Error(`Invalid ${name}`);return value;}
async function main() {
  const demo=process.argv.includes('--demo');
  const port=integer('PORT',3000),host=(process.env.HOST??'127.0.0.1').replace(/^\[(.*)\]$/,'$1');
  if(port>65535)throw new Error('Invalid PORT');
  const timezone=process.env.SOLARIS_TIMEZONE??'Asia/Shanghai';
  new Intl.DateTimeFormat('en',{timeZone:timezone}).format();
  let service:Awaited<ReturnType<typeof createMacroService>>|undefined;
  let knowledgeServer:Awaited<ReturnType<typeof createFinanceKnowledgeServer>>|undefined;
  let store,token:string|undefined;
  if(demo) {
    if(!['127.0.0.1','::1','localhost'].includes(host))throw new Error('Demo must bind to loopback');
    store=demoStore();
  } else {
    token=required('SOLARIS_API_TOKEN');if(token.length<24)throw new Error('SOLARIS_API_TOKEN needs at least 24 characters');
    const modelId=required('SOLARIS_MODEL'),maxOutputTokens=integer('SOLARIS_MAX_OUTPUT_TOKENS',131072),contextTokens=integer('SOLARIS_CONTEXT_TOKENS',1000000);
    const marketClosures=parseMarketClosures(process.env.SOLARIS_MARKET_CLOSURES);
    const outputLimitField=process.env.SOLARIS_OUTPUT_LIMIT_FIELD??'max_completion_tokens';
    if(outputLimitField!=='max_tokens'&&outputLimitField!=='max_completion_tokens')throw new Error('Invalid SOLARIS_OUTPUT_LIMIT_FIELD');
    if(contextTokens<65536||maxOutputTokens<4096||maxOutputTokens>=contextTokens-2048)throw new Error('Macro research requires at least 65536 context tokens and 4096 output tokens');
    required('SOLARIS_LLM_KEY');
    const provider=process.env.SOLARIS_MARKET_PROVIDER??'fmp';
    if(!['fmp','yahoo'].includes(provider))throw new Error('Invalid SOLARIS_MARKET_PROVIDER');
    const fmpKey=provider==='fmp'?required('FMP_API_KEY'):undefined;
    let knowledge: {url:string;token:string;documentCount:number}|undefined;
    const knowledgeRoot=process.env.SOLARIS_KNOWLEDGE_DIR;
    if(knowledgeRoot) {
      const knowledgeHost=host,knowledgePort=integer('SOLARIS_MCP_PORT',3001);
      if(knowledgePort>65535)throw new Error('Invalid SOLARIS_MCP_PORT');
      try {
        knowledgeServer=await createFinanceKnowledgeServer({root:knowledgeRoot,token,host:knowledgeHost,port:knowledgePort});
        const boundPort=new URL(knowledgeServer.url).port;
        const wildcard=knowledgeHost==='0.0.0.0'||knowledgeHost==='::';
        const connectHost=wildcard?(isIP(knowledgeHost)===6?'::1':'127.0.0.1'):knowledgeHost.replace(/^\[(.*)\]$/,'$1');
        const urlHost=connectHost.includes(':')?`[${connectHost}]`:connectHost;
        knowledge={url:`http://${urlHost}:${boundPort}/mcp`,token,documentCount:knowledgeServer.documentCount};
      } catch(error) {await knowledgeServer?.close();throw error;}
    }
    try {
      service=await createMacroService({dataDir:process.env.SOLARIS_DATA_DIR??'data',timezone,marketClosures,
        implementationHash:await macroImplementationHash(),
        provider:{id:'primary',type:'chat-completions',baseUrl:required('SOLARIS_ENDPOINT'),auth:{scheme:'bearer',credentialRef:'primary-key'},outputLimitField,models:[{id:modelId,contextTokens,maxOutputTokens}]},
        modelId,maxOutputTokens,resolveKey:()=>required('SOLARIS_LLM_KEY'),deepseekKey:required('DEEPSEEK_API_KEY'),fmpKey,...(knowledge?{knowledge}:{})});
    } catch(error) {await knowledgeServer?.close();throw error;}
    store=service.store;
  }
  let server:Awaited<ReturnType<typeof createMacroHttpServer>>;
  try {server=await createMacroHttpServer({store,token,demo,status:()=>service?service.status():Promise.resolve({timezone,mode:'demo',jobs:[{kind:'hourly',status:'disabled'},{kind:'daily',status:'disabled'}],knowledge:{enabled:false,documentCount:0},publicationErrors:[]})});}
  catch(error) {try{if(service)await service.close();else store.close();}finally{await knowledgeServer?.close();}throw error;}
  let closing:Promise<void>|undefined;
  const close=()=>closing??=(async()=>{server.close();server.closeAllConnections();try{if(service)await service.close();else store.close();}finally{await knowledgeServer?.close();}})();
  server.once('error',()=>{void close().finally(()=>{process.stderr.write('Macro HTTP listener failed.\n');process.exitCode=1;});});
  server.listen(port,host,()=>process.stdout.write(`Solaris macro ${demo?'DEMO (fictional data)':'live'}: http://${host}:${port}\n`));
  process.once('SIGTERM',()=>void close());process.once('SIGINT',()=>void close());
}
main().catch(error=>{process.stderr.write(`Macro startup failed: ${error instanceof Error&&/^(Missing|Invalid|Demo|Macro research|SOLARIS_API_TOKEN)/.test(error.message)?error.message:'check configuration and data volume'}\n`);process.exitCode=1;});
