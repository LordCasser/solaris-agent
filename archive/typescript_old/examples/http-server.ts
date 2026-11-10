import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import type { AgentServer } from '../src/core.js';
import type { ConfigurationValues, Json, Principal, SessionActivityEvent } from '../src/types.js';
import { ServiceError } from '../src/util.js';

// Reference delivery layer: the example keeps small helpers local instead of widening the SDK surface.
function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new ServiceError('invalid-object');
  return value as Record<string, unknown>;
}
function keys(value: unknown, allowed: string[]): void {
  if (Object.keys(object(value)).some(k => !allowed.includes(k))) throw new ServiceError('unsupported-configuration');
}
async function bounded<T>(fn: (signal: AbortSignal) => Promise<T> | T, timeoutMs: number, outer?: AbortSignal): Promise<T> {
  const controller = new AbortController();
  const signal = outer ? AbortSignal.any([outer, controller.signal]) : controller.signal;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let abort: (() => void) | undefined;
  try {
    return await Promise.race([
      Promise.resolve().then(() => { signal.throwIfAborted(); return fn(signal); }),
      new Promise<never>((_, reject) => {
        abort = () => reject(signal.reason);
        if (signal.aborted) return abort();
        signal.addEventListener('abort', abort, { once: true });
        timer = setTimeout(() => controller.abort(new ServiceError('timeout', 503)), timeoutMs);
      }),
    ]);
  } finally { clearTimeout(timer); if (abort) signal.removeEventListener('abort', abort); }
}

export function createHttpServer(core: AgentServer, authenticate: (request: IncomingMessage) => Promise<Principal | undefined> | Principal | undefined) {
  const send=(response:ServerResponse,status:number,value:unknown)=>{
    response.writeHead(status,{'content-type':'application/json; charset=utf-8','cache-control':'no-store'});
    response.end(JSON.stringify(value));
  };
  const identity=async(request:IncomingMessage,signal?:AbortSignal)=>{
    const principal=await bounded(()=>authenticate(request),5000,signal);
    if(!principal)throw new ServiceError('unauthenticated',401);
    return principal;
  };
  const sameIdentity = (a:Principal,b:Principal) => a.id===b.id && a.namespace===b.namespace && a.scope===b.scope;
  async function body(request:IncomingMessage) {
    if(!/^application\/json(?:;|$)/i.test(request.headers['content-type']??''))throw new ServiceError('json-required',415);
    const chunks:Buffer[]=[];let size=0;
    for await(const chunk of request) {
      size+=chunk.length;if(size>128*1024)throw new ServiceError('body-too-large',413);chunks.push(chunk);
    }
    try { return object(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
    catch {throw new ServiceError('invalid-json');}
  }
  return createServer({requestTimeout:15_000,headersTimeout:10_000},(request,response)=>{
    void (async()=>{
      const principal=await identity(request);
      const url=new URL(request.url??'/', 'http://localhost');
      const parts=url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
      if(parts[0]!=='channels'||parts[2]!=='sessions'||parts.length<3||parts.length>7)throw new ServiceError('not-found',404);
      const channel=parts[1],sessionId=parts[3],resource=parts[4],requestId=parts[5],events=parts[6];
      const method=request.method??'GET';
      const allowed = !sessionId ? ['GET'] : !resource ? ['GET','PUT','DELETE'] : resource==='inputs' && !requestId ? ['GET','POST'] : resource==='inputs' && requestId && (!events||events==='events') ? ['GET'] : resource==='responses'&&requestId&&!events?['GET'] : resource==='context'&&!requestId?['GET'] : (resource==='messages'||resource==='safe-points'||resource==='usage'||resource==='activity'||resource==='events') && !requestId ? ['GET'] : resource==='configuration'&&!requestId?['GET','PUT'] : resource==='rewinds'&&!requestId?['POST'] : resource==='rebind'&&!requestId?['POST'] : resource==='cancellations' && !requestId ? ['POST'] : [];
      if(!allowed.length)throw new ServiceError('not-found',404);
      if(!allowed.includes(method)){response.setHeader('Allow',allowed.join(', '));throw new ServiceError('method-not-allowed',405);}
      if(!sessionId) {
        const limit=url.searchParams.has('limit')?Number(url.searchParams.get('limit')):undefined;
        send(response,200,await core.listSessions({channel,principal,...(limit!==undefined?{limit}:{}),...(url.searchParams.has('cursor')?{cursor:url.searchParams.get('cursor')!}:{})}));return;
      }
      if(method==='PUT'&&!resource) {
        const value=await body(request);keys(value,['metadata']);
        if(Object.hasOwn(value,'metadata')&&(!value.metadata||typeof value.metadata!=='object'||Array.isArray(value.metadata)))throw new ServiceError('invalid-metadata');
        const session=await core.createSession({channel,sessionId,principal,...(Object.hasOwn(value,'metadata')?{metadata:value.metadata as {[key:string]:Json}}:{})});
        if(session.created)response.setHeader('Location',url.pathname);
        send(response,session.created?201:200,await session.view());return;
      }
      if(method==='DELETE'&&!resource) {
        await core.deleteSession({channel,sessionId,principal});response.writeHead(204,{'cache-control':'no-store'}).end();return;
      }
      const session=await core.openSession({channel,sessionId,principal,...(resource==='cancellations'?{access:'cancel' as const}:resource==='configuration'&&method==='PUT'||resource==='rebind'?{access:'configure' as const}:{})});
      if(!resource){send(response,200,await session.view());return;}
      if(resource==='configuration') {
        if(url.searchParams.size)throw new ServiceError('invalid-configuration');
        if(method==='GET'){send(response,200,await session.configuration());return;}
        const value=await body(request);
        if(Object.keys(value).some(key=>!['values','branchId'].includes(key))||!Object.hasOwn(value,'values'))throw new ServiceError('invalid-configuration');
        send(response,200,await session.configure(value as {values:ConfigurationValues;branchId?:string}));return;
      }
      if(resource==='rebind') {
        if(url.searchParams.size)throw new ServiceError('invalid-rebind');
        const value=await body(request);keys(value,['expectedHead','implementationHash']);const expected=object(value.expectedHead);keys(expected,['branchId','head']);
        if(typeof expected.branchId!=='string'||typeof expected.head!=='string'||typeof value.implementationHash!=='string')throw new ServiceError('invalid-rebind');
        send(response,200,await session.rebind({expectedHead:{branchId:expected.branchId,head:expected.head},implementationHash:value.implementationHash}));return;
      }
      if(resource==='usage') {
        if([...url.searchParams.keys()].some(key=>!['requestId','investigationRef'].includes(key))||['requestId','investigationRef'].some(key=>url.searchParams.getAll(key).length>1))throw new ServiceError('invalid-usage-scope');
        if(!sameIdentity(await identity(request),principal))throw new ServiceError('forbidden',403);
        const result=await session.usage(Object.fromEntries(url.searchParams));
        send(response,200,result);return;
      }
      if(resource==='activity') {
        if([...url.searchParams.keys()].some(key=>key!=='conversationId')||url.searchParams.getAll('conversationId').length>1)throw new ServiceError('invalid-activity-scope');
        send(response,200,await session.activity(url.searchParams.has('conversationId')?{conversationId:url.searchParams.get('conversationId')!}:{}));return;
      }
      if(resource==='responses'&&requestId) {
        if(url.searchParams.size)throw new ServiceError('invalid-response-scope');
        send(response,200,await session.response(requestId));return;
      }
      if(resource==='context') {
        if([...url.searchParams.keys()].some(key=>key!=='requestRef')||url.searchParams.getAll('requestRef').length!==1||!url.searchParams.get('requestRef'))throw new ServiceError('invalid-context-scope');
        send(response,200,await session.context(url.searchParams.get('requestRef')!));return;
      }
      if(resource==='events') {
        if([...url.searchParams.keys()].some(key=>key!=='conversationId')||url.searchParams.getAll('conversationId').length>1)throw new ServiceError('invalid-activity-scope');
        const conversationId=url.searchParams.get('conversationId')??undefined;
        // Authenticate the complete initial projection before committing SSE headers.
        await session.activity(conversationId===undefined?{}:{conversationId});
        const controller=new AbortController(),close=()=>controller.abort(new ServiceError('observation-closed',503));
        response.once('close',close);let writing=Promise.resolve(),heartbeatPending=false;
        const write=(event:SessionActivityEvent)=>{
          const next=writing.then(async()=>{
            const current=await identity(request,controller.signal);if(!sameIdentity(current,principal))throw new ServiceError('forbidden',403);
            await session.activity(conversationId===undefined?{}:{conversationId});controller.signal.throwIfAborted();
            if(!response.headersSent)response.writeHead(200,{'content-type':'text/event-stream; charset=utf-8','cache-control':'no-store','x-accel-buffering':'no'});
            if(!response.write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`))await bounded(signal=>once(response,'drain',{signal}),5000,controller.signal);
          });writing=next.catch(()=>{close();});return next;
        };
        const heartbeat=setInterval(()=>{
          if(!response.headersSent||response.writableEnded||controller.signal.aborted||heartbeatPending)return;
          heartbeatPending=true;void writing.then(async()=>{const current=await identity(request,controller.signal);if(!sameIdentity(current,principal))throw new ServiceError('forbidden',403);await session.activity(conversationId===undefined?{}:{conversationId});controller.signal.throwIfAborted();if(!response.write(': keep-alive\n\n'))await bounded(signal=>once(response,'drain',{signal}),5000,controller.signal);}).catch(()=>{if(!response.writableEnded)response.destroy();}).finally(()=>{heartbeatPending=false;});
        },15_000);
        try {for await(const event of session.watch({...(conversationId===undefined?{}:{conversationId}),signal:controller.signal}))await write(event);response.end();}
        finally {clearInterval(heartbeat);controller.abort();response.off('close',close);}
        return;
      }
      if(resource==='cancellations') {
        const value=await body(request);keys(value,['turnId','branchId']);
        if(value.turnId!==undefined&&typeof value.turnId!=='string')throw new ServiceError('invalid-turn-id');
        send(response,200,await session.cancel({...(value.turnId===undefined?{}:{turnId:value.turnId}),...(typeof value.branchId==='string'?{branchId:value.branchId}:{})}));return;
      }
      const pageOptions=()=>({
        ...(url.searchParams.has('limit')?{limit:Number(url.searchParams.get('limit'))}:{}),
        ...(url.searchParams.has('cursor')?{cursor:url.searchParams.get('cursor')!}:{}),
      });
      if(resource==='rewinds'){const value=await body(request);keys(value,['operationId','pointId','expectedHead']);const expected=object(value.expectedHead);keys(expected,['branchId','head']);if(typeof value.operationId!=='string'||typeof value.pointId!=='string'||typeof expected.branchId!=='string'||typeof expected.head!=='string')throw new ServiceError('invalid-rewind');const receipt=await session.rewind({operationId:value.operationId,pointId:value.pointId,expectedHead:{branchId:expected.branchId,head:expected.head}});send(response,receipt.created?201:200,receipt);return;}
      if(resource==='safe-points'){send(response,200,await session.safePoints({...pageOptions(),...(url.searchParams.has('branchId')?{branchId:url.searchParams.get('branchId')!}:{})}));return;}
      if(resource==='messages') {
        send(response,200,await session.messages({
          ...pageOptions(),
          ...(url.searchParams.has('branchId')?{branchId:url.searchParams.get('branchId')!}:{}),
          ...(url.searchParams.has('head')?{head:url.searchParams.get('head')!}:{}),
          ...(url.searchParams.has('untilCommit')?{untilCommit:Number(url.searchParams.get('untilCommit'))}:{}),
        }).catch(error=>{if(error instanceof ServiceError&&error.code==='unsupported-capability')throw new ServiceError('not-found',404);throw error;}));return;
      }
      if(method==='POST') {
        const value=await body(request);keys(value,['requestId','content','mode','branchId','continuation']);
        if(typeof value.requestId!=='string')throw new ServiceError('invalid-input');
        if(value.mode!==undefined&&typeof value.mode!=='string')throw new ServiceError('invalid-input-mode');
        const receipt=await session.submit({requestId:value.requestId,...(Object.hasOwn(value,'content')?{content:value.content as Json}:{}),...(typeof value.branchId==='string'?{branchId:value.branchId}:{}),...(Object.hasOwn(value,'continuation')?{continuation:value.continuation as true}:{}),...(value.mode!==undefined?{mode:value.mode as 'followUp'}:{})});
        // A disconnect or loss of read permission does not roll back this acceptance.
        if(!sameIdentity(await identity(request),principal))throw new ServiceError('forbidden',403);
        await session.findInput(receipt.requestId);
        if(receipt.created)response.setHeader('Location',`${url.pathname}/${encodeURIComponent(receipt.requestId)}`);
        send(response,receipt.created?202:200,receipt.input);return;
      }
      if(!requestId){send(response,200,await session.listInputs(pageOptions()));return;}
      if(!events){const input=await session.findInput(requestId);if(!input)throw new ServiceError('input-not-found',404);send(response,200,input);return;}
      const controller=new AbortController();
      const close=()=>controller.abort(new ServiceError('observation-closed',503));
      response.once('close',close);
      let writing=Promise.resolve(),heartbeatPending=false;
      // Events and heartbeats share one bounded authorization/write path.
      const write=(text:string)=>{
        const next=writing.then(async()=>{
          const current=await identity(request,controller.signal);
          if(!sameIdentity(current,principal))throw new ServiceError('forbidden',403);
          await session.findInput(requestId);
          controller.signal.throwIfAborted();
          if(!response.headersSent)response.writeHead(200,{'content-type':'text/event-stream; charset=utf-8','cache-control':'no-store','x-accel-buffering':'no'});
          if(!response.write(text))await bounded(signal=>once(response,'drain',{signal}),5000,controller.signal);
        });
        writing=next.catch(()=>{close();});
        return next;
      };
      const heartbeat=setInterval(()=>{
        if(!response.headersSent||response.writableEnded||controller.signal.aborted||heartbeatPending)return;
        heartbeatPending=true;
        void write(': keep-alive\n\n').catch(()=>{if(!response.writableEnded)response.destroy();}).finally(()=>{heartbeatPending=false;});
      },15_000);
      try {
        // Fetch and authorize the first snapshot before sending SSE headers.
        for await(const event of session.watch({requestId,signal:controller.signal})) {
          await write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
        }
        response.end();
      } finally {clearInterval(heartbeat);controller.abort();response.off('close',close);}
    })().catch(error=>{
      if(response.headersSent){response.destroy();return;}
      const safe=error instanceof ServiceError?error:new ServiceError('internal-error',500);
      if(!response.destroyed)send(response,safe.status,{error:{code:safe.code,message:safe.code,...(safe.details?{details:safe.details}:{})}});
    });
  });
}
