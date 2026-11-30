import { timingSafeEqual } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { createServer, type IncomingMessage } from 'node:http';
import { gzipSync } from 'node:zlib';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { MacroStore } from './store.js';
import type { Kind } from './types.js';

type Asset={body:Buffer;gzip?:Buffer;mime:string;immutable:boolean};
const dayPattern=/^\d{4}-\d{2}-\d{2}$/;

function asset(body:Buffer,mime:string,path:string):Asset {
  const compressed=mime==='text/html'||mime==='text/javascript'||mime==='text/css'?body.length>=256?gzipSync(body):undefined:undefined;
  return {body,...(compressed&&compressed.length<body.length?{gzip:compressed}:{}),mime,immutable:/-[A-Za-z0-9_-]{8,}\./.test(path)};
}

function acceptsGzip(header:string|undefined) {
  if(!header)return false;
  let gzip:number|undefined,wildcard:number|undefined;
  for(const part of header.split(',')) {
    const [token,...parameters]=part.trim().split(';');
    if(!token)continue;
    let quality=1;
    const qualityParameter=parameters.map(value=>value.trim()).find(value=>/^q\s*=/i.test(value));
    if(qualityParameter) {
      const value=Number(qualityParameter.slice(qualityParameter.indexOf('=')+1));
      quality=Number.isFinite(value)&&value>=0&&value<=1?value:0;
    }
    if(token.trim().toLowerCase()==='gzip')gzip=quality;
    else if(token.trim()==='*')wildcard=quality;
  }
  return (gzip??wildcard??0)>0;
}

async function loadAssets() {
  const root=fileURLToPath(new URL('web/',import.meta.url)),assets=new Map<string,Asset>();
  const html=await readFile(join(root,'index.html'));
  assets.set('/',asset(html,'text/html','/'));
  async function visit(directory:string,prefix:string):Promise<void> {
    for(const entry of await readdir(directory,{withFileTypes:true})) {
      if(entry.isDirectory()) {await visit(join(directory,entry.name),`${prefix}/${entry.name}`);continue;}
      if(!entry.isFile()||(prefix!=='/assets'&&!prefix.startsWith('/assets/')))continue;
      const mime=entry.name.endsWith('.js')?'text/javascript':entry.name.endsWith('.css')?'text/css':entry.name.endsWith('.woff2')?'font/woff2':entry.name.endsWith('.woff')?'font/woff':undefined;
      if(!mime||!/^[-\w.]+\.(?:js|css|woff2?)$/.test(entry.name))continue;
      const path=`${prefix}/${entry.name}`;
      assets.set(path,asset(await readFile(join(directory,entry.name)),mime,path));
    }
  }
  try {await visit(join(root,'assets'),'/assets');}catch(error){if((error as NodeJS.ErrnoException).code!=='ENOENT')throw error;}
  return assets;
}

function isDate(value:string) {
  if(!dayPattern.test(value))return false;
  const date=new Date(`${value}T00:00:00.000Z`);
  return Number.isFinite(date.getTime())&&date.toISOString().slice(0,10)===value;
}

const bodyLimit=64*1024;
const getRoutes=new Set(['/healthz','/api/status','/api/latest','/api/threads','/api/activity','/api/reports']);
const postRoutes=new Set(['/api/reports/queries','/api/reports/lookups','/api/market-history/queries']);

function errorBody(code:string,message:string,details?:string[]) {
  return {error:{code,message,...(details?.length?{details}:{})}};
}

function singleHeader(value:string|string[]|undefined) {
  return typeof value==='string'?value:undefined;
}

function isJsonType(value:string|undefined) {
  if(!value)return false;
  return value.split(';',1)[0].trim().toLowerCase()==='application/json';
}

async function readBody(request:IncomingMessage,limit:number) {
  const declared=singleHeader(request.headers['content-length']);
  if(declared!==undefined) {
    if(!/^\d+$/.test(declared))return {invalidLength:true as const};
    if(Number(declared)>limit)return {tooLarge:true as const};
  }
  const chunks:Buffer[]=[];
  let size=0;
  for await(const chunk of request) {
    const buffer=Buffer.isBuffer(chunk)?chunk:Buffer.from(chunk);
    size+=buffer.length;
    if(size>limit)return {tooLarge:true as const};
    chunks.push(buffer);
  }
  return {body:Buffer.concat(chunks)};
}

export async function createMacroHttpServer(options:{store:MacroStore;status:()=>Promise<unknown>;token?:string;demo?:boolean}) {
  if(!options.demo&&(!options.token||options.token.length<24))throw new Error('invalid-access-token');
  const assets=await loadAssets(),expected=Buffer.from(options.token??'');
  return createServer({requestTimeout:15_000,headersTimeout:10_000},async (request,response)=>{
    response.setHeader('x-content-type-options','nosniff');response.setHeader('referrer-policy','no-referrer');
    response.setHeader('content-security-policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    response.setHeader('cache-control','no-store');
    const method=(request.method??'GET').toUpperCase();
    const send=(status:number,value:unknown)=>{
      const body=JSON.stringify(value);
      response.writeHead(status,{'content-type':'application/json; charset=utf-8','content-length':Buffer.byteLength(body)});
      response.end(method==='HEAD'?undefined:body);
    };
    const fail=(status:number,code:string,message:string,details?:string[])=>{
      if(status===401)response.setHeader('www-authenticate','Bearer');
      send(status,errorBody(code,message,details));
      if(status===413)response.on('finish',()=>request.destroy());
    };
    try {
      const rawUrl=request.url??'/';
      let rawPathname:string;
      try {rawPathname=decodeURIComponent(rawUrl.split('?')[0]||'/');}catch{fail(400,'invalid-path','Invalid path');return;}
      if(!rawPathname.startsWith('/')||rawPathname.split(/[\\/]/).some(segment=>segment==='.'||segment==='..')){fail(404,'not-found','Not found');return;}
      let url:URL;
      try {url=new URL(rawUrl,'http://localhost');}catch{fail(400,'invalid-url','Invalid URL');return;}
      const query=url.search.length>0;
      if(method==='GET'||method==='HEAD') {
        if(query){request.resume();fail(400,'invalid-query','GET requests cannot include a query string or body');return;}
        const read=await readBody(request,bodyLimit);
        if('invalidLength' in read){fail(400,'invalid-body','Request body is not valid JSON');return;}
        if('tooLarge' in read){fail(413,'body-too-large','Request body exceeds 64KiB');return;}
        if(read.body.length){fail(400,'invalid-query','GET requests cannot include a query string or body');return;}
      }
      if(url.pathname==='/'||url.pathname.startsWith('/assets/')) {
        let assetPath:string;
        try {assetPath=decodeURIComponent(url.pathname);}catch{fail(400,'invalid-path','Invalid path');return;}
        const file=assets.get(assetPath);
        if(!file){fail(404,'not-found','Not found');return;}
        if(method!=='GET'&&method!=='HEAD'){response.setHeader('allow','GET, HEAD');fail(405,'method-not-allowed','Method not allowed');return;}
        const encoding=singleHeader(request.headers['accept-encoding']);
        const body=file.gzip&&acceptsGzip(encoding)?file.gzip:file.body;
        response.setHeader('vary','Accept-Encoding');
        response.writeHead(200,{
          'content-type':`${file.mime}${file.mime.startsWith('text/')?'; charset=utf-8':''}`,
          'content-length':body.length,
          'cache-control':file.immutable?'public, max-age=31536000, immutable':'no-store',
          ...(body===file.gzip?{'content-encoding':'gzip'}:{}),
        });
        response.end(method==='HEAD'?undefined:body);return;
      }
      const allow=getRoutes.has(url.pathname)?'GET':postRoutes.has(url.pathname)?'POST':undefined;
      if(!allow) {
        if(url.pathname.startsWith('/api/')&&(method==='GET'||method==='POST'||method==='HEAD')&&!authorized()){fail(401,'unauthorized','Unauthorized');return;}
        fail(404,'not-found','Not found');return;
      }
      if(method!==allow){response.setHeader('allow',allow);fail(405,'method-not-allowed','Method not allowed');return;}
      if(url.pathname!=='/healthz'&&!authorized()){fail(401,'unauthorized','Unauthorized');return;}
      if(method==='GET') {
        if(url.pathname==='/healthz'){send(200,{status:'ok',mode:options.demo?'demo':'live'});return;}
        if(url.pathname==='/api/status'){send(200,await options.status());return;}
        if(url.pathname==='/api/latest'){send(200,{hourly:options.store.latest('hourly')??null,daily:options.store.latest('daily')??null,market:options.store.latestMarket()??null,heldInformation:options.store.heldInformation(),activeThreads:options.store.activeThreads(12)});return;}
        if(url.pathname==='/api/threads'){send(200,{items:options.store.listThreads(24)});return;}
        if(url.pathname==='/api/activity'){send(200,options.store.activity({now:Date.now(),timezone:await projectionTimezone(),days:365}));return;}
        send(200,options.store.list({limit:30}));return;
      }
      if(query){request.resume();fail(400,'invalid-query','Query string is not allowed');return;}
      if(!isJsonType(singleHeader(request.headers['content-type']))){request.resume();fail(415,'unsupported-media-type','Content-Type must be application/json');return;}
      const read=await readBody(request,bodyLimit);
      if('invalidLength' in read){fail(400,'invalid-body','Request body is not valid JSON');return;}
      if('tooLarge' in read){fail(413,'body-too-large','Request body exceeds 64KiB');return;}
      let parsed:unknown;
      try {parsed=JSON.parse(read.body.toString('utf8'));}
      catch {fail(400,'invalid-body','Request body is not valid JSON');return;}
      if(parsed===null||typeof parsed!=='object'||Array.isArray(parsed)){fail(400,'invalid-body','Request body must be a JSON object');return;}
      const value=parsed as Record<string,unknown>;
      if(url.pathname==='/api/reports/queries') {
        const unknown=unknownFields(value,['kind','before','limit','day']);
        if(unknown){fail(422,'unknown-field','Unknown field',unknown);return;}
        const queryValue=reportsQuery(value);
        if(typeof queryValue==='string'){fail(422,'invalid-value',`Invalid ${queryValue}`);return;}
        if(queryValue.day) {
          const {kind,before,limit,day}=queryValue,timezone=await projectionTimezone();
          send(200,options.store.listByDay({...(kind?{kind}:{}),...(before!==undefined?{before}:{}),limit,day,timezone}));return;
        }
        send(200,options.store.list({...(queryValue.kind?{kind:queryValue.kind}:{}),...(queryValue.before!==undefined?{before:queryValue.before}:{}),limit:queryValue.limit}));return;
      }
      if(url.pathname==='/api/reports/lookups') {
        const unknown=unknownFields(value,['id']);
        if(unknown){fail(422,'unknown-field','Unknown field',unknown);return;}
        if(typeof value.id!=='string'||value.id.length<1||value.id.length>2048){fail(422,'invalid-value','Invalid id');return;}
        const report=options.store.report(value.id);
        if(!report){fail(404,'not-found','Report not found');return;}
        send(200,report);return;
      }
      const unknown=unknownFields(value,['symbol','days']);
      if(unknown){fail(422,'unknown-field','Unknown field',unknown);return;}
      const market=marketQuery(value);
      if(typeof market==='string'){fail(422,'invalid-value',`Invalid ${market}`);return;}
      const history=options.store.marketHistory({...market,now:Date.now()});
      if(!history){fail(404,'not-found','Market history not found');return;}
      send(200,history);
    }catch{if(!response.headersSent)fail(503,'service-unavailable','Service unavailable');else response.end();}

    function authorized() {
      if(options.demo)return true;
      const supplied=Buffer.from(request.headers.authorization?.startsWith('Bearer ')?request.headers.authorization.slice(7):'');
      return supplied.length===expected.length&&timingSafeEqual(supplied,expected);
    }
    async function projectionTimezone() {
      const status=await options.status() as {timezone?:string}|undefined;
      const timezone=typeof status?.timezone==='string'?status.timezone:'UTC';
      new Intl.DateTimeFormat('en',{timeZone:timezone});
      return timezone;
    }
  });
}

function unknownFields(value:Record<string,unknown>,allowed:readonly string[]) {
  const names=Object.keys(value).filter(key=>!allowed.includes(key));
  return names.length?names:undefined;
}

function reportsQuery(value:Record<string,unknown>):{kind?:Kind;before?:number;limit:number;day?:string}|string {
  let kind:Kind|undefined,before:number|undefined,limit=30,day:string|undefined;
  if('kind' in value) {
    if(value.kind!=='hourly'&&value.kind!=='daily')return 'kind';
    kind=value.kind;
  }
  if('before' in value) {
    if(typeof value.before!=='number'||!Number.isSafeInteger(value.before)||value.before<1)return 'before';
    before=value.before;
  }
  if('limit' in value) {
    if(typeof value.limit!=='number'||!Number.isSafeInteger(value.limit)||value.limit<1||value.limit>100)return 'limit';
    limit=value.limit;
  }
  if('day' in value) {
    if(typeof value.day!=='string'||!isDate(value.day))return 'day';
    day=value.day;
  }
  return {limit,...(kind?{kind}:{}),...(before!==undefined?{before}:{}),...(day?{day}:{})};
}

function marketQuery(value:Record<string,unknown>):{symbol:string;days:number}|string {
  if(typeof value.symbol!=='string'||value.symbol.length<1||value.symbol.length>128)return 'symbol';
  if(!('days' in value))return {symbol:value.symbol,days:7};
  if(typeof value.days!=='number'||!Number.isSafeInteger(value.days)||value.days<1||value.days>30)return 'days';
  return {symbol:value.symbol,days:value.days};
}
