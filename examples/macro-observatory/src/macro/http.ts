import { timingSafeEqual } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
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

export async function createMacroHttpServer(options:{store:MacroStore;status:()=>Promise<unknown>;token?:string;demo?:boolean}) {
  if(!options.demo&&(!options.token||options.token.length<24))throw new Error('invalid-access-token');
  const assets=await loadAssets(),expected=Buffer.from(options.token??'');
  return createServer({requestTimeout:15_000,headersTimeout:10_000},async (request,response)=>{
    response.setHeader('x-content-type-options','nosniff');response.setHeader('referrer-policy','no-referrer');
    response.setHeader('content-security-policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    response.setHeader('cache-control','no-store');
    const send=(status:number,value:unknown)=>{
      const body=JSON.stringify(value);
      response.writeHead(status,{'content-type':'application/json; charset=utf-8','content-length':Buffer.byteLength(body)});
      response.end(request.method==='HEAD'?undefined:body);
    };
    try {
      if(request.method!=='GET'&&request.method!=='HEAD'){response.setHeader('allow','GET, HEAD');send(405,{error:'method-not-allowed'});return;}
      let rawPathname:string;
      try {rawPathname=decodeURIComponent((request.url??'/').split('?')[0]);}catch{send(400,{error:'invalid-path'});return;}
      if(rawPathname.split(/[\\/]/).some(segment=>segment==='.'||segment==='..')){send(404,{error:'not-found'});return;}
      let url:URL;
      try {url=new URL(request.url??'/','http://localhost');}catch{send(400,{error:'invalid-url'});return;}
      if(url.pathname==='/healthz'){send(200,{status:'ok',mode:options.demo?'demo':'live'});return;}
      let assetPath:string;
      try {assetPath=decodeURIComponent(url.pathname);}catch{send(400,{error:'invalid-path'});return;}
      const asset=assets.get(assetPath);
      if(asset){
        const body=asset.gzip&&acceptsGzip(request.headers['accept-encoding'])?asset.gzip:asset.body;
        response.setHeader('vary','Accept-Encoding');
        response.writeHead(200,{
          'content-type':`${asset.mime}${asset.mime.startsWith('text/')?'; charset=utf-8':''}`,
          'content-length':body.length,
          'cache-control':asset.immutable?'public, max-age=31536000, immutable':'no-store',
          ...(body===asset.gzip?{'content-encoding':'gzip'}:{}),
        });
        response.end(request.method==='HEAD'?undefined:body);return;
      }
      if(!url.pathname.startsWith('/api/')){send(404,{error:'not-found'});return;}
      const supplied=Buffer.from(request.headers.authorization?.startsWith('Bearer ')?request.headers.authorization.slice(7):'');
      if(!options.demo&&(supplied.length!==expected.length||!timingSafeEqual(supplied,expected))){send(401,{error:'unauthorized'});return;}
      if(url.pathname==='/api/status'){send(200,await options.status());return;}
      if(url.pathname==='/api/latest'){await options.status();send(200,{hourly:options.store.latest('hourly')??null,daily:options.store.latest('daily')??null,market:options.store.latestMarket()??null,heldInformation:options.store.heldInformation()});return;}
      if(url.pathname==='/api/activity') {
        const status=await options.status() as {timezone?:string};
        const timezone=status?.timezone??'UTC';
        new Intl.DateTimeFormat('en',{timeZone:timezone});
        send(200,options.store.activity({now:Date.now(),timezone,days:365}));return;
      }
      if(url.pathname==='/api/market-history') {
        const symbol=url.searchParams.get('symbol')??'',rawDays=url.searchParams.get('days'),days=rawDays===null?7:Number(rawDays);
        if(!symbol||symbol.length>128||!Number.isSafeInteger(days)||days<1||days>30){send(400,{error:'invalid-query'});return;}
        const history=options.store.marketHistory({symbol,days,now:Date.now()});
        send(history?200:404,history??{error:'not-found'});return;
      }
      if(url.pathname==='/api/reports') {
        const kind=url.searchParams.get('kind'),before=url.searchParams.has('before')?Number(url.searchParams.get('before')):undefined,limit=Number(url.searchParams.get('limit')??30),day=url.searchParams.get('day');
        if((kind!==null&&!['hourly','daily'].includes(kind))||!Number.isSafeInteger(limit)||limit<1||limit>100||(before!==undefined&&(!Number.isSafeInteger(before)||before<1))||(day!==null&&!isDate(day))){send(400,{error:'invalid-query'});return;}
        if(day!==null) {
          const status=await options.status() as {timezone?:string};
          const timezone=status?.timezone??'UTC';
          new Intl.DateTimeFormat('en',{timeZone:timezone});
          send(200,options.store.listByDay({...(kind?{kind:kind as Kind}:{}),before,limit,day,timezone}));return;
        }
        send(200,options.store.list({...(kind?{kind:kind as Kind}:{}),before,limit}));return;
      }
      if(url.pathname.startsWith('/api/reports/')) {
        let id:string;try{id=decodeURIComponent(url.pathname.slice('/api/reports/'.length));}catch{send(400,{error:'invalid-id'});return;}
        const report=options.store.report(id);send(report?200:404,report??{error:'not-found'});return;
      }
      send(404,{error:'not-found'});
    }catch{if(!response.headersSent)send(503,{error:'service-unavailable'});else response.end();}
  });
}
