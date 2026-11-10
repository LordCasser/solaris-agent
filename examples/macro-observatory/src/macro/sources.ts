import { createHash } from 'node:crypto';
import type { Quote, Source } from './types.js';
import { DAY } from './types.js';
import { fetchPublicMarketQuote } from './market-data.js';

export const instruments = [
  ['EURUSD=X','欧元 / 美元','fx'],['CNY=X','美元 / 人民币','fx'],['JPY=X','美元 / 日元','fx'],['GBPUSD=X','英镑 / 美元','fx'],
  ['^GSPC','标普 500','equity'],['^IXIC','纳斯达克综合','equity'],['000300.SS','沪深 300','equity'],['^HSI','恒生指数','equity'],['^STOXX50E','欧元区 STOXX 50','equity'],
  ['GC=F','COMEX 黄金期货','commodity'],['CL=F','WTI 原油期货','commodity'],['BZ=F','布伦特原油期货','commodity'],['HG=F','COMEX 铜期货','commodity'],
] as const;
export type Fetch = typeof fetch;
const fmpSymbols:Record<string,string>={'EURUSD=X':'EURUSD','CNY=X':'USDCNY','JPY=X':'USDJPY','GBPUSD=X':'GBPUSD','GC=F':'GCUSD','CL=F':'CLUSD','BZ=F':'BZUSD','HG=F':'HGUSD'};
export function parseFmpQuote(data:any,instrument:typeof instruments[number],now:number):Quote {
  const symbol=fmpSymbols[instrument[0]]??instrument[0],value=Array.isArray(data)?data.find(q=>q.symbol===symbol):undefined;
  if(!value||!number(value.price)||value.price<=0||!number(value.timestamp)||typeof value.name!=='string')throw new Error('invalid-quote');
  const asOf=value.timestamp*1000;
  if(asOf>now+60_000||asOf<0)throw new Error('invalid-quote-time');
  const previousClose=number(value.previousClose)&&value.previousClose>0?value.previousClose:null;
  const currency=instrument[2]==='equity'?'points':instrument[0]==='CNY=X'?'CNY':instrument[0]==='JPY=X'?'JPY':'USD';
  return {...{symbol:instrument[0],name:instrument[1],group:instrument[2],currency,instrument:`FMP:${symbol}:${value.name}`,
    price:value.price,previousClose,changePct:previousClose?(value.price/previousClose-1)*100:null,asOf,status:now-asOf>4*DAY?'stale':'reference',
    sourceUrl:`https://financialmodelingprep.com/stable/quote?symbol=${encodeURIComponent(symbol)}`,series:[]},
    sourceName:'Financial Modeling Prep',unit:instrument[2]==='equity'?'index points':instrument[2]==='fx'?`${currency} per ${symbol.slice(0,3)}`:instrument[0]==='CL=F'?'USD/barrel':instrument[0]==='HG=F'?'USD/lb':'USD/oz',
    marketType:instrument[2]==='equity'?'index':instrument[2]==='fx'?'fx':'futures'} as Quote;
}
export async function fetchJson(url:string,init:RequestInit,fetcher:Fetch=fetch):Promise<any> {
  const response=await fetcher(url,{...init,redirect:'error',signal:AbortSignal.any([init.signal??new AbortController().signal,AbortSignal.timeout(15_000)])});
  if(!response.ok)throw new Error(`upstream-http-${response.status}`);
  if(!response.body)throw new Error('empty-response');
  const reader=response.body.getReader();const chunks:Uint8Array[]=[];let size=0;
  try {for(;;){const {done,value}=await reader.read();if(done)break;size+=value.byteLength;if(size>2_000_000)throw new Error('upstream-response-too-large');chunks.push(value);}}
  finally {await reader.cancel();}
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}
const number=(n:unknown):n is number=>typeof n==='number'&&Number.isFinite(n);
export function parseQuote(data:any,instrument:typeof instruments[number],now:number):Quote {
  const value=data?.chart?.result?.[0],meta=value?.meta;
  if(data?.chart?.error||!meta||meta.symbol!==instrument[0]||!number(meta.regularMarketPrice)||meta.regularMarketPrice<=0||!number(meta.regularMarketTime)||!meta.currency)throw new Error('invalid-quote');
  const asOf=meta.regularMarketTime*1000;
  if(asOf>now+60_000||asOf<0)throw new Error('invalid-quote-time');
  const closes=value.indicators?.quote?.[0]?.close??[];
  const series=(value.timestamp??[]).flatMap((t:unknown,index:number)=>number(t)&&t*1000<=now&&number(closes[index])?[{at:t*1000,close:closes[index]}]:[]);
  // chartPreviousClose is the start of a requested range, not necessarily yesterday.
  const previous=series.filter((p:{at:number})=>new Date(p.at).toISOString().slice(0,10)<new Date(asOf).toISOString().slice(0,10)).at(-1)?.close;
  const previousClose=number(meta.previousClose)&&meta.previousClose>0?meta.previousClose:number(previous)&&previous>0?previous:null;
  return {...{symbol:instrument[0],name:instrument[1],group:instrument[2],currency:instrument[2]==='equity'?'points':meta.currency,
    instrument:typeof meta.shortName==='string'?meta.shortName:instrument[0],
    price:meta.regularMarketPrice,previousClose,changePct:previousClose===null?null:(meta.regularMarketPrice/previousClose-1)*100,
    asOf,sourceUrl:`https://finance.yahoo.com/quote/${encodeURIComponent(instrument[0])}/`,status:now-asOf>4*DAY?'stale':'reference',series:series.slice(-30)},
    sourceName:'Yahoo Finance',unit:instrument[2]==='equity'?'index points':instrument[2]==='fx'?'currency pair':instrument[0]==='CL=F'?'USD/barrel':instrument[0]==='HG=F'?'USD/lb':instrument[2]==='commodity'?'USD/oz':'',
    marketType:instrument[2]==='equity'?'index':instrument[2]==='fx'?'fx':'futures'} as Quote;
}
const safeUrl=(url:unknown):url is string=>{try {return typeof url==='string'&&['https:','http:'].includes(new URL(url).protocol);}catch{return false;}};
const queries = [
  {region:'US',query:'Fed Treasury fiscal monetary trade tariffs sanctions inflation policy',domains:['federalreserve.gov','treasury.gov','whitehouse.gov','bls.gov','bea.gov']},
  {region:'CN',query:'中国 国务院 人民银行 财政部 货币政策 财政政策 关税 经济 数据',domains:['gov.cn','pbc.gov.cn','mof.gov.cn','stats.gov.cn']},
  {region:'EU',query:'EU ECB monetary fiscal trade sanctions economic policy inflation',domains:['ecb.europa.eu','ec.europa.eu','consilium.europa.eu']},
  {region:'Global',query:'global economy geopolitics oil supply OPEC BOJ BOE IMF',domains:['imf.org','worldbank.org','boj.or.jp','bankofengland.co.uk','opec.org','un.org']},
  {region:'Global',query:'global markets currencies stocks gold futures crude oil policy transmission geopolitical risk',domains:[]},
];
const dateOffset=(day:string,offset:number)=>{const date=new Date(`${day}T00:00:00Z`);date.setUTCDate(date.getUTCDate()+offset);return date.toISOString().slice(0,10);};
const searchQuery=(query:string,after:string,before:string,domains:string[])=>`${query} after:${after} before:${before}${domains.length?` ${domains.map(domain=>`site:${domain}`).join(' OR ')}`:''}`;
const domainBatches=(query:string,after:string,before:string,domains:string[])=>{
  const batches:string[][]=[];
  for(const domain of domains) {
    const current=batches.at(-1);
    if(current&&current.length<2&&[...searchQuery(query,after,before,[...current,domain])].length<=128)current.push(domain);
    else batches.push([domain]);
  }
  return batches.length?batches:[[]];
};
export type Evidence = {sources:Source[];quotes:Quote[];gaps:string[]};
export async function collectEvidence(options:{deepseekKey:string;fmpKey?:string;day:string;signal:AbortSignal;fetcher?:Fetch;now?:number;monitorOnly?:boolean}):Promise<Evidence> {
  const {signal,deepseekKey,day,fetcher=fetch}=options,now=options.now??Date.now();
  const sources:Source[]=[],quotes:Quote[]=[],gaps:string[]=[];
  let searches=0;
  await Promise.all(queries.map(async ({region,query,domains})=>{
    try {
      const search=async (after:string,recent=false)=>{
        const before=dateOffset(day,1),batches=domainBatches(query,after,before,domains);
        const results=await Promise.all(batches.map(async batch=>{
          try {
            const data=await fetchJson('https://api.deepseek.com/v1/tools/search',{method:'POST',headers:{authorization:`Bearer ${deepseekKey}`,'content-type':'application/json'},signal,
              body:JSON.stringify({query:searchQuery(query,after,before,batch),count:5,need_content:false})},fetcher);
            if(!Array.isArray(data.results))throw new Error('invalid-search-response');
            searches++;
            return data.results;
          } catch {
            signal.throwIfAborted();
            gaps.push(`${region} 政策检索不可用`);
            return [];
          }
        }));
        let count=0;
        for(const group of results)for(const result of group) {
          if(!safeUrl(result.url)||typeof result.title!=='string')continue;
          const publishedAt=typeof result.date==='string'&&Number.isFinite(Date.parse(result.date))?new Date(result.date).toISOString():null;
          if(publishedAt&&(Date.parse(publishedAt)>now||(recent&&Date.parse(publishedAt)<=now-DAY)))continue;
          const excerpt=typeof result.summary==='string'&&result.summary?result.summary:typeof result.snippet==='string'&&result.snippet?result.snippet:typeof result.content==='string'?result.content:'';
          const id=createHash('sha256').update(result.url).digest('hex').slice(0,16);
          if(!sources.some(s=>s.id===id))sources.push({id,region,title:result.title.slice(0,250),url:result.url,excerpt:excerpt.slice(0,1400),publishedAt,retrievedAt:now});
          count++;
        }
        return count;
      };
      if(!await search(dateOffset(day,-1),true)) {
        gaps.push(`${region} 最近 24 小时未检索到可用证据`);
        if(domains.length&&!options.monitorOnly&&!await search(dateOffset(day,-6),false))gaps.push(`${region} 最近一周也未检索到可用政策背景`);
      }
    } catch {signal.throwIfAborted();gaps.push(`${region} 政策检索不可用`);}
  }));
  if(options.monitorOnly) {
    if(!searches)throw new Error('all-sources-unavailable');
    return {sources:sources.sort((a,b)=>a.id.localeCompare(b.id)),quotes,gaps};
  }
  // Bound concurrency without adding a provider client or a second runtime queue.
  for(let index=0;index<instruments.length;index+=4)await Promise.all(instruments.slice(index,index+4).map(async instrument=>{
    try {
      if(['000300.SS','CL=F','HG=F'].includes(instrument[0])) {
        try {
          const result=await fetchPublicMarketQuote(instrument,now,signal,fetcher);
          quotes.push(result.quote);
          if(result.historyError)gaps.push(`${instrument[1]} 日K历史行情不可用`);
          return;
        } catch(error) {
          signal.throwIfAborted();
          // The configured provider remains a fallback if the free public feed is unavailable.
        }
      }
      if(options.fmpKey) {
        const symbol=fmpSymbols[instrument[0]]??instrument[0];
        const data=await fetchJson(`https://financialmodelingprep.com/stable/quote?symbol=${encodeURIComponent(symbol)}`,{signal,headers:{apikey:options.fmpKey}},fetcher);
        quotes.push(parseFmpQuote(data,instrument,now));
      } else {
        const data=await fetchJson(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(instrument[0])}?interval=1d&range=1mo`,{signal,headers:{'user-agent':'Solaris-Macro/0.1'}},fetcher);
        quotes.push(parseQuote(data,instrument,now));
      }
    }catch(error){signal.throwIfAborted();
      const reason=error instanceof Error&&['upstream-http-402','upstream-http-403'].includes(error.message)?'（数据商拒绝访问，请核对订阅权限）':error instanceof Error&&error.message==='upstream-http-429'?'（数据商限流或额度不足）':'';
      gaps.push(`${instrument[1]} 行情不可用${reason}`);
    }
  }));
  if(!sources.length&&!quotes.length)throw new Error('all-sources-unavailable');
  return {sources:sources.sort((a,b)=>a.id.localeCompare(b.id)),quotes:quotes.sort((a,b)=>instruments.findIndex(i=>i[0]===a.symbol)-instruments.findIndex(i=>i[0]===b.symbol)),gaps};
}
