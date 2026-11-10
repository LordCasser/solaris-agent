import type { Quote } from './types.js';
import { DAY } from './types.js';
import type { Fetch } from './sources.js';

type Instrument = readonly [string,string,'fx'|'equity'|'commodity'];
type QuoteMeta = Quote & {sourceName?:string;unit?:string;marketType?:'index'|'fx'|'futures'|'cfd';timeZone?:string;timeNote?:string};
const META:Record<string,{provider:'tencent'|'sina';code:string;unit:string;name:string}>={
  '000300.SS':{provider:'tencent',code:'sh000300',unit:'index points',name:'沪深 300'},
  'CL=F':{provider:'sina',code:'CL',unit:'USD/barrel',name:'WTI 原油 CFD（连续参考）'},
  'HG=F':{provider:'sina',code:'HG',unit:'USD/lb',name:'COMEX 铜 CFD（连续参考）'},
};
const finite=(value:unknown):number|null=>{
  if(typeof value==='number')return Number.isFinite(value)?value:null;
  if(typeof value!=='string'||value.trim()==='')return null;
  const result=Number(value);return Number.isFinite(result)?result:null;
};
function validDateParts(year:number,month:number,day:number,hour=0,minute=0,second=0) {
  const value=new Date(Date.UTC(year,month-1,day,hour,minute,second));
  if(value.getUTCFullYear()!==year||value.getUTCMonth()!==month-1||value.getUTCDate()!==day||value.getUTCHours()!==hour||value.getUTCMinutes()!==minute||value.getUTCSeconds()!==second)return null;
  return value;
}
function parseBjt(value:string):number|null {
  const match=/^(\d{4})[-/]?(\d{2})[-/]?(\d{2})[ T]?(\d{2}):?(\d{2}):?(\d{2})$/.exec(value.trim());
  if(!match)return null;
  const date=validDateParts(...match.slice(1).map(Number) as [number,number,number,number,number,number]);
  return date?date.getTime()-8*60*60_000:null;
}
function parseDate(value:unknown):[number,number,number]|null {
  if(typeof value!=='string')return null;
  const match=/^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if(!match)return null;
  const parts=match.slice(1).map(Number) as [number,number,number];
  return validDateParts(...parts)?parts:null;
}
function zonedClose(parts:[number,number,number],hour:number,minute:number,zone:string):number {
  const target=Date.UTC(parts[0],parts[1]-1,parts[2],hour,minute);
  const formatter=new Intl.DateTimeFormat('en-GB',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
  let result=target;
  for(let i=0;i<2;i++) {
    const values=Object.fromEntries(formatter.formatToParts(new Date(result)).map(part=>[part.type,part.value]));
    const represented=Date.UTC(Number(values.year),Number(values.month)-1,Number(values.day),Number(values.hour),Number(values.minute),Number(values.second));
    result+=target-represented;
  }
  return result;
}
function decodedBody(bytes:Uint8Array,charset:'gbk'|'gb18030'='gbk') {return new TextDecoder(charset).decode(bytes);}
async function boundedText(url:string,init:RequestInit,fetcher:Fetch) {
  const response=await fetcher(url,{...init,redirect:'error',signal:AbortSignal.any([init.signal??new AbortController().signal,AbortSignal.timeout(15_000)])});
  if(!response.ok)throw new Error(`upstream-http-${response.status}`);
  if(!response.body)throw new Error('empty-response');
  const reader=response.body.getReader(),chunks:Uint8Array[]=[];let bytes=0;
  try {for(;;){const {done,value}=await reader.read();if(done)break;bytes+=value.byteLength;if(bytes>4_000_000)throw new Error('upstream-response-too-large');chunks.push(value);}}
  finally {await reader.cancel();}
  return Buffer.concat(chunks).toString('binary');
}
function getVariable(text:string,name:string) {
  const escaped=name.replace(/[.*+?^${}()|[\]\\]/g,'\\$&');
  const match=new RegExp(`(?:^|\\n)\\s*(?:var\\s+)?${escaped}="([^"]*)";?`).exec(text);
  if(!match||!match[1])throw new Error('invalid-market-response');
  return match[1];
}
function metadata(quote:Quote,values:Pick<QuoteMeta,'sourceName'|'unit'|'marketType'|'timeZone'|'timeNote'>):Quote {
  return {...quote,...values} as Quote;
}
export function parseTencentIndexQuote(text:string,instrument:Instrument,now:number):{quote:Quote;asOf:number} {
  const item=META[instrument[0]];
  if(!item||item.provider!=='tencent')throw new Error('unsupported-public-market-symbol');
  const fields=getVariable(text,`v_${item.code}`).split('~');
  if(fields[2]!=='000300')throw new Error('invalid-market-symbol');
  const price=finite(fields[3]),previousClose=finite(fields[4]),asOf=parseBjt(fields[30]??'');
  if(price===null||price<=0||previousClose===null||previousClose<=0||asOf===null)throw new Error('invalid-market-quote');
  if(asOf>now)throw new Error('invalid-market-quote-time');
  const quote=metadata({symbol:instrument[0],name:instrument[1],group:'equity',currency:'points',instrument:`Tencent:${item.code}`,
    price,previousClose,changePct:(price/previousClose-1)*100,asOf,status:now-asOf>4*DAY?'stale':'reference',
    sourceUrl:`https://qt.gtimg.cn/q=${item.code}`,series:[]},
    {sourceName:'Tencent Finance',unit:item.unit,marketType:'index',timeZone:'Asia/Shanghai',timeNote:'Quote timestamp is vendor time; daily bars use China market close.'});
  return {quote,asOf};
}
function parseSinaQuote(text:string,instrument:Instrument,now:number):{quote:Quote;asOf:number} {
  const item=META[instrument[0]];
  if(!item||item.provider!=='sina')throw new Error('unsupported-public-market-symbol');
  const fields=getVariable(text,`hq_str_hf_${item.code}`).split(',');
  const price=finite(fields[0]),date=fields[12],time=fields[6];
  const asOf=typeof date==='string'&&typeof time==='string'?parseBjt(`${date} ${time}`):null;
  if(price===null||price<=0||asOf===null)throw new Error('invalid-market-quote');
  if(asOf>now)throw new Error('invalid-market-quote-time');
  const quote=metadata({symbol:instrument[0],name:item.name,group:'commodity',currency:'USD',instrument:`SINA:CFD:${item.code}:continuous-reference`,
    price:item.code==='HG'?price/100:price,previousClose:null,changePct:null,asOf,status:now-asOf>4*DAY?'stale':'reference',
    sourceUrl:`https://hq.sinajs.cn/list=hf_${item.code}`,series:[]},
    {sourceName:'Sina Finance',unit:item.unit,marketType:'cfd',timeZone:'Asia/Shanghai',timeNote:'Sina date/time; daily CFD bars are timestamped at the Chicago session close.'});
  return {quote,asOf};
}
function closeSeries(rows:unknown,kind:'tencent'|'sina',asOf:number,now:number,symbol:string):Quote['series'] {
  if(!Array.isArray(rows))return [];
  const points=rows.flatMap((row:unknown)=>{
    let date:unknown,close:unknown;
    if(kind==='tencent'&&Array.isArray(row)){[date,,close]=row;}
    else if(kind==='sina'&&row&&typeof row==='object'){date=(row as Record<string,unknown>).date;close=(row as Record<string,unknown>).close;}
    const parts=parseDate(date),price=finite(close);
    if(!parts||price===null||price<=0)return [];
    const at=kind==='tencent'?zonedClose(parts,15,0,'Asia/Shanghai'):zonedClose(parts,16,0,'America/Chicago');
    return at<=asOf&&at<=now?[{at,close:symbol==='HG=F'?price/100:price}]:[];
  });
  const deduped=new Map(points.map(point=>[point.at,point.close]));
  return [...deduped].sort(([a],[b])=>a-b).slice(-30).map(([at,close])=>({at,close}));
}
function parseSinaDaily(text:string):unknown[] {
  const match=/^\s*(?:\/\*.*?\*\/\s*)?(?:[\w$]+\s*=)?\s*\((\[.*\]|null)\)\s*;?\s*$/.exec(text);
  if(!match||match[1]==='null')throw new Error('invalid-market-history');
  const rows=JSON.parse(match[1]);
  if(!Array.isArray(rows))throw new Error('invalid-market-history');
  return rows;
}
export async function fetchPublicMarketQuote(instrument:Instrument,now:number,signal:AbortSignal,fetcher:Fetch=fetch):Promise<{quote:Quote;historyError?:string}> {
  const item=META[instrument[0]];
  if(!item)throw new Error('unsupported-public-market-symbol');
  const quoteUrl=item.provider==='tencent'?`https://qt.gtimg.cn/q=${item.code}`:`https://hq.sinajs.cn/list=hf_${item.code}`;
  const quoteText=await boundedText(quoteUrl,{signal,headers:{'user-agent':'Solaris-Macro/0.1',...(item.provider==='sina'?{referer:'https://finance.sina.com.cn/'}:{})}},fetcher);
  const decoded=decodedBody(Buffer.from(quoteText,'binary'),item.provider==='sina'?'gb18030':'gbk');
  const parsed=item.provider==='tencent'?parseTencentIndexQuote(decoded,instrument,now):parseSinaQuote(decoded,instrument,now);
  const historyUrl=item.provider==='tencent'
    ?`https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=${item.code},day,,,45,qfq`
    :`https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=${item.code}`;
  try {
    let rows:unknown[];
    if(item.provider==='tencent') {
      const response=await boundedText(historyUrl,{signal,headers:{'user-agent':'Solaris-Macro/0.1'}},fetcher);
      const data=JSON.parse(response),history=data?.data?.[item.code]?.day;
      if(data?.code!==0||!Array.isArray(history))throw new Error('invalid-market-history');
      rows=history;
    } else {
      const response=await boundedText(historyUrl,{signal,headers:{'user-agent':'Solaris-Macro/0.1','referer':'https://finance.sina.com.cn/'}},fetcher);
      rows=parseSinaDaily(decodedBody(Buffer.from(response,'binary'),'gbk'));
    }
    parsed.quote.series=closeSeries(rows,item.provider,parsed.asOf,now,item.code==='HG'?'HG=F':instrument[0]);
    return {quote:parsed.quote};
  } catch(error) {
    signal.throwIfAborted();
    return {quote:parsed.quote,historyError:error instanceof Error?error.message:'history-unavailable'};
  }
}
