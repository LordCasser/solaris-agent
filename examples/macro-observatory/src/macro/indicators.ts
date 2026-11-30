import { unzipSync } from 'fflate';
import type { MacroIndicator } from './types.js';

type Fetch=typeof fetch;
type Point={at:number;close:number};
const DAY=86_400_000;
const SOURCE_URL='https://www.spdrgoldshares.com/usa/gld/';
const GLD_ARCHIVE='https://api.spdrgoldshares.com/api/v1/historical-archive?exchange=NYSE&lang=en&product=gld';
const INDEXES=[
  {symbol:'us.INX',id:'SP500',name:'标普500指数（腾讯日线）',zone:'America/New_York'},
  {symbol:'us.IXIC',id:'NASDAQ',name:'纳斯达克综合指数（腾讯日线）',zone:'America/New_York'},
  {symbol:'hkHSI',id:'HSI',name:'恒生指数（腾讯日线）',zone:'Asia/Hong_Kong'},
] as const;
export const FRED_SERIES=[
  {id:'US10Y',fredId:'DGS10',name:'美国10年期国债名义收益率',unit:'%',allowNonPositive:true},
  {id:'US2Y',fredId:'DGS2',name:'美国2年期国债名义收益率',unit:'%',allowNonPositive:true},
  {id:'US10Y_REAL',fredId:'DFII10',name:'美国10年期TIPS实际利率',unit:'%',allowNonPositive:true},
  {id:'US10Y_BEI',fredId:'T10YIE',name:'美国10年期盈亏平衡通胀预期',unit:'%',allowNonPositive:true},
  {id:'US_HY_OAS',fredId:'BAMLH0A0HYM2',name:'美国高收益企业债利差（OAS）',unit:'%',allowNonPositive:false},
  {id:'VIX',fredId:'VIXCLS',name:'CBOE标普500波动率指数（VIX）',unit:'index points',allowNonPositive:false},
] as const;
const finite=(value:unknown):number|null=>{
  if(typeof value==='number')return Number.isFinite(value)?value:null;
  if(typeof value!=='string'||value.trim()==='')return null;
  const parsed=Number(value);return Number.isFinite(parsed)?parsed:null;
};
function parseDate(value:unknown):[number,number,number]|null {
  if(typeof value!=='string')return null;
  const match=/^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if(!match)return null;
  const parts=match.slice(1).map(Number) as [number,number,number];
  const date=new Date(Date.UTC(...parts.map((item,index)=>index===1?item-1:item) as [number,number,number]));
  return date.getUTCFullYear()===parts[0]&&date.getUTCMonth()===parts[1]-1&&date.getUTCDate()===parts[2]?parts:null;
}
function marketClose(date:string,hour:number,zone:string,minute=0):number|null {
  const parts=parseDate(date);if(!parts)return null;
  const target=Date.UTC(parts[0],parts[1]-1,parts[2],hour,minute);
  const formatter=new Intl.DateTimeFormat('en-GB',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
  let result=target;
  for(let i=0;i<2;i++) {
    const values=Object.fromEntries(formatter.formatToParts(new Date(result)).map(part=>[part.type,part.value]));
    result+=target-Date.UTC(Number(values.year),Number(values.month)-1,Number(values.day),Number(values.hour),Number(values.minute),Number(values.second));
  }
  return result;
}
function dateAnchor(date:string):number|null {
  const parts=parseDate(date);return parts?Date.UTC(parts[0],parts[1]-1,parts[2],12):null;
}
async function boundedBytes(url:string,signal:AbortSignal,fetcher:Fetch,maxBytes=2_000_000):Promise<Uint8Array> {
  const response=await fetcher(url,{redirect:'error',signal:AbortSignal.any([signal,AbortSignal.timeout(15_000)]),headers:{'user-agent':'Solaris-Macro/0.1'}});
  if(!response.ok)throw new Error(`upstream-http-${response.status}`);
  const length=Number(response.headers.get('content-length'));
  if(Number.isFinite(length)&&length>maxBytes)throw new Error('upstream-response-too-large');
  if(!response.body)throw new Error('empty-response');
  const reader=response.body.getReader(),chunks:Uint8Array[]=[];let size=0;
  try {
    for(;;) {
      const {done,value}=await reader.read();if(done)break;
      size+=value.byteLength;if(size>maxBytes)throw new Error('upstream-response-too-large');
      chunks.push(value);
    }
  } finally {await reader.cancel();}
  return Buffer.concat(chunks).subarray();
}
function parseTencentRows(payload:string,symbol:string,now:number):Point[] {
  const data=JSON.parse(payload),rows=data?.data?.[symbol]?.day;
  if(data?.code!==0||!Array.isArray(rows))throw new Error('invalid-index-history');
  const cutoff=now-45*DAY;
  return rows.flatMap((row:unknown)=>{
    if(!Array.isArray(row))return [];
    const date=row[0],close=finite(row[2]),at=typeof date==='string'?marketClose(date,16,symbol==='hkHSI'?'Asia/Hong_Kong':'America/New_York'):null;
    return close!==null&&close>0&&at!==null&&at<=now&&at>=cutoff?[{at,close}]:[];
  }).sort((a:Point,b:Point)=>a.at-b.at).slice(-30);
}
function indicator(id:string,name:string,unit:string,sourceName:string,sourceUrl:string,series:Point[],timePrecision:'date'|'timestamp',timeNote:string):MacroIndicator|null {
  const last=series.at(-1);
  return last?{id,name,unit,value:last.close,asOf:last.at,sourceName,sourceUrl,series,timePrecision,timeNote} as MacroIndicator:null;
}
function decodeXml(value:string):string {
  return value.replace(/&(#x[\da-f]+|#\d+|amp|lt|gt|quot|apos);/gi,(_,entity:string)=>{
    if(entity[0]==='#')return String.fromCodePoint(entity[1]?.toLowerCase()==='x'?parseInt(entity.slice(2),16):parseInt(entity.slice(1),10));
    return ({amp:'&',lt:'<',gt:'>',quot:'"',apos:"'"} as Record<string,string>)[entity.toLowerCase()]??'';
  });
}
function xmlText(content:string):string {return [...content.matchAll(/<t\b[^>]*>([\s\S]*?)<\/t>/g)].map(match=>decodeXml(match[1])).join('');}
function cellValue(cell:string,shared:string[]):string {
  const attrs=/^<c\b([^>]*)>/.exec(cell)?.[1]??'';
  const type=/\bt="([^"]+)"/.exec(attrs)?.[1];
  const raw=/<v\b[^>]*>([\s\S]*?)<\/v>/.exec(cell)?.[1];
  if(type==='s'&&raw!==undefined)return shared[Number(raw)]??'';
  if(type==='inlineStr')return xmlText(cell);
  return raw===undefined?'':decodeXml(raw);
}
function cellColumn(reference:string):number {
  const letters=/^([A-Z]+)/.exec(reference)?.[1];if(!letters)return -1;
  return [...letters].reduce((index,char)=>index*26+char.charCodeAt(0)-64,0)-1;
}
function workbookRows(files:Record<string,Uint8Array>):string[][] {
  const sheet=files['xl/worksheets/sheet2.xml'],strings=files['xl/sharedStrings.xml'];
  if(!sheet||!strings)throw new Error('invalid-gld-archive');
  const stringXml=new TextDecoder().decode(strings),shared=[...stringXml.matchAll(/<si\b[^>]*>([\s\S]*?)<\/si>/g)].map(match=>xmlText(match[1]));
  const sheetXml=new TextDecoder().decode(sheet),rows:string[][]=[];
  for(const rowMatch of sheetXml.matchAll(/<row\b[^>]*>([\s\S]*?)<\/row>/g)) {
    const values:string[]=[];
    for(const cellMatch of rowMatch[1].matchAll(/<c\b([^>]*)(?:\/>|>([\s\S]*?)<\/c>)/g)) {
      const reference=/\br="([A-Z]+\d+)"/.exec(cellMatch[1])?.[1];
      if(!reference)continue;
      const index=cellColumn(reference);while(values.length<=index)values.push('');
      values[index]=cellValue(`<c ${cellMatch[1]}>${cellMatch[2]??''}</c>`,shared);
    }
    rows.push(values);
  }
  return rows;
}
function parseGldDate(value:string):string|null {
  const match=/^(\d{1,2})-([A-Za-z]{3})-(\d{4})$/.exec(value.trim());if(!match)return null;
  const month=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'].indexOf(match[2]);
  if(month<0)return null;
  const parts=[Number(match[3]),month+1,Number(match[1])] as [number,number,number];
  const iso=`${String(parts[0]).padStart(4,'0')}-${String(parts[1]).padStart(2,'0')}-${String(parts[2]).padStart(2,'0')}`;
  return parseDate(iso)?iso:null;
}
function parseGldIndicators(files:Record<string,Uint8Array>,now:number):MacroIndicator[] {
  const rows=workbookRows(files),headers=rows[0];
  if(!headers)throw new Error('invalid-gld-archive');
  const dateIndex=headers.indexOf('Date'),tonnesIndex=headers.indexOf('Tonnes of Gold');
  const navIndex=headers.indexOf('NAV/Share at 10:30am NYT'),lbmaIndex=headers.findIndex(header=>/^LBMA Gold Price PM(?: \(USD\/oz\))?$/i.test(header));
  if(dateIndex<0||tonnesIndex<0)throw new Error('missing-gld-holdings-column');
  const cutoff=now-45*DAY,tonnes:Point[]=[],nav:Point[]=[],lbma:Point[]=[];
  for(const row of rows.slice(1)) {
    const date=parseGldDate(row[dateIndex]??'');if(!date)continue;
    const dateAt=dateAnchor(date);if(dateAt===null||dateAt>now||dateAt<cutoff)continue;
    const holdings=finite(row[tonnesIndex]);if(holdings!==null&&holdings>0)tonnes.push({at:dateAt,close:holdings});
    const lbmaAt=lbmaIndex>=0?dateAt:null,lbmaValue=lbmaIndex>=0?finite(row[lbmaIndex]):null;
    const navAt=navIndex>=0?marketClose(date,10,'America/New_York',30):null,navValue=navIndex>=0?finite(row[navIndex]):null;
    if(lbmaAt!==null&&lbmaAt<=now&&lbmaValue!==null&&lbmaValue>0)lbma.push({at:lbmaAt,close:lbmaValue});
    if(navAt!==null&&navAt<=now&&navValue!==null&&navValue>0)nav.push({at:navAt,close:navValue});
  }
  const sourceName='SPDR Gold Shares',sourceUrl=SOURCE_URL;
  const holdings=indicator('GLD_TONNES','SPDR Gold Trust持有黄金吨数（仅日期观察，非资金流）','吨',sourceName,sourceUrl,tonnes.slice(-30),'date','来源只提供观察日期，未注明实际取值时刻或发布时刻；该持仓量不是申赎现金流。');
  const goldIndicator=lbmaIndex>=0
    ?indicator('LBMA_GOLD_PM','LBMA Gold Price PM','USD/oz',sourceName,sourceUrl,lbma.slice(-30),'date','来源按观察日期提供PM定盘值，未提供精确报价时刻。')
    :indicator('GLD_NAV','GLD NAV per share at 10:30am NYT','USD/share',sourceName,sourceUrl,nav.slice(-30),'timestamp','源列明确为纽约时间10:30am，已按纽约夏令/标准时转换为UTC时间戳。');
  return [holdings,goldIndicator].filter((value):value is MacroIndicator=>value!==null);
}
export function parseGldArchive(bytes:Uint8Array,now:number):MacroIndicator[] {
  if(bytes.byteLength===0||bytes.byteLength>2_000_000)throw new Error('invalid-gld-archive-size');
  const allowed=new Set(['xl/worksheets/sheet2.xml','xl/sharedStrings.xml']);
  const files=unzipSync(bytes,{filter:file=>allowed.has(file.name)&&file.originalSize<=8_000_000});
  if(Object.values(files).some(file=>file.byteLength>8_000_000))throw new Error('gld-archive-entry-too-large');
  return parseGldIndicators(files,now);
}
export function parseFredCsv(payload:string,meta:typeof FRED_SERIES[number],now:number):MacroIndicator {
  const lines=payload.replace(/\r\n/g,'\n').trim().split('\n');
  const header=lines[0]?.trim()??'';
  if(!/^(?:DATE|observation_date),/i.test(header))throw new Error('invalid-fred-csv');
  const cutoff=now-45*DAY;
  const rows=lines.slice(1).flatMap(line=>{
    const comma=line.indexOf(',');
    if(comma<0)return [];
    const date=line.slice(0,comma).trim(),raw=line.slice(comma+1).trim();
    if(!raw||raw==='.')return [];
    const close=finite(raw),at=marketClose(date,16,'America/New_York');
    if(close===null||(!meta.allowNonPositive&&close<=0)||at===null||at>now||at<cutoff)return [];
    return [{at,close}];
  }).sort((a:Point,b:Point)=>a.at-b.at).slice(-30);
  const result=indicator(meta.id,meta.name,meta.unit,'Federal Reserve Economic Data (FRED)',`https://fred.stlouisfed.org/series/${meta.fredId}`,rows,'date','FRED按美东观察日提供日频官方收盘/定盘读数，节假日缺测不补值。');
  if(!result)throw new Error('no-closed-fred-history');
  return result;
}
async function fetchFred(meta:typeof FRED_SERIES[number],now:number,signal:AbortSignal,fetcher:Fetch):Promise<MacroIndicator> {
  const url=`https://fred.stlouisfed.org/graph/fredgraph.csv?id=${encodeURIComponent(meta.fredId)}`;
  const bytes=await boundedBytes(url,signal,fetcher,1_500_000);
  return parseFredCsv(new TextDecoder().decode(bytes),meta,now);
}
async function fetchIndex(index:typeof INDEXES[number],now:number,signal:AbortSignal,fetcher:Fetch):Promise<MacroIndicator> {
  const url=`https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=${index.symbol},day,,,45,qfq`;
  const bytes=await boundedBytes(url,signal,fetcher),rows=parseTencentRows(new TextDecoder().decode(bytes),index.symbol,now);
  const result=indicator(index.id,index.name,'index points','Tencent Finance',url,rows,'timestamp','Daily index bars are mapped to the local market close time.');
  if(!result)throw new Error('no-closed-index-history');
  return result;
}
async function fetchGld(now:number,signal:AbortSignal,fetcher:Fetch):Promise<MacroIndicator[]> {
  return parseGldArchive(await boundedBytes(GLD_ARCHIVE,signal,fetcher),now);
}
export async function collectIndicators(options:{now:number;signal:AbortSignal;fetcher?:Fetch}):Promise<{indicators:MacroIndicator[];gaps:string[]}> {
  const {now,signal,fetcher=fetch}=options,indicators:MacroIndicator[]=[],gaps:string[]=[];
  const [coreResults,fredResults]=await Promise.all([
    Promise.all([
      ...INDEXES.map(async index=>{
        try {return {value:await fetchIndex(index,now,signal,fetcher)};}
        catch {signal.throwIfAborted();return {error:`${index.name}历史行情不可用`};}
      }),
      (async()=>{
        try {return {value:await fetchGld(now,signal,fetcher)};}
        catch {signal.throwIfAborted();return {error:'SPDR GLD历史持仓/净值不可用'};}
      })(),
    ]),
    Promise.all(FRED_SERIES.map(async meta=>{
      try {return {id:meta.id,name:meta.name,value:await fetchFred(meta,now,signal,fetcher)};}
      catch {signal.throwIfAborted();return {id:meta.id,name:meta.name,error:`${meta.name}（FRED）不可用`};}
    })),
  ]);
  for(const result of coreResults) {
    if('value'in result)indicators.push(...(Array.isArray(result.value)?result.value:[result.value as MacroIndicator]));
    else gaps.push(result.error);
  }
  const missingFred=new Set<string>();
  for(const result of fredResults) {
    if('value'in result&&result.value)indicators.push(result.value);
    else missingFred.add(result.id);
  }
  if(missingFred.has('US10Y_REAL')&&missingFred.has('VIX'))gaps.push('10年实际利率与 VIX 缺少可用观测，本轮无法验证这两项指标');
  else {
    for(const result of fredResults)if('error'in result&&result.error&&(result.id==='US10Y_REAL'||result.id==='VIX'))gaps.push(result.error);
  }
  for(const result of fredResults)if('error'in result&&result.error&&result.id!=='US10Y_REAL'&&result.id!=='VIX'&&missingFred.size<FRED_SERIES.length)gaps.push(result.error);
  return {indicators:indicators.sort((a,b)=>a.id.localeCompare(b.id)),gaps};
}
