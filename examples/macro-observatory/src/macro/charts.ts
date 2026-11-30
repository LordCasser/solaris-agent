import type { ChartPlan, MarketSnapshot, MacroIndicator, Quote } from './types.js';

const stringList={type:'array',items:{type:'string',minLength:1,maxLength:100},minItems:1,maxItems:5,uniqueItems:true};
export const chartPlanSchema={
  type:'array',maxItems:3,items:{type:'object',additionalProperties:false,
    required:['title','question','kind','symbols','invert','context','days','takeaway','caveat'],
    properties:{title:{type:'string',minLength:1,maxLength:100},question:{type:'string',minLength:1,maxLength:300},
      kind:{enum:['indexed','levels','scatter','change']},symbols:stringList,
      invert:{type:'array',items:{type:'string',minLength:1,maxLength:100},maxItems:5,uniqueItems:true},
      context:{anyOf:[{type:'string',minLength:1,maxLength:100},{type:'null'}]},days:{enum:[7,30]},
      takeaway:{type:'string',minLength:1,maxLength:500},caveat:{type:'string',minLength:1,maxLength:500}},
    allOf:[{anyOf:[
      {properties:{kind:{enum:['indexed','levels']},symbols:{type:'array',minItems:2}},required:['kind','symbols']},
      {properties:{kind:{enum:['indexed','levels']},symbols:{type:'array',minItems:1,maxItems:1},context:{type:'string',minLength:1,maxLength:100}},required:['kind','symbols','context']},
      {properties:{kind:{enum:['scatter']},symbols:{type:'array',minItems:2,maxItems:2}},required:['kind','symbols']},
      {properties:{kind:{enum:['change']},symbols:{type:'array',minItems:1}},required:['kind','symbols']},
    ]}],
  },
};
// Keep shared chart preparation compatible with the browser's script-src self CSP.
// The full report JSON Schema is compiled only on the server in report.ts.
function validateSchema(value:unknown):value is ChartPlan[] {
  if(!Array.isArray(value)||value.length>3)return false;
  const keys=['title','question','kind','symbols','invert','context','days','takeaway','caveat'];
  const strings=(items:unknown,min:number)=>Array.isArray(items)&&items.length>=min&&items.length<=5&&new Set(items).size===items.length&&items.every(item=>typeof item==='string'&&item.length>0&&item.length<=100);
  return value.every(plan=>plan&&typeof plan==='object'&&!Array.isArray(plan)&&Object.keys(plan).length===keys.length&&keys.every(key=>key in plan)
    &&[['title',100],['question',300],['takeaway',500],['caveat',500]].every(([key,max])=>typeof plan[key]==='string'&&plan[key].length>0&&plan[key].length<=Number(max))
    &&['indexed','levels','scatter','change'].includes(plan.kind)&&[7,30].includes(plan.days)
    &&strings(plan.symbols,1)&&strings(plan.invert,0)&&(plan.context===null||(typeof plan.context==='string'&&plan.context.length>0&&plan.context.length<=100))
    &&(plan.kind==='scatter'?plan.symbols.length===2:plan.kind==='change'||plan.symbols.length>1||plan.context!==null));
}
const number=(value:unknown):value is number=>typeof value==='number'&&Number.isFinite(value);
const validTime=(value:unknown):value is number=>number(value)&&Math.abs(value)<=8.64e15;
const day=(at:number)=>new Date(at).toISOString().slice(0,10);
function bad(reason:string):never {throw new Error(`invalid-chart-${reason}`);}
const forbiddenText=(value:string)=>/(?:https?:\/\/|www\.|javascript:|<[^>]*>|\bdata:)/i.test(value);

type SeriesMeta={key:string;id:string;name:string;unit:string;sourceName:string;sourceUrl:string;asOf:number;timePrecision?:'date'|'timestamp';timeNote?:string};
type ChartRow={date:string;[key:string]:string|number};
type ChartBar={id:string;name:string;value:number;unit:string;valueUnit:'%';sourceName:string;sourceUrl:string;asOf:number;date:string;timeNote?:string};
export type PreparedChart={status:'ready'|'insufficient';kind:ChartPlan['kind'];title:string;question:string;takeaway:string;caveat:string;
  series:SeriesMeta[];rows:ChartRow[];contextSeries:SeriesMeta|null;contextRows:{date:string;value:number}[];
  start:string|null;end:string|null;count:number;sampleCount:number;correlation:number|null;bars:ChartBar[]};

type EvidenceSeries={id:string;name:string;unit:string;sourceName:string;sourceUrl:string;asOf:number;group?:Quote['group'];marketType?:Quote['marketType'];instrument?:string;timePrecision?:'date'|'timestamp';timeNote?:string;points:{at:number;close:number}[]};
function evidence(snapshot:MarketSnapshot):Map<string,EvidenceSeries> {
  const result=new Map<string,EvidenceSeries>();
  for(const q of snapshot.quotes)result.set(q.symbol,{id:q.symbol,name:q.name,unit:q.unit??q.currency,sourceName:q.sourceName??'Unknown',sourceUrl:q.sourceUrl,asOf:q.asOf,group:q.group,marketType:q.marketType,instrument:q.instrument,timeNote:q.timeNote,
    points:[...q.series,{at:q.asOf,close:q.price}]});
  for(const item of snapshot.indicators)result.set(item.id,{id:item.id,name:item.name,unit:item.unit,sourceName:item.sourceName,sourceUrl:item.sourceUrl,asOf:item.asOf,timePrecision:item.timePrecision,timeNote:item.timeNote,
    points:[...item.series,{at:item.asOf,close:item.value}]});
  return result;
}
function cleanPoints(item:EvidenceSeries,snapshot:MarketSnapshot,days:number,positive:boolean):Map<string,{at:number;value:number}> {
  const begin=snapshot.collectedAt-days*86_400_000,byDay=new Map<string,{at:number;value:number}>();
  for(const point of item.points) {
    if(!validTime(point.at)||!number(point.close)||point.at<begin||point.at>snapshot.collectedAt||(positive&&point.close<=0))continue;
    const date=day(point.at),previous=byDay.get(date);
    if(!previous||point.at>previous.at)byDay.set(date,{at:point.at,value:point.close});
  }
  return byDay;
}
function fxRate(item:EvidenceSeries) {return item.group==='fx'||item.marketType==='fx';}
function percentageRate(item:EvidenceSeries) {
  if(fxRate(item))return false;
  const label=`${item.unit} ${item.name}`;
  return /%|percent|percentage|yield|利率|收益率|国债/i.test(label)||(/\brate\b/i.test(label)&&!/\bexchange\s+rate\b/i.test(label));
}
function equityIndex(item:EvidenceSeries) {
  return item.group==='equity'||item.marketType==='index'||
    (/^(?:index )?points?$/i.test(item.unit)&&/(?:S\s*&\s*P|\bSPX\b|\bGSPC\b|\b500\b|NASDAQ|\bNDX\b|\bDJI\b|DOW|STOXX|NIKKEI|FTSE|DAX|恒生|纳斯达克|标普)/i.test(`${item.id} ${item.name} ${item.instrument??''}`));
}
function preflight(plans:ChartPlan[],snapshot:MarketSnapshot):Map<string,EvidenceSeries> {
  if(!validateSchema(plans))bad('schema');
  for(const plan of plans)for(const field of ['title','question','takeaway','caveat'] as const)if(forbiddenText(plan[field]))bad('text');
  if(snapshot.quotes.some(q=>snapshot.indicators.some(item=>item.id===q.symbol)))bad('duplicate-id');
  const catalog=evidence(snapshot);
  for(const plan of plans) {
    if(plan.symbols.length<1||(plan.kind==='indexed'||plan.kind==='levels')&&plan.symbols.length===1&&plan.context===null)bad('symbol-count');
    if(plan.kind==='scatter'&&plan.symbols.length!==2)bad('scatter-symbol-count');
    if(plan.invert.some(id=>!plan.symbols.includes(id)))bad('invert-subset');
    const selected=plan.symbols.map(id=>{const item=catalog.get(id);if(!item)bad('unknown-id');return item;});
    if(plan.invert.some(id=>!fxRate(catalog.get(id)!)))bad('invert-non-fx');
    if(plan.kind==='indexed'&&selected.some(percentageRate))bad('indexed-rate');
    if(plan.kind==='levels') {
      if(new Set(selected.map(x=>x.unit)).size!==1)bad('levels-unit');
      if(selected.some(fxRate)&&selected.length>1)bad('levels-fx-axis');
      const indices=selected.filter(equityIndex);
      if(indices.length>1)bad('levels-index-axis');
    }
    if(plan.kind==='change'&&selected.some(item=>!snapshot.quotes.some(q=>q.symbol===item.id&&number(q.previousClose)&&q.previousClose>0)))bad('change-previous-close');
    if(plan.context!==null) {
      if(plan.symbols.includes(plan.context))bad('context-repeated');
      if(!catalog.has(plan.context))bad('unknown-context');
    }
  }
  return catalog;
}
export function validateCharts(plans:ChartPlan[],snapshot:MarketSnapshot):void {preflight(plans,snapshot);}

function empty(plan:ChartPlan,series:SeriesMeta[]=[],contextSeries:SeriesMeta|null=null):PreparedChart {
  return {status:'insufficient',kind:plan.kind,title:plan.title,question:plan.question,takeaway:plan.takeaway,caveat:plan.caveat,series,rows:[],contextSeries,contextRows:[],start:null,end:null,count:0,sampleCount:0,correlation:null,bars:[]};
}
function reciprocalUnit(unit:string):string {
  const per=unit.match(/^(.+?)\s+per\s+(.+)$/i);
  if(per)return `${per[2]} per ${per[1]}`;
  const pair=unit.match(/^([^/\s]+)\s*\/\s*([^/\s]+)$/);
  return pair?`${pair[2]}/${pair[1]}`:`1 / ${unit}`;
}
function meta(item:EvidenceSeries,key:string,asOf=item.asOf,inverted=false):SeriesMeta {
  return {key,id:item.id,name:inverted?`${item.name}（倒数）`:item.name,unit:inverted?reciprocalUnit(item.unit):item.unit,
    sourceName:item.sourceName,sourceUrl:item.sourceUrl,asOf,timePrecision:item.timePrecision,timeNote:item.timeNote};
}
function contextPointsFor(item:EvidenceSeries|null,snapshot:MarketSnapshot,days:number,from:string|null,to:string|null):Map<string,{at:number;value:number}> {
  if(!item||!from||!to)return new Map();
  return new Map([...cleanPoints(item,snapshot,days,false)].filter(([date])=>date>=from&&date<=to).sort(([a],[b])=>a.localeCompare(b)));
}
function contextRowsFor(item:EvidenceSeries|null,snapshot:MarketSnapshot,days:number,from:string|null,to:string|null):{date:string;value:number}[] {
  return [...contextPointsFor(item,snapshot,days,from,to)].map(([date,point])=>({date,value:point.value}));
}
function datedContextMeta(item:EvidenceSeries|null,series:SeriesMeta|null,snapshot:MarketSnapshot,days:number,from:string|null,to:string|null):SeriesMeta|null {
  const points=contextPointsFor(item,snapshot,days,from,to),last=[...points.values()].at(-1);
  return item&&series&&last?meta(item,series.key,last.at):series;
}
function datedSeries(items:EvidenceSeries[],series:SeriesMeta[],points:Map<string,{at:number;value:number}>[],date:string,invert:string[]):SeriesMeta[] {
  return series.map((value,index)=>meta(items[index]!,value.key,points[index]!.get(date)?.at??value.asOf,invert.includes(value.id)));
}
function pearson(pairs:{x:number;y:number}[]):number|null {
  if(pairs.length<10)return null;
  const mx=pairs.reduce((sum,p)=>sum+p.x,0)/pairs.length,my=pairs.reduce((sum,p)=>sum+p.y,0)/pairs.length;
  let covariance=0,vx=0,vy=0;
  for(const p of pairs){const x=p.x-mx,y=p.y-my;covariance+=x*y;vx+=x*x;vy+=y*y;}
  if(vx===0||vy===0||!Number.isFinite(covariance)||!Number.isFinite(vx)||!Number.isFinite(vy))return null;
  const result=covariance/Math.sqrt(vx*vy);
  return Number.isFinite(result)?Math.max(-1,Math.min(1,result)):null;
}
export function prepareChart(plan:ChartPlan,snapshot:MarketSnapshot):PreparedChart {
  const catalog=preflight([plan],snapshot),items=plan.symbols.map(id=>catalog.get(id)!);
  const series=items.map((item,index)=>meta(item,`s${index}`,item.asOf,plan.invert.includes(item.id)));
  const contextItem=plan.context===null?null:catalog.get(plan.context)!;
  const contextMeta=contextItem?meta(contextItem,'context'):null;
  if(plan.kind==='change') {
    const bars:ChartBar[]=[];
    for(const item of items) {
      const q=snapshot.quotes.find(value=>value.symbol===item.id)!;
      if(!number(q.price)||q.price<=0||!number(q.previousClose)||q.previousClose<=0||!validTime(q.asOf)||q.asOf>snapshot.collectedAt||q.asOf<snapshot.collectedAt-plan.days*86_400_000)continue;
      const inverted=plan.invert.includes(item.id);
      const value=(inverted?q.previousClose/q.price-1:q.price/q.previousClose-1)*100;
      if(!Number.isFinite(value))continue;
      bars.push({id:item.id,name:plan.invert.includes(item.id)?`${item.name}（倒数）`:item.name,value,
        unit:plan.invert.includes(item.id)?reciprocalUnit(item.unit):item.unit,valueUnit:'%',sourceName:item.sourceName,sourceUrl:item.sourceUrl,asOf:q.asOf,date:day(q.asOf),timeNote:item.timeNote});
    }
    if(bars.length!==items.length)return empty(plan,series,contextMeta);
    const start=bars.reduce((a,b)=>a.date<b.date?a:b).date,end=bars.reduce((a,b)=>a.date>b.date?a:b).date;
    return {...empty(plan,series,datedContextMeta(contextItem,contextMeta,snapshot,plan.days,start,end)),status:'ready',bars,start,end,count:bars.length,contextRows:contextRowsFor(contextItem,snapshot,plan.days,start,end)};
  }
  const dataMaps=items.map(item=>cleanPoints(item,snapshot,plan.days,true));
  const common=[...dataMaps[0]!.keys()].filter(date=>dataMaps.every(points=>points.has(date))).sort();
  if(plan.kind==='scatter') {
    const returns:{date:string;x:number;y:number}[]=[];
    for(let i=1;i<common.length;i++) {
      const previous=common[i-1]!,current=common[i]!,a0=dataMaps[0]!.get(previous)!.value,a1=dataMaps[0]!.get(current)!.value,b0=dataMaps[1]!.get(previous)!.value,b1=dataMaps[1]!.get(current)!.value;
      if(a0<=0||a1<=0||b0<=0||b1<=0)continue;
      const x=(plan.invert.includes(items[0]!.id)?a0/a1-1:a1/a0-1)*100;
      const y=(plan.invert.includes(items[1]!.id)?b0/b1-1:b1/b0-1)*100;
      if(Number.isFinite(x)&&Number.isFinite(y))returns.push({date:current,x,y});
    }
    if(returns.length<5)return {...empty(plan,series,contextMeta),sampleCount:returns.length,count:returns.length};
    const start=returns[0]!.date,end=returns.at(-1)!.date;
    return {...empty(plan,datedSeries(items,series,dataMaps,end,plan.invert),datedContextMeta(contextItem,contextMeta,snapshot,plan.days,start,end)),status:'ready',rows:returns,sampleCount:returns.length,correlation:pearson(returns),start,end,count:returns.length,contextRows:contextRowsFor(contextItem,snapshot,plan.days,start,end)};
  }
  if(common.length<2) {
    const start=common[0]??null,end=common.at(-1)??null;
    return {...empty(plan,series,contextMeta),start,end,count:common.length};
  }
  const rows:ChartRow[]=common.map(date=>{
    const row:ChartRow={date};
    items.forEach((item,index)=>{const point=dataMaps[index]!.get(date)!,value=plan.invert.includes(item.id)?1/point.value:point.value;
      row[`s${index}`]=plan.kind==='indexed'?100*value/(plan.invert.includes(item.id)?1/dataMaps[index]!.get(common[0]!)!.value:dataMaps[index]!.get(common[0]!)!.value):value;});
    return row;
  });
  const start=common[0]!,end=common.at(-1)!;
  const datedMeta=datedSeries(items,series,dataMaps,end,plan.invert),datedContext=datedContextMeta(contextItem,contextMeta,snapshot,plan.days,start,end);
  const contextRows=contextRowsFor(contextItem,snapshot,plan.days,start,end);
  return {...empty(plan,datedMeta,datedContext),status:'ready',rows,contextRows,start,end,count:common.length};
}

const marketTrendThemes=[
  {title:'主要股市',question:'标普、纳指、沪深300与恒生的相对表现',symbols:['SP500','NASDAQ','000300.SS','HSI'],invert:[],
    takeaway:'同一基日归一为100，比较各市场涨跌幅，不直接比较指数点位。',caveat:'交易时段与休市日期不同；各条曲线止于自己的最后观测。'},
  {title:'黄金与大宗商品',question:'WTI原油、铜与黄金ETF的相对走势',symbols:['CL=F','HG=F','GLD_NAV'],invert:[],
    takeaway:'黄金使用GLD每股净值；原油与铜使用连续参考价格。',caveat:'ETF净值不是现货金价；CFD换月不等于可交易回报。'},
  {title:'主要汇率 · 美元方向',question:'统一美元方向，比较主要货币走势',symbols:['EURUSD=X','GBPUSD=X','CNY=X','JPY=X'],invert:['EURUSD=X','GBPUSD=X'],
    takeaway:'曲线上升表示美元相对该货币走强；欧元、英镑报价取倒数后归一。',caveat:'历史仅覆盖已经采集到的观测，不补造更早汇率。'},
  {title:'科技算力与美债信用锚',question:'费城半导体、纳指100与长债、高收益债的分化与共振',symbols:['SOXX','QQQ','TLT','HYG'],invert:[],
    takeaway:'观察AI算力与芯片板块回调时，长端美债是否避险走强、高收益信用是否受传染。',caveat:'ETF价格受分红除权与美股交易时段约束，缺失日期不补值。'},
] as const;

/** Prepare stable market-trend charts from the current snapshot, independent of report prose. */
export function prepareMarketTrends(snapshot:MarketSnapshot):PreparedChart[] {
  const catalog=evidence(snapshot);
  return marketTrendThemes.map(theme=>{
    const invert:string[]=[...theme.invert],plan:ChartPlan={title:theme.title,question:theme.question,kind:'indexed',symbols:[...theme.symbols],invert,context:null,days:30,
      takeaway:theme.takeaway,caveat:theme.caveat};
    const candidates=theme.symbols.flatMap(id=>{
      const item=catalog.get(id);if(!item)return [];
      const points=cleanPoints(item,snapshot,30,true);
      return points.size?[{item,points}]:[];
    });
    const missing=theme.symbols.length-candidates.length;
    if(missing)plan.caveat+=` 本轮缺少${missing}条序列。`;
    const items=candidates.map(value=>value.item),dataMaps=candidates.map(value=>value.points);
    const series=items.map((item,index)=>{
      const latest=[...dataMaps[index]!.values()].reduce((last,point)=>!last||point.at>last.at?point:last,undefined as {at:number;value:number}|undefined);
      return meta(item,`s${index}`,latest?.at??item.asOf,invert.includes(item.id));
    });
    const common=dataMaps.length?[...dataMaps[0]!.keys()].filter(date=>dataMaps.every(points=>points.has(date))).sort():[];
    if(items.length<2||common.length===0) return {...empty(plan,series),count:common.length,start:common[0]??null,end:common.at(-1)??null};
    preflight([{...plan,symbols:items.map(item=>item.id),invert:invert.filter(id=>items.some(item=>item.id===id))}],snapshot);

    const base=common[0]!,baseValues=dataMaps.map((points,index)=>{
      const value=points.get(base)!.value;
      return invert.includes(items[index]!.id)?1/value:value;
    });
    const dates=[...new Set(dataMaps.flatMap(points=>[...points.keys()].filter(date=>date>=base)))].sort();
    if(dates.length<2)return {...empty(plan,series),start:base,end:base,count:1};
    if(dataMaps.some(points=>![...points.keys()].some(date=>date>base)))plan.caveat+=' 部分序列仅有基日观测，暂不能判断其后走势。';
    const rows:ChartRow[]=dates.map(date=>{
      const row:ChartRow={date};
      items.forEach((item,index)=>{
        const point=dataMaps[index]!.get(date);if(!point)return;
        const value=invert.includes(item.id)?1/point.value:point.value;
        row[`s${index}`]=100*value/baseValues[index]!;
      });
      return row;
    });
    return {...empty(plan,series),status:'ready',rows,start:base,end:dates.at(-1)!,count:dates.length};
  });
}
