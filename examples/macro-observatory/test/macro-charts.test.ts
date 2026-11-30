import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareChart, validateCharts, type PreparedChart } from '../src/macro/charts.js';
import { validateEvidence, parseDraft } from '../src/macro/report.js';
import type { ChartPlan, Draft, Quote, Snapshot } from '../src/macro/types.js';

const collectedAt=Date.UTC(2026,9,25,12);
const point=(day:number,close:number)=>({at:Date.UTC(2026,9,day,12),close});
const quote=(symbol:string,name:string,group:Quote['group'],unit:string,series:{at:number;close:number}[],more:Partial<Quote>={}):Quote=>({symbol,name,group,currency:unit,instrument:symbol,price:series.at(-1)!.close,previousClose:series.at(-2)?.close??null,changePct:null,asOf:series.at(-1)!.at,sourceUrl:`https://data.example/${symbol}`,sourceName:'Test Source',unit,status:'reference',series,...more});
const snapshot=(overrides:Partial<Snapshot>={}):Snapshot=>({id:'chart-snapshot',kind:'hourly',scheduledAt:collectedAt-1000,collectedAt,day:'2026-10-25',timezone:'UTC',sources:[{id:'s1',region:'US',title:'Market note',url:'https://news.example/1',excerpt:'fact',publishedAt:null,retrievedAt:collectedAt}],quotes:[
  quote('GOLD','Gold','commodity','USD/oz',[point(20,100),point(21,102),point(22,101),point(23,105),point(24,107),point(25,110)]),
  quote('SPX','S&P 500','equity','index points',[point(20,5000),point(21,5100),point(22,5050),point(23,5150),point(24,5200),point(25,5300)],{marketType:'index'}),
  quote('NDX','Nasdaq','equity','index points',[point(20,16000),point(21,16200),point(22,16300),point(23,16100),point(24,16600),point(25,16800)],{marketType:'index'}),
  quote('EURUSD=X','Euro/Dollar','fx','USD per EUR',[point(20,1.1),point(21,1.11),point(22,1.09),point(23,1.12),point(24,1.13),point(25,1.14)]),
],knowledge:[],activeThreads:[],gaps:[],history:{total:0,previousId:null,memory:'',briefMemory:'',recent:[],calibration:null},evaluations:[],changes:{baselineId:null,since:null,newsSourceIds:[],unverifiedSourceIds:[],marketMoves:[]},market:{closed:false,reason:'open',nextOpenAt:null},heldInformation:[],reopeningObservations:[],indicators:[{id:'US10Y',name:'US 10-year Treasury yield',unit:'%',value:4.2,asOf:point(25,4.2).at,sourceName:'Rates API',sourceUrl:'https://rates.example/10y',series:[point(20,4),point(21,4.1),point(22,4.05),point(23,4.15),point(24,4.17),point(25,4.2)]}],...overrides});
const plan=(overrides:Partial<ChartPlan>={}):ChartPlan=>({title:'Gold and equities',question:'Did the assets move together?',kind:'indexed',symbols:['GOLD','SPX','NDX'],invert:[],context:'US10Y',days:30,takeaway:'Gold and equity indices rose over the period.',caveat:'A short window does not establish a causal link.',...overrides});
const draft=(charts:ChartPlan[]=[]):Draft=>({snapshotId:'chart-snapshot',title:'Market',summary:'Summary',regime:'mixed',structuralBackdrop:[{region:'US',issue:'Fiscal debt',interaction:'Rates firm',pressure:'elevated',sourceIds:['s1']}],developments:[{region:'US',domain:'monetary_fiscal',headline:'Rates',detail:'Steady',sourceIds:['s1']}],transmission:[],threads:[{id:'rates-gold-thread',title:'Rates and Gold',domain:'monetary_fiscal',status:'monitoring',hypothesis:'Real rates anchor gold',latestEvidence:'Firm',falsificationTriggers:'Breakout',watchSymbols:['GOLD'],watchQueries:[],sourceIds:['s1']}],charts,outlook:'Outlook',forecasts:[],risks:['Shock'],memory:'Memory',calibrationNotes:[],heldReviews:[]});

test('indexed series use a shared base date and same-date independent context rows',()=>{
  const data=prepareChart(plan(),snapshot());
  assert.equal(data.status,'ready');assert.equal(data.start,'2026-10-20');assert.equal(data.count,6);
  assert.deepEqual(data.rows[0],{date:'2026-10-20',s0:100,s1:100,s2:100});
  assert.equal(data.rows[1]!.s0,102);assert.deepEqual(data.contextRows[0],{date:'2026-10-20',value:4});
  assert.equal(data.contextSeries!.unit,'%');assert.equal(data.series[0]!.asOf,point(25,110).at);
});

test('single indexed and levels series require a distinct existing context and prepare successfully',()=>{
  for(const kind of ['indexed','levels'] as const) {
    const single=plan({kind,symbols:['GOLD'],context:'US10Y'});
    const data=prepareChart(single,snapshot());
    assert.equal(data.status,'ready');assert.equal(data.series.length,1);assert.equal(data.contextSeries!.id,'US10Y');
    assert.doesNotThrow(()=>parseDraft(JSON.stringify(draft([single]))));
    assert.throws(()=>validateCharts([plan({kind,symbols:['GOLD'],context:null})],snapshot()),/invalid-chart-schema|invalid-chart-symbol-count/);
    assert.throws(()=>parseDraft(JSON.stringify(draft([plan({kind,symbols:['GOLD'],context:null})]))),/invalid-macro-report/);
    assert.throws(()=>validateCharts([plan({kind,symbols:['GOLD'],context:'MISSING'})],snapshot()),/invalid-chart-unknown-context/);
    assert.throws(()=>validateCharts([plan({kind,symbols:['GOLD'],context:'GOLD'})],snapshot()),/invalid-chart-context-repeated/);
  }
});

test('scatter still requires two plotted symbols even when context is supplied',()=>{
  const single=plan({kind:'scatter',symbols:['GOLD'],context:'US10Y'});
  assert.throws(()=>validateCharts([single],snapshot()),/invalid-chart-schema/);
  assert.throws(()=>parseDraft(JSON.stringify(draft([single]))),/invalid-macro-report/);
});

test('daily deduplication keeps the latest observation, excludes future and invalid prices, and uses shared dates',()=>{
  const base=snapshot(),sameDay=Date.UTC(2026,9,22,18);
  const modified=snapshot({quotes:base.quotes.map(q=>q.symbol==='GOLD'?{...q,series:[...q.series,{at:sameDay,close:103},{at:collectedAt+1,close:999},{at:Date.UTC(2026,9,24,20),close:0}]}:q)});
  const data=prepareChart(plan({symbols:['GOLD','SPX','NDX'],context:null}),modified);
  assert.equal(data.rows.find(row=>row.date==='2026-10-22')!.s0,103);
  assert.equal(data.rows.some(row=>row.date==='2026-10-24'),true);
  assert.ok(data.rows.every(row=>row.s0!==999&&row.s0!==0));
});

test('indexed inverse FX values are rebased after inversion and shared base is not selected per series',()=>{
  const data=prepareChart(plan({kind:'indexed',symbols:['GOLD','EURUSD=X'],invert:['EURUSD=X'],context:null}),snapshot());
  assert.equal(data.rows[0]!.s0,100);assert.equal(data.rows[0]!.s1,100);
  assert.ok(Math.abs((data.rows[1]!.s1 as number)-100*(1/1.11)/(1/1.1))<1e-9);
  assert.equal(data.series[1]!.name,'Euro/Dollar（倒数）');assert.equal(data.series[1]!.unit,'EUR per USD');
});

test('validation rejects unknown IDs, repeated symbols, invalid invert, incompatible levels, rates as indexed data, and unsafe content',()=>{
  const retained=snapshot();
  for(const invalid of [
    plan({symbols:['GOLD','MISSING']}),plan({symbols:['GOLD','GOLD']}),plan({invert:['SPX']}),
    plan({kind:'levels',symbols:['SPX','NDX'],context:null}),plan({kind:'indexed',symbols:['GOLD','US10Y'],context:null}),
    plan({title:'<script>alert(1)</script>'}),plan({question:'Look at https://evil.example'}),
  ])assert.throws(()=>validateCharts([invalid],retained),/invalid-chart/);
  assert.throws(()=>validateCharts([plan(),plan(),plan(),plan()],retained),/invalid-chart-schema/);
  assert.throws(()=>validateCharts([plan({kind:'scatter',symbols:['GOLD','SPX','NDX']})],retained),/invalid-chart-schema/);
  assert.throws(()=>validateCharts([plan({symbols:['GOLD','SPX'],context:'GOLD'})],retained),/invalid-chart-context-repeated/);
});

test('exchange-rate labels are not mistaken for yield indicators, while percentage yields cannot be indexed',()=>{
  const currencyIndicator={id:'USD-CNY',name:'USD/CNY exchange rate',unit:'CNY per USD',value:7.2,asOf:point(25,7.2).at,sourceName:'Rates API',sourceUrl:'https://rates.example/usdcny',series:[point(20,7.1),point(21,7.11),point(22,7.12),point(23,7.13),point(24,7.14),point(25,7.2)]};
  const currencySnapshot=snapshot({indicators:[currencyIndicator]});
  assert.doesNotThrow(()=>validateCharts([plan({symbols:['GOLD','USD-CNY'],context:null})],currencySnapshot));
  const yieldIndicator={...currencyIndicator,id:'REAL-YIELD',name:'Real yield rate',unit:'percent'};
  assert.throws(()=>validateCharts([plan({symbols:['GOLD','REAL-YIELD'],context:null})],snapshot({indicators:[yieldIndicator]})),/invalid-chart-indexed-rate/);
});

test('levels rejects index points with missing equity metadata and plotted source times stop at common end',()=>{
  const indicators=[
    {id:'SP500',name:'S&P 500',unit:'index points',value:5300,asOf:point(25,5300).at,sourceName:'Macro API',sourceUrl:'https://macro.example/sp500',series:[point(20,5000),point(21,5100),point(22,5050),point(23,5150),point(24,5200)]},
    {id:'NASDAQ',name:'Nasdaq Composite',unit:'index points',value:16800,asOf:point(25,16800).at,sourceName:'Macro API',sourceUrl:'https://macro.example/nasdaq',series:[point(20,16000),point(21,16200),point(22,16300),point(23,16100),point(24,16600)]},
  ];
  assert.throws(()=>validateCharts([plan({kind:'levels',symbols:['SP500','NASDAQ'],context:null})],snapshot({indicators})),/invalid-chart-levels-index-axis/);
  const base=snapshot(),quotes=base.quotes.map(q=>q.symbol==='GOLD'?{...q,series:q.series.slice(0,-1),price:107,asOf:point(24,107).at}:q);
  const data=prepareChart(plan({symbols:['GOLD','SPX'],context:'US10Y'}),snapshot({quotes}));
  assert.equal(data.end,'2026-10-24');
  assert.equal(data.series[1]!.asOf,point(24,5200).at);
  assert.equal(data.contextSeries!.asOf,point(24,4.17).at);
});

test('scatter uses only adjacent common-date returns, needs five pairs, and withholds short-sample correlation',()=>{
  const data=prepareChart(plan({kind:'scatter',symbols:['GOLD','SPX'],context:null}),snapshot());
  assert.equal(data.status,'ready');assert.equal(data.sampleCount,5);assert.equal(data.correlation,null);
});

test('scatter with fewer than five paired returns is strictly empty and does not expose a correlation',()=>{
  const quotes=snapshot().quotes.map(q=>['GOLD','SPX'].includes(q.symbol)?{...q,series:q.series.slice(1)}:q);
  const data=prepareChart(plan({kind:'scatter',symbols:['GOLD','SPX'],context:'US10Y'}),snapshot({quotes}));
  assert.equal(data.status,'insufficient');assert.equal(data.sampleCount,4);assert.equal(data.correlation,null);
  assert.deepEqual(data.rows,[]);assert.deepEqual(data.contextRows,[]);assert.equal(data.start,null);assert.equal(data.end,null);
});

test('scatter reports Pearson only at ten actual paired daily returns',()=>{
  const days=Array.from({length:12},(_,i)=>({at:Date.UTC(2026,9,1+i,12),close:100+i*i}));
  const long=snapshot({collectedAt:Date.UTC(2026,9,13,12),quotes:[quote('A','A','commodity','USD',days),quote('B','B','commodity','USD',days.map((p,i)=>({...p,close:200+i*i*2})))]});
  const data=prepareChart(plan({kind:'scatter',symbols:['A','B'],context:null,days:30}),long);
  assert.equal(data.status,'ready');assert.equal(data.sampleCount,11);assert.equal(data.correlation,1);
});

test('scatter applies inversion to adjacent FX returns and exposes reciprocal metadata',()=>{
  const data=prepareChart(plan({kind:'scatter',symbols:['EURUSD=X','SPX'],invert:['EURUSD=X'],context:null}),snapshot());
  assert.equal(data.status,'ready');
  assert.ok(Math.abs(Number(data.rows[0]!.x)-(1.1/1.11-1)*100)<1e-9);
  assert.equal(data.series[0]!.name,'Euro/Dollar（倒数）');assert.equal(data.series[0]!.unit,'EUR per USD');
});

test('change computes source-time daily changes and inverse FX with reciprocal direction',()=>{
  const data=prepareChart(plan({kind:'change',symbols:['EURUSD=X'],invert:['EURUSD=X'],context:null}),snapshot());
  assert.equal(data.status,'ready');assert.equal(data.bars[0]!.date,'2026-10-25');
  assert.ok(Math.abs(data.bars[0]!.value-(1.13/1.14-1)*100)<1e-9);
  assert.equal(data.bars[0]!.name,'Euro/Dollar（倒数）');assert.equal(data.bars[0]!.unit,'EUR per USD');assert.equal(data.bars[0]!.valueUnit,'%');
  assert.equal(data.bars[0]!.asOf,point(25,1.14).at);
  assert.throws(()=>prepareChart(plan({kind:'change',symbols:['GOLD'],context:null}),snapshot({quotes:[quote('GOLD','Gold','commodity','USD/oz',[point(25,110)],{previousClose:null})]})),/invalid-chart-change-previous-close/);
});

test('insufficient shared dates and malformed plans are explicit and charts field is strictly required in v2',()=>{
  const current=snapshot({quotes:[quote('GOLD','Gold','commodity','USD/oz',[point(25,110)]),quote('SPX','S&P 500','equity','index points',[point(24,5200)])]});
  const data=prepareChart(plan({symbols:['GOLD','SPX'],context:null}),current);
  assert.equal(data.status,'insufficient');assert.equal(data.start,null);
  const withoutCharts={...draft()} as Record<string,unknown>;delete withoutCharts.charts;
  assert.throws(()=>parseDraft(JSON.stringify(withoutCharts)),/invalid-macro-report/);
  assert.deepEqual(parseDraft(JSON.stringify(draft([plan()]))).charts,[plan()]);
  assert.throws(()=>parseDraft(JSON.stringify({...draft(),charts:[{...plan(),data:[1,2,3]}]})),/invalid-macro-report/);
  assert.throws(()=>validateEvidence(draft([plan({symbols:['GOLD','UNKNOWN']})]),snapshot()),/invalid-chart-unknown-id/);
});
