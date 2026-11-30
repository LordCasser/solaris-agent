import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareChart, prepareMarketTrends } from '../src/macro/charts.js';
import type { ChartPlan, MarketSnapshot, Quote } from '../src/macro/types.js';

const at=(date:number,hour=12)=>Date.UTC(2026,9,date,hour);
const point=(date:number,close:number,hour=12)=>({at:at(date,hour),close});
const quote=(symbol:string,series:{at:number;close:number}[],group:Quote['group']='commodity',unit='USD') :Quote=>({symbol,name:symbol,group,currency:unit,instrument:symbol,
  price:series.at(-1)?.close??0,previousClose:null,changePct:null,asOf:series.at(-1)?.at??at(1),sourceUrl:`https://data.example/${symbol}`,sourceName:'Test source',unit,
  status:'reference',series});
const snapshot=(quotes:Quote[],overrides:Partial<MarketSnapshot>={}):MarketSnapshot=>({id:'trends',collectedAt:at(10),timezone:'UTC',quotes,indicators:[],gaps:[],...overrides});
test('fixed themes preserve later oil and copper dates when GLD_NAV lags, without filling missing points',()=>{
  const input=snapshot([
    quote('CL=F',[point(1,100),point(2,110),point(3,120)]),
    quote('HG=F',[point(1,10),point(2,11),point(3,12)]),
  ],{indicators:[{id:'GLD_NAV',name:'Gold NAV',unit:'USD',value:200,asOf:at(2),sourceName:'NAV source',sourceUrl:'https://data.example/gld',series:[point(1,190),point(2,200)]}]});
  const before=structuredClone(input),data=prepareMarketTrends(input)[1]!;
  assert.equal(data.status,'ready');assert.deepEqual(data.rows.map(row=>row.date),['2026-10-01','2026-10-02','2026-10-03']);
  assert.equal(data.rows[0]!.s0,100);assert.equal(data.rows[0]!.s1,100);assert.equal(data.rows[0]!.s2,100);
  assert.equal(data.rows[2]!.s0,120);assert.equal(data.rows[2]!.s1,120);assert.equal('s2' in data.rows[2]!,false);
  assert.equal(data.series[0]!.asOf,at(3));assert.equal(data.series[2]!.asOf,at(2));
  assert.equal(data.contextSeries,null);assert.deepEqual(input,before);
});

test('indexed trends use one earliest common base date instead of each series own start',()=>{
  const data=prepareMarketTrends(snapshot([
    quote('SP500',[point(1,50),point(2,100),point(3,120)],'equity','index points'),
    quote('NASDAQ',[point(2,200),point(3,220)],'equity','index points'),
    quote('000300.SS',[point(2,300),point(3,270)],'equity','index points'),
  ]))[0]!;
  assert.equal(data.status,'ready');assert.equal(data.start,'2026-10-02');
  assert.deepEqual(data.rows[0],{date:'2026-10-02',s0:100,s1:100,s2:100});
  assert.equal(data.rows[1]!.s0,120);assert.equal(data.rows[1]!.s2,90);
});

test('FX theme inverts EURUSD and GBPUSD so a lower foreign-currency quote means stronger USD',()=>{
  const data=prepareMarketTrends(snapshot([
    quote('EURUSD=X',[point(1,1.2),point(2,1.1)],'fx','USD per EUR'),
    quote('GBPUSD=X',[point(1,1.4),point(2,1.3)],'fx','USD per GBP'),
    quote('CNY=X',[point(1,7),point(2,7.1)],'fx','CNY per USD'),
    quote('JPY=X',[point(1,140),point(2,142)],'fx','JPY per USD'),
  ]))[2]!;
  assert.equal(data.status,'ready');
  assert.ok(Number(data.rows[1]!.s0)>100);assert.ok(Number(data.rows[1]!.s1)>100);
  assert.ok(Number(data.rows[1]!.s2)>100);assert.ok(Number(data.rows[1]!.s3)>100);
  assert.equal(data.series[0]!.name,'EURUSD=X（倒数）');assert.equal(data.series[0]!.unit,'EUR per USD');
});

test('missing members are omitted with a caveat while a theme retains its available comparison',()=>{
  const data=prepareMarketTrends(snapshot([
    quote('SP500',[point(1,100),point(2,105)],'equity','index points'),
    quote('NASDAQ',[point(1,200),point(2,210)],'equity','index points'),
  ]))[0]!;
  assert.equal(data.status,'ready');assert.equal(data.series.length,2);assert.match(data.caveat,/缺少2条序列/);
});

test('themes stay present and insufficient when members have no shared base or too few observations',()=>{
  const noCommon=prepareMarketTrends(snapshot([
    quote('SP500',[point(1,100)],'equity','index points'),quote('NASDAQ',[point(2,200)],'equity','index points'),
  ]))[0]!;
  assert.equal(noCommon.status,'insufficient');assert.equal(noCommon.start,null);assert.equal(noCommon.series.length,2);
  const noFollowup=prepareMarketTrends(snapshot([
    quote('CL=F',[point(1,100)]),quote('HG=F',[point(1,200)]),
  ]))[1]!;
  assert.equal(noFollowup.status,'insufficient');assert.equal(noFollowup.start,'2026-10-01');assert.deepEqual(noFollowup.rows,[]);
  const oneSided=prepareMarketTrends(snapshot([
    quote('CL=F',[point(1,100),point(2,110)]),quote('HG=F',[point(1,200)]),
  ]))[1]!;
  assert.equal(oneSided.status,'ready');assert.equal(oneSided.rows[1]!.s0,110);
  assert.equal('s1' in oneSided.rows[1]!,false);assert.match(oneSided.caveat,/仅有基日观测/);
  const allThemes=prepareMarketTrends(snapshot([]));assert.equal(allThemes.length,4);assert.ok(allThemes.every(chart=>chart.status==='insufficient'));
  const techCredit=prepareMarketTrends(snapshot([
    quote('SOXX',[point(1,200),point(2,180)],'equity','USD/share'),
    quote('TLT',[point(1,90),point(2,92)],'equity','USD/share'),
  ]))[3]!;
  assert.equal(techCredit.status,'ready');assert.equal(techCredit.rows[1]!.s0,90);assert.ok(Number(techCredit.rows[1]!.s1)>100);
});

test('trend preparation filters future and nonpositive values and uses the actual latest valid timestamp',()=>{
  const data=prepareMarketTrends(snapshot([
    quote('SP500',[point(1,100),point(2,110),{at:at(3),close:0},{at:at(4),close:999},{at:at(2,18),close:112}], 'equity','index points'),
    quote('NASDAQ',[point(1,200),point(2,220),point(3,240)],'equity','index points'),
  ],{collectedAt:at(3)}))[0]!;
  assert.equal(data.status,'ready');assert.equal(data.end,'2026-10-03');
  assert.equal(data.rows.some(row=>row.s0===999||row.s0===0),false);
  assert.equal(data.rows.find(row=>row.date==='2026-10-02')!.s0,112);
  assert.equal(data.series[0]!.asOf,at(2,18));
});

test('legacy prepareChart still uses strict common dates and common-end metadata',()=>{
  const input=snapshot([
    quote('A',[point(1,100),point(2,110),point(3,120)]),quote('B',[point(1,200),point(2,220)]),
  ]);
  const plan:ChartPlan={title:'Legacy',question:'Legacy shared window?',kind:'indexed',symbols:['A','B'],invert:[],context:null,days:30,takeaway:'Neutral.',caveat:'Neutral.'};
  const data=prepareChart(plan,input);
  assert.equal(data.status,'ready');assert.equal(data.end,'2026-10-02');assert.equal(data.rows.length,2);
  assert.equal(data.series[0]!.asOf,at(2));
});
