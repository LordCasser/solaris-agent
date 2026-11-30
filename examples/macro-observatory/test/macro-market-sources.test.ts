import test from 'node:test';
import assert from 'node:assert/strict';
import { fetchPublicMarketQuote, parseTencentIndexQuote } from '../src/macro/market-data.js';
import { instruments } from '../src/macro/sources.js';

const now=Date.UTC(2026,9,25,12);
const signal=new AbortController().signal;
const tencentQuote='v_sh000300="1~沪深300~000300~4105.33~4036.30~3992.90~231325213~0~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~0.00~0~~20261023161412~69.03~1.71~4109.52~3958.14~";';
const sinaClQuote='var hq_str_hf_CL="103.493,,103.430,103.450,103.920,98.840,04:59:59,99.470,99.100,0,1,3,2026-10-24,纽约原油,0";';
const sinaHgQuote='var hq_str_hf_HG="650.085,,649.750,649.900,652.800,637.150,04:59:35,639.800,639.800,0,2,2,2026-10-24,美铜,0";';

function response(body:string|object,status=200) {
  return new Response(typeof body==='string'?body:JSON.stringify(body),{status,headers:{'content-type':'text/plain'}});
}

test('Tencent CSI 300 quote parses vendor time, confirmed previous close, and bounded daily history',async()=>{
  const parsed=parseTencentIndexQuote(tencentQuote,instruments[6],now);
  assert.equal(parsed.quote.price,4105.33);
  assert.equal(parsed.quote.previousClose,4036.3);
  assert.equal(parsed.quote.sourceUrl,'https://qt.gtimg.cn/q=sh000300');
  assert.equal(parsed.quote.asOf,Date.UTC(2026,9,23,8,14,12));
  const calls:string[]=[];
  const result=await fetchPublicMarketQuote(instruments[6],now,signal,async input=>{
    const url=String(input);calls.push(url);
    if(url.includes('qt.gtimg.cn'))return response(tencentQuote);
    return Response.json({code:0,data:{sh000300:{day:[
      ['2026-10-22','4000','4010','4020','3990','100'],
      ['2026-10-23','3992.9','4105.33','4109.52','3958.14','100'],
      ['2026-10-24','4105','4110','4120','4000','100'],
    ]}}});
  });
  assert.equal(calls.length,2);
  assert.deepEqual(result.quote.series.map(point=>point.close),[4010,4105.33]);
  assert.equal(result.quote.series[0].at,Date.UTC(2026,9,22,7));
  assert.equal(result.quote.marketType,'index');
  assert.equal(result.quote.timeZone,'Asia/Shanghai');
});

test('Sina CFD futures proxies disclose semantics and normalize COMEX copper cents per pound',async()=>{
  const getQuote=async(symbol:'CL=F'|'HG=F',body:string,history:object[])=>fetchPublicMarketQuote(
    instruments.find(instrument=>instrument[0]===symbol)!,now,signal,async input=>String(input).includes('hq.sinajs.cn')?response(body):response(`var=(${JSON.stringify(history)});`));
  const cl=await getQuote('CL=F',sinaClQuote,[
    {date:'2026-10-22',close:'99.1'},
    {date:'2026-10-23',close:'103.430'},
    {date:'2026-10-24',close:'105.0'},
  ]);
  assert.equal(cl.quote.price,103.493);
  assert.equal(cl.quote.name,'WTI 原油 CFD（连续参考）');
  assert.equal(cl.quote.marketType,'cfd');
  assert.equal(cl.quote.previousClose,null);
  assert.equal(cl.quote.changePct,null);
  assert.match(cl.quote.instrument,/^SINA:CFD:CL:/);
  assert.deepEqual(cl.quote.series.map(point=>point.close),[99.1]);

  const hg=await getQuote('HG=F',sinaHgQuote,[{date:'2026-10-22',close:'639.800'}]);
  assert.ok(Math.abs(hg.quote.price-6.50085)<1e-12);
  assert.equal(hg.quote.unit,'USD/lb');
  assert.equal(hg.quote.series[0].close,6.398);
  assert.ok(hg.quote.sourceUrl.includes('hf_HG'));
});

test('public market parsers reject malformed symbols, timestamps, numeric fields, and challenge responses',async()=>{
  const clInst=instruments.find(item=>item[0]==='CL=F')!;
  assert.throws(()=>parseTencentIndexQuote(tencentQuote.replace('000300~','000001~'),instruments[6],now),/invalid-market-symbol/);
  assert.throws(()=>parseTencentIndexQuote(tencentQuote.replace('20261023161412','20261340161412'),instruments[6],now),/invalid-market-quote/);
  assert.throws(()=>parseTencentIndexQuote(tencentQuote.replace('20261023161412','20261026000000'),instruments[6],now),/invalid-market-quote-time/);
  await assert.rejects(fetchPublicMarketQuote(clInst,now,signal,async()=>response('var hq_str_hf_CL="";')),/invalid-market-response/);
  await assert.rejects(fetchPublicMarketQuote(clInst,now,signal,async()=>response('location.href="//sina.com";')),/invalid-market-response/);
  const challenge=await fetchPublicMarketQuote(clInst,now,signal,async input=>String(input).includes('hq.sinajs.cn')
    ?response(sinaClQuote):response('location.href="//sina.com";'));
  assert.equal(challenge.historyError,'invalid-market-history');
  assert.deepEqual(challenge.quote.series,[]);
});

test('series rejects empty and non-finite prices and never includes a future close',async()=>{
  const clInst=instruments.find(item=>item[0]==='CL=F')!;
  const result=await fetchPublicMarketQuote(clInst,now,signal,async input=>String(input).includes('hq.sinajs.cn')
    ?response(sinaClQuote):response(`var=(${JSON.stringify([
      {date:'2026-10-20',close:''},
      {date:'2026-10-21',close:'NaN'},
      {date:'2026-10-22',close:'99.2'},
      {date:'2026-10-23',close:'103.4'},
    ])});`));
  assert.ok(result.quote.series.length<=30);
  assert.ok(result.quote.series.every(point=>Number.isFinite(point.close)&&point.close>0&&point.at<=result.quote.asOf&&point.at<=now));
});
