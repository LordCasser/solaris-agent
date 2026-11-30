import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { request as httpRequest } from 'node:http';
import { gunzipSync } from 'node:zlib';
import { demoStore } from '../src/macro/demo.js';
import { createMacroHttpServer } from '../src/macro/http.js';
import { DAY, HOUR, type Quote, type Report } from '../src/macro/types.js';
import { MacroStore } from '../src/macro/store.js';

function insert(store:MacroStore,base:Report,options:{id:string;kind?:'hourly'|'daily';at:number;quotes?:Quote[]}) {
  const kind=options.kind??'hourly',report:Report={...structuredClone(base),id:options.id,snapshotId:options.id,kind,scheduledAt:options.at,
    publishedAt:options.at,snapshot:{...structuredClone(base.snapshot),id:options.id,kind,scheduledAt:options.at,quotes:options.quotes??[]}};
  store.db.prepare('INSERT INTO reports(id,kind,at,body) VALUES (?,?,?,?)').run(report.id,report.kind,report.scheduledAt,JSON.stringify(report));
  return report;
}

async function serve(t:TestContext,store:MacroStore) {
  const token='macro-dashboard-test-token-long-enough',server=await createMacroHttpServer({store,token,status:async()=>({timezone:'Asia/Shanghai',mode:'test'})});
  await new Promise<void>(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(async()=>{server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));store.close();});
  const address=server.address() as {port:number};
  return {base:`http://127.0.0.1:${address.port}`,headers:{authorization:`Bearer ${token}`}};
}

function rawResponse(base:string,path:string,options:{method?:string;headers?:Record<string,string>}={}) {
  const target=new URL(base);
  return new Promise<{status:number;headers:import('node:http').IncomingHttpHeaders;body:Buffer}>((resolve,reject)=>{
    const request=httpRequest({hostname:target.hostname,port:target.port,path,method:options.method??'GET',headers:options.headers},response=>{
      const chunks:Buffer[]=[];
      response.on('data',chunk=>chunks.push(Buffer.from(chunk)));
      response.once('end',()=>resolve({status:response.statusCode??0,headers:response.headers,body:Buffer.concat(chunks)}));
    });
    request.once('error',reject);request.end();
  });
}

function post(url:string,headers:Record<string,string>,path:string,body:unknown) {
  return fetch(`${url}${path}`,{method:'POST',headers:{...headers,'content-type':'application/json'},body:JSON.stringify(body)});
}

function quote(symbol:string,at:number,instrument=symbol,currency='USD',series:Quote['series']=[],price=100):Quote {
  return {symbol,name:symbol,group:'equity',currency,instrument,price,previousClose:null,changePct:null,asOf:at,sourceUrl:'https://example.invalid',status:'reference',series};
}

test('authenticated latest includes pending closure evidence, active tracking threads, and /api/threads ledger',async t=>{
  const store=demoStore(),base=store.latest('hourly')!,at=Date.now();
  const snapshot={...structuredClone(base.snapshot),id:'held-api-snapshot',collectedAt:at,sources:[{id:'pending-source',region:'Global' as const,title:'Source headline',url:'https://news.example/important',excerpt:'An important but unverified lead',publishedAt:null,retrievedAt:at}],changes:{baselineId:null,since:null,newsSourceIds:[],unverifiedSourceIds:[],marketMoves:[]}};
  store.holdInformation([{region:'Global',domain:'geopolitics_energy',headline:'A material lead',detail:'Needs verification after reopening',sourceIds:['pending-source']}],snapshot);
  const {base:url,headers}=await serve(t,store);
  assert.equal((await fetch(`${url}/api/latest`)).status,401);
  assert.equal((await fetch(`${url}/api/threads`)).status,401);
  const latest=await fetch(`${url}/api/latest`,{headers}).then(r=>r.json());
  assert.equal(latest.heldInformation.length,1);
  assert.equal(latest.heldInformation[0].sources[0].publishedAt,null);
  assert.equal(latest.heldInformation[0].sources[0].url,'https://news.example/important');
  assert.equal(latest.heldInformation[0].recordedAt,at);
  assert.ok(Array.isArray(latest.activeThreads)&&latest.activeThreads.length>=2);
  const threadsRes=await fetch(`${url}/api/threads`,{headers}).then(r=>r.json());
  assert.ok(Array.isArray(threadsRes.items)&&threadsRes.items.some((item:{id:string;updateCount:number})=>item.id==='ai-capex-semiconductor-cycle'&&item.updateCount>=4));
});

test('latest market follows the newest usable collected snapshot without changing published reports',async t=>{
  const store=demoStore(),base=store.latest('hourly')!,original=JSON.stringify(base),at=Date.now();
  const snapshot=(id:string,collectedAt:number,quotes:Quote[],options:{closed?:boolean;indicators?:NonNullable<Report['snapshot']['indicators']>}={})=>({
    ...structuredClone(base.snapshot),id,collectedAt,quotes,indicators:options.indicators??[],market:{closed:options.closed??false,reason:'test',nextOpenAt:null},gaps:[`gap-${id}`],
  });
  const newest=snapshot('market-newest',at+2,[quote('NEW',at+2)]);
  store.saveSnapshot(newest);
  store.saveSnapshot(snapshot('market-older-inserted-later',at+1,[quote('OLD',at+1)]));
  store.saveSnapshot(snapshot('market-empty-open',at+3,[]));
  store.saveSnapshot(snapshot('market-closed',at+4,[quote('CLOSED',at+4)],{closed:true}));
  const {base:url,headers}=await serve(t,store),response=await fetch(`${url}/api/latest`,{headers});
  assert.equal(response.status,200);
  const latest=await response.json() as {hourly:Report;daily:Report;market:{id:string;collectedAt:number;timezone:string;quotes:Quote[];indicators?:unknown[];gaps:string[]};heldInformation:unknown[]};
  assert.equal(latest.market.id,'market-newest');
  assert.equal(latest.market.collectedAt,at+2);
  assert.deepEqual(latest.market.quotes,[quote('NEW',at+2)]);
  assert.deepEqual(latest.market.gaps,['gap-market-newest']);
  assert.deepEqual(Object.keys(latest.market).sort(),['collectedAt','gaps','id','indicators','quotes','timezone'].sort());
  assert.equal(latest.hourly.id,base.id);assert.equal(latest.daily.id,store.latest('daily')!.id);
  assert.equal(JSON.stringify(store.report(base.id)),original);
});

test('latest market skips empty snapshots, returns null when no usable data exists, and keeps auth',async t=>{
  const demo=demoStore(),base=demo.latest('hourly')!;demo.close();
  const store=new MacroStore(':memory:');
  const empty={...structuredClone(base.snapshot),id:'empty-market-snapshot',collectedAt:Date.now(),quotes:[],indicators:[],market:{closed:false,reason:'test',nextOpenAt:null}};
  store.saveSnapshot(empty);
  const {base:url,headers}=await serve(t,store);
  assert.equal((await fetch(`${url}/api/latest`)).status,401);
  const latest=await fetch(`${url}/api/latest`,{headers}).then(r=>r.json());
  assert.equal(latest.market,null);
  assert.equal(latest.hourly,null);assert.equal(latest.daily,null);
});

test('activity groups published reports by configured timezone date',async t=>{
  const store=demoStore(),base=store.latest('hourly')!,now=Date.now();
  const utcMidnight=Date.UTC(new Date(now).getUTCFullYear(),new Date(now).getUTCMonth(),new Date(now).getUTCDate())-DAY;
  insert(store,base,{id:'before-shanghai-midnight',at:utcMidnight-8*HOUR-60_000}); // 23:59 Shanghai
  insert(store,base,{id:'after-shanghai-midnight',at:utcMidnight-8*HOUR+60_000}); // 00:01 Shanghai
  insert(store,base,{id:'same-local-day-daily',kind:'daily',at:utcMidnight-7*HOUR});
  const {base:url,headers}=await serve(t,store),response=await fetch(`${url}/api/activity`,{headers});
  assert.equal(response.status,200);
  const result=await response.json() as {days:{date:string;hourly:number;daily:number}[];total:number};
  const crossing=result.days.filter(day=>day.date===new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Shanghai'}).format(new Date(utcMidnight-8*HOUR-60_000))||day.date===new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Shanghai'}).format(new Date(utcMidnight-8*HOUR+60_000)));
  assert.equal(crossing.length,2);
  assert.ok(crossing.some(day=>day.hourly===1&&day.daily===0));
  assert.ok(crossing.some(day=>day.hourly===1&&day.daily===1));
  assert.equal(result.total,store.list({limit:100}).items.length);
});

test('market history uses real same-contract points, de-duplicates timestamps and drops future observations',async t=>{
  const store=demoStore(),base=store.latest('hourly')!,now=Date.now(),old=now-3*DAY;
  insert(store,base,{id:'old-contract',at:old,quotes:[quote('ABC',old,'ABC-OLD','USD',[{at:old+HOUR,close:91}],91)]});
  insert(store,base,{id:'latest-contract',at:now-2*HOUR,quotes:[quote('ABC',now-2*HOUR,'ABC-NEW','EUR',[
    {at:old+HOUR,close:95},{at:now-HOUR,close:99},{at:now-HOUR,close:100},{at:now+HOUR,close:999},
  ],101)]});
  const {base:url,headers}=await serve(t,store),response=await post(url,headers,'/api/market-history/queries',{symbol:'ABC',days:7});
  assert.equal(response.status,200);
  const result=await response.json() as {symbol:string;currency:string;instrument:string;points:{at:number;close:number}[]};
  assert.deepEqual({symbol:result.symbol,currency:result.currency,instrument:result.instrument},{symbol:'ABC',currency:'EUR',instrument:'ABC-NEW'});
  assert.deepEqual(result.points,[{at:old+HOUR,close:95},{at:now-HOUR,close:100},{at:now-2*HOUR,close:101}].sort((a,b)=>a.at-b.at));
  const missing=await post(url,headers,'/api/market-history/queries',{symbol:'UNKNOWN'});
  assert.equal(missing.status,404);
  assert.equal((await missing.json()).error.code,'not-found');
  const parameterized=await fetch(`${url}/api/market-history?symbol=ABC&days=31`,{headers});
  assert.equal(parameterized.status,400);
  assert.equal((await parameterized.json()).error.code,'invalid-query');
  const invalid=await post(url,headers,'/api/market-history/queries',{symbol:'ABC',days:31});
  assert.equal(invalid.status,422);
  assert.equal((await invalid.json()).error.code,'invalid-value');
});

test('reports day filtering preserves seq cursor pagination and validates calendar dates',async t=>{
  const store=demoStore(),base=store.latest('hourly')!,now=Date.now(),today=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Shanghai'}).format(new Date(now)),dayDate=new Date(`${today}T00:00:00Z`);
  dayDate.setUTCDate(dayDate.getUTCDate()-1);
  const day=dayDate.toISOString().slice(0,10),target=Date.parse(`${day}T04:00:00.000Z`);
  store.db.exec('DELETE FROM reports');
  insert(store,base,{id:'matching-day-a',at:target});
  insert(store,base,{id:'other-day',at:Date.parse(`${day}T00:00:00.000+08:00`)-60_000});
  insert(store,base,{id:'matching-day-b',at:target+HOUR});
  insert(store,base,{id:'matching-day-c',at:target+2*HOUR});
  const {base:url,headers}=await serve(t,store);
  const defaults=await (await fetch(`${url}/api/reports`,{headers})).json() as {items:{id:string}[];next:number|null};
  assert.deepEqual(defaults.items.map(item=>item.id),['matching-day-c','matching-day-b','other-day','matching-day-a']);
  assert.equal(defaults.next,null);
  const first=await (await post(url,headers,'/api/reports/queries',{day,limit:2})).json() as {items:{id:string}[];next:number|null};
  assert.deepEqual(first.items.map(item=>item.id),['matching-day-c','matching-day-b']);
  assert.equal(typeof first.next,'number');
  const second=await (await post(url,headers,'/api/reports/queries',{day,limit:2,before:first.next})).json() as {items:{id:string}[];next:number|null};
  assert.deepEqual(second.items.map(item=>item.id),['matching-day-a']);
  assert.equal(second.next,null);
  const parameterized=await fetch(`${url}/api/reports?day=2026-02-30`,{headers});
  assert.equal(parameterized.status,400);
  assert.equal((await parameterized.json()).error.code,'invalid-query');
  const invalid=await post(url,headers,'/api/reports/queries',{day:'2026-02-30'});
  assert.equal(invalid.status,422);
  assert.equal((await invalid.json()).error.code,'invalid-value');
});

test('static allowlist serves built assets with CSP and keeps traversal, private paths and API authorization closed',async t=>{
  const store=demoStore(),{base,headers}=await serve(t,store),htmlResponse=await fetch(base);
  assert.equal(htmlResponse.status,200);
  const html=await htmlResponse.text(),csp=htmlResponse.headers.get('content-security-policy')!;
  assert.match(csp,/style-src 'self' 'unsafe-inline'/);
  assert.match(csp,/script-src 'self'/);
  assert.match(csp,/font-src 'self'/);
  const script=html.match(/src="(\/assets\/[-\w.]+\.js)"/)?.[1],stylesheet=html.match(/href="(\/assets\/[-\w.]+\.css)"/)?.[1];
  assert.ok(script);assert.ok(stylesheet);
  const scriptPlain=await rawResponse(base,script,{headers:{'accept-encoding':'gzip;q=0, *;q=1'}});
  assert.equal(scriptPlain.status,200);assert.match(scriptPlain.headers['content-type']!,/^text\/javascript/);assert.equal(scriptPlain.headers['content-encoding'],undefined);
  assert.equal(scriptPlain.headers['cache-control'],'public, max-age=31536000, immutable');assert.equal(scriptPlain.headers.vary,'Accept-Encoding');
  const scriptGzip=await rawResponse(base,script,{headers:{'accept-encoding':'gzip'}});
  assert.equal(scriptGzip.status,200);assert.equal(scriptGzip.headers['content-encoding'],'gzip');assert.equal(Number(scriptGzip.headers['content-length']),scriptGzip.body.length);
  assert.deepEqual(gunzipSync(scriptGzip.body),scriptPlain.body);
  const scriptHead=await rawResponse(base,script,{method:'HEAD',headers:{'accept-encoding':'gzip'}});
  assert.equal(scriptHead.status,200);assert.equal(scriptHead.headers['content-encoding'],'gzip');assert.equal(scriptHead.headers['content-length'],scriptGzip.headers['content-length']);assert.equal(scriptHead.body.length,0);
  const cssGzip=await rawResponse(base,stylesheet,{headers:{'accept-encoding':'gzip, br'}});
  assert.equal(cssGzip.status,200);assert.equal(cssGzip.headers['content-encoding'],'gzip');assert.equal(cssGzip.headers.vary,'Accept-Encoding');
  assert.equal(cssGzip.headers['cache-control'],'public, max-age=31536000, immutable');
  const css=gunzipSync(cssGzip.body).toString('utf8'),font=css.match(/url\((\/assets\/[-\w.]+\.woff2)\)/)?.[1];
  assert.ok(font,'Vite stylesheet should reference a bundled WOFF2 font');
  const fontResponse=await rawResponse(base,font,{headers:{'accept-encoding':'gzip'}});
  assert.equal(fontResponse.status,200);assert.equal(fontResponse.headers['content-type'],'font/woff2');assert.equal(fontResponse.headers['content-encoding'],undefined);
  assert.equal(fontResponse.headers['cache-control'],'public, max-age=31536000, immutable');
  const fontHead=await rawResponse(base,font,{method:'HEAD'});
  assert.equal(fontHead.status,200);assert.equal(fontHead.headers['content-type'],'font/woff2');assert.equal(fontHead.headers['content-length'],fontResponse.headers['content-length']);assert.equal(fontHead.body.length,0);
  const htmlGzip=await rawResponse(base,'/',{headers:{'accept-encoding':'gzip'}});
  assert.equal(htmlGzip.status,200);assert.equal(htmlGzip.headers['content-encoding'],'gzip');assert.equal(htmlGzip.headers['cache-control'],'no-store');assert.equal(htmlGzip.headers.vary,'Accept-Encoding');
  assert.equal(Number(htmlGzip.headers['content-length']),htmlGzip.body.length);
  assert.deepEqual(gunzipSync(htmlGzip.body),Buffer.from(html));
  const htmlHead=await rawResponse(base,'/',{method:'HEAD',headers:{'accept-encoding':'gzip'}});
  assert.equal(htmlHead.headers['content-encoding'],'gzip');assert.equal(htmlHead.headers['content-length'],htmlGzip.headers['content-length']);assert.equal(htmlHead.body.length,0);
  assert.equal((await fetch(`${base}/assets/%2e%2e/.env`)).status,404);
  assert.equal((await rawResponse(base,`/assets/%2e%2e${script}`)).status,404);
  assert.equal((await fetch(`${base}/.env`)).status,404);
  assert.equal((await fetch(`${base}/?x=1`)).status,400);
  const unauthorized=await fetch(`${base}/api/activity`);
  assert.equal(unauthorized.status,401);
  assert.equal(unauthorized.headers.get('www-authenticate'),'Bearer');
  assert.equal((await unauthorized.json()).error.code,'unauthorized');
  const unauthorizedHead=await fetch(`${base}/api/activity`,{method:'HEAD'});
  assert.equal(unauthorizedHead.status,405);
  assert.equal(unauthorizedHead.headers.get('allow'),'GET');
  assert.equal(await unauthorizedHead.text(),'');
  const head=await fetch(base,{method:'HEAD'});assert.equal(head.status,200);assert.equal(await head.text(),'');
  assert.equal((await fetch(`${base}/api/activity`,{headers})).status,200);
});
