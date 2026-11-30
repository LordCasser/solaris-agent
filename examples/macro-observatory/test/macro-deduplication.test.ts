import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { MacroStore } from '../src/macro/store.js';
import { DAY, WEEK, type Draft, type Quote, type Snapshot } from '../src/macro/types.js';

const at=Date.UTC(2026,9,25,12);
const quote=(asOf:number,price=100):Quote=>({symbol:'GOLD',name:'Gold',group:'commodity',currency:'USD',unit:'USD/oz',instrument:'gold',price,previousClose:99,changePct:null,asOf,status:'reference',series:[],sourceUrl:'https://data.example/gold'});
const snapshot=(id:string,scheduledAt:number):Snapshot=>({id,kind:'hourly',scheduledAt,collectedAt:scheduledAt,day:'2026-10-25',timezone:'UTC',sources:[{id:'s1',region:'US',title:'Gold thesis',url:'https://news.example/gold',excerpt:'fact',publishedAt:null,retrievedAt:scheduledAt}],quotes:[quote(scheduledAt-1)],indicators:[],knowledge:[],activeThreads:[],gaps:[],history:{total:0,previousId:null,memory:'',briefMemory:'',recent:[],calibration:null},evaluations:[],changes:{baselineId:null,since:null,newsSourceIds:[],unverifiedSourceIds:[],marketMoves:[]},market:{closed:false,reason:'open',nextOpenAt:null},heldInformation:[],reopeningObservations:[]});
const draft=(id:string,confidence:number):Draft=>({snapshotId:id,title:'Same macro thesis',summary:'Unchanged market thesis',regime:'mixed',structuralBackdrop:[{region:'US',issue:'Fiscal debt',interaction:'Gold support',pressure:'elevated',sourceIds:['s1']}],developments:[{region:'US',domain:'monetary_fiscal',headline:'Gold note',detail:'Steady',sourceIds:['s1']}],transmission:[],threads:[{id:'gold-inflation-watch',title:'Gold Watch',domain:'monetary_fiscal',status:'monitoring',hypothesis:'Gold holds',latestEvidence:'Steady',falsificationTriggers:'Real rate spike',watchSymbols:['GOLD'],watchQueries:[],sourceIds:['s1']}],charts:[],outlook:'Conditional',forecasts:[{symbol:'GOLD',direction:'up',thresholdPct:1,confidence,thesis:'Gold may rise',invalidation:'Inflation falls'}],risks:['Shock'],memory:id,calibrationNotes:[],heldReviews:[]});
function fixture(path=':memory:') {
  const store=new MacroStore(path),a=snapshot('kept',at-180_000),b=snapshot('duplicate',at-120_000);
  b.quotes=[quote(at-120_001,100.1)]; // A genuine observation must survive removal from the brief list.
  store.saveSnapshot(a);store.saveSnapshot(b);
  const kept=store.publish(draft(a.id,.7),a),duplicate=store.publish(draft(b.id,.4),b);
  const d={...snapshot('daily',at-60_000),kind:'daily' as const,evaluations:store.evaluations([quote(at-1)],at)};
  store.saveSnapshot(d);store.publish({...draft(d.id,.5),forecasts:[],calibrationNotes:['Keep both issued forecasts']},d);
  return {store,kept,duplicate,mark:[{id:'duplicate',retainedId:'kept',reason:'No material macro update'}]};
}
function raw(store:MacroStore) {
  return JSON.stringify({reports:store.db.prepare('SELECT * FROM reports ORDER BY seq').all(),snapshots:store.db.prepare('SELECT * FROM snapshots ORDER BY id').all(),verdicts:store.db.prepare('SELECT * FROM verdicts ORDER BY id').all()});
}

test('retiring a duplicate changes projections while preserving all report, forecast, snapshot and daily bytes',()=>{
  const {store,kept,duplicate,mark}=fixture();
  try {
    const before=raw(store),evaluations=store.evaluations([quote(at-1)],at),history=store.marketHistory({symbol:'GOLD',days:7,now:at});
    assert.equal(store.latest('hourly')!.id,duplicate.id);assert.equal(evaluations.length,2);
    store.markDuplicates(mark);
    assert.equal(raw(store),before);assert.deepEqual(store.evaluations([quote(at-1)],at),evaluations);
    assert.deepEqual(store.marketHistory({symbol:'GOLD',days:7,now:at}),history);
    assert.equal(store.latest('hourly')!.id,kept.id);assert.equal(store.latest('daily')!.id,'daily');
    assert.deepEqual(store.list({kind:'hourly',limit:10}).items.map(r=>r.id),['kept']);
    assert.deepEqual(store.list({kind:'daily',limit:10}).items.map(r=>r.id),['daily']);
    const h=store.history('hourly',at);assert.equal(h.total,1);assert.equal(h.previousId,'kept');assert.equal(h.memory,'kept');
    assert.deepEqual(h.recent.map(r=>r.id),['kept']);assert.deepEqual(store.history('daily',at).recent.map(r=>r.id),['kept']);
    assert.deepEqual(store.report('duplicate'),duplicate); // Direct links and Runtime projection still resolve.
    assert.deepEqual(store.publish(draft('duplicate',.99),duplicate.snapshot),duplicate);
    assert.equal(raw(store),before);
  }finally{store.close();}
});

test('pagination, date filtering and activity exclude duplicates without losing daily rows',()=>{
  const {store,mark}=fixture();
  try {
    store.markDuplicates(mark);
    const page=store.list({limit:1});assert.deepEqual(page.items.map(r=>r.id),['daily']);assert.ok(page.next);
    assert.deepEqual(store.list({limit:1,before:page.next!}).items.map(r=>r.id),['kept']);
    const dated=store.listByDay({day:'2026-10-25',timezone:'UTC',limit:1});assert.ok(dated.next);
    assert.deepEqual(store.listByDay({day:'2026-10-25',timezone:'UTC',limit:1,before:dated.next!}).items.map(r=>r.id),['kept']);
    assert.deepEqual(store.activity({now:at,timezone:'UTC',days:30}).days,[{date:'2026-10-25',hourly:1,daily:1}]);
  }finally{store.close();}
});

test('invalid batches roll back atomically and cannot retire daily reports, missing records or retained targets',()=>{
  const {store,mark}=fixture();
  try {
    for(const invalid of [
      {id:'daily',retainedId:'kept',reason:'not hourly'},
      {id:'missing',retainedId:'kept',reason:'missing'},
      {id:'kept',retainedId:'daily',reason:'daily target'},
      {id:'kept',retainedId:'missing',reason:'missing target'},
      {id:'kept',retainedId:'duplicate',reason:'cycle'},
    ]) {
      assert.throws(()=>store.markDuplicates([...mark,invalid]),/invalid-duplicate-reports/);
      assert.equal(store.db.prepare('SELECT COUNT(*) n FROM report_duplicates').get()!.n,0);
    }
    store.markDuplicates(mark);const count=store.list({limit:100}).items.length;
    store.markDuplicates(mark);assert.equal(store.list({limit:100}).items.length,count);
    assert.throws(()=>store.markDuplicates([{id:'kept',retainedId:'duplicate',reason:'chain'}]),/invalid-duplicate-reports/);
  }finally{store.close();}
});

test('pending and settled predictions from a retired report continue through daily calibration',()=>{
  const {store,duplicate,mark}=fixture();
  try {
    const dueAt=duplicate.publishedAt+WEEK,observations=[quote(dueAt+60_000,110)];
    const before=store.evaluations(observations,dueAt+120_000);assert.equal(before.length,2);
    store.markDuplicates(mark);assert.deepEqual(store.evaluations(observations,dueAt+120_000),before);
    const daily={...snapshot('settled-daily',dueAt+180_000),kind:'daily' as const,evaluations:before};
    store.publish({...draft(daily.id,.5),forecasts:[]},daily);
    const verdicts=store.db.prepare('SELECT * FROM verdicts ORDER BY id').all();assert.equal(verdicts.length,2);
    store.markDuplicates(mark);assert.deepEqual(store.db.prepare('SELECT * FROM verdicts ORDER BY id').all(),verdicts);
    assert.deepEqual(store.evaluations(observations,dueAt+DAY),[]);
  }finally{store.close();}
});

test('duplicate annotations survive reopening and original records prevent republishing by Runtime import',async()=>{
  const root=await mkdtemp(join(tmpdir(),'solaris-dedupe-')),path=join(root,'data.sqlite');
  try {
    const {store,duplicate,mark}=fixture(path);store.markDuplicates(mark);const before=raw(store);store.close();
    const reopened=new MacroStore(path);
    try {
      assert.equal(reopened.latest('hourly')!.id,'kept');assert.equal(reopened.list({kind:'hourly',limit:100}).items.length,1);
      assert.deepEqual(reopened.publish(draft('duplicate',.9),duplicate.snapshot),duplicate);
      assert.equal(raw(reopened),before);assert.equal(reopened.evaluations([quote(at-1)],at).length,2);
    }finally{reopened.close();}
  }finally{await rm(root,{recursive:true,force:true});}
});
