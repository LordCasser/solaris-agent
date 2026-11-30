import test from 'node:test';
import assert from 'node:assert/strict';
import { zipSync, strToU8 } from 'fflate';
import { collectIndicators, FRED_SERIES, parseFredCsv, parseGldArchive } from '../src/macro/indicators.js';

const now=Date.UTC(2026,9,25,12);
const signal=new AbortController().signal;
const archiveUrl='https://api.spdrgoldshares.com/api/v1/historical-archive?exchange=NYSE&lang=en&product=gld';
const headers=['Date','Closing Price','Ounces of Gold per Share','NAV/Share at 10:30am NYT','Indicative Price per Share at 4:15pm NYT','Mid point of bid/ask spread at 4:15pm NYT','Premium/Discount of GLD Mid Point vs Indicative Value of GLD at 4:15pm NYT','Daily Share Volume','Total Ounces of Gold in the Trust','Tonnes of Gold','Total Net Asset Value in the Trust'];
const dates=['01-Sep-2026','22-Oct-2026','23-Oct-2026','24-Oct-2026','26-Oct-2026'];
function archiveFixture() {
  const shared=[...headers,...dates,'US Holiday'];
  const sharedXml=`<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="${shared.length}" uniqueCount="${shared.length}">${shared.map(value=>`<si><t>${value}</t></si>`).join('')}</sst>`;
  const sharedId=new Map(shared.map((value,index)=>[value,index]));
  const cell=(ref:string,value:string|number,type='')=>`<c r="${ref}"${type?` t="${type}"`:''}><v>${type==='s'?sharedId.get(String(value)):value}</v></c>`;
  const rows=[`<row r="1">${headers.map((value,index)=>cell(`${String.fromCharCode(65+index)}1`,value,'s')).join('')}</row>`];
  const records=[
    {date:'01-Sep-2026',close:350,nav:351,tonnes:1100},
    {date:'22-Oct-2026',close:369,nav:371.044585,tonnes:1045.64},
    {date:'23-Oct-2026',close:370,nav:372.5,tonnes:1048.2},
    {date:'24-Oct-2026',close:'US Holiday',nav:'US Holiday',tonnes:'US Holiday'},
    {date:'26-Oct-2026',close:400,nav:401,tonnes:1049},
  ];
  for(const [offset,record] of records.entries()) {
    const row=offset+2, values=[
      cell(`A${row}`,record.date,'s'),cell(`B${row}`,record.close),cell(`D${row}`,record.nav),cell(`J${row}`,record.tonnes),
    ];
    rows.push(`<row r="${row}">${values.join('')}</row>`);
  }
  const sheetXml=`<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>${rows.join('')}</sheetData></worksheet>`;
  return zipSync({'xl/sharedStrings.xml':strToU8(sharedXml),'xl/worksheets/sheet2.xml':strToU8(sheetXml)});
}
function indexPayload(symbol:string,rows:unknown[]) {return {code:0,data:{[symbol]:{day:rows}}};}

test('GLD archive keeps date-only holdings separate from the NAV source timestamp',()=>{
  const indicators=parseGldArchive(archiveFixture(),now);
  assert.deepEqual(indicators.map(value=>value.id),['GLD_TONNES','GLD_NAV']);
  const holdings=indicators[0],nav=indicators[1];
  assert.equal(holdings.name,'SPDR Gold Trust持有黄金吨数（仅日期观察，非资金流）');
  assert.equal(holdings.unit,'吨');assert.equal(holdings.value,1048.2);
  assert.equal(holdings.asOf,Date.UTC(2026,9,23,12));
  assert.equal(holdings.timePrecision,'date');
  assert.match(holdings.timeNote??'',/只提供观察日期.*实际取值时刻.*不是申赎现金流/);
  assert.equal(holdings.sourceName,'SPDR Gold Shares');
  assert.equal(holdings.sourceUrl,'https://www.spdrgoldshares.com/usa/gld/');
  assert.equal(holdings.series.length,2);
  assert.equal(nav.unit,'USD/share');assert.equal(nav.value,372.5);
  assert.match(nav.name,/NAV per share/);
  assert.equal(nav.asOf,Date.UTC(2026,9,23,14,30));
  assert.equal(nav.timePrecision,'timestamp');
  assert.match(nav.timeNote??'',/纽约时间10:30am/);
  assert.notEqual(nav.asOf,holdings.asOf);
  assert.equal(holdings.series.some(point=>point.at<Date.UTC(2026,9,11)),false);
});

test('Tencent index indicators use closed local-market rows and the real 30-day close values',async()=>{
  const urls:string[]=[];
  const indexRows={
    'us.INX':[['2026-10-23','7600','7623.68','7660','7612','100'],['2026-10-26','7624','7700','7700','7620','100']],
    'us.IXIC':[['2026-10-23','26100','26123.4','26200','26000','200']],
    hkHSI:[['2026-10-23','23027.98','23093.37','23231.63','22803.77','300'],['2026-10-26','23000','23500','23500','22900','300']],
  };
  const result=await collectIndicators({now,signal,fetcher:async input=>{
    const url=String(input);urls.push(url);
    if(url===archiveUrl)return new Response(archiveFixture());
    const symbol=Object.keys(indexRows).find(key=>url.includes(`param=${key},day`));
    return symbol?Response.json(indexPayload(symbol,indexRows[symbol as keyof typeof indexRows])):new Response('missing',{status:404});
  }});
  assert.equal(urls.length,4+FRED_SERIES.length);
  assert.ok(urls.some(url=>url.includes('param=us.INX,day,,,45,qfq')));
  assert.ok(urls.some(url=>url.includes('fredgraph.csv?id=DFII10')));
  assert.deepEqual(result.indicators.map(value=>value.id),['GLD_NAV','GLD_TONNES','HSI','NASDAQ','SP500'],JSON.stringify(result.gaps));
  const sp=result.indicators.find(value=>value.id==='SP500')!;
  const hsi=result.indicators.find(value=>value.id==='HSI')!;
  assert.equal(sp.value,7623.68);assert.equal(sp.unit,'index points');
  assert.equal(sp.asOf,Date.UTC(2026,9,23,20));
  assert.equal(hsi.value,23093.37);assert.equal(hsi.asOf,Date.UTC(2026,9,23,8));
  assert.equal(result.gaps.length,1);
  assert.match(result.gaps[0],/实际利率.*VIX/);
});

test('FRED macro rates, real yields, credit spreads, and VIX parse cleanly and clear synthetic gap',async()=>{
  const fredPayloads:Record<string,string>={
    DGS10:'observation_date,DGS10\n2026-10-21,5.01\n2026-10-22,.\n2026-10-23,5.04\n2026-10-26,5.20\n',
    DGS2:'DATE,DGS2\n2026-10-22,4.78\n2026-10-23,4.76\n',
    DFII10:'observation_date,DFII10\n2026-10-22,2.85\n2026-10-23,2.88\n',
    T10YIE:'observation_date,T10YIE\n2026-10-22,2.16\n2026-10-23,2.15\n',
    BAMLH0A0HYM2:'observation_date,BAMLH0A0HYM2\n2026-10-22,3.47\n2026-10-23,3.52\n',
    VIXCLS:'observation_date,VIXCLS\n2026-10-22,28.44\n2026-10-23,35.89\n',
  };
  const realMeta=FRED_SERIES.find(item=>item.id==='US10Y_REAL')!;
  assert.throws(()=>parseFredCsv('bad,header\n2026-10-23,2.88',realMeta,now),/invalid-fred-csv/);
  const result=await collectIndicators({now,signal,fetcher:async input=>{
    const url=String(input);
    if(url===archiveUrl)return new Response(archiveFixture());
    const fredId=Object.keys(fredPayloads).find(id=>url.includes(`id=${id}`));
    if(fredId)return new Response(fredPayloads[fredId]);
    return Response.json(indexPayload(url.match(/param=([^,]+)/)![1],[['2026-10-23','100','105','106','99','10']]));
  }});
  assert.deepEqual(result.gaps,[]);
  assert.equal(result.indicators.find(item=>item.id==='US10Y')!.value,5.04);
  assert.equal(result.indicators.find(item=>item.id==='US10Y')!.series.length,2);
  assert.equal(result.indicators.find(item=>item.id==='US10Y_REAL')!.value,2.88);
  assert.equal(result.indicators.find(item=>item.id==='US_HY_OAS')!.value,3.52);
  assert.equal(result.indicators.find(item=>item.id==='VIX')!.value,35.89);
});

test('one unavailable market series is reported without discarding other indicators',async()=>{
  const result=await collectIndicators({now,signal,fetcher:async input=>{
    const url=String(input);
    if(url===archiveUrl)return new Response(archiveFixture());
    if(url.includes('param=us.IXIC'))return new Response('upstream down',{status:503});
    const symbol=Object.keys({'us.INX':1,'hkHSI':1}).find(key=>url.includes(`param=${key},day`))!;
    return Response.json(indexPayload(symbol,[['2026-10-23','100','101','102','99','10']]));
  }});
  assert.ok(result.indicators.some(value=>value.id==='SP500'));
  assert.ok(result.indicators.some(value=>value.id==='GLD_TONNES'));
  assert.ok(!result.indicators.some(value=>value.id==='NASDAQ'));
  assert.ok(result.gaps.some(gap=>gap.includes('纳斯达克')));
  assert.ok(result.gaps.some(gap=>gap.includes('实际利率')));
});

test('indicator history rejects invalid archives and never accepts an unclosed/future or nonnumeric value',async()=>{
  assert.throws(()=>parseGldArchive(strToU8('not a zip'),now));
  const result=await collectIndicators({now,signal,fetcher:async input=>{
    const url=String(input);
    if(url===archiveUrl)return new Response(archiveFixture());
    const symbol=Object.keys({'us.INX':1,'us.IXIC':1,'hkHSI':1}).find(key=>url.includes(`param=${key},day`))!;
    return Response.json(indexPayload(symbol,[
      ['2026-10-22','100','101','102','99','10'],
      ['2026-10-23','100','','102','99','10'],
      ['2026-10-26','100','110','110','99','10'],
    ]));
  }});
  for(const id of ['SP500','NASDAQ','HSI']) {
    const value=result.indicators.find(item=>item.id===id)!;
    assert.equal(value.value,101);
    assert.deepEqual(value.series.map(point=>point.close),[101]);
    assert.ok(value.series.every(point=>point.at<=now&&Number.isFinite(point.close)));
  }
});
