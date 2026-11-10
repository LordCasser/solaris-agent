import type { Draft, Snapshot } from './types.js';
import { DAY, HOUR, WEEK } from './types.js';
import { MacroStore } from './store.js';

// Explicit offline UI fixture. It never shares a database or credentials with the live service.
export function demoStore(now=Date.now()) {
  const store=new MacroStore(':memory:');
  for(let index=0;index<4;index++) {
    const at=now-(3-index)*HOUR,id=`demo-hourly-${index}`;
    const snapshot:Snapshot={id,kind:'hourly',scheduledAt:at,collectedAt:at,day:new Date(at).toISOString().slice(0,10),timezone:'Asia/Shanghai',
      sources:[{id:'demo-source',region:'Global',title:'离线演示材料：假设的政策情景',url:'https://example.com/',excerpt:'这是一组虚构材料，仅用于验证页面布局、来源引用与历史浏览。它不描述真实政策或当前市场。',publishedAt:null,retrievedAt:at}],
      quotes:[['EURUSD=X','欧元 / 美元',1.1,'fx'],['^GSPC','标普 500',5000,'equity'],['GC=F','COMEX 黄金期货',2500,'commodity'],['CL=F','WTI 原油期货',75,'commodity']].map(([symbol,name,price,group],i)=>({symbol:String(symbol),name:`${name}（演示）`,group:group as 'fx'|'equity'|'commodity',currency:group==='equity'?'points':'USD',sourceName:'离线演示',unit:group==='equity'?'index points':'USD',instrument:String(symbol),price:Number(price)*(1+index/200),previousClose:Number(price),changePct:index/2,asOf:at,sourceUrl:'https://example.com/',status:'reference',series:Array.from({length:14},(_,j)=>({at:at-(13-j)*DAY,close:Number(price)*(1+Math.sin(j*.8+i)*.015+j*.001)}))})),
      gaps:['离线演示：全部政策、数值和分析为虚构数据；没有启动真实调查或调用模型。'],history:store.history('hourly',at),evaluations:[]};
    const draft:Draft={snapshotId:id,title:'演示简报｜政策预期如何传导到跨市场波动',summary:'假设利率预期变化、美元走强与原油供给扰动同时出现，观察股票估值、输入型通胀和黄金期货之间的传导。以下内容仅演示报告结构。',regime:'演示 · 条件性观察',
      developments:[{region:'US',headline:'情景 A：利率预期上移',detail:'假设新的经济信号使市场推迟对宽松政策的预期。需要观察实际利率与风险资产是否同步反应。',sourceIds:['demo-source']},{region:'CN',headline:'情景 B：内需政策与汇率约束并存',detail:'假设内需支持措施逐渐落地，但外部汇率条件收紧。政策效果需要后续数据验证。',sourceIds:['demo-source']},{region:'EU',headline:'情景 C：能源成本改变通胀路径',detail:'假设能源供给出现扰动，观察企业利润与消费价格的变化，不把短期价格冲击直接外推为长期趋势。',sourceIds:['demo-source']}],
      transmission:[{from:'利率预期上移',to:'美元与跨境资金',mechanism:'假设美元资产相对回报提高，可能改变资本流动和非美元资产的融资成本。',confidence:'medium',sourceIds:['demo-source']},{from:'原油供给扰动',to:'通胀与政策空间',mechanism:'能源成本可能传递到通胀预期，限制宽松空间；需求走弱则可能削弱这一传导。',confidence:'low',sourceIds:['demo-source']}],
      charts:[{title:'演示｜黄金与股票的相对表现',question:'黄金与股票是否同向？原油背景是否与它们同步变化？',kind:'indexed',symbols:['GC=F','^GSPC'],invert:[],context:'CL=F',days:30,takeaway:'这组虚构情景用于演示同基日比较与独立单位背景图。',caveat:'全部数值为演示生成，价格同向或反向不证明资金从一个市场流入另一个市场。'},{title:'演示｜黄金与股市的收益联动',question:'相邻日观测的收益是否同步？',kind:'scatter',symbols:['GC=F','^GSPC'],invert:[],context:null,days:30,takeaway:'仅展示虚构样本的散点分布。',caveat:'演示数据，不提供交易信号。'}],
      outlook:'演示情景：未来一周重点观察利率预期与能源供给是否相互强化。若美元和实际利率同步回落，应下调对金融条件收紧的判断；若风险资产表现分化，则重新检验传导假设。',
      forecasts:[{symbol:'GC=F',direction:'range',thresholdPct:2,confidence:.6,thesis:'演示：避险需求与利率压力相互抵消。',invalidation:'实际利率和避险需求不再相互抵消。'}],
      risks:['演示数据不提供市场信号。','单一政策叙事无法解释所有市场波动。'],memory:'演示累计摘要：保留利率、美元、能源与风险偏好的传导假设，以及需要验证的反证条件。',calibrationNotes:[]};
    store.saveSnapshot(snapshot);store.publish(draft,snapshot);
  }
  const previous=store.latest('hourly')!,id='demo-daily';
  const snapshot:Snapshot={...previous.snapshot,id,kind:'daily',history:store.history('daily',now),evaluations:[{id:'demo-evaluation',reportId:previous.id,symbol:'GC=F',direction:'range',confidence:.6,issuedAt:now,dueAt:now+WEEK,baseline:2500,observed:2500,observedAt:now,changePct:0,status:'pending',brier:null,reason:'演示：尚未到期，不提前评分'}]};
  store.saveSnapshot(snapshot);store.publish({...previous,snapshotId:id,title:'演示校准｜把未到期判断与错误判断分开',summary:'这组预测尚未满七天，只有过程观察，没有到期评分。',forecasts:[],calibrationNotes:['未到期的判断不计入命中率。','校准只调整后续判断，旧简报、阈值与基线保留。']},snapshot);
  return store;
}
