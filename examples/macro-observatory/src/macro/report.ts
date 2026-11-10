import { Ajv } from 'ajv';
import type { Draft, Information, RoundOutput, Snapshot } from './types.js';
import { chartPlanSchema, validateCharts } from './charts.js';
import { validateHeldReviews } from './held-review.js';
import { skipReason } from './changes.js';

const str = (maxLength:number) => ({type:'string',minLength:1,maxLength});
const list = (items:object,maxItems:number,minItems=0) => ({type:'array',items,maxItems,minItems});
const obj = (properties:Record<string,object>) => ({type:'object',properties,required:Object.keys(properties),additionalProperties:false});
const reportProperties={
  snapshotId:str(100),title:str(120),summary:str(1000),regime:str(100),
  developments:list(obj({region:{enum:['US','CN','EU','Global']},headline:str(160),detail:str(1200),sourceIds:list(str(100),8,1)}),12),
  transmission:list(obj({from:str(100),to:str(100),mechanism:str(800),confidence:{enum:['low','medium','high']},sourceIds:list(str(100),8,1)}),8),
  outlook:str(1800),forecasts:list(obj({symbol:str(40),direction:{enum:['up','down','range']},thresholdPct:{type:'number',exclusiveMinimum:0,maximum:20},confidence:{type:'number',minimum:0,maximum:1},thesis:str(600),invalidation:str(600)}),8),
  risks:list(str(500),10),memory:str(3000),calibrationNotes:list(str(700),12),charts:chartPlanSchema,
  heldReviews:list(obj({informationId:str(100),reaction:{enum:['consistent','not_observed','insufficient']},symbols:{...list(str(40),5),uniqueItems:true},analysis:str(1000)}),12),
};
export const reportSchema = {...obj(reportProperties),required:Object.keys(reportProperties).filter(key=>!['charts','heldReviews'].includes(key))};
const validate = new Ajv({strict:true}).compile(reportSchema);
export const roundSchema={anyOf:[reportSchema,obj({snapshotId:str(100),skipped:{const:true},reason:str(500)}),
  obj({snapshotId:str(100),held:{const:true},developments:{...reportProperties.developments,maxItems:5}})]};
const validateRound=new Ajv({strict:true}).compile(roundSchema);
export function parseRoundOutput(text:string):RoundOutput {
  const value:unknown=JSON.parse(text.trim().replace(/^```(?:json)?\s*\n([\s\S]*?)\n```$/,'$1'));
  if(!validateRound(value))throw new Error(`invalid-macro-report: ${JSON.stringify(validateRound.errors)}`);
  return value as RoundOutput;
}
export function parseDraft(text:string):Draft {
  const value:unknown=JSON.parse(text.trim().replace(/^```(?:json)?\s*\n([\s\S]*?)\n```$/,'$1'));
  if(!validate(value))throw new Error('invalid-macro-report');
  return value as Draft;
}
// Publication, not model text, binds citations and numeric baselines to retained evidence.
export function validateInformation(items:Information[],snapshot:Snapshot) {
  const sources=new Set(snapshot.sources.map(s=>s.id));
  for(const [index,item] of items.entries())for(const id of item.sourceIds)if(!sources.has(id))throw new Error(`unknown-citation: developments[${index}].sourceIds contains ${JSON.stringify(id)}`);
}
export function validateRoundEvidence(output:RoundOutput,snapshot:Snapshot):string|undefined {
  if(output.snapshotId!==snapshot.id)throw new Error('snapshot-mismatch');
  if(snapshot.market?.closed) {
    if(!('held' in output))throw new Error('invalid-held-round');
    validateInformation(output.developments,snapshot);return;
  }
  const reason=skipReason(output,snapshot);
  if(!reason)validateEvidence(output as Draft,snapshot);
  return reason;
}
export function validateEvidence(draft:Draft,snapshot:Snapshot) {
  if(draft.snapshotId!==snapshot.id)throw new Error('snapshot-mismatch');
  if(snapshot.market?.closed)throw new Error('market-closed');
  const sources=new Set(snapshot.sources.map(s=>s.id));
  const knowledge=new Set((snapshot.knowledge??[]).map(document=>document.id));
  validateInformation(draft.developments,snapshot);
  for(const [index,item] of draft.transmission.entries())for(const id of item.sourceIds)if(!sources.has(id)&&!knowledge.has(id))throw new Error(`unknown-citation: transmission[${index}].sourceIds contains ${JSON.stringify(id)}`);
  const symbols=new Set<string>();
  for(const forecast of draft.forecasts) {
    const quote=snapshot.quotes.find(q=>q.symbol===forecast.symbol);
    if(!quote||quote.status==='stale'||symbols.has(forecast.symbol))throw new Error('invalid-forecast-baseline');
    symbols.add(forecast.symbol);
  }
  if(snapshot.kind==='daily'&&draft.forecasts.length)throw new Error('calibration-cannot-rewrite-forecasts');
  validateHeldReviews(draft,snapshot);
  if(draft.charts!==undefined)validateCharts(draft.charts,snapshot);
}
