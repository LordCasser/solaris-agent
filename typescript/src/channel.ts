import type { GenerationConfig, GenerationChannel, WorkflowConfig, WorkflowChannel, LoopConfig, LoopChannel, InteractiveConfig, InteractiveChannel, ConversationConfig, Json, Endpoint } from './types.js';
import { freeze, json, keys, positive, ServiceError, validChannel } from './util.js';
import { argumentParser } from './tools.js';

export function defineGenerationChannel<I extends Json = string, O extends Json = Json>(config: GenerationConfig<I, O>): GenerationChannel<I, O> {
  keys(config, ['name','version','instructions','knowledge','generate','limits','parseInput','renderInput','readOutput']);
  validChannel(config.name);
  if (!config.version || typeof config.version !== 'string' || typeof config.readOutput !== 'function') throw new ServiceError('invalid-channel');
  if (config.instructions !== undefined && typeof config.instructions !== 'string') throw new ServiceError('invalid-instructions');
  keys(config.generate, ['model','instructions','sampling','context']);
  keys(config.generate.context??{},['headroomTokens','keepRecentTokens']);
  for(const [key,value] of Object.entries(config.generate.context??{})) {
    if(key==='headroomTokens'&&value===0)continue;
    positive(value);
  }
  keys(config.generate.model, ['endpoint','modelId']);
  keys(config.generate.sampling, ['maxOutputTokens']);
  if (typeof config.generate.instructions !== 'string' || !config.generate.model.endpoint || !config.generate.model.modelId) throw new ServiceError('invalid-model');
  positive(config.generate.sampling.maxOutputTokens);
  for (const item of config.knowledge ?? []) {
    keys(item, ['source','text']);
    if (!item.source || typeof item.text !== 'string') throw new ServiceError('invalid-knowledge');
  }
  keys(config.limits ?? {}, ['timeoutMs','requestTimeoutMs','maxAttempts','headroomTokens']);
  for (const [key, value] of Object.entries(config.limits ?? {})) {
    if (key === 'headroomTokens') { if (!Number.isSafeInteger(value) || value < 0) throw new ServiceError('invalid-limit'); }
    else positive(value);
  }
  const { parseInput, renderInput, readOutput, ...data } = config;
  return freeze({ ...json(data), kind: 'generation' as const, ...(parseInput ? { parseInput } : {}), ...(renderInput ? { renderInput } : {}), readOutput });
}
export function validateEndpoint(endpoint: Endpoint): Endpoint {
  keys(endpoint, ['id','type','baseUrl','auth','models','outputLimitField']);
  validChannel(endpoint.id);
  if (endpoint.type !== 'chat-completions') throw new ServiceError('unsupported-endpoint');
  const url = new URL(endpoint.baseUrl);
  if (!['https:', 'http:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) throw new ServiceError('invalid-endpoint-url');
  keys(endpoint.auth, ['scheme','credentialRef']);
  if (!['bearer','x-api-key'].includes(endpoint.auth.scheme) || !endpoint.auth.credentialRef) throw new ServiceError('invalid-auth');
  if (endpoint.outputLimitField && !['max_tokens','max_completion_tokens'].includes(endpoint.outputLimitField)) throw new ServiceError('invalid-output-limit-field');
  if (!endpoint.models.length || new Set(endpoint.models.map(m=>m.id)).size !== endpoint.models.length) throw new ServiceError('invalid-models');
  for (const model of endpoint.models) {
    keys(model, ['id','contextTokens','maxOutputTokens']);
    if (!model.id) throw new ServiceError('invalid-model');
    positive(model.contextTokens); positive(model.maxOutputTokens);
  }
  return freeze(json(endpoint));
}

const conversationLimits=['timeoutMs','requestTimeoutMs','maxAttempts','headroomTokens','maxModelCalls','maxToolCalls','maxToolAttempts','toolTimeoutMs'];
function toolNames(items:readonly string[]) {
  if(!Array.isArray(items)||new Set(items).size!==items.length)throw new ServiceError('invalid-tools');
  for(const name of items)validChannel(name);
}
function conversationChannel(config:Pick<InteractiveConfig,'name'|'version'|'instructions'|'knowledge'|'tools'|'limits'>,limitNames:string[]) {
  validChannel(config.name);
  if (!config.version || typeof config.version!=='string') throw new ServiceError('invalid-channel');
  if (config.instructions!==undefined && typeof config.instructions!=='string') throw new ServiceError('invalid-instructions');
  for (const k of config.knowledge??[]) { keys(k,['source','text']); if(!k.source||typeof k.text!=='string')throw new ServiceError('invalid-knowledge'); }
  toolNames(config.tools??[]);
  keys(config.limits??{},limitNames);
  for(const [key,value] of Object.entries(config.limits??{})) {if(key==='headroomTokens'&&value===0)continue;positive(value);}
}
function conversationConfig(role:ConversationConfig,channelTools:readonly string[]) {
  keys(role,['model','instructions','sampling','context','tools','modelTools','end']);
  const {tools=[],modelTools=tools,end,...model}=role;
  if(end!==undefined) {try {argumentParser(end,value=>json(value) as Json);}catch {throw new ServiceError('invalid-end-schema');}}
  if(tools.includes('end')||modelTools.includes('end'))throw new ServiceError('reserved-tool-name');toolNames(tools);toolNames(modelTools);
  if(tools.some(t=>!channelTools.includes(t))||modelTools.some(t=>!tools.includes(t)))throw new ServiceError('tool-outside-channel');
  defineGenerationChannel({name:'role',version:'1',generate:model,readOutput:text=>text});
}
export function defineWorkflowChannel<I extends Json = string, O extends Json = Json, C extends Json = Json>(config: WorkflowConfig<I,O,C>): WorkflowChannel<I,O,C> {
  keys(config,['name','version','instructions','knowledge','tools','limits','parseInput','readOutput','execute']);
  conversationChannel(config,[...conversationLimits,'maxTransitions']);
  if(typeof config.readOutput!=='function')throw new ServiceError('invalid-channel');
  keys(config.execute,['roles','initial','advance','progress']);
  if(typeof config.execute.initial!=='function'||typeof config.execute.advance!=='function'||(config.execute.progress!==undefined&&typeof config.execute.progress!=='function'))throw new ServiceError('invalid-workflow');
  for(const [name,role] of Object.entries(config.execute.roles??{})) {
    validChannel(name);conversationConfig(role,config.tools??[]);
  }
  const {parseInput,readOutput,execute,...data}=config;
  return freeze({...json(data),kind:'workflow' as const,...(parseInput?{parseInput}:{}),readOutput,
    execute:{roles:freeze(json(execute.roles??{})),initial:execute.initial,advance:execute.advance,...(execute.progress?{progress:execute.progress}:{})}});
}

export function defineInteractiveChannel(config:InteractiveConfig):InteractiveChannel {
  keys(config,['name','version','instructions','knowledge','tools','conversation','limits']);
  conversationChannel(config,[...conversationLimits,'maxQueuedInputs']);
  conversationConfig(config.conversation,config.tools??[]);
  return freeze({...json(config),kind:'interactive'});
}

export function defineLoopChannel<I extends Json = string, O extends Json = Json, C extends Json = Json>(config:LoopConfig<I,O,C>):LoopChannel<I,O,C> {
  const {intervalMs,...workflow}=config;
  positive(intervalMs);
  const {kind,...checked}=defineWorkflowChannel(workflow);
  return freeze({...checked,kind:'loop',intervalMs});
}
