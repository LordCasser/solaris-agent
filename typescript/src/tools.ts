import { Ajv } from 'ajv';
import { Ajv2020 } from 'ajv/dist/2020.js';
import type { Json, ModelTool, Principal } from './types.js';
import { freeze, json, keys, positive, ServiceError, validChannel } from './util.js';

export type ToolContext = {
  readonly principal: Principal; readonly channel: string; readonly sessionId: string;
  readonly conversationId: string; readonly turnId: string; readonly callRef: string;
  readonly deadlineAt: number; readonly signal: AbortSignal;
};
export type ToolResult<T extends Json = Json> = { data: T; isError?: boolean };
export type ToolSpec = ModelTool & {
  replay: 'safe' | 'never'; sources: readonly string[]; maxModelOutputBytes?: number;
  mcp?: { url: string; tool: string; credentialRef?: string };
};
export type ToolDefinition<A extends Json = Json, R extends Json = Json> = ToolSpec & {
  parseArguments(value: unknown): A;
  execute(args: A, context: ToolContext): Promise<ToolResult<R>> | ToolResult<R>;
  toModel?(result: R): string;
  // MCP binds one checked connection before recording possible execution.
  bind?(context: ToolContext): Promise<{ execute(args: A): Promise<ToolResult<R>>; close(): Promise<void> }>;
};
export type ToolConfig<A extends Json, R extends Json> = ModelTool & {
  parallel?: false; replay?: 'safe' | 'never'; sources?: readonly string[]; maxModelOutputBytes?: number;
  parseArguments(value: unknown): A;
  execute(args: A, context: ToolContext): Promise<ToolResult<R>> | ToolResult<R>;
  toModel?(result: R): string;
};
const draft7 = new Ajv({strict:false,validateFormats:false});
const draft2020 = new Ajv2020({strict:false,validateFormats:false});
export function argumentParser<A extends Json>(parameters: ModelTool['parameters'], parse: (value:unknown)=>A): (value:unknown)=>A {
  const schema = json(parameters);
  if(schema.type!=='object')throw new ServiceError('invalid-tool-schema');
  const validate = (schema.$schema==='http://json-schema.org/draft-07/schema#'?draft7:draft2020).compile(schema);
  return value=>{
    const raw=json(value);
    if(!validate(raw))throw new ServiceError('invalid-tool-arguments');
    const args=json(parse(raw));
    if(!validate(args))throw new ServiceError('invalid-tool-arguments');
    return args;
  };
}
export function defineTool<A extends Json = Json, R extends Json = Json>(config: ToolConfig<A,R>): ToolDefinition<A,R> {
  keys(config,['name','description','parameters','parallel','replay','sources','maxModelOutputBytes','parseArguments','execute','toModel']);
  validChannel(config.name);
  if((config.name==='read_artifact'||config.name==='end'))throw new ServiceError('reserved-tool-name');
  if(config.parallel!==undefined&&config.parallel!==false)throw new ServiceError('unsupported-tool-parallelism');
  if(typeof config.description!=='string'||typeof config.parseArguments!=='function'||typeof config.execute!=='function'||(config.toModel!==undefined&&typeof config.toModel!=='function'))throw new ServiceError('invalid-tool');
  if(config.replay!==undefined&&!['safe','never'].includes(config.replay))throw new ServiceError('invalid-tool-replay');
  if(config.maxModelOutputBytes!==undefined)positive(config.maxModelOutputBytes);
  const sources=config.sources??[];
  if(!Array.isArray(sources)||sources.some(s=>typeof s!=='string'||!s)||new Set(sources).size!==sources.length)throw new ServiceError('invalid-tool-sources');
  return freeze({name:config.name,description:config.description,parameters:json(config.parameters),replay:config.replay??'never',sources:json(sources),
    ...(config.maxModelOutputBytes!==undefined?{maxModelOutputBytes:config.maxModelOutputBytes}:{}),
    parseArguments:argumentParser(config.parameters,config.parseArguments),execute:config.execute,...(config.toModel?{toModel:config.toModel}:{})});
}
export function toolSpec(tool: ToolDefinition<any,any>): ToolSpec {
  const {parseArguments:_parse,execute:_execute,toModel:_format,bind:_bind,...spec}=tool;
  return freeze(json(spec));
}
export const artifactTool: ToolDefinition = {
  name:'read_artifact',description:'Read a bounded UTF-8 slice of an artifact returned by your completed tools. References do not grant access.',
  parameters:{type:'object',properties:{artifactRef:{type:'string'},offset:{type:'integer',minimum:0},maxBytes:{type:'integer',minimum:1}},required:['artifactRef','offset','maxBytes'],additionalProperties:false},
  replay:'safe',sources:[],
  parseArguments: value=>json(value) as Json,
  execute: (args,ctx)=>(ctx as ToolContext & {readArtifact(args:Json):Promise<ToolResult>}).readArtifact(args),
};
artifactTool.parseArguments=argumentParser(artifactTool.parameters,artifactTool.parseArguments);
freeze(artifactTool);

export function boundedText(text:string, limit:number, reference?:string):string {
  const bytes=Buffer.from(text,'utf8');
  const referenceSuffix=reference?`\n[Saved evidence: artifactRef=${reference}]`:'';
  if(bytes.length+Buffer.byteLength(referenceSuffix)<=limit)return text+referenceSuffix;
  const suffix=`\n[Omitted; ${reference?`artifactRef=${reference}`:'evidence retained in the session'}]`;
  const remaining=limit-Buffer.byteLength(suffix);
  if(remaining<0)throw new ServiceError('tool-output-budget');
  let end=remaining;
  while(end>0&&(bytes[end]&0xc0)===0x80)end--;
  return bytes.subarray(0,end).toString('utf8')+suffix;
}

export function endTool(parameters:ModelTool['parameters']):ToolDefinition {
  return {name:'end',description:'Submit the current investigation candidate and finish it. Call end alone.',parameters,
    replay:'safe',sources:[],parseArguments:argumentParser(parameters,value=>json(value) as Json),execute:args=>({data:args})};
}
