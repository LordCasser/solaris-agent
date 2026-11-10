import { ModelError } from 'solaris-agent';

export type UsageField = 'input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning';
export type Usage = {input?:number;output?:number;cacheRead?:number;cacheWrite?:number;reasoning?:number};
export type ModelToolCall = {id:string;name:string;arguments:string};
export type ContentBlock = {type:'text'|'reasoning';text:string};
export type ModelMessage =
  | {role:'system'|'user';content:string}
  | {role:'assistant';content:string;toolCalls?:ModelToolCall[];blocks?:ContentBlock[]}
  | {role:'tool';content:string;callId:string};
export type ModelTool = {name:string;description:string;parameters:unknown};
export type ModelPayload = {model:string;messages:ModelMessage[];tools?:readonly ModelTool[];maxOutputTokens:number};
export type ModelResult = {text:string;blocks?:ContentBlock[];stop:'stop'|'tools'|'length';toolCalls?:ModelToolCall[];usage?:Usage;finalFields?:UsageField[]};
export type ModelEvent = {type:'delta';kind:ContentBlock['type'];text:string;blockIndex?:number} | {type:'usage';usage:Usage;finalFields?:UsageField[]} | ({type:'result'} & ModelResult);
export type ModelRequest = {provider:{id:string;type?:'chat-completions';baseUrl:string;auth:{scheme:'bearer'|'x-api-key';credentialRef:string};models:{id:string;wireModelId?:string;contextTokens:number;maxOutputTokens:number}[];outputLimitField?:'max_tokens'|'max_completion_tokens'};payload:ModelPayload;secret:string};
export type ProviderProtocol = {stream(request:ModelRequest,signal:AbortSignal):AsyncIterable<ModelEvent>};

const MAX_FRAME_BYTES = 512 * 1024;
const MIN_OUTPUT_BYTES = 512 * 1024;
const MIN_STREAM_BYTES = 16 * 1024 * 1024;

function usage(raw:Record<string,number|undefined>):Usage {
  const value:Usage={};
  for(const [from,to] of [['prompt_tokens','input'],['completion_tokens','output']] as const)if(raw[from]!==undefined)value[to]=raw[from];
  return value;
}

export const budgetedChatCompletions:ProviderProtocol = {
  async *stream(request,signal) {
    const {provider,payload,secret}=request;
    const outputLimit=Math.max(MIN_OUTPUT_BYTES,payload.maxOutputTokens*12);
    const streamLimit=Math.max(MIN_STREAM_BYTES,payload.maxOutputTokens*1024);
    const url=new URL('chat/completions',provider.baseUrl.replace(/\/?$/,'/'));
    const response=await fetch(url,{method:'POST',signal,redirect:'manual',headers:{
      'content-type':'application/json',accept:'text/event-stream',
      ...(provider.auth.scheme==='bearer'?{authorization:`Bearer ${secret}`}:{'x-api-key':secret}),
    },body:JSON.stringify({model:payload.model,messages:payload.messages.map(message=>message.role==='tool'?{role:'tool',tool_call_id:message.callId,content:message.content}:{role:message.role,content:message.content}),stream:true,stream_options:{include_usage:true},[provider.outputLimitField??'max_completion_tokens']:payload.maxOutputTokens})});
    if(!response.ok||!response.body)throw new ModelError('invalid-stream');
    const reader=response.body.getReader(),decoder=new TextDecoder('utf-8',{fatal:true});
    let buffer='',bufferBytes=0,total=0,outputBytes=0,reasoningBytes=0,text='',done=false;
    const blocks:ContentBlock[]=[];
    let finish:ModelResult['stop']|undefined;
    const append=(kind:ContentBlock['type'],value:string)=>{if(!value)return;const last=blocks.at(-1);if(last?.type===kind)last.text+=value;else blocks.push({type:kind,text:value});};
    try {
      while(true) {
        const chunk=await reader.read();
        if(chunk.done){const tail=decoder.decode();buffer+=tail;bufferBytes+=Buffer.byteLength(tail);if(bufferBytes>MAX_FRAME_BYTES)throw new ModelError('model-output-too-large');break;}
        total+=chunk.value.byteLength;
        if(total>streamLimit)throw new ModelError('model-output-too-large');
        const decoded=decoder.decode(chunk.value,{stream:true});
        buffer+=decoded;bufferBytes+=Buffer.byteLength(decoded);
        let match:RegExpExecArray|null;
        while((match=/\r?\n\r?\n/.exec(buffer))) {
          const frame=buffer.slice(0,match.index);buffer=buffer.slice(match.index+match[0].length);
          const frameBytes=Buffer.byteLength(frame);
          if(frameBytes>MAX_FRAME_BYTES)throw new ModelError('model-output-too-large');
          bufferBytes-=frameBytes+Buffer.byteLength(match[0]);
          const encoded=frame.split(/\r?\n/).filter(line=>line.startsWith('data:')).map(line=>line.slice(5).replace(/^ /,'')).join('\n');
          if(!encoded)continue;
          if(encoded==='[DONE]'){done=true;continue;}
          const raw=JSON.parse(encoded) as {choices?:{index:number;delta?:{content?:string|null;reasoning_content?:string|null};finish_reason?:string|null;usage?:Record<string,number>}[];usage?:Record<string,number>};
          for(const choice of raw.choices??[]) {
            if(choice.delta?.content){outputBytes+=Buffer.byteLength(choice.delta.content);if(outputBytes>outputLimit)throw new ModelError('model-output-too-large');text+=choice.delta.content;append('text',choice.delta.content);yield {type:'delta' as const,kind:'text' as const,text:choice.delta.content};}
            if(choice.delta?.reasoning_content){reasoningBytes+=Buffer.byteLength(choice.delta.reasoning_content);if(reasoningBytes>outputLimit)throw new ModelError('model-output-too-large');append('reasoning',choice.delta.reasoning_content);yield {type:'delta' as const,kind:'reasoning' as const,text:choice.delta.reasoning_content};}
            if(choice.finish_reason)finish=choice.finish_reason==='length'?'length':choice.finish_reason==='stop'?'stop':'tools';
          }
          if(raw.usage)yield {type:'usage' as const,usage:usage(raw.usage),finalFields:[]};
        }
        if(bufferBytes>MAX_FRAME_BYTES)throw new ModelError('model-output-too-large');
      }
      if(!done||!finish)throw new ModelError('incomplete-stream',true);
      yield {type:'result',text,...(blocks.length?{blocks}:{}),stop:finish};
    } finally {await reader.cancel().catch(()=>{});reader.releaseLock();}
  },
};
