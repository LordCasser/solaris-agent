import type { ProviderProtocol, ModelEvent, ModelPayload, ModelRequest, ModelResult, ModelToolCall, Usage, UsageField, ContentBlock } from './types.js';
import type { Provider } from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { usage, usageFields } from './usage.js';

function normalized(raw: Record<string, any>): Usage {
  if(!raw||typeof raw!=='object'||Array.isArray(raw))throw new ModelError('invalid-usage');
  return usage({
    ...(raw.prompt_tokens !== undefined ? { input: raw.prompt_tokens } : {}),
    ...(raw.completion_tokens !== undefined ? { output: raw.completion_tokens } : {}),
    ...(raw.prompt_tokens_details?.cached_tokens !== undefined ? { cacheRead: raw.prompt_tokens_details.cached_tokens } : {}),
    ...(raw.prompt_tokens_details?.cache_write_tokens !== undefined ? { cacheWrite: raw.prompt_tokens_details.cache_write_tokens } : {}),
    ...(raw.completion_tokens_details?.reasoning_tokens !== undefined ? { reasoning: raw.completion_tokens_details.reasoning_tokens } : {}),
  });
}

/** What one attempt's usage events reported so far: the cumulative snapshot and
    the fields a protocol event already confirmed as final. */
type UsageTally = { usage: Usage; final: ReadonlySet<UsageField> };

/** Fold one usage block into the attempt's tally: the cumulative snapshot
    updates per field and the confirmation set grows with the fields the
    protocol's final usage block reports. The wire transcribes what the
    protocol reports; no cross-event rejection lives here. */
function foldUsage(previous: UsageTally, block: Usage, confirming: boolean): { tally: UsageTally; finalFields: UsageField[] } {
  const values: Usage = { ...previous.usage, ...block };
  // Only a block that carries a metric can confirm it, and only the block the
  // protocol reports as the attempt's final usage confirms anything at all.
  const finalFields = confirming ? usageFields.filter(field => block[field] !== undefined) : [];
  const final = new Set<UsageField>(previous.final);
  for (const field of finalFields) final.add(field);
  return { tally: { usage: values, final }, finalFields };
}

function responseError(status: number, code?: string) {
  if (code === 'context_length_exceeded' || code === 'context_overflow') return new ModelError('context-overflow');
  if (status === 401 || status === 403) return new ModelError('model-auth');
  if (status === 429) return new ModelError('rate-limit',true);
  if (status >= 500) return new ModelError('transport',true);
  return new ModelError('invalid-request');
}

/** A 2xx body that is not SSE is classified from at most this many bytes. */
const NON_SSE_LIMIT = 64*1024;

/** Wire `error.code` / `error.type` tokens, in the same order `responseError`
    consults a context code, then 401/403, then 429, then >=500. Concurrency
    conflicts share the 429 bucket: they are retryable capacity failures. */
const TOKEN_CLASSES: readonly (readonly [readonly string[], string, boolean])[] = [
  [['context_length_exceeded','context_overflow'], 'context-overflow', false],
  [['authentication_error','permission_error','invalid_api_key','invalid_authentication','permission_denied','access_denied'], 'model-auth', false],
  [['rate_limit_exceeded','rate_limit_error','rate_limit','too_many_requests','insufficient_quota',
    'concurrency_limit','concurrency_limit_exceeded','concurrency_exceeded','too_many_concurrent_requests','concurrent_requests','request_concurrency_exceeded'], 'rate-limit', true],
  [['server_error','api_error','internal_error','internal_server_error','bad_gateway','service_unavailable','gateway_timeout','upstream_error','overloaded','overloaded_error','engine_overloaded'], 'transport', true],
];

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value==='object' && value!==null && !Array.isArray(value);
}

/** An HTTP status carried in `error.code`, not a boolean or a free-form string. */
function statusNumber(value: unknown): number | undefined {
  const number = typeof value==='number' ? value
    : typeof value==='string' && /^[0-9]+$/.test(value) ? Number(value) : undefined;
  if (number===undefined || !Number.isInteger(number) || number<100 || number>599) return undefined;
  return number;
}

/** Map a parsed `{"error":{...}}` with the non-2xx status table. */
function fromErrorObject(status: number, error: Record<string, unknown>): ModelError {
  const values = [error.code, error.type];
  for (const [tokens, code, retryable] of TOKEN_CLASSES) {
    for (const value of values) if (typeof value==='string' && tokens.includes(value)) return new ModelError(code, retryable);
  }
  const embedded = statusNumber(error.code);
  if (embedded!==undefined && (embedded===401 || embedded===403 || embedded===429 || embedded>=500)) return responseError(embedded);
  return responseError(status);
}

/** Decode the bounded sample as UTF-8. A cut on the bound may split the last
    character; any earlier invalid byte means the body is not the error shape. */
function boundedText(sample: Buffer, truncated: boolean): string | undefined {
  const decode = (bytes: Buffer) => new TextDecoder('utf-8',{fatal:true,ignoreBOM:true}).decode(bytes);
  try { return decode(sample); }
  catch {
    if (!truncated) return undefined;
    for (const drop of [1,2,3]) {
      if (sample.length<=drop) return undefined;
      try { return decode(sample.subarray(0,sample.length-drop)); } catch { /* A cut may be deeper than one character. */ }
    }
    return undefined;
  }
}

/** The first complete JSON value at the start of the text, like Python's
    `JSONDecoder.raw_decode(text)` and Rust's `first_json_value`: the value
    starts at the first byte, with no leading whitespace, and bytes after the
    value are ignored. Only an object is used, so a body that does not start
    with `{` is never parsed. */
function firstJsonObject(text: string | undefined): Record<string, unknown> | undefined {
  if (text===undefined || text[0]!=='{') return undefined;
  let depth = 0, inString = false;
  for (let index=0; index<text.length; index++) {
    const char = text[index];
    if (inString) {
      if (char==='\\') index++;
      else if (char==='"') inString = false;
      continue;
    }
    if (char==='"') inString = true;
    else if (char==='{' || char==='[') depth++;
    else if (char==='}' || char===']') {
      depth--;
      if (depth!==0) continue;
      try {
        const value: unknown = JSON.parse(text.slice(0,index+1));
        return isRecord(value) ? value : undefined;
      } catch { return undefined; }
    }
  }
  return undefined;
}

/** Classify a 2xx body that is not `text/event-stream` from its bounded error
    object. Any other shape stays `invalid-stream`; neither the body nor its
    `message` is copied onto the error. */
function nonSseError(status: number, sample: Buffer, truncated: boolean): ModelError {
  const parsed = firstJsonObject(boundedText(sample,truncated));
  const error = parsed?.error;
  if (isRecord(error)) return fromErrorObject(status,error);
  return new ModelError('invalid-stream');
}

/** Read no more than the bounded sample of a 2xx body that is not an event
    stream. One extra byte is read only to notice truncation; it is neither
    decoded nor retained. */
async function boundedBody(response: Response): Promise<{ sample: Buffer; truncated: boolean }> {
  const reader = response.body?.getReader();
  if (!reader) return { sample: Buffer.alloc(0), truncated: false };
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    while (total<=NON_SSE_LIMIT) {
      const chunk = await reader.read();
      if (chunk.done) break;
      // Retain only up to the extra byte that reports truncation.
      chunks.push(Buffer.from(chunk.value.subarray(0,NON_SSE_LIMIT+1-total)));
      total += chunk.value.byteLength;
    }
  } finally { await reader.cancel().catch(()=>{}); reader.releaseLock(); }
  const body = Buffer.concat(chunks);
  return { sample: body.subarray(0,NON_SSE_LIMIT), truncated: body.length>NON_SSE_LIMIT };
}

type PartialToolCall = { id: string; name: string; arguments: string };

function wireInput(payload: ModelPayload) {
  const messages=payload.messages.map(message => {
    if (message.role === 'tool') return { role: 'tool', tool_call_id: message.callId, content: message.content };
    if (message.role === 'assistant' && message.toolCalls?.length) return {
      role: 'assistant', content: message.content,
      ...(message.blocks?.some(block=>block.type==='reasoning')?{reasoning_content:message.blocks.filter(block=>block.type==='reasoning').map(block=>block.text).join('')}:{ }),
      tool_calls: message.toolCalls.map(call => ({
        id: call.id, type: 'function', function: { name: call.name, arguments: call.arguments },
      })),
    };
    if(message.role==='assistant'&&message.blocks?.some(block=>block.type==='reasoning'))return {role:'assistant',content:message.content,reasoning_content:message.blocks.filter(block=>block.type==='reasoning').map(block=>block.text).join('')};
    return { role: message.role, content: message.content };
  });
  const tools=payload.tools?.map(tool => ({
    type: 'function', function: { name: tool.name, description: tool.description, parameters: tool.parameters },
  }));
  return {messages,...(tools?{tools}:{})};
}

export function estimateInputTokens(payload: ModelPayload): number {
  return Math.ceil(Buffer.byteLength(JSON.stringify(wireInput(payload)),'utf8')/3);
}

const MIB = 1024*1024;
/** Semantic output is sized from the declaration and stays within 1–8 MiB. */
const SEMANTIC_FLOOR = MIB;
const SEMANTIC_CAP = 8*MIB;
/** The transport carries framing overhead and stays within 4–64 MiB. */
const TRANSPORT_FLOOR = 4*MIB;
const TRANSPORT_CAP = 64*MIB;
/** One SSE frame, or an unfinished residual, stays small even when the stream may grow. */
const FRAME_LIMIT = MIB;

/** The two ceilings one request runs under: decoded text bytes, raw stream bytes.

    Semantic bytes are `min(maxOutputTokens, contextTokens) * 4`, clamped to
    1–8 MiB, read off the model entry this payload's wire name selects; a
    request that names no declared entry falls back to its own output cap, so a
    direct call still has both bounds. Transport bytes are
    `max(4 MiB, semantic * 8)` clamped to 64 MiB, and the entry's declared
    `streamByteLimit` replaces only that transport ceiling. */
export function streamLimits(provider: Provider, payload: ModelPayload): { semantic: number; transport: number } {
  const model = provider.models.find(entry => (entry.wireModelId ?? entry.id) === payload.model);
  const tokens = model === undefined ? payload.maxOutputTokens : Math.min(model.maxOutputTokens, model.contextTokens);
  const semantic = Math.min(SEMANTIC_CAP, Math.max(SEMANTIC_FLOOR, tokens*4));
  const transport = model?.streamByteLimit ?? Math.min(TRANSPORT_CAP, Math.max(TRANSPORT_FLOOR, semantic*8));
  return { semantic, transport };
}

/** Count one decoded text fragment against the semantic ceiling, or refuse it. */
function countSemantic(total: number, value: string, limit: number): number {
  const next = total + Buffer.byteLength(value,'utf8');
  if (next > limit) throw new ModelError('model-output-too-large');
  return next;
}

function appendToolDeltas(delta: unknown, calls: Map<number, PartialToolCall>): string[] {
  if (!Array.isArray(delta)) throw new ModelError('invalid-stream');
  const fragments: string[] = [];
  for (const item of delta) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) throw new ModelError('invalid-stream');
    const index = (item as Record<string, unknown>).index;
    if (typeof index !== 'number' || !Number.isInteger(index) || index < 0 || index >= 64) throw new ModelError('invalid-stream');
    if (!calls.has(index) && calls.size >= 64) throw new ModelError('invalid-stream');
    const call = calls.get(index) ?? { id: '', name: '', arguments: '' };
    const fragment = item as Record<string, unknown>;
    if (fragment.id !== undefined) {
      if (typeof fragment.id !== 'string') throw new ModelError('invalid-stream');
      call.id += fragment.id;
    }
    if (fragment.type !== undefined && fragment.type !== 'function') throw new ModelError('invalid-stream');
    if (fragment.function !== undefined) {
      if (!fragment.function || typeof fragment.function !== 'object' || Array.isArray(fragment.function)) throw new ModelError('invalid-stream');
      const fn = fragment.function as Record<string, unknown>;
      if (fn.name !== undefined) {
        if (typeof fn.name !== 'string') throw new ModelError('invalid-stream');
        call.name += fn.name;
      }
      if (fn.arguments !== undefined) {
        if (typeof fn.arguments !== 'string') throw new ModelError('invalid-stream');
        call.arguments += fn.arguments;
        fragments.push(fn.arguments);
      }
    }
    calls.set(index, call);
  }
  return fragments;
}

function completeToolCalls(calls: Map<number, PartialToolCall>): ModelToolCall[] {
  const complete = [...calls.entries()].sort(([a], [b]) => a - b).map(([, call]) => {
    if (!call.id || !call.name) throw new ModelError('invalid-stream');
    return call;
  });
  const ids = new Set<string>();
  for (const call of complete) {
    if (ids.has(call.id)) throw new ModelError('invalid-stream');
    ids.add(call.id);
  }
  return complete;
}

// This protocol performs exactly one HTTP request; retry accounting belongs to core.
export const chatCompletions: ProviderProtocol = {
  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const { provider, payload, secret } = request;
    // `validateProvider` refused every address that does not resolve here (scheme, host,
    // userinfo, query, fragment, C0 control or space), so this build cannot throw on a
    // declaration that came through assembly; it stays outside the `try` on purpose.
    const url = new URL('chat/completions',provider.baseUrl.replace(/\/?$/,'/'));
    let response: Response;
    try {
      // `manual` keeps a 3xx as a response, so the status table below classifies it as a
      // configuration error (invalid-request); `error` would hide the status behind a
      // transport failure and `follow` would send the request somewhere else.
      response = await fetch(url, { method:'POST',signal,redirect:'manual', headers:{
        'content-type':'application/json',accept:'text/event-stream',
        ...(provider.auth.scheme==='bearer' ? {authorization:`Bearer ${secret}`} : {'x-api-key':secret}),
      }, body:JSON.stringify({model:payload.model,...wireInput(payload),stream:true,stream_options:{include_usage:true},[provider.outputLimitField ?? 'max_completion_tokens']:payload.maxOutputTokens}) });
    } catch { signal.throwIfAborted(); throw new ModelError('transport',true); }
    if (!response.ok) {
      let code: string|undefined;
      // Never persist or expose the provider's error body, which may echo secrets or inputs.
      try {
        const reader=response.body?.getReader();
        if(reader) {
          const first=await reader.read(); await reader.cancel();
          if(first.value && first.value.byteLength<=8192) code=JSON.parse(new TextDecoder().decode(first.value))?.error?.code;
        }
      } catch { /* Status still determines the safe error. */ }
      throw responseError(response.status,code);
    }
    if (!response.headers.get('content-type')?.includes('text/event-stream')) {
      const { sample, truncated } = await boundedBody(response);
      throw nonSseError(response.status,sample,truncated);
    }
    if (!response.body) throw new ModelError('invalid-stream');
    const reader=response.body.getReader(), decoder=new TextDecoder('utf-8',{fatal:true});
    let buffer='', bufferBytes=0, total=0, semantic=0, text='', blocks:ContentBlock[]=[], finish: ModelResult['stop']|undefined, done=false, sawLegacyFunctionCall=false;
    // Raw stream bytes and decoded response text are counted against separate ceilings.
    const {semantic: semanticLimit, transport: transportLimit}=streamLimits(provider,payload);
    const appendContent=(kind:ContentBlock['type'],value:string)=>{if(!value)return;const last=blocks.at(-1);if(last?.type===kind)last.text+=value;else blocks.push({type:kind,text:value});};
    const toolCalls = new Map<number, PartialToolCall>();
    let tally: UsageTally = { usage: {}, final: new Set() };
    let finalUsage: Usage|undefined,finalFields:UsageField[]=[];
    try {
      while(true) {
        const chunk=await reader.read();
        if(chunk.done) {
          const tail=decoder.decode();
          buffer+=tail;
          bufferBytes+=Buffer.byteLength(tail,'utf8');
          if(bufferBytes>FRAME_LIMIT)throw new ModelError('model-stream-too-large');
          break;
        }
        total+=chunk.value.byteLength;
        // Framing cost is counted here; decoded text is counted where it enters the response.
        if(total>transportLimit) throw new ModelError('model-stream-too-large');
        const decoded=decoder.decode(chunk.value,{stream:true});
        buffer+=decoded;
        bufferBytes+=Buffer.byteLength(decoded,'utf8');
        // Normalize only complete line endings so a CRLF split across chunks is preserved.
        let match: RegExpExecArray|null;
        while((match=/\r?\n\r?\n/.exec(buffer))) {
          const frame=buffer.slice(0,match.index), separator=match[0];
          buffer=buffer.slice(match.index+separator.length);
          const frameBytes=Buffer.byteLength(frame,'utf8');
          bufferBytes-=frameBytes+Buffer.byteLength(separator,'utf8');
          if(frameBytes>FRAME_LIMIT)throw new ModelError('model-stream-too-large');
          const lines=frame.split(/\r?\n/).filter(line=>line.startsWith('data:')).map(line=>line.slice(5).replace(/^ /,''));
          if(!lines.length)continue;
          const encoded=lines.join('\n');
          if(done)throw new ModelError('invalid-stream');
          if(encoded==='[DONE]') { done=true;continue; }
          let raw: Record<string,any>;
          try { raw=JSON.parse(encoded); } catch { throw new ModelError('invalid-stream'); }
          if(raw.error)throw new ModelError('model-error');
          if(!Array.isArray(raw.choices))throw new ModelError('invalid-stream');
          if(raw.usage!==undefined&&raw.usage!==null) {
            const block=normalized(raw.usage);
            const folded=foldUsage(tally,block,raw.choices.length===0);
            tally=folded.tally;
            finalUsage=block;
            finalFields=folded.finalFields;
            yield {type:'usage',usage:finalUsage,finalFields};
          }
          for(const choice of raw.choices) {
            if(choice.index!==0 || finish)throw new ModelError('invalid-stream');
            if(choice.delta?.tool_calls !== undefined) {
              for(const fragment of appendToolDeltas(choice.delta.tool_calls, toolCalls)) semantic=countSemantic(semantic,fragment,semanticLimit);
            }
            if(choice.delta?.function_call !== undefined) {
              if (!choice.delta.function_call || typeof choice.delta.function_call !== 'object' || Array.isArray(choice.delta.function_call)) throw new ModelError('invalid-stream');
              sawLegacyFunctionCall=true;
            }
            if(choice.delta?.content!==undefined && choice.delta.content!==null) {
              if(typeof choice.delta.content!=='string')throw new ModelError('invalid-stream');
              semantic=countSemantic(semantic,choice.delta.content,semanticLimit);
              text+=choice.delta.content;
              appendContent('text',choice.delta.content);
              if(choice.delta.content)yield {type:'delta',kind:'text',text:choice.delta.content};
            }
            if(choice.delta?.reasoning_content!==undefined&&choice.delta.reasoning_content!==null){
              if(typeof choice.delta.reasoning_content!=='string')throw new ModelError('invalid-stream');
              semantic=countSemantic(semantic,choice.delta.reasoning_content,semanticLimit);
              appendContent('reasoning',choice.delta.reasoning_content);
              if(choice.delta.reasoning_content)yield {type:'delta',kind:'reasoning',text:choice.delta.reasoning_content};
            }
            if(choice.finish_reason!==null && choice.finish_reason!==undefined) {
              if(!['stop','tool_calls','function_call','length'].includes(choice.finish_reason))throw new ModelError('unsupported-finish-reason');
              finish=choice.finish_reason==='length'?'length':choice.finish_reason==='stop'?'stop':'tools';
            }
          }
        }
        // An unfinished residual is one frame that never completed.
        if(bufferBytes>FRAME_LIMIT)throw new ModelError('model-stream-too-large');
      }
      if(!done || !finish || buffer.trim())throw new ModelError('incomplete-stream',true);
      if(sawLegacyFunctionCall&&finish!=='length')throw new ModelError('invalid-stream');
      const completedCalls = finish === 'length' ? [] : completeToolCalls(toolCalls);
      yield {
        type:'result', text, ...(blocks.length?{blocks}:{}),
        stop: finish,
        ...(completedCalls.length ? { toolCalls: completedCalls } : {}),
        ...(finalUsage?{usage:finalUsage,finalFields}:{}),
      };
    } catch(error) { signal.throwIfAborted(); if(error instanceof ModelError)throw error; throw new ModelError('transport',true); }
    finally { await reader.cancel().catch(()=>{}); reader.releaseLock(); }
  },
};
