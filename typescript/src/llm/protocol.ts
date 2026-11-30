import type {
  ProviderProtocol,
  ModelEvent,
  ModelMessage,
  ModelMessagePart,
  ModelPayload,
  ModelRequest,
  ModelResult,
  ModelToolCall,
  Usage,
  UsageField,
  ContentBlock,
} from './types.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelErrorDetails, UpstreamDiagnostic } from '../errors/modelError.js';
import { usage, usageFields } from './usage.js';
import { emitTransportDiagnostic } from './transportDiagnostics.js';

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
export type UsageTally = { usage: Usage; final: ReadonlySet<UsageField> };

/** Fold one usage block into the attempt's tally: the cumulative snapshot
    updates per field and the confirmation set grows with the fields the
    protocol's final usage block reports. The wire transcribes what the
    protocol reports; no cross-event rejection lives here. */
export function foldUsage(previous: UsageTally, block: Usage, confirming: boolean): { tally: UsageTally; finalFields: UsageField[] } {
  const values: Usage = { ...previous.usage, ...block };
  // Only a block that carries a metric can confirm it, and only the block the
  // protocol reports as the attempt's final usage confirms anything at all.
  const finalFields = confirming ? usageFields.filter(field => block[field] !== undefined) : [];
  const final = new Set<UsageField>(previous.final);
  for (const field of finalFields) final.add(field);
  return { tally: { usage: values, final }, finalFields };
}

export function responseError(status: number, code: string | undefined) {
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
    conflicts share the 429 bucket: they are retryable capacity failures.
    A bounded non-SSE error body and one stream error frame read this one table,
    so a token means the same thing in both places. */
const TOKEN_CLASSES: readonly (readonly [readonly string[], string, boolean])[] = [
  [['context_length_exceeded','context_overflow'], 'context-overflow', false],
  [['authentication_error','permission_error','invalid_api_key','invalid_authentication','permission_denied','access_denied'], 'model-auth', false],
  [['rate_limit_exceeded','rate_limit_error','rate_limit','too_many_requests','insufficient_quota',
    'concurrency_limit','concurrency_limit_exceeded','concurrency_exceeded','too_many_concurrent_requests','concurrent_requests','request_concurrency_exceeded'], 'rate-limit', true],
  [['server_error','internal_error','internal_server_error','bad_gateway','service_unavailable','gateway_timeout','upstream_error','overloaded','overloaded_error','engine_overloaded'], 'transport', true],
  // Upstream uses `api_error` for a transient server fault and for a
  // deterministic content failure alike (a reasoning budget spent before any
  // output), so the token alone cannot decide `retryable`: it stays out of the
  // transport bucket, where a retrying host would replay the same failure.
  [['api_error'], 'model-error', false],
];

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value==='object' && value!==null && !Array.isArray(value);
}

/** An HTTP status carried in `error.code`, not a boolean or a free-form string. */
function statusNumber(value: unknown): number | undefined {
  const number = typeof value==='number' ? value
    : typeof value==='string' && /^[0-9]+$/.test(value) ? Number(value) : undefined;
  if (number===undefined || !Number.isInteger(number) || number<100 || number>599) return undefined;
  return number;
}

/** The bucket `error.code`, then `error.type`, names; `undefined` if no token does. */
function tokenClass(error: Record<string, unknown>): { code: string; retryable: boolean } | undefined {
  const values = [error.code, error.type];
  for (const [tokens, code, retryable] of TOKEN_CLASSES) {
    for (const value of values) if (typeof value==='string' && tokens.includes(value)) return { code, retryable };
  }
  return undefined;
}

/** A failing status carried in `error.code`: 401/403/429/>=500, else `undefined`. */
function embeddedStatus(error: Record<string, unknown>): number | undefined {
  const embedded = statusNumber(error.code);
  if (embedded===401 || embedded===403 || embedded===429) return embedded;
  return embedded!==undefined && embedded>=500 ? embedded : undefined;
}

/** Map a parsed `{"error":{...}}` with the wire token table, then the status.

    The retained message stays with a stream frame; a non-SSE body copies
    neither its body nor its `message`. A transport token and an embedded 5xx
    are different diagnostic sources; neither is the HTTP response status. */
function fromErrorObject(status: number, error: Record<string, unknown>, started: number, bytes: number): ModelError {
  const placed = tokenClass(error);
  if (placed) {
    if (placed.code==='transport') emitTransportDiagnostic('non-sse-error-token', started, { bytes });
    return new ModelError(placed.code, placed.retryable);
  }
  const embedded = embeddedStatus(error);
  if (embedded!==undefined) {
    const failure = responseError(embedded, undefined);
    if (failure.code==='transport') emitTransportDiagnostic('non-sse-embedded-status', started, { bytes, status: embedded });
    return failure;
  }
  return responseError(status, undefined);
}

/** A retained diagnostic token: a code shape, never prose, at most 64 chars. */
const TOKEN_SHAPE = /^[A-Za-z0-9_.:-]{1,64}$/;
/** A gateway can repeat the whole prompt in `error.message`; this bound is what
    keeps a retained message from carrying it. */
const UPSTREAM_MESSAGE_BYTES = 512;

/** `text` cut to at most `limit` UTF-8 bytes on a character boundary.

    Encoding first makes the bound byte-accurate and replaces a lone surrogate,
    which has no UTF-8 form. A cut inside a character leaves a continuation byte
    (10xxxxxx) at the bound, so walking back over those bytes leaves the longest
    prefix that ends on a boundary — a surrogate pair is four bytes and stays
    whole that way. */
function utf8Prefix(text: string, limit: number): { message: string; truncated: boolean } {
  const data = Buffer.from(text,'utf8');
  if (data.length<=limit) return { message: data.toString('utf8'), truncated: false };
  let end = limit;
  while (end>0 && (data[end]&0xc0)===0x80) end--;
  return { message: data.subarray(0,end).toString('utf8'), truncated: true };
}

/** What a frame no bucket placed still reports: the token and a bounded message.
    Nothing else comes off the frame, and an empty result adds no details. */
function upstreamDiagnostic(error: Record<string, unknown>): ModelErrorDetails | undefined {
  const upstream: UpstreamDiagnostic = {};
  if (typeof error.type==='string' && TOKEN_SHAPE.test(error.type)) upstream.type = error.type;
  if (typeof error.message==='string' && error.message) {
    const { message, truncated } = utf8Prefix(error.message, UPSTREAM_MESSAGE_BYTES);
    upstream.message = message;
    if (truncated) upstream.truncated = true;
  }
  return Object.keys(upstream).length ? { upstream } : undefined;
}

/** Classify one stream frame's `error` value.

    Only an object carries something to classify, and it is read as a token:
    `error.code` before `error.type`, through the table the bounded non-SSE body
    uses, and an `error.code` naming 401/403/429/>=500 falls back to
    `responseError` the same way. Everything else — a bare string, an array, an
    empty object, a token no bucket knows — is `model-error`: the stream had
    already started, so this is an upstream failure this protocol cannot place,
    not the non-SSE shape failure `invalid-request`, and it is not retried. What
    no bucket placed keeps `details.upstream`, so a host can still tell a known
    cause from an unknown one; a placed frame adds nothing. A transport-bucket
    hit records `sse-error-token` and still adds no details — the token text
    stays off the event. A miss is not `transport`; its label, if a host reads
    the error, is the `upstream.type` this function already stored. The
    diagnostic does not build a second token table. An embedded 5xx is
    `sse-embedded-status`, not the HTTP response status. */
export function streamError(value: unknown, started: number, bytes: number): ModelError {
  if (!isRecord(value)) return new ModelError('model-error');
  const placed = tokenClass(value);
  if (!placed) {
    const embedded = embeddedStatus(value);
    if (embedded!==undefined) {
      const failure = responseError(embedded, undefined);
      if (failure.code==='transport') emitTransportDiagnostic('sse-embedded-status', started, { bytes, status: embedded });
      return failure;
    }
    return new ModelError('model-error',false,0,upstreamDiagnostic(value));
  }
  const details = placed.code==='model-error' ? upstreamDiagnostic(value) : undefined;
  if (placed.code==='transport') emitTransportDiagnostic('sse-error-token', started, { bytes });
  return new ModelError(placed.code,placed.retryable,0,details);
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

/** Whether `Content-Type` is the event-stream media type, not a substring of one.

    The essence is the type/subtype before the first parameter, trimmed and
    compared case-insensitively. `text/event-stream; charset=utf-8` matches.
    `text/event-stream-bad` and `application/json; note=text/event-stream` do
    not: a substring check would treat both as SSE and confirm too early. */
export function eventStreamType(header: string | null): boolean {
  if (header === null) return false;
  const split = header.indexOf(';');
  const essence = (split === -1 ? header : header.slice(0, split)).trim().toLowerCase();
  return essence === 'text/event-stream';
}

/** Classify a 2xx body that is not `text/event-stream` from its bounded error
    object. Any other shape stays `invalid-stream`; neither the body nor its
    `message` is copied onto the error. */
export function nonSseError(status: number, sample: Buffer, truncated: boolean, started: number, bytes: number): ModelError {
  const parsed = firstJsonObject(boundedText(sample,truncated));
  const error = parsed?.error;
  if (isRecord(error)) return fromErrorObject(status,error,started,bytes);
  return new ModelError('invalid-stream');
}

/** Read no more than the bounded sample of a 2xx body that is not an event
    stream. One extra byte is read only to notice truncation; it is neither
    decoded nor retained. */
export async function boundedBody(response: Response): Promise<{ sample: Buffer; truncated: boolean; bytes: number }> {
  const reader = response.body?.getReader();
  if (!reader) return { sample: Buffer.alloc(0), truncated: false, bytes: 0 };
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
  return { sample: body.subarray(0,NON_SSE_LIMIT), truncated: body.length>NON_SSE_LIMIT, bytes: total };
}

type PartialToolCall = { id: string; name: string; arguments: string };

function hasImagePart(parts: readonly ModelMessagePart[] | undefined): boolean {
  return parts !== undefined && parts.some(part => part.type === 'image' && typeof part.data === 'string' && part.data !== '');
}

function chatUserContentParts(message: Extract<ModelMessage, { role: 'user' }>): string | Array<Record<string, unknown>> {
  if (!hasImagePart(message.parts)) return message.content;
  const out: Array<Record<string, unknown>> = [];
  for (const part of message.parts!) {
    if (part.type === 'text') {
      if (part.text.length > 0) out.push({ type: 'text', text: part.text });
    } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
      out.push({
        type: 'image_url',
        image_url: { url: `data:${part.mediaType};base64,${part.data}` },
      });
    }
  }
  return out.length > 0 ? out : message.content;
}

function formatChatToolOmittedImages(message: Extract<ModelMessage, { role: 'tool' }>): string {
  if (message.parts === undefined || message.parts.length === 0) return message.content;
  const imageParts = message.parts.filter(
    (part): part is Extract<ModelMessagePart, { type: 'image' }> => part.type === 'image',
  );
  if (imageParts.length === 0 || message.content.includes('[Image omitted')) {
    return message.content;
  }
  const omittedLines = imageParts.map(part => {
    const byteCount = part.bytes ?? (typeof part.data === 'string' ? Buffer.from(part.data, 'base64').length : 0);
    const ref = part.artifactRef ?? part.sha256 ?? 'inline';
    return `[Image omitted in chat-completions tool result: mediaType=${part.mediaType}, bytes=${byteCount}, ref=${ref}]`;
  });
  return message.content.length > 0
    ? `${message.content}\n${omittedLines.join('\n')}`
    : omittedLines.join('\n');
}

export function wireInput(payload: ModelPayload) {
  const messages: Array<Record<string, unknown>> = [];

  for (const message of payload.messages) {
    if (message.role === 'tool') {
      messages.push({
        role: 'tool',
        tool_call_id: message.callId,
        content: formatChatToolOmittedImages(message),
      });
      continue;
    }

    if (message.role === 'assistant' && message.toolCalls?.length) {
      const hasReasoning = message.blocks?.some(block => block.type === 'reasoning') === true;
      const reasoningContent = hasReasoning
        ? message.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join('')
        : message.synthetic === true
          ? ''
          : undefined;
      messages.push({
        role: 'assistant',
        content: message.content,
        ...(reasoningContent === undefined ? {} : { reasoning_content: reasoningContent }),
        tool_calls: message.toolCalls.map(call => ({
          id: call.id,
          type: 'function',
          function: { name: call.name, arguments: call.arguments },
        })),
      });
      continue;
    }
    if (message.role === 'assistant' && message.blocks?.some(block => block.type === 'reasoning')) {
      messages.push({
        role: 'assistant',
        content: message.content,
        reasoning_content: message.blocks.filter(block => block.type === 'reasoning').map(block => block.text).join(''),
      });
      continue;
    }
    if (message.role === 'user') {
      messages.push({ role: 'user', content: chatUserContentParts(message) });
      continue;
    }
    messages.push({ role: message.role, content: message.content });
  }

  const tools = payload.tools?.map(tool => ({
    type: 'function',
    function: { name: tool.name, description: tool.description, parameters: tool.parameters },
  }));
  return {
    messages,
    ...(tools ? { tools } : {}),
    ...(payload.toolChoice !== undefined ? { tool_choice: payload.toolChoice } : {}),
    ...(payload.responseFormat !== undefined
      ? {
          response_format: {
            type: 'json_schema',
            json_schema: {
              name: payload.responseFormat.name,
              schema: payload.responseFormat.schema,
              strict: true,
            },
          },
        }
      : {}),
    ...(payload.effort !== undefined ? { reasoning_effort: payload.effort } : {}),
  };
}

/** Estimate visual tokens of one image content part using standard 512x512 tile accounting. */
export function estimateImagePartTokens(width?: number, height?: number): number {
  if (
    typeof width === 'number'
    && Number.isFinite(width)
    && width > 0
    && typeof height === 'number'
    && Number.isFinite(height)
    && height > 0
  ) {
    const tiles = Math.ceil(width / 512) * Math.ceil(height / 512);
    return Math.min(2560, Math.max(255, tiles * 170 + 85));
  }
  return 1600;
}

export function estimateInputTokens(payload: ModelPayload): number {
  let imageTokens = 0;
  let sawParts = false;
  for (const msg of payload.messages) {
    if ((msg.role === 'user' || msg.role === 'tool') && msg.parts !== undefined) {
      sawParts = true;
      for (const part of msg.parts) {
        if (part.type === 'image') {
          imageTokens += estimateImagePartTokens(part.width, part.height);
        }
      }
    }
  }
  if (!sawParts) {
    return Math.ceil(Buffer.byteLength(JSON.stringify(wireInput(payload)),'utf8')/3);
  }
  const strippedMessages: ModelMessage[] = payload.messages.map(msg => {
    if ((msg.role === 'user' || msg.role === 'tool') && msg.parts !== undefined) {
      const { parts: _parts, ...rest } = msg;
      return rest as ModelMessage;
    }
    return msg;
  });
  const textTokens = Math.ceil(
    Buffer.byteLength(JSON.stringify(wireInput({ ...payload, messages: strippedMessages })), 'utf8') / 3,
  );
  return textTokens + imageTokens;
}

const MIB = 1024*1024;
/** Semantic output is sized from the declaration and stays within 1–8 MiB. */
const SEMANTIC_FLOOR = MIB;
const SEMANTIC_CAP = 8*MIB;
/** The transport carries framing overhead and stays within 4–64 MiB. */
const TRANSPORT_FLOOR = 4*MIB;
const TRANSPORT_CAP = 64*MIB;
/** One SSE frame, or an unfinished residual, stays small even when the stream may grow. */
export const FRAME_LIMIT = MIB;

/** The one catalog entry that sends `wire`, when a direct call has no frozen id.

    Zero matches leave the output-cap fallback. Two matches are not ordered:
    the call is `invalid-model` before any byte ceiling or HTTP request. */
export function uniqueWireEntry(provider: Provider, wire: string): ProviderModel | undefined {
  let matched: ProviderModel | undefined;
  for (const entry of provider.models) {
    if ((entry.wireModelId ?? entry.id) !== wire) continue;
    if (matched !== undefined) throw new ServiceError('invalid-model', 400);
    matched = entry;
  }
  return matched;
}

export function ceilings(model: ProviderModel | undefined, payload: ModelPayload): { semantic: number; transport: number } {
  const tokens = model === undefined ? payload.maxOutputTokens : Math.min(model.maxOutputTokens, model.contextTokens);
  const semantic = Math.min(SEMANTIC_CAP, Math.max(SEMANTIC_FLOOR, tokens*4));
  const transport = model?.streamByteLimit ?? Math.min(TRANSPORT_CAP, Math.max(TRANSPORT_FLOOR, semantic*8));
  return { semantic, transport };
}

/** The two ceilings one request runs under: decoded text bytes, raw stream bytes.

    Semantic bytes are `min(maxOutputTokens, contextTokens) * 4`, clamped to
    1–8 MiB. An explicit catalog entry is that window. Without one, a wire name
    selects an entry only when exactly one entry sends it; no match falls back
    to the request's own output cap, and more than one match is `invalid-model`.
    Transport bytes are `max(4 MiB, semantic * 8)` clamped to 64 MiB, and the
    selected entry's declared `streamByteLimit` replaces only that transport ceiling. */
export function streamLimits(provider: Provider, payload: ModelPayload, entry?: ProviderModel): { semantic: number; transport: number } {
  const model = arguments.length >= 3 ? entry : uniqueWireEntry(provider, payload.model);
  return ceilings(model, payload);
}

/** Count one decoded text fragment against the semantic ceiling, or refuse it. */
export function countSemantic(total: number, value: string, limit: number): number {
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

/** Decode one built-in Chat Completions stream under one catalog entry's ceilings.

    `entry` is the directory item the SDK already selected. A direct call omits
    it and then accepts only a unique wire match, refusing a shared wire name
    before the request is sent. `payload.model` stays the wire name and is what
    the request body sends. One call performs exactly one HTTP request; retry
    accounting belongs to core. */
export async function* streamChatCompletions(request: ModelRequest, signal: AbortSignal, entry?: ProviderModel): AsyncGenerator<ModelEvent> {
    const { provider, payload, secret } = request;
    // Resolve before `fetch`. An ambiguous wire, and an SDK entry that was not
    // selected, must not open a connection under another item's ceiling.
    const selected = arguments.length >= 3 ? entry : uniqueWireEntry(provider, payload.model);
    const {semantic: semanticLimit, transport: transportLimit}=ceilings(selected, payload);
    // Duration of every diagnostic is from this call, including the stderr default.
    const started = Date.now();
    // Assembly validates the address choice, query, and ownership of the configured headers.
    const url = provider.baseUrl === undefined
      ? new URL(provider.endpoint.url)
      : new URL('chat/completions', provider.baseUrl.replace(/\/?$/, '/'));
    for (const [name, value] of Object.entries(provider.endpoint?.query ?? {})) {
      url.searchParams.append(name, value);
    }
    let response: Response;
    try {
      // `manual` keeps a 3xx as a response, so the status table below classifies it as a
      // configuration error (invalid-request); `error` would hide the status behind a
      // transport failure and `follow` would send the request somewhere else.
      response = await fetch(url, { method:'POST',signal,redirect:'manual', headers: [
        ...Object.entries(provider.endpoint?.headers ?? {}),
        ['content-type', 'application/json'],
        ['accept', 'text/event-stream'],
        provider.auth.scheme === 'bearer'
          ? ['authorization', `Bearer ${secret}`]
          : [provider.auth.header ?? 'x-api-key', secret],
      ], body:JSON.stringify({model:payload.model,...wireInput(payload),stream:true,stream_options:{include_usage:true},[provider.outputLimitField ?? 'max_completion_tokens']:payload.maxOutputTokens}) });
    } catch { signal.throwIfAborted(); emitTransportDiagnostic('send-exception', started); throw new ModelError('transport',true); }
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
      const failure = responseError(response.status,code);
      // Only a real HTTP 5xx. A 5xx sampled down to context-overflow is not transport.
      if (failure.code==='transport') emitTransportDiagnostic('http-response-5xx', started, { status: response.status });
      throw failure;
    }
    if (!eventStreamType(response.headers.get('content-type'))) {
      const { sample, truncated, bytes } = await boundedBody(response);
      throw nonSseError(response.status,sample,truncated,started,bytes);
    }
    if (!response.body) throw new ModelError('invalid-stream');
    // Headers plus a body are the evidence. Notify before the first read, so a
    // held token cannot delay it. Status and media type already failed closed.
    // An aborted attempt is not evidence. A missing hook leaves the stream unchanged.
    // A throwing hook must not leave the body unread.
    try {
      signal.throwIfAborted();
      request.onTransportConfirmed?.();
    } catch (error) {
      await response.body.cancel().catch(() => undefined);
      throw error;
    }
    const reader=response.body.getReader(), decoder=new TextDecoder('utf-8',{fatal:true});
    let buffer='', bufferBytes=0, total=0, semantic=0, text='', blocks:ContentBlock[]=[], finish: ModelResult['stop']|undefined, done=false, sawLegacyFunctionCall=false;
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
          // An `error` frame fails as a whole: its choices never enter the body,
          // and usage the stream already reported stays with the attempt.
          if(raw.error)throw streamError(raw.error,started,total);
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
            // Missing and null are empty increments. Any other non-object is the
            // frame Python rejects before reading tool or content fields.
            if(choice.delta!==undefined && choice.delta!==null && !isRecord(choice.delta))throw new ModelError('invalid-stream');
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
      // Named tool streams may end a complete call list with `stop`. That is
      // the same tool round as `tool_calls`; relabel it so the result never
      // pairs a plain stop with calls. Gaps still fail in `completeToolCalls`.
      if(finish==='stop'&&completedCalls.length>0)finish='tools';
      yield {
        type:'result', text, ...(blocks.length?{blocks}:{}),
        stop: finish,
        ...(completedCalls.length ? { toolCalls: completedCalls } : {}),
        ...(finalUsage?{usage:finalUsage,finalFields}:{}),
      };
    } catch(error) { signal.throwIfAborted(); if(error instanceof ModelError)throw error; emitTransportDiagnostic('stream-read-exception', started, { bytes: total }); throw new ModelError('transport',true); }
    finally { await reader.cancel().catch(()=>{}); reader.releaseLock(); }
}

// Host protocols keep this shape. The selected catalog entry is not part of it.
export const chatCompletions: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    // No frozen catalog id. A shared wire name fails here, before the body is sent.
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    return streamChatCompletions(request, signal, entry);
  },
};
