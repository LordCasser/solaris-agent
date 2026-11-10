import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import { once } from 'node:events';
import { test } from 'node:test';
import { chatCompletions, estimateInputTokens } from '../src/llm/protocol.js';
import type { Provider, ModelEvent, ModelRequest } from '../src/types.js';
import { ModelError } from '../src/util.js';

type TestServer = { baseUrl: string; close(): Promise<void> };

async function serve(handler: (request: import('node:http').IncomingMessage, response: import('node:http').ServerResponse) => void | Promise<void>): Promise<TestServer> {
  const server: Server = createServer((request, response) => { void handler(request, response); });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  return {
    baseUrl: `http://127.0.0.1:${address.port}/v1`,
    close: async () => {
      server.closeAllConnections();
      if (server.listening) await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    },
  };
}

function request(baseUrl: string, options: { scheme?: 'bearer' | 'x-api-key'; field?: 'max_tokens' | 'max_completion_tokens' } = {}): ModelRequest {
  const provider: Provider = {
    id: 'test',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: options.scheme ?? 'bearer', credentialRef: 'secret-reference' },
    models: [{ id: 'test-model', contextTokens: 4096, maxOutputTokens: 256 }],
    ...(options.field ? { outputLimitField: options.field } : {}),
  };
  return {
    provider,
    payload: { model: 'test-model', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 77 },
    secret: 'do-not-send-in-body',
  };
}

async function collect(req: ModelRequest): Promise<ModelEvent[]> {
  const events: ModelEvent[] = [];
  for await (const event of chatCompletions.stream(req, new AbortController().signal)) events.push(event);
  return events;
}

function writeEvents(response: import('node:http').ServerResponse, chunks: Uint8Array[]): void {
  response.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
  for (const chunk of chunks) response.write(chunk);
  response.end();
}

test('sends the chat completions request with bearer auth and the configured output limit', async t => {
  let receivedPath = '';
  let receivedAuthorization = '';
  let bodyText = '';
  const server = await serve(async (req, res) => {
    receivedPath = req.url ?? '';
    receivedAuthorization = String(req.headers.authorization ?? '');
    for await (const chunk of req) bodyText += chunk.toString();
    writeEvents(res, [Buffer.from('data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')]);
  });
  t.after(server.close);

  await collect(request(server.baseUrl, { field: 'max_completion_tokens' }));
  const body = JSON.parse(bodyText) as Record<string, unknown>;
  assert.equal(receivedPath, '/v1/chat/completions');
  assert.equal(receivedAuthorization, 'Bearer do-not-send-in-body');
  assert.deepEqual(Object.keys(body).sort(), ['max_completion_tokens', 'messages', 'model', 'stream', 'stream_options'].sort());
  assert.equal(body.max_completion_tokens, 77);
  assert.equal(body.stream, true);
  assert.deepEqual(body.stream_options, { include_usage: true });
  assert.equal('tools' in body, false);
  assert.equal(bodyText.includes('do-not-send-in-body'), false);
  assert.equal(estimateInputTokens(request(server.baseUrl).payload),Math.ceil(Buffer.byteLength(JSON.stringify({messages:body.messages}))/3));
});

test('uses XApiKey auth and the max_tokens field when configured', async t => {
  let receivedKey = '';
  let body: Record<string, unknown> = {};
  const server = await serve(async (req, res) => {
    receivedKey = String(req.headers['x-api-key'] ?? '');
    let text = '';
    for await (const chunk of req) text += chunk.toString();
    body = JSON.parse(text) as Record<string, unknown>;
    writeEvents(res, [Buffer.from('data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')]);
  });
  t.after(server.close);

  await collect(request(server.baseUrl, { scheme: 'x-api-key', field: 'max_tokens' }));
  assert.equal(receivedKey, 'do-not-send-in-body');
  assert.equal(body.max_tokens, 77);
  assert.equal('max_completion_tokens' in body, false);
  assert.equal('tools' in body, false);
  assert.equal(JSON.stringify(body).includes('do-not-send-in-body'), false);
});

test('serializes and estimates tool definitions and assistant/tool messages in Chat Completions wire format', async t => {
  let body: Record<string, unknown> = {};
  const server = await serve(async (req, res) => {
    let text = '';
    for await (const chunk of req) text += chunk.toString();
    body = JSON.parse(text) as Record<string, unknown>;
    writeEvents(res, [Buffer.from('data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')]);
  });
  t.after(server.close);

  const req = request(server.baseUrl);
  req.payload.tools = [{ name: 'lookup', description: 'Look up a record', parameters: { type: 'object', properties: { key: { type: 'string' } } } }];
  req.payload.messages = [
    { role: 'assistant', content: '', toolCalls: [{ id: 'call-1', name: 'lookup', arguments: '{"key":"中文"}' }] },
    { role: 'tool', content: '{"value":"证据\\n"}', callId: 'call-1' },
  ];
  await collect(req);

  assert.deepEqual(body.tools, [{ type: 'function', function: {
    name: 'lookup', description: 'Look up a record', parameters: { type: 'object', properties: { key: { type: 'string' } } },
  } }]);
  assert.deepEqual(body.messages, [
    { role: 'assistant', content: '', tool_calls: [{ id: 'call-1', type: 'function', function: { name: 'lookup', arguments: '{"key":"中文"}' } }] },
    { role: 'tool', tool_call_id: 'call-1', content: '{"value":"证据\\n"}' },
  ]);
  const input=JSON.stringify({messages:body.messages,tools:body.tools});
  const expected=Math.ceil(Buffer.byteLength(input,'utf8')/3);
  assert.equal(estimateInputTokens(req.payload),expected);
  assert.ok(expected>Math.ceil(input.length/3));
  assert.ok(expected>Math.ceil(Buffer.byteLength(JSON.stringify({messages:req.payload.messages,tools:req.payload.tools}))/3));
});

test('parses UTF-8 SSE across byte boundaries and CRLF frames, then returns complete usage', async t => {
  const server = await serve(async (_req, res) => {
    const payload = Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"content":"你"},"finish_reason":null}]}\r\n\r\n',
      'data: {"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":1}}}\r\n\r\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\r\n\r\n',
      'data: [DONE]\r\n\r\n',
    ].join(''));
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    for (const byte of payload) {
      res.write(Buffer.from([byte]));
      await new Promise(resolve => setTimeout(resolve, 0));
    }
    res.end();
  });
  t.after(server.close);

  const events = await collect(request(server.baseUrl));
  assert.deepEqual(events.at(-1), {
    type: 'result', text: '你', blocks:[{type:'text',text:'你'}], stop: 'stop',
    usage: { input: 9, output: 3, cacheRead: 4, reasoning: 1 }, finalFields: ['input','output','cacheRead','reasoning'],
  });
  assert.deepEqual(events.filter(event => event.type === 'delta'), [{ type: 'delta',kind:'text', text: '你' }]);
  assert(events.some(event => event.type === 'usage' && event.usage.input === 9 && event.usage.output === 3));
});

test('streams typed assistant content fragments and ignores unsupported summary fields', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"reasoning_content":"private","content":"Hello","tool_calls":[{"index":0,"id":"call-1","function":{"name":"lookup","arguments":"{\\"key\\":"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{"reasoning":"also private","content":" world","tool_calls":[{"index":0,"function":{"arguments":"\\"x\\"}"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  const events = await collect(request(server.baseUrl));
  assert.deepEqual(events, [
    { type: 'delta',kind:'text', text: 'Hello' },{type:'delta',kind:'reasoning',text:'private'},
    { type: 'delta',kind:'text', text: ' world' },
    { type: 'result', text: 'Hello world',blocks:[{type:'text',text:'Hello'},{type:'reasoning',text:'private'},{type:'text',text:' world'}], stop: 'tools', toolCalls: [{ id: 'call-1', name: 'lookup', arguments: '{"key":"x"}' }] },
  ]);
});

test('maps length finish reason to length and preserves a stop finish alongside complete tool call deltas', async t => {
  const lengthServer = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":"length"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(lengthServer.close);

  const lengthEvents = await collect(request(lengthServer.baseUrl));
  assert.deepEqual(lengthEvents.filter(event => event.type === 'delta'), [{ type: 'delta',kind:'text', text: 'partial' }]);
  const lengthResult = lengthEvents.at(-1);
  assert.equal(lengthResult?.type, 'result');
  if (lengthResult?.type === 'result') assert.equal(lengthResult.stop, 'length');

  const toolServer = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-1","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"stop"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(toolServer.close);
  const toolEvents = await collect(request(toolServer.baseUrl));
  const toolResult = toolEvents.at(-1);
  assert.equal(toolResult?.type, 'result');
  if (toolResult?.type === 'result') {
    // The contradiction is preserved as received: finish_reason "stop" stays "stop" even with tool calls.
    assert.equal(toolResult.stop, 'stop');
    assert.deepEqual(toolResult.toolCalls, [{ id: 'call-1', name: 'lookup', arguments: '{}' }]);
  }
});

test('preserves Chat Completions text and reasoning blocks in arrival order and sends reasoning on continuation',async t=>{
  let body='';
  const server=await serve(async(req,res)=>{for await(const chunk of req)body+=chunk.toString();writeEvents(res,[Buffer.from([
    'data: {"choices":[{"index":0,"delta":{"reasoning_content":"think-1","content":"answer-1"},"finish_reason":null}]}\n\n',
    'data: {"choices":[{"index":0,"delta":{"reasoning_content":"-2","content":"-2"},"finish_reason":"stop"}]}\n\n',
    'data: [DONE]\n\n',
  ].join(''))]);});t.after(server.close);
  const payload={model:'test-model',maxOutputTokens:64,messages:[{role:'assistant' as const,content:'answer-1-2',blocks:[{type:'text' as const,text:'answer-1-2'},{type:'reasoning' as const,text:'think-1-2'}]}]};
  const events=await collect({...request(server.baseUrl),payload});
  assert.deepEqual(events,[
    {type:'delta',kind:'text',text:'answer-1'},{type:'delta',kind:'reasoning',text:'think-1'},
    {type:'delta',kind:'text',text:'-2'},{type:'delta',kind:'reasoning',text:'-2'},
    {type:'result',text:'answer-1-2',stop:'stop',blocks:[{type:'text',text:'answer-1'},{type:'reasoning',text:'think-1'},{type:'text',text:'-2'},{type:'reasoning',text:'-2'}]},
  ]);
  const sent=JSON.parse(body);assert.equal(sent.messages[0].content,'answer-1-2');assert.equal(sent.messages[0].reasoning_content,'think-1-2');
  assert.equal('blocks' in sent.messages[0],false);
});

test('coalesces adjacent same-kind provider fragments without crossing a content-kind boundary',async t=>{
  const server=await serve(async(_req,res)=>writeEvents(res,[Buffer.from([
    'data: {"choices":[{"index":0,"delta":{"content":"A"},"finish_reason":null}]}\n\n',
    'data: {"choices":[{"index":0,"delta":{"content":"B"},"finish_reason":null}]}\n\n',
    'data: {"choices":[{"index":0,"delta":{"reasoning_content":"R"},"finish_reason":null}]}\n\n',
    'data: {"choices":[{"index":0,"delta":{"reasoning_content":"S"},"finish_reason":"stop"}]}\n\n',
    'data: [DONE]\n\n',
  ].join(''))]));t.after(server.close);
  const events=await collect(request(server.baseUrl));
  assert.deepEqual(events.slice(-1)[0],{type:'result',text:'AB',stop:'stop',blocks:[{type:'text',text:'AB'},{type:'reasoning',text:'RS'}]});
});

test('joins interleaved tool call id, name, and arguments fragments before the result', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call-","type":"function","function":{"name":"look","arguments":"{\\"b\\":"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-0","type":"function","function":{"name":"sum","arguments":"{\\"a\\":1}"}},{"index":1,"id":"1","function":{"name":"up","arguments":"\\"x\\"}"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  const events = await collect(request(server.baseUrl));
  assert.deepEqual(events.at(-1), {
    type: 'result', text: '', stop: 'tools', toolCalls: [
      { id: 'call-0', name: 'sum', arguments: '{"a":1}' },
      { id: 'call-1', name: 'lookup', arguments: '{"b":"x"}' },
    ],
  });
});

test('a length finish suppresses truncated tool calls and keeps the length stop', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-1","function":{"name":"lookup","arguments":"{\\"key\\":"}}]},"finish_reason":null}]}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"length"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  const result = (await collect(request(server.baseUrl))).at(-1);
  assert.deepEqual(result, { type: 'result', text: '', stop: 'length' });
});

test('rejects duplicate ids, missing required fields, invalid indexes, and malformed fragments', async t => {
  const streams = [
    // Duplicate ids across distinct call indexes.
    ['{"index":0,"id":"same","function":{"name":"a","arguments":"{}"}}', '{"index":1,"id":"same","function":{"name":"b","arguments":"{}"}}'],
    // Missing id.
    ['{"index":0,"function":{"name":"a","arguments":"{}"}}'],
    // Missing function name.
    ['{"index":0,"id":"call-1","function":{"arguments":"{}"}}'],
    // Index must be a non-negative integer below the call limit.
    ['{"index":-1,"id":"call-1","function":{"name":"a"}}'],
    ['{"index":64,"id":"call-1","function":{"name":"a"}}'],
    ['{"index":"0","id":"call-1","function":{"name":"a"}}'],
    // Arguments fragments must stay strings; protocol leaves JSON validation to core.
    ['{"index":0,"id":"call-1","function":{"name":"a","arguments":{}}}'],
  ];
  for (const deltas of streams) {
    const server = await serve(async (_req, res) => {
      const toolCalls = deltas.map(delta => delta).join(',');
      writeEvents(res, [Buffer.from([
        `data: {"choices":[{"index":0,"delta":{"tool_calls":[${toolCalls}]},"finish_reason":"tool_calls"}]}\n\n`,
        'data: [DONE]\n\n',
      ].join(''))]);
    });
    t.after(server.close);

    await assert.rejects(collect(request(server.baseUrl)), error => {
      assert(error instanceof ModelError);
      assert.equal(error.code, 'invalid-stream');
      return true;
    });
  }
});

test('rejects legacy function_call deltas with a non-length finish as invalid-stream', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[{"index":0,"delta":{"function_call":{"name":"lookup","arguments":"{}"}},"finish_reason":"function_call"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  await assert.rejects(collect(request(server.baseUrl)), error => {
    assert(error instanceof ModelError);
    assert.equal(error.code, 'invalid-stream');
    return true;
  });
});

test('requires DONE and preserves usage with unknown token counts', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[],"usage":{"prompt_tokens_details":{"cached_tokens":2}}}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  await assert.rejects(collect(request(server.baseUrl)), error => {
    assert(error instanceof ModelError);
    assert.equal(error.code, 'incomplete-stream');
    assert.equal(error.retryable, true);
    return true;
  });
});

test('leaves unknown usage counts absent instead of filling them with zero', async t => {
  const server = await serve(async (_req, res) => {
    writeEvents(res, [Buffer.from([
      'data: {"choices":[],"usage":{"prompt_tokens_details":{"cached_tokens":2}}}\n\n',
      'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
      'data: [DONE]\n\n',
    ].join(''))]);
  });
  t.after(server.close);

  const events = await collect(request(server.baseUrl));
  assert.deepEqual(events[0], { type: 'usage', usage: { cacheRead: 2 }, finalFields: ['cacheRead'] });
  assert.deepEqual(events.at(-1), { type: 'result', text: '', stop: 'stop', usage: { cacheRead: 2 }, finalFields: ['cacheRead'] });
});

test('maps HTTP errors without exposing provider response bodies', async t => {
  const cases = [
    { status: 401, code: 'model-auth', retryable: false },
    { status: 429, code: 'rate-limit', retryable: true },
    { status: 500, code: 'transport', retryable: true },
  ];
  for (const expected of cases) {
    const marker = `provider-secret-${expected.status}`;
    const server = await serve(async (_req, res) => {
      res.writeHead(expected.status, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: marker } }));
    });
    t.after(server.close);

    await assert.rejects(collect(request(server.baseUrl)), error => {
      assert(error instanceof ModelError);
      assert.equal(error.code, expected.code);
      assert.equal(error.retryable, expected.retryable);
      assert.equal(error.message.includes(marker), false);
      return true;
    });
  }
});

test('only explicit usage-only frames confirm reported fields, including cache writes',async t=>{
  const server=await serve(async(_request,response)=>writeEvents(response,[Buffer.from([
    'data: {"choices":[{"index":0,"delta":{},"finish_reason":null}],"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":60}}}\n\n',
    'data: {"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cache_write_tokens":30}}}\n\n',
    'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
    'data: [DONE]\n\n',
  ].join(''))]));t.after(server.close);
  const events=await collect(request(server.baseUrl)),usage=events.filter(event=>event.type==='usage');
  assert.deepEqual(usage,[{type:'usage',usage:{input:100,cacheRead:60},finalFields:[]},{type:'usage',usage:{input:100,output:20,cacheWrite:30},finalFields:['input','output','cacheWrite']}]);
  assert.deepEqual(events.at(-1),{type:'result',text:'',stop:'stop',usage:{input:100,output:20,cacheWrite:30},finalFields:['input','output','cacheWrite']});
});
