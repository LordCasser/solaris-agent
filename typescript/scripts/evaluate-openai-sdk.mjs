// Manual, local-only comparison. Install openai@7.43.0 in a temporary directory,
// build this project, then pass the installed package's absolute index.mjs path.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { pathToFileURL } from 'node:url';
import { chatCompletions } from '../dist/src/protocol.js';

const { default: OpenAI } = await import(pathToFileURL(process.argv[2]).href);
const frame = value => `data: ${JSON.stringify(value)}\n\n`;
const chunk = (delta = {}, finish_reason = null) => ({ choices: [{ index: 0, delta, finish_reason }] });
const finish = frame(chunk({}, 'stop'));
const done = 'data: [DONE]\n\n';
const good = finish + done;
const marker = 'synthetic-private-provider-body';
const results = new Map();

async function compare(name, bytes, expected, options = {}) {
  const seen = [];
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const part of req) body += part;
    seen.push({ path: req.url, headers: req.headers, body: JSON.parse(body) });
    if (options.status) {
      res.writeHead(options.status, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: marker, code: options.code } }));
    } else if (options.redirect) {
      res.writeHead(307, { location: '/redirected' }); res.end();
    } else {
      res.writeHead(200, { 'content-type': options.contentType ?? 'text/event-stream' });
      if (options.splitBytes) {
        for (const byte of Buffer.from(bytes)) {
          res.write(Buffer.from([byte]));
          await new Promise(resolve => setImmediate(resolve));
        }
      } else res.write(bytes);
      if (options.disconnect) setImmediate(() => res.destroy());
      else if (!options.abort) res.end();
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const baseURL = `http://127.0.0.1:${server.address().port}/custom/v1/`;
  const scheme = options.scheme ?? 'bearer';
  const provider = {
    id: name, type: 'chat-completions', baseUrl: baseURL,
    auth: { scheme, credentialRef: 'fixture' }, models: [], outputLimitField: options.field ?? 'max_completion_tokens',
  };
  const payload = { model: 'fixture', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 77 };
  const body = { model: payload.model, messages: payload.messages, stream: true, stream_options: { include_usage: true }, [provider.outputLimitField]: 77 };
  // No provider or workload-identity auth: explicit key, tenant values and URL.
  // A finite SDK timeout is used only in this local experiment; core owns production deadlines.
  const key = options.key ?? 'fixture-key';
  const client = new OpenAI({
    apiKey: key, baseURL, organization: null, project: null, maxRetries: 0,
    timeout: 60_000, logLevel: 'off', fetchOptions: { redirect: 'error' },
  });
  const outcomes = [];
  try {
    for (const implementation of ['current', 'sdk']) {
      const controller = new AbortController();
      const events = [];
      if (options.preAbort) controller.abort(new Error('fixture-cancel'));
      let error;
      try {
        const stream = implementation === 'current'
          ? chatCompletions.stream({ provider, payload, secret: key }, controller.signal)
          : await client.chat.completions.create(body, {
            signal: controller.signal,
            headers: scheme === 'x-api-key' ? { Authorization: null, 'x-api-key': key } : {},
          });
        for await (const event of stream) {
          events.push(event);
          if (options.abort) controller.abort(new Error('fixture-cancel'));
        }
      } catch (caught) { error = caught; }
      const code = error?.code ?? error?.constructor.name ?? 'ok';
      outcomes.push({ code, events, ...(error ? { error } : {}) });
    }
    assert.deepEqual(outcomes.map(item => item.code), expected, name);
    assert.equal(seen.length, options.preAbort ? 0 : 2, `${name}: one HTTP request per implementation`);
    for (const received of seen) {
      assert.equal(received.path, '/custom/v1/chat/completions');
      assert.deepEqual(received.body, body);
      assert.equal(received.headers.authorization, scheme === 'bearer' ? `Bearer ${key}` : undefined);
      assert.equal(received.headers['x-api-key'], scheme === 'x-api-key' ? key : undefined);
    }
    if (options.status) {
      assert.equal(outcomes[0].error.message.includes(marker), false);
      assert.equal(outcomes[1].error.message.includes(marker), true);
    }
    results.set(name, outcomes);
    console.log(JSON.stringify({ name, current: outcomes[0].code, sdk: outcomes[1].code, requests: seen.length }));
  } finally {
    server.closeAllConnections();
    await new Promise(resolve => server.close(resolve));
  }
}

await compare('normal', good, ['ok', 'ok']);
await compare('x-api-key-max-tokens', good, ['ok', 'ok'], { scheme: 'x-api-key', field: 'max_tokens' });
await Promise.all([
  compare('concurrent-provider-a', good, ['ok', 'ok'], { key: 'provider-a-key' }),
  compare('concurrent-provider-b', good, ['ok', 'ok'], { scheme: 'x-api-key', key: 'provider-b-key' }),
]);
await compare('UTF8-and-CRLF-byte-splits', (frame(chunk({ content: '你' })) + good).replaceAll('\n', '\r\n'), ['ok', 'ok'], { splitBytes: true });
assert.equal(results.get('UTF8-and-CRLF-byte-splits')[1].events[0].choices[0].delta.content, '你');
await compare('missing-DONE', finish, ['incomplete-stream', 'ok']);
await compare('data-after-DONE', good + frame(chunk({ content: 'late' })), ['invalid-stream', 'ok']);
await compare('trailing-partial-frame', good + 'data: {', ['incomplete-stream', 'ok']);
await compare('missing-final-blank-line', finish + 'data: [DONE]', ['incomplete-stream', 'ok']);
await compare('missing-finish', frame(chunk({ content: 'partial' })) + done, ['incomplete-stream', 'ok']);
await compare('comment-and-empty-frame', ': heartbeat\n\n\n\n' + good, ['ok', 'ok']);
await compare('empty-data', 'data:\n\n' + good, ['invalid-stream', 'SyntaxError']);
await compare('malformed-JSON', 'data: {\n\n' + good, ['invalid-stream', 'SyntaxError']);
await compare('invalid-shape', frame({ choices: 'bad' }) + good, ['invalid-stream', 'ok']);
await compare('invalid-UTF8', Buffer.concat([Buffer.from('data: {"choices":[{"index":0,"delta":{"content":"'), Buffer.from([0xff]), Buffer.from('"},"finish_reason":"stop"}]}\n\n' + done)]), ['transport', 'ok']);
await compare('oversize-comment', ':' + 'x'.repeat(512 * 1024) + '\n\n' + good, ['model-output-too-large', 'ok']);
await compare('wrong-content-type', good, ['invalid-stream', 'ok'], { contentType: 'application/json' });
await compare('SSE-error', frame({ error: { message: marker } }), ['model-error', 'APIError']);
await compare('socket-disconnect', frame(chunk({ content: 'partial' })), ['transport', 'TypeError'], { disconnect: true });
await compare('cancel-during-body', frame(chunk({ content: 'partial' })), ['Error', 'ok'], { abort: true });
await compare('cancel-before-send', good, ['Error', 'APIUserAbortError'], { preAbort: true });
await compare('redirect', good, ['transport', 'APIConnectionError'], { redirect: true });
for (const [status, code, current, sdk] of [
  [400, 'context_length_exceeded', 'context-overflow', 'context_length_exceeded'],
  [400, 'context_overflow', 'context-overflow', 'context_overflow'],
  [400, undefined, 'invalid-request', 'BadRequestError'],
  [401, undefined, 'model-auth', 'AuthenticationError'],
  [403, undefined, 'model-auth', 'PermissionDeniedError'],
  [408, undefined, 'invalid-request', 'APIError'],
  [409, undefined, 'invalid-request', 'ConflictError'],
  [429, undefined, 'rate-limit', 'RateLimitError'],
  [500, undefined, 'transport', 'InternalServerError'],
]) await compare(`HTTP-${status}-${code ?? 'no-code'}`, '', [current, sdk], { status, code });

const tools = [
  chunk({ tool_calls: [{ index: 1, id: 'call-', function: { name: 'look', arguments: '{"b":' } }] }),
  chunk({ tool_calls: [{ index: 0, id: 'call-0', function: { name: 'sum', arguments: '{"a":1}' } }, { index: 1, id: '1', function: { name: 'up', arguments: '"你"}' } }] }),
  chunk({}, 'tool_calls'),
  { choices: [], usage: { prompt_tokens: 9, completion_tokens: 3, prompt_tokens_details: { cached_tokens: 4 }, completion_tokens_details: { reasoning_tokens: 1 } } },
];
await compare('interleaved-tools-and-usage', tools.map(frame).join('') + done, ['ok', 'ok']);
assert.deepEqual(results.get('interleaved-tools-and-usage')[1].events, tools);
assert.deepEqual(results.get('interleaved-tools-and-usage')[0].events.at(-1), {
  type: 'result', text: '', stop: 'tools', toolCalls: [
    { id: 'call-0', name: 'sum', arguments: '{"a":1}' }, { id: 'call-1', name: 'lookup', arguments: '{"b":"你"}' },
  ], usage: { input: 9, output: 3, cacheRead: 4, reasoning: 1 }, finalFields:['input','output','cacheRead','reasoning'],
});
await compare('unknown-usage', frame({ choices: [], usage: { prompt_tokens_details: { cached_tokens: 2 } } }) + good, ['ok', 'ok']);
assert.deepEqual(results.get('unknown-usage')[0].events[0], { type: 'usage', usage: { cacheRead: 2 }, finalFields: ['cacheRead'] });

// The typed iterator erases precisely the evidence our adapter must inspect.
for (const name of ['missing-DONE', 'data-after-DONE', 'trailing-partial-frame', 'missing-final-blank-line']) {
  assert.deepEqual(results.get(name)[1].events, results.get('normal')[1].events, name);
}

// The documented raw-response escape hatch retains the bytes but still needs
// Solaris' SSE parser, total byte bound, terminal checks, aggregation and errors.
const rawBytes = Buffer.from(good + 'data: {');
let rawRequests = 0;
const rawClient = new OpenAI({ apiKey: 'fixture-key', baseURL: 'http://fixture.invalid/v1/', maxRetries: 0,
  fetch: async () => { rawRequests++; return new Response(rawBytes, { headers: { 'content-type': 'text/event-stream' } }); },
});
const raw = await rawClient.chat.completions.create({ model: 'fixture', messages: [], stream: true }).asResponse();
assert.equal(rawRequests, 1);
assert.deepEqual(Buffer.from(await raw.arrayBuffer()), rawBytes);
console.log(JSON.stringify({ rawResponsePreservesBytes: true, cases: results.size, adopted: false }));
