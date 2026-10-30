// Explicit live probe; never part of npm test. Supply BIGMODEL_API_KEY in the environment.
const key = process.env.BIGMODEL_API_KEY;
if (!key) throw new Error('BIGMODEL_API_KEY is required');
const model = 'glm-5.3-flash';
const prompt = 'Reply with only OK.';
const cases = [
  { name: 'chat-completions', url: 'https://open.bigmodel.cn/api/coding/paas/v4/chat/completions',
    headers: { authorization: `Bearer ${key}` },
    body: { model, messages: [{ role: 'user', content: prompt }], max_tokens: 512, stream: true, stream_options: { include_usage: true } } },
  { name: 'messages', url: 'https://open.bigmodel.cn/api/anthropic/v1/messages',
    headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01' },
    body: { model, messages: [{ role: 'user', content: prompt }], max_tokens: 512, stream: true } },
  { name: 'responses', url: 'https://open.bigmodel.cn/api/v1/responses',
    headers: { authorization: `Bearer ${key}` },
    body: { model, input: prompt, max_output_tokens: 512, store: false, stream: true } },
];
for (const probe of process.argv.includes('--service-only') ? [] : cases) {
  const started = Date.now();
  const summary = { protocol: probe.name, url: probe.url, model };
  try {
    const response = await fetch(probe.url, { method: 'POST', redirect: 'error', signal: AbortSignal.timeout(45_000),
      headers: { ...probe.headers, 'content-type': 'application/json', accept: 'text/event-stream' }, body: JSON.stringify(probe.body) });
    summary.httpStatus = response.status;
    let raw = '', bytes = 0;
    const decoder = new TextDecoder('utf-8', { fatal: true });
    for await (const chunk of response.body) {
      bytes += chunk.length;
      if (bytes > 1024 * 1024) throw new Error('response-too-large');
      raw += decoder.decode(chunk, { stream: true });
    }
    raw += decoder.decode();
    const events = raw.split(/\r?\n\r?\n/).flatMap(frame => frame.split(/\r?\n/).filter(line => line.startsWith('data:')).map(line => line.slice(5).trim()));
    const objects = events.filter(value => value !== '[DONE]').map(value => JSON.parse(value));
    if (!response.ok) {
      const error = JSON.parse(raw);
      summary.errorCode = error.error?.code ?? error.error?.type ?? 'http-error';
    } else {
      const types = [...new Set(objects.map(item => item.type).filter(Boolean))];
      summary.events = types;
      summary.doneMarker = events.includes('[DONE]');
      summary.finishReasons = objects.flatMap(item => item.choices ?? []).map(choice => choice.finish_reason).filter(Boolean);
      summary.stopReasons = objects.map(item => item.delta?.stop_reason).filter(Boolean);
      const completed = objects.find(item => item.type === 'response.completed');
      summary.usage = completed?.response?.usage ?? objects.findLast(item => item.usage)?.usage;
      summary.textObserved = objects.some(item => item.choices?.some(choice => choice.delta?.content) || item.type === 'response.output_text.delta' || item.delta?.type === 'text_delta');
      summary.ok = probe.name === 'chat-completions' ? summary.doneMarker && summary.finishReasons.includes('stop') && summary.textObserved
        : probe.name === 'messages' ? types.includes('message_stop') && summary.stopReasons.includes('end_turn') && summary.textObserved
        : !!completed && completed.response?.status === 'completed' && summary.textObserved;
    }
  } catch (error) {
    // Do not print request objects, headers, provider error bodies or fetch stacks.
    summary.error = error instanceof Error ? error.name : 'probe-error';
  }
  summary.elapsedMs = Date.now() - started;
  console.log(JSON.stringify(summary).replaceAll(key, '[redacted]'));
  if (!summary.ok) process.exitCode = 1;
}

// Exercise the shipped P0 protocol and durable service without installing other protocols.
const { createAgentServer, defineGenerationChannel, chatCompletions, hashArtifacts } = await import('../dist/src/index.js');
const { mkdtemp, readFile, rm } = await import('node:fs/promises');
const { tmpdir } = await import('node:os');
const { join } = await import('node:path');
const { randomUUID } = await import('node:crypto');
const { fileURLToPath } = await import('node:url');
const assert = (await import('node:assert/strict')).default;
const dataDir = await mkdtemp(join(tmpdir(), 'solaris-live-'));
const principal = { namespace: 'live-test', id: 'fixture', scope: 'fixture' };
let calls = 0, core;
const options = {
  dataDir,
  implementationHashes: { probe: await hashArtifacts([fileURLToPath(new URL('../dist/src', import.meta.url)), fileURLToPath(new URL('../package-lock.json', import.meta.url))]) },
  channels: [defineGenerationChannel({ name: 'probe', version: '1',
    generate: { model: ('bigmodel' + '/' + model), instructions: 'For this connectivity test, reply with only OK.', sampling: { maxOutputTokens: 512 } },
    limits: { maxAttempts: 1, requestTimeoutMs: 45_000, timeoutMs: 60_000 },
    readOutput(text) { assert.equal(text.trim(), 'OK'); return { text: text.trim() }; } })],
  providers: [{ id: 'bigmodel', type: 'chat-completions', baseUrl: 'https://open.bigmodel.cn/api/coding/paas/v4',
    auth: { scheme: 'bearer', credentialRef: 'live-key' }, outputLimitField: 'max_tokens',
    models: [{ id: model, contextTokens: 1_000_000, maxOutputTokens: 128_000 }] }],
  authorize: () => true, // Local fixture only; no public listener or external user input.
  resolveCredential: () => key,
  protocol: { async *stream(request, signal) { calls++; yield* chatCompletions.stream(request, signal); } },
};
try {
  core = await createAgentServer(options);
  const sessionId = randomUUID();
  const session = await core.createSession({ channel: 'probe', sessionId, principal });
  const receipt = await session.submit({ requestId: 'probe', content: prompt });
  assert.deepEqual(await receipt.wait(), { status: 'completed', output: { text: 'OK' } });
  assert.equal((await session.submit({ requestId: 'probe', content: 'ignored retry' })).created, false);
  const log = await readFile(join(dataDir, 'probe', 'sessions', sessionId, 'main.jsonl'), 'utf8');
  assert.ok(!log.includes(key));
  const attempt = log.trim().split('\n').flatMap(line => JSON.parse(line).changes).findLast(change => change.id === 'attempt:1').value;
  await core.close();
  core = await createAgentServer(options);
  await core.recover();
  const restored = await core.openSession({ channel: 'probe', sessionId, principal });
  const events = [];
  for await (const event of restored.watch({ requestId: 'probe' })) events.push(event.type);
  assert.deepEqual(events, ['snapshot', 'result']);
  assert.equal(calls, 1);
  console.log(JSON.stringify({ protocol: 'p0-service', model, ok: true, calls, restored: true, events, usage: attempt.usage, finalFields: attempt.finalFields }));
} catch (error) {
  console.log(JSON.stringify({ protocol: 'p0-service', model, ok: false, error: error instanceof Error ? error.name : 'probe-error' }));
  process.exitCode = 1;
} finally {
  await core?.close();
  await rm(dataDir, { recursive: true, force: true });
}
