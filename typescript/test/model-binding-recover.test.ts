import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, ModelError, ServiceError } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { unfinishedCompactions } from '../src/core/execution/compaction.js';
import { modelBindingHash } from '../src/definitions/provider.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServerOptions } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const LEGACY = {
  id: PROVIDER.id,
  baseUrl: 'https://legacy.invalid/v1',
  models: PROVIDER.models,
  auth: { scheme: 'x-api-key', credentialRef: 'legacy-key' },
} satisfies Provider;
const GENERATION = defineGenerationChannel({
  name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.', limits: { timeoutMs: 60_000 },
});
const REQUEST_ID = 'first';
const CONTENT = 'Say hello.';
const BLOCKED = { status: 'blocked', code: 'authorization-unavailable' };

function volume(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-model-binding-recover-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

/** Copy the committed facts while the original driver is still at the crash point. */
function crashImage(t: TestContext, session: Session): string {
  const dataDir = volume(t);
  const source = session.journal.path;
  const target = join(dataDir, basename(dirname(source)), basename(source));
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(source, target);
  const artifacts = source.replace(/\.jsonl$/, '.artifacts');
  if (existsSync(artifacts)) cpSync(artifacts, target.replace(/\.jsonl$/, '.artifacts'), { recursive: true });
  return dataDir;
}

function assemble(dataDir: string, providers: Provider[], options: Partial<AgentServerOptions> = {}) {
  return createAgentServer({
    dataDir, channels: [GENERATION], providers,
    authorize: () => true,
    resolveCredential: () => 'unused',
    protocol: new FakeProtocol(),
    ...options,
  });
}

async function blockedGeneration(t: TestContext) {
  const dataDir = volume(t);
  const target = { channel: GENERATION.name, sessionId: randomUUID(), principal: PRINCIPAL };
  const protocol = new FakeProtocol();
  let execute: true | null = true;
  const references: string[] = [];
  const server = assemble(dataDir, [LEGACY], {
    protocol,
    authorize: access => access.action === 'execute' ? execute : true,
    resolveCredential: (_principal, reference) => {
      references.push(reference);
      // The post-registration execute check leaves the already frozen request blocked.
      execute = null;
      return 'original-secret';
    },
  });
  try {
    const session = server.createSession(target);
    const submission = await session.submit(REQUEST_ID, CONTENT);
    assert.deepEqual(await submission.wait(), BLOCKED);
    assert.deepEqual(references, [LEGACY.auth.credentialRef]);
    assert.equal(protocol.calls, 0);
    const boundHash = session.view().implementation?.boundHash;
    assert.ok(boundHash);
    return { dataDir, target, boundHash };
  } finally {
    await server.close();
  }
}

function restarted(dataDir: string, providers: Provider[], options: Partial<AgentServerOptions> = {}) {
  const protocol = new FakeProtocol({ text: 'hello' });
  const references: string[] = [];
  const server = assemble(dataDir, providers, {
    protocol,
    resolveCredential: (principal, reference) => {
      assert.deepEqual(principal, PRINCIPAL);
      references.push(reference);
      return 'rotated-secret';
    },
    ...options,
  });
  return { server, protocol, references };
}

function incompatible(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'implementation-incompatible' && error.status === 409;
}

test('cold generation recover rejects legacy binding drift with the channel fingerprint still compatible', async t => {
  const variants: [string, Provider][] = [
    ['base URL', { ...LEGACY, baseUrl: 'https://moved.invalid/v1' }],
    ['credential reference', { ...LEGACY, auth: { ...LEGACY.auth, credentialRef: 'moved-key' } }],
  ];
  for (const [field, changed] of variants) {
    await t.test(field, async t => {
      const { dataDir, target, boundHash } = await blockedGeneration(t);
      const { server, protocol, references } = restarted(dataDir, [changed]);
      try {
        const session = server.openSession(target);
        const implementation = session.view().implementation;
        assert.equal(implementation?.boundHash, boundHash);
        assert.equal(implementation?.availableHash, boundHash);
        assert.equal(implementation?.compatible, true);
        const before = session.findInput(REQUEST_ID);
        assert.equal(before?.status, 'blocked');
        assert.deepEqual(references, []);
        assert.equal(protocol.calls, 0);

        assert.throws(() => session.recover(), incompatible);
        assert.deepEqual(session.findInput(REQUEST_ID), before);
        assert.deepEqual(references, []);
        assert.equal(protocol.calls, 0);
      } finally {
        await server.close();
      }
    });
  }
});

test('cold generation recover accepts credential rotation and an unrelated model change', async t => {
  const { dataDir, target } = await blockedGeneration(t);
  const unrelated = { id: 'unrelated', contextTokens: 32768, maxOutputTokens: 2048 };
  const { server, protocol, references } = restarted(dataDir, [{ ...LEGACY, models: [unrelated, ...LEGACY.models] }]);
  try {
    const session = server.openSession(target);
    assert.equal(session.findInput(REQUEST_ID)?.status, 'blocked');
    assert.deepEqual(references, []);
    assert.equal(protocol.calls, 0);

    assert.equal(session.recover(), true);
    const submission = await session.submit(REQUEST_ID, CONTENT);
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'hello' });
    assert.deepEqual(references, [LEGACY.auth.credentialRef]);
    assert.equal(protocol.calls, 1);
    assert.equal(protocol.requests[0].secret, 'rotated-secret');
    assert.equal(protocol.requests[0].provider.baseUrl, LEGACY.baseUrl);
  } finally {
    await server.close();
  }

  const afterCompletion = restarted(dataDir, [{ ...LEGACY, baseUrl: 'https://later.invalid/v1' }]);
  try {
    const session = afterCompletion.server.openSession(target);
    assert.equal(session.findInput(REQUEST_ID)?.status, 'completed');
    assert.equal(session.recover(), false);
    assert.deepEqual(afterCompletion.references, []);
    assert.equal(afterCompletion.protocol.calls, 0);
  } finally {
    await afterCompletion.server.close();
  }
});

test('cold recover settles an expired blocked input before checking legacy binding drift', async t => {
  let time = '2026-01-01T00:00:00.000Z';
  const previous = useClock({ ...clock(), now: () => time });
  t.after(() => { useClock(previous); });
  const { dataDir, target } = await blockedGeneration(t);
  const changed = { ...LEGACY, baseUrl: 'https://moved.invalid/v1' };
  const { server, protocol, references } = restarted(dataDir, [changed]);
  try {
    const session = server.openSession(target);
    assert.equal(session.findInput(REQUEST_ID)?.status, 'blocked');
    time = '2026-01-01T00:01:00.000Z';

    assert.equal(session.recover(), false);
    const expired = session.findInput(REQUEST_ID);
    assert.equal(expired?.status, 'failed');
    assert.equal(expired.error?.code, 'deadline');
    assert.deepEqual(references, []);
    assert.equal(protocol.calls, 0);
  } finally {
    await server.close();
  }
});

test('live interactive dispatch uses only the selected provider and refuses a revoked model', async t => {
  const defaultProvider = { ...LEGACY, id: 'a' } satisfies Provider;
  const selectedProvider = {
    id: 'b',
    endpoint: { url: 'https://selected.invalid/chat/large' },
    auth: { scheme: 'x-api-key', credentialRef: 'b-key', header: 'api-key' },
    models: [{ id: 'large', wireModelId: 'b-wire', contextTokens: 32768, maxOutputTokens: 2048 }],
  } satisfies Provider;
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'a/text', instructions: 'Answer.',
    configuration: { conversations: { main: { model: ['a/text', 'b/large'] } } },
    delegation: {
      maxGeneration: 1, maxChildren: 1,
      targets: { helper: { model: 'b/large', instructions: 'Help.', end: { type: 'object' } } },
    },
  });
  const sends = t.mock.method(globalThis, 'fetch', async (..._args: Parameters<typeof fetch>) => new Response(
    'data: {"choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n',
    { headers: { 'content-type': 'text/event-stream' } },
  ));
  let allowSelected = true;
  const models: string[] = [];
  const references: string[] = [];
  const server = createAgentServer({
    dataDir: volume(t), channels: [channel], providers: [defaultProvider, selectedProvider],
    authorize: access => {
      if (access.action !== 'execute' || access.model === undefined) return true;
      models.push(access.model);
      return access.model === 'b/large' && allowSelected;
    },
    resolveCredential: (_principal, reference) => {
      references.push(reference);
      return 'b-secret';
    },
  });
  try {
    const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
    session.configure({ conversations: { main: { model: 'b/large' } } }, { branchId: session.configuration().branchId });
    assert.deepEqual(await (await session.submit(REQUEST_ID, CONTENT)).wait(), { status: 'completed', output: 'hello' });
    assert.deepEqual(models, ['b/large']);
    assert.deepEqual(references, ['b-key']);
    assert.equal(sends.mock.callCount(), 1);
    const [url, init] = sends.mock.calls[0].arguments;
    assert.equal(String(url), selectedProvider.endpoint.url);
    assert.equal(new Headers(init?.headers).get('api-key'), 'b-secret');
    assert.equal(JSON.parse(String(init?.body)).model, 'b-wire');

    allowSelected = false;
    assert.deepEqual(await (await session.submit('revoked', CONTENT)).wait(), { status: 'failed', code: 'forbidden' });
    assert.deepEqual(models, ['b/large', 'b/large']);
    assert.deepEqual(references, ['b-key']);
    assert.equal(sends.mock.callCount(), 1);
  } finally {
    await server.close();
  }
});

test('cold recover uses the selected Provider from another bound configuration', async t => {
  const alternate = {
    ...LEGACY,
    id: 'alternate',
    baseUrl: 'https://alternate.invalid/v1',
    auth: { ...LEGACY.auth, credentialRef: 'alternate-key' },
    models: LEGACY.models.map(entry => ({ ...entry, wireModelId: 'alternate-wire' })),
  } satisfies Provider;
  const selected = 'alternate/text';
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.',
    configuration: { conversations: { main: { model: ['prov/text', selected] } } },
    delegation: {
      maxGeneration: 1, maxChildren: 1,
      targets: { helper: { model: selected, instructions: 'Help.', end: { type: 'object' } } },
    },
  });
  const dataDir = volume(t);
  const target = { channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL };
  const firstProtocol = new FakeProtocol();
  const firstReferences: string[] = [];
  let legacyImage: string;
  const original = assemble(dataDir, [LEGACY, alternate], {
    channels: [channel],
    protocol: firstProtocol,
    resolveCredential: (_principal, reference) => {
      firstReferences.push(reference);
      // The turn has already prepared its request when this host decision is reached.
      throw new ServiceError('authorization-unavailable', 503);
    },
  });
  try {
    const session = original.createSession(target) as Session;
    session.configure({ conversations: { main: { model: selected } } }, { branchId: session.configuration().branchId });
    assert.deepEqual(await (await session.submit(REQUEST_ID, CONTENT)).wait(), BLOCKED);
    assert.deepEqual(firstReferences, [alternate.auth.credentialRef]);
    assert.equal(firstProtocol.calls, 0);

    const key = [...session.journal.records.keys()].find(id => id.startsWith('request:'));
    assert.ok(key);
    const request = session.journal.records.get(key);
    assert.ok(isJsonObject(request));
    const { modelBindingHash: hash, ...legacy } = request;
    assert.equal(typeof hash, 'string');
    session.journal.append([{ id: key, value: legacy }]);
    legacyImage = crashImage(t, session);
    session.journal.append([{ id: key, value: request }]);
  } finally {
    await original.close();
  }

  const legacy = restarted(legacyImage, [LEGACY, alternate], { channels: [channel] });
  try {
    const session = legacy.server.openSession(target);
    assert.equal(session.findInput(REQUEST_ID)?.status, 'blocked');
    assert.throws(() => session.recover(), incompatible);
    assert.deepEqual(legacy.references, []);
    assert.equal(legacy.protocol.calls, 0);
  } finally {
    await legacy.server.close();
  }

  const movedAlternate = { ...alternate, baseUrl: 'https://moved-alternate.invalid/v1' };
  const drifted = restarted(dataDir, [LEGACY, movedAlternate], { channels: [channel] });
  try {
    const session = drifted.server.openSession(target);
    assert.equal(session.view().implementation?.compatible, true);
    const before = session.findInput(REQUEST_ID);
    assert.equal(before?.status, 'blocked');
    assert.equal(session.messages().messages[0]?.content, CONTENT);
    assert.deepEqual(drifted.references, []);
    assert.equal(drifted.protocol.calls, 0);

    assert.throws(() => session.recover(), incompatible);
    assert.deepEqual(session.findInput(REQUEST_ID), before);
    assert.deepEqual(drifted.references, []);
    assert.equal(drifted.protocol.calls, 0);
  } finally {
    await drifted.server.close();
  }

  const movedDefault = { ...LEGACY, baseUrl: 'https://moved-default.invalid/v1' };
  const compatible = restarted(dataDir, [movedDefault, alternate], { channels: [channel] });
  try {
    const session = compatible.server.openSession(target);
    assert.equal(session.findInput(REQUEST_ID)?.status, 'blocked');
    assert.deepEqual(compatible.references, []);
    assert.equal(compatible.protocol.calls, 0);
    const configured = session.configure({}, { branchId: session.configuration().branchId });
    assert.equal(configured.values.conversations?.main?.model, 'prov/text');

    assert.equal(session.recover(), true);
    assert.deepEqual(await (await session.submit(REQUEST_ID, CONTENT)).wait(), { status: 'completed', output: 'hello' });
    assert.deepEqual(compatible.references, [alternate.auth.credentialRef]);
    assert.equal(compatible.protocol.calls, 1);
    assert.equal(compatible.protocol.requests[0].provider.id, alternate.id);
    assert.equal(compatible.protocol.requests[0].provider.baseUrl, alternate.baseUrl);
    assert.equal(compatible.protocol.requests[0].payload.model, 'alternate-wire');
    assert.equal(compatible.protocol.requests[0].secret, 'rotated-secret');
  } finally {
    await compatible.server.close();
  }
});

for (const saved of [false, true]) {
  test(`cold recovery ${saved ? 'adopts a saved summary despite its route drift' : 'checks summary route before retrying a failed attempt'}`, async t => {
    const provider = { ...LEGACY, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };
    const moved = { ...provider, baseUrl: 'https://moved.invalid/v1' };
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.' });
    const target = { channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL };
    const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
    let warmCalls = 0;
    let image: string | undefined;
    let warm!: Session;
    const protocol: ProviderProtocol = {
      async *stream() {
        warmCalls += 1;
        if (warmCalls === 2 && !saved) throw new ModelError('transport', true);
        yield { type: 'result', stop: 'stop', text: warmCalls === 1 ? 'a'.repeat(12_000) : warmCalls === 2 ? summary : 'done' };
      },
    };
    const capture = () => {
      if (warmCalls !== 2 || image !== undefined) return;
      const records = warm.journal.records;
      const [position] = unfinishedCompactions(records, 'overflow');
      if (position === undefined) return;
      const first = records.get(`attempt:${position.summary}:1`);
      if (!isJsonObject(first) || first.status !== (saved ? 'succeeded' : 'failed')) return;
      if (saved) {
        // Give only the saved summary a stale route. Its replacement still uses
        // the original answer's live binding.
        warm.journal.append([{ id: `request:${position.summary}`, value: {
          ...position.summaryRequest, modelBindingHash: modelBindingHash('prov/text', moved, moved.models[0]),
        } }]);
      } else {
        assert.deepEqual(first.error, { code: 'transport' });
        assert.equal(records.has(`attempt:${position.summary}:2`), false);
      }
      image = crashImage(t, warm);
    };
    const server = assemble(volume(t), [provider], {
      channels: [channel], protocol,
      authorize: () => { if (saved) capture(); return true; },
      resolveCredential: () => { if (!saved) capture(); return 'original'; },
    });
    const question = 'u'.repeat(6000);
    try {
      warm = server.createSession(target) as Session;
      assert.equal((await (await warm.submit('history', 'q1')).wait()).status, 'completed');
      await (await warm.submit('overflow', question)).wait();
      assert.ok(image, 'captured the durable summary before adoption or attempt two');
    } finally {
      await server.close();
    }
    const cold = restarted(image, [saved ? provider : moved], { channels: [channel] });
    try {
      const session = cold.server.openSession(target);
      assert.equal(session.view().implementation?.compatible, true);
      assert.deepEqual(cold.references, []);
      assert.equal(cold.protocol.calls, 0);
      if (!saved) {
        assert.throws(() => session.recover(), incompatible);
        assert.deepEqual(cold.references, []);
        assert.equal(cold.protocol.calls, 0);
      } else {
        assert.equal(session.recover(), true);
        assert.deepEqual(await (await session.submit('overflow', question)).wait(), { status: 'completed', output: 'hello' });
        assert.deepEqual(cold.references, [provider.auth.credentialRef]);
        assert.equal(cold.protocol.calls, 1, 'only the replacement sends');
      }
    } finally {
      await cold.server.close();
    }
  });
}

function toolResult(name: string, args: object): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: name, name, arguments: JSON.stringify(args) }] };
}

test('cold parent recovers its admitted wait despite drift in a lost ordinary child round', async t => {
  const childProvider = { ...LEGACY, id: 'child', auth: { ...LEGACY.auth, credentialRef: 'child-key' } };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.',
    delegation: {
      maxGeneration: 1, maxChildren: 2,
      targets: {
        helper: { model: 'child/text', instructions: 'Help.', end: { type: 'object' } },
        finished: { model: 'child/text', instructions: 'Finish immediately.', end: { type: 'object' } },
      },
    },
  });
  const target = { channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL };
  let parentCalls = 0;
  let childSent = false;
  const hold = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = {
    async *stream(request) {
      if (request.provider.id === childProvider.id) {
        if (!request.payload.messages[0]?.content.includes('Finish immediately.')) {
          childSent = true;
          await hold.promise;
        }
        yield toolResult('end', {});
        return;
      }
      parentCalls += 1;
      if (parentCalls === 1) {
        yield toolResult('conversation_create', { key: 'child', target: 'helper', material: 'help' });
        return;
      }
      if (parentCalls === 2) {
        yield toolResult('conversation_create', { key: 'finished', target: 'finished', material: 'finish' });
        return;
      }
      const receipt = request.payload.messages.find(message => message.role === 'tool');
      assert.ok(receipt);
      const { conversationId } = JSON.parse(receipt.content);
      yield toolResult('conversation_observe', { conversationIds: [conversationId], wait: true });
    },
  };
  const warm = assemble(volume(t), [LEGACY, childProvider], { channels: [channel], protocol });
  let image: string;
  try {
    const session = warm.createSession(target) as Session;
    await session.submit(REQUEST_ID, CONTENT);
    const waiting = () => [...session.journal.records].some(([id, record]) => id.startsWith('call:')
      && isJsonObject(record) && record.name === 'conversation_observe' && record.status === 'running'
      && isJsonObject(record.prepared) && record.dispatchStarted !== false);
    const ready = () => childSent && waiting() && [...session.delegation!.children.values()].some(child =>
      child.record.delegationKey === 'finished' && child.record.status === 'completed');
    const until = Date.now() + 5000;
    while (!ready() && Date.now() < until) await delay(5);
    assert.ok(ready(), 'captured the pending child, its completed sibling and the parent’s durable wait');
    image = crashImage(t, session);
  } finally {
    hold.resolve();
    await warm.close();
  }

  const moved = { ...childProvider, baseUrl: 'https://moved-child.invalid/v1' };
  const cold = restarted(image, [LEGACY, moved], { channels: [channel] });
  try {
    const session = cold.server.openSession(target) as Session;
    assert.equal(session.view().implementation?.compatible, true);
    assert.deepEqual(cold.references, []);
    assert.equal(cold.protocol.calls, 0);

    assert.equal(session.recover(), true);
    assert.deepEqual(await (await session.submit(REQUEST_ID, CONTENT)).wait(), { status: 'completed', output: 'hello' });
    const children = new Map([...session.delegation!.children.values()].map(child => [child.record.delegationKey, child.record]));
    assert.equal(children.get('child')?.status, 'failed');
    assert.equal(children.get('child')?.code, 'result-unknown');
    assert.equal(children.get('finished')?.status, 'completed');
    assert.deepEqual(cold.references, [LEGACY.auth.credentialRef]);
    assert.equal(cold.protocol.calls, 1);
  } finally {
    await cold.server.close();
  }
});
