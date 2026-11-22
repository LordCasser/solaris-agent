import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Provider } from '../src/definitions/provider.js';
import type { AgentServerOptions } from '../src/server/agentServer.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const LEGACY = {
  id: PROVIDER.id,
  models: PROVIDER.models,
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'x-api-key', credentialRef: 'gateway-key' },
} satisfies Provider;
const GATEWAY = {
  id: LEGACY.id,
  models: LEGACY.models,
  endpoint: {
    url: `${LEGACY.baseUrl}/chat/completions`,
    query: { 'api-version': 'one', locale: 'zh' },
    headers: { 'X-Tenant': 'alpha', 'X-Region': 'west' },
  },
  auth: { ...LEGACY.auth, header: 'Api-Key' },
} satisfies Provider;

const GENERATION = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
// Captured from the descriptor for GENERATION before gateway fields were introduced.
const LEGACY_HASH = '28a471c6d5346e379220fa65c79d6a5baf182ddce5a62032f6148a106e4d0354';

function volume(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-gateway-binding-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function assemble(dataDir: string, provider: Provider, options: Partial<AgentServerOptions> = {}) {
  return createAgentServer({
    dataDir,
    channels: [GENERATION],
    providers: [provider],
    authorize: () => true,
    resolveCredential: () => 'unused',
    protocol: new FakeProtocol(),
    ...options,
  });
}

test('legacy fingerprints survive empty and default declarations; each gateway option activates the binding', async t => {
  const dataDir = volume(t);
  const target = { channel: GENERATION.name, sessionId: randomUUID(), principal: PRINCIPAL };
  const original = assemble(dataDir, LEGACY);
  try {
    assert.equal(original.createSession(target).view().implementation?.boundHash, LEGACY_HASH);
  } finally {
    await original.close();
  }
  const variants: [string, Provider, boolean][] = [
    ['empty endpoint', { ...LEGACY, endpoint: {} }, true],
    ['empty maps and explicit defaults', {
      ...LEGACY,
      endpoint: { query: {}, headers: {} },
      type: 'chat-completions',
      outputLimitField: 'max_completion_tokens',
      auth: { ...LEGACY.auth, header: 'X-API-Key' },
    }, true],
    ['legacy base URL alone', { ...LEGACY, baseUrl: 'https://other.invalid/v1' }, true],
    ['exact URL alone', { id: LEGACY.id, models: LEGACY.models, auth: LEGACY.auth, endpoint: { url: GATEWAY.endpoint.url } }, false],
    ['query alone', { ...LEGACY, endpoint: { query: GATEWAY.endpoint.query } }, false],
    ['static headers alone', { ...LEGACY, endpoint: { headers: GATEWAY.endpoint.headers } }, false],
    ['custom auth header alone', { ...LEGACY, auth: GATEWAY.auth }, false],
  ];
  for (const [name, provider, compatible] of variants) {
    await t.test(name, async () => {
      const server = assemble(dataDir, provider);
      try {
        const implementation = server.openSession(target).view().implementation;
        assert.equal(implementation?.boundHash, LEGACY_HASH);
        assert.equal(implementation?.compatible, compatible);
        assert.equal(implementation?.availableHash === LEGACY_HASH, compatible);
      } finally {
        await server.close();
      }
    });
  }
});

test('cold recover blocks static gateway drift and dispatches with a rotated credential under an equivalent binding', async t => {
  const dataDir = volume(t);
  const target = { channel: GENERATION.name, sessionId: randomUUID(), principal: PRINCIPAL };
  const firstProtocol = new FakeProtocol();
  const decision: { execute: true | null } = { execute: true };
  const original = assemble(dataDir, GATEWAY, {
    protocol: firstProtocol,
    authorize: access => access.action === 'execute' ? decision.execute : true,
    resolveCredential: () => {
      // The real dispatch gate retains a recoverable frozen request on an unknown decision.
      decision.execute = null;
      return 'old-secret';
    },
  });
  const requestId = 'first';
  const content = 'Say hello.';
  try {
    const session = original.createSession(target);
    const submission = await session.submit(requestId, content);
    assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
    assert.equal(firstProtocol.calls, 0);
  } finally {
    await original.close();
  }

  const drift: [string, Provider][] = [
    ['exact URL', { ...GATEWAY, endpoint: { ...GATEWAY.endpoint, url: `${GATEWAY.endpoint.url}/v2` } }],
    ['base URL selection', { ...GATEWAY, baseUrl: LEGACY.baseUrl, endpoint: { query: GATEWAY.endpoint.query, headers: GATEWAY.endpoint.headers } }],
    ['query value', { ...GATEWAY, endpoint: { ...GATEWAY.endpoint, query: { ...GATEWAY.endpoint.query, locale: 'en' } } }],
    ['static header value', { ...GATEWAY, endpoint: { ...GATEWAY.endpoint, headers: { ...GATEWAY.endpoint.headers, 'X-Tenant': 'beta' } } }],
    ['credential reference', { ...GATEWAY, auth: { ...GATEWAY.auth, credentialRef: 'other-key' } }],
    ['custom auth header', { ...GATEWAY, auth: { ...GATEWAY.auth, header: 'X-Gateway-Key' } }],
    ['auth scheme', { ...GATEWAY, auth: { scheme: 'bearer', credentialRef: GATEWAY.auth.credentialRef } }],
    ['output limit field', { ...GATEWAY, outputLimitField: 'max_tokens' }],
  ];
  for (const [name, provider] of drift) {
    await t.test(name, async () => {
      const protocol = new FakeProtocol();
      const server = assemble(dataDir, provider, { protocol });
      try {
        const session = server.openSession(target);
        assert.equal(session.findInput(requestId)?.status, 'blocked');
        assert.equal(protocol.calls, 0);
        assert.throws(() => session.recover(), error => (
          error instanceof ServiceError && error.code === 'implementation-incompatible' && error.status === 409
        ));
        assert.equal(session.view().implementation?.compatible, false);
        assert.equal(protocol.calls, 0);
      } finally {
        await server.close();
      }
    });
  }

  const protocol = new FakeProtocol({ text: 'hello' });
  const rotated = assemble(dataDir, {
    ...GATEWAY,
    type: 'chat-completions',
    outputLimitField: 'max_completion_tokens',
    endpoint: {
      url: GATEWAY.endpoint.url,
      query: { locale: 'zh', 'api-version': 'one' },
      headers: { 'x-region': 'west', 'x-tenant': 'alpha' },
    },
    auth: { ...GATEWAY.auth, header: 'api-key' },
  }, {
    protocol,
    resolveCredential: (principal, credentialRef) => {
      assert.deepEqual(principal, PRINCIPAL);
      assert.equal(credentialRef, GATEWAY.auth.credentialRef);
      return 'rotated-secret';
    },
  });
  try {
    const session = rotated.openSession(target);
    assert.equal(session.view().implementation?.compatible, true);
    assert.equal(protocol.calls, 0);
    assert.equal(session.recover(), true);
    const submission = await session.submit(requestId, content);
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'hello' });
    assert.equal(protocol.calls, 1);
    assert.equal(protocol.requests[0].secret, 'rotated-secret');
    assert.equal(protocol.requests[0].provider.endpoint?.url, GATEWAY.endpoint.url);
  } finally {
    await rotated.close();
  }
});

test('named configurations and delegation targets bind their own gateway', async t => {
  const dataDir = volume(t);
  const gateway = { ...GATEWAY, id: 'gateway' };
  const main = { model: 'prov/text', instructions: 'Answer.' };
  const lookup = { model: 'gateway/text', instructions: 'Look up.', end: { type: 'object' } };
  const configured = { version: '1', execute: { configurations: { main, lookup } }, initial: () => ({}), advance: () => {} };
  const channels = [
    defineWorkflowChannel({ name: 'flow', ...configured }),
    defineLoopChannel({ name: 'tick', intervalMs: 3_600_000, ...configured }),
    defineInteractiveChannel({ name: 'chat', version: '1', ...main, delegation: {
      maxGeneration: 1, maxChildren: 1, targets: { lookup },
    } }),
    defineInteractiveChannel({ name: 'gateway-main', version: '1', model: lookup.model, instructions: 'Chat.' }),
    GENERATION,
  ];
  const targets = channels.map(({ name }) => ({ channel: name, sessionId: randomUUID(), principal: PRINCIPAL }));
  const original = assemble(dataDir, LEGACY, { channels, providers: [LEGACY, gateway] });
  try {
    for (const target of targets) original.createSession(target);
  } finally {
    await original.close();
  }
  const changed = { ...gateway, endpoint: { ...gateway.endpoint, query: { ...gateway.endpoint.query, locale: 'en' } } };
  const restarted = assemble(dataDir, LEGACY, { channels, providers: [LEGACY, changed] });
  try {
    for (const target of targets) {
      const implementation = restarted.openSession(target).view().implementation;
      assert.equal(implementation?.compatible, target.channel === GENERATION.name, target.channel);
    }
  } finally {
    await restarted.close();
  }
});
