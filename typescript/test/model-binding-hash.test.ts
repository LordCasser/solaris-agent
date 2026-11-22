import assert from 'node:assert/strict';
import test from 'node:test';
import { buildRequest } from '../src/core/model/request.js';
import { frozenBinding } from '../src/core/model/selection.js';
import { modelBindingHash } from '../src/definitions/provider.js';
import { ServiceError } from '../src/index.js';
import type { Provider, ProviderModel } from '../src/definitions/provider.js';

const entry: ProviderModel = { id: 'org/text', contextTokens: 8192, maxOutputTokens: 512 };
const model = 'gateway/org/text';
const provider = {
  id: 'gateway',
  baseUrl: 'https://gateway.example.test/v1',
  auth: { scheme: 'x-api-key', credentialRef: 'gateway-key' },
  models: [entry],
} satisfies Provider;

test('a frozen request certifies its selected provider while a legacy record requires the original provider', () => {
  const carrier = { ...provider, id: 'carrier' };
  const binding = { provider, entry };
  const host = { bindingFor: (key: string) => key === model ? binding : undefined, presetFor: () => undefined };
  const { record } = buildRequest({ model, sampling: {} }, binding, [{ role: 'user', content: 'go' }], {
    origin: 'interactive-turn', purpose: 'answer', owner: { submissionId: 'input' },
  });
  const incompatible = (error: unknown): boolean => error instanceof ServiceError && error.code === 'implementation-incompatible';
  assert.equal(frozenBinding(host, record, carrier), binding);
  assert.throws(() => frozenBinding(host, { ...record, wireModel: 'different-wire' }, carrier), incompatible);

  delete record.modelBindingHash;
  assert.equal(frozenBinding(host, record, provider), binding);
  assert.throws(() => frozenBinding(host, record, carrier), incompatible);
});

test('model binding normalizes explicit defaults and empty endpoint maps', () => {
  const explicitEntry = { ...entry, wireModelId: entry.id };
  const explicit: Provider = {
    ...provider,
    type: 'chat-completions',
    endpoint: { query: {}, headers: {} },
    auth: { ...provider.auth, header: 'X-API-Key' },
    outputLimitField: 'max_completion_tokens',
    models: [explicitEntry],
  };
  const hash = modelBindingHash(model, provider, entry);
  assert.match(hash, /^[0-9a-f]{64}$/);
  assert.equal(modelBindingHash(model, explicit, explicitEntry), hash);
});

test('model binding ignores declaration order and header name case', () => {
  const first: Provider = {
    ...provider,
    auth: { ...provider.auth, header: 'Tenant-Key' },
    endpoint: { query: { api: 'one', version: 'two' }, headers: { 'X-Region': 'west', 'X-Tenant': 'blue' } },
  };
  const second: Provider = {
    ...provider,
    endpoint: { headers: { 'x-tenant': 'blue', 'x-region': 'west' }, query: { version: 'two', api: 'one' } },
    auth: { ...provider.auth, header: 'tenant-key' },
  };
  assert.equal(modelBindingHash(model, first, entry), modelBindingHash(model, second, entry));
});

test('legacy base URL bindings track the original address, address mode and credential reference', () => {
  const hash = modelBindingHash(model, provider, entry);
  const changes = {
    baseUrl: { ...provider, baseUrl: 'https://other.example.test/v1' },
    originalUrlSpelling: { ...provider, baseUrl: `${provider.baseUrl}/` },
    addressMode: { ...provider, baseUrl: undefined, endpoint: { url: provider.baseUrl } },
    credentialRef: { ...provider, auth: { ...provider.auth, credentialRef: 'new-reference' } },
  } satisfies Record<string, Provider>;
  for (const [field, changed] of Object.entries(changes)) {
    assert.notEqual(modelBindingHash(model, changed, entry), hash, field);
  }
});

test('model binding tracks values and effective gateway settings', () => {
  const configured = {
    ...provider,
    endpoint: { query: { api: 'one' }, headers: { 'X-Tenant': 'blue' } },
  } satisfies Provider;
  const hash = modelBindingHash(model, configured, entry);
  const changes = {
    queryKey: { ...configured, endpoint: { ...configured.endpoint, query: { Api: 'one' } } },
    queryValue: { ...configured, endpoint: { ...configured.endpoint, query: { api: 'two' } } },
    headerValue: { ...configured, endpoint: { ...configured.endpoint, headers: { 'X-Tenant': 'Blue' } } },
    authScheme: { ...configured, auth: { ...configured.auth, scheme: 'bearer' } },
    authHeader: { ...configured, auth: { ...configured.auth, header: 'Tenant-Key' } },
    outputLimitField: { ...configured, outputLimitField: 'max_tokens' },
  } satisfies Record<string, Provider>;
  for (const [field, changed] of Object.entries(changes)) {
    assert.notEqual(modelBindingHash(model, changed, entry), hash, field);
  }
});

test('model binding tracks the complete key and the selected entry only', () => {
  const other = { ...entry, id: 'another' };
  const original = { ...provider, models: [entry, other] };
  const hash = modelBindingHash(model, original, entry);
  assert.notEqual(modelBindingHash('gateway/org/Text', original, entry), hash);

  const changes = {
    wireModelId: { ...entry, wireModelId: 'new-wire' },
    contextTokens: { ...entry, contextTokens: 4096 },
    maxOutputTokens: { ...entry, maxOutputTokens: 256 },
    streamByteLimit: { ...entry, streamByteLimit: 1024 },
  };
  for (const [field, changed] of Object.entries(changes)) {
    assert.notEqual(modelBindingHash(model, { ...original, models: [changed, other] }, changed), hash, field);
  }

  const updatedOther = { ...other, contextTokens: 4096, wireModelId: 'different-wire' };
  assert.equal(modelBindingHash(model, { ...provider, models: [updatedOther, entry] }, entry), hash);
});
