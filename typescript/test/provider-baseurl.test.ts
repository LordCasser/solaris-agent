/** A8a: provider baseUrl is a declaration-time contract.

    An illegal `baseUrl` must be refused while the deployment declarations are
    assembled, as a structured `ServiceError('invalid-provider-url')` (the same
    code and stage as Python `_http_url` and Rust `http_url`). It must never
    escape later as a bare `TypeError` from the protocol layer, and the refusal
    must happen before any filesystem or model work. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { validateProvider } from '../src/definitions/provider.js';
import { createAgentServer, defineGenerationChannel, ModelError, ServiceError } from '../src/index.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelRequest } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FakeProtocol, makeServer, PRINCIPAL } from './fakes.js';

/** One host-authored provider declaration with an arbitrary `baseUrl`. */
function declaration(baseUrl: unknown): Record<string, unknown> {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
  };
}

/** Refuse one declaration and return the structured error it raised. */
function refused(baseUrl: unknown): ServiceError {
  try {
    validateProvider(declaration(baseUrl));
  } catch (error) {
    assert.ok(error instanceof ServiceError, `expected a ServiceError for ${String(baseUrl)}, got ${String(error)}`);
    assert.equal(error.code, 'invalid-provider-url', String(baseUrl));
    assert.equal(error.status, 400, String(baseUrl));
    return error;
  }
  assert.fail(`the declaration must be refused for ${String(baseUrl)}`);
}

const VALID_BASE_URLS = ['https://api.example.test/v1', 'http://127.0.0.1:8080/v1', 'https://api.example.test/v1/'];

test('http and https base URLs are admitted and kept verbatim', () => {
  for (const baseUrl of VALID_BASE_URLS) {
    const provider = validateProvider(declaration(baseUrl)) as Provider;
    assert.equal(provider.baseUrl, baseUrl);
    assert.equal(provider.id, 'prov');
  }
});

test('a non-http scheme, an empty string and an unparseable URL are refused with one code', () => {
  const rejected = [
    'ftp://h.example.test/v1',
    'file:///tmp/v1',
    'javascript:alert(1)',
    'data:text/plain,v1',
    '',
    'not a url',
    '://x',
    '//host.example.test/v1',
    'example.test/v1',
    'https://',
    'https://:8443/v1',
  ];
  for (const baseUrl of rejected) refused(baseUrl);
  // A missing or non-string baseUrl is the same configuration defect, not a type accident.
  for (const baseUrl of [undefined, null, 42, {}, ['http://h.example.test/v1']]) refused(baseUrl);
});

test('userinfo, query and fragment on the declared base URL are refused', () => {
  for (const baseUrl of ['https://user@example.test/v1', 'https://u:***@example.test/v1', 'https://example.test/v1?key=1', 'https://example.test/v1#frag']) {
    refused(baseUrl);
  }
});

test('an out-of-range port is unparseable and refused with the same code', () => {
  for (const baseUrl of ['https://example.test:65536/v1', 'https://example.test:99999/v1']) refused(baseUrl);
});

/** A C0 control or space is refused wherever it sits in the declared address.

    WHATWG parsing hides the defect: it strips a leading/trailing tab, newline or space
    and percent-encodes the rest, so `"http://example.test/v1 "` or
    `"https://example.test:8080\u001f"` *look* valid at declaration time. The protocol
    resolves `chat/completions` against the **raw** declaration, so a character the
    parser retained there (`http://h\u001f`, `http://h `) throws a bare `TypeError`
    before the first send. Refusing the whole class keeps the declared address equal to
    the address actually used. */
test('a C0 control or space in the base URL is refused instead of escaping as a bare TypeError', () => {
  const polluted = [
    'http://example.test/v1 ',
    'http://example.test/v1\u0000',
    'https://example.test:8080\u001f',
    'http://example.test\u001f',
    ' http://example.test/v1',
    'http://exam\u0001ple.test/v1',
    'https://example.test/v1\u0009',
    'https://example.test/v1\u000a',
  ];
  for (const baseUrl of polluted) {
    const error = refused(baseUrl);
    assert.ok(!(error instanceof TypeError), `a bare TypeError escaped for ${JSON.stringify(baseUrl)}`);
  }
});

/** The contract the refusal exists to guarantee: admission implies composition is total.

    The protocol resolves `chat/completions` against the raw `baseUrl` outside its
    `try`, so every admitted declaration must compose there without throwing, and must
    keep the declared path: an admitted address is used exactly as declared. */
test('every admitted base URL composes to the request URL without throwing', () => {
  const admitted = [
    'https://api.example.test/v1',
    'http://127.0.0.1:8080/v1',
    'https://[::1]:8080/v1',
    'https://api.example.test/v1/',
    'https://api.example.test',
    'http://example.test/v1//',
    'HTTPS://EXAMPLE.TEST/V1',
    'https://xn--e1afmkfd.xn--p1ai/v1',
    'https://example.test/v1%20',
    'https://example.test/v1%2F',
    'https://example.test/v1;p',
    'https://example.test:65535/v1',
  ];
  for (const baseUrl of admitted) {
    const provider = validateProvider(declaration(baseUrl)) as Provider;
    assert.ok(provider.baseUrl);
    const declared = new URL(provider.baseUrl);
    let requestUrl: URL;
    try {
      requestUrl = new URL('chat/completions', provider.baseUrl.replace(/\/?$/, '/'));
    } catch (error) {
      assert.fail(`${JSON.stringify(baseUrl)} admitted but threw ${String(error)} in the protocol layer`);
    }
    assert.equal(requestUrl.protocol, declared.protocol, baseUrl);
    assert.equal(requestUrl.hostname, declared.hostname, baseUrl);
    assert.equal(requestUrl.pathname, `${declared.pathname.replace(/\/?$/, '/')}chat/completions`, baseUrl);
  }
});

/** The declaration checks run in order, so one bad field decides the reported code.

    Python `_http_url` and Rust `http_url` both run before the auth and model checks;
    a provider whose `baseUrl`, `auth` and `models` are all wrong is reported as the
    address defect, identically in all three languages. */
test('a bad base URL outranks the later declaration checks', () => {
  const candidate = declaration('ftp://example.test/v1');
  candidate.auth = { scheme: 'nope', credentialRef: '' };
  candidate.models = [];
  try {
    validateProvider(candidate);
  } catch (error) {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-provider-url');
    return;
  }
  assert.fail('the declaration must be refused');
});

test('assembly refuses a bad base URL before any filesystem or model work', async t => {
  const dataDir = join(mkdtempSync(join(tmpdir(), 'solaris-baseurl-')), 'data');
  t.after(() => rmSync(join(dataDir, '..'), { recursive: true, force: true }));
  // Any outbound request would trip this stub; assembly must refuse before reaching it.
  let outbound = 0;
  t.mock.method(globalThis, 'fetch', () => {
    outbound += 1;
    return Response.json({ error: { message: 'stub' } }, { status: 400 });
  });
  const protocol = new FakeProtocol({ text: 'answer' });
  assert.ok(!existsSync(dataDir));
  assert.throws(
    () => createAgentServer({
      dataDir,
      channels: [defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.' })],
      providers: [declaration('ftp://example.test/v1') as unknown as Provider],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
    }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-provider-url',
  );
  // The refusal is a declaration fact: no data directory, no session, no dispatch, no socket.
  assert.ok(!existsSync(dataDir));
  assert.equal(protocol.calls, 0);
  assert.equal(outbound, 0);
});

/** Every base URL the declaration admits composes into an absolute request URL. */
test('an admitted base URL reaches the wire as a classified failure, never a bare TypeError', async (t: TestContext) => {
  const seen: string[] = [];
  t.mock.method(globalThis, 'fetch', (input: string | URL | Request) => {
    seen.push(String(input));
    // A 400 keeps the run inside the status table: it proves the URL was built
    // and the request went out, without touching any real provider.
    return Response.json({ error: { message: 'stub' } }, { status: 400 });
  });
  for (const baseUrl of [...VALID_BASE_URLS, 'http://example.test', 'https://example.test/v1//']) {
    const provider = validateProvider(declaration(baseUrl)) as Provider;
    const request: ModelRequest = {
      provider,
      payload: { model: 'text', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 32 },
      secret: 'sk-test',
    };
    seen.length = 0;
    let error: unknown;
    try {
      for await (const event of chatCompletions.stream(request, new AbortController().signal)) void event;
    } catch (caught) {
      error = caught;
    }
    assert.ok(error instanceof ModelError, `expected a ModelError for ${baseUrl}, got ${String(error)}`);
    assert.equal(error.code, 'invalid-request', baseUrl);
    assert.equal(seen.length, 1, baseUrl);
    assert.match(seen[0] as string, /^https?:\/\/[^/].*\/chat\/completions$/, baseUrl);
  }
});

test('a valid provider still assembles and completes a generation input', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-baseurl-ok-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const protocol = new FakeProtocol({ text: 'answer' });
  const server: AgentServer = makeServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
  });
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 1);
});

const GATEWAY_URL = 'https://gateway.example.test/deployments/text%2Fpreview';

function assembleProvider(dataDir: string, provider: Provider, resolveCredential: () => string) {
  return createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.' })],
    providers: [provider],
    authorize: () => true,
    resolveCredential,
  });
}

test('assembly accepts a precise gateway URL and preserves the validated declaration', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-gateway-ok-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const query = { 'api-version': 'v1&preview=1', '地区': '北方😃', empty: '', ['__proto__']: 'literal' };
  const headers = { 'X-Tenant': 'Tenant 01' };
  const auth = { scheme: 'x-api-key', credentialRef: 'key', header: 'Api-Key' } as const;
  const models = [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }];
  const candidate = { id: 'prov', endpoint: { url: GATEWAY_URL, query, headers }, auth, models } satisfies Provider;
  const server = assembleProvider(dataDir, candidate, () => assert.fail('assembly must not resolve a credential'));
  await server.close();

  const checked = validateProvider(candidate);
  assert.deepEqual(checked, candidate);
  query.empty = 'changed';
  headers['X-Tenant'] = 'changed';
  assert.equal(checked.endpoint?.query?.empty, '');
  assert.equal(checked.endpoint?.headers?.['X-Tenant'], 'Tenant 01');
});

test('base URL declarations accept optional gateway maps and retain authentication defaults', () => {
  const legacy = declaration(VALID_BASE_URLS[0]);
  assert.deepEqual(validateProvider(legacy), legacy);
  const xApiKey = { scheme: 'x-api-key', credentialRef: 'key' };
  assert.deepEqual(validateProvider({ ...legacy, auth: xApiKey }).auth, xApiKey);
  const explicit = {
    ...legacy,
    auth: { ...xApiKey, header: 'X-API-Key' },
    endpoint: { query: Object.assign(Object.create(null), { empty: '' }), headers: {} },
  };
  const checked = validateProvider(explicit);
  assert.equal(checked.baseUrl, legacy.baseUrl);
  assert.deepEqual(checked.endpoint, { query: { empty: '' }, headers: {} });
  assert.equal(checked.auth.header, 'X-API-Key');
});

test('assembly rejects invalid gateway declarations before I/O', t => {
  const dataDir = join(mkdtempSync(join(tmpdir(), 'solaris-gateway-invalid-')), 'data');
  t.after(() => rmSync(join(dataDir, '..'), { recursive: true, force: true }));
  const fetch = t.mock.method(globalThis, 'fetch', () => assert.fail('assembly must not send a request'));
  const base = declaration(VALID_BASE_URLS[0]);
  const xApiKey = { scheme: 'x-api-key', credentialRef: 'key' };
  function reject(fields: Record<string, unknown>, code: string): void {
    assert.throws(
      () => assembleProvider(dataDir, { ...base, ...fields } as unknown as Provider, () => assert.fail('assembly must not resolve a credential')),
      { name: 'ServiceError', code, status: 400 },
    );
  }

  reject({ endpoint: { url: GATEWAY_URL } }, 'invalid-provider-url');
  reject({ baseUrl: undefined, endpoint: { query: {} } }, 'invalid-provider-url');
  for (const url of [null, 5, '', 'ftp://gateway.test/path', 'http:/gateway.test/path', 'https://@gateway.test/', `${GATEWAY_URL}?`, `${GATEWAY_URL}#`, `${GATEWAY_URL}%`]) {
    reject({ baseUrl: undefined, endpoint: { url } }, 'invalid-provider-url');
  }

  for (const endpoint of [null, [], new Map(), { path: '/chat' }, { [Symbol('extra')]: 1 }]) {
    reject({ endpoint }, 'invalid-endpoint');
  }
  for (const query of [null, ['value'], new Map(), { '': 'value' }, { key: undefined }, { key: 1 }, { '\uD800': 'key' }, { key: '\uDC00' }]) {
    reject({ endpoint: { query } }, 'invalid-endpoint');
  }
  const accessor = { get key() { return 'value'; } };
  reject({ endpoint: { query: accessor } }, 'invalid-endpoint');
  for (const headers of [null, [], new Date(), { 'X-Tenant': 'a', 'x-tenant': 'b' }, { 'Bad Name': 'value' }, { 'Bad\n': 'value' }]) {
    reject({ endpoint: { headers } }, 'invalid-endpoint');
  }
  for (const value of [false, '', ' a', 'a ', 'a\r\nb', 'a\tb', 'é', '\u007f']) {
    reject({ endpoint: { headers: { 'X-Tenant': value } } }, 'invalid-endpoint');
  }
  const reserved = [
    'authorization', 'x-api-key', 'content-type', 'accept', 'host', 'content-length', 'transfer-encoding',
    'connection', 'proxy-connection', 'proxy-authorization', 'keep-alive', 'te', 'trailer', 'upgrade', 'expect',
  ];
  for (const name of reserved) {
    reject({ endpoint: { headers: { [name.toUpperCase()]: 'value' } } }, 'invalid-endpoint');
    if (name !== 'x-api-key') reject({ auth: { ...xApiKey, header: name.toUpperCase() } }, 'invalid-auth');
  }
  reject({ auth: { ...xApiKey, header: 'Api-Key' }, endpoint: { headers: { 'API-KEY': 'value' } } }, 'invalid-endpoint');

  for (const header of [null, 1, '', 'api key', 'api:key', 'api-key\n', 'café', 'Cookie', 'set-cookie']) {
    reject({ auth: { ...xApiKey, header } }, 'invalid-auth');
  }
  reject({ auth: { scheme: 'bearer', credentialRef: 'key', header: 'Api-Key' } }, 'invalid-auth');
  for (const auth of [null, { ...xApiKey, scheme: 'unknown' }, { ...xApiKey, credentialRef: '' }, { ...xApiKey, extra: true }]) {
    reject({ auth }, 'invalid-auth');
  }

  assert.equal(existsSync(dataDir), false);
  assert.equal(fetch.mock.callCount(), 0);
});
