/** A8-TS2: the baseUrl clause as the root contract writes it.

    `openspec/specs/model-catalog/spec.md`「baseUrl 的可观察取值集合」refuses, at
    declaration time and as `invalid-provider-url`: a non-string; an unparseable
    address; a scheme other than http(s); userinfo, query or fragment **including the
    empty ones**; a missing authority; an out-of-range or non-numeric port; a C0
    character or space; and any RFC 3986 character or escape the parser repairs —
    backslash, U+007F, U+0080–U+009F, no-break space, invalid percent escapes — judged
    on the **raw string**, not on the parser's repaired result.

    The last sentence is what makes the raw string the subject: WHATWG parsing turns
    `https://h/v1?` into host `h` with path `/`, drops the empty userinfo of
    `http://@h/`, promotes the first path segment of `http:/example` into a host, reads
    `\` as a separator, and percent-encodes DEL, the C1 range and no-break space. An
    address admitted through one of those repairs is used in a shape the deployment
    never wrote — and, for `?`/`#`, silently loses the declared path prefix.

    This file only adds cases; `provider-baseurl.test.ts` (A8a) keeps its assertions
    unchanged and stays the home of the assembly-stage and wire-stage checks. */
import assert from 'node:assert/strict';
import test from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { validateProvider } from '../src/definitions/provider.js';
import { ServiceError } from '../src/index.js';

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
    assert.ok(error instanceof ServiceError, `expected a ServiceError for ${JSON.stringify(baseUrl)}, got ${String(error)}`);
    assert.equal(error.code, 'invalid-provider-url', JSON.stringify(baseUrl));
    assert.equal(error.status, 400, JSON.stringify(baseUrl));
    return error;
  }
  assert.fail(`the declaration must be refused for ${JSON.stringify(baseUrl)}`);
}

/** The verdict `validateProvider` gives one address. */
function admitted(baseUrl: unknown): boolean {
  try {
    validateProvider(declaration(baseUrl));
    return true;
  } catch {
    return false;
  }
}

/** The request URL the protocol builds, or the error composition throws. */
function compose(baseUrl: string): string | Error {
  try {
    return String(new URL('chat/completions', baseUrl.replace(/\/?$/, '/')));
  } catch (error) {
    return error as Error;
  }
}

/** Parse one address the way the declaration does, reporting a parse failure. */
function parsed(baseUrl: string): URL | null {
  try {
    return new URL(baseUrl);
  } catch {
    return null;
  }
}

/** A parsed address as the parser repaired it, for legibility. */
function describe(baseUrl: string): string {
  const url = parsed(baseUrl);
  if (!url) return 'unparseable';
  return `host=${url.hostname} path=${url.pathname} user=${JSON.stringify(url.username)} search=${JSON.stringify(url.search)} hash=${JSON.stringify(url.hash)}`;
}

test('an empty query or fragment is refused, though the parser hides it', () => {
  for (const baseUrl of ['https://h/v1?', 'https://h/v1#', 'https://h/v1?#', 'https://h?', 'https://h#', 'https://h/v1?#x']) {
    // The defect is invisible after parsing: `https://h/v1?` parses to host h, path /.
    assert.notEqual(parsed(baseUrl), null, `${baseUrl} parses`);
    refused(baseUrl);
  }
  // A non-empty query or fragment is the same defect: the declared path prefix is not
  // where the request goes either.
  for (const baseUrl of ['https://h/v1?key=1', 'https://h/v1#frag', 'https://h/v1?a#b']) refused(baseUrl);
});

test('userinfo is refused even when both parts are empty', () => {
  for (const baseUrl of ['http://@h/', 'http://@h/v1', 'http://:@h/v1', 'https://user@h/v1', 'https://user:pass@h/v1']) {
    refused(baseUrl);
  }
  // `http://@h/` parses with username and password both `""`, so a check that reads the
  // parsed fields sees an address without userinfo. The authority text still carries it.
  const url = parsed('http://@h/');
  assert.ok(url !== null);
  assert.equal(url.username, '');
  assert.equal(url.password, '');
  assert.equal(url.hostname, 'h');
});

test('a base URL without an authority is refused instead of becoming a host', () => {
  // Every form below makes WHATWG read the first path segment as the host.
  for (const baseUrl of ['http:/example', 'http:h/v1', 'http:///example', 'http:///example/v1', 'http:////h/v1', 'https:///h']) {
    assert.match(describe(baseUrl), /^host=(example|h) /, `${baseUrl} parses to a host it never declared`);
    refused(baseUrl);
  }
  // No authority at all.
  for (const baseUrl of ['https://', '//h/v1', '/v1', 'example.test/v1', 'mailto:a@b']) refused(baseUrl);
});

test('a backslash is refused rather than read as a path separator', () => {
  for (const baseUrl of ['https://h/v1\\evil', 'https://h.example\\evil/v1', 'https://\\evil/v1', 'https://h\\evil/v1', 'https://h\\', 'http:\\\\h\\v1']) {
    refused(baseUrl);
  }
  // `https://\evil/v1` reaches host `evil`, and `https://h/v1\evil` reaches path
  // `/v1/evil`: a machine and a path the deployment never named, with no error raised.
  assert.equal(describe('https://\\evil/v1'), 'host=evil path=/v1 user="" search="" hash=""');
  assert.equal(describe('https://h/v1\\evil'), 'host=h path=/v1/evil user="" search="" hash=""');
});

test('DEL, the C1 range and no-break space are refused although the parser encodes them', () => {
  const polluted = ['\u007f', '\u0080', '\u0085', '\u009f', '\u00a0'];
  for (const character of polluted) {
    for (const baseUrl of [`https://h/v1${character}`, `http://h/${character}v1`, `https://h/v1${character}x`]) {
      // The parser accepts them and percent-encodes the character into the path, so the
      // request would carry a different address than the one declared.
      assert.notEqual(parsed(baseUrl), null, `${JSON.stringify(baseUrl)} parses`);
      assert.match(describe(baseUrl), /path=.*%/, `${JSON.stringify(baseUrl)} -> ${describe(baseUrl)}`);
      refused(baseUrl);
    }
    // In the host the parser has nothing to encode and fails instead; the declaration
    // refuses it with the same code rather than surfacing a parse error.
    refused(`https://h${character}/v1`);
  }
  // The boundary the guard does not cross: U+0021–U+007E stay admissible, and U+00A1
  // upwards (non-ASCII text in a path) is not part of this clause.
  for (const baseUrl of ['https://h/v1!', 'https://h/v1~', 'https://h/v1\u00a1']) {
    assert.equal(admitted(baseUrl), true, `${JSON.stringify(baseUrl)} is admitted`);
  }
});

test('an invalid percent escape is refused instead of reaching the server as text', () => {
  const invalid = ['https://h/v1%', 'https://h/v1%2', 'https://h/v1%zz', 'https://h/v1%2G', 'https://h/v1%G2', 'https://h/v1%20%', 'https://h/v1%a'];
  for (const baseUrl of invalid) {
    assert.notEqual(parsed(baseUrl), null, `${baseUrl} parses: WHATWG leaves the escape as text`);
    refused(baseUrl);
  }
  // In the host the parser refuses the escape where the path would keep it; one code
  // covers both.
  refused('https://h%zz/v1');
  // A complete two-hex-digit escape is what the declaration is allowed to hand over.
  for (const baseUrl of ['https://h/v1%20', 'https://h/v1%2F', 'https://h/v1%af', 'https://h/v1%AF', 'https://h/v1%00x']) {
    assert.equal(admitted(baseUrl), true, `${baseUrl} is admitted`);
  }
});

test('every refused address is one the parser would have repaired, not rejected', () => {
  const repaired = [
    ['https://h/v1?', 'host=h path=/v1 user="" search="" hash=""'],
    ['https://h/v1#', 'host=h path=/v1 user="" search="" hash=""'],
    ['https://h/v1?#', 'host=h path=/v1 user="" search="" hash=""'],
    ['http://@h/', 'host=h path=/ user="" search="" hash=""'],
    ['http://:@h/v1', 'host=h path=/v1 user="" search="" hash=""'],
    ['https://user:pass@h/v1', 'host=h path=/v1 user="user" search="" hash=""'],
    ['http:/example', 'host=example path=/ user="" search="" hash=""'],
    ['http:///example', 'host=example path=/ user="" search="" hash=""'],
    ['https://\\evil/v1', 'host=evil path=/v1 user="" search="" hash=""'],
    ['https://h/v1\\evil', 'host=h path=/v1/evil user="" search="" hash=""'],
    ['https://h/v1\u007f', 'host=h path=/v1%7F user="" search="" hash=""'],
    ['https://h/v1\u00a0', 'host=h path=/v1%C2%A0 user="" search="" hash=""'],
    ['https://h/v1%', 'host=h path=/v1% user="" search="" hash=""'],
  ] as const;
  for (const [baseUrl, shape] of repaired) {
    assert.equal(describe(baseUrl), shape, JSON.stringify(baseUrl));
    refused(baseUrl);
  }
});

test('an admitted base URL is kept verbatim, with no normalization by the declaration', () => {
  const verbatim = [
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
    'https://example.test/v1!$&\'()*+,;=',
    'https://münchen.example/v1',
    'https://example.test/café',
    'https://h/v1@x',
  ];
  for (const baseUrl of verbatim) {
    const provider = validateProvider(declaration(baseUrl)) as Provider;
    // Byte-for-byte: not re-serialized from the parsed URL, not lowercased, not
    // punycoded, not percent-encoded.
    assert.equal(provider.baseUrl, baseUrl);
  }
});

test('an admitted base URL always composes into a request URL', () => {
  // The guarantee the refusal exists for: admission implies composition is total. The
  // protocol builds the request URL outside its `try`, so a value that is admitted and
  // then throws there escapes as a bare TypeError.
  for (const baseUrl of [
    'https://api.example.test/v1',
    'http://127.0.0.1:8080/v1',
    'https://[::1]:8080/v1',
    'https://api.example.test',
    'http://example.test/v1//',
    'HTTPS://EXAMPLE.TEST/V1',
    'https://example.test/v1%20',
    'https://example.test/v1%2F',
    'https://example.test/v1;p',
    'https://example.test:65535/v1',
    'https://münchen.example/v1',
    'https://h/v1@x',
  ]) {
    const composed = compose(baseUrl);
    assert.ok(!(composed instanceof Error), `${baseUrl} admitted but threw ${String(composed)}`);
    assert.match(composed, /^https?:\/\/[^/]+\/.*chat\/completions$/, baseUrl);
  }
});

test('no address the declaration admits throws in the protocol layer', () => {
  // Mutation corpus: every Latin-1 code point and a set of structural characters
  // inserted at four positions of a legal address, plus the query/fragment/userinfo/port
  // suffixes and escapes that used to be repaired. Anything admitted must compose.
  const bases = ['https://h.example/v1', 'http://h/', 'https://h:8080/v1'];
  const characters: string[] = [];
  for (let code = 0; code <= 0xff; code += 1) characters.push(String.fromCharCode(code));
  for (const character of ['\u2028', '\u2029', '\ufeff', '\ufffd', '\u00ad', '\u200b', '\u3000', '%', '&', '@', ':', '?', '#', '\\', '/', '[', ']']) {
    characters.push(character);
  }
  const corpus: string[] = [];
  for (const base of bases) {
    for (const character of characters) {
      corpus.push(`${base}${character}`, `${character}${base}`, base.slice(0, 8) + character + base.slice(8), base.slice(0, 4) + character + base.slice(4));
    }
    for (const suffix of ['?', '#', '?#', '?a', '#a', '@', ':@', '%', '%2', '%zz', '%2g', ':65536', ':abc', ':/', '//']) {
      corpus.push(`${base}${suffix}`, `${base.replace('h', 'u:p@h')}${suffix}`);
    }
  }
  let accepted = 0;
  for (const baseUrl of corpus) {
    if (!admitted(baseUrl)) continue;
    accepted += 1;
    const composed = compose(baseUrl);
    assert.ok(!(composed instanceof Error), `${JSON.stringify(baseUrl)} admitted but threw ${String(composed)}`);
  }
  // A run that admitted nothing would pass vacuously.
  assert.ok(accepted > 1000, `corpus admitted only ${accepted} addresses`);
});