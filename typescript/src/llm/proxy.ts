/** Optional proxy configuration, fail-fast validation, unified `noProxy` matching, and per-request `env` resolution. */
import { isIP } from 'node:net';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

export type CustomProxyConfig = {
  readonly url?: string;
  readonly http?: string;
  readonly https?: string;
  readonly noProxy?: readonly string[];
};

export type ProxyConfig =
  | 'none'
  | 'env'
  | string
  | { readonly mode: 'none' }
  | { readonly mode: 'env' }
  | ({ readonly mode?: 'custom' } & CustomProxyConfig);

export type DefaultProtocolOptions = {
  readonly proxy?: ProxyConfig;
};

export type ParsedProxyUrl = {
  readonly protocol: 'http:' | 'https:';
  /** Bare hostname or IP literal (without `[...]` brackets around IPv6) for `node:http`/`node:https`/`node:tls`. */
  readonly hostname: string;
  readonly port: number;
  /** Optional `Basic <base64>` header value when username or password is present (including username-only `user@`). */
  readonly authHeader?: string;
};

export type NoProxyRule =
  | { readonly kind: 'wildcard' }
  | { readonly kind: 'cidr'; readonly version: 4 | 6; readonly network: bigint; readonly mask: bigint }
  | { readonly kind: 'ip'; readonly version: 4 | 6; readonly value: bigint; readonly port?: number }
  | { readonly kind: 'domain'; readonly domain: string; readonly port?: number };

export type NormalizedProxyConfig =
  | { readonly mode: 'none' }
  | { readonly mode: 'env' }
  | {
      readonly mode: 'custom';
      readonly http?: ParsedProxyUrl;
      readonly https?: ParsedProxyUrl;
      readonly noProxy: readonly NoProxyRule[];
    };

export type ResolvedRequestProxy =
  | { readonly kind: 'direct' }
  | { readonly kind: 'proxy'; readonly proxy: ParsedProxyUrl };

const CUSTOM_PROXY_KEYS: ReadonlySet<string> = new Set(['mode', 'url', 'http', 'https', 'noProxy']);
const PROTOCOL_OPTION_KEYS: ReadonlySet<string> = new Set(['proxy']);

function invalidProxy(): ServiceError {
  return new ServiceError('invalid-proxy', 400);
}

function trimAsciiWhitespace(value: string): string {
  let start = 0;
  let end = value.length;
  while (start < end && isAsciiWhitespace(value.charCodeAt(start))) start += 1;
  while (end > start && isAsciiWhitespace(value.charCodeAt(end - 1))) end -= 1;
  return value.slice(start, end);
}

function isAsciiWhitespace(code: number): boolean {
  return code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d || code === 0x0b || code === 0x0c;
}

function hasControlOrWhitespace(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const c = value.charCodeAt(i);
    if (c <= 0x20 || c === 0x7f) return true;
  }
  return /\s/.test(value);
}

function parseStrictPort(raw: string): number | null {
  if (!/^[0-9]+$/.test(raw)) return null;
  if (raw.length > 5) return null;
  const port = Number(raw);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) return null;
  return port;
}

export function stripIpv6Brackets(hostname: string): string {
  if (hostname.startsWith('[') && hostname.endsWith(']')) {
    return hostname.slice(1, -1);
  }
  return hostname;
}

export function parseIpv4(raw: string): bigint | null {
  const parts = raw.split('.');
  if (parts.length !== 4) return null;
  let value = 0n;
  for (const part of parts) {
    if (!/^(?:0|[1-9][0-9]{0,2})$/.test(part)) return null;
    const octet = Number(part);
    if (octet > 255) return null;
    value = (value << 8n) | BigInt(octet);
  }
  return value;
}

export function parseIpv6(raw: string): bigint | null {
  if (raw.includes('%') || isIP(raw) !== 6) return null;
  let normalized = raw.toLowerCase();
  const lastColon = normalized.lastIndexOf(':');
  if (lastColon !== -1 && normalized.slice(lastColon + 1).includes('.')) {
    const v4 = parseIpv4(normalized.slice(lastColon + 1));
    if (v4 === null) return null;
    const hi = Number((v4 >> 16n) & 0xffffn).toString(16);
    const lo = Number(v4 & 0xffffn).toString(16);
    normalized = `${normalized.slice(0, lastColon)}:${hi}:${lo}`;
  }
  const halves = normalized.split('::');
  if (halves.length > 2) return null;
  let groups: string[];
  if (halves.length === 1) {
    groups = halves[0]!.split(':');
    if (groups.length !== 8) return null;
  } else {
    const left = halves[0] === '' ? [] : halves[0]!.split(':');
    const right = halves[1] === '' ? [] : halves[1]!.split(':');
    const missing = 8 - left.length - right.length;
    if (missing < 1) return null;
    groups = [...left, ...Array<string>(missing).fill('0'), ...right];
  }
  let value = 0n;
  for (const group of groups) {
    if (!/^[0-9a-f]{1,4}$/.test(group)) return null;
    value = (value << 16n) | BigInt(Number.parseInt(group, 16));
  }
  return value;
}

function cidrMask(prefixLen: number, totalBits: number): bigint {
  if (prefixLen === 0) return 0n;
  const allOnes = (1n << BigInt(totalBits)) - 1n;
  return (allOnes << BigInt(totalBits - prefixLen)) & allOnes;
}

function decodeStrictUserinfoComponent(raw: string): string | null {
  for (let i = 0; i < raw.length; i += 1) {
    if (raw.charCodeAt(i) === 0x25 /* '%' */) {
      const hex = raw.slice(i + 1, i + 3);
      if (!/^[0-9A-Fa-f]{2}$/.test(hex)) return null;
      i += 2;
    }
  }
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

/** Strictly parse and validate an `http://` or `https://` proxy URL (throws `null` on invalid input so callers
 *  choose `400 invalid-proxy` at construction or fail-closed `Error` at `env` request time without leaking secrets). */
export function parseProxyUrlOrNull(raw: string): ParsedProxyUrl | null {
  if (typeof raw !== 'string' || raw.length === 0) return null;
  if (hasControlOrWhitespace(raw)) return null;
  if (raw.includes('?') || raw.includes('#') || raw.includes('\\')) return null;

  const schemeMatch = /^(https?):\/\//i.exec(raw);
  if (schemeMatch === null) return null;
  const afterScheme = raw.slice(schemeMatch[0].length);
  const firstSlash = afterScheme.indexOf('/');
  let rawAuthority: string;
  if (firstSlash !== -1) {
    const rawPath = afterScheme.slice(firstSlash);
    if (rawPath !== '/') return null;
    rawAuthority = afterScheme.slice(0, firstSlash);
  } else {
    rawAuthority = afterScheme;
  }
  if (rawAuthority.length === 0) return null;

  const firstAt = rawAuthority.indexOf('@');
  const lastAt = rawAuthority.lastIndexOf('@');
  if (firstAt !== lastAt) return null;

  let authHeader: string | undefined;
  let rawHostPort: string;
  if (firstAt !== -1) {
    const rawUserinfo = rawAuthority.slice(0, firstAt);
    rawHostPort = rawAuthority.slice(firstAt + 1);
    const colonIdx = rawUserinfo.indexOf(':');
    const rawUser = colonIdx === -1 ? rawUserinfo : rawUserinfo.slice(0, colonIdx);
    const rawPass = colonIdx === -1 ? '' : rawUserinfo.slice(colonIdx + 1);
    const decodedUser = decodeStrictUserinfoComponent(rawUser);
    const decodedPass = decodeStrictUserinfoComponent(rawPass);
    if (decodedUser === null || decodedPass === null) return null;
    if (rawUser.length > 0 || rawPass.length > 0) {
      authHeader = `Basic ${Buffer.from(`${decodedUser}:${decodedPass}`, 'utf8').toString('base64')}`;
    }
  } else {
    rawHostPort = rawAuthority;
  }

  if (rawHostPort.length === 0) return null;

  // Validate explicit port before WHATWG URL parsing (WHATWG accepts `:0` and empty trailing `:`).
  if (rawHostPort.startsWith('[')) {
    const closeIdx = rawHostPort.indexOf(']');
    if (closeIdx <= 1) return null;
    const rest = rawHostPort.slice(closeIdx + 1);
    if (rest.length > 0) {
      if (!rest.startsWith(':') || parseStrictPort(rest.slice(1)) === null) return null;
    }
  } else {
    const colonIdx = rawHostPort.indexOf(':');
    if (colonIdx !== -1) {
      if (rawHostPort.lastIndexOf(':') !== colonIdx) return null;
      if (parseStrictPort(rawHostPort.slice(colonIdx + 1)) === null) return null;
    }
  }

  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    return null;
  }

  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;
  if (parsed.hostname.length === 0) return null;
  if (parsed.pathname !== '/' || parsed.search !== '' || parsed.hash !== '') return null;

  const defaultPort = parsed.protocol === 'https:' ? 443 : 80;
  let port = defaultPort;
  if (parsed.port !== '') {
    const strictPort = parseStrictPort(parsed.port);
    if (strictPort === null) return null;
    port = strictPort;
  }

  const bareHost = stripIpv6Brackets(parsed.hostname);
  if (bareHost.length === 0) return null;

  return {
    protocol: parsed.protocol,
    hostname: bareHost,
    port,
    ...(authHeader === undefined ? {} : { authHeader }),
  };
}

/** Parse one `noProxy` entry into a normalized matching rule, or return `null` if invalid. */
export function parseNoProxyRule(entry: string): NoProxyRule | null {
  if (typeof entry !== 'string' || entry.length === 0) return null;
  for (let i = 0; i < entry.length; i += 1) {
    const c = entry.charCodeAt(i);
    if (c <= 0x20 || c >= 0x7f || c === 0x2c /* ',' */) return null;
  }

  if (entry === '*') return { kind: 'wildcard' };
  if (entry.includes('*')) return null;

  // CIDR form (`<ip>/<prefix>`)
  if (entry.includes('/')) {
    const slash = entry.indexOf('/');
    if (slash !== entry.lastIndexOf('/')) return null;
    const ipPart = entry.slice(0, slash);
    const prefixPart = entry.slice(slash + 1);
    if (!/^[0-9]+$/.test(prefixPart) || prefixPart.length > 3) return null;
    const prefixLen = Number(prefixPart);
    const v4 = parseIpv4(ipPart);
    if (v4 !== null) {
      if (prefixLen < 0 || prefixLen > 32) return null;
      const mask = cidrMask(prefixLen, 32);
      return { kind: 'cidr', version: 4, network: v4 & mask, mask };
    }
    const v6 = parseIpv6(ipPart);
    if (v6 !== null) {
      if (prefixLen < 0 || prefixLen > 128) return null;
      const mask = cidrMask(prefixLen, 128);
      return { kind: 'cidr', version: 6, network: v6 & mask, mask };
    }
    return null;
  }

  // Bracketed IPv6 with optional `:port`: `[::1]` or `[::1]:8443`
  if (entry.startsWith('[')) {
    const closeIdx = entry.indexOf(']');
    if (closeIdx <= 1) return null;
    const inside = entry.slice(1, closeIdx);
    const v6 = parseIpv6(inside);
    if (v6 === null) return null;
    const rest = entry.slice(closeIdx + 1);
    if (rest.length === 0) {
      return { kind: 'ip', version: 6, value: v6 };
    }
    if (!rest.startsWith(':')) return null;
    const port = parseStrictPort(rest.slice(1));
    if (port === null) return null;
    return { kind: 'ip', version: 6, value: v6, port };
  }

  if (entry.includes('[') || entry.includes(']')) return null;

  // Count colons: >= 2 colons is an unbracketed IPv6 literal (NEVER split as host:port!).
  const firstColon = entry.indexOf(':');
  const lastColon = entry.lastIndexOf(':');
  if (firstColon !== -1 && firstColon !== lastColon) {
    const v6 = parseIpv6(entry);
    if (v6 === null) return null;
    return { kind: 'ip', version: 6, value: v6 };
  }

  let hostPart = entry;
  let port: number | undefined;
  if (firstColon !== -1) {
    hostPart = entry.slice(0, firstColon);
    const parsedPort = parseStrictPort(entry.slice(firstColon + 1));
    if (parsedPort === null) return null;
    port = parsedPort;
  }

  if (hostPart.length === 0) return null;

  const v4 = parseIpv4(hostPart);
  if (v4 !== null) {
    return { kind: 'ip', version: 4, value: v4, ...(port === undefined ? {} : { port }) };
  }

  // Domain or hostname (optional single leading dot `.example.com`)
  const hasLeadingDot = hostPart.startsWith('.');
  const bare = hasLeadingDot ? hostPart.slice(1) : hostPart;
  if (bare.length === 0 || bare.startsWith('.') || bare.endsWith('.') || bare.includes('..')) {
    return null;
  }
  if (hasLeadingDot && parseIpv4(bare) !== null) return null;
  if (!/^[A-Za-z0-9._-]+$/.test(bare)) return null;

  return {
    kind: 'domain',
    domain: bare.toLowerCase(),
    ...(port === undefined ? {} : { port }),
  };
}

/** Check whether `targetUrl` matches any parsed `noProxy` rule (shared by `custom` and `env` modes). */
export function matchesNoProxy(targetUrl: URL, rules: readonly NoProxyRule[]): boolean {
  if (rules.length === 0) return false;
  const rawHost = targetUrl.hostname.toLowerCase();
  const bareHost = stripIpv6Brackets(rawHost);
  const targetPort = targetUrl.port !== ''
    ? Number(targetUrl.port)
    : targetUrl.protocol === 'https:'
      ? 443
      : 80;
  const targetV4 = parseIpv4(bareHost);
  const targetV6 = targetV4 === null ? parseIpv6(bareHost) : null;
  const dnsHost = targetV4 === null && targetV6 === null && bareHost.endsWith('.')
    ? bareHost.slice(0, -1)
    : bareHost;

  for (const rule of rules) {
    if (rule.kind === 'wildcard') return true;
    if (rule.kind === 'cidr') {
      if (rule.version === 4 && targetV4 !== null && (targetV4 & rule.mask) === rule.network) return true;
      if (rule.version === 6 && targetV6 !== null && (targetV6 & rule.mask) === rule.network) return true;
      continue;
    }
    if (rule.port !== undefined && rule.port !== targetPort) continue;
    if (rule.kind === 'ip') {
      if (rule.version === 4 && targetV4 !== null && targetV4 === rule.value) return true;
      if (rule.version === 6 && targetV6 !== null && targetV6 === rule.value) return true;
      continue;
    }
    if (targetV4 !== null || targetV6 !== null) continue;
    if (dnsHost === rule.domain || dnsHost.endsWith(`.${rule.domain}`)) return true;
  }
  return false;
}

/** Validate and normalize a public `ProxyConfig` at construction time (fail-fast `400 invalid-proxy`). */
export function normalizeProxyConfig(input?: ProxyConfig): NormalizedProxyConfig {
  if (input === undefined || input === 'none') {
    return { mode: 'none' };
  }
  if (input === 'env') {
    return { mode: 'env' };
  }
  if (typeof input === 'string') {
    const parsed = parseProxyUrlOrNull(input);
    if (parsed === null) throw invalidProxy();
    return { mode: 'custom', http: parsed, https: parsed, noProxy: [] };
  }
  if (!isJsonObject(input)) {
    throw invalidProxy();
  }

  const mode = input.mode;
  if (mode === 'none' || mode === 'env') {
    for (const key of Object.keys(input)) {
      if (key !== 'mode') throw invalidProxy();
    }
    return { mode };
  }
  if (mode !== undefined && mode !== 'custom') {
    throw invalidProxy();
  }

  for (const key of Object.keys(input)) {
    if (!CUSTOM_PROXY_KEYS.has(key)) throw invalidProxy();
  }

  const rawUrl = input.url;
  const rawHttp = input.http;
  const rawHttps = input.https;
  const rawNoProxy = input.noProxy;

  if (rawUrl !== undefined && (rawHttp !== undefined || rawHttps !== undefined)) {
    throw invalidProxy();
  }
  if (rawUrl === undefined && rawHttp === undefined && rawHttps === undefined) {
    throw invalidProxy();
  }

  let httpProxy: ParsedProxyUrl | undefined;
  let httpsProxy: ParsedProxyUrl | undefined;

  if (rawUrl !== undefined) {
    if (typeof rawUrl !== 'string') throw invalidProxy();
    const parsed = parseProxyUrlOrNull(rawUrl);
    if (parsed === null) throw invalidProxy();
    httpProxy = parsed;
    httpsProxy = parsed;
  } else {
    if (rawHttp !== undefined) {
      if (typeof rawHttp !== 'string') throw invalidProxy();
      const parsed = parseProxyUrlOrNull(rawHttp);
      if (parsed === null) throw invalidProxy();
      httpProxy = parsed;
    }
    if (rawHttps !== undefined) {
      if (typeof rawHttps !== 'string') throw invalidProxy();
      const parsed = parseProxyUrlOrNull(rawHttps);
      if (parsed === null) throw invalidProxy();
      httpsProxy = parsed;
    }
  }

  const rules: NoProxyRule[] = [];
  if (rawNoProxy !== undefined) {
    if (!Array.isArray(rawNoProxy)) throw invalidProxy();
    for (const entry of rawNoProxy) {
      if (typeof entry !== 'string') throw invalidProxy();
      const rule = parseNoProxyRule(entry);
      if (rule === null) throw invalidProxy();
      rules.push(rule);
    }
  }

  return {
    mode: 'custom',
    ...(httpProxy === undefined ? {} : { http: httpProxy }),
    ...(httpsProxy === undefined ? {} : { https: httpsProxy }),
    noProxy: rules,
  };
}

/** Validate `createDefaultProtocol(options)` at construction time (fail-fast `400 invalid-proxy`). */
export function normalizeDefaultProtocolOptions(options?: DefaultProtocolOptions): NormalizedProxyConfig {
  if (options === undefined) return { mode: 'none' };
  if (!isJsonObject(options)) throw invalidProxy();
  for (const key of Object.keys(options)) {
    if (!PROTOCOL_OPTION_KEYS.has(key)) throw invalidProxy();
  }
  return normalizeProxyConfig(options.proxy as ProxyConfig | undefined);
}

function readEnvNonBlank(env: NodeJS.ProcessEnv, lower: string, upper: string): string | undefined {
  const lowerVal = env[lower];
  if (typeof lowerVal === 'string') {
    const trimmed = trimAsciiWhitespace(lowerVal);
    if (trimmed.length > 0) return trimmed;
  }
  const upperVal = env[upper];
  if (typeof upperVal === 'string') {
    const trimmed = trimAsciiWhitespace(upperVal);
    if (trimmed.length > 0) return trimmed;
  }
  return undefined;
}

/** Resolve the effective proxy for one outbound HTTP/HTTPS request.
 *  In `env` mode, invalid or unsupported selected proxy env vars fail closed by throwing a credential-free `Error`. */
export function resolveProxyForRequest(
  config: NormalizedProxyConfig | undefined,
  targetUrl: URL,
  env: NodeJS.ProcessEnv = process.env,
): ResolvedRequestProxy {
  if (config === undefined || config.mode === 'none') {
    return { kind: 'direct' };
  }

  if (config.mode === 'custom') {
    if (matchesNoProxy(targetUrl, config.noProxy)) {
      return { kind: 'direct' };
    }
    if (targetUrl.protocol === 'http:') {
      return config.http === undefined ? { kind: 'direct' } : { kind: 'proxy', proxy: config.http };
    }
    if (targetUrl.protocol === 'https:') {
      return config.https === undefined ? { kind: 'direct' } : { kind: 'proxy', proxy: config.https };
    }
    return { kind: 'direct' };
  }

  // `env` mode: per-request deterministic resolution (lowercase > uppercase, empty/whitespace = unset, no OS system proxy).
  const rawNoProxy = readEnvNonBlank(env, 'no_proxy', 'NO_PROXY');
  if (rawNoProxy !== undefined) {
    const envRules: NoProxyRule[] = [];
    for (const part of rawNoProxy.split(',')) {
      const seg = trimAsciiWhitespace(part);
      if (seg.length === 0) continue;
      const rule = parseNoProxyRule(seg);
      if (rule !== null) envRules.push(rule);
    }
    if (matchesNoProxy(targetUrl, envRules)) {
      return { kind: 'direct' };
    }
  }

  let selectedRaw: string | undefined;
  if (targetUrl.protocol === 'http:') {
    selectedRaw = readEnvNonBlank(env, 'http_proxy', 'HTTP_PROXY') ?? readEnvNonBlank(env, 'all_proxy', 'ALL_PROXY');
  } else if (targetUrl.protocol === 'https:') {
    selectedRaw = readEnvNonBlank(env, 'https_proxy', 'HTTPS_PROXY') ?? readEnvNonBlank(env, 'all_proxy', 'ALL_PROXY');
  } else {
    return { kind: 'direct' };
  }

  if (selectedRaw === undefined) {
    return { kind: 'direct' };
  }

  const candidate = selectedRaw.includes('://') ? selectedRaw : `http://${selectedRaw}`;
  const parsed = parseProxyUrlOrNull(candidate);
  if (parsed === null) {
    // Fail closed with zero env value / credential leakage so adapters emit retryable `transport`/`send-exception`.
    throw new Error('invalid-env-proxy');
  }
  return { kind: 'proxy', proxy: parsed };
}
