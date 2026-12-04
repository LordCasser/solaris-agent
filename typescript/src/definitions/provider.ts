/** Provider declaration validation, per-model effective resolution, and "provider/model" catalog identity. */
import { createHash } from 'node:crypto';
import { ServiceError } from '../errors/serviceError.js';
import { canonicalJson, isJsonObject, onlyKeys } from '../util/json.js';
import { isReasoningEffort, type ReasoningEffort } from './configOptions.js';

export type AuthScheme = 'bearer' | 'x-api-key';

export type ProviderType = 'chat-completions' | 'openai-responses' | 'anthropic-messages';

export type OutputLimitField = 'max_tokens' | 'max_completion_tokens' | 'max_output_tokens';

export type InputModality = 'text' | 'image';

export type ThinkingEffortKey = Exclude<ReasoningEffort, 'none'>;

export type ProviderAuth = {
  scheme: AuthScheme;
  credentialRef: string;
  header?: string;
};

type EndpointOptions = {
  query?: Record<string, string>;
  headers?: Record<string, string>;
};

export type ProviderEndpoint = {
  url?: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
};

type ProviderModelAddress =
  | { baseUrl?: string; endpoint?: EndpointOptions & { url?: never } }
  | { baseUrl?: never; endpoint?: ProviderEndpoint };

export type ProviderModel = {
  id: string;
  wireModelId?: string;
  contextTokens: number;
  maxOutputTokens: number;
  /** Declared transport ceiling for this model; replaces only the stream formula. */
  streamByteLimit?: number;
  /** Supported reasoning effort tiers; absent means `[]` (no reasoning effort tiers supported). */
  reasoningEfforts?: readonly ReasoningEffort[];
  /** Supported input modalities; absent defaults to `['text']`. */
  inputModalities?: readonly InputModality[];
  /** Explicit per-effort token budgets (>= 1024) for thinking-capable models. */
  thinkingBudgets?: Partial<Record<ThinkingEffortKey, number>>;
  /** Optional protocol override for this model (inherits `provider.type ?? 'chat-completions'` when omitted). */
  type?: ProviderType;
  /** Optional auth override for this model (replaces `provider.auth` wholesale when declared). */
  auth?: ProviderAuth;
  /** Optional output limit field override (validated against effective `type`; resets on protocol change when omitted). */
  outputLimitField?: OutputLimitField;
} & ProviderModelAddress;

export type Provider = {
  id: string;
  type?: ProviderType;
  auth: ProviderAuth;
  models: ProviderModel[];
  outputLimitField?: OutputLimitField;
} & (
  | { baseUrl: string; endpoint?: EndpointOptions & { url?: never } }
  | { baseUrl?: never; endpoint: EndpointOptions & { url: string } }
);

const PROVIDER_KEYS = ['id', 'type', 'baseUrl', 'endpoint', 'auth', 'models', 'outputLimitField'];
const AUTH_KEYS = ['scheme', 'credentialRef', 'header'];
const ENDPOINT_KEYS = ['url', 'query', 'headers'];
const MODEL_KEYS = [
  'id',
  'wireModelId',
  'contextTokens',
  'maxOutputTokens',
  'streamByteLimit',
  'reasoningEfforts',
  'inputModalities',
  'thinkingBudgets',
  'type',
  'auth',
  'baseUrl',
  'endpoint',
  'outputLimitField',
];
const THINKING_BUDGET_KEYS: readonly ThinkingEffortKey[] = ['minimal', 'low', 'medium', 'high', 'xhigh', 'max'];
const INPUT_MODALITIES: readonly InputModality[] = ['text', 'image'];

const RESERVED_HEADERS = new Set([
  'authorization', 'content-type', 'accept', 'host', 'content-length', 'transfer-encoding',
  'connection', 'proxy-connection', 'proxy-authorization', 'keep-alive', 'te', 'trailer', 'upgrade', 'expect',
]);

/** Default wire output limit field name for a protocol type. */
export function defaultOutputLimitField(type: ProviderType): OutputLimitField {
  return type === 'openai-responses'
    ? 'max_output_tokens'
    : type === 'anthropic-messages'
      ? 'max_tokens'
      : 'max_completion_tokens';
}

/** Return a copy of `entry` containing only its 8 capability/identity keys (transport overrides stripped). */
export function stripModelTransportOverrides(entry: ProviderModel): ProviderModel {
  if (!isJsonObject(entry)) return entry;
  return {
    id: entry.id,
    ...(entry.wireModelId === undefined ? {} : { wireModelId: entry.wireModelId }),
    contextTokens: entry.contextTokens,
    maxOutputTokens: entry.maxOutputTokens,
    ...(entry.streamByteLimit === undefined ? {} : { streamByteLimit: entry.streamByteLimit }),
    ...(entry.reasoningEfforts === undefined ? {} : { reasoningEfforts: [...entry.reasoningEfforts] }),
    ...(entry.inputModalities === undefined ? {} : { inputModalities: [...entry.inputModalities] }),
    ...(entry.thinkingBudgets === undefined ? {} : { thinkingBudgets: { ...entry.thinkingBudgets } }),
  };
}

/** Materialize the effective transport configuration for `entry` within logical `provider`.
 *  Preserves `provider.id`, strips the 5 transport override keys from `models[]` on the returned copy
 *  (ensuring `validateProvider(eff)` always passes, idempotency holds, and custom `Protocol` decorator
 *  mutations survive delegation to `defaultProtocol`), and emits zero `undefined`-valued own keys. */
export function resolveEffectiveProvider(provider: Provider, entry: ProviderModel): Provider {
  const providerType: ProviderType = provider.type ?? 'chat-completions';
  const entryType = isJsonObject(entry) ? entry.type : undefined;
  const effectiveType: ProviderType = entryType ?? providerType;

  const entryOutputLimitField = isJsonObject(entry) ? entry.outputLimitField : undefined;
  const effectiveOutputLimitField: OutputLimitField | undefined =
    entryOutputLimitField !== undefined
      ? entryOutputLimitField
      : effectiveType === providerType
        ? provider.outputLimitField
        : undefined;

  const rawAuth = (isJsonObject(entry) ? entry.auth : undefined) ?? provider.auth;
  const effectiveAuth: ProviderAuth = isJsonObject(rawAuth)
    ? {
        scheme: (rawAuth as ProviderAuth).scheme,
        credentialRef: (rawAuth as ProviderAuth).credentialRef,
        ...((rawAuth as ProviderAuth).header === undefined ? {} : { header: (rawAuth as ProviderAuth).header }),
      }
    : rawAuth;

  const providerEndpoint = isJsonObject(provider.endpoint) ? provider.endpoint : undefined;
  const entryEndpoint = isJsonObject(entry) && isJsonObject(entry.endpoint) ? entry.endpoint : undefined;

  const rawQuery = entryEndpoint?.query !== undefined ? entryEndpoint.query : providerEndpoint?.query;
  const effectiveQuery = isJsonObject(rawQuery) ? { ...(rawQuery as Record<string, string>) } : undefined;
  const rawHeaders = entryEndpoint?.headers !== undefined ? entryEndpoint.headers : providerEndpoint?.headers;
  const effectiveHeaders = isJsonObject(rawHeaders) ? { ...(rawHeaders as Record<string, string>) } : undefined;

  const strippedModels: ProviderModel[] = Array.isArray(provider.models)
    ? provider.models.map(stripModelTransportOverrides)
    : [];

  const common = {
    id: provider.id,
    type: effectiveType,
    auth: effectiveAuth,
    models: strippedModels,
    ...(effectiveOutputLimitField === undefined ? {} : { outputLimitField: effectiveOutputLimitField }),
  };

  const entryBaseUrl = isJsonObject(entry) ? entry.baseUrl : undefined;
  if (entryBaseUrl !== undefined) {
    const endpoint = effectiveQuery !== undefined || effectiveHeaders !== undefined
      ? {
          ...(effectiveQuery === undefined ? {} : { query: effectiveQuery }),
          ...(effectiveHeaders === undefined ? {} : { headers: effectiveHeaders }),
        }
      : undefined;
    return {
      ...common,
      baseUrl: entryBaseUrl,
      ...(endpoint === undefined ? {} : { endpoint }),
    };
  }

  if (entryEndpoint?.url !== undefined) {
    return {
      ...common,
      endpoint: {
        url: entryEndpoint.url as string,
        ...(effectiveQuery === undefined ? {} : { query: effectiveQuery }),
        ...(effectiveHeaders === undefined ? {} : { headers: effectiveHeaders }),
      },
    };
  }

  if (provider.baseUrl !== undefined) {
    const endpoint = effectiveQuery !== undefined || effectiveHeaders !== undefined
      ? {
          ...(effectiveQuery === undefined ? {} : { query: effectiveQuery }),
          ...(effectiveHeaders === undefined ? {} : { headers: effectiveHeaders }),
        }
      : undefined;
    return {
      ...common,
      baseUrl: provider.baseUrl,
      ...(endpoint === undefined ? {} : { endpoint }),
    };
  }

  return {
    ...common,
    endpoint: {
      ...(providerEndpoint?.url === undefined ? {} : { url: providerEndpoint.url as string }),
      ...(effectiveQuery === undefined ? {} : { query: effectiveQuery }),
      ...(effectiveHeaders === undefined ? {} : { headers: effectiveHeaders }),
    } as EndpointOptions & { url: string },
  };
}

/** Split a "provider/model" key into its two non-empty parts. */
export function splitModel(model: unknown): [string, string] {
  if (typeof model !== 'string') throw new ServiceError('invalid-model');
  const slash = model.indexOf('/');
  if (slash < 0) throw new ServiceError('invalid-model');
  const providerId = model.slice(0, slash);
  const modelId = model.slice(slash + 1);
  if (!providerId || !modelId) throw new ServiceError('invalid-model');
  return [providerId, modelId];
}

/** Fingerprint a selected, validated catalog binding for a frozen request. */
export function modelBindingHash(model: string, provider: Provider, entry: ProviderModel): string {
  const eff = resolveEffectiveProvider(provider, entry);
  const { auth, baseUrl, endpoint } = eff;
  const { id, wireModelId, contextTokens, maxOutputTokens, streamByteLimit, reasoningEfforts, inputModalities, thinkingBudgets } = entry;
  const effectiveType: ProviderType = eff.type ?? 'chat-completions';
  const defaultField = defaultOutputLimitField(effectiveType);
  const authHeader = auth.scheme === 'bearer' ? 'authorization' : (auth.header ?? 'x-api-key').toLowerCase();
  const headers = Object.fromEntries(
    Object.entries(endpoint?.headers ?? {}).map(([name, value]) => [name.toLowerCase(), value]),
  );
  const hasNonDefaultModalities = inputModalities !== undefined
    && !(inputModalities.length === 1 && inputModalities[0] === 'text');
  const normalizedBudgets = thinkingBudgets !== undefined
    ? Object.fromEntries(
        Object.entries(thinkingBudgets)
          .filter(([, val]) => val !== undefined)
          .sort(([a], [b]) => a.localeCompare(b)),
      )
    : undefined;
  const hasThinkingBudgets = normalizedBudgets !== undefined && Object.keys(normalizedBudgets).length > 0;
  const descriptor = {
    model,
    entry: {
      id,
      wireModelId: wireModelId ?? id,
      contextTokens,
      maxOutputTokens,
      ...(streamByteLimit === undefined ? {} : { streamByteLimit }),
      ...(reasoningEfforts === undefined ? {} : { reasoningEfforts: [...reasoningEfforts] }),
      ...(hasNonDefaultModalities ? { inputModalities: [...inputModalities!] } : {}),
      ...(hasThinkingBudgets ? { thinkingBudgets: normalizedBudgets } : {}),
    },
    address: baseUrl === undefined ? { url: eff.endpoint.url } : { baseUrl },
    query: endpoint?.query ?? {},
    headers,
    type: effectiveType,
    outputLimitField: eff.outputLimitField ?? defaultField,
    auth: { scheme: auth.scheme, header: authHeader, credentialRef: auth.credentialRef },
  };
  return createHash('sha256').update(canonicalJson(descriptor), 'utf8').digest('hex');
}

function positive(value: unknown, code: string): void {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) throw new ServiceError(code);
}

/** The largest transport ceiling a model may declare; the semantic cap stays 8 MiB. */
const MAX_STREAM_BYTES = 64 * 1024 * 1024;

/** A declared stream ceiling is a positive integer no larger than 64 MiB.

    The `typeof` guard is what narrows the unknown model field before the
    comparison; `positive` alone cannot, and comparing `unknown` is a type error. */
function streamLimit(value: unknown): void {
  if (value === undefined) return;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1 || value > MAX_STREAM_BYTES) throw new ServiceError('invalid-model');
}

/** Characters RFC 3986 forbids that WHATWG parsing hides instead of refusing.

    A backslash is read as a path separator in an http(s) URL, so `https://h\evil/v1`
    reaches host `h` with path `/evil/v1`; DEL, the C1 range and no-break space are
    percent-encoded into the path. Either way the address on the wire is not the
    address the deployment wrote, and the repaired result no longer shows why. */
const HIDDEN_BY_PARSING = /[\\\u007f-\u009f\u00a0]/;
/** A percent escape names exactly two hex digits; WHATWG leaves any other form as
    literal text, which the receiving server reads as an escape of its own choosing. */
const BAD_PERCENT_ESCAPE = /%(?![0-9a-fA-F]{2})/;
/** A scheme and an explicit `//authority`, captured up to the path. */
const RAW_AUTHORITY = /^[A-Za-z][A-Za-z0-9+.\-]*:\/\/([^/?#]*)/;

function httpUrl(value: unknown): string {
  if (typeof value !== 'string') throw new ServiceError('invalid-provider-url');
  // The protocol resolves `chat/completions` against this raw string, not against the
  // parsed URL, so a C0 control or space that WHATWG parsing keeps (`http://h\u001f`,
  // `http://h `) throws a bare TypeError there. RFC 3986 forbids these characters, so
  // the address is refused rather than silently percent-encoded.
  if (/[\u0000-\u0020]/.test(value)) throw new ServiceError('invalid-provider-url');
  if (HIDDEN_BY_PARSING.test(value)) throw new ServiceError('invalid-provider-url');
  if (BAD_PERCENT_ESCAPE.test(value)) throw new ServiceError('invalid-provider-url');
  // `https://h/v1?` parses to host `h` with path `/`, dropping the declared path from
  // the composed request URL without raising anything. Any `?` or `#` in the raw
  // string opens a query or fragment, empty or not, so no query survives to parse away.
  if (value.includes('?') || value.includes('#')) throw new ServiceError('invalid-provider-url');
  const authority = RAW_AUTHORITY.exec(value)?.[1];
  // `http:/example`, `http:h/v1` and `http:///example` carry no authority between the
  // scheme and the path; WHATWG reads the first path segment as a host, turning a typo
  // into a request to a different machine.
  if (!authority) throw new ServiceError('invalid-provider-url');
  // Every `@` before the path is userinfo, including the empty one in `http://@h/`:
  // `url.username` and `url.password` are both `""` there, so a parsed check reads the
  // defect as absence.
  if (authority.includes('@')) throw new ServiceError('invalid-provider-url');
  // The guards above judge the raw string; this parse still decides everything that is
  // only visible in the parsed form: a non-numeric or out-of-range port, a bracketed
  // IPv6 literal that does not parse, a hostname the parser refuses.
  let protocol: string;
  try {
    protocol = new URL(value).protocol;
  } catch {
    throw new ServiceError('invalid-provider-url');
  }
  if (protocol !== 'http:' && protocol !== 'https:') throw new ServiceError('invalid-provider-url');
  return value;
}

function isHeaderName(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && !/[^!#$%&'*+\-.^_`|~0-9A-Za-z]/.test(value);
}

function validateAuth(auth: unknown): Provider['auth'] {
  if (!isJsonObject(auth)) throw new ServiceError('invalid-auth');
  onlyKeys(auth, AUTH_KEYS, 'invalid-auth');
  const { scheme, credentialRef, header } = auth;
  if (scheme !== 'bearer' && scheme !== 'x-api-key') throw new ServiceError('invalid-auth');
  if (typeof credentialRef !== 'string' || !credentialRef) throw new ServiceError('invalid-auth');
  if (header === undefined) return { scheme, credentialRef };
  if (scheme !== 'x-api-key' || !isHeaderName(header)) throw new ServiceError('invalid-auth');
  const name = header.toLowerCase();
  if (RESERVED_HEADERS.has(name) || name === 'cookie' || name === 'set-cookie') throw new ServiceError('invalid-auth');
  return { scheme, credentialRef, header };
}

/** Read an endpoint object once so the data validated here is the data we copy. */
function readEndpointObject(value: unknown): Record<string, unknown> {
  if (!isJsonObject(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw new ServiceError('invalid-endpoint');
  }
  const entries: [string, unknown][] = [];
  for (const key of Reflect.ownKeys(value)) {
    const field = Object.getOwnPropertyDescriptor(value, key);
    if (typeof key !== 'string' || !field?.enumerable || !('value' in field)) {
      throw new ServiceError('invalid-endpoint');
    }
    entries.push([key, field.value]);
  }
  return Object.fromEntries(entries);
}

function validateQuery(value: unknown): EndpointOptions['query'] {
  if (value === undefined) return undefined;
  const query = readEndpointObject(value);
  for (const [key, field] of Object.entries(query)) {
    if (!key || !key.isWellFormed() || typeof field !== 'string' || !field.isWellFormed()) {
      throw new ServiceError('invalid-endpoint');
    }
  }
  return query as Record<string, string>;
}

function validateHeaders(value: unknown, authHeader: string | undefined): EndpointOptions['headers'] {
  if (value === undefined) return undefined;
  const headers = readEndpointObject(value);
  const seen = new Set([...RESERVED_HEADERS, 'x-api-key']);
  if (authHeader !== undefined) seen.add(authHeader.toLowerCase());
  for (const [key, field] of Object.entries(headers)) {
    if (!isHeaderName(key)) throw new ServiceError('invalid-endpoint');
    const name = key.toLowerCase();
    if (seen.has(name)) throw new ServiceError('invalid-endpoint');
    if (typeof field !== 'string' || !field || /[^ -~]/.test(field) || field.startsWith(' ') || field.endsWith(' ')) {
      throw new ServiceError('invalid-endpoint');
    }
    seen.add(name);
  }
  return headers as Record<string, string>;
}

function validateProviderType(type: unknown): ProviderType | undefined {
  if (type === undefined) return undefined;
  if (type !== 'chat-completions' && type !== 'openai-responses' && type !== 'anthropic-messages') {
    throw new ServiceError('unsupported-provider');
  }
  return type;
}

function validateOutputLimitField(effectiveType: ProviderType, value: unknown): OutputLimitField | undefined {
  if (value === undefined) return undefined;
  if (effectiveType === 'chat-completions') {
    if (value !== 'max_tokens' && value !== 'max_completion_tokens') {
      throw new ServiceError('invalid-output-limit-field');
    }
    return value;
  }
  if (effectiveType === 'openai-responses') {
    if (value !== 'max_output_tokens') {
      throw new ServiceError('invalid-output-limit-field');
    }
    return value;
  }
  if (value !== 'max_tokens') {
    throw new ServiceError('invalid-output-limit-field');
  }
  return value;
}

function validateModel(
  model: Record<string, unknown>,
  id: string,
  providerType: ProviderType,
  providerAuth: ProviderAuth,
  providerHeaders: Record<string, string> | undefined,
): ProviderModel {
  // 1. Unknown keys -> 400 invalid-model
  onlyKeys(model, MODEL_KEYS, 'invalid-model');

  // 2. Existing 8 capability/identity fields (each read ONCE into validated local values)
  const wireModelId = model.wireModelId;
  if (wireModelId !== undefined && (typeof wireModelId !== 'string' || !wireModelId)) {
    throw new ServiceError('invalid-model');
  }
  const contextTokens = model.contextTokens;
  positive(contextTokens, 'invalid-model');
  const maxOutputTokens = model.maxOutputTokens;
  positive(maxOutputTokens, 'invalid-model');
  const streamByteLimit = model.streamByteLimit;
  streamLimit(streamByteLimit);

  const rawEfforts = model.reasoningEfforts;
  let reasoningEfforts: ReasoningEffort[] | undefined;
  if (rawEfforts !== undefined) {
    if (!Array.isArray(rawEfforts)) throw new ServiceError('invalid-model');
    const len = rawEfforts.length;
    if (len === 0) throw new ServiceError('invalid-model');
    const copied: ReasoningEffort[] = [];
    for (let i = 0; i < len; i += 1) {
      const item = rawEfforts[i];
      if (!isReasoningEffort(item)) throw new ServiceError('invalid-model');
      copied.push(item);
    }
    if (new Set(copied).size !== copied.length) throw new ServiceError('invalid-model');
    reasoningEfforts = copied;
  }

  const rawModalities = model.inputModalities;
  let inputModalities: InputModality[] | undefined;
  if (rawModalities !== undefined) {
    if (!Array.isArray(rawModalities)) throw new ServiceError('invalid-model');
    const len = rawModalities.length;
    if (len === 0) throw new ServiceError('invalid-model');
    const copied: InputModality[] = [];
    for (let i = 0; i < len; i += 1) {
      const item = rawModalities[i];
      if (typeof item !== 'string' || !(INPUT_MODALITIES as readonly string[]).includes(item)) {
        throw new ServiceError('invalid-model');
      }
      copied.push(item as InputModality);
    }
    if (new Set(copied).size !== copied.length || !copied.includes('text')) {
      throw new ServiceError('invalid-model');
    }
    inputModalities = copied;
  }

  const rawBudgets = model.thinkingBudgets;
  let thinkingBudgets: Partial<Record<ThinkingEffortKey, number>> | undefined;
  if (rawBudgets !== undefined) {
    if (!isJsonObject(rawBudgets) || ![Object.prototype, null].includes(Object.getPrototypeOf(rawBudgets))) {
      throw new ServiceError('invalid-model');
    }
    const copied: Partial<Record<ThinkingEffortKey, number>> = {};
    for (const key of Reflect.ownKeys(rawBudgets)) {
      const desc = Object.getOwnPropertyDescriptor(rawBudgets, key);
      if (typeof key !== 'string' || !desc?.enumerable || !('value' in desc)) {
        throw new ServiceError('invalid-model');
      }
      if (!(THINKING_BUDGET_KEYS as readonly string[]).includes(key)) {
        throw new ServiceError('invalid-model');
      }
      const val = desc.value;
      if (typeof val !== 'number' || !Number.isSafeInteger(val) || val < 1024) {
        throw new ServiceError('invalid-model');
      }
      copied[key as ThinkingEffortKey] = val;
    }
    thinkingBudgets = copied;
  }

  // 3. model.type -> 400 unsupported-provider
  const modelType = validateProviderType(model.type);
  const effectiveType: ProviderType = modelType ?? providerType;

  // 4. model.auth -> 400 invalid-auth
  const rawAuth = model.auth;
  const modelAuth = rawAuth === undefined ? undefined : validateAuth(rawAuth);

  // 5. model.endpoint shape (empty `{}` is valid!) -> 400 invalid-endpoint
  const rawEndpoint = model.endpoint;
  const endpointObj = rawEndpoint === undefined ? undefined : readEndpointObject(rawEndpoint);
  if (endpointObj !== undefined) onlyKeys(endpointObj, ENDPOINT_KEYS, 'invalid-endpoint');

  // 6. model.baseUrl / model.endpoint.url -> 400 invalid-provider-url
  const rawBaseUrl = model.baseUrl;
  const rawEndpointUrl = endpointObj?.url;
  if (rawBaseUrl !== undefined && rawEndpointUrl !== undefined) {
    throw new ServiceError('invalid-provider-url');
  }
  const validatedBaseUrl = rawBaseUrl === undefined ? undefined : httpUrl(rawBaseUrl);
  const validatedEndpointUrl = rawEndpointUrl === undefined ? undefined : httpUrl(rawEndpointUrl);

  // 7. model.endpoint.query & model.endpoint.headers (managed headers + 'x-api-key' + intra-object uniqueness ONLY!) -> 400 invalid-endpoint
  const validatedQuery = endpointObj === undefined ? undefined : validateQuery(endpointObj.query);
  const validatedHeaders = endpointObj === undefined ? undefined : validateHeaders(endpointObj.headers, undefined);

  // 8. model.outputLimitField validated against effectiveType -> 400 invalid-output-limit-field
  const validatedOutputLimitField = validateOutputLimitField(effectiveType, model.outputLimitField);

  // 9. Cross-level effective auth.header vs effective endpoint.headers conflict check -> 400 invalid-endpoint
  const effectiveAuth = modelAuth ?? providerAuth;
  const effectiveHeaders = validatedHeaders !== undefined ? validatedHeaders : providerHeaders;
  if (
    effectiveAuth.scheme === 'x-api-key'
    && effectiveAuth.header !== undefined
    && effectiveHeaders !== undefined
  ) {
    const authHeaderLower = effectiveAuth.header.toLowerCase();
    for (const key of Object.keys(effectiveHeaders)) {
      if (key.toLowerCase() === authHeaderLower) {
        throw new ServiceError('invalid-endpoint');
      }
    }
  }

  const validatedEndpoint: ProviderEndpoint | undefined = endpointObj === undefined
    ? undefined
    : {
        ...(validatedEndpointUrl === undefined ? {} : { url: validatedEndpointUrl }),
        ...(validatedQuery === undefined ? {} : { query: validatedQuery }),
        ...(validatedHeaders === undefined ? {} : { headers: validatedHeaders }),
      };

  const baseCopy = {
    id,
    ...(wireModelId === undefined ? {} : { wireModelId }),
    contextTokens: contextTokens as number,
    maxOutputTokens: maxOutputTokens as number,
    ...(streamByteLimit === undefined ? {} : { streamByteLimit: streamByteLimit as number }),
    ...(reasoningEfforts === undefined ? {} : { reasoningEfforts }),
    ...(inputModalities === undefined ? {} : { inputModalities }),
    ...(thinkingBudgets === undefined ? {} : { thinkingBudgets }),
    ...(modelType === undefined ? {} : { type: modelType }),
    ...(modelAuth === undefined ? {} : { auth: modelAuth }),
    ...(validatedOutputLimitField === undefined ? {} : { outputLimitField: validatedOutputLimitField }),
  };

  return validatedBaseUrl !== undefined
    ? {
        ...baseCopy,
        baseUrl: validatedBaseUrl,
        ...(validatedEndpoint === undefined ? {} : { endpoint: validatedEndpoint as EndpointOptions & { url?: never } }),
      }
    : {
        ...baseCopy,
        ...(validatedEndpoint === undefined ? {} : { endpoint: validatedEndpoint }),
      };
}

function validateModels(
  models: unknown,
  providerType: ProviderType,
  providerAuth: ProviderAuth,
  providerHeaders: Record<string, string> | undefined,
): ProviderModel[] {
  if (!Array.isArray(models)) throw new ServiceError('invalid-models');
  const len = models.length;
  if (len === 0) throw new ServiceError('invalid-models');
  const rawEntries: Record<string, unknown>[] = [];
  const ids: string[] = [];
  for (let i = 0; i < len; i += 1) {
    const model = models[i];
    if (!isJsonObject(model)) throw new ServiceError('invalid-models');
    const id = model.id;
    if (typeof id !== 'string' || !id) throw new ServiceError('invalid-models');
    rawEntries.push(model);
    ids.push(id);
  }
  if (new Set(ids).size !== ids.length) throw new ServiceError('invalid-models');
  const sanitized: ProviderModel[] = [];
  for (let i = 0; i < rawEntries.length; i += 1) {
    sanitized.push(validateModel(rawEntries[i]!, ids[i]!, providerType, providerAuth, providerHeaders));
  }
  return sanitized;
}

/** Validate one provider declaration and return an independent plain copy. */
export function validateProvider(provider: unknown): Provider {
  if (!isJsonObject(provider)) throw new ServiceError('invalid-provider');
  onlyKeys(provider, PROVIDER_KEYS, 'invalid-provider');
  const {
    id,
    type,
    baseUrl,
    endpoint: endpointDeclaration,
    auth: authDeclaration,
    models,
    outputLimitField,
  } = provider;
  if (typeof id !== 'string' || !id || id.includes('/')) throw new ServiceError('invalid-provider-id');
  const validatedType = validateProviderType(type);
  const effectiveType: ProviderType = validatedType ?? 'chat-completions';

  const endpoint = endpointDeclaration === undefined ? undefined : readEndpointObject(endpointDeclaration);
  if (endpoint !== undefined) onlyKeys(endpoint, ENDPOINT_KEYS, 'invalid-endpoint');
  const exactUrl = endpoint?.url;
  if ((baseUrl === undefined) === (exactUrl === undefined)) throw new ServiceError('invalid-provider-url');
  const url = httpUrl(baseUrl === undefined ? exactUrl : baseUrl);

  const auth = validateAuth(authDeclaration);
  const validatedQuery = endpoint === undefined ? undefined : validateQuery(endpoint.query);
  const validatedHeaders = endpoint === undefined ? undefined : validateHeaders(endpoint.headers, auth.header);
  const typedOutputLimitField = validateOutputLimitField(effectiveType, outputLimitField);
  const validatedModels = validateModels(models, effectiveType, auth, validatedHeaders);

  const common = {
    id,
    ...(validatedType === undefined ? {} : { type: validatedType }),
    auth,
    models: validatedModels,
    ...(typedOutputLimitField === undefined ? {} : { outputLimitField: typedOutputLimitField }),
  };

  if (exactUrl === undefined) {
    const validatedEndpoint: (EndpointOptions & { url?: never }) | undefined = endpoint === undefined
      ? undefined
      : {
          ...(validatedQuery === undefined ? {} : { query: validatedQuery }),
          ...(validatedHeaders === undefined ? {} : { headers: validatedHeaders }),
        };
    return {
      ...common,
      baseUrl: url,
      ...(validatedEndpoint === undefined ? {} : { endpoint: validatedEndpoint }),
    };
  }

  return {
    ...common,
    endpoint: {
      url,
      ...(validatedQuery === undefined ? {} : { query: validatedQuery }),
      ...(validatedHeaders === undefined ? {} : { headers: validatedHeaders }),
    },
  };
}
