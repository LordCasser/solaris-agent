/** Provider declaration validation and "provider/model" catalog identity. */
import { createHash } from 'node:crypto';
import { ServiceError } from '../errors/serviceError.js';
import { canonicalJson, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { isReasoningEffort, type ReasoningEffort } from './configOptions.js';

export type AuthScheme = 'bearer' | 'x-api-key';

export type ProviderType = 'chat-completions' | 'openai-responses' | 'anthropic-messages';

export type OutputLimitField = 'max_tokens' | 'max_completion_tokens' | 'max_output_tokens';

export type InputModality = 'text' | 'image';

export type ThinkingEffortKey = Exclude<ReasoningEffort, 'none'>;

export type ProviderModel = {
  id: string;
  wireModelId?: string;
  contextTokens: number;
  maxOutputTokens: number;
  /** Declared transport ceiling for this model; replaces only the stream formula. */
  streamByteLimit?: number;
  /** Supported reasoning effort tiers; absent means any standard ReasoningEffort is accepted. */
  reasoningEfforts?: readonly ReasoningEffort[];
  /** Supported input modalities; absent defaults to `['text']`. */
  inputModalities?: readonly InputModality[];
  /** Explicit per-effort token budgets (>= 1024) for thinking-capable models. */
  thinkingBudgets?: Partial<Record<ThinkingEffortKey, number>>;
};

type EndpointOptions = {
  query?: Record<string, string>;
  headers?: Record<string, string>;
};

export type Provider = {
  id: string;
  type?: ProviderType;
  auth: { scheme: AuthScheme; credentialRef: string; header?: string };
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
];
const THINKING_BUDGET_KEYS: readonly ThinkingEffortKey[] = ['minimal', 'low', 'medium', 'high', 'xhigh', 'max'];
const INPUT_MODALITIES: readonly InputModality[] = ['text', 'image'];

const RESERVED_HEADERS = new Set([
  'authorization', 'content-type', 'accept', 'host', 'content-length', 'transfer-encoding',
  'connection', 'proxy-connection', 'proxy-authorization', 'keep-alive', 'te', 'trailer', 'upgrade', 'expect',
]);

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
  const { auth, baseUrl, endpoint } = provider;
  const { id, wireModelId, contextTokens, maxOutputTokens, streamByteLimit, reasoningEfforts, inputModalities, thinkingBudgets } = entry;
  const effectiveType: ProviderType = provider.type ?? 'chat-completions';
  const defaultOutputLimitField: OutputLimitField = effectiveType === 'openai-responses'
    ? 'max_output_tokens'
    : effectiveType === 'anthropic-messages'
      ? 'max_tokens'
      : 'max_completion_tokens';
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
    address: baseUrl === undefined ? { url: provider.endpoint.url } : { baseUrl },
    query: endpoint?.query ?? {},
    headers,
    type: effectiveType,
    outputLimitField: provider.outputLimitField ?? defaultOutputLimitField,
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

function validateModel(model: unknown): void {
  if (!isJsonObject(model)) throw new ServiceError('invalid-model');
  onlyKeys(model, MODEL_KEYS, 'invalid-model');
  if (model.wireModelId !== undefined && (typeof model.wireModelId !== 'string' || !model.wireModelId)) throw new ServiceError('invalid-model');
  positive(model.contextTokens, 'invalid-model');
  positive(model.maxOutputTokens, 'invalid-model');
  streamLimit(model.streamByteLimit);
  if (model.reasoningEfforts !== undefined) {
    const efforts = model.reasoningEfforts;
    if (!Array.isArray(efforts) || efforts.length === 0 || new Set(efforts).size !== efforts.length || efforts.some(item => !isReasoningEffort(item))) {
      throw new ServiceError('invalid-model');
    }
  }
  if (model.inputModalities !== undefined) {
    const modalities = model.inputModalities;
    if (
      !Array.isArray(modalities)
      || modalities.length === 0
      || new Set(modalities).size !== modalities.length
      || modalities.some(item => typeof item !== 'string' || !(INPUT_MODALITIES as readonly string[]).includes(item))
      || !modalities.includes('text')
    ) {
      throw new ServiceError('invalid-model');
    }
  }
  if (model.thinkingBudgets !== undefined) {
    const budgets = model.thinkingBudgets;
    if (!isJsonObject(budgets) || ![Object.prototype, null].includes(Object.getPrototypeOf(budgets))) {
      throw new ServiceError('invalid-model');
    }
    for (const key of Reflect.ownKeys(budgets)) {
      const desc = Object.getOwnPropertyDescriptor(budgets, key);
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
    }
  }
}

function validateModels(models: unknown): asserts models is ProviderModel[] {
  if (!Array.isArray(models) || models.length === 0) throw new ServiceError('invalid-models');
  const ids: string[] = [];
  for (const model of models) {
    const id = isJsonObject(model) ? model.id : undefined;
    if (typeof id !== 'string' || !id) throw new ServiceError('invalid-models');
    ids.push(id);
  }
  if (new Set(ids).size !== ids.length) throw new ServiceError('invalid-models');
  for (const model of models) validateModel(model);
}

/** Validate one provider declaration and return an independent copy. */
export function validateProvider(provider: unknown): Provider {
  if (!isJsonObject(provider)) throw new ServiceError('invalid-provider');
  onlyKeys(provider, PROVIDER_KEYS, 'invalid-provider');
  const { id, type, baseUrl, endpoint: endpointDeclaration, models, outputLimitField } = provider;
  if (typeof id !== 'string' || !id || id.includes('/')) throw new ServiceError('invalid-provider-id');
  if (
    type !== undefined
    && type !== 'chat-completions'
    && type !== 'openai-responses'
    && type !== 'anthropic-messages'
  ) {
    throw new ServiceError('unsupported-provider');
  }
  const effectiveType: ProviderType = type ?? 'chat-completions';

  const endpoint = endpointDeclaration === undefined ? undefined : readEndpointObject(endpointDeclaration);
  if (endpoint !== undefined) onlyKeys(endpoint, ENDPOINT_KEYS, 'invalid-endpoint');
  const exactUrl = endpoint?.url;
  if ((baseUrl === undefined) === (exactUrl === undefined)) throw new ServiceError('invalid-provider-url');
  const url = httpUrl(baseUrl === undefined ? exactUrl : baseUrl);

  const auth = validateAuth(provider.auth);
  const options = endpoint && {
    query: validateQuery(endpoint.query),
    headers: validateHeaders(endpoint.headers, auth.header),
  };
  if (outputLimitField !== undefined) {
    if (effectiveType === 'chat-completions') {
      if (outputLimitField !== 'max_tokens' && outputLimitField !== 'max_completion_tokens') {
        throw new ServiceError('invalid-output-limit-field');
      }
    } else if (effectiveType === 'openai-responses') {
      if (outputLimitField !== 'max_output_tokens') {
        throw new ServiceError('invalid-output-limit-field');
      }
    } else if (effectiveType === 'anthropic-messages') {
      if (outputLimitField !== 'max_tokens') {
        throw new ServiceError('invalid-output-limit-field');
      }
    }
  }
  const typedOutputLimitField = outputLimitField as OutputLimitField | undefined;
  validateModels(models);

  const common = { id, type, auth, models, outputLimitField: typedOutputLimitField } as const;
  return exactUrl === undefined
    ? clone({ ...common, baseUrl: url, endpoint: options })
    : clone({ ...common, endpoint: { url, ...options } });
}
