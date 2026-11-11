/** Provider declaration validation and "provider/model" catalog identity. */
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';

export type AuthScheme = 'bearer' | 'x-api-key';

export type OutputLimitField = 'max_tokens' | 'max_completion_tokens';

export type ProviderModel = {
  id: string;
  wireModelId?: string;
  contextTokens: number;
  maxOutputTokens: number;
  /** Declared transport ceiling for this model; replaces only the stream formula. */
  streamByteLimit?: number;
};

export type Provider = {
  id: string;
  type?: 'chat-completions';
  baseUrl: string;
  auth: { scheme: AuthScheme; credentialRef: string };
  models: ProviderModel[];
  outputLimitField?: OutputLimitField;
};

const PROVIDER_KEYS = ['id', 'type', 'baseUrl', 'auth', 'models', 'outputLimitField'];
const AUTH_KEYS = ['scheme', 'credentialRef'];
const MODEL_KEYS = ['id', 'wireModelId', 'contextTokens', 'maxOutputTokens', 'streamByteLimit'];
const SCHEMES: readonly string[] = ['bearer', 'x-api-key'];
const LIMIT_FIELDS: readonly string[] = ['max_tokens', 'max_completion_tokens'];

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

function httpUrl(value: unknown): void {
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
}

function validateAuth(auth: unknown): void {
  if (!isJsonObject(auth)) throw new ServiceError('invalid-auth');
  onlyKeys(auth, AUTH_KEYS, 'invalid-auth');
  if (typeof auth.scheme !== 'string' || !SCHEMES.includes(auth.scheme)) throw new ServiceError('invalid-auth');
  if (typeof auth.credentialRef !== 'string' || !auth.credentialRef) throw new ServiceError('invalid-auth');
}

function validateModel(model: unknown): void {
  if (!isJsonObject(model)) throw new ServiceError('invalid-model');
  onlyKeys(model, MODEL_KEYS, 'invalid-model');
  if (model.wireModelId !== undefined && (typeof model.wireModelId !== 'string' || !model.wireModelId)) throw new ServiceError('invalid-model');
  positive(model.contextTokens, 'invalid-model');
  positive(model.maxOutputTokens, 'invalid-model');
  streamLimit(model.streamByteLimit);
}

function validateModels(models: unknown): void {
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
  if (typeof provider.id !== 'string' || !provider.id || provider.id.includes('/')) throw new ServiceError('invalid-provider-id');
  const type = provider.type === undefined ? 'chat-completions' : provider.type;
  if (type !== 'chat-completions') throw new ServiceError('unsupported-provider');
  httpUrl(provider.baseUrl);
  validateAuth(provider.auth);
  const limitField = provider.outputLimitField === undefined ? 'max_completion_tokens' : provider.outputLimitField;
  if (typeof limitField !== 'string' || !LIMIT_FIELDS.includes(limitField)) throw new ServiceError('invalid-output-limit-field');
  validateModels(provider.models);
  return clone(provider) as Provider;
}
