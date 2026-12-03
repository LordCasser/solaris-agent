# Design: v0.14.0 Multi-Protocol Provider Per-Model Overrides (`model-catalog@0.6.0`)

## 1. Non-Goals & Compatibility Invariants

- **`SESSION_SCHEMA_VERSION = 6` unchanged** and **derived `INDEX_VERSION` unchanged** (TS `4`, Python `7`, Rust `7`).
- **Only 1 shared schema bumps**: `model-catalog@0.5.0 -> 0.6.0` (the other 11 shared schemas — including `conversation-delegation@0.8.0` — remain unchanged; adding `conversation_spawn({ model })` to TypeScript is intentionally out of scope for `v0.14.0`).
- **Zero new third-party dependencies** across TypeScript, Python (`dependencies = []`), and Rust.
- **100% backwards-compatible `Provider` defaults (Option A)**: Provider-level `auth` and `baseUrl` XOR `endpoint.url` remain required defaults so existing TypeScript `Provider` types, custom `Protocol` decorators, and invalid-provider validation tests retain full backwards compatibility. Models in `provider.models[]` optionally override any subset of `type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField`.
- **Bit-for-bit identical `model_binding_hash` & `implementation_hash` v6**: Existing single-protocol providers produce the exact same SHA-256 `model_binding_hash` (zero `409 implementation-incompatible` on existing `0.9.0`–`0.13.0` v6 sessions). Modifying model B's overrides never invalidates a session bound to model A; modifying model A's effective overrides changes `model_binding_hash(A)` and cleanly drives `updateSurface` drift detection / `BINDING_KEY` advancement.
- **Same-origin reasoning isolation preserved automatically**: `effectiveProvider.id` ALWAYS stays the logical `provider.id`, so switching between `magpie/gpt-6.2-sol` (`openai-responses`) and `magpie/claude-opus-5-5` (`anthropic-messages`) inside the same logical provider compares `'magpie/gpt-6.2-sol' !== 'magpie/claude-opus-5-5'` across L4 & L2 and strips all 6 opaque reasoning keys (and triggers Anthropic's unsigned-tail thinking downgrade when needed).

---

## 2. Schema, Validation & Inheritance Contract (`definitions/provider`)

### 2.1 Model-Level Optional Override Fields (Strictly camelCase across TS, Python, Rust)
`provider.models[]` expands `MODEL_KEYS` from 8 to **13** camelCase keys:
- Existing 8 capability/identity keys: `id`, `wireModelId`, `contextTokens`, `maxOutputTokens`, `streamByteLimit`, `reasoningEfforts`, `inputModalities`, `thinkingBudgets`.
- New 5 optional transport override keys:
  - `type?: 'chat-completions' | 'openai-responses' | 'anthropic-messages'`
  - `auth?: { scheme: 'bearer' | 'x-api-key'; credentialRef: string; header?: string }`
  - `baseUrl?: string`
  - `endpoint?: { url?: string; query?: Record<string, string>; headers?: Record<string, string> }`
  - `outputLimitField?: 'max_tokens' | 'max_completion_tokens' | 'max_output_tokens'`

TypeScript exports `ProviderAuth`, `ProviderEndpoint`, and `resolveEffectiveProvider` from `src/index.ts`, and types `ProviderModel`'s address union cleanly so `ProviderEndpoint`-typed variables work under `strict: true` while rejecting simultaneous `{ baseUrl, endpoint: { url } }` at compile time:
```ts
export type ProviderAuth = {
  scheme: AuthScheme;
  credentialRef: string;
  header?: string;
};

export type ProviderEndpoint = {
  url?: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
};

type ProviderModelAddress =
  | { baseUrl?: string; endpoint?: EndpointOptions & { url?: never } }
  | { baseUrl?: never; endpoint?: ProviderEndpoint };
```
Python exports `resolve_effective_provider` from `solaris_agent.definitions`. Rust exposes `pub(crate) fn resolve_effective_provider` and `pub(crate) fn strip_model_transport_overrides` in `definitions/provider.rs`.

### 2.2 Idempotent Resolution Rules: `resolveEffectiveProvider(provider, entry)`
Given a validated `provider` and a model `entry`, `resolveEffectiveProvider(provider, entry)` returns a new resolved provider object with **no `undefined`-valued own keys** (critical for TS `canonicalJson`!), preserving `id: provider.id`, and applying:

0. **Capability-only `models[]` on resolved copy (CRITICAL for `validateProvider(eff)` & custom `Protocol` decorators!)**:
   - When `provider.models` is an array, copy every model entry in `eff.models` with the **5 transport override keys (`type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField`) stripped**, keeping all 8 capability/identity keys (`id`, `wireModelId`, `contextTokens`, `maxOutputTokens`, `streamByteLimit`, `reasoningEfforts`, `inputModalities`, `thinkingBudgets`) verbatim.
   - Guarantees ALL 4 invariants simultaneously:
     1. `validateProvider(resolveEffectiveProvider(p, e))` ALWAYS succeeds for every valid `(p, e)` (sibling models with different `outputLimitField` or `endpoint.headers` never clash against `eff.type` / `eff.auth`!);
     2. 100% idempotent (`resolveEffectiveProvider(eff, rawEntry)` and `resolveEffectiveProvider(eff, eff.models[i])` are both deep-equal to `eff`);
     3. Custom `Protocol` decorators that mutate `req.provider` (e.g., injecting `x-trace-id` header or canary `baseUrl`) and forward to `DefaultProtocol.stream(req)` / `stream_with_entry(req, strippedEntry)` keep 100% of their mutations intact without being silently clobbered!
     4. Direct calls `DefaultProtocol.stream(rawMultiProtocolReq)` still inspect unstripped `rawMultiProtocolReq.provider.models` and resolve overrides cleanly!
1. **`type`**:
   - `providerType = provider.type ?? 'chat-completions'`
   - `effectiveType = entry.type ?? providerType`
   - Always populate `eff.type = effectiveType` (preserving unknown synthetic strings in Rust's `provider.rs:561` test!).
2. **`outputLimitField`** (prevents cross-protocol leakage — e.g. Python `openai_responses.py:440` / `anthropic_messages.py:523`):
   - If `entry.outputLimitField !== undefined`: `eff.outputLimitField = entry.outputLimitField`.
   - Else if `effectiveType === providerType`: inherit `provider.outputLimitField` (omit key when absent on `provider`).
   - Else (`entry.type` differs from `providerType` and `entry.outputLimitField` is omitted): **omit `eff.outputLimitField`** so every wire adapter and `modelBindingHash` cleanly defaults to `defaultOutputLimitField(effectiveType)` (`max_completion_tokens` / `max_output_tokens` / `max_tokens`).
3. **`auth`**:
   - Whole-object replacement: `effectiveAuth = entry.auth ?? provider.auth`.
4. **Address (`baseUrl` vs `endpoint.url`) & Endpoint Subfields (`query`, `headers`)**:
   - `effectiveQuery = entry.endpoint?.query !== undefined ? entry.endpoint.query : provider.endpoint?.query`
   - `effectiveHeaders = entry.endpoint?.headers !== undefined ? entry.endpoint.headers : provider.endpoint?.headers`
   - Address selection:
     - If `entry.baseUrl !== undefined`: `eff` carries `baseUrl: entry.baseUrl` (and NO `endpoint.url`); if `effectiveQuery` or `effectiveHeaders` is present (inherited from `provider.endpoint` or overridden on `entry.endpoint`), `eff` ALSO carries `endpoint: { ...(query), ...(headers) }` (without `url`), else omit `eff.endpoint` completely!
     - Else if `entry.endpoint?.url !== undefined`: `eff` carries NO `baseUrl`, and `eff.endpoint = { url: entry.endpoint.url, ...(query), ...(headers) }`.
     - Else (`entry` omits both `baseUrl` and `endpoint.url`, including empty `entry.endpoint: {}`): inherit `provider`'s address (`baseUrl` or `provider.endpoint.url`) combined with `effectiveQuery` and `effectiveHeaders` (omitting `eff.endpoint` when using `baseUrl` and both `effectiveQuery`/`effectiveHeaders` are absent).
   - Passing `endpoint: { headers: {} }` or `endpoint: { query: {} }` on a model explicitly clears inherited provider-level headers/query; omitting `headers`/`query` inherits the provider's headers/query.
   - **Defensive synthetic/partial input safety**: `resolveEffectiveProvider` MUST NOT panic or throw on partial/synthetic test objects (`Value::Null`, missing `auth`/`endpoint`/`models`, non-object `endpoint` — matching Rust's `provider.rs:561, 611` and `observation/indexed.rs:2155` unit tests).

### 2.3 Exact Validation Order & Error Codes (Identical Across TS, Python, Rust)
**Explicit `None`/`null` rejection across languages**: In Python (`"key" in model` / `"key" in endpoint`) and Rust (`obj.get("key").is_some()`), explicit `None`/`Value::Null` on ANY of `type`, `auth`, `baseUrl`, `endpoint`, `endpoint.{url,query,headers}`, or `outputLimitField` MUST be rejected with the field's exact `400` error code (matching provider-level validation in `provider.py:245-270` and `provider.rs:139-168`). In TypeScript, explicit `null` is likewise rejected, and `validateModels` reads every field on each model (including `id`, `type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField`, and all 8 existing fields) ONCE into local validated values via `readEndpointObject` / `validateAuth` and returns freshly constructed plain `ProviderModel[]` copies (never cloning raw `models`, eliminating all getter/prototype TOCTOU!).

For each `entry` in `provider.models`:
1. `onlyKeys(entry, MODEL_KEYS, 'invalid-model')` (unknown keys -> `400 invalid-model`).
2. Existing 8 field validations unchanged (`id`, `wireModelId`, `contextTokens`, `maxOutputTokens`, `streamByteLimit`, `reasoningEfforts`, `inputModalities`, `thinkingBudgets` -> `400 invalid-model` / `400 invalid-models`).
3. **`entry.type`**: if present, must be a string in `{'chat-completions', 'openai-responses', 'anthropic-messages'}` -> `400 unsupported-provider`.
4. **`entry.auth`**: if present, validate via `validateAuth` -> `400 invalid-auth`.
5. **`entry.endpoint`**: if present, must be a plain object with `onlyKeys(['url', 'query', 'headers'], 'invalid-endpoint')` (empty `entry.endpoint: {}` is valid and inherits provider's address/query/headers!).
6. **`entry.baseUrl` / `entry.endpoint.url`**:
   - If BOTH `entry.baseUrl` AND `entry.endpoint.url` are present -> `400 invalid-provider-url`.
   - Validate whichever is present via `httpUrl` -> `400 invalid-provider-url`.
7. **`entry.endpoint.query` & `entry.endpoint.headers`**:
   - Validate syntax, non-empty keys/values, case-insensitive uniqueness within `entry.endpoint.headers`, and forbidden managed headers (**STRICTLY ONLY the 14 reserved headers + `'x-api-key'` — DO NOT pass `provider.auth.header` here!**) -> `400 invalid-endpoint`. Defer `auth.header` conflict detection strictly to step 9 on `(effectiveAuth, effectiveHeaders)` so a model overriding `provider.auth` (`x-api-key` + `header: 'x-gw-key'`) to `bearer` while declaring `model.endpoint.headers: { 'x-gw-key': 'tag' }` is accepted!
8. **`entry.outputLimitField`**:
   - If present, must be a string compatible with `effectiveType` (`chat-completions`: `'max_tokens' | 'max_completion_tokens'`, `openai-responses`: `'max_output_tokens'`, `anthropic-messages`: `'max_tokens'`) -> `400 invalid-output-limit-field`.
9. **Cross-level effective `auth.header` vs effective `endpoint.headers` conflict check**:
   - Compute `effectiveAuth = entry.auth ?? provider.auth` and `effectiveHeaders = entry.endpoint?.headers ?? provider.endpoint?.headers`.
   - If `effectiveAuth.scheme === 'x-api-key'` and `effectiveAuth.header` is set (lowercased `authHeaderName`), and `effectiveHeaders` contains any key whose ASCII lowercase equals `authHeaderName` -> `400 invalid-endpoint`!

---

## 3. Hashing, Snapshot Canonicalization & `updateSurface`

### 3.1 `model_binding_hash` Across All 3 Languages
- Compute `eff = resolveEffectiveProvider(provider, entry)`.
- Construct `descriptor.entry` with ONLY the 8 non-override fields (stripping `type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField` explicitly in Python `provider.py:289-292` and Rust `provider.rs:77-80`; TS `provider.ts:106-115` already allowlists the 8 fields).
- Compute `type`, `address`, `query`, `headers`, `outputLimitField`, and `auth` from `eff` (preserving each language's exact descriptor structure so existing single-protocol hashes stay **bit-for-bit identical**!).
- Note: a model inheriting `{ type: 'openai-responses', baseUrl, auth }` from the provider and a model explicitly declaring the exact same effective values inline produce the **exact same `model_binding_hash`**.

### 3.2 Unified Canonical Provider Descriptor for `updateSurface` (`surface/snapshot.{ts,py,rs}`)
Pin ONE identical canonical provider descriptor across TypeScript (`surface/snapshot.ts:804-839`), Python (`surface/snapshot.py:245`), and Rust (`surface/snapshot.rs:868`) so `updateSurface({ providers })` always agrees on `changed: true/false` and `generation`:
- **Top-level provider fields**:
  - `id`: `provider.id`
  - `type`: `provider.type ?? 'chat-completions'`
  - `outputLimitField`: `provider.outputLimitField ?? defaultOutputLimitField(type)`
  - `baseUrl` (when present) / `endpoint` (when present: `url?`, `query?`, `headers?` with ASCII-lowercased header keys)
  - `auth`: `{ scheme, header: (scheme === 'bearer' ? 'authorization' : (auth.header ?? 'x-api-key')).toLowerCase(), credentialRef }`
- **Per-model entries in `models[]`** (preserving explicit override presence so changing any override produces `changed: true`, while normalizing case-insensitive HTTP header names):
  - Keep all 8 capability/identity keys as declared;
  - Preserve `type?`, `baseUrl?`, `outputLimitField?` when present;
  - When `model.endpoint` is present: normalize `headers` keys (when present) to ASCII lowercase;
  - When `model.auth` is present: normalize to `{ scheme, header: (scheme === 'bearer' ? 'authorization' : (model.auth.header ?? 'x-api-key')).toLowerCase(), credentialRef }`.
- Consequently, case-only re-registration of `model.endpoint.headers` (`X-Tenant` -> `x-tenant`) or `model.auth.header` (`X-GW-Key` -> `x-gw-key`) returns `changed: false` (zero spurious `generation` bump) across TS, Python, AND Rust, while any semantic override edit returns `changed: true` and advances `BINDING_KEY` for compatible open sessions!

---

## 4. Credential Resolution, All 5 Sampling Purposes, & Protocol / Decorator Dispatch

### 4.1 Credential Resolution Across ALL 5 Purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`)
- **TypeScript**:
  - In `buildModelCatalog(providers)` (`typescript/src/surface/snapshot.ts:48-56`), store `provider: resolveEffectiveProvider(provider, entry)` and capability-only `entry` (or keep full `entry` on `ModelBinding` while `attempt.ts` strips overrides before forwarding) — wait: keeping `binding.entry` as capability-only stripped `ProviderModel` (or keeping raw `binding.entry` untouched since `binding.provider` is already resolved with stripped `models[]` and `attempt.ts` strips overrides when passing `entry` to `streamDefaultProtocol`!) cleanly ensures `modelBindingHash(key, binding.provider, binding.entry)` is identical either way! Store `provider: resolveEffectiveProvider(provider, entry)` on every `ModelBinding` (keeping `surface.providers` as the raw validated `Provider[]`). Automatically fixes ALL 3 `resolveSecret` + `runAttempt` sites (`sampling.ts:127`, `sideband.ts:459`, `builtins.ts:761` `recall_context`)!
- **Python**:
  - In `runtime/execution/sampling.py:312` (`turn`) and `runtime/sideband.py:329, 346` (`sideband`, `probe`, `compaction`, `recall`), resolve `eff_provider = resolve_effective_provider(provider, model_entry)` BEFORE reading `eff_provider["auth"]["credentialRef"]` and passing `eff_provider` + stripped `model_entry` to `run_model_attempt`!
- **Rust**:
  - In `runtime/execution/sampling.rs:131, 339` (`turn`) and `runtime/sideband.rs:298, 313, 497` (`sideband`, `probe`, `compaction`, `recall`), materialize `let eff_provider = resolve_effective_provider(&p, &e);` BEFORE reading `eff_provider["auth"]["credentialRef"]` and passing `eff_provider` + stripped `entry` to `run_model_attempt`!

### 4.2 `llm/attempt`, `DefaultProtocol`, Built-in Adapters & Custom `Protocol` Decorators
- **`llm/attempt` (TS `attempt.ts`, Python `attempt.py`, Rust `attempt.rs`)**:
  - Materialize `effectiveProvider = resolveEffectiveProvider(provider, entry)` (which has stripped `models[]`!) onto `sent.provider` / `req["provider"]` and pass the capability-only stripped `entry` (without the 5 transport override keys!) BEFORE invoking BOTH built-in `DefaultProtocol` AND custom `Protocol` decorators.
  - In TS `attempt.ts:475-485`, use a **non-throwing** entry lookup when resolving `effectiveProvider` for custom `ProviderProtocol` implementations (keeping throwing `selectedEntry` strictly on built-in `DefaultProtocol` branches) so synthetic custom-protocol unit tests (`v0-13-0:690`) remain 100% green!
  - Because `eff.models` and the passed `strippedEntry` carry NO transport override keys, any mutation a custom `Protocol` decorator applies to `req.provider` (headers, `baseUrl`, `endpoint`, `auth`, `type`) is **100% preserved** when delegating to `DefaultProtocol.stream(req)` or `stream_with_entry(req, strippedEntry)`!
- **Direct `DefaultProtocol.stream(rawRequest)` & direct adapter calls**:
  - **TS (`llm/defaultProtocol.ts`, `protocol.ts`, `openaiResponses.ts`, `anthropicMessages.ts`)**: resolve `entry = uniqueWireEntry(request.provider, request.payload.model)` FIRST, apply `resolveEffectiveProvider(request.provider, entry)` when found (and pass stripped `entry`), and THEN dispatch by `effectiveProvider.type` (also idempotently inside `streamDefaultProtocol` and direct adapter `.stream()` calls).
  - **Python (`llm/default_protocol.py`, `chat_completions.py`, `openai_responses.py`, `anthropic_messages.py`)**: resolve `entry = _unique_wire_entry(provider, payload.get("model"))` in `DefaultProtocol.stream` and apply `resolve_effective_provider(provider, entry)` when `isinstance(entry, dict)` BEFORE selecting adapter and forwarding `{**request, "provider": eff_provider}` + stripped `entry` (also idempotently in `_stream` of all 3 adapters).
  - **Rust (`llm.rs`, `llm/chat_completions.rs`)**: inside `stream_selected_with_transport` (`llm.rs:167`), apply `resolve_effective_provider(&request["provider"], entry)` when `entry.is_object()` BEFORE matching `/provider/type` and forwarding to adapters (also in `#[cfg(test)] ChatCompletions::stream`).
- **Shared `wireModelId` across protocols within ONE provider**:
  - `runAttempt` / `run_model_attempt` -> `DefaultProtocol` (`streamDefaultProtocol` / `_stream` / `stream_with_entry`) passes the exact selected catalog `entry` by `modelId` -> **100% unambiguous** even when model A (`openai-responses`) and model B (`anthropic-messages`) on the same provider share the same `wireModelId`!
  - Direct `DefaultProtocol.stream(rawRequest)` without `entry` continues rejecting ambiguous shared `wireModelId` with `400 invalid-model` (existing contract unchanged).

---

## 5. Comprehensive Cross-Language Test Matrix (`v0_14_0`)

All 3 languages add a dedicated `v0_14_0_multi_protocol_provider_overrides` suite verifying:
1. **End-to-end live local HTTP multi-protocol router** (one logical provider `router` hosting `router/gpt-resp` [`openai-responses` + `bearer` + `cred-openai` + custom `baseUrl`], `router/claude-msg` [`anthropic-messages` + `x-api-key` + `cred-anthropic` + custom `endpoint.url` + custom `headers`], and `router/chat-base` [inherited `chat-completions` + `baseUrl` + `auth`]):
   - Multi-turn sampling, mid-session `steer` switching between `'router/gpt-resp'` and `'router/claude-msg'` within `router` (verifying `<provider>/<model>` same-origin reasoning stripping & Anthropic unsigned-tail downgrade!),
   - Built-in `conversation_spawn` spawning a child profile whose `models.default` is `'router/claude-msg'` across all 3 languages — **AND in Python & Rust additionally exercising `conversation_spawn({ profileId, model: 'router/claude-msg' })` against `models.allowed`** (zero `400 model-not-allowed`, zero synthetic `--<protocol>` IDs, persisted `activeBinding.model` stays `'router/claude-msg'`!),
   - All 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`) resolving each model's distinct `credentialRef`, auth header, URL, query, headers, and protocol wire format!
2. **Validation & edge cases**:
   - `outputLimitField` reset when `model.type !== provider.type` (no leaked `max_completion_tokens` into `anthropic-messages` / `openai-responses`!) vs inherited when `model.type === provider.type` vs rejected when explicitly incompatible (`400 invalid-output-limit-field`);
   - Cross-level `baseUrl` <-> `endpoint.url` replacement (including `entry.baseUrl` preserving inherited `provider.endpoint.{query,headers}`), `entry.endpoint: {}` inheriting defaults, `endpoint.headers: {}` / `endpoint.query: {}` clearing inherited defaults, single-level `baseUrl` + `endpoint.url` conflict (`400 invalid-provider-url`);
   - Cross-level `auth.header` vs `endpoint.headers` conflict rejection (`400 invalid-endpoint`) AND non-conflict acceptance when model overrides `auth` (`x-api-key` with `header: 'x-gw-key'`) to `bearer` + declares `endpoint.headers: { 'x-gw-key': 'tag' }` or clears `headers: {}`;
   - Explicit `null`/`None` rejection on all 5 override keys & `endpoint.{url,query,headers}`, invalid `model.type` (`400 unsupported-provider`), invalid `model.auth` (`400 invalid-auth`), unknown model key (`400 invalid-model`), TS getter/TOCTOU protection across all `ProviderModel` fields;
   - `validateProvider(resolveEffectiveProvider(provider, entry))` passes for every model in a multi-protocol provider (even with sibling `outputLimitField` / `endpoint.headers` diversity!).
3. **Hashing, `updateSurface`, v6 backward compatibility, decorators & shared `wireModelId`**:
   - Bit-for-bit identical `model_binding_hash` for single-protocol providers (pinned existing vector unchanged) and hash equivalence between inherited vs identical inline overrides;
   - Modifying model B's override does NOT trigger `409` on an existing session bound to model A; modifying model A's override returns `updateSurface.changed === true` and updates binding/drift accurately; case-only re-registration of `model.endpoint.headers` or `model.auth.header` returns `updateSurface.changed === false` (zero spurious `generation` bump) across TS, Python, AND Rust;
   - Custom `Protocol` decorator wrapping `DefaultProtocol` observes effective `request.provider` (`type`, `auth`, `baseUrl`/`endpoint`, logical `id`) AND **its mutations to `req.provider` (e.g., injected `x-trace-id` header and redirected `baseUrl`) survive delegation to `DefaultProtocol.stream` / `stream_with_entry` without being clobbered!**;
   - Shared `wireModelId` across two protocols in one provider routes unambiguously via `AgentServer` + `DefaultProtocol`, while direct `.stream(raw)` still rejects ambiguous `wireModelId`.
