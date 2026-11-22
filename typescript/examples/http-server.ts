/**
 * Reference HTTP delivery layer for the Solaris Agent TypeScript SDK.
 *
 * 这是**参考交付层**,不是 SDK 合同的一部分。SDK 只提供原生函数 API(装配、
 * session、提交、观察、取消、恢复);HTTP 路由、SSE 编码、鉴权暴露与端口监听
 * 都由使用方自己装配。本文件用 Node 内置模块把那套原生 API 包成一个小型
 * HTTP/SSE 服务,供复制到自己的服务里改造:
 *
 * - 不从包入口导出,不参与 SDK 的公开契约、兼容性承诺或版本演进;
 * - 只依赖 `node:*` 与包入口 `../src/index.js`,不 import SDK 内部模块;
 * - 一种 channel(`text`,generation)、一个 bearer token、一个进程内 principal,
 *   刻意保持最小,便于替换成真实的鉴权、channel 目录和业务输出。
 *
 * 路由(`:channel` 为 `text`,`:id` 为 sessionId):
 *
 *   GET    /channels/:channel/sessions                          session 列表
 *   PUT    /channels/:channel/sessions/:id                      创建(201)/ 已存在(200)
 *   GET    /channels/:channel/sessions/:id                      session 视图
 *   DELETE /channels/:channel/sessions/:id                      删除(204)
 *   POST   /channels/:channel/sessions/:id/inputs               提交输入(202)/ 同 id 重投(200)
 *   GET    /channels/:channel/sessions/:id/inputs/:requestId    输入视图
 *   GET    /channels/:channel/sessions/:id/inputs/:requestId/events  SSE 观察
 *   GET    /channels/:channel/sessions/:id/usage[?requestId=]   用量统计
 *   POST   /channels/:channel/sessions/:id/cancellations        取消
 *   GET    /channels/:channel/sessions/:id/safe-points          generation: 400
 *   POST   /channels/:channel/sessions/:id/compactions          201/200, generation: 400
 *   POST   /channels/:channel/sessions/:id/rewinds              generation: 400
 *
 * 环境变量:`SOLARIS_API_TOKEN`、`SOLARIS_LLM_KEY`、`SOLARIS_ENDPOINT`、
 * `SOLARIS_MODEL`、`SOLARIS_CONTEXT_TOKENS`、`SOLARIS_MAX_OUTPUT_TOKENS`、
 * `SOLARIS_DATA_DIR`、`HOST`、`PORT`。启动:
 *
 *   npm run build && node typescript/dist/examples/http-server.js
 *
 * 交付语义(与 SDK 原生语义的对应关系)写在各 handler 上方;整体说明见同目录
 * README.md。
 */
import { timingSafeEqual } from 'node:crypto';
import { readdirSync } from 'node:fs';
import { createServer } from 'node:http';
import type { IncomingMessage, Server, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { InputView, UsageQuery } from '../src/index.js';

/** The assembled runtime; the type comes from the public entry, never a deep import. */
type Runtime = ReturnType<typeof createAgentServer>;
/** One live session handle, again derived from the public entry. */
type LiveSession = ReturnType<Runtime['openSession']>;
/** The committed session summary, as `Session.view()` returns it. */
type SessionView = ReturnType<LiveSession['view']>;

/** The single channel this reference declares. */
const CHANNEL = 'text';
/** Provider id of the one declared model catalog entry. */
const PROVIDER_ID = 'gateway';
/** Every caller of this reference shares one token, so they share one principal.
 *
 * A session is bound to the principal that created it, so this value must stay
 * stable across restarts of the same volume. A deployment that authenticates
 * individual callers derives the principal from its own token instead. */
const PRINCIPAL = { namespace: 'solaris-reference', id: 'http' };
/** Request body ceiling; this layer keeps JSON bodies small on purpose. */
const MAX_BODY = 128 * 1024;
/** How long shutdown waits for in-flight work before exiting anyway. */
const CLOSE_GRACE_MS = 5_000;
/** Keep-alive comment interval of one SSE response. */
const HEARTBEAT_MS = 15_000;

// ---------------------------------------------------------------------------
// Configuration and assembly
// ---------------------------------------------------------------------------

type Configuration = {
  interactive: boolean;
  apiToken: string;
  llmKey: string;
  endpoint: string;
  model: string;
  contextTokens: number;
  maxOutputTokens: number;
  dataDir: string;
  host: string;
  port: number;
};

/** Read one positive safe integer from the environment, or a declared default. */
function integer(env: NodeJS.ProcessEnv, name: string, fallback: string): number {
  const raw = env[name] ?? fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) throw new Error(`${name} must be a positive integer, got ${raw}`);
  return value;
}

/** Read one required non-empty string from the environment. */
function required(env: NodeJS.ProcessEnv, name: string): string {
  const value = env[name];
  if (value === undefined || value === '') throw new Error(`${name} is required`);
  return value;
}

/** Resolve the whole deployment configuration; missing values refuse startup. */
function configuration(env: NodeJS.ProcessEnv = process.env): Configuration {
  return {
    interactive: env.SOLARIS_INTERACTIVE === '1',
    apiToken: required(env, 'SOLARIS_API_TOKEN'),
    llmKey: required(env, 'SOLARIS_LLM_KEY'),
    endpoint: required(env, 'SOLARIS_ENDPOINT'),
    model: required(env, 'SOLARIS_MODEL'),
    contextTokens: integer(env, 'SOLARIS_CONTEXT_TOKENS', '8192'),
    maxOutputTokens: integer(env, 'SOLARIS_MAX_OUTPUT_TOKENS', '1024'),
    dataDir: env.SOLARIS_DATA_DIR ?? join(process.cwd(), 'solaris-data'),
    host: env.HOST ?? '127.0.0.1',
    port: integer(env, 'PORT', '8080'),
  };
}

/** Assemble the one generation channel and the in-process server behind it.
 *
 * `defineGenerationChannel` declares the model, the instructions and the output
 * contract; `createAgentServer` freezes that declaration, resolves the model
 * catalog and owns the data volume (journal, lock, recovery). The two callbacks
 * are the host's seams: `authorize` decides each SDK action, `resolveCredential`
 * hands the provider secret over at dispatch time — this layer keeps both
 * trivial because its bearer token already gated the request at the HTTP edge. */
function assembly(config: Configuration): Runtime {
  const declaration = {
    name: CHANNEL,
    version: '1',
    model: `${PROVIDER_ID}/${config.model}`,
    instructions: 'Answer the user message directly and concisely.',
    sampling: { maxOutputTokens: config.maxOutputTokens },
  };
  const channel = config.interactive ? defineInteractiveChannel(declaration)
    : defineGenerationChannel({ ...declaration, readOutput: text => ({ text }) });
  return createAgentServer({
    dataDir: config.dataDir,
    channels: [channel],
    providers: [{
      id: PROVIDER_ID,
      type: 'chat-completions',
      baseUrl: config.endpoint,
      auth: { scheme: 'bearer', credentialRef: 'llm' },
      models: [{
        id: config.model,
        contextTokens: config.contextTokens,
        maxOutputTokens: config.maxOutputTokens,
      }],
    }],
    authorize: () => true,
    resolveCredential: () => config.llmKey,
  });
}

/** Cold-load every session of this volume, then settle what a crash interrupted.
 *
 * `openSession` registers a session without creating, recovering or scheduling
 * anything; recovery is the explicit call that follows. The reference finishes
 * both before it starts listening, so no input stays in limbo just because no
 * request happened to touch its session yet: `recover()` settles the positions a
 * crash left behind and continues the ones the SDK can continue. Each session
 * recovers on its own so one damaged journal cannot strand the others. */
function restore(runtime: Runtime, config: Configuration): void {
  let restored = 0;
  for (const entry of readdirSync(config.dataDir, { withFileTypes: true })) {
    if (!entry.isDirectory() || entry.name !== CHANNEL) continue;
    for (const file of readdirSync(join(config.dataDir, entry.name)).sort()) {
      if (!file.endsWith('.jsonl')) continue;
      const sessionId = file.slice(0, -'.jsonl'.length);
      try {
        const session = runtime.openSession({ channel: entry.name, sessionId, principal: PRINCIPAL });
        restored += 1;
        session.recover();
        reportUnresolved(session);
      } catch (error) {
        // A removed, empty or damaged journal is not a startup failure: it holds
        // no work a restart can resume, and the volume stays serveable.
        if (!(error instanceof ServiceError)) throw error;
        warn(`skipping ${entry.name}/${sessionId}: ${error.code}`);
      }
    }
  }
  if (restored > 0) warn(`restored ${restored} session(s) from ${config.dataDir}`);
}

/** Report the inputs a restart could not resume.
 *
 * `recover()` closes an interrupted attempt as the outcome it already judged or,
 * when the crash lost that judgement, as `result-unknown`. The SDK keeps the
 * committed facts and never samples again on its own, so the delivery layer says
 * what it found instead of inventing a hidden retry: repeating an unknown
 * attempt is a host decision, and a host that makes it does so through ordinary
 * admission with a fresh request id. */
function reportUnresolved(session: LiveSession): void {
  for (const view of session.listInputs({ limit: 200 }).items) {
    if (view.status === 'failed' && view.error?.code === 'result-unknown') {
      warn(`${session.sessionId}/${view.requestId}: attempt outcome unknown after restart`);
    }
  }
}

// ---------------------------------------------------------------------------
// Public projections
// ---------------------------------------------------------------------------

/** One session view plus the two live facts a delivery view must carry.
 *
 * `active` says whether the session still holds unfinished work. The SDK's
 * interactive/workflow summaries declare it already; a single-input kind
 * projects its input status, so the open statuses are read here instead. A stop
 * decision is committed together with the cancelled terminal (one batch), so a
 * quiescent read derives `cancelRequested` from that status. */
type SessionBody = SessionView & { active: boolean; cancelRequested: boolean };
const OPEN_STATUSES: ReadonlySet<string> = new Set(['accepted', 'working', 'blocked']);

function sessionBody(view: SessionView): SessionBody {
  return { ...view, active: view.active ?? OPEN_STATUSES.has(view.status), cancelRequested: view.status === 'cancelled' };
}

/** The acceptance receipt of one input.
 *
 * 202 means "accepted for processing", not "still waiting", so the document is
 * the input exactly as admission left it: `status` and `progress.phase` are
 * both `accepted`. It is built from the admission facts instead of read back
 * after `submit()` resolves — a fast model can already be sampling by then, and
 * a re-read would report `generating` or `validating` depending on scheduling
 * rather than on the decision this response answers. A replayed request id was
 * not re-admitted and answers with that same document.
 *
 * `commitSeq` and `contentVersion` belong to the input view
 * (`GET .../inputs/:requestId`), not to this receipt. */
type InputReceipt = {
  requestId: string;
  sessionId: string;
  status: 'accepted';
  progress: { phase: 'accepted' };
  cancelRequested: false;
};

function acceptanceReceipt(sessionId: string, requestId: string): InputReceipt {
  return {
    requestId,
    sessionId,
    status: 'accepted',
    progress: { phase: 'accepted' },
    cancelRequested: false,
  };
}

/** One input as the delivery projection every reference language publishes.
 *
 * The SDK's `InputView` also carries kind-specific identities and the model
 * diagnostics of a failure. The reference contract compares the three
 * languages field by field, so this layer publishes one fixed set: the original
 * input identity, the committed version (`commitSeq`, `contentVersion`), a
 * terminal `output` only when the SDK published a completed terminal, and a
 * `code`-only `error` only when the input failed. A failure's `message` repeats
 * that code and its `details` are transport-independent diagnostics. Interactive
 * inputs also expose their delivery and fixed branch, turn and history identities. */
type InputBody = {
  requestId: string;
  sessionId: string;
  status: InputView['status'];
  progress: InputView['progress'];
  cancelRequested: boolean;
  commitSeq: number;
  contentVersion: string;
  delivery?: InputView['delivery'];
  turnId?: string;
  branchId?: string;
  historyHead?: string;
  output?: unknown;
  error?: { code: string };
};

function inputBody(view: InputView): InputBody {
  const body: InputBody = {
    requestId: view.requestId,
    sessionId: view.sessionId,
    status: view.status,
    progress: view.progress,
    cancelRequested: view.cancelRequested,
    commitSeq: view.commitSeq,
    contentVersion: view.contentVersion,
  };
  if (view.delivery !== undefined) {
    body.delivery = view.delivery;
    body.turnId = view.turnId;
    body.branchId = view.branchId;
    body.historyHead = view.historyHead;
  }
  if (view.output !== undefined) body.output = view.output;
  if (view.error !== undefined) body.error = { code: view.error.code };
  return body;
}

// ---------------------------------------------------------------------------
// HTTP plumbing
// ---------------------------------------------------------------------------

/** One resolved path, before the method is checked. */
type Route =
  | { kind: 'sessions'; channel: string }
  | { kind: 'session'; channel: string; sessionId: string }
  | { kind: 'inputs'; channel: string; sessionId: string }
  | { kind: 'input'; channel: string; sessionId: string; requestId: string }
  | { kind: 'events'; channel: string; sessionId: string; requestId: string }
  | { kind: 'usage'; channel: string; sessionId: string }
  | { kind: 'cancellations'; channel: string; sessionId: string }
  | { kind: 'safe-points'; channel: string; sessionId: string }
  | { kind: 'compactions'; channel: string; sessionId: string }
  | { kind: 'rewinds'; channel: string; sessionId: string };

type RouteKind = Route['kind'];

/** The methods each resource accepts; the same list is its `Allow` header. */
const ALLOWED: Readonly<Record<RouteKind, readonly string[]>> = {
  sessions: ['GET'],
  session: ['GET', 'PUT', 'DELETE'],
  inputs: ['POST'],
  input: ['GET'],
  events: ['GET'],
  usage: ['GET'],
  cancellations: ['POST'],
  'safe-points': ['GET'],
  rewinds: ['POST'],
  compactions: ['POST'],
};

/** Decode one path into its segments; a bad percent escape is a 400, not a 404. */
function segments(rawPath: string): string[] | null {
  if (!rawPath.startsWith('/')) return null;
  const decoded: string[] = [];
  for (const part of rawPath.slice(1).split('/')) {
    if (part === '') return null;
    try {
      decoded.push(decodeURIComponent(part));
    } catch {
      throw new ServiceError('invalid-request');
    }
  }
  return decoded;
}

/** Map one raw path onto a route, or null when no resource matches. */
function resolve(rawPath: string): Route | null {
  const parts = segments(rawPath);
  if (parts === null || parts.length < 3 || parts[0] !== 'channels' || parts[2] !== 'sessions') return null;
  const channel = parts[1];
  const sessionId = parts[3];
  if (sessionId === undefined) return { kind: 'sessions', channel };
  const rest = parts.slice(4);
  if (rest.length === 0) return { kind: 'session', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'inputs') return { kind: 'inputs', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'usage') return { kind: 'usage', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'cancellations') return { kind: 'cancellations', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'safe-points') return { kind: 'safe-points', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'compactions') return { kind: 'compactions', channel, sessionId };
  if (rest.length === 1 && rest[0] === 'rewinds') return { kind: 'rewinds', channel, sessionId };
  const requestId = rest[1];
  if (rest[0] !== 'inputs' || requestId === undefined) return null;
  if (rest.length === 2) return { kind: 'input', channel, sessionId, requestId };
  if (rest.length === 3 && rest[2] === 'events') return { kind: 'events', channel, sessionId, requestId };
  return null;
}

/** Compare the presented bearer token with the configured one in constant time. */
function authenticate(header: string | undefined, expected: string): void {
  const prefix = 'Bearer ';
  if (typeof header !== 'string' || !header.startsWith(prefix)) throw new ServiceError('unauthenticated', 401);
  const presented = Buffer.from(header.slice(prefix.length), 'utf8');
  const wanted = Buffer.from(expected, 'utf8');
  if (presented.length !== wanted.length || !timingSafeEqual(presented, wanted)) {
    throw new ServiceError('unauthenticated', 401);
  }
}

/** Send one JSON body; every response of this layer is uncacheable. */
function send(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': String(Buffer.byteLength(text)),
    ...headers,
  });
  res.end(text);
}

/** Send one bodyless success. */
function sendEmpty(res: ServerResponse, status: number): void {
  res.writeHead(status, { 'cache-control': 'no-store' });
  res.end();
}

/** Project one failure onto the SDK's own error vocabulary.
 *
 * `ServiceError` carries the stable code and its HTTP-neutral status hint, so
 * the body is exactly `{"error":{"code":...}}`: the SDK's `message` repeats that
 * code (and is empty in Python), and diagnostics belong to the operation, not
 * to the cross-language refusal shape. Anything else is an implementation fault
 * and must not leak its message. */
function sendError(res: ServerResponse, error: unknown): void {
  if (res.headersSent) {
    // A failure after an SSE response started can only end that stream.
    res.end();
    return;
  }
  if (error instanceof ServiceError) {
    send(res, error.status, { error: { code: error.code } });
    return;
  }
  send(res, 500, { error: { code: 'internal-error' } });
}

/** Parse the bounded transport body. The SDK command owns its shape and capability order. */
async function readJsonValue(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buffer = chunk as Buffer;
    size += buffer.length;
    if (size > MAX_BODY) throw new ServiceError('body-too-large', 413);
    chunks.push(buffer);
  }
  const text = Buffer.concat(chunks).toString('utf8');
  if (text.trim() === '') return {};
  try {
    return JSON.parse(text);
  } catch {
    throw new ServiceError('invalid-json');
  }
}

/** Reference routes that read object fields validate their container here. */
async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const value = await readJsonValue(req);
  if (typeof value !== 'object' || value === null || Array.isArray(value)) throw new ServiceError('invalid-json');
  return value as Record<string, unknown>;
}

/** Reject any body key the route does not declare. */
function onlyKeys(body: Record<string, unknown>, allowed: readonly string[]): void {
  for (const key of Object.keys(body)) {
    if (!allowed.includes(key)) throw new ServiceError('invalid-input');
  }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/** Open one existing session; a missing journal is a 404, never a create. */
function open(runtime: Runtime, sessionId: string): LiveSession {
  return runtime.openSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
}

/** Serve one request whose path and method already matched a resource. */
async function dispatch(context: Context, route: Route, rawPath: string, query: URLSearchParams, req: IncomingMessage, res: ServerResponse): Promise<void> {
  const { runtime } = context;
  switch (route.kind) {
    case 'sessions': {
      // The authorized, bounded whole visible set, sorted by session id.
      const items = runtime.listSessions({ channel: route.channel, principal: PRINCIPAL });
      send(res, 200, { items: items.map(sessionBody) });
      return;
    }
    case 'session': {
      if (req.method === 'PUT') {
        const body = await readJson(req);
        onlyKeys(body, ['metadata']);
        // `openSession` is the existence probe: it never creates, so the first
        // PUT is the only one that answers 201 with a Location.
        const existing = existingSession(runtime, route.sessionId);
        if (existing !== null) {
          send(res, 200, sessionBody(existing.view()));
          return;
        }
        const created = runtime.createSession({
          channel: route.channel,
          sessionId: route.sessionId,
          principal: PRINCIPAL,
          ...(body.metadata === undefined ? {} : { metadata: body.metadata }),
        });
        send(res, 201, sessionBody(created.view()), { location: rawPath });
        return;
      }
      if (req.method === 'DELETE') {
        // Delete is authorized for the session's own bound principal and refuses
        // a busy session instead of implicitly cancelling it. It resolves the
        // session itself, so it needs no `open` first: a leftover of an accepted
        // delete is finished and reported as 404 by the same call.
        runtime.deleteSession({ channel: route.channel, sessionId: route.sessionId });
        sendEmpty(res, 204);
        return;
      }
      send(res, 200, sessionBody(open(runtime, route.sessionId).view()));
      return;
    }
    case 'inputs': {
      const session = open(runtime, route.sessionId);
      const body = await readJson(req);
      onlyKeys(body, ['requestId', 'content', 'mode', 'branchId', 'turnId']);
      const requestId = body.requestId;
      if (typeof requestId !== 'string') throw new ServiceError('invalid-input');
      // A replayed request id is the original input: the layer answers with the
      // same receipt and never re-admits, re-validates or re-dispatches it. A
      // retry therefore needs no content of its own.
      const replay = session.findInput(requestId);
      if (replay !== null) {
        send(res, 200, acceptanceReceipt(session.sessionId, requestId));
        return;
      }
      const content = body.content;
      if (typeof content !== 'string') throw new ServiceError('invalid-input');
      // `mode` is the interactive turn placement; a generation channel has none.
      if (body.mode !== undefined && body.mode !== 'interrupt' && session.view().kind !== 'interactive') {
        throw new ServiceError('unsupported-capability');
      }
      if (body.mode !== undefined && typeof body.mode !== 'string') throw new ServiceError('invalid-input');
      if (body.mode === 'interrupt' && (typeof body.branchId !== 'string' || body.branchId === '')) throw new ServiceError('invalid-branch-id');
      if ('turnId' in body && typeof body.turnId !== 'string') throw new ServiceError('invalid-input');
      const options: { mode?: 'followUp' | 'steer' | 'interrupt'; branchId?: string; turnId?: string } = {};
      if (typeof body.turnId === 'string') options.turnId = body.turnId;
      if (typeof body.mode === 'string') options.mode = body.mode as 'followUp' | 'steer' | 'interrupt';
      if (typeof body.branchId === 'string') options.branchId = body.branchId;
      await session.submit(requestId, content, options);
      send(res, 202, acceptanceReceipt(session.sessionId, requestId), { location: `${rawPath}/${encodeURIComponent(requestId)}` });
      return;
    }
    case 'input': {
      const session = open(runtime, route.sessionId);
      const view = session.findInput(route.requestId);
      if (view === null) throw new ServiceError('input-not-found', 404);
      send(res, 200, inputBody(view));
      return;
    }
    case 'events': {
      const session = open(runtime, route.sessionId);
      await stream(session, route.requestId, res);
      return;
    }
    case 'usage': {
      const session = open(runtime, route.sessionId);
      const scoped: UsageQuery = {};
      for (const key of query.keys()) {
        if (key !== 'requestId' && key !== 'investigationRef') throw new ServiceError('invalid-usage-scope');
      }
      const requestId = query.get('requestId');
      const investigationRef = query.get('investigationRef');
      if (requestId !== null) scoped.requestId = requestId;
      if (investigationRef !== null) scoped.investigationRef = investigationRef;
      send(res, 200, session.usage(scoped));
      return;
    }
    case 'cancellations': {
      const session = open(runtime, route.sessionId);
      const body = await readJson(req);
      onlyKeys(body, ['turnId', 'branchId']);
      const turnId = body.turnId;
      const branchId = body.branchId;
      if (turnId !== undefined && typeof turnId !== 'string') throw new ServiceError('invalid-turn-id');
      if (branchId !== undefined && typeof branchId !== 'string') throw new ServiceError('invalid-input');
      // Cancel saves the stop decision and the cancelled terminal in one batch,
      // then aborts the attempt cooperatively. A terminal that committed first
      // is returned unchanged instead of being rolled back.
      const receipt = await session.cancel(turnId, branchId === undefined ? {} : { branchId });
      send(res, 200, receipt);
      return;
    }
    case 'compactions': {
      const session = open(runtime, route.sessionId);
      const body = await readJsonValue(req);
      const { created, ...receipt } = await session.compact(body as Parameters<LiveSession['compact']>[0]);
      send(res, created ? 201 : 200, receipt);
      return;
    }
    case 'safe-points':
      send(res, 200, open(runtime, route.sessionId).safePoints());
      return;
    case 'rewinds': {
      const session = open(runtime, route.sessionId);
      const body = await readJson(req);
      onlyKeys(body, ['operationId', 'pointId', 'expectedHead']);
      const { created, ...receipt } = session.rewind(body as Parameters<LiveSession['rewind']>[0]);
      send(res, created ? 201 : 200, receipt);
      return;
    }
  }
}

/** Open one session if the volume already holds it; null when it does not. */
function existingSession(runtime: Runtime, sessionId: string): LiveSession | null {
  try {
    return open(runtime, sessionId);
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'session-not-found') return null;
    throw error;
  }
}

/** Stream one input as Server-Sent Events.
 *
 * The SDK's first input event is `snapshot` (a generation input has no committed
 * history message ahead of it), the terminal one is `result`, and the observation
 * closes after it — so a completed input never grows a later `delta`.
 * `session.watch` reads committed facts only: `return()` releases the observer,
 * and a disconnected client therefore never cancels, stops or recovers the work
 * it was watching. A host that also accepts interactive inputs emits the initial
 * view itself if it wants `snapshot` to stay the first event there, because the
 * SDK delivers that input's committed messages before its first state item. */
async function stream(session: LiveSession, requestId: string, res: ServerResponse): Promise<void> {
  const observation = session.watch({ requestId });
  // Resolve the first event before any header: an unknown input fails as JSON.
  const first = await observation.next();
  if (first.done === true) throw new ServiceError('input-not-found', 404);
  let closed = false;
  const gone = Promise.withResolvers<void>();
  res.on('close', () => {
    closed = true;
    gone.resolve();
  });
  res.writeHead(200, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-store',
    connection: 'keep-alive',
    'x-accel-buffering': 'no',
  });
  res.flushHeaders();
  const write = (event: unknown, type: string): void => {
    if (closed) return;
    res.write(`event: ${type}\ndata: ${JSON.stringify(event)}\n\n`);
  };
  // An idle stream says nothing about the business state; the comment keeps
  // intermediaries and the client from treating it as dead.
  const heartbeat = setInterval(() => {
    if (!closed) res.write(': keep-alive\n\n');
  }, HEARTBEAT_MS);
  heartbeat.unref();
  try {
    write(first.value, first.value.type);
    for (;;) {
      if (closed) return;
      const next = await Promise.race([observation.next(), gone.promise.then(() => null)]);
      if (next === null) return;
      if (next.done === true) return;
      write(next.value, next.value.type);
      if (next.value.type === 'result') return;
    }
  } finally {
    clearInterval(heartbeat);
    // Releasing the observation never touches the input's execution.
    await observation.return();
    if (!closed) res.end();
  }
}

type Context = { runtime: Runtime; config: Configuration };

/** Authenticate, route and dispatch one request; every answer is no-store. */
async function handle(context: Context, req: IncomingMessage, res: ServerResponse): Promise<void> {
  // A client that vanished mid-response is not a failure to report: the input's
  // own execution never depends on this socket.
  res.on('error', () => {});
  try {
    authenticate(req.headers.authorization, context.config.apiToken);
    const raw = req.url ?? '/';
    const mark = raw.indexOf('?');
    const rawPath = mark < 0 ? raw : raw.slice(0, mark);
    const query = new URLSearchParams(mark < 0 ? '' : raw.slice(mark + 1));
    const route = resolve(rawPath);
    if (route === null) throw new ServiceError('not-found', 404);
    if (route.channel !== CHANNEL) throw new ServiceError('unknown-channel', 404);
    const allowed = ALLOWED[route.kind];
    const method = req.method ?? 'GET';
    if (!allowed.includes(method)) {
      send(res, 405, { error: { code: 'method-not-allowed' } }, { allow: allowed.join(', ') });
      return;
    }
    await dispatch(context, route, rawPath, query, req, res);
  } catch (error) {
    sendError(res, error);
  }
}

// ---------------------------------------------------------------------------
// Process lifecycle
// ---------------------------------------------------------------------------

/** Report one recoverable startup or shutdown fact on stderr. */
function warn(message: string): void {
  process.stderr.write(`http-server: ${message}\n`);
}

/** Race one promise against a deadline that never outlives the wait. */
async function bounded(work: Promise<void>, milliseconds: number): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<'timeout'>();
  const timer = setTimeout(resolve, milliseconds);
  try {
    return await Promise.race([work.then(() => true), promise.then(() => false)]);
  } finally {
    clearTimeout(timer);
  }
}

/** Stop accepting, settle in-flight work, release the volume, then exit.
 *
 * `AgentServer.close()` cancels and awaits every started attempt before it closes
 * the journals and releases the volume lock; closing is not a business cancel and
 * writes no stop decision. The bound only guards the process's own exit. */
async function shutdown(http: Server, runtime: Runtime): Promise<void> {
  http.close();
  http.closeIdleConnections();
  try {
    if (!(await bounded(runtime.close(), CLOSE_GRACE_MS))) {
      warn(`in-flight work did not settle within ${CLOSE_GRACE_MS}ms`);
      http.closeAllConnections();
    }
  } catch (error) {
    warn(`close failed: ${error instanceof Error ? error.message : String(error)}`);
  }
  process.exit(0);
}

/** Read the configuration, restore the volume, then listen. */
async function main(): Promise<void> {
  const config = configuration();
  const runtime = assembly(config);
  restore(runtime, config);
  const http = createServer((req, res) => {
    void handle({ runtime, config }, req, res);
  });
  await new Promise<void>((resolve, reject) => {
    http.once('error', reject);
    http.listen(config.port, config.host, resolve);
  });
  warn(`listening on http://${config.host}:${config.port} (channel ${CHANNEL})`);
  let closing = false;
  const stop = (): void => {
    if (closing) return;
    closing = true;
    void shutdown(http, runtime);
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}

main().catch((error: unknown) => {
  warn(error instanceof Error ? error.message : String(error));
  process.exit(1);
});
