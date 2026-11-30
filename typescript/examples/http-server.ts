/**
 * Minimal reference HTTP delivery layer for Solaris Agent TypeScript SDK (`solaris-agent`).
 *
 * Non-normative reference host adapter built solely on Node built-ins + public SDK exports
 * (`../src/index.js`). Demonstrates Profile assembly, Session & ConversationRegistry routing,
 * orthogonal Directive submission, HITL InteractionChannel resolution, and SSE activity watching.
 */
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { join } from 'node:path';
import {
  createAgentServer,
  defineProfile,
  ServiceError,
  type AgentServer,
  type DirectiveBehavior,
  type DirectiveControl,
  type InteractionResolution,
} from '../src/index.js';

type Config = {
  readonly llmKey: string;
  readonly endpoint: string;
  readonly model: string;
  readonly contextTokens: number;
  readonly maxOutputTokens: number;
  readonly dataDir: string;
  readonly host: string;
  readonly port: number;
};

function integer(env: NodeJS.ProcessEnv, name: string, fallback: string): number {
  const raw = env[name] ?? fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) throw new Error(`${name} must be a positive integer`);
  return value;
}

function readConfig(env: NodeJS.ProcessEnv = process.env): Config {
  return {
    llmKey: env.SOLARIS_LLM_KEY ?? '',
    endpoint: env.SOLARIS_ENDPOINT ?? 'https://api.openai.com/v1',
    model: env.SOLARIS_MODEL ?? 'gpt-4o-mini',
    contextTokens: integer(env, 'SOLARIS_CONTEXT_TOKENS', '32768'),
    maxOutputTokens: integer(env, 'SOLARIS_MAX_OUTPUT_TOKENS', '2048'),
    dataDir: env.SOLARIS_DATA_DIR ?? join(process.cwd(), 'solaris-data'),
    host: env.HOST ?? '127.0.0.1',
    port: integer(env, 'PORT', '8080'),
  };
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    bytes += buf.length;
    if (bytes > 256 * 1024) throw new ServiceError('payload-too-large', 413);
    chunks.push(buf);
  }
  if (bytes === 0) return {};
  const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new ServiceError('invalid-input', 400);
  }
  return parsed as Record<string, unknown>;
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(text),
  });
  res.end(text);
}

export async function createReferenceHttpServer(config: Config = readConfig()): Promise<{
  readonly runtime: AgentServer;
  readonly server: Server;
}> {
  const defaultProfile = defineProfile({
    id: 'assistant',
    instructions: 'You are a helpful cloud assistant.',
    models: { default: `gateway/${config.model}` },
    completion: { mode: 'open' },
    retention: 'persistent',
    humanInteraction: { allowAskUser: true },
  });

  const runtime = await createAgentServer({
    dataDir: config.dataDir,
    profiles: [defaultProfile],
    providers: [
      {
        id: 'gateway',
        type: 'chat-completions',
        baseUrl: config.endpoint,
        auth: { scheme: 'bearer', credentialRef: 'llm-key' },
        models: [
          {
            id: config.model,
            contextTokens: config.contextTokens,
            maxOutputTokens: config.maxOutputTokens,
          },
        ],
      },
    ],
    resolveCredential: () => config.llmKey,
  });

  const server = createServer((req, res) => {
    void (async () => {
      try {
        const url = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`);
        const method = req.method ?? 'GET';
        const segments = url.pathname.split('/').filter(Boolean);

        if (method === 'GET' && segments.length === 1 && segments[0] === 'sessions') {
          sendJson(res, 200, { sessions: runtime.listSessions() });
          return;
        }
        if (method === 'PUT' && segments.length === 2 && segments[0] === 'sessions') {
          const sessionId = segments[1]!;
          const body = await readJsonBody(req);
          const session = await runtime.createSession({
            sessionId,
            ...(typeof body.profileId === 'string' ? { profileId: body.profileId } : {}),
          });
          sendJson(res, 201, session.view());
          return;
        }
        if (segments.length >= 2 && segments[0] === 'sessions') {
          const sessionId = segments[1]!;
          const session = await runtime.openSession(sessionId);

          if (method === 'GET' && segments.length === 2) {
            sendJson(res, 200, session.view());
            return;
          }
          if (method === 'POST' && segments.length === 3 && segments[2] === 'directives') {
            const body = await readJsonBody(req);
            const control = body.control as DirectiveControl;
            const behaviors = (Array.isArray(body.behaviors) ? body.behaviors : []) as DirectiveBehavior[];
            const result = await session.directive(control, behaviors, {
              ...(typeof body.conversationId === 'string' ? { conversationId: body.conversationId } : {}),
              ...(typeof body.requestId === 'string' ? { requestId: body.requestId } : {}),
            });
            sendJson(res, 202, result);
            return;
          }
          if (method === 'GET' && segments.length === 3 && segments[2] === 'interactions') {
            sendJson(res, 200, { items: session.interactions.listPending() });
            return;
          }
          if (method === 'POST' && segments.length === 5 && segments[2] === 'interactions' && segments[4] === 'resolve') {
            const interactionId = segments[3]!;
            const body = await readJsonBody(req);
            const settled = await session.interactions.resolve(interactionId, body as unknown as InteractionResolution);
            sendJson(res, 200, settled);
            return;
          }
          if (method === 'GET' && segments.length === 3 && segments[2] === 'usage') {
            sendJson(res, 200, session.usage());
            return;
          }
          if (method === 'GET' && segments.length === 3 && segments[2] === 'watch') {
            const ac = new AbortController();
            req.on('close', () => ac.abort());
            const conversationId = url.searchParams.get('conversationId') ?? undefined;
            const stream = session.watch({ conversationId, signal: ac.signal });
            res.writeHead(200, {
              'content-type': 'text/event-stream; charset=utf-8',
              'cache-control': 'no-cache',
              connection: 'keep-alive',
            });
            try {
              for await (const event of stream) {
                res.write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
              }
            } finally {
              res.end();
            }
            return;
          }
        }
        sendJson(res, 404, { error: 'not-found' });
      } catch (error) {
        if (error instanceof ServiceError) {
          sendJson(res, error.status, { error: error.code, ...(error.details ? { details: error.details } : {}) });
          return;
        }
        sendJson(res, 500, { error: 'internal-error' });
      }
    })();
  });

  return { runtime, server };
}
