/** Child fixture for the plain-batch replay-tier crash tests.

    Opens one plain interactive session — no delegation — and drives the one
    ordinary tool batch the model declares. The tool hangs forever, so the
    parent kills the process while the dispatch is live and reads what replay
    makes of the committed shape: a `replay: "unsafe"` tool (the default, the
    declaration here names no replay field) persists a running dispatch marker
    ahead of the dispatch, while a `replay: "safe"` tool keeps the batch's
    single end-of-batch commit, so a crash mid-dispatch commits nothing. */
import { createAgentServer, defineInteractiveChannel, defineTool } from '../../src/index.js';
import type { ToolDefinition } from '../../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../../src/llm/types.js';
import type { AgentServer } from '../../src/server/agentServer.js';
import { PRINCIPAL, PROVIDER } from '../fakes.js';

export const CHANNEL = 'plain';
/** The main conversation's instructions; both processes declare the same channel. */
const MARKER = 'Declare the hanging tool call.';

/** The replay tier one fixture run exercises. */
export type Tier = 'unsafe' | 'safe';

/** One hanging dispatch of the fixture tool. */
export const TOOL = 'hang';

/** Protocol double of the driving process: one declared batch, nothing else. */
class DeclaringProtocol implements ProviderProtocol {
  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    yield {
      type: 'result',
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'call_0', name: TOOL, arguments: '{"until":"killed"}' }],
    };
  }
}

/** The fixture tool: never returns, so the crash lands inside its dispatch. */
function hangTool(tier: Tier): ToolDefinition {
  return defineTool({
    name: TOOL,
    description: 'Hold one dispatch open until the parent kills the process.',
    parameters: { type: 'object', properties: { until: { type: 'string' } }, required: ['until'] },
    ...(tier === 'safe' ? { replay: 'safe' as const } : {}),
    execute: async () => {
      process.stdout.write('executing\n');
      await new Promise<never>(() => undefined);
      return { resumed: true };
    },
  });
}

/** Assemble one server over the plain tool channel; both processes share the shape. */
export function plainServer(dataDir: string, tier: Tier, protocol: ProviderProtocol = new DeclaringProtocol()): AgentServer {
  const channel = defineInteractiveChannel({
    name: CHANNEL,
    version: '1',
    model: 'prov/text',
    instructions: MARKER,
    sampling: { maxOutputTokens: 256 },
    tools: [TOOL],
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [hangTool(tier)],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

const [dataDir, sessionId, tier] = process.argv.slice(2);
if (process.env.SOLARIS_PLAIN_BATCH_CHILD === '1' && dataDir !== undefined && sessionId !== undefined) {
  const server = plainServer(dataDir, tier === 'safe' ? 'safe' : 'unsafe');
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  // A fixture that never crashes is a broken test, not a hanging one.
  setTimeout(() => {
    process.stderr.write('fixture timeout without a crash\n');
    process.exit(9);
  }, 20_000).unref();
  void session.submit('r1', 'go');
}
