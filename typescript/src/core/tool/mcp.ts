/** MCP client runtime: the optional-dependency boundary of the stdio transport.

    Every `@modelcontextprotocol/sdk` import lives inside these functions, so
    loading the package or assembling a local tool never touches the optional
    peer. `connect` is the host's explicit pre-assembly connection (stdio
    client → handshake → paginated tools/list). Transport failures surface in
    the `invalid-channel` family and a failed attempt always closes what it
    opened. Tests replace `mcpRuntime.stdioTransport` with an in-process
    transport; the production transport is always stdio.

    A protected tool's proof is not an argument. Only
    `callToolWithSubmitterAttestation` writes
    `params._meta["dev.solaris-agent/submitter-attestation"]`. The default
    `callTool` stays the original wire. {@link recheckMcpDispatch} is the
    private gate the adapter calls after signing and before that send; it is
    not a package export, and a missing gate does not fall back to `callTool`. */
import { createRequire } from 'node:module';
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';

const require = createRequire(import.meta.url);

/** Install hint for the optional peer. The local tool path does not need it. */
export const MCP_INSTALL = 'npm install @modelcontextprotocol/sdk';

/** One tool object as listed by the server; conversion reads it by shape. */
export type McpToolListing = Record<string, unknown>;

/** The declaration fields the runtime needs. The source type lives next door.

    `namePrefix` is the named source a public failure may repeat: it prefixes
    the tool names, so it is already public and already distinguishes sources.
    `command` and `env` are launch parameters and never enter `details`. */
export type McpDeclaredSource = {
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>> | null;
  readonly namePrefix: string;
};

/** The connect stages this module tells apart without reading exception text.

    `connect-failed` is the transport hand-off — the seam refused before a
    client existed. `handshake-failed` is the client's initialize exchange,
    which is also where the SDK reports a child process that cannot spawn or
    exits early (stdio starts the process first and delivers that failure on
    the initialize request). `list-failed` is `tools/list`. A missing optional
    peer is not one of them: `requireMcp` refuses before an attempt starts,
    with `unsupported-capability` and its install hint. Anything this module
    cannot place keeps the coarser earlier stage. */
export type McpConnectFailure = 'connect-failed' | 'handshake-failed' | 'list-failed';

/** `tools/call.params._meta` key that carries one host signature.

    Only {@link McpClient.callToolWithSubmitterAttestation} writes it. Model
    arguments and `tools/list` cannot supply this key. */
const SUBMITTER_ATTESTATION_META = 'dev.solaris-agent/submitter-attestation';

/** Private dispatch gate for a protected MCP call.

    The adapter invokes this property, when the context has it, after `sign`
    returns and before any `tools/call`. It is a module symbol so it is not an
    enumerated field of the public tool context. Batch dispatch attaches it;
    this module does not. Absent from the package entry. */
export const recheckMcpDispatch = Symbol('recheckMcpDispatch');

/** The client operations conversion and refresh use. SDK types stay out of this signature.

    `callToolWithSubmitterAttestation` must place `attestation` on `_meta`.
    It does not delegate to `callTool`: a client that cannot do that fails
    the protected call instead of sending an unproved request. */
export type McpClient = {
  close(): Promise<void>;
  listTools(params?: { cursor?: string }): Promise<unknown>;
  callTool(params: { name: string; arguments?: Record<string, unknown> }): Promise<unknown>;
  callToolWithSubmitterAttestation(params: {
    name: string;
    arguments?: Record<string, unknown>;
    attestation: string;
  }): Promise<unknown>;
};

/** One live MCP client session and the tool list it answered with.

    `callTool` on `client` is counted while it is inside this connection.
    `drain` waits for that count to reach zero. `close` does not wait: it
    still closes the underlying client immediately, and that close rejects
    any response the client has not received yet. */
export class McpConnection {
  readonly source: McpDeclaredSource;
  readonly serverId: string;
  readonly client: McpClient;
  tools: McpToolListing[];
  private closed = false;
  private inflight = 0;
  private readonly idle: Array<() => void> = [];

  constructor(source: McpDeclaredSource, serverId: string, client: McpClient, tools: McpToolListing[]) {
    this.source = source;
    this.serverId = serverId;
    this.tools = tools;
    this.client = {
      close: () => client.close(),
      listTools: params => client.listTools(params),
      callTool: params => this.trackCall(() => client.callTool(params)),
      callToolWithSubmitterAttestation: params => this.trackCall(() => client.callToolWithSubmitterAttestation(params)),
    };
  }

  /** Wait until every `callTool` that has entered this connection has left.

      A call that throws still leaves. This does not close the client or
      cancel work. The check and the wait registration run in one turn, so
      a call that finishes between them cannot leave `drain` waiting. */
  async drain(): Promise<void> {
    while (this.inflight > 0) {
      await new Promise<void>(resolve => {
        this.idle.push(resolve);
      });
    }
  }

  /** Close the client session. A second call, including after a failed open, is a no-op.

      This does not drain. An in-flight `callTool` is still subject to the
      client close, which rejects a response that has not arrived. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await this.client.close();
    } catch {
      // The process or pipe may already be gone; the session is still closed.
    }
  }

  /** Count one outbound tool call until it settles, then wake a `drain` that reached zero.

      Plain and attested calls share this counter. The attested path is still
      one `tools/call`; it does not bypass drain or close. */
  private async trackCall(run: () => Promise<unknown>): Promise<unknown> {
    this.inflight += 1;
    try {
      return await run();
    } finally {
      this.inflight -= 1;
      if (this.inflight === 0) {
        const waiting = this.idle.splice(0);
        for (const resolve of waiting) resolve();
      }
    }
  }
}

/** Refuse with an explicit install hint when the optional peer cannot be resolved. */
function requireInstalled(): void {
  try {
    require.resolve('@modelcontextprotocol/sdk/client/index.js');
  } catch (error) {
    const code = isJsonObject(error) ? error.code : undefined;
    if (code === 'MODULE_NOT_FOUND' || code === 'ERR_MODULE_NOT_FOUND') {
      throw new ServiceError('unsupported-capability', 400, { capability: 'mcp', install: MCP_INSTALL });
    }
    throw error;
  }
}

/** Spawn the declared command. Called only after `requireMcp` has passed. */
async function openStdio(source: McpDeclaredSource): Promise<unknown> {
  const imported = await import('@modelcontextprotocol/sdk/client/stdio.js');
  return new imported.StdioClientTransport({
    command: source.command[0] ?? '',
    args: [...source.command.slice(1)],
    ...(source.env === null ? {} : { env: { ...source.env } }),
  });
}

/** Replaceable seams. Tests substitute the transport; production code calls these.

    `stdioTransport` returns the SDK transport (or a test double). The value
    stays `unknown` here so this module's signature does not name the SDK. */
export const mcpRuntime = {
  requireMcp(): void {
    requireInstalled();
  },
  stdioTransport(source: McpDeclaredSource): Promise<unknown> {
    return openStdio(source);
  },
};

/** Page through the whole tools/list result set. An empty cursor ends the loop. */
async function listAllTools(client: McpClient): Promise<McpToolListing[]> {
  const tools: McpToolListing[] = [];
  let cursor: string | undefined;
  for (;;) {
    const page = await client.listTools(cursor === undefined ? undefined : { cursor });
    if (!isJsonObject(page) || !Array.isArray(page.tools)) throw new Error('tools/list returned no tool list');
    for (const tool of page.tools) {
      if (!isJsonObject(tool)) throw new Error('tools/list returned a non-object tool');
      tools.push(tool);
    }
    const next = page.nextCursor;
    if (typeof next !== 'string' || next.length === 0) return tools;
    cursor = next;
  }
}

/** Adapt one constructed SDK client to the small surface this package stores.

    The transport is an SDK transport at runtime — stdio, or the in-memory
    double the tests pass through the same seam. The cast keeps that value
    assignable without putting the SDK's transport type on this module's
    public signature. */
function adaptClient(client: {
  close(): Promise<void>;
  listTools(params?: { cursor?: string }): Promise<unknown>;
  callTool(params: {
    name: string;
    arguments?: Record<string, unknown>;
    _meta?: Record<string, unknown>;
  }): Promise<unknown>;
}): McpClient {
  return {
    close: () => client.close(),
    listTools: params => client.listTools(params),
    callTool: params => client.callTool(params),
    callToolWithSubmitterAttestation: params => client.callTool({
      name: params.name,
      ...(params.arguments === undefined ? {} : { arguments: params.arguments }),
      _meta: { [SUBMITTER_ATTESTATION_META]: params.attestation },
    }),
  };
}

/** Connect one declared source over stdio and list its tools.

    Any transport, handshake or listing failure becomes an `invalid-channel`
    error whose `details` carry only the declared `namePrefix` and the stage it
    reached. Launch parameters, environment values and the exception text stay
    off that surface: the length and content of an SDK message is not this
    package's to publish, so the raw exception travels as `cause` instead. The
    client is closed before the error leaves, so the caller can store nothing.
    A missing peer is `unsupported-capability` and is not wrapped. */
export async function connect(source: McpDeclaredSource): Promise<McpConnection> {
  mcpRuntime.requireMcp();
  const serverId = source.command.join(' ');
  let opened: { close(): Promise<void> } | undefined;
  let stage: McpConnectFailure = 'connect-failed';
  try {
    const transport = await mcpRuntime.stdioTransport(source);
    const { Client } = await import('@modelcontextprotocol/sdk/client/index.js');
    const sdk = new Client({ name: 'solaris-agent', version: '0.1.0' });
    opened = sdk;
    stage = 'handshake-failed';
    // The seam transport is the SDK transport (stdio, or the in-memory test double).
    await sdk.connect(transport as Parameters<typeof sdk.connect>[0]);
    stage = 'list-failed';
    const client = adaptClient(sdk);
    const tools = await listAllTools(client);
    return new McpConnection(source, serverId, client, tools);
  } catch (error) {
    if (opened !== undefined) {
      try {
        await opened.close();
      } catch {
        // The failed open already owns the outcome; closing is best-effort.
      }
    }
    if (error instanceof ServiceError) throw error;
    const failure = new ServiceError('invalid-channel', 400, {
      toolSource: source.namePrefix,
      reason: stage,
    });
    failure.cause = error;
    throw failure;
  }
}
