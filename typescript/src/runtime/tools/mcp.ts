/** MCP client runtime: optional-dependency boundary for stdio transport (zero business IAM coupling). */
import { createRequire } from 'node:module';
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';

const require = createRequire(import.meta.url);

export const MCP_INSTALL = 'npm install @modelcontextprotocol/sdk';

export type McpToolListing = Record<string, unknown>;

export type McpDeclaredSource = {
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>> | null;
  readonly namePrefix: string;
};

export type McpConnectFailure = 'connect-failed' | 'handshake-failed' | 'list-failed';

export type McpClient = {
  close(): Promise<void>;
  listTools(params?: { cursor?: string }): Promise<unknown>;
  callTool(params: { name: string; arguments?: Record<string, unknown> }): Promise<unknown>;
};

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
    };
  }

  async drain(): Promise<void> {
    while (this.inflight > 0) {
      await new Promise<void>(resolve => {
        this.idle.push(resolve);
      });
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await this.client.close();
    } catch {
      // Best-effort close.
    }
  }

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

async function openStdio(source: McpDeclaredSource): Promise<unknown> {
  const imported = await import('@modelcontextprotocol/sdk/client/stdio.js');
  return new imported.StdioClientTransport({
    command: source.command[0] ?? '',
    args: [...source.command.slice(1)],
    ...(source.env === null ? {} : { env: { ...source.env } }),
  });
}

export const mcpRuntime = {
  requireMcp(): void {
    requireInstalled();
  },
  stdioTransport(source: McpDeclaredSource): Promise<unknown> {
    return openStdio(source);
  },
};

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

export async function connect(source: McpDeclaredSource): Promise<McpConnection> {
  mcpRuntime.requireMcp();
  const serverId = source.command.join(' ');
  let opened: { close(): Promise<void> } | undefined;
  let stage: McpConnectFailure = 'connect-failed';
  try {
    const transport = await mcpRuntime.stdioTransport(source);
    const { Client } = await import('@modelcontextprotocol/sdk/client/index.js');
    const sdk = new Client({ name: 'solaris-agent', version: '0.4.0' });
    opened = sdk;
    stage = 'handshake-failed';
    await sdk.connect(transport as Parameters<typeof sdk.connect>[0]);
    stage = 'list-failed';
    const client: McpClient = {
      close: () => sdk.close(),
      listTools: params => sdk.listTools(params),
      callTool: params => sdk.callTool(params),
    };
    const tools = await listAllTools(client);
    return new McpConnection(source, serverId, client, tools);
  } catch (error) {
    if (opened !== undefined) {
      try {
        await opened.close();
      } catch { /* ignore */ }
    }
    if (error instanceof ServiceError) throw error;
    const failure = new ServiceError('invalid-profile', 400, {
      toolSource: source.namePrefix,
      reason: stage,
    });
    failure.cause = error;
    throw failure;
  }
}
