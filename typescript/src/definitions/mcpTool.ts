/** Public MCP tool source: a declared launch command and its converted tool face.

    `defineMcpTools` only freezes the declaration (lazy — nothing connects).
    The host connects before assembly with `source.connect()`, which handshakes
    and lists tools through [core/tool/mcp](../core/tool/mcp.ts) and stores that
    connection on the source. Assembly stays synchronous and only converts the
    already listed tools into the same `ToolDefinition` shape a local
    `defineTool` produces, so the execution fact path is shared unchanged.
    This module is importable without the optional SDK. */
import { ServiceError } from '../errors/serviceError.js';
import { connect as connectSource } from '../core/tool/mcp.js';
import type { McpConnection, McpToolListing } from '../core/tool/mcp.js';
import { mcpRuntime } from '../core/tool/mcp.js';
import { clone, isJsonObject } from '../util/json.js';
import { defineTool } from './tool.js';
import type { ToolDefinition } from './tool.js';

/** 0.1.0 JSON schema subset accepted for a converted tool's `parameters`. */
const SUBSET = ['type', 'required', 'properties', 'items', 'enum'];

/** One declared MCP server: launch command, extra env, name prefix.

    The declaration fields stay fixed. The connection lifecycle belongs to
    this source: `connect` stores the live session and the tools it listed;
    refresh replaces that stored connection only after the new face validates.
    Assembly reads the stored connection and does not connect. */
export class McpToolSource {
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>> | null;
  readonly namePrefix: string;
  #connection: McpConnection | null = null;

  constructor(command: readonly string[], env: Readonly<Record<string, string>> | null, namePrefix: string) {
    this.command = command;
    this.env = env;
    this.namePrefix = namePrefix;
  }

  /** The stored connection, or null until `connect` succeeds. */
  get connection(): McpConnection | null {
    return this.#connection;
  }

  /** Tools listed by the stored connection, or null if unconnected. */
  get tools(): readonly McpToolListing[] | null {
    return this.#connection?.tools ?? null;
  }

  /** Handshake, list tools, and store the connection on this source.

      A repeated call is idempotent: while a connection is already stored it
      returns that same object and does not open another process, including
      after the connection has been closed. Reconnect and re-list belong to
      `AgentServer.refreshMcpTools`, which replaces the stored connection
      only after the new face validates. Failure stays in the
      `invalid-channel` family (or `unsupported-capability` when the optional
      dependency is missing) and stores nothing. */
  async connect(): Promise<McpConnection> {
    if (this.#connection !== null) return this.#connection;
    const connection = await connectSource(this);
    this.#store(connection);
    return connection;
  }

  /** Remember a connection this source now owns.

      `connect` calls this only after handshake and listing succeed. Refresh
      calls it only after the candidate registration face validates, so a
      failed refresh leaves the previous connection. */
  store(connection: McpConnection): void {
    this.#store(connection);
  }

  #store(connection: McpConnection): void {
    this.#connection = connection;
  }
}

/** Validate and freeze one MCP tool source declaration.

    The declaration is lazy: nothing starts or connects here. The optional
    SDK must already be resolvable, so a host missing the peer gets one
    explicit error instead of an assembly-time surprise. Shape errors follow
    the local `defineTool` refusal (`invalid-tool`). */
export function defineMcpTools(input: { command: readonly string[]; env?: Record<string, string>; namePrefix?: string }): McpToolSource {
  mcpRuntime.requireMcp();
  const command = input.command;
  if (!Array.isArray(command) || command.length === 0 || command.some(part => typeof part !== 'string' || part.length === 0)) {
    throw new ServiceError('invalid-tool');
  }
  const env = input.env;
  if (env !== undefined && (!isJsonObject(env) || Object.entries(env).some(([key, value]) => typeof key !== 'string' || typeof value !== 'string'))) {
    throw new ServiceError('invalid-tool');
  }
  const namePrefix = input.namePrefix ?? 'mcp_';
  if (typeof namePrefix !== 'string') throw new ServiceError('invalid-tool');
  return new McpToolSource([...command], env !== undefined && Object.keys(env).length > 0 ? { ...env } : null, namePrefix);
}

/** Walk one schema depth; record every keyword outside the 0.1.0 subset. */
function checkSubset(schema: unknown, problems: string[], path: string): void {
  if (!isJsonObject(schema)) {
    problems.push(path);
    return;
  }
  for (const keyword of Object.keys(schema)) {
    if (!SUBSET.includes(keyword)) problems.push(`${path}.${keyword}`);
  }
  const declared = schema.type;
  if (declared !== undefined && typeof declared !== 'string') problems.push(`${path}.type`);
  const required = schema.required;
  if (required !== undefined && (!Array.isArray(required) || required.some(key => typeof key !== 'string'))) {
    problems.push(`${path}.required`);
  }
  const properties = schema.properties;
  if (properties !== undefined) {
    if (!isJsonObject(properties)) problems.push(`${path}.properties`);
    else {
      for (const [key, sub] of Object.entries(properties)) checkSubset(sub, problems, `${path}.properties.${key}`);
    }
  }
  if (schema.items !== undefined) checkSubset(schema.items, problems, `${path}.items`);
  if (schema.enum !== undefined && !Array.isArray(schema.enum)) problems.push(`${path}.enum`);
}

/** The converted `parameters`: 0.1.0 subset of the MCP inputSchema.

    A missing inputSchema is the minimal object schema. A superset keyword
    anywhere in the schema refuses the conversion in the `invalid-channel`
    family with the offending field paths, never a guessed partial mapping.
    A present schema whose root `type` is not `"object"` is the same refusal,
    so `defineTool`'s `invalid-tool` does not leak out of conversion. */
function parametersOf(tool: McpToolListing, name: string): Record<string, unknown> {
  const schema = tool.inputSchema;
  if (schema === undefined) return { type: 'object' };
  const problems: string[] = [];
  checkSubset(schema, problems, '$');
  if (problems.length > 0) {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: problems });
  }
  if (!isJsonObject(schema)) {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: ['$'] });
  }
  if (schema.type !== 'object') {
    throw new ServiceError('invalid-channel', 400, { tool: name, unsupported: ['$.type'] });
  }
  return clone(schema);
}

/** Text content items joined with newlines; an MCP error or non-text item fails the call.

    A missing or empty content list is an empty result, matching the Python
    client. A non-list content value, or any item that is not text, is
    `invalid-tool-result`. An MCP `isError` fails before the content is read. */
function textResult(result: unknown): string {
  if (!isJsonObject(result)) throw new ServiceError('invalid-tool-result');
  if (result.isError === true) throw new ServiceError('tool-failed');
  const content = result.content;
  if (content === undefined || content === null) return '';
  if (!Array.isArray(content)) throw new ServiceError('invalid-tool-result');
  const texts: string[] = [];
  for (const item of content) {
    if (!isJsonObject(item) || item.type !== 'text' || typeof item.text !== 'string') {
      throw new ServiceError('invalid-tool-result');
    }
    texts.push(item.text);
  }
  return texts.join('\n');
}

/** The tool's execute callback: one `callTool` on the connection it was converted from. */
function executeOf(connection: McpConnection, mcpName: string): ToolDefinition['execute'] {
  return async args => {
    const result = await connection.client.callTool({
      name: mcpName,
      ...(isJsonObject(args) ? { arguments: args } : {}),
    });
    return textResult(result);
  };
}

/** Convert one connection's listed tools into registered definitions.

    Names gain the declared prefix. Reserved names and registration conflicts
    keep their existing local refusals. A listed tool with no name refuses
    with that prefix and `mcp-tool-without-name`; `serverId` stays on the
    `sources` identity only. `sources` carries the stable
    `mcp:<launch command>:<tool name>` identity — identical across refreshes
    of the same declaration — and `replay` is `unsafe`. `parse` stays unset.
    String results pass through `toModel` as text, matching the joined MCP
    content the model should see. */
export function convertFace(connection: McpConnection, source: McpToolSource): ToolDefinition[] {
  const face: ToolDefinition[] = [];
  for (const tool of connection.tools) {
    const mcpName = tool.name;
    if (typeof mcpName !== 'string' || mcpName.length === 0) {
      throw new ServiceError('invalid-channel', 400, {
        toolSource: source.namePrefix,
        reason: 'mcp-tool-without-name',
      });
    }
    const name = `${source.namePrefix}${mcpName}`;
    const description = tool.description;
    if (typeof description !== 'string' || description.length === 0) {
      throw new ServiceError('invalid-channel', 400, { tool: name, reason: 'mcp-tool-without-description' });
    }
    face.push(defineTool({
      name,
      description,
      parameters: parametersOf(tool, name),
      execute: executeOf(connection, mcpName),
      toModel: value => typeof value === 'string' ? value : JSON.stringify(value),
      sources: [`mcp:${connection.serverId}:${mcpName}`],
      replay: 'unsafe',
    }));
  }
  return face;
}
