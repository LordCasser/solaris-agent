/** Public MCP tool source: lazy declaration converted to uniform domain ToolDefinitions. */
import { defineTool, type ApprovalPolicy, type ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { clone, isJsonObject } from '../../util/json.js';
import { connect as connectSource, mcpRuntime, type McpConnection, type McpToolListing } from './mcp.js';

const SUBSET = ['type', 'required', 'properties', 'items', 'enum', 'description'];

/** One declared MCP server: launch command, extra env, name prefix, optional tool metadata overrides. */
export class McpToolSource {
  readonly command: readonly string[];
  readonly env: Readonly<Record<string, string>> | null;
  readonly namePrefix: string;
  readonly usagePrompts: Readonly<Record<string, string>>;
  readonly approvalPolicies: Readonly<Record<string, ApprovalPolicy<unknown>>>;
  #connection: McpConnection | null = null;

  constructor(
    command: readonly string[],
    env: Readonly<Record<string, string>> | null,
    namePrefix: string,
    usagePrompts: Readonly<Record<string, string>> = {},
    approvalPolicies: Readonly<Record<string, ApprovalPolicy<unknown>>> = {},
  ) {
    this.command = command;
    this.env = env;
    this.namePrefix = namePrefix;
    this.usagePrompts = usagePrompts;
    this.approvalPolicies = approvalPolicies;
  }

  get connection(): McpConnection | null {
    return this.#connection;
  }

  get tools(): readonly McpToolListing[] | null {
    return this.#connection?.tools ?? null;
  }

  async connect(): Promise<McpConnection> {
    if (this.#connection !== null) return this.#connection;
    const connection = await connectSource(this);
    this.#connection = connection;
    return connection;
  }

  store(connection: McpConnection): void {
    this.#connection = connection;
  }
}

export function defineMcpTools(input: {
  readonly command: readonly string[];
  readonly env?: Record<string, string>;
  readonly namePrefix?: string;
  readonly usagePrompts?: Readonly<Record<string, string>>;
  readonly approvalPolicies?: Readonly<Record<string, ApprovalPolicy<unknown>>>;
}): McpToolSource {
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
  const usagePrompts: Record<string, string> = {};
  if (input.usagePrompts !== undefined) {
    if (!isJsonObject(input.usagePrompts)) throw new ServiceError('invalid-tool');
    for (const [k, v] of Object.entries(input.usagePrompts)) {
      if (typeof v !== 'string' || v.trim() === '') throw new ServiceError('invalid-tool');
      usagePrompts[k] = v.trim();
    }
  }
  const approvalPolicies: Record<string, ApprovalPolicy<unknown>> = {};
  if (input.approvalPolicies !== undefined) {
    if (!isJsonObject(input.approvalPolicies)) throw new ServiceError('invalid-tool');
    for (const [k, v] of Object.entries(input.approvalPolicies)) {
      if (v !== 'never' && v !== 'always' && typeof v !== 'function') throw new ServiceError('invalid-tool');
      approvalPolicies[k] = v as ApprovalPolicy<unknown>;
    }
  }
  return new McpToolSource(
    [...command],
    env !== undefined && Object.keys(env).length > 0 ? { ...env } : null,
    namePrefix,
    usagePrompts,
    approvalPolicies,
  );
}

function checkSubset(schema: unknown, problems: string[], path: string): void {
  if (!isJsonObject(schema)) {
    problems.push(path);
    return;
  }
  for (const keyword of Object.keys(schema)) {
    if (!SUBSET.includes(keyword)) problems.push(`${path}.${keyword}`);
  }
  if (schema.type !== undefined && typeof schema.type !== 'string') problems.push(`${path}.type`);
  if (schema.required !== undefined && (!Array.isArray(schema.required) || schema.required.some(key => typeof key !== 'string'))) {
    problems.push(`${path}.required`);
  }
  if (schema.properties !== undefined) {
    if (!isJsonObject(schema.properties)) problems.push(`${path}.properties`);
    else {
      for (const [key, sub] of Object.entries(schema.properties)) checkSubset(sub, problems, `${path}.properties.${key}`);
    }
  }
  if (schema.items !== undefined) checkSubset(schema.items, problems, `${path}.items`);
  if (schema.enum !== undefined && !Array.isArray(schema.enum)) problems.push(`${path}.enum`);
}

function parametersOf(tool: McpToolListing, name: string): Record<string, unknown> {
  const schema = tool.inputSchema;
  if (schema === undefined) return { type: 'object' };
  const problems: string[] = [];
  checkSubset(schema, problems, '$');
  if (problems.length > 0) throw new ServiceError('invalid-profile', 400, { tool: name, unsupported: problems });
  if (!isJsonObject(schema) || schema.type !== 'object') {
    throw new ServiceError('invalid-profile', 400, { tool: name, unsupported: ['$.type'] });
  }
  return clone(schema);
}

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

export function convertFace(connection: McpConnection, source: McpToolSource): ToolDefinition[] {
  const face: ToolDefinition[] = [];
  for (const tool of connection.tools) {
    const mcpName = tool.name;
    if (typeof mcpName !== 'string' || mcpName.length === 0) {
      throw new ServiceError('invalid-profile', 400, { toolSource: source.namePrefix, reason: 'mcp-tool-without-name' });
    }
    const name = `${source.namePrefix}${mcpName}`;
    const description = tool.description;
    if (typeof description !== 'string' || description.length === 0) {
      throw new ServiceError('invalid-profile', 400, { tool: name, reason: 'mcp-tool-without-description' });
    }
    const usagePrompt = source.usagePrompts[mcpName] ?? source.usagePrompts[name];
    const approvalPolicy = source.approvalPolicies[mcpName] ?? source.approvalPolicies[name];
    face.push(defineTool({
      name,
      description,
      kind: 'mcp',
      parameters: parametersOf(tool, name),
      ...(usagePrompt === undefined ? {} : { usagePrompt }),
      ...(approvalPolicy === undefined ? {} : { approvalPolicy }),
      execute: async args => {
        const result = await connection.client.callTool({
          name: mcpName,
          ...(isJsonObject(args) ? { arguments: args } : {}),
        });
        return textResult(result);
      },
      toModel: value => (typeof value === 'string' ? value : JSON.stringify(value)),
      replay: 'unsafe',
    }));
  }
  return face;
}
