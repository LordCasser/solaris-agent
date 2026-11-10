import { Client, StreamableHTTPClientTransport, type CallToolResult } from '@modelcontextprotocol/client';
import type { Json, ModelTool } from './types.js';
import { argumentParser, SYSTEM_TOOLS, type ToolContext, type ToolDefinition, type ToolResult } from './definitions/tools.js';
import { bounded, freeze, json, keys, positive, ServiceError, validChannel } from './util.js';

export type McpToolConfig = ModelTool & {
  replay?: 'safe' | 'never';
  sources?: readonly string[];
  maxModelOutputBytes?: number;
  mcp: { url: string; tool: string; credentialRef?: string };
  resolveCredential?: (principal: ToolContext['principal'], reference: string, signal: AbortSignal) => Promise<string> | string;
};

function remaining(context: ToolContext): number {
  const ms = context.deadlineAt - Date.now();
  if (ms <= 0) throw new ServiceError('timeout', 503);
  return ms;
}

function safeFailure(context: ToolContext, code = 'mcp-failed'): never {
  if (context.signal.aborted) {
    const reason = context.signal.reason;
    if (reason instanceof ServiceError) throw reason;
    throw new ServiceError('mcp-aborted', 503);
  }
  if (context.deadlineAt <= Date.now()) throw new ServiceError('timeout', 503);
  throw new ServiceError(code, 503);
}

function canonical(value: Json): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object') {
    return `{${Object.keys(value).sort().map(key => `${JSON.stringify(key)}:${canonical(value[key]!)}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

function toolData(result: CallToolResult): ToolResult {
  const content: { type: 'text'; text: string }[] = [];
  for (const item of result.content) {
    if (item.type !== 'text' || typeof item.text !== 'string') throw new ServiceError('mcp-invalid-result', 502);
    content.push({ type: 'text', text: item.text });
  }
  const data = json({
    ...(result.structuredContent !== undefined ? { structuredContent: result.structuredContent } : {}),
    content,
  }) as Json;
  return { data, ...(result.isError ? { isError: true } : {}) };
}

export function defineMcpTool(config: McpToolConfig): ToolDefinition {
  keys(config, ['name', 'description', 'parameters', 'replay', 'sources', 'maxModelOutputBytes', 'mcp', 'resolveCredential']);
  keys(config.mcp, ['url', 'tool', 'credentialRef']);
  validChannel(config.name);
  if ((config.name === 'read_artifact' || config.name === 'end'||SYSTEM_TOOLS.includes(config.name))) throw new ServiceError('reserved-tool-name');
  if (typeof config.description !== 'string' || !config.description || typeof config.mcp.tool !== 'string' || !config.mcp.tool) throw new ServiceError('invalid-tool');
  if (config.replay !== undefined && config.replay !== 'safe' && config.replay !== 'never') throw new ServiceError('invalid-tool-replay');
  if (config.maxModelOutputBytes !== undefined) positive(config.maxModelOutputBytes);
  const sources = config.sources ?? [];
  if (!Array.isArray(sources) || sources.some(source => typeof source !== 'string' || !source) || new Set(sources).size !== sources.length) throw new ServiceError('invalid-tool-sources');
  if (config.resolveCredential !== undefined && typeof config.resolveCredential !== 'function') throw new ServiceError('invalid-tool');
  if (config.mcp.credentialRef !== undefined && (typeof config.mcp.credentialRef !== 'string' || !config.mcp.credentialRef)) throw new ServiceError('invalid-auth');
  if (config.mcp.credentialRef && !config.resolveCredential) throw new ServiceError('invalid-auth');
  let url: URL;
  try { url = new URL(config.mcp.url); } catch { throw new ServiceError('invalid-tool'); }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.hash) throw new ServiceError('invalid-tool');

  const parameters = json(config.parameters) as ModelTool['parameters'];
  const parseArguments = argumentParser(parameters, value => value as Json);
  const mcp = json({ url: url.toString(), tool: config.mcp.tool, ...(config.mcp.credentialRef ? { credentialRef: config.mcp.credentialRef } : {}) });

  const definition: ToolDefinition = {
    name: config.name,
    description: config.description,
    parameters,
    replay: config.replay ?? 'never',
    sources: json(sources),
    ...(config.maxModelOutputBytes !== undefined ? { maxModelOutputBytes: config.maxModelOutputBytes } : {}),
    mcp,
    parseArguments,
    execute: () => { throw new ServiceError('mcp-not-bound', 503); },
    bind: async (context: ToolContext) => {
      context.signal.throwIfAborted();
      let bearer: string | undefined;
      if (config.mcp.credentialRef) {
        if (!config.resolveCredential) throw new ServiceError('invalid-auth');
        try {
          bearer = await bounded(
            signal => config.resolveCredential!(context.principal, config.mcp.credentialRef!, signal),
            remaining(context), context.signal,
          );
        } catch { safeFailure(context, 'mcp-auth-failed'); }
        if (typeof bearer !== 'string' || !bearer) throw new ServiceError('mcp-auth-failed', 503);
      }
      let closed = false;
      let invalidated = false;
      const client = new Client({ name: 'solaris-agent', version: '0.1.0' }, {
        versionNegotiation: { mode: 'legacy' },
        inputRequired: { autoFulfill: false },
      });
      const transport = new StreamableHTTPClientTransport(url, {
        requestInit: { redirect: 'error', ...(bearer ? { headers: { authorization: `Bearer ${bearer}` } } : {}) },
        fetch: (input, init) => {
          const ms = Math.max(1, Math.min(60_000, context.deadlineAt - Date.now()));
          const signals = [AbortSignal.timeout(ms), context.signal, ...(init?.signal ? [init.signal] : [])];
          return fetch(input, { ...init, redirect: 'error', signal: AbortSignal.any(signals) });
        },
        redirectPolicy: 'same-origin',
        reconnectionOptions: { maxRetries: 0, initialReconnectionDelay: 0, maxReconnectionDelay: 0, reconnectionDelayGrowFactor: 1 },
        onInsufficientScope: 'throw',
        maxStepUpRetries: 0,
      });
      const closeTransport = transport.close.bind(transport);
      let closePromise: Promise<void> | undefined;
      const dispose = async () => {
        if (closePromise) return closePromise;
        closed = true;
        closePromise = (async () => {
          const close = client.close().catch(() => closeTransport().catch(() => {}));
          await Promise.race([close, new Promise<void>(resolve => {
            const timer = setTimeout(resolve, 500);
            timer.unref?.();
          })]);
        })();
        return closePromise;
      };

      client.setNotificationHandler('notifications/tools/list_changed', () => { invalidated = true; });

      try {
        context.signal.throwIfAborted();
        await client.connect(transport, { signal: context.signal, timeout: remaining(context), maxTotalTimeout: remaining(context) });
        const oldClose = transport.onclose;
        transport.onclose = () => { closed = true; oldClose?.(); };
        const oldTransportError = transport.onerror;
        transport.onerror = error => { closed = true; oldTransportError?.(error); };
        const oldClientClose = client.onclose;
        client.onclose = () => { closed = true; oldClientClose?.(); };
        const oldClientError = client.onerror;
        client.onerror = error => { closed = true; oldClientError?.(error); };
        const listed = await client.listTools({}, { signal: context.signal, timeout: remaining(context), maxTotalTimeout: remaining(context), cacheMode: 'bypass' });
        assertSnapshot(listed.tools, config.mcp.tool, parameters, context);
        return bound(client, dispose, () => closed, () => invalidated, context, config.mcp.tool, parseArguments);
      } catch (error) {
        await dispose();
        if (error instanceof ServiceError && ['invalid-tool-schema', 'mcp-tool-unavailable', 'timeout'].includes(error.code)) throw error;
        safeFailure(context, 'mcp-failed');
      }
    },
  };
  return freeze(definition);
}

function assertSnapshot(tools: readonly { name: string; inputSchema: unknown }[], name: string, parameters: ModelTool['parameters'], context: ToolContext): void {
  const remote = tools.find(tool => tool.name === name);
  if (!remote) throw new ServiceError('mcp-tool-unavailable', 503);
  try {
    if (canonical(json(remote.inputSchema) as Json) !== canonical(parameters as Json)) throw new ServiceError('mcp-tool-unavailable', 503);
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'mcp-tool-unavailable') throw error;
    safeFailure(context, 'mcp-tool-unavailable');
  }
}

function bound(
  client: Client,
  dispose: () => Promise<void>,
  isClosed: () => boolean,
  isInvalidated: () => boolean,
  context: ToolContext,
  tool: string,
  parseArguments: ToolDefinition['parseArguments'],
): { execute(args: Json): Promise<ToolResult>; close(): Promise<void> } {
  return {
    close: dispose,
    async execute(args: Json): Promise<ToolResult> {
      if (isClosed() || isInvalidated()) throw new ServiceError('mcp-connection-changed', 503);
      const timeout = remaining(context);
      const parsed = parseArguments(args);
      let result: CallToolResult;
      try {
        result = await client.request({ method: 'tools/call', params: { name: tool, arguments: parsed as Record<string, unknown> } }, {
          signal: context.signal,
          timeout,
          maxTotalTimeout: timeout,
        }) as CallToolResult;
      } catch {
        safeFailure(context);
      }
      if (isClosed() || isInvalidated()) throw new ServiceError('mcp-connection-changed', 503);
      try { return toolData(result!); }
      catch { safeFailure(context, 'mcp-invalid-result'); }
    },
  };
}
