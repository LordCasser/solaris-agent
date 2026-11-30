/** Unified async scheduling schema passthrough and raw-argument byte-bound check.

    Unified async scheduling injects zero fields into tool schemas (host and MCP
    tools keep full ownership of business field names such as `queue_id` and
    `force_serial`) and passes raw JSON argument strings straight through to
    `prepare()` after checking the 1 MiB raw-argument bound. */
import assert from 'node:assert/strict';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

import { ArgumentError, ARGUMENTS_MAX_BYTES, oversizedRaw, prepare } from '../src/core/tool/arguments.js';
import { BACKGROUND_TASK_TOOL } from '../src/core/tool/backgroundSpec.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import {
  buildRegistry,
  modelTools,
  READ_ARTIFACT_TOOL,
  RECALL_CONTEXT_TOOL,
  SEARCH_TOOLS_TOOL,
} from '../src/core/tool/registry.js';
import { buildSubmitTurnOutputTool } from '../src/core/tool/submitTurnOutput.js';
import { projectSchedulingSchema, splitSchedulingArguments } from '../src/core/tool/schedulingSchema.js';
import { convertFace, defineMcpTools } from '../src/definitions/mcpTool.js';
import { defineTool } from '../src/definitions/tool.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelTool } from '../src/llm/types.js';
import { newRef } from '../src/util/ids.js';

function propertiesOf(tool: ModelTool): Record<string, Record<string, unknown>> {
  return (tool.parameters as Record<string, unknown>).properties as Record<string, Record<string, unknown>>;
}

function context(name: string): ToolContext {
  return {
    sessionId: 'sess-1',
    conversationId: 'main',
    parentConversationId: null,
    depth: 0,
    profileKey: 'default',
    turnId: newRef(),
    callId: 'c1',
    callRef: newRef(),
    name,
    signal: new AbortController().signal,
  };
}

const STRICT = {
  type: 'object',
  properties: { source: { type: 'string' }, options: { type: 'object', properties: { queue_id: { type: 'string' } } } },
  required: ['source'],
  additionalProperties: false,
};

function tool(name: string, parameters: Record<string, unknown> = STRICT): ToolDefinition {
  return defineTool({ name, description: `Run ${name}.`, parameters, replay: 'safe', execute: () => 1 });
}

test('projectSchedulingSchema is a zero-copy passthrough for ordinary, system, end, and host-owned queue_id schemas', () => {
  const plain = modelTools(buildRegistry([tool('generate_client')]));
  const occupied = modelTools(buildRegistry([tool('orders', {
    type: 'object',
    properties: { queue_id: { type: 'integer' }, force_serial: { type: 'boolean' } },
    required: ['queue_id'],
  })]));
  assert.equal(projectSchedulingSchema(plain), plain);
  assert.equal(projectSchedulingSchema(occupied), occupied);
  assert.deepEqual(Object.keys(propertiesOf(plain[0] as ModelTool)), ['source', 'options']);
  assert.deepEqual(Object.keys(propertiesOf(occupied[0] as ModelTool)), ['queue_id', 'force_serial']);

  const submit = buildSubmitTurnOutputTool({
    mode: 'strict',
    outputSchema: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] },
  });
  const submitModels = modelTools(new Map([['submit_turn_output', submit]]));
  assert.equal(projectSchedulingSchema(submitModels), submitModels);

  const systemModels = modelTools(buildRegistry([READ_ARTIFACT_TOOL, RECALL_CONTEXT_TOOL, BACKGROUND_TASK_TOOL, SEARCH_TOOLS_TOOL]));
  assert.equal(projectSchedulingSchema(systemModels), systemModels);
  assert.equal(projectSchedulingSchema(systemModels).some(t => t.name === 'search_tools'), true);
});

test('splitSchedulingArguments preserves raw argument bytes verbatim, including host queue_id and force_serial fields', () => {
  for (const raw of [
    '{"a":1}',
    '{"queue_id":3,"force_serial":true}',
    '{}',
    ' { "a" : 1 } ',
    '[]',
    'null',
    '3',
    '"text"',
    'not json',
    '',
  ]) {
    const split = splitSchedulingArguments(raw);
    assert.equal(split.raw, raw, raw);
    assert.deepEqual(split, { raw, forceSerial: false }, raw);
  }

  const hostTool = defineTool({
    name: 'orders',
    description: 'Dispatch order to host queue.',
    parameters: {
      type: 'object',
      properties: { queue_id: { type: 'integer' }, force_serial: { type: 'boolean' } },
      required: ['queue_id'],
    },
    execute: value => value,
  });
  const raw = '{"queue_id":7,"force_serial":true}';
  const split = splitSchedulingArguments(raw);
  const prepared = prepare(hostTool, split.raw);
  assert.deepEqual(prepared, { queue_id: 7, force_serial: true });

  const echo = tool('echo', { type: 'object', properties: { a: { type: 'integer' } } });
  assert.throws(() => prepare(echo, splitSchedulingArguments('not json').raw), (error: unknown) =>
    error instanceof ArgumentError && error.message === 'arguments: expected json');
  assert.throws(() => prepare(echo, splitSchedulingArguments('[]').raw), (error: unknown) =>
    error instanceof ArgumentError && error.message === 'arguments: expected object');
});

test('the 1 MiB byte bound is judged on the raw argument string', () => {
  const framed = '{"a":""}';
  const padding = ARGUMENTS_MAX_BYTES - Buffer.byteLength(framed, 'utf8');
  const exact = `{"a":"${'x'.repeat(padding)}"}`;
  assert.equal(Buffer.byteLength(exact, 'utf8'), ARGUMENTS_MAX_BYTES);
  const split = splitSchedulingArguments(exact);
  assert.equal(split.raw, exact);
  assert.equal(oversizedRaw(exact), false);

  const over = `${exact} `;
  assert.equal(oversizedRaw(over), true);
  assert.throws(() => splitSchedulingArguments(over), (error: unknown) =>
    error instanceof ServiceError && error.code === 'tool-arguments-too-large');
});

/** One in-process MCP server, reached through the real client and conversion. */
async function mcpLookup(t: TestContext): Promise<{ definition: ToolDefinition; calls: { name: string; arguments: unknown }[] }> {
  const calls: { name: string; arguments: unknown }[] = [];
  const remote = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
  remote.setRequestHandler(ListToolsRequestSchema, () => ({
    tools: [{
      name: 'lookup',
      description: 'Look one order up.',
      inputSchema: {
        type: 'object',
        properties: { order: { type: 'string' }, queue_id: { type: 'integer' } },
        required: ['order'],
      },
    }],
  }));
  remote.setRequestHandler(CallToolRequestSchema, request => {
    calls.push({ name: request.params.name, arguments: request.params.arguments });
    return { content: [{ type: 'text' as const, text: 'found' }] };
  });
  const original = mcpRuntime.stdioTransport;
  t.after(() => { mcpRuntime.stdioTransport = original; });
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, server] = InMemoryTransport.createLinkedPair();
    void remote.connect(server);
    return client;
  };
  const source = defineMcpTools({ command: ['scheduling', 'fixture'], namePrefix: 'remote_' });
  const connection = await source.connect();
  t.after(() => connection.close());
  const [definition] = convertFace(connection, source);
  if (definition === undefined) throw new Error('the fixture listed no tool');
  return { definition, calls };
}

test('an MCP tool keeps its exact inputSchema and receives business queue_id arguments unchanged', async t => {
  const { definition, calls } = await mcpLookup(t);
  const published = projectSchedulingSchema(modelTools(buildRegistry([definition])))[0] as ModelTool;
  assert.equal(published.name, 'remote_lookup');
  assert.deepEqual(Object.keys(propertiesOf(published)), ['order', 'queue_id']);
  assert.deepEqual((published.parameters as Record<string, unknown>).required, ['order']);

  const split = splitSchedulingArguments('{"order":"o-7","queue_id":2}');
  assert.deepEqual(split, { raw: '{"order":"o-7","queue_id":2}', forceSerial: false });
  const prepared = prepare(definition, split.raw);
  assert.deepEqual(prepared, { order: 'o-7', queue_id: 2 });
  assert.equal(await definition.execute(prepared, context('remote_lookup')), 'found');
  assert.deepEqual(calls, [{ name: 'lookup', arguments: { order: 'o-7', queue_id: 2 } }]);
});
