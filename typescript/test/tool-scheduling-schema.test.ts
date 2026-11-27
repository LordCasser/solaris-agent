/** Scheduling fields of the project 2 experiment: the published projection and the argument split.

    The experiment appends `queue_id` and `force_serial` to what the model
    sees and takes them off again before anything business-facing reads the
    arguments. This file covers the two module boundaries of that move: the
    outbound schema copy (strict schemas, `end`, system tools, MCP, unchanged
    inputs, reserved-field conflicts) and the raw-argument split (untouched
    input, strict validation on the `ArgumentError` path, the byte bound,
    business bytes kept as written, and `prepared` values that never carry a
    scheduling field).

    Driving the scheduler, refusing a queued call, and pairing it are the
    batch's concern; the channel's assembly-time conflict is
    [tool-scheduling-declaration.test.ts](tool-scheduling-declaration.test.ts). */
import assert from 'node:assert/strict';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';

import { ArgumentError, ARGUMENTS_MAX_BYTES, oversizedRaw, prepare } from '../src/core/tool/arguments.js';
import { BACKGROUND_TASK_TOOL } from '../src/core/tool/backgroundSpec.js';
import { declaresSystemSearch, searchSchema } from '../src/core/tool/discovery.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import { buildRegistry, END_TOOL, lockedEndTool, modelTools, READ_ARTIFACT_TOOL, RECALL_TOOL } from '../src/core/tool/registry.js';
import { argumentViolation } from '../src/core/tool/schema.js';
import { projectSchedulingSchema, splitSchedulingArguments } from '../src/core/tool/schedulingSchema.js';
import { convertFace, defineMcpTools } from '../src/definitions/mcpTool.js';
import { defineTool } from '../src/definitions/tool.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelTool } from '../src/llm/types.js';
import { newRef } from '../src/util/ids.js';

const LIMIT = 8;
const PAIR = ['queue_id', 'force_serial'];

function propertiesOf(tool: ModelTool): Record<string, Record<string, unknown>> {
  return (tool.parameters as Record<string, unknown>).properties as Record<string, Record<string, unknown>>;
}

function refusal(error: unknown, code: string, reason: string): error is ServiceError {
  return error instanceof ServiceError && error.code === code && error.details?.reason === reason;
}

/** The existing argument path: `ArgumentError` with the field and the expected shape. */
function argumentFailure(error: unknown, field: string, expected: string, message?: string): boolean {
  if (!(error instanceof ArgumentError)) return false;
  const details = error.details;
  return details.constraint === 'arguments' && details.field === field && details.expected === expected
    && (message === undefined || error.message === message);
}

function context(name: string): ToolContext {
  return {
    callRef: newRef(), name, requestId: newRef(), turnId: newRef(),
    configurationKey: null, generation: 0, parentConversationId: null,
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

test('each object schema ends with the two optional scheduling fields', () => {
  const tools = modelTools(buildRegistry([tool('generate_client')]));
  const projected = projectSchedulingSchema(tools, LIMIT);
  assert.equal(projected.length, 1);
  assert.equal(projected[0]?.name, 'generate_client');
  assert.equal(projected[0]?.description, 'Run generate_client.');
  const schema = projected[0]?.parameters as Record<string, unknown>;
  // The host's own keywords are kept; only the property list grows, at its end.
  assert.equal(schema.type, 'object');
  assert.equal(schema.additionalProperties, false);
  assert.deepEqual(schema.required, ['source']);
  const properties = propertiesOf(projected[0] as ModelTool);
  assert.deepEqual(Object.keys(properties), ['source', 'options', ...PAIR]);
  assert.equal(properties.options, ((tools[0]?.parameters as Record<string, unknown>).properties as Record<string, unknown>).options);
  // The range is declared where a provider can enforce it, not only described.
  assert.equal(properties.queue_id?.type, 'integer');
  assert.equal(properties.queue_id?.minimum, 1);
  assert.equal(properties.queue_id?.maximum, LIMIT);
  assert.equal(properties.queue_id?.description, 'Optional serial queue 1..8.');
  assert.equal(properties.force_serial?.type, 'boolean');
  assert.equal(properties.force_serial?.description, 'Optional serial barrier.');
  // A model that follows the published schema produces arguments it accepts, with or without the pair.
  assert.equal(argumentViolation(schema, { source: 'spec', queue_id: 3, force_serial: true }, 'arguments', '$'), null);
  assert.equal(argumentViolation(schema, { source: 'spec' }, 'arguments', '$'), null);
});

test('every published object schema carries the pair: end, the locked end and the system tools', () => {
  const end = projectSchedulingSchema(modelTools(new Map([['end', END_TOOL]])), 1)[0] as ModelTool;
  assert.deepEqual(Object.keys(end.parameters as Record<string, unknown>), ['type', 'properties']);
  assert.deepEqual(Object.keys(propertiesOf(end)), PAIR);
  assert.equal(propertiesOf(end).queue_id?.maximum, 1);
  assert.equal(propertiesOf(end).queue_id?.description, 'Optional serial queue 1..1.');
  assert.equal(propertiesOf(end).force_serial?.description, 'Optional serial barrier.');

  const locked = lockedEndTool({ type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] });
  const lockedEnd = projectSchedulingSchema(modelTools(new Map([['end', locked]])), LIMIT)[0] as ModelTool;
  assert.deepEqual((lockedEnd.parameters as Record<string, unknown>).required, ['answer']);
  assert.deepEqual(Object.keys(propertiesOf(lockedEnd)), ['answer', ...PAIR]);

  const system = [READ_ARTIFACT_TOOL, RECALL_TOOL, BACKGROUND_TASK_TOOL];
  const projected = projectSchedulingSchema(modelTools(buildRegistry(system)), LIMIT);
  assert.equal(projected.length, system.length);
  for (const [at, definition] of system.entries()) {
    const schema = projected[at]?.parameters as Record<string, unknown>;
    const original = definition.parameters as Record<string, unknown>;
    assert.deepEqual(Object.keys(propertiesOf(projected[at] as ModelTool)).slice(-PAIR.length), PAIR, definition.name);
    assert.deepEqual(schema.required, original.required, definition.name);
    assert.equal(schema.additionalProperties, original.additionalProperties, definition.name);
  }
});

test('a schema that is not an object keeps its published form', () => {
  const tools: ModelTool[] = [
    { name: 'bare', description: 'No schema.', parameters: {} },
    { name: 'text', description: 'String root.', parameters: { type: 'string' } },
    { name: 'list', description: 'Array root.', parameters: { type: 'array', items: { type: 'string' } } },
    { name: 'odd', description: 'No property list to extend.', parameters: { type: 'object', properties: null } },
  ];
  const projected = projectSchedulingSchema(tools, LIMIT);
  assert.equal(projected.length, tools.length);
  for (const [at, item] of tools.entries()) assert.equal(projected[at], item, item.name);
});

test('the frozen list is untouched and the outbound copy spells the same bytes on every attempt', () => {
  const tools = [...modelTools(buildRegistry([tool('clock')])), searchSchema()];
  const frozen = structuredClone(tools);
  const first = projectSchedulingSchema(tools, LIMIT);
  const second = projectSchedulingSchema(tools, LIMIT);
  assert.deepEqual(tools, frozen);
  assert.notEqual(first, tools);
  // Schema identity reads the frozen definition; the projected copy is not it,
  // which is why the projection belongs to the outbound copy only.
  assert.equal(declaresSystemSearch(tools), true);
  assert.equal(declaresSystemSearch(first), false);
  assert.equal(JSON.stringify(first), JSON.stringify(second));
});

test('overlap returns the same tool list and keeps host scheduling names in the arguments', () => {
  const plain = modelTools(buildRegistry([tool('generate_client')]));
  const occupied = modelTools(buildRegistry([tool('orders', {
    type: 'object', properties: { queue_id: { type: 'integer' } }, required: ['queue_id'],
  })]));
  assert.equal(projectSchedulingSchema(plain, LIMIT, 'overlap'), plain);
  assert.equal(projectSchedulingSchema(occupied, LIMIT, 'overlap'), occupied);
  assert.deepEqual(Object.keys(propertiesOf(plain[0] as ModelTool)), ['source', 'options']);
  assert.deepEqual(Object.keys(propertiesOf(occupied[0] as ModelTool)), ['queue_id']);
  const raw = '{"queue_id":3,"force_serial":true}';
  const split = splitSchedulingArguments(raw, LIMIT, 'overlap');
  assert.equal(split.raw, raw);
  assert.deepEqual(split, { raw, forceSerial: false });
  const over = 'x'.repeat(ARGUMENTS_MAX_BYTES + 1);
  assert.throws(() => splitSchedulingArguments(over, LIMIT, 'overlap'), (error: unknown) =>
    error instanceof ServiceError && error.code === 'tool-arguments-too-large');
});

test('a root that already occupies a reserved field is refused; a nested one is the host\'s own', () => {
  const occupied = [
    { type: 'object', properties: { queue_id: { type: 'integer' } } },
    { type: 'object', properties: { force_serial: { type: 'boolean' } }, required: ['force_serial'] },
    { type: 'object', properties: {}, required: ['queue_id'] },
  ];
  for (const parameters of occupied) {
    const tools = modelTools(buildRegistry([tool('bad', parameters)]));
    const before = structuredClone(tools);
    assert.throws(() => projectSchedulingSchema(tools, LIMIT), (error: unknown) => {
      if (!refusal(error, 'invalid-channel', 'reserved-scheduling-field')) return false;
      assert.equal(error.details?.tool, 'bad');
      return true;
    }, JSON.stringify(parameters));
    assert.deepEqual(tools, before);
  }
  const nested = { type: 'object', properties: { options: { type: 'object', properties: { queue_id: { type: 'integer' } } } } };
  const projected = projectSchedulingSchema(modelTools(buildRegistry([tool('nested', nested)])), LIMIT)[0] as ModelTool;
  assert.deepEqual(Object.keys(propertiesOf(projected)), ['options', ...PAIR]);
});

test('arguments without a scheduling field keep the exact string and the default flag', () => {
  for (const raw of ['{"a":1}', '{}', ' { "a" : 1 } ', '[]', 'null', '3', '"text"', 'not json', '']) {
    const split = splitSchedulingArguments(raw, LIMIT);
    assert.equal(split.raw, raw, raw);
    assert.equal(split.forceSerial, false, raw);
    assert.equal('queueId' in split, false, raw);
  }
  // Text that is not JSON, or not an object, keeps the refusals `prepare` already gives.
  const definition = tool('echo', { type: 'object', properties: { a: { type: 'integer' } } });
  const notJson = splitSchedulingArguments('not json', LIMIT).raw;
  assert.throws(() => prepare(definition, notJson), (error: unknown) => error instanceof ArgumentError && error.message === 'arguments: expected json');
  const array = splitSchedulingArguments('[]', LIMIT).raw;
  assert.throws(() => prepare(definition, array), (error: unknown) => error instanceof ArgumentError && error.message === 'arguments: expected object');
});

test('a present field leaves the text and every other byte stays', () => {
  // Where the member sits: first, middle, last, the only one, and both together.
  const placed: readonly (readonly [string, string, number | undefined, boolean])[] = [
    ['{ "queue_id" : 2 , "a" : 1 }', '{"a":1}', 2, false],
    ['{"a":1, "force_serial": true, "b":2}', '{"a":1,"b":2}', undefined, true],
    ['{"a":1, "queue_id":3}', '{"a":1}', 3, false],
    ['{ "force_serial" : false }', '{}', undefined, false],
    ['{"a":1,"queue_id":8,"force_serial":true}', '{"a":1}', 8, true],
    ['{ "2" : 2 , "1" : 1 , "queue_id" : 1 }', '{"2":2,"1":1}', 1, false],
  ];
  for (const [raw, business, queueId, forceSerial] of placed) {
    const split = splitSchedulingArguments(raw, LIMIT);
    assert.deepEqual(JSON.parse(split.raw), JSON.parse(business), raw);
    assert.deepEqual(split, { raw: split.raw, ...(queueId === undefined ? {} : { queueId }), forceSerial }, raw);
  }

  // The model's own bytes: a decoded key is the field, a quoted or nested look-alike is not.
  const exact: readonly (readonly [string, string])[] = [
    ['{"a":1,"queue_id":3}', '{"a":1}'],
    ['{"queue_id":1,"force_serial":true}', '{}'],
    ['{"queue\\u005fid":4,"a":1}', '{"a":1}'],
    ['{"options":{"queue_id":"orders","force_serial":1},"queueId":9,"Queue_id":2,"b":2,"force_serial":true,"queue_id":2,"a":1}',
      '{"options":{"queue_id":"orders","force_serial":1},"queueId":9,"Queue_id":2,"b":2,"a":1}'],
    ['{"a":"x\\"queue_id\\":9","queue_id":1,"b":{"queue_id":5},"c":"end"}', '{"a":"x\\"queue_id\\":9","b":{"queue_id":5},"c":"end"}'],
    ['{"l":["force_serial",{"queue_id":1}],"force_serial":true}', '{"l":["force_serial",{"queue_id":1}]}'],
    ['{"n":1e400,"big":12345678901234567890,"s":"\\u00e9","queue_id":1}', '{"n":1e400,"big":12345678901234567890,"s":"\\u00e9"}'],
    ['{"o":{"xs":[1e400,-1e400]},"force_serial":true}', '{"o":{"xs":[1e400,-1e400]}}'],
  ];
  for (const [raw, business] of exact) assert.equal(splitSchedulingArguments(raw, LIMIT).raw, business, raw);
});

test('the cut text keeps a value the business schema refuses', () => {
  const nullable = tool('nullable', { type: 'object', properties: { x: { enum: [null, 1] } } });
  const outside = (error: unknown): boolean => argumentFailure(error, '$.x', 'enum', 'arguments.x: outside enum');
  // No scheduling field: the existing path refuses the number.
  assert.throws(() => prepare(nullable, '{"x":1e400}'), outside);
  // With one: the business bytes are unchanged, so the refusal is the same.
  const split = splitSchedulingArguments('{"x":1e400,"queue_id":1}', LIMIT);
  assert.equal(split.raw, '{"x":1e400}');
  assert.throws(() => prepare(nullable, split.raw), outside);
  // Spelling the value again would store a `null` this schema admits.
  assert.deepEqual(prepare(nullable, JSON.stringify({ x: Number.POSITIVE_INFINITY })), { x: null });

  // The same holds for a number nested in the business value.
  const numbers = tool('measure', { type: 'object', properties: { xs: { type: 'array', items: { type: 'number' } } } });
  const nested = splitSchedulingArguments('{"xs":[1,1e400],"force_serial":true}', LIMIT);
  assert.equal(nested.raw, '{"xs":[1,1e400]}');
  const notANumber = (error: unknown): boolean => argumentFailure(error, '$.xs[1]', 'number', 'arguments.xs[1]: expected number');
  assert.throws(() => prepare(numbers, '{"xs":[1,1e400]}'), notANumber);
  assert.throws(() => prepare(numbers, nested.raw), notANumber);
});

test('the business schema, the host parse and the prepared snapshot never see the fields', () => {
  const seen: unknown[] = [];
  const strict = defineTool({
    name: 'generate_client', description: 'Generate a client.', replay: 'safe',
    parameters: { type: 'object', properties: { source: { type: 'string' } }, required: ['source'], additionalProperties: false },
    parse: value => {
      const record = value as Record<string, unknown>;
      seen.push(record);
      return { ...record, derived: true };
    },
    execute: () => 1,
  });
  const raw = '{"source":"spec","queue_id":3,"force_serial":true}';
  const split = splitSchedulingArguments(raw, LIMIT);
  const prepared = prepare(strict, split.raw);
  assert.deepEqual(seen, [{ source: 'spec' }]);
  assert.deepEqual(prepared, { source: 'spec', derived: true });
  assert.equal(argumentViolation(strict.parameters, JSON.parse(split.raw), 'arguments', '$'), null);
  // Scheduling fields are validated before the business schema: a bad queue
  // is refused here, and only a valid one leaves the business check to `prepare`.
  assert.throws(() => splitSchedulingArguments('{"source":5,"queue_id":0}', LIMIT), (error: unknown) => argumentFailure(error, '$.queue_id', 'integer 1..8'));
  const valid = splitSchedulingArguments('{"source":5,"queue_id":3}', LIMIT);
  assert.throws(() => prepare(strict, valid.raw), (error: unknown) => error instanceof ArgumentError && error.message === 'arguments.source: expected string');
  // Without the split the pair would reach the snapshot: the shared schema
  // subset does not check `additionalProperties`.
  assert.deepEqual(prepare(strict, raw), { source: 'spec', queue_id: 3, force_serial: true, derived: true });
});

test('queue_id is an integer from 1 to the queue count', () => {
  const accepted: readonly (readonly [string, number, number])[] = [
    ['{"queue_id":1}', 8, 1], ['{"queue_id":8}', 8, 8], ['{"queue_id":3.0}', 8, 3], ['{"queue_id":3e0}', 8, 3], ['{"queue_id":1}', 1, 1],
  ];
  for (const [raw, limit, queueId] of accepted) {
    assert.deepEqual(splitSchedulingArguments(raw, limit), { raw: '{}', queueId, forceSerial: false }, raw);
  }
  const rejected: readonly (readonly [string, number])[] = [
    ['{"queue_id":0}', 8], ['{"queue_id":-1}', 8], ['{"queue_id":9}', 8], ['{"queue_id":2}', 1], ['{"queue_id":-0}', 1],
    ['{"queue_id":1.5}', 8], ['{"queue_id":"3"}', 8], ['{"queue_id":true}', 8], ['{"queue_id":null}', 8],
    ['{"queue_id":{}}', 8], ['{"queue_id":[]}', 8], ['{"queue_id":1e400}', 8], ['{"queue_id":9007199254740993}', 8],
  ];
  for (const [raw, limit] of rejected) {
    assert.throws(() => splitSchedulingArguments(raw, limit), (error: unknown) =>
      // The diagnostic names the field and the shape, never the submitted value.
      argumentFailure(error, '$.queue_id', `integer 1..${limit}`, `arguments.queue_id: expected integer 1..${limit}`)
      && error instanceof ArgumentError && !error.message.includes('"3"'), raw);
  }
});

test('force_serial is a boolean, and absent means false', () => {
  assert.deepEqual(splitSchedulingArguments('{"force_serial":true}', LIMIT), { raw: '{}', forceSerial: true });
  assert.deepEqual(splitSchedulingArguments('{"force_serial":false}', LIMIT), { raw: '{}', forceSerial: false });
  for (const raw of ['{"force_serial":"true"}', '{"force_serial":"false"}', '{"force_serial":1}', '{"force_serial":0}', '{"force_serial":null}', '{"force_serial":[]}', '{"force_serial":{}}']) {
    assert.throws(() => splitSchedulingArguments(raw, LIMIT), (error: unknown) =>
      argumentFailure(error, '$.force_serial', 'boolean', 'arguments.force_serial: expected boolean'), raw);
  }
});

test('the byte bound is judged on the provider\'s original bytes', () => {
  const framed = '{"a":"","queue_id":1}';
  const padding = ARGUMENTS_MAX_BYTES - Buffer.byteLength(framed, 'utf8');
  const exact = `{"a":"${'x'.repeat(padding)}","queue_id":1}`;
  assert.equal(Buffer.byteLength(exact, 'utf8'), ARGUMENTS_MAX_BYTES);
  const split = splitSchedulingArguments(exact, LIMIT);
  assert.equal(split.queueId, 1);
  assert.equal(Buffer.byteLength(split.raw, 'utf8'), ARGUMENTS_MAX_BYTES - Buffer.byteLength(',"queue_id":1', 'utf8'));

  // One byte over the bound. Its business string still fits, so a bound that
  // was judged after the split would let the oversized call through.
  const over = `${exact} `;
  assert.equal(oversizedRaw(over), true);
  assert.equal(oversizedRaw(split.raw), false);
  assert.throws(() => splitSchedulingArguments(over, LIMIT), (error: unknown) =>
    error instanceof ServiceError && error.code === 'tool-arguments-too-large');
});

test('the end output carries no scheduling field', () => {
  const locked = lockedEndTool({ type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] });
  const candidate = prepare(locked, splitSchedulingArguments('{"answer":"done","queue_id":1,"force_serial":true}', LIMIT).raw);
  assert.deepEqual(candidate, { answer: 'done' });
  // The completion schema is open: without the split the pair would become part of the turn output.
  assert.deepEqual(prepare(locked, '{"answer":"done","queue_id":1}'), { answer: 'done', queue_id: 1 });
});

/** One in-process MCP server, reached through the real client and conversion. */
async function mcpLookup(t: TestContext): Promise<{ definition: ToolDefinition; calls: { name: string; arguments: unknown }[] }> {
  const calls: { name: string; arguments: unknown }[] = [];
  const remote = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
  remote.setRequestHandler(ListToolsRequestSchema, () => ({
    tools: [{ name: 'lookup', description: 'Look one order up.', inputSchema: { type: 'object', properties: { order: { type: 'string' } }, required: ['order'] } }],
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

test('an MCP tool publishes the pair and dispatches only the business arguments', async t => {
  const { definition, calls } = await mcpLookup(t);
  const published = projectSchedulingSchema(modelTools(buildRegistry([definition])), LIMIT)[0] as ModelTool;
  assert.equal(published.name, 'remote_lookup');
  // The listed inputSchema is kept whole; the pair follows its last property.
  assert.deepEqual(Object.keys(published.parameters as Record<string, unknown>), ['type', 'properties', 'required']);
  assert.deepEqual(Object.keys(propertiesOf(published)), ['order', ...PAIR]);
  assert.deepEqual((published.parameters as Record<string, unknown>).required, ['order']);

  const split = splitSchedulingArguments('{"order":"o-7","queue_id":2,"force_serial":true}', LIMIT);
  assert.deepEqual(split, { raw: '{"order":"o-7"}', queueId: 2, forceSerial: true });
  // Authorization and execution read this one prepared value; the wire gets it unchanged.
  const prepared = prepare(definition, split.raw);
  assert.deepEqual(prepared, { order: 'o-7' });
  assert.equal(await definition.execute(prepared, context('remote_lookup')), 'found');
  assert.deepEqual(calls, [{ name: 'lookup', arguments: { order: 'o-7' } }]);
});
