/** Deferred discovery and admission, bounded prompt projection, and skill search ranking. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { createAgentServer, defineTool, estimateInputTokens, type ModelRequest } from '../src/index.js';
import { extractRowMeta } from '../src/records/metaIndex.js';
import { SEARCH_TOOLS_TOOL } from '../src/runtime/context/registry.js';
import { searchDeferredTools } from '../src/runtime/context/discovery.js';
import { buildDeferredToolCatalog } from '../src/runtime/context/request.js';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { deriveAdmittedDeferredTools } from '../src/surface/toolPool.js';
import { DEFAULT_PROVIDER, makeProfile, MockProtocol, tempDataDir } from './fakes.js';

function call(id: string, name: string, args: unknown) {
  return { id, name, arguments: JSON.stringify(args) };
}

function receipt(request: ModelRequest, id: string) {
  const message = request.payload.messages.find(message => message.role === 'tool' && message.callId === id);
  assert.ok(message);
  return JSON.parse(message.content);
}

function catalog(request: ModelRequest): string {
  const guidance = request.payload.messages[0]?.content.match(/<deferred_tools\b[\s\S]*?<\/deferred_tools>/);
  assert.ok(guidance);
  return guidance[0];
}

test('discovery and invalid selection leave schemas hidden, while exact and ordered selections survive cold open', async t => {
  const dataDir = tempDataDir(t);
  const alpha = 'mcp__alpha__read_status';
  const zeta = 'mcp__zeta__read_status';
  const omega = 'mcp__zeta__other';
  const never = 'mcp__zeta__never';
  let executions = 0;
  const tool = (name: string, description: string) => defineTool({
    name, description,
    parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] },
    usagePrompt: 'USAGE_ONLY_AFTER_' + name,
    execute: () => ({ executions: ++executions }),
  });
  const options = {
    dataDir,
    profiles: [makeProfile({ toolPool: { mode: 'dynamic', groups: ['mcp:*'] } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'test-key',
    toolGroups: {
      'mcp:alpha': { kind: 'mcp', tools: [tool(alpha, 'Read the alpha status.')] },
      'mcp:zeta': { kind: 'mcp', tools: [
        tool('aardvark', 'Confidential <read & inspect> ' + zeta),
        tool(zeta, 'Read the zeta status.'),
        tool(omega, 'Another action.'),
        tool(never, 'Keep this tool deferred.'),
      ] },
    },
  };

  const protocol = new MockProtocol([
    { toolCalls: [
      call('fuzzy', 'search_tools', { query: 'confidential' }),
      call('ambiguous', 'search_tools', { query: 'read_status', limit: 1 }),
      call('folded-id', 'search_tools', { query: zeta.toUpperCase(), limit: 1 }),
      call('folded-short', 'search_tools', { query: 'READ_STATUS', group: 'mcp:zeta' }),
      call('unknown', 'search_tools', { names: [never, 'missing'] }),
      call('mixed', 'search_tools', { query: '*', names: [never] }),
      call('out-of-range', 'search_tools', { query: '*', limit: 21 }),
      call('field', 'search_tools', { query: '*', unexpected: true }),
      call('guess', never, { value: 'not selected' }),
    ] },
    { toolCalls: [call('exact', 'search_tools', { query: 'read_status', group: 'mcp:zeta', limit: 1 })] },
    { toolCalls: [call('ordered', 'search_tools', { names: [omega, alpha, omega] })] },
    { toolCalls: [
      call('repeat', 'search_tools', { names: [omega, zeta] }),
      call('execute', omega, { value: 'test' }),
    ] },
    { text: 'done' },
  ]);
  const server = await createAgentServer({ ...options, protocol });
  t.after(() => server.close());
  const session = await server.createSession({ profileId: 'main' });
  await session.submit('Discover and select deferred tools');
  await session.whenIdle();

  const [initial, discovered, scoped, selected, executed] = protocol.requests;
  assert.ok(initial && discovered && scoped && selected && executed);
  assert.match(catalog(initial), /mode="inline" total="5"/);
  assert.match(catalog(initial), /Confidential &lt;read &amp; inspect&gt;/);
  assert.equal(catalog(initial).includes('USAGE_ONLY_AFTER'), false);
  assert.equal(catalog(initial).includes('required'), false);
  assert.equal(catalog(initial), catalog(executed));

  assert.deepEqual(receipt(discovered, 'fuzzy'), {
    tools: [{ name: 'aardvark', group: 'mcp:zeta', kind: 'mcp', description: 'Confidential <read & inspect> ' + zeta }],
    admitted: [],
    totalMatched: 1,
  });
  assert.deepEqual(receipt(discovered, 'ambiguous'), {
    tools: [{ name: alpha, group: 'mcp:alpha', kind: 'mcp', description: 'Read the alpha status.' }],
    admitted: [],
    totalMatched: 3,
  });
  assert.equal(receipt(discovered, 'folded-id').tools[0].name, zeta);
  assert.equal(receipt(discovered, 'folded-id').totalMatched, 2);
  assert.deepEqual(receipt(discovered, 'folded-id').admitted, []);
  assert.deepEqual(receipt(discovered, 'folded-short').admitted, []);
  for (const id of ['unknown', 'mixed', 'out-of-range', 'field']) {
    assert.equal(receipt(discovered, id).error.code, 'invalid-arguments');
  }
  assert.deepEqual(receipt(discovered, 'mixed').error.details, {
    field: 'names',
    reason: 'mutually-exclusive',
    unexpectedKeys: ['query'],
  });
  assert.deepEqual(receipt(discovered, 'field').error.details, {
    reason: 'unexpected-keys',
    unexpectedKeys: ['unexpected'],
  });
  assert.deepEqual(receipt(discovered, 'unknown').error.details, {
    field: 'names',
    name: 'missing',
  });
  assert.deepEqual(receipt(discovered, 'out-of-range').error.details, {
    field: 'limit',
  });
  assert.equal(receipt(discovered, 'guess').error.code, 'unknown-tool');
  assert.deepEqual(discovered.payload.tools?.map(tool => tool.name), ['search_tools', 'read_artifact']);
  assert.deepEqual(receipt(scoped, 'exact').admitted, [zeta]);
  assert.equal(receipt(scoped, 'exact').totalMatched, 2);
  assert.deepEqual(receipt(selected, 'ordered').admitted, [omega, alpha]);
  assert.deepEqual(receipt(executed, 'repeat').admitted, [omega, zeta]);
  assert.deepEqual(receipt(executed, 'execute'), { executions: 1 });
  assert.deepEqual(executed.payload.tools?.slice(-3).map(tool => tool.name), [zeta, omega, alpha]);
  assert.match(executed.payload.messages[0]!.content, new RegExp('USAGE_ONLY_AFTER_' + zeta));

  const journal = getSessionJournalForInternal(session);
  const firstRequest = [...journal.records].find(([key]) => key.startsWith('request:'))?.[1] as {
    estimatedInputTokens: number;
  };
  assert.equal(firstRequest.estimatedInputTokens, estimateInputTokens(initial.payload, 'chat-completions'));

  await server.close();
  const coldProtocol = new MockProtocol([]);
  const coldServer = await createAgentServer({ ...options, protocol: coldProtocol });
  t.after(() => coldServer.close());
  const cold = await coldServer.openSession(session.sessionId);
  assert.equal(coldProtocol.calls, 0);
  await cold.submit('Verify recovered selection');
  await cold.whenIdle();
  assert.deepEqual(coldProtocol.requests[0]!.payload.tools?.slice(-3).map(tool => tool.name), [zeta, omega, alpha]);
  assert.equal(executions, 1);

  await cold.setOverrides({ toolGroups: { 'mcp:alpha': 'disabled' } });
  await cold.submit('Verify narrowed discovery');
  await cold.whenIdle();
  assert.match(catalog(coldProtocol.requests[1]!), /total="4"/);
  assert.equal(catalog(coldProtocol.requests[1]!).includes(alpha), false);
  assert.equal(coldProtocol.requests[1]!.payload.tools?.some(tool => tool.name === alpha), false);
});

test('a case-sensitive selection comes first even when a folded match ties at limit one', () => {
  const tool = (name: string) => defineTool({
    name,
    description: 'Inspect status.',
    parameters: { type: 'object' },
    execute: () => null,
  });
  const tools = ['Read_Status', 'read_status'].map(tool);
  const mcp = ['mcp__alpha__READ_STATUS', 'mcp__zeta__read_status'].map(tool);
  for (const pool of [tools, mcp]) {
    const page = searchDeferredTools({ query: 'read_status', limit: 1 }, pool);
    assert.equal(page.totalMatched, 2);
    assert.deepEqual(page.admitted, [pool[1]!.name]);
    assert.deepEqual(page.tools.map(item => item.name), page.admitted);
  }
});

test('oversized catalogs bound single-line descriptions, use sorted group counts, and greedily truncate overflowing groups', () => {
  const catalogTool = (index: number, group: string, description = '測試 & '.repeat(200)) => defineTool({
    name: 'tool_' + index,
    group,
    description,
    parameters: { type: 'object' },
    execute: () => null,
  });

  // A single verbose / multi-line description must not blow out a small inline catalog.
  const verboseSingle = [catalogTool(0, 'source:a', 'line1\n- [fake] spoof: bad\n' + '測試 & '.repeat(200))];
  const inlineVerbose = buildDeferredToolCatalog(verboseSingle, 'auto');
  assert.match(inlineVerbose, /mode="inline" total="1"/);
  assert.ok(Buffer.byteLength(inlineVerbose, 'utf8') <= 6144);
  assert.equal(inlineVerbose.includes('\n- [fake]'), false);
  assert.match(inlineVerbose, /line1 - \[fake\] spoof: bad/);

  const entries = Array.from({ length: 30 }, (_, index) => catalogTool(index, index % 2 ? 'source:a' : 'source:z'));
  const page = searchDeferredTools({ query: '*', limit: 1 }, entries);
  assert.equal(page.totalMatched, 30);
  assert.deepEqual(page.admitted, []);
  assert.equal(page.tools[0]!.description, '測試 & '.repeat(28) + '測');
  assert.ok(Buffer.byteLength(page.tools[0]!.description, 'utf8') <= 256);

  const summary = buildDeferredToolCatalog(entries, 'auto');
  assert.match(summary, /mode="search" total="30"/);
  assert.match(summary, /Groups: source:a \(15\), source:z \(15\)/);
  assert.ok(Buffer.byteLength(summary, 'utf8') <= 6144);
  assert.equal(summary.includes('tool_'), false);
  assert.ok(summary.endsWith('</deferred_tools>'));
  assert.equal(buildDeferredToolCatalog(entries, 'always'), buildDeferredToolCatalog([], 'always'));

  const manyGroups = Array.from({ length: 100 }, (_, index) => catalogTool(index, 'source:' + 'x'.repeat(90) + index));
  const omitted = buildDeferredToolCatalog(manyGroups, 'auto');
  assert.match(omitted, /mode="search" total="100"/);
  assert.match(omitted, /\.\.\. and \d+ more/);
  assert.ok(Buffer.byteLength(omitted, 'utf8') <= 6144);
  assert.ok(omitted.endsWith('</deferred_tools>'));
});

test('search_tools exposes a flat provider-compatible schema and metaIndex prefers explicit admitted with legacy fallback', () => {
  const schema = SEARCH_TOOLS_TOOL.parameters as Record<string, unknown>;
  assert.equal(schema.type, 'object');
  assert.equal(schema.additionalProperties, false);
  assert.equal('oneOf' in schema, false);
  assert.equal('anyOf' in schema, false);
  assert.equal('not' in schema, false);
  for (const prop of Object.values(schema.properties as Record<string, unknown>)) {
    assert.equal(typeof prop, 'object');
  }

  const emptyAdmitted = extractRowMeta([
    {
      id: 'call:c_empty',
      value: {
        callRef: 'c_empty',
        conversationId: 'main',
        turnId: 't1',
        name: 'search_tools',
        status: 'succeeded',
        evidence: { value: { tools: [{ name: 'ignored' }], admitted: [], totalMatched: 1 } },
        discovery: { requestRef: 'r1', candidates: [{ name: 'ignored', fingerprint: 'fp' }] },
      },
    },
  ]);
  assert.equal(emptyAdmitted?.calls?.[0]?.admittedToolNames, undefined);

  const explicitAdmitted = extractRowMeta([
    {
      id: 'call:c_explicit',
      value: {
        callRef: 'c_explicit',
        conversationId: 'main',
        turnId: 't1',
        name: 'search_tools',
        status: 'succeeded',
        evidence: { value: { tools: [{ name: 'chosen' }], admitted: ['chosen'], totalMatched: 1 } },
      },
    },
  ]);
  assert.deepEqual(explicitAdmitted?.calls?.[0]?.admittedToolNames, ['chosen']);

  const legacyFallback = extractRowMeta([
    {
      id: 'call:c_legacy',
      value: {
        callRef: 'c_legacy',
        conversationId: 'main',
        turnId: 't1',
        name: 'search_tools',
        status: 'succeeded',
        evidence: { value: { query: 'old', matches: [{ name: 'legacy_tool' }] } },
        discovery: { requestRef: 'r1', candidates: [{ name: 'legacy_tool', fingerprint: 'fp' }] },
      },
    },
  ]);
  assert.deepEqual(legacyFallback?.calls?.[0]?.admittedToolNames, ['legacy_tool']);

  // P1-2 regression: plain Map fallback (no BranchMetaView attached) obeys identical 1.3.0 rules.
  const plainRecords = new Map<string, unknown>([
    ['call:c1', {
      callRef: 'c1',
      conversationId: 'main',
      name: 'search_tools',
      status: 'succeeded',
      evidence: { value: { tools: [{ name: 'ignored' }], admitted: [], totalMatched: 1 } },
      discovery: { requestRef: 'r1', candidates: [{ name: 'ignored', fingerprint: 'fp' }] },
    }],
    ['call:c2', {
      callRef: 'c2',
      conversationId: 'main',
      name: 'search_tools',
      status: 'succeeded',
      evidence: { value: { tools: [{ name: 'chosen' }], admitted: ['chosen'], totalMatched: 1 } },
    }],
    ['call:c3', {
      callRef: 'c3',
      conversationId: 'main',
      name: 'search_tools',
      status: 'succeeded',
      evidence: { value: { query: 'old', matches: [{ name: 'legacy_tool' }] } },
      discovery: { requestRef: 'r1', candidates: [{ name: 'legacy_tool', fingerprint: 'fp' }] },
    }],
  ]);
  const seqs: Record<string, number> = { 'call:c1': 1, 'call:c2': 2, 'call:c3': 3 };
  assert.deepEqual(
    deriveAdmittedDeferredTools(plainRecords, 'main', key => seqs[key]),
    ['chosen', 'legacy_tool'],
  );
});

test('P1-1 regression: search_tools re-evaluates live overrides and mid-step dynamic group arrival', async t => {
  const alpha = 'mcp__alpha__read_status';
  const late = 'mcp__late__ping';
  const makeTool = (name: string) => defineTool({
    name,
    description: 'Tool ' + name,
    parameters: { type: 'object' },
    execute: () => ({ ok: name }),
  });

  // Case A: group disabled mid-step while model streams -> search_tools({names}) fails 400 with zero admission.
  {
    const dataDir = tempDataDir(t);
    let sessionRef: Awaited<ReturnType<Awaited<ReturnType<typeof createAgentServer>>['createSession']>> | undefined;
    let step = 0;
    const requests: ModelRequest[] = [];
    const server = await createAgentServer({
      dataDir,
      profiles: [makeProfile({ toolPool: { mode: 'dynamic', groups: ['mcp:*'] } })],
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'test-key',
      toolGroups: { 'mcp:alpha': { kind: 'mcp', tools: [makeTool(alpha)] } },
      protocol: {
        async *stream(req) {
          requests.push(req);
          step += 1;
          if (step === 1) {
            await sessionRef!.setOverrides({ toolGroups: { 'mcp:alpha': 'disabled' } }, { scope: 'session' });
            yield {
              type: 'result',
              text: '',
              blocks: [],
              stop: 'tools',
              toolCalls: [call('admit-disabled', 'search_tools', { names: [alpha] })],
              usage: { input: 10, output: 5 },
              finalFields: ['input', 'output'],
            };
            return;
          }
          yield {
            type: 'result',
            text: 'done',
            blocks: [{ type: 'text', text: 'done' }],
            stop: 'stop',
            usage: { input: 10, output: 5 },
            finalFields: ['input', 'output'],
          };
        },
      },
    });
    t.after(() => server.close());
    sessionRef = await server.createSession({ profileId: 'main' });
    await sessionRef.submit('Try selecting a group disabled mid-step');
    await sessionRef.whenIdle();
    assert.equal(receipt(requests[1]!, 'admit-disabled').error.code, 'invalid-arguments');
    // Re-enabling later must NOT reveal any stale latched admission.
    await sessionRef.setOverrides({ toolGroups: { 'mcp:alpha': 'inherit' } }, { scope: 'session' });
    const alphaEntry = sessionRef.listTools().find(entry => entry.name === alpha);
    assert.equal(alphaEntry?.admitted, false);
  }

  // Case B: discovery='always' starts with empty deferred pool, then MCP group arrives mid-step.
  {
    const dataDir = tempDataDir(t);
    let serverRef: Awaited<ReturnType<typeof createAgentServer>> | undefined;
    let step = 0;
    const requests: ModelRequest[] = [];
    const server = await createAgentServer({
      dataDir,
      profiles: [makeProfile({ toolPool: { mode: 'dynamic', groups: ['mcp:*'], discovery: 'always' } })],
      providers: [DEFAULT_PROVIDER],
      resolveCredential: () => 'test-key',
      protocol: {
        async *stream(req) {
          requests.push(req);
          step += 1;
          if (step === 1) {
            await serverRef!.updateSurface({ toolGroups: { 'mcp:late': { kind: 'mcp', tools: [makeTool(late)] } } });
            yield {
              type: 'result',
              text: '',
              blocks: [],
              stop: 'tools',
              toolCalls: [
                call('discover-late', 'search_tools', { query: '*' }),
                call('admit-late', 'search_tools', { names: [late] }),
              ],
              usage: { input: 10, output: 5 },
              finalFields: ['input', 'output'],
            };
            return;
          }
          yield {
            type: 'result',
            text: 'done',
            blocks: [{ type: 'text', text: 'done' }],
            stop: 'stop',
            usage: { input: 10, output: 5 },
            finalFields: ['input', 'output'],
          };
        },
      },
    });
    serverRef = server;
    t.after(() => server.close());
    const session = await server.createSession({ profileId: 'main' });
    await session.submit('Discover and admit group arriving mid-step');
    await session.whenIdle();
    assert.equal(receipt(requests[1]!, 'discover-late').totalMatched, 1);
    assert.deepEqual(receipt(requests[1]!, 'admit-late').admitted, [late]);
    assert.ok(requests[1]!.payload.tools?.some(tool => tool.name === late));
  }
});

test('skill search ranks exact IDs, descriptor names and metadata coverage before pagination', async t => {
  const dataDir = tempDataDir(t);
  const skills = [
    { id: 'ops/a', name: 'Other', description: 'Inspect ops/z or deploy status.', body: 'A' },
    { id: 'ops/b', name: 'Read Events', description: 'Inspect event logs.', body: 'B' },
    { id: 'ops/c', name: 'Deploy Status Checks', description: 'Inspect recent actions.', body: 'C' },
    { id: 'ops/z', name: 'Deploy Status', description: 'Inspect releases.', whenToUse: 'Reliable deployment visibility.', body: 'Z' },
    { id: 'hidden/z', name: 'Deploy Status', description: 'Hidden skill.', body: 'HIDDEN' },
  ];
  const protocol = new MockProtocol([
    { toolCalls: [
      call('id', 'search_skills', { query: 'OPS/Z', limit: 1 }),
      call('name', 'search_skills', { query: 'deploy status', limit: 1 }),
      call('metadata', 'search_skills', { query: 'reliable' }),
    ] },
    { toolCalls: [call('load', 'load_skill', { id: 'ops/z' })] },
    { text: 'done' },
  ]);
  const server = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ knowledge: { allowedSkills: ['ops/*'], disclosure: 'search_only' } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'test-key',
    skills,
    protocol,
  });
  t.after(() => server.close());
  const session = await server.createSession({ profileId: 'main' });
  await session.submit('Find and load a skill');
  await session.whenIdle();

  const found = protocol.requests[1]!;
  assert.equal(receipt(found, 'id').totalMatched, 2);
  assert.deepEqual(receipt(found, 'id').matches.map((item: { id: string }) => item.id), ['ops/z']);
  assert.equal(receipt(found, 'name').totalMatched, 3);
  assert.deepEqual(receipt(found, 'name').matches.map((item: { id: string }) => item.id), ['ops/z']);
  assert.equal(receipt(found, 'metadata').totalMatched, 1);
  assert.equal(receipt(found, 'metadata').matches[0].id, 'ops/z');
  assert.equal(receipt(protocol.requests[2]!, 'load').content, 'Z');
});
