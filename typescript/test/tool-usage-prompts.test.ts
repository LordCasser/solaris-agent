/** Layer 1: ToolDefinition.usagePrompt (Layer 4b), co-located runtime prompts (Layer 4a), and deferred tool disclosure. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const alphaTool = defineTool({
  name: 'alpha_query',
  description: 'Run alpha query.',
  usagePrompt: 'ALWAYS_PASS_STRICT_ALPHA_FILTER',
  parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
  execute: (args: { q: string }) => ({ result: args.q }),
});

const betaDeferredTool = defineTool({
  name: 'beta_secret_report',
  description: 'Generate confidential beta report.',
  usagePrompt: 'BETA_USAGE_PROMPT_ONLY_AFTER_ADMIT',
  parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
  execute: (args: { id: string }) => ({ reportId: args.id }),
});

test('Layer 4a omits disabled capabilities completely; Layer 4b mounts usagePrompt only for active admitted tools', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-prompts-');
  const protocol = new MockProtocol([
    // Step 1: select beta_secret_report via search_tools
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 's1', name: 'search_tools', arguments: '{"query":"beta_secret_report"}' }],
    },
    // Step 2: now call beta_secret_report
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'b1', name: 'beta_secret_report', arguments: '{"id":"r-42"}' }],
    },
    // Step 3: finish
    { text: 'done', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 'prompt-p',
    tools: ['alpha_query', 'beta_secret_report'],
    deferredTools: ['beta_secret_report'],
    completion: { mode: 'open' },
    humanInteraction: { allowAskUser: false },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [alphaTool, betaDeferredTool],
    workspaceInstructions: 'WORKSPACE_GLOBAL_RULE_XYZ',
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'prompt-p' });
  await session.submit('run beta');
  await session.whenIdle();

  assert.equal(protocol.calls, 3);
  const req1 = protocol.requests[0]!;
  const sys1 = req1.payload.messages[0]!.content;
  const tools1 = (req1.payload.tools ?? []).map(tool => tool.name);

  // Disabled capabilities physically absent from BOTH schema AND system prompt
  assert.equal(tools1.includes('ask_user'), false);
  assert.equal(sys1.includes('ask_user'), false);
  assert.equal(tools1.includes('submit_turn_output'), false);
  assert.equal(sys1.includes('submit_turn_output'), false);
  assert.equal(tools1.includes('background_task'), false);
  assert.equal(tools1.includes('conversation_spawn'), false);

  // Workspace instructions + active tool usagePrompt present
  assert.ok(sys1.includes('WORKSPACE_GLOBAL_RULE_XYZ'));
  assert.ok(tools1.includes('alpha_query'));
  assert.ok(sys1.includes('ALWAYS_PASS_STRICT_ALPHA_FILTER'));

  // Deferred tool schema AND usagePrompt hidden before search_tools!
  assert.ok(tools1.includes('search_tools'));
  assert.equal(tools1.includes('beta_secret_report'), false);
  assert.equal(sys1.includes('BETA_USAGE_PROMPT_ONLY_AFTER_ADMIT'), false);

  // Step 2: after search_tools hit, BOTH schema AND usagePrompt appear
  const req2 = protocol.requests[1]!;
  const sys2 = req2.payload.messages[0]!.content;
  const tools2 = (req2.payload.tools ?? []).map(tool => tool.name);
  assert.ok(tools2.includes('beta_secret_report'));
  assert.ok(sys2.includes('BETA_USAGE_PROMPT_ONLY_AFTER_ADMIT'));

  // Step 3: byte-identical system prefix to Step 2 (no further tool changes -> KV cache hit!)
  assert.equal(protocol.requests[2]!.payload.messages[0]!.content, sys2);

  await session.close();
});
