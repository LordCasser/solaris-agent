/** Workflow `readOutput` receives the whole checkpoint state, not one field. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const SUBMITTED = {
  question: 'q',
  ticket: 0,
  nested: { ok: false },
  note: null,
};

test('readOutput second argument is the whole workflow state', async (t: TestContext) => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-read-output-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineWorkflowChannel({
      name: 'flow',
      version: '1',
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
      initial: content => JSON.parse(content) as unknown,
      advance: (_progress: WorkflowProgress, ctx: WorkflowContext) => {
        ctx.finish({ done: true });
      },
      readOutput: (output, state) => ({ output, state }),
    })],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', JSON.stringify(SUBMITTED));
  assert.deepEqual(await submission.wait(), {
    status: 'completed',
    output: { output: { done: true }, state: SUBMITTED },
  });
});
