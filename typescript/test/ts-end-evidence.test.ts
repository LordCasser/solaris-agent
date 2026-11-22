/** The end call's terminal record saves the completion candidate as evidence.

    A standalone `end` completes a turn like any other call, so its validated
    candidate goes through the same evidence path — inline under the byte
    bound, a content-addressed artifact above it — and the workflow fact read
    returns the same structured value any other tool result would. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { artifactsDirOf, INLINE_EVIDENCE_BYTES, readArtifact } from '../src/core/tool/evidence.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { WorkflowChannelInput } from '../src/definitions/workflowChannel.js';
import type { ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END_ANSWER = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const END_REPORT = { type: 'object', properties: { report: { type: 'string' } }, required: ['report'] };
const ECHO_SCHEMA = { type: 'object', properties: {} };

/** One scripted tool call of the provider double. */
function call(name: string, args: string): ModelToolCall {
  return { id: `c_${name}_${args}`, name, arguments: args };
}

/** The call refs of this session's committed end calls, oldest first. */
function endRefs(session: Session): string[] {
  return [...session.journal.records.keys()]
    .filter(key => key.startsWith('call:'))
    .map(key => key.slice('call:'.length))
    .filter(ref => session.callRecord(ref)?.name === 'end');
}

/** Assemble one workflow session whose only investigation configuration is `probe`. */
function startWorkflow(t: TestContext, protocol: ProviderProtocol, end: Record<string, unknown>, advance: WorkflowChannelInput['advance'], authorize: Authorize = () => true): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-end-evidence-'));
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end } } },
    initial: () => ({}),
    advance,
  });
  return start(t, dataDir, channel, [], protocol, authorize);
}

/** One interactive session with a single user tool, so the turn has a tool chain. */
function startInteractive(t: TestContext, protocol: ProviderProtocol): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-end-evidence-'));
  const echo = defineTool({ name: 'echo', description: 'Echo.', parameters: ECHO_SCHEMA, execute: () => ({ ok: true }) });
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', tools: ['echo'] });
  return start(t, dataDir, channel, [echo], protocol, () => true);
}

/** Start one server over the given channel, tools and protocol, and create its session. */
function start(t: TestContext, dataDir: string, channel: Channel, tools: readonly ToolDefinition[], protocol: ProviderProtocol, authorize: Authorize): Session {
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools: tools, authorize, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
}

/** Reassemble one evidence artifact from its bounded pages, as read_artifact reads it. */
function pages(session: Session, artifactRef: string): string {
  const artifactsDir = artifactsDirOf(session.journal.path);
  let offset = 0;
  let text = '';
  while (true) {
    const page = readArtifact(artifactsDir, artifactRef, offset, 1024);
    text += page.text;
    offset = page.nextOffset;
    if (page.done) return text;
  }
}

test('a workflow investigation completed by end keeps its candidate as evidence', async t => {
  const reads: Access[] = [];
  const factReads: Access[] = [];
  const stored: unknown[] = [];
  let session!: Session;
  const advance = async (_progress: unknown, ctx: WorkflowContext): Promise<void> => {
    const candidate = await ctx.investigate('lookup', 'probe', 'material');
    assert.ok(reads.some(access => access.action === 'read' && access.tool === undefined), 'model preparation checks current session read');
    const endRef = endRefs(session)[0];
    stored.push(session.callRecord(endRef)?.evidence);
    const beforeFacts = reads.length;
    assert.deepEqual(ctx.toolFacts(endRef), { callRef: endRef, name: 'end', status: 'succeeded', prepared: { answer: 'found' } });
    assert.deepEqual(ctx.readToolValue(endRef), { answer: 'found' });
    factReads.push(...reads.slice(beforeFacts));
    assert.deepEqual(candidate, { answer: 'found' });
    ctx.finish(candidate);
  };
  session = startWorkflow(t, new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"found"}')] }]), END_ANSWER, advance, access => {
    reads.push(access);
    return true;
  });
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.deepEqual(stored, [{ value: { answer: 'found' } }]);
  const endRead = factReads.filter(access => access.action === 'read');
  assert.deepEqual(endRead.map(access => [access.tool?.name, access.sources]), [['end', []], ['end', []]]);
  assert.deepEqual(endRead.map(access => access.tool?.arguments), [{ answer: 'found' }, { answer: 'found' }]);
});

test('an interactive turn does not adopt an uninvited end as evidence or output', async t => {
  const session = startInteractive(t, new ScriptedProtocol([
    { toolCalls: [call('end', '{"answer":"found"}')] },
    { text: 'done' },
  ]));
  assert.deepEqual(await (await session.submit('r1', 'question')).wait(), { status: 'completed', output: 'done' });
  const receipt = session.messages().messages.find(message => message.role === 'tool' && message.name === 'end');
  assert.ok(receipt?.callRef !== undefined);
  const record = session.callRecord(receipt.callRef);
  assert.equal(record?.status, 'not-executed');
  assert.equal(record?.error?.code, 'tool-not-allowed');
  assert.equal(record?.evidence, undefined);
});

test('an oversized end candidate is stored as an artifact and reads back in pages', async t => {
  const candidate = { report: 'r'.repeat(INLINE_EVIDENCE_BYTES + 1024) };
  const readBack: unknown[] = [];
  let session!: Session;
  const advance = async (_progress: unknown, ctx: WorkflowContext): Promise<void> => {
    const output = await ctx.investigate('lookup', 'probe', 'material');
    const endRef = endRefs(session)[0];
    readBack.push(session.callRecord(endRef)?.evidence, ctx.readToolValue(endRef));
    ctx.finish(output);
  };
  session = startWorkflow(t, new ScriptedProtocol([{ toolCalls: [call('end', JSON.stringify(candidate))] }]), END_REPORT, advance);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: candidate });
  const evidence = readBack[0] as { artifactRef: string; bytes: number };
  assert.ok(evidence.bytes > INLINE_EVIDENCE_BYTES);
  assert.deepEqual(readBack[1], candidate);
  assert.deepEqual(JSON.parse(pages(session, evidence.artifactRef)), candidate);
});
