/** Real child-process fixture killed via SIGKILL by `crash-recovery-sigkill.test.ts`. */
import { createAgentServer, defineProfile, defineTool } from '../../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../../src/index.js';
import { DEFAULT_PROVIDER } from '../fakes.js';

const [mode, dataDir, sessionId] = process.argv.slice(2);
if (!mode || !dataDir || !sessionId) {
  process.stderr.write('usage: sigkill-worker <mode> <dataDir> <sessionId>\n');
  process.exit(2);
}

const provider = DEFAULT_PROVIDER;

async function main(): Promise<void> {
  if (mode === 'mid-tool') {
    const sideEffectTool = defineTool({
      name: 'charge_card',
      description: 'Non-idempotent payment.',
      parameters: { type: 'object', properties: {} },
      idempotent: false,
      execute: async () => {
        process.stdout.write('READY:mid-tool\n');
        await new Promise(() => {});
        return { charged: true };
      },
    });
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c1', name: 'charge_card', arguments: '{}' }],
        };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Crash test.',
      models: { default: 'prov/fast' },
      tools: ['charge_card'],
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [profile],
      providers: [provider],
      registeredTools: [sideEffectTool],
      resolveCredential: () => 'secret',
      protocol,
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    await session.submit('charge now');
    await new Promise(() => {});
    return;
  }

  if (mode === 'pending-approval' || mode === 'pending-approval-unexpired' || mode === 'pending-approval-short') {
    const approvalTimeoutMs = mode === 'pending-approval'
      ? 120
      : mode === 'pending-approval-short'
        ? 550
        : 30_000;
    const risky = defineTool({
      name: 'risky_op',
      description: 'Requires approval.',
      parameters: { type: 'object', properties: {} },
      approvalPolicy: 'always',
      execute: () => ({ ok: true }),
    });
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'r1', name: 'risky_op', arguments: '{}' }],
        };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Approval crash test.',
      models: { default: 'prov/fast' },
      tools: ['risky_op'],
      humanInteraction: { approvalTimeoutMs },
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [profile],
      providers: [provider],
      registeredTools: [risky],
      resolveCredential: () => 'secret',
      protocol,
      onInteraction: interaction => {
        process.stdout.write(`READY:${interaction.interactionId}\n`);
      },
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    await session.submit('do risky');
    await new Promise(() => {});
    return;
  }

  if (mode === 'pending-ask-unexpired') {
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ask1', name: 'ask_user', arguments: JSON.stringify({ question: 'Pick color?' }) }],
        };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Ask crash test.',
      models: { default: 'prov/fast' },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 30_000 },
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [profile],
      providers: [provider],
      resolveCredential: () => 'secret',
      protocol,
      onInteraction: interaction => {
        process.stdout.write(`READY:${interaction.interactionId}\n`);
      },
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    await session.submit('ask me a color');
    await new Promise(() => {});
    return;
  }

  if (mode === 'directive-and-reparent') {
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        // Stall stream so child gets SIGKILLed right after Directive + reparent commit!
        await new Promise(() => {});
      },
    };
    const rootProfile = defineProfile({
      id: 'main',
      instructions: 'Root.',
      models: { default: 'prov/fast' },
      delegation: { allowedProfiles: ['child'], maxDepth: 3, maxActiveChildren: 4 },
    });
    const childProfile = defineProfile({
      id: 'child',
      instructions: 'Child.',
      models: { default: 'prov/fast' },
      delegation: { allowedProfiles: ['child'], maxDepth: 2, maxActiveChildren: 4 },
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [rootProfile, childProfile],
      providers: [provider],
      resolveCredential: () => 'secret',
      protocol,
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    const c1 = await session.conversations.create({ conversationId: 'c1', parentId: 'main', profileId: 'child' });
    const c2 = await session.conversations.create({ conversationId: 'c2', parentId: 'c1', profileId: 'child' });
    await session.conversations.reparent(c2.id, 'main');
    const res = await session.directive('followUp', [{ type: 'message', content: 'atomic-turn' }], {
      requestId: 'idem-sigkill-1',
    });
    process.stdout.write(`READY:${res.turnId ?? 'no-turn'}\n`);
    await new Promise(() => {});
    return;
  }

  if (mode === 'queued-followup') {
    let toolStarted!: () => void;
    const toolStartedP = new Promise<void>(r => { toolStarted = r; });
    const blocker = defineTool({
      name: 'slow_block',
      description: 'Blocks Turn 1.',
      parameters: { type: 'object', properties: {} },
      execute: async () => {
        toolStarted();
        await new Promise(() => {});
        return { ok: true };
      },
    });
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'b1', name: 'slow_block', arguments: '{}' }],
        };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Queued followup crash test.',
      models: { default: 'prov/fast' },
      tools: ['slow_block'],
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [profile],
      providers: [provider],
      registeredTools: [blocker],
      resolveCredential: () => 'secret',
      protocol,
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    await session.submit('turn-1-start');
    await toolStartedP;
    await session.directive('followUp', [{ type: 'message', content: 'CRITICAL_TURN_2_MSG' }], {
      requestId: 'req-queued-2',
    });
    process.stdout.write('READY:req-queued-2\n');
    await new Promise(() => {});
    return;
  }

  if (mode === 'mixed-batch-approval') {
    let fastFinished!: () => void;
    const fastFinishedP = new Promise<void>(r => { fastFinished = r; });
    let pendingInterId!: (id: string) => void;
    const pendingInterIdP = new Promise<string>(r => { pendingInterId = r; });

    const fastDone = defineTool({
      name: 'fast_done',
      description: 'Finishes Commit 2 immediately.',
      parameters: { type: 'object', properties: {} },
      execute: () => {
        setTimeout(fastFinished, 20);
        return { fastPayload: 'FAST_OK_42' };
      },
    });
    const risky = defineTool({
      name: 'risky_op',
      description: 'Requires approval.',
      parameters: { type: 'object', properties: {} },
      approvalPolicy: 'always',
      execute: () => ({ riskyPayload: 'RISKY_OK_99' }),
    });
    const protocol: ProviderProtocol = {
      async *stream(_req: ModelRequest): AsyncGenerator<ModelEvent> {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'f1', name: 'fast_done', arguments: '{}' },
            { id: 'r1', name: 'risky_op', arguments: '{}' },
          ],
        };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Mixed batch crash test.',
      models: { default: 'prov/fast' },
      tools: ['fast_done', 'risky_op'],
      toolScheduling: { maxConcurrentTools: 2 },
      humanInteraction: { approvalTimeoutMs: 30_000 },
    });
    const server = await createAgentServer({
      dataDir,
      profiles: [profile],
      providers: [provider],
      registeredTools: [fastDone, risky],
      resolveCredential: () => 'secret',
      protocol,
      onInteraction: inter => {
        pendingInterId(inter.interactionId);
      },
    });
    const session = await server.createSession({ sessionId, profileId: 'main' });
    await session.submit('run mixed batch');
    const [interId] = await Promise.all([pendingInterIdP, fastFinishedP]);
    // Give fast_done Commit 2 a moment to flush to disk while risky_op stays pending (before Commit 3 PairReceipts!).
    await new Promise(r => setTimeout(r, 40));
    process.stdout.write(`READY:${interId}\n`);
    await new Promise(() => {});
  }
}

void main();
