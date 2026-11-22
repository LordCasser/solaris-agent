/** S3 execution-layer artifact ownership across a fork.

    read_artifact resolves its reference against the *selected path's* own
    committed calls before any evidence I/O, then authorizes the read as two
    facts over the producing call's sources: the read_artifact operation (so the
    host's original "no read_artifact" policy still applies) and the producer
    resource with that call's original prepared value. A sibling-only reference
    is not addressable and fails bounded, without reading a byte; an inherited
    prefix reference reads back; a same-batch producer is addressable from the
    draft before the atomic commit. */
import assert from 'node:assert/strict';
import crypto, { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { readArtifact, refFor } from '../src/core/tool/evidence.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('artifact test exceeded 3s bound')), 3_000);
    void Promise.resolve(promise).then(value => { clearTimeout(timer); resolve(value); }, error => { clearTimeout(timer); reject(error); });
  });
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-branch-artifact-'));
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await bounded(server.close());
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, options: { tools?: readonly ToolDefinition[]; authorize?: Authorize; provider?: Provider } = {}): Session {
    const channel = defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.',
      sampling: { maxOutputTokens: 256 }, tools: (options.tools ?? []).map(tool => tool.name),
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [options.provider ?? PROVIDER], registeredTools: options.tools ?? [],
      protocol, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret',
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  }

  artifacts(session: Session): string {
    return join(this.dataDir, 'chat', session.sessionId, 'artifacts');
  }
}

async function completed(session: Session, content: string): Promise<void> {
  assert.equal((await bounded((await session.submit(content, content)).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

function callRecord(session: Session, requestId: string, name: string): Record<string, unknown> {
  const found = [...session.journal.records.values()].findLast(value => {
    if (value === null || typeof value !== 'object' || !('status' in value)) return false;
    const record = value as { requestId?: unknown; name?: unknown };
    return record.requestId === requestId && record.name === name;
  });
  assert.ok(found !== undefined);
  return found as Record<string, unknown>;
}

function fork(session: Session, point: number) {
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  return session.rewind({ operationId: `fork-${point}`, pointId: points.items[point].pointId, expectedHead: points.branch });
}

function tools(name: string, args: unknown): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] };
}

test('a sibling-only artifact reference fails not-found before any byte read, and the turn continues', async t => {
  const big = { secret: `SIBLING${'x'.repeat(9000)}` };
  const siblingRef = refFor(big);
  const produce = defineTool({ name: 'produce', description: 'Make a large value.', sources: ['vault'], parameters: { type: 'object' }, execute: () => big });
  const rounds = new Map<string, number>();
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const input = request.payload.messages.findLast(message => message.role === 'user')?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if (input === 'A4' && round === 0) { yield tools('produce', {}); return; }
    if (input === 'B4' && round === 0) { yield tools('read_artifact', { artifactRef: siblingRef, offset: 0, limit: 64 }); return; }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const calls: ModelRequest[] = [];
  const counting: ProviderProtocol = { stream: (request, signal) => { calls.push(request); return protocol.stream(request, signal); } };
  const space = new Workspace(t);
  const session = space.open(counting, { tools: [produce] });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  // Probe: the sibling's bytes are present and readable, so the only reason B4
  // gets nothing is the path-ownership short-circuit — not a missing file.
  const page = readArtifact(space.artifacts(session), siblingRef, 0, 64);
  assert.ok(page.text.includes('SIBLING'));
  const a = session.messages();
  fork(session, 3);
  assert.ok(session.messages().messages.every(message => !message.content.includes('SIBLING')));
  const result = await bounded((await session.submit('B4', 'B4')).wait());
  assert.equal(result.status, 'completed');
  assert.equal(calls.length, 7, 'the bounded artifact error lets the same turn continue to a normal completion');
  const projected = session.messages();
  const receipt = projected.messages.find(message => message.name === 'read_artifact');
  assert.equal(receipt?.isError, true);
  assert.ok(receipt?.content.includes('artifact-not-found'));
  assert.ok(projected.messages.every(message => !message.content.includes('SIBLING')), 'no sibling byte reaches the public history');
  assert.deepEqual(session.messages({ branchId: a.branchId ?? '' }).messages, a.messages, 'the frozen A page is unchanged');
});

test('an inherited prefix artifact reads back on the branch under both eligibilities', async t => {
  const big = { secret: `PREFIX${'y'.repeat(9000)}` };
  const prefixRef = refFor(big);
  const produce = defineTool({ name: 'produce', description: 'Make a large value.', sources: ['vault'], parameters: { type: 'object' }, execute: () => big });
  let policy: 'allow' | 'deny-producer' | 'unknown-producer' | 'deny-operation' = 'allow';
  let authorizationPhase: 'operation' | 'producer' | null = null;
  const targetedAccesses: Access[] = [];
  const rounds = new Map<string, number>();
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const input = request.payload.messages.findLast(message => message.role === 'user')?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if (input === 'A2' && round === 0) { yield tools('produce', {}); return; }
    if (input.startsWith('B') && round === 0) {
      if (input === 'B-prod') policy = 'deny-producer';
      if (input === 'B-null') policy = 'unknown-producer';
      if (input === 'B-op') policy = 'deny-operation';
      authorizationPhase = policy === 'allow' ? null : 'operation';
      const limit = input === 'B-prod' ? 63 : input === 'B-null' ? 62 : input === 'B-op' ? 61 : 64;
      yield tools('read_artifact', { artifactRef: prefixRef, offset: 0, limit });
      return;
    }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const accesses: Access[] = [];
  const space = new Workspace(t);
  const session = space.open(protocol, { tools: [produce], authorize: access => {
    accesses.push(access);
    if (access.action !== 'read') return true;
    if (authorizationPhase === 'operation' && access.tool?.name === 'read_artifact') {
      const args = access.tool.arguments as { artifactRef?: unknown; offset?: unknown; limit?: unknown };
      const expectedLimit = policy === 'deny-producer' ? 63 : policy === 'unknown-producer' ? 62 : policy === 'deny-operation' ? 61 : null;
      if (args.artifactRef === prefixRef && args.offset === 0 && args.limit === expectedLimit) {
        targetedAccesses.push(access);
        if (policy === 'deny-operation') {
          policy = 'allow';
          authorizationPhase = null;
          return false;
        }
        authorizationPhase = 'producer';
        return true;
      }
    }
    if (authorizationPhase === 'producer' && access.tool?.name === 'produce') {
      targetedAccesses.push(access);
      const verdict = policy;
      policy = 'allow';
      authorizationPhase = null;
      if (verdict === 'deny-producer') return false;
      if (verdict === 'unknown-producer') return null;
    }
    return true;
  } });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  fork(session, 3);
  // Both eligibilities allow: the inherited prefix producer is on the branch's
  // own path, so the reference reads back its bytes.
  assert.equal((await bounded((await session.submit('B-allow', 'B-allow')).wait())).status, 'completed');
  const readReceipt = session.messages().messages.find(message => message.name === 'read_artifact');
  assert.equal(readReceipt?.isError, false);
  assert.ok(readReceipt?.content.includes('PREFIX'), 'the inherited prefix artifact is readable on the branch');

  // A denied producer resource keeps the call refusal precise while the model
  // continues to its normal answer.
  accesses.length = 0;
  targetedAccesses.length = 0;
  assert.equal((await bounded((await session.submit('B-prod', 'B-prod')).wait())).status, 'completed');
  const producerDenied = callRecord(session, 'B-prod', 'read_artifact');
  assert.equal(producerDenied.status, 'not-executed');
  assert.equal((producerDenied.error as { code?: string }).code, 'forbidden');
  assert.equal(producerDenied.evidence, undefined);
  assert.deepEqual(targetedAccesses.map(access => access.tool?.name), ['read_artifact', 'produce']);
  assert.deepEqual(targetedAccesses[0].tool?.arguments, { artifactRef: prefixRef, offset: 0, limit: 63 });
  const producerQuestion = targetedAccesses[1];
  assert.deepEqual(producerQuestion.tool, { name: 'produce', arguments: {} });
  assert.deepEqual(producerQuestion.sources, ['vault']);

  // An undecided producer resource blocks the turn. Cancel that blocked turn
  // explicitly before admitting the next branch input.
  accesses.length = 0;
  targetedAccesses.length = 0;
  assert.deepEqual(await bounded((await session.submit('B-null', 'B-null')).wait()), { status: 'blocked', code: 'authorization-unavailable' });
  const producerUndecided = callRecord(session, 'B-null', 'read_artifact');
  assert.equal(producerUndecided.status, 'not-executed');
  assert.equal((producerUndecided.error as { code?: string }).code, 'authorization-unavailable');
  assert.deepEqual(targetedAccesses.map(access => access.tool?.name), ['read_artifact', 'produce']);
  assert.deepEqual(targetedAccesses[0].tool?.arguments, { artifactRef: prefixRef, offset: 0, limit: 62 });
  assert.deepEqual(await bounded(session.cancel()), { status: 'cancelled' });

  // The original read_artifact operation denial remains effective and prevents
  // the producer resource question from being made.
  accesses.length = 0;
  targetedAccesses.length = 0;
  assert.equal((await bounded((await session.submit('B-op', 'B-op')).wait())).status, 'completed');
  const operationDenied = callRecord(session, 'B-op', 'read_artifact');
  assert.equal(operationDenied.status, 'not-executed');
  assert.equal((operationDenied.error as { code?: string }).code, 'forbidden');
  assert.equal(operationDenied.evidence, undefined);
  assert.deepEqual(targetedAccesses.map(access => access.tool?.name), ['read_artifact']);
  assert.deepEqual(targetedAccesses[0].tool?.arguments, { artifactRef: prefixRef, offset: 0, limit: 61 });
  assert.deepEqual(targetedAccesses[0].sources, ['vault']);

  const publicMessages = session.messages().messages;
  for (const denied of [producerDenied, operationDenied]) {
    const receipt = publicMessages.findLast(message => message.callRef === denied.callRef);
    assert.equal(receipt?.isError, true);
    assert.ok(receipt?.content.includes('forbidden'));
  }
});

test('a same-batch producer is addressable from the draft, keeps physical indices, and resolves a prepared-ref producer', async t => {
  const bigArg = 'q'.repeat(70_000);
  const preparedBytes = Buffer.byteLength(JSON.stringify({ q: bigArg }), 'utf8');
  assert.ok(preparedBytes > 64 * 1024 && preparedBytes < 1024 * 1024);
  const result = { secret: `BATCH${'z'.repeat(9000)}` };
  const resultRef = refFor(result);
  const produce = defineTool({ name: 'produce', description: 'Make a large value.', sources: ['vault'], parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] }, execute: () => result });
  const rounds = new Map<string, number>();
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const input = request.payload.messages.findLast(message => message.role === 'user')?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if (input.startsWith('B') && round === 0) {
      if (input === 'B-op') policy.value = 'deny-operation';
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [
        { id: randomUUID(), name: 'produce', arguments: JSON.stringify({ q: bigArg }) },
        { id: randomUUID(), name: 'read_artifact', arguments: JSON.stringify({ artifactRef: resultRef, offset: 0, limit: input === 'B-op' ? 63 : 64 }) },
      ] };
      return;
    }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const roomyProvider: Provider = {
    ...PROVIDER,
    models: PROVIDER.models.map(model => ({ ...model, contextTokens: 200_000 })),
  };
  const policy: { value: 'allow' | 'deny-operation' } = { value: 'allow' };
  const targetedAccesses: Access[] = [];
  const accesses: Access[] = [];
  const space = new Workspace(t);
  const session = space.open(protocol, { tools: [produce], provider: roomyProvider, authorize: access => {
    accesses.push(access);
    if (access.action === 'read' && access.tool?.name === 'read_artifact' && policy.value === 'deny-operation') {
      const args = access.tool.arguments as { artifactRef?: unknown; offset?: unknown; limit?: unknown };
      if (args.artifactRef === resultRef && args.offset === 0 && args.limit === 63) {
        targetedAccesses.push(access);
        policy.value = 'allow';
        return false;
      }
    }
    return true;
  } });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const aIndex = session.interactive?.history.findIndex(message => message.content === 'A4') ?? -1;
  assert.ok(aIndex > 0);
  const a = session.messages();
  fork(session, 3);
  // The producer call of this very batch is addressable from the draft before
  // the atomic commit, so the reader reads it back.
  const sameBatchResult = await bounded((await session.submit('B-allow', 'B-allow')).wait());
  assert.equal(sameBatchResult.status, 'completed', JSON.stringify({
    result: sameBatchResult,
    calls: [...session.journal.records].filter(([key]) => key.startsWith('call:')).map(([key, value]) => ({
      key,
      name: (value as { name?: unknown }).name,
      status: (value as { status?: unknown }).status,
      error: (value as { error?: unknown }).error,
      prepared: (value as { prepared?: unknown }).prepared,
    })),
  }));
  const readReceipt = session.messages().messages.find(message => message.name === 'read_artifact');
  assert.equal(readReceipt?.isError, false);
  assert.ok(readReceipt?.content.includes('BATCH'), 'the same-batch producer result reads back');
  // The producer's own prepared exceeded the inline bound, so its stored form is
  // a prepared-ref; the producer resource question must carry its resolved value.
  const producerCall = callRecord(session, 'B-allow', 'produce');
  const producerPrepared = producerCall.prepared as { preparedRef?: unknown; bytes?: unknown };
  assert.equal(typeof producerPrepared.preparedRef, 'string');
  assert.equal(producerPrepared.bytes, preparedBytes);
  const producerRead = accesses.find(access => access.action === 'read' && access.tool?.name === 'produce');
  assert.deepEqual(producerRead?.sources, ['vault']);
  assert.equal((producerRead?.tool?.arguments as { q?: string }).q, bigArg, 'the prepared-ref producer value is resolved for its read question');
  // The branch's new physical messages extend the log; they never overwrite A4.
  const projected = session.messages();
  assert.ok(projected.messages.every(message => message.content !== 'A4'));
  assert.equal(session.interactive?.history[aIndex].content, 'A4', 'the physical A4 message is untouched');
  // The read_artifact operation denial refuses the call before any producer
  // resource question; the committed call records not-executed/forbidden.
  accesses.length = 0;
  targetedAccesses.length = 0;
  assert.equal((await bounded((await session.submit('B-op', 'B-op')).wait())).status, 'completed');
  const operationDenied = callRecord(session, 'B-op', 'read_artifact');
  assert.equal(operationDenied.status, 'not-executed');
  assert.equal((operationDenied.error as { code?: string }).code, 'forbidden');
  assert.equal(operationDenied.evidence, undefined);
  assert.deepEqual(targetedAccesses.map(access => access.tool?.name), ['read_artifact']);
  assert.deepEqual(targetedAccesses[0].tool?.arguments, { artifactRef: resultRef, offset: 0, limit: 63 });
  assert.deepEqual(targetedAccesses[0].sources, ['vault']);
  const deniedReceipt = session.messages().messages.find(message => message.callRef === operationDenied.callRef);
  assert.equal(deniedReceipt?.isError, true);
  assert.ok(deniedReceipt?.content.includes('forbidden'));
  assert.deepEqual(session.messages({ branchId: a.branchId ?? '' }).messages, a.messages, 'the frozen A page is unchanged');
});

test('A4 and B4 with identical bytes get distinct p1 locators: each reads its own, sibling p1 is not-found with zero auth', async t => {
  const shared = { body: `SHARED_${'z'.repeat(9000)}` };
  const produce = defineTool({
    name: 'produce',
    description: 'Produce identical bytes with distinct branch args.',
    sources: ['vault'],
    parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
    execute: () => shared,
  });
  let a4P1 = '';
  let b4P1 = '';
  const rounds = new Map<string, number>();
  let activeSiblingRead: string | null = null;
  const siblingDispatchAuth: Access[] = [];
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    const input = request.payload.messages.filter(m => m.role === 'user').at(-1)?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if ((input === 'A4' || input === 'B4') && round === 0) {
      yield tools('produce', { tag: input });
      return;
    }
    if (input === 'B-read-own' && round === 0) {
      yield tools('read_artifact', { artifactRef: b4P1, offset: 0, limit: 64 });
      return;
    }
    if (input === 'B-read-sibling' && round === 0) {
      activeSiblingRead = 'B-read-sibling';
      yield tools('read_artifact', { artifactRef: a4P1, offset: 0, limit: 64 });
      return;
    }
    if (input === 'A-read-own' && round === 0) {
      yield tools('read_artifact', { artifactRef: a4P1, offset: 0, limit: 64 });
      return;
    }
    if (input === 'A-read-sibling' && round === 0) {
      activeSiblingRead = 'A-read-sibling';
      yield tools('read_artifact', { artifactRef: b4P1, offset: 0, limit: 64 });
      return;
    }
    activeSiblingRead = null;
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const accesses: Access[] = [];
  const space = new Workspace(t);
  let session!: Session;
  session = space.open(protocol, { tools: [produce], authorize: access => {
    accesses.push(access);
    if (activeSiblingRead !== null && access.action === 'read' && access.tool?.name === 'read_artifact') {
      const committed = [...session.journal.records.values()].some(value =>
        value !== null && typeof value === 'object' && 'requestId' in value && 'name' in value && 'status' in value
        && (value as { requestId?: unknown }).requestId === activeSiblingRead
        && (value as { name?: unknown }).name === 'read_artifact'
        && (value as { status?: unknown }).status !== 'running',
      );
      if (!committed) siblingDispatchAuth.push(access);
    }
    return true;
  } });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const a4Call = callRecord(session, 'A4', 'produce');
  a4P1 = (a4Call.continuation as { p1: string }).p1;
  assert.match(a4P1, /^p1\.[0-9a-f]{64}$/);
  const branchA = session.messages().branchId!;

  // Fork from A3 onto B, and produce identical bytes in B4.
  fork(session, 3);
  await completed(session, 'B4');
  const b4Call = callRecord(session, 'B4', 'produce');
  b4P1 = (b4Call.continuation as { p1: string }).p1;
  assert.match(b4P1, /^p1\.[0-9a-f]{64}$/);
  assert.notEqual(a4Call.callRef, b4Call.callRef);
  assert.notEqual(a4P1, b4P1, 'identical bytes across A4 and B4 must get distinct p1 locators');
  assert.equal((a4Call.continuation as { digest: string }).digest, (b4Call.continuation as { digest: string }).digest);

  // On B: B4's own p1 reads back with B4's producer args and records B4's producerCallRef.
  accesses.length = 0;
  await completed(session, 'B-read-own');
  const bReadCall = callRecord(session, 'B-read-own', 'read_artifact');
  assert.equal(bReadCall.status, 'succeeded');
  assert.equal(bReadCall.producerCallRef, b4Call.callRef);
  const bPage = JSON.parse(session.messages().messages.find(m => m.callRef === bReadCall.callRef)!.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
  assert.equal(bPage.artifactRef, b4P1);
  assert.ok(bPage.text.includes('SHARED_'));
  const bReadIdx = accesses.findIndex(a => a.action === 'read' && a.tool?.name === 'read_artifact'
    && (a.tool.arguments as { artifactRef?: string }).artifactRef === b4P1);
  assert.ok(bReadIdx >= 0);
  assert.equal(accesses[bReadIdx + 1]?.tool?.name, 'produce');
  assert.deepEqual(accesses[bReadIdx + 1]?.tool?.arguments, { tag: 'B4' });

  // On B: A4's p1 is not addressable -> artifact-not-found with ZERO host auth for it.
  siblingDispatchAuth.length = 0;
  await completed(session, 'B-read-sibling');
  const bSiblingCall = callRecord(session, 'B-read-sibling', 'read_artifact');
  assert.equal(bSiblingCall.status, 'failed');
  assert.equal((bSiblingCall.error as { code?: string }).code, 'artifact-not-found');
  assert.equal(Object.hasOwn(bSiblingCall, 'producerCallRef'), false);
  assert.deepEqual(siblingDispatchAuth, [], 'unaddressable sibling p1 must trigger zero dispatch-time host auth');

  // Switch back to branch A: A4's own p1 succeeds, B4's p1 is not-found with zero auth.
  const branchAPoints = session.safePoints({ branch: branchA });
  const currentHead = session.safePoints().branch!;
  session.rewind({ operationId: 'back-to-a', pointId: branchAPoints.items.at(-1)!.pointId, expectedHead: currentHead });
  await completed(session, 'A-read-own');
  const aReadCall = callRecord(session, 'A-read-own', 'read_artifact');
  assert.equal(aReadCall.status, 'succeeded');
  assert.equal(aReadCall.producerCallRef, a4Call.callRef);

  siblingDispatchAuth.length = 0;
  await completed(session, 'A-read-sibling');
  const aSiblingCall = callRecord(session, 'A-read-sibling', 'read_artifact');
  assert.equal(aSiblingCall.status, 'failed');
  assert.equal((aSiblingCall.error as { code?: string }).code, 'artifact-not-found');
  assert.deepEqual(siblingDispatchAuth, [], 'unaddressable B4 p1 on A must trigger zero dispatch-time host auth');
});

test('a same-batch earlier draft p1 is readable before commit, and duplicate p1 on the same path is corrupt-session', async t => {
  const { producerRef } = await import('../src/core/tool/evidence.js');
  const report = `DRAFT_P1_${'q'.repeat(9000)}`;
  const produce = defineTool({
    name: 'produce',
    description: 'Return an amplified report.',
    sources: ['vault'],
    parameters: { type: 'object', properties: { tag: { type: 'string' } } },
    execute: () => ({ n: 1 }),
    toModel: () => report,
  });
  let session!: Session;
  const knownCallRef = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
  let expectedDraftP1 = '';
  let sawUncommittedDraft = false;
  const rounds = new Map<string, number>();
  let dupTargetP1 = '';
  const originalUuid = crypto.randomUUID.bind(crypto);
  let armDraftUuid = false;
  t.mock.method(crypto, 'randomUUID', () => {
    if (armDraftUuid && new Error().stack?.includes('newCallRef')) {
      armDraftUuid = false;
      return knownCallRef;
    }
    return originalUuid();
  });
  syncBuiltinESMExports();
  t.after(() => {
    t.mock.restoreAll();
    syncBuiltinESMExports();
  });
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    const input = request.payload.messages.filter(m => m.role === 'user').at(-1)?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if (input === 'same-batch' && round === 0) {
      expectedDraftP1 = producerRef(session.sessionId, knownCallRef, 'projection');
      armDraftUuid = true;
      yield {
        type: 'result', text: '', stop: 'tools', toolCalls: [
          { id: 'c-prod', name: 'produce', arguments: '{"tag":"draft"}' },
          { id: 'c-read', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: expectedDraftP1, offset: 0, limit: 64 }) },
        ],
      };
      return;
    }
    if (input === 'second-produce' && round === 0) {
      yield tools('produce', { tag: 'second' });
      return;
    }
    if (input === 'read-dup' && round === 0) {
      yield tools('read_artifact', { artifactRef: dupTargetP1, offset: 0, limit: 32 });
      return;
    }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const space = new Workspace(t);
  session = space.open(protocol, {
    tools: [produce],
    authorize: access => {
      if (access.action === 'read' && access.tool?.name === 'read_artifact'
        && (access.tool.arguments as { artifactRef?: string }).artifactRef === expectedDraftP1) {
        const committed = session.journal.records.get(`call:${knownCallRef}`) as Record<string, unknown> | undefined;
        if (committed !== undefined && committed.status === 'running' && committed.continuation === undefined) {
          sawUncommittedDraft = true;
        }
      }
      return true;
    },
  });
  await completed(session, 'same-batch');
  assert.equal(sawUncommittedDraft, true, 'read_artifact resolved continuation.p1 from the uncommitted same-batch draft');
  const firstProducer = callRecord(session, 'same-batch', 'produce');
  assert.equal(firstProducer.callRef, knownCallRef);
  const sameBatchRead = callRecord(session, 'same-batch', 'read_artifact');
  assert.equal(sameBatchRead.status, 'succeeded');
  assert.equal(sameBatchRead.producerCallRef, firstProducer.callRef);
  const firstP1 = (firstProducer.continuation as { p1: string }).p1;
  assert.equal(firstP1, expectedDraftP1);
  const page = JSON.parse(session.messages().messages.find(m => m.callRef === sameBatchRead.callRef)!.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
  assert.equal(page.artifactRef, firstP1);
  assert.equal(page.text, report.slice(0, 64));

  // Produce a second call on the same path, then tamper its continuation to duplicate the first p1 -> corrupt-session.
  await completed(session, 'second-produce');
  const secondProducer = callRecord(session, 'second-produce', 'produce');
  dupTargetP1 = firstP1;
  session.appendBusiness([{
    id: `call:${secondProducer.callRef as string}`,
    value: { ...secondProducer, continuation: firstProducer.continuation },
  }]);
  const outcome = await bounded((await session.submit('read-dup', 'read-dup')).wait());
  assert.deepEqual(outcome, { status: 'failed', code: 'corrupt-session' });
});

test('history and facts reject a page whose producerCallRef exists only on the sibling path', async t => {
  const report = 'S'.repeat(12_000);
  const rounds = new Map<string, number>();
  const produce = defineTool({
    name: 'produce', description: 'Make text.', sources: ['vault'], parameters: { type: 'object' },
    execute: () => report, toModel: () => report,
  });
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    const input = request.payload.messages.findLast(message => message.role === 'user')?.content ?? '';
    const round = rounds.get(input) ?? 0;
    rounds.set(input, round + 1);
    if ((input === 'A4' || input === 'B4') && round === 0) { yield tools('produce', {}); return; }
    if ((input === 'A4' || input === 'B4') && round === 1) {
      const receipt = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('[truncated model text'));
      const marker = /read_artifact\((\{.*\})\)$/.exec(receipt?.content ?? '');
      assert.ok(marker);
      const args = JSON.parse(marker[1]) as { artifactRef: string };
      yield tools('read_artifact', { artifactRef: args.artifactRef, offset: 0, limit: 32 });
      return;
    }
    yield { type: 'result', text: `${input} done`, stop: 'stop' };
  } };
  const space = new Workspace(t);
  const session = space.open(protocol, { tools: [produce] });
  for (const content of ['A1', 'A2', 'A3', 'A4']) await completed(session, content);
  const aProducer = callRecord(session, 'A4', 'produce');
  const aPage = callRecord(session, 'A4', 'read_artifact');
  assert.equal(aPage.producerCallRef, aProducer.callRef);
  const a = session.messages();
  fork(session, 3);
  await completed(session, 'B4');
  const bPage = callRecord(session, 'B4', 'read_artifact');
  const bProducer = callRecord(session, 'B4', 'produce');
  assert.equal(bPage.producerCallRef, bProducer.callRef);
  assert.notEqual(bProducer.callRef, aProducer.callRef);
  session.appendBusiness([{ id: `call:${bPage.callRef as string}`, value: { ...bPage, producerCallRef: aProducer.callRef } }]);
  assert.throws(() => session.messages(), code('corrupt-session'));
  assert.throws(() => session.toolFacts({ requestId: 'B4', conversationId: 'main' }), code('corrupt-session'));
  assert.deepEqual(session.messages({ branchId: a.branchId ?? '' }).messages, a.messages);
});
