/** Tier 3: a detached local Node server stays reachable, then really exits.

    P1 hands off on its foreground timeout. P2 reports a verified URL with
    `ready`, releasing the startup slot for a same-batch HTTP probe. Both
    explicitly detach and read status next turn. The shared fixture signals
    only its own Node child, including cleanup after a failed assertion. */
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { SessionHandle } from '../src/index.js';
import type { InteractiveChannelInput } from '../src/definitions/interactiveChannel.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { MessageView } from '../src/core/surface/views.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
const FOREGROUND_MS = 100;
const SERVICE_START_WINDOW_MS = 10_000;
const TTL_MS = 20_000;
const TTL_CLOCK_TOLERANCE_MS = 100;
const LONG_LIFE_MS = 120_000;
const STOP_BOUND_MS = 8_000;

/** A one-shot HTTP server on an ephemeral loopback port. Stdout is written with `writeSync` so the port is not stuck in a block buffer. */
const SERVER = `
const http = require('node:http');
const fs = require('node:fs');
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('ok');
});
function stop() { server.close(() => process.exit(0)); }
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
server.listen(0, '127.0.0.1', () => {
  const address = server.address();
  if (address === null || typeof address === 'string') process.exit(1);
  fs.writeSync(1, String(address.port) + '\\n');
});
`;

type ExitStatus = { code: number | null; signal: NodeJS.Signals | null };
type SignalStop = { reason: unknown; at: number };
type StopKind = 'ttl' | 'cancel' | 'close';

type Service = {
  url: Promise<string>;
  readyUrl: () => string | undefined;
  exited: Promise<ExitStatus>;
  pid: () => number | undefined;
  expiresAt: () => string | undefined;
  stopReason: () => 'signal' | 'cleanup' | undefined;
  signalStop: () => SignalStop | undefined;
  reap: () => Promise<void>;
};

function bounded<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(label)), ms);
    promise.then(value => {
      clearTimeout(timer);
      resolve(value);
    }, error => {
      clearTimeout(timer);
      reject(error instanceof Error ? error : new Error(String(error)));
    });
  });
}

function jsonRecord(text: string): Record<string, unknown> | undefined {
  try {
    const parsed: unknown = JSON.parse(text);
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined;
    return parsed as Record<string, unknown>;
  } catch {
    return undefined;
  }
}

function processGone(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'ESRCH';
  }
}

/** Whether this test's server still accepts a request. A dead port must fail inside the abort bound. */
async function endpointOpen(url: string): Promise<boolean> {
  try {
    const response = await fetch(url, { signal: AbortSignal.timeout(1_000) });
    return response.status === 200 && await response.text() === 'ok';
  } catch {
    return false;
  }
}

function childExit(child: ChildProcess): Promise<ExitStatus> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve({ code: child.exitCode, signal: child.signalCode });
  }
  return new Promise(resolve => {
    child.once('exit', (code, signal) => resolve({ code, signal }));
  });
}

function readPort(child: ChildProcess): Promise<number> {
  const stdout = child.stdout;
  if (stdout === null) return Promise.reject(new Error('server stdout is not piped'));
  return new Promise((resolve, reject) => {
    let buffer = '';
    let settled = false;
    const finish = (error?: Error, port?: number): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      stdout.off('data', onData);
      child.off('error', onError);
      child.off('exit', onExit);
      if (error !== undefined) reject(error);
      else resolve(port as number);
    };
    const timer = setTimeout(() => finish(new Error('server did not publish a port')), 5_000);
    const onData = (chunk: Buffer): void => {
      buffer += chunk.toString('utf8');
      const newline = buffer.indexOf('\n');
      if (newline < 0) return;
      const port = Number(buffer.slice(0, newline));
      if (!Number.isInteger(port) || port <= 0 || port > 65535) {
        finish(new Error(`bad port line ${buffer.slice(0, newline)}`));
        return;
      }
      finish(undefined, port);
    };
    const onError = (error: Error): void => finish(error);
    const onExit = (code: number | null, signal: NodeJS.Signals | null): void => {
      finish(new Error(`server exited before listen code=${code} signal=${signal}`));
    };
    stdout.on('data', onData);
    child.once('error', onError);
    child.once('exit', onExit);
  });
}

/** Start one HTTP child and join its exit. A gate enables an explicit service
    start and holds the report after the endpoint has answered. */
function createService(maxLifetimeMs: number, readyGate?: Promise<void>): { tool: ToolDefinition; service: Service } {
  let child: ChildProcess | undefined;
  let reason: 'signal' | 'cleanup' | undefined;
  let signalStop: SignalStop | undefined;
  let killing = false;
  let expiresAt: string | undefined;
  let pid: number | undefined;
  let readyUrl: string | undefined;
  let exited = new Promise<ExitStatus>(() => undefined);
  const url = Promise.withResolvers<string>();
  // A listen failure can reject before the scenario awaits the address.
  url.promise.catch(() => undefined);
  const stop = (next: 'signal' | 'cleanup'): void => {
    if (next === 'signal') reason = 'signal';
    else if (reason === undefined) reason = 'cleanup';
    if (child === undefined || child.exitCode !== null || child.signalCode !== null || killing) return;
    killing = true;
    const target = child;
    target.kill('SIGTERM');
    const timer = setTimeout(() => {
      if (target.exitCode === null && target.signalCode === null) target.kill('SIGKILL');
    }, 1_000);
    target.once('exit', () => clearTimeout(timer));
  };
  const tool = defineTool({
    name: 'serve',
    description: 'Serve a local HTTP endpoint until the task is stopped.',
    parameters: { type: 'object' },
    background: readyGate === undefined
      ? { foregroundTimeoutMs: FOREGROUND_MS, maxLifetimeMs, allowDetach: true }
      : { kind: 'service', foregroundTimeoutMs: SERVICE_START_WINDOW_MS, maxLifetimeMs, allowDetach: true },
    execute: (_args, context: ToolContext) => holdServer(context),
  });

  async function holdServer(context: ToolContext): Promise<ExitStatus> {
    const { signal, ready } = context;
    assert.ok(child === undefined, 'serve was dispatched twice');
    expiresAt = context.expiresAt;
    if (signal === undefined || expiresAt === undefined) {
      throw new Error('background execution did not receive signal and expiresAt');
    }
    const spawned = spawn(process.execPath, ['-e', SERVER], { stdio: ['ignore', 'pipe', 'ignore'] });
    child = spawned;
    pid = spawned.pid;
    exited = childExit(spawned);
    spawned.once('exit', () => spawned.stdout?.destroy());
    const onAbort = (): void => {
      signalStop = { reason: signal.reason, at: Date.now() };
      stop('signal');
    };
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });
    try {
      const port = await readPort(spawned);
      const address = `http://127.0.0.1:${port}/`;
      if (readyGate === undefined) {
        url.resolve(address);
        context.reportProgress?.(address);
      } else {
        assert.ok(ready, 'declared service did not receive context.ready');
        assert.equal(await endpointOpen(address), true, 'HTTP readiness probe failed');
        url.resolve(address);
        await Promise.race([readyGate, exited]);
        if (signal.aborted || spawned.exitCode !== null || spawned.signalCode !== null) return exited;
        readyUrl = address;
        ready({ url: address });
      }
    } catch (error) {
      url.reject(error instanceof Error ? error : new Error(String(error)));
      stop('cleanup');
      await exited;
      throw error;
    }
    return exited;
  }

  const service: Service = {
    url: url.promise,
    readyUrl: () => readyUrl,
    get exited() {
      return exited;
    },
    pid: () => pid,
    expiresAt: () => expiresAt,
    stopReason: () => reason,
    signalStop: () => signalStop,
    reap: async () => {
      if (child === undefined) return;
      if (child.exitCode === null && child.signalCode === null) stop('cleanup');
      try {
        await bounded(exited, 1_000, 'cleanup SIGTERM did not exit');
      } catch {
        if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
        await bounded(exited, 2_000, 'cleanup SIGKILL did not exit');
      }
    },
  };
  return { tool, service };
}

function backgroundedTaskId(request: ModelRequest): string | undefined {
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const body = jsonRecord(message.content);
    if (body?.status === 'backgrounded' && typeof body.taskId === 'string') return body.taskId;
  }
  return undefined;
}

type ScopedTaskRef = { batch_ref: string; call_id: string };

function controlCall(action: 'detach' | 'status', taskId: string | ScopedTaskRef): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: [{ id: `${action}-1`, name: 'background_task', arguments: JSON.stringify({ action, taskId }) }],
  };
}

function controlSent(request: ModelRequest, action: 'detach' | 'status'): boolean {
  return request.payload.messages.some(message => message.role === 'assistant' && message.toolCalls?.some(call => {
    if (call.name !== 'background_task') return false;
    return jsonRecord(call.arguments)?.action === action;
  }));
}

/** Play handoff, detach, final answer, then one status read. Later rounds only answer. */
class DetachProtocol implements ProviderProtocol {
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const taskId = backgroundedTaskId(request);
    const users = request.payload.messages.filter(message => message.role === 'user').length;
    if (taskId === undefined) {
      const receipt = request.payload.messages.some(message => message.role === 'tool');
      if (receipt) {
        yield { type: 'result', text: 'not backgrounded', stop: 'stop' };
        return;
      }
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'serve-1', name: 'serve', arguments: '{}' }] };
      return;
    }
    if (!controlSent(request, 'detach')) {
      yield controlCall('detach', taskId);
      return;
    }
    if (users < 2) {
      yield { type: 'result', text: 'handed off', stop: 'stop' };
      return;
    }
    if (!controlSent(request, 'status')) {
      yield controlCall('status', taskId);
      return;
    }
    yield { type: 'result', text: 'still up', stop: 'stop' };
  }
}

class ScheduledDetachProtocol implements ProviderProtocol {
  readonly startReceipt = Promise.withResolvers<string>();
  readonly allowDetach = Promise.withResolvers<void>();
  statusTarget?: ScopedTaskRef;

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const start = request.payload.messages.find(message => message.role === 'tool' && message.callId === 'serve-1');
    if (start === undefined) {
      yield {
        type: 'result', text: '', stop: 'tools', toolCalls: [
          { id: 'serve-1', name: 'serve', arguments: '{"queue_id":1}' },
          { id: 'probe-1', name: 'probe', arguments: '{"queue_id":1}' },
        ],
      };
      return;
    }
    if (!controlSent(request, 'detach')) {
      this.startReceipt.resolve(start.content);
      await this.allowDetach.promise;
      yield controlCall('detach', 'serve-1');
      return;
    }
    if (this.statusTarget === undefined) {
      yield { type: 'result', text: 'handed off', stop: 'stop' };
      return;
    }
    if (!controlSent(request, 'status')) {
      yield controlCall('status', this.statusTarget);
      return;
    }
    yield { type: 'result', text: 'still up', stop: 'stop' };
  }
}

function toolMessage(messages: readonly MessageView[], name: string, callId: string): MessageView {
  const found = messages.find(message => message.role === 'tool' && message.name === name && message.callId === callId);
  if (found === undefined) assert.fail(`missing ${name} receipt ${callId}`);
  return found;
}

function textField(body: Record<string, unknown>, key: string): string {
  const value = body[key];
  if (typeof value !== 'string') assert.fail(`${key} is not a string`);
  return value;
}

function controlArguments(messages: readonly MessageView[], callId: string): Record<string, unknown> {
  for (const message of messages) {
    const call = message.toolCalls?.find(item => item.id === callId);
    if (call === undefined) continue;
    const body = jsonRecord(call.arguments);
    if (body === undefined) assert.fail(`${callId} arguments are not an object`);
    return body;
  }
  assert.fail(`missing assistant call ${callId}`);
}

function assertHandoff(messages: readonly MessageView[]): { taskId: string; expiresAt: string } {
  const receipt = toolMessage(messages, 'serve', 'serve-1');
  assert.equal(receipt.isError, false);
  const body = jsonRecord(receipt.content);
  if (body === undefined) assert.fail('handoff is not JSON');
  assert.equal(textField(body, 'status'), 'backgrounded');
  const taskId = textField(body, 'taskId');
  assert.match(taskId, UUID);
  assert.equal(receipt.callRef, taskId);
  assert.deepEqual(controlArguments(messages, 'detach-1'), { action: 'detach', taskId });
  const detach = toolMessage(messages, 'background_task', 'detach-1');
  assert.equal(detach.isError, false);
  const detached = jsonRecord(detach.content);
  if (detached === undefined) assert.fail(`detach is not JSON: ${detach.content}`);
  assert.equal(textField(detached, 'taskId'), taskId);
  assert.equal(textField(detached, 'status'), 'running');
  assert.equal(textField(detached, 'retention'), 'session');
  return { taskId, expiresAt: textField(detached, 'expiresAt') };
}

/** Status of a task that is still running: `{taskId, status:'running'}` plus the reported address when present. */
function assertStatus(messages: readonly MessageView[], taskId: string, url: string): void {
  assert.deepEqual(controlArguments(messages, 'status-1'), { action: 'status', taskId });
  const receipt = toolMessage(messages, 'background_task', 'status-1');
  assert.equal(receipt.isError, false);
  const body = jsonRecord(receipt.content);
  if (body === undefined) assert.fail(`status is not JSON: ${receipt.content}`);
  assert.equal(textField(body, 'taskId'), taskId);
  assert.equal(textField(body, 'status'), 'running');
  if (body.progress !== undefined) assert.equal(textField(body, 'progress'), url);
}

/** The host cancel used when no turn is active. `stopping` is the request, not the exit. */
function cancelBackgroundTask(session: SessionHandle, taskId: string): void {
  const listing = session.cancelBackgroundTask(taskId);
  assert.equal(listing.origin.taskId, taskId);
  assert.equal(['stopping', 'cancelled', 'timed_out', 'completed', 'failed'].includes(listing.status), true, listing.status);
}

async function stillRunning(service: Service): Promise<void> {
  const exit = await Promise.race([service.exited, Promise.resolve(undefined)]);
  assert.equal(exit, undefined, 'server already exited');
  assert.equal(service.stopReason(), undefined, 'server already received a stop');
  assert.equal(processGone(requiredPid(service.pid())), false);
}

function requiredPid(pid: number | undefined): number {
  if (pid === undefined) assert.fail('server pid was not assigned');
  return pid;
}

async function assertReaped(service: Service, url: string): Promise<void> {
  const status = await service.exited;
  const pid = requiredPid(service.pid());
  assert.equal(processGone(pid), true, `pid ${pid} still alive after exit code=${status.code} signal=${status.signal}`);
  assert.equal(service.stopReason(), 'signal');
  assert.equal(await endpointOpen(url), false);
}

function openResourceSession(
  t: TestContext,
  service: Service,
  registeredTools: readonly ToolDefinition[],
  protocol: ProviderProtocol,
  scheduling: Pick<InteractiveChannelInput, 'toolScheduling' | 'limits'> = {},
): SessionHandle {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-bg-resource-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat',
      version: '1',
      model: 'prov/text',
      instructions: 'Use the tools.',
      sampling: { maxOutputTokens: 256 },
      tools: registeredTools.map(tool => tool.name),
      background: { allowDetach: true },
      ...scheduling,
    })],
    providers: [PROVIDER],
    registeredTools,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(async () => {
    try {
      await service.reap();
    } finally {
      try {
        await server.close();
      } finally {
        rmSync(dataDir, { recursive: true, force: true });
      }
    }
  });
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

/** Hand off, detach, finish the turn, then read status while the port still answers. */
async function runScenario(t: TestContext, kind: StopKind): Promise<void> {
  const { tool, service } = createService(kind === 'ttl' ? TTL_MS : LONG_LIFE_MS);
  const session = openResourceSession(t, service, [tool], new DetachProtocol());
  const first = await session.submit('r1', 'start the server');
  assert.deepEqual(await bounded(first.wait(), 10_000, 'the handoff turn did not finish'), { status: 'completed', output: 'handed off' });
  await bounded(session.whenIdle(), 5_000, 'the session did not go idle while the detached task kept running');
  const url = await bounded(service.url, 5_000, 'server did not listen');
  assert.equal(await endpointOpen(url), true);
  await stillRunning(service);
  const handed = assertHandoff(session.messages().messages);
  const taskId = handed.taskId;
  assert.equal(handed.expiresAt, service.expiresAt());

  const second = await session.submit('r2', 'what is the server status');
  assert.deepEqual(await bounded(second.wait(), 10_000, 'the status turn did not finish'), { status: 'completed', output: 'still up' });
  await bounded(session.whenIdle(), 5_000, 'the session did not go idle after the status turn');
  assertStatus(session.messages().messages, taskId, url);
  assert.equal(await endpointOpen(url), true);
  await stillRunning(service);

  await stopResource(session, service, kind, taskId, url);
}

async function stopResource(session: SessionHandle, service: Service, kind: StopKind, taskId: string, url: string): Promise<void> {
  if (kind === 'ttl') {
    const deadline = Date.parse(service.expiresAt() ?? '');
    const remaining = Number.isFinite(deadline) ? Math.max(0, deadline - Date.now()) : TTL_MS;
    await bounded(service.exited, remaining + STOP_BOUND_MS, 'lifetime did not abort the tool signal');
  } else if (kind === 'cancel') {
    cancelBackgroundTask(session, taskId);
    await bounded(service.exited, STOP_BOUND_MS, 'cancel did not abort the tool signal');
  } else {
    await bounded(session.close(), STOP_BOUND_MS, 'session close did not confirm the child exit');
    assert.equal(processGone(requiredPid(service.pid())), true, 'session close returned before the child exited');
    await bounded(service.exited, STOP_BOUND_MS, 'session close did not abort the tool signal');
  }
  await assertReaped(service, url);
}

/** P2 may pair a control with a running receipt before its result is committed. */
function controlEvidence(session: SessionHandle, requestId: string, receipt: MessageView): Record<string, unknown> {
  assert.equal(receipt.isError, false, receipt.content);
  assert.ok(receipt.callRef, `${receipt.callId} has no call reference`);
  const page = session.readToolValue({ requestId, conversationId: 'main', callRef: receipt.callRef, field: 'evidence' });
  assert.equal(page.done, true);
  const body = jsonRecord(page.text);
  assert.ok(body, `${receipt.callId} result is not JSON: ${page.text}`);
  return body;
}

async function runScheduledScenario(t: TestContext, kind: StopKind): Promise<void> {
  const allowReady = Promise.withResolvers<void>();
  const { tool, service } = createService(kind === 'ttl' ? TTL_MS : LONG_LIFE_MS, allowReady.promise);
  const probeUrls: (string | undefined)[] = [];
  const probeResult = Promise.withResolvers<boolean>();
  const probe = defineTool({
    name: 'probe',
    description: 'Request the local endpoint after the service reports its URL.',
    parameters: { type: 'object', additionalProperties: false },
    execute: async () => {
      // Sample readiness at dispatch, so a probe started too early cannot wait for the URL.
      const url = service.readyUrl();
      probeUrls.push(url);
      const reachable = url !== undefined && await endpointOpen(url);
      probeResult.resolve(reachable);
      return reachable;
    },
  });
  const protocol = new ScheduledDetachProtocol();
  t.after(() => protocol.allowDetach.resolve());
  const session = openResourceSession(t, service, [tool, probe], protocol, {
    toolScheduling: {}, limits: { maxConcurrentTools: 1 },
  });

  const first = await session.submit('r1', 'start the server and check its endpoint');
  const url = await bounded(service.url, 5_000, 'server did not pass its HTTP readiness check');
  assert.deepEqual(probeUrls, [], 'the only startup slot was released before ready');
  allowReady.resolve();
  assert.equal(await bounded(probeResult.promise, 5_000, 'ready did not release the startup slot'), true);
  assert.deepEqual(probeUrls, [url]);
  await stillRunning(service);

  const content = await bounded(protocol.startReceipt.promise, 5_000, 'the model did not receive the service start receipt');
  assert.equal(jsonRecord(content)?.url, url, `the service start receipt did not deliver the ready URL: ${content}`);
  const beforeDetach = session.listBackgroundTasks().find(task => task.origin.toolName === 'serve');
  assert.ok(beforeDetach, 'the ready service was not available for detach');
  assert.equal(beforeDetach.status, 'running');
  assert.equal(beforeDetach.retention, 'turn');
  assert.equal(beforeDetach.expiresAt, service.expiresAt());
  protocol.allowDetach.resolve();

  assert.deepEqual(await bounded(first.wait(), 10_000, 'the service handoff turn did not finish'), { status: 'completed', output: 'handed off' });
  await bounded(session.whenIdle(), 5_000, 'the service handoff turn did not go idle');
  const messages = session.messages().messages;
  const started = toolMessage(messages, 'serve', 'serve-1');
  assert.equal(started.isError, false, started.content);
  const taskId = beforeDetach.origin.taskId;
  assert.equal(started.callRef, taskId);
  const probed = toolMessage(messages, 'probe', 'probe-1');
  assert.equal(probed.isError, false, probed.content);
  const declaration = messages.find(message => message.role === 'assistant' && message.toolCalls?.some(call => call.id === 'serve-1'));
  assert.ok(declaration?.responseRef, 'the original provider batch has no reference');
  assert.deepEqual(declaration.toolCalls?.map(call => call.id), ['serve-1', 'probe-1']);
  assert.deepEqual(controlArguments(messages, 'detach-1'), { action: 'detach', taskId: 'serve-1' });
  const detached = controlEvidence(session, 'r1', toolMessage(messages, 'background_task', 'detach-1'));
  assert.equal(detached.taskId, taskId);
  assert.equal(detached.status, 'running');
  assert.equal(detached.retention, 'session');
  assert.equal(detached.expiresAt, beforeDetach.expiresAt);
  assert.equal(await endpointOpen(url), true);
  await stillRunning(service);

  const taskRef = { batch_ref: declaration.responseRef, call_id: 'serve-1' };
  protocol.statusTarget = taskRef;
  const second = await session.submit('r2', 'what is the server status');
  assert.deepEqual(await bounded(second.wait(), 10_000, 'the service status turn did not finish'), { status: 'completed', output: 'still up' });
  await bounded(session.whenIdle(), 5_000, 'the service status turn did not go idle');
  const history = session.messages().messages;
  assert.deepEqual(controlArguments(history, 'status-1'), { action: 'status', taskId: taskRef });
  const status = toolMessage(history, 'background_task', 'status-1');
  assert.notEqual(status.turnId, started.turnId);
  const stillUp = controlEvidence(session, 'r2', status);
  assert.equal(stillUp.taskId, taskId);
  assert.equal(stillUp.status, 'running');
  assert.equal(history.filter(message => message.role === 'tool' && message.callId === 'serve-1').length, 1);
  assert.equal(await endpointOpen(url), true);
  await stillRunning(service);

  await stopResource(session, service, kind, taskId, url);
  const stop = service.signalStop();
  assert.ok(stop);
  assert.equal(stop.reason, kind === 'ttl' ? 'timed_out' : 'cancelled');
  if (kind === 'ttl') {
    const expiresAt = Date.parse(beforeDetach.expiresAt);
    assert.ok(stop.at >= expiresAt - TTL_CLOCK_TOLERANCE_MS, `tool signal aborted at ${stop.at}, before its deadline ${expiresAt}`);
  }
}

test('a detached local server stays up after the turn and exits when its lifetime ends', { timeout: 45_000 }, async t => {
  await runScenario(t, 'ttl');
});

test('a detached local server stays up after the turn and exits when the host cancels it', { timeout: 25_000 }, async t => {
  await runScenario(t, 'cancel');
});

test('a detached local server stays up after the turn and exits when the session closes', { timeout: 25_000 }, async t => {
  await runScenario(t, 'close');
});

test('a P2 service releases the only startup slot on ready and can be detached across turns', async t => {
  for (const kind of ['ttl', 'cancel', 'close'] as const) {
    await t.test(kind, { timeout: kind === 'ttl' ? 45_000 : 25_000 }, async t => {
      await runScheduledScenario(t, kind);
    });
  }
});
