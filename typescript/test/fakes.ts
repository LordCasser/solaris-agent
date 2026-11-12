/** Shared test doubles: fake protocols, provider declaration, principal, assembly. */
import type { ReadOutput } from '../src/definitions/generationChannel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, ModelError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize } from '../src/session/session.js';

export const PROVIDER: Provider = {
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
};

export const PRINCIPAL = { namespace: 'test', id: 'alice' };

export type FakeOptions = {
  text?: string;
  stop?: 'stop' | 'tools' | 'length';
  toolCalls?: ModelToolCall[];
  error?: ModelError;
};

/** Injectable protocol double that counts stream dispatches. */
export class FakeProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly options: FakeOptions;

  constructor(options: FakeOptions = {}) {
    this.options = options;
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    if (this.options.error !== undefined) throw this.options.error;
    const toolCalls = this.options.toolCalls;
    yield {
      type: 'result',
      text: this.options.text ?? 'answer',
      stop: this.options.stop ?? 'stop',
      ...(toolCalls === undefined ? {} : { toolCalls }),
    };
  }
}

/** Protocol double whose stream waits until the attempt is released or aborted.

    `swallowCancel` models a provider that ignores cooperative cancellation and
    still yields its result: the saved stop decision must keep winning. */
export class PendingProtocol implements ProviderProtocol {
  calls = 0;
  cancelled = false;
  readonly started = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();
  private readonly swallowCancel: boolean;
  private readonly text: string;

  constructor(options: { swallowCancel?: boolean; text?: string } = {}) {
    this.swallowCancel = options.swallowCancel ?? false;
    this.text = options.text ?? 'late';
  }

  /** Let the pending stream yield its (late) result. */
  release(): void {
    this.gate.resolve();
  }

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.started.resolve();
    await this.parked(signal);
    yield { type: 'result', text: this.text, stop: 'stop' };
  }

  /** Wait for the release gate, recording whether the attempt was aborted. */
  private async parked(signal: AbortSignal): Promise<void> {
    const abort = Promise.withResolvers<void>();
    signal.addEventListener('abort', () => {
      this.cancelled = true;
      abort.resolve();
    }, { once: true });
    const first = await Promise.race([this.gate.promise.then(() => 'released'), abort.promise.then(() => 'aborted')]);
    if (first === 'aborted' && !this.swallowCancel) throw new Error('aborted');
  }
}

export type Assembly = {
  authorize?: Authorize;
  limits?: { timeoutMs?: number };
  sampling?: { maxOutputTokens?: number };
  readOutput?: ReadOutput;
};

/** Assemble one server over the standard test generation channel. */
export function makeServer(dataDir: string, protocol: ProviderProtocol, assembly: ReadOutput | Assembly = {}): AgentServer {
  const options: Assembly = typeof assembly === 'function' ? { readOutput: assembly } : assembly;
  const channel = defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    sampling: options.sampling ?? { maxOutputTokens: 256 },
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    ...(options.readOutput === undefined ? {} : { readOutput: options.readOutput }),
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: options.authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

export type ScriptOptions = { answer?: (content: string) => string; holdFirst?: boolean; fail?: ModelError };

/** Read the last message content of one dispatched request. */
export function lastContent(request: ModelRequest): string {
  const last = request.payload.messages.at(-1);
  return last === undefined ? '' : last.content;
}

/** Protocol double for interactive turns: scripted answers, optionally parked first.

    `holdFirst` keeps the first turn in flight until `release()`, so a test can
    admit further inputs into the bounded queue; `fail` rejects the dispatch
    like a provider error. */
export class ScriptProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly started = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();
  private readonly options: ScriptOptions;

  constructor(options: ScriptOptions = {}) {
    this.options = options;
  }

  /** Let the parked first turn yield its result. */
  release(): void {
    this.gate.resolve();
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    if (this.requests.length === 1) {
      this.started.resolve();
      if (this.options.holdFirst === true) await this.gate.promise;
    }
    if (this.options.fail !== undefined) throw this.options.fail;
    const content = lastContent(request);
    yield { type: 'result', text: this.options.answer?.(content) ?? `echo:${content}`, stop: 'stop' };
  }
}

export type InteractiveAssembly = {
  authorize?: Authorize;
  limits?: { timeoutMs?: number };
};

/** Assemble one server over the standard test interactive channel. */
export function makeInteractiveServer(dataDir: string, protocol: ProviderProtocol, assembly: InteractiveAssembly = {}): AgentServer {
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer each question.',
    sampling: { maxOutputTokens: 256 },
    ...(assembly.limits === undefined ? {} : { limits: assembly.limits }),
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: assembly.authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

export type ToolStep = { toolCalls?: ModelToolCall[]; text?: string };

/** Protocol double that plays a scripted sequence of model results. */
export class ScriptedProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: ToolStep[];

  constructor(steps: readonly ToolStep[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const step = this.steps.shift() ?? { text: 'done' };
    const toolCalls = step.toolCalls;
    yield {
      type: 'result',
      text: step.text ?? '',
      stop: toolCalls === undefined ? 'stop' : 'tools',
      ...(toolCalls === undefined ? {} : { toolCalls }),
    };
  }
}

export type ToolAssembly = {
  authorize?: Authorize;
  limits?: { timeoutMs?: number; maxToolCalls?: number };
  tools?: readonly ToolDefinition[];
  channelTools?: readonly string[];
};

/** Assemble one server over a tool-enabled interactive channel. */
export function makeToolsServer(dataDir: string, protocol: ProviderProtocol, assembly: ToolAssembly = {}): AgentServer {
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Use the tools.',
    sampling: { maxOutputTokens: 256 },
    ...(assembly.limits === undefined ? {} : { limits: assembly.limits }),
    tools: assembly.channelTools ?? ['echo'],
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: assembly.tools ?? [],
    authorize: assembly.authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}