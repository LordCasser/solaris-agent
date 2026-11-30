/** Shared 0.4.0 test doubles: scripted & programmable protocols, providers, and AgentServer assembly. */
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import {
  createAgentServer,
  defineProfile,
  type AgentServer,
  type AgentServerOptions,
  type ModelEvent,
  type ModelRequest,
  type ModelToolCall,
  type ProfileDefinition,
  type ProfileInput,
  type Provider,
  type ProviderProtocol,
  type ToolDefinition,
  type Usage,
  type UsageField,
} from '../src/index.js';

export const DEFAULT_PROVIDER: Provider = {
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [
    {
      id: 'fast',
      contextTokens: 32768,
      maxOutputTokens: 2048,
      reasoningEfforts: ['low', 'medium'],
    },
    {
      id: 'smart',
      contextTokens: 65536,
      maxOutputTokens: 4096,
      reasoningEfforts: ['low', 'medium', 'high', 'max'],
    },
    {
      id: 'tiny',
      contextTokens: 2500,
      maxOutputTokens: 200,
      reasoningEfforts: ['low'],
    },
  ],
};

export function tempDataDir(t: TestContext, prefix = 'solaris-ts-'): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

export type ScriptedResponse = {
  readonly text?: string;
  readonly stop?: 'stop' | 'tools' | 'length';
  readonly toolCalls?: ModelToolCall[];
  readonly usage?: Usage;
  readonly finalFields?: UsageField[];
  readonly delayMs?: number;
  readonly error?: Error;
  readonly gate?: Promise<void>;
  readonly onStart?: (request: ModelRequest, signal: AbortSignal) => void;
};

export type DynamicHandler = (
  request: ModelRequest,
  signal: AbortSignal,
  callIndex: number,
) => ScriptedResponse | Promise<ScriptedResponse> | AsyncIterable<ModelEvent>;

/** Programmable mock protocol capturing every outbound ModelRequest & supporting gates/delays/errors. */
export class MockProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  calls = 0;
  private readonly queue: ScriptedResponse[] = [];
  private readonly handler?: DynamicHandler;

  constructor(stepsOrHandler?: readonly ScriptedResponse[] | DynamicHandler) {
    if (typeof stepsOrHandler === 'function') {
      this.handler = stepsOrHandler;
    } else if (stepsOrHandler !== undefined) {
      this.queue.push(...stepsOrHandler);
    }
  }

  enqueue(...steps: ScriptedResponse[]): void {
    this.queue.push(...steps);
  }

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const index = this.calls;
    this.requests.push(request);

    let step: ScriptedResponse;
    if (this.handler !== undefined) {
      const produced = await this.handler(request, signal, index);
      if (Symbol.asyncIterator in produced) {
        for await (const ev of produced as AsyncIterable<ModelEvent>) yield ev;
        return;
      }
      step = produced;
    } else {
      step = this.queue.shift() ?? { text: `reply-${index}`, stop: 'stop' };
    }

    step.onStart?.(request, signal);
    if (step.gate !== undefined) {
      await raceAbort(step.gate, signal);
    }
    if (step.delayMs !== undefined && step.delayMs > 0) {
      await raceAbort(new Promise<void>(r => setTimeout(r, step.delayMs)), signal);
    }
    if (signal.aborted) {
      throw new Error('aborted');
    }
    if (step.error !== undefined) {
      throw step.error;
    }

    const usage = step.usage ?? { input: 20, output: 10 };
    const finalFields = step.finalFields ?? (['input', 'output'] as UsageField[]);
    yield { type: 'usage', usage, finalFields };
    const toolCalls = step.toolCalls;
    yield {
      type: 'result',
      text: step.text ?? '',
      stop: step.stop ?? (toolCalls && toolCalls.length > 0 ? 'tools' : 'stop'),
      ...(toolCalls === undefined ? {} : { toolCalls }),
      usage,
      finalFields,
    };
  }
}

async function raceAbort(promise: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>(resolve => {
    const done = (): void => {
      signal.removeEventListener('abort', done);
      resolve();
    };
    signal.addEventListener('abort', done, { once: true });
    void promise.then(done, done);
  });
}

export function makeProfile(overrides: Partial<ProfileInput> = {}): ProfileDefinition {
  return defineProfile({
    id: overrides.id ?? 'main',
    instructions: overrides.instructions ?? 'You are a helpful test assistant.',
    models: overrides.models ?? {
      default: 'prov/fast',
      allowed: ['prov/fast', 'prov/smart', 'prov/tiny'],
      defaultEffort: 'low',
    },
    ...overrides,
  });
}

export async function makeTestServer(
  dataDir: string,
  protocol: ProviderProtocol,
  options: {
    readonly profiles?: readonly ProfileDefinition[];
    readonly providers?: readonly Provider[];
    readonly registeredTools?: readonly ToolDefinition[];
    readonly workspaceInstructions?: string;
    readonly onInteraction?: AgentServerOptions['onInteraction'];
    readonly topologyPolicy?: AgentServerOptions['topologyPolicy'];
  } = {},
): Promise<AgentServer> {
  return await createAgentServer({
    dataDir,
    profiles: options.profiles ?? [makeProfile()],
    providers: options.providers ?? [DEFAULT_PROVIDER],
    registeredTools: options.registeredTools ?? [],
    resolveCredential: () => 'test-secret',
    protocol,
    workspaceInstructions: options.workspaceInstructions,
    onInteraction: options.onInteraction,
    topologyPolicy: options.topologyPolicy,
  });
}
