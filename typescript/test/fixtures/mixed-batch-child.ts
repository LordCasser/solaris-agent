/** Child fixture for the mixed-batch crash regression.

    Opens one delegation-enabled interactive session and drives the model
    results that declare a coordination call beside an ordinary tool. The
    process then dies by SIGKILL — inside that ordinary tool (`declare`), or as
    soon as an admitted observe wait is durable (`wait`) — so the journal keeps
    exactly the facts the early declaration flush committed and nothing the
    rest of the batch produced. The parent reopens the same volume and reads
    what replay makes of that shape. */
import { readFileSync } from 'node:fs';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../../src/index.js';
import type { DelegationInput } from '../../src/definitions/delegation.js';
import type { ToolDefinition } from '../../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../../src/llm/types.js';
import type { AgentServer } from '../../src/server/agentServer.js';
import type { Session } from '../../src/session/session.js';
import { isJsonObject } from '../../src/util/json.js';
import { PRINCIPAL, PROVIDER } from '../fakes.js';

export const CHANNEL = 'chat';
/** The main conversation's instructions; the fixture protocol routes by them. */
const MAIN_MARKER = 'Drive the declared batch.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

/** The delegation declaration both processes use, so replay binds the same targets. */
export const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};

/** The crash shape a fixture run drives. */
export type Mode = 'declare' | 'wait';

/** One result event; `calls` are (name, raw-arguments) pairs of a tool batch. */
function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result',
    text: '',
    stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

/** A stream that yields one result immediately. */
async function *immediate(event: ModelEvent): AsyncGenerator<ModelEvent> {
  yield event;
}

/** A stream that never settles: the watched child stays `working`. */
async function *parked(): AsyncGenerator<ModelEvent> {
  await new Promise(() => undefined);
}

/** The newest child id of the caller's own committed create receipts. */
function lastCreatedId(request: ModelRequest): string {
  for (const message of [...request.payload.messages].reverse()) {
    if (message.role !== 'tool') continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(message.content);
    } catch {
      continue;
    }
    if (isJsonObject(parsed) && typeof parsed.conversationId === 'string') return parsed.conversationId;
  }
  throw new Error('no create receipt in the caller history');
}

/** Protocol double routing each stream by its system-prefix marker. */
class CrashProtocol implements ProviderProtocol {
  calls = 0;
  private rounds = 0;

  constructor(private readonly mode: Mode, private readonly onDispatch?: () => void) {}

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const marker = request.payload.messages[0]?.content ?? '';
    // The watched child never answers, so the caller's wait stays suspended.
    if (marker.includes(CHILD_MARKER)) return parked();
    if (!marker.includes(MAIN_MARKER)) throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
    const round = this.rounds;
    this.rounds += 1;
    if (this.mode === 'declare') {
      const bad = { note: 'declare' };
      return immediate(toolResult(['crash', JSON.stringify(bad)], ['conversation_observe', JSON.stringify({ wait: false })]));
    }
    if (round === 0) return immediate(toolResult(['conversation_create', JSON.stringify({ key: 'k1', target: 'probe', material: 'find it' })]));
    const target = lastCreatedId(request);
    return immediate(toolResult(
      ['conversation_observe', JSON.stringify({ conversationIds: [target], wait: true })],
      ['crash', JSON.stringify({ note: 'wait' })],
    ));
  }
}

/** The ordinary tool of the mixed batch; `kill` is false in the reading process.

    The declaration says `replay: "safe"`: E2's declared markers are the only
    `running` rows this fixture should ever produce, so the batch's ordinary
    side keeps its single end-of-batch commit and the plain-batch tier tests
    (D1) live in the plain-batch fixture. */
function crashTool(kill: boolean, note: () => void): ToolDefinition {
  return defineTool({
    name: 'crash',
    description: 'Hold the batch position the crash regression kills.',
    replay: 'safe',
    parameters: { type: 'object', properties: { note: { type: 'string' } }, required: ['note'] },
    execute: () => {
      note();
      if (kill) process.kill(process.pid, 'SIGKILL');
      return { note: 'survived' };
    },
  });
}

/** One protocol over the crash channel: crash-driving in the child, answering in the reader. */
/** Assemble one server over the delegation channel; both processes share it. */
export function chatServer(dataDir: string, protocol: ProviderProtocol, kill = false, mode: Mode = 'declare'): AgentServer {
  const channel = defineInteractiveChannel({
    name: CHANNEL,
    version: '1',
    model: 'prov/text',
    instructions: MAIN_MARKER,
    sampling: { maxOutputTokens: 256 },
    tools: ['crash'],
    delegation: DELEGATION,
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [crashTool(kill, () => process.stdout.write(`${mode} executing\n`))],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

/** Whether one journal record is the durable admission of a wait. */
function admittedWait(value: unknown): boolean {
  if (!isJsonObject(value) || value.name !== 'conversation_observe' || value.status !== 'running') return false;
  return isJsonObject(value.prepared) && value.prepared.wait === true;
}

/** Kill this process once one admitted wait is durable on disk. */
function killOnAdmittedWait(session: Session): void {
  setInterval(() => {
    let text = '';
    try {
      text = readFileSync(session.journal.path, 'utf8');
    } catch {
      return;
    }
    for (const line of text.split('\n')) {
      if (line === '') continue;
      const row: unknown = JSON.parse(line);
      if (!isJsonObject(row) || !Array.isArray(row.changes)) continue;
      for (const change of row.changes) {
        if (!isJsonObject(change) || typeof change.id !== 'string' || !change.id.startsWith('call:')) continue;
        if (admittedWait(change.value)) process.kill(process.pid, 'SIGKILL');
      }
    }
  }, 5);
}

const [dataDir, sessionId, requested] = process.argv.slice(2);
if (process.env.SOLARIS_MIXED_BATCH_CHILD === '1' && dataDir !== undefined && sessionId !== undefined) {
  const mode: Mode = requested === 'wait' ? 'wait' : 'declare';
  const server = chatServer(dataDir, new CrashProtocol(mode), true, mode);
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  // A fixture that never crashes is a broken test, not a hanging one.
  setTimeout(() => {
    process.stderr.write('fixture timeout without a crash\n');
    process.exit(9);
  }, 20_000).unref();
  if (mode === 'wait') killOnAdmittedWait(session);
  process.stdout.write('ready\n');
  session.submit('r1', 'go');
}
