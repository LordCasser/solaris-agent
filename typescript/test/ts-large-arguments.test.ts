/** Large tool arguments: the spec's 200k/490k/520k blobs and the two refusals.

    The spec scenario fixes three legal argument blobs — 200,000, 490,000 and
    520,000 bytes — under a 48,000-byte input: all three complete, the original
    tool runs once, the model is asked twice, and every journal batch stays
    within 1MiB. The observable mechanism is the one tool evidence already
    uses: an argument over 64KiB never enters the journal, only its
    `argumentsRef`/`preparedRef` marker does, and the content-addressed
    artifact beside the journal holds the single full copy.

    The two refusal scenarios pin the pre-dispatch bound: an argument over 1MiB
    — the raw string, or the value `parse` amplifies it into — closes the call
    `not-executed`/`tool-arguments-too-large` without running the host callback
    and without writing the oversized value. Nothing may be executed first and
    rejected only afterwards by the journal's own 1MiB record bound. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { SubmissionResult } from '../src/core/surface/views.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

/** The spec's journal/argument bound, spelled out so the test locks the number itself. */
const MIB = 1024 * 1024;
const INPUT = 'q'.repeat(48_000);
const BLOB_SCHEMA = { type: 'object', properties: { blob: { type: 'string' } }, required: ['blob'] };
const UNIT = 'abcdefghijklmnopqrstuvwxyz0123456789-_';
const WIDE = '中文数据';

/** This storage fixture retains both 48KB inputs and the complete artifact-page
 * history after cold open. Keep its model window large enough for that history;
 * the shared fake provider's 8192 tokens cannot accept even the first input.
 */
function largeArgumentsServer(dataDir: string, protocol: ProviderProtocol, tools: readonly ToolDefinition[], authorize: Authorize = () => true): AgentServer {
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
    sampling: { maxOutputTokens: 256 }, tools: ['blob'],
  });
  return createAgentServer({
    dataDir, channels: [channel],
    providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 262144 }] }],
    registeredTools: tools, authorize, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
}

/** A blob of exactly `bytes` UTF-8 bytes; `wide` interleaves 3-byte characters. */
function blobOf(bytes: number, wide: boolean): string {
  const head = `blob:${bytes}:${wide ? 'wide' : 'flat'}:`;
  const parts = [head];
  let left = bytes - Buffer.byteLength(head, 'utf8');
  let at = 0;
  while (left > 0) {
    const unit = wide && at % 4096 === 0 ? WIDE[at % WIDE.length] : UNIT[at % UNIT.length];
    // Close the exact byte count with a one-byte character, never a partial one.
    const piece = Buffer.byteLength(unit, 'utf8') <= left ? unit : UNIT[left % UNIT.length];
    parts.push(piece);
    left -= Buffer.byteLength(piece, 'utf8');
    at += 1;
  }
  return parts.join('');
}

/** The same byte length with characters the JSON wire encodes as two bytes. */
function escaping(blob: string): string {
  const marks = ['"', '\\', '\n', '\t'];
  const chars = [...blob];
  for (let at = 997; at < chars.length; at += 997) chars[at] = marks[Math.trunc(at / 997) % marks.length];
  return chars.join('');
}

/** The large-argument tool: every dispatch is recorded; `parse` may amplify it. */
function blobTool(executed: unknown[], parse?: (value: unknown) => unknown): ToolDefinition {
  return defineTool({
    name: 'blob',
    description: 'Consume one large argument blob.',
    parameters: BLOB_SCHEMA,
    ...(parse === undefined ? {} : { parse }),
    execute: args => {
      executed.push(args);
      return { bytes: Buffer.byteLength((args as { blob: string }).blob, 'utf8') };
    },
  });
}

function journalPath(dataDir: string, sessionId: string): string {
  return join(dataDir, 'chat', `${sessionId}.jsonl`);
}

function journalText(dataDir: string, sessionId: string): string {
  return readFileSync(journalPath(dataDir, sessionId), 'utf8');
}

type JournalChange = { id: string; value: Record<string, unknown> };
type JournalBatch = { bytes: number; changes: JournalChange[] };

/** Every committed journal batch with its on-disk byte size, line terminator included. */
function journalBatches(dataDir: string, sessionId: string): JournalBatch[] {
  return journalText(dataDir, sessionId)
    .split('\n')
    .filter(line => line.length > 0)
    .map(line => ({
      bytes: Buffer.byteLength(line, 'utf8') + 1,
      changes: (JSON.parse(line) as { changes: JournalChange[] }).changes,
    }));
}

/** Every committed change of one prefix, in commit order. */
function entries(dataDir: string, sessionId: string, prefix: string): JournalChange[] {
  return journalBatches(dataDir, sessionId).flatMap(batch => batch.changes).filter(change => change.id.startsWith(prefix));
}

/** Every committed call record of one session, in first-commit order.

    An unsafe tool commits a running dispatch row ahead of its dispatch and
    the terminal replaces it later, so the rows would double; the per-id
    latest keeps one record per call. */
function callRecords(dataDir: string, sessionId: string): Record<string, unknown>[] {
  const latest = new Map<string, Record<string, unknown>>();
  for (const change of entries(dataDir, sessionId, 'call:')) latest.set(change.id, change.value as Record<string, unknown>);
  return [...latest.values()];
}

function artifactPath(dataDir: string, sessionId: string, ref: string): string {
  return join(dataDir, 'chat', sessionId, 'artifacts', `${ref}.json`);
}

function filesUnder(root: string): { path: string; bytes: number }[] {
  const files: { path: string; bytes: number }[] = [];
  for (const entry of readdirSync(root, { withFileTypes: true })) {
    const path = join(root, entry.name);
    if (entry.isDirectory()) files.push(...filesUnder(path));
    else if (entry.isFile()) files.push({ path, bytes: statSync(path).size });
  }
  return files;
}

/** Every file under `root` whose bytes contain `needle` exactly once or more. */
function containing(root: string, needle: string): { path: string; bytes: number }[] {
  return filesUnder(root).filter(file => readFileSync(file.path, 'utf8').includes(needle));
}

/** The `{argumentsRef|preparedRef, bytes}` marker persisted instead of a large value. */
function markerOf(value: unknown): { ref: string; bytes: number } {
  const parsed: unknown = typeof value === 'string' ? JSON.parse(value) : value;
  assert.ok(parsed !== null && typeof parsed === 'object', 'the persisted form is a reference marker');
  const fields = parsed as Record<string, unknown>;
  const keys = Object.keys(fields);
  const refKey = keys.find(key => key === 'argumentsRef' || key === 'preparedRef');
  assert.ok(refKey !== undefined && keys.length === 2 && keys.includes('bytes'), 'a marker carries exactly one reference and its size');
  const ref = fields[refKey];
  assert.equal(typeof ref, 'string');
  assert.match(ref as string, /^[0-9a-f]{64}$/);
  assert.equal(typeof fields.bytes, 'number');
  return { ref: ref as string, bytes: fields.bytes as number };
}

/** Every journal batch of one session in bytes, checked against the record bound. */
function boundedBatches(dataDir: string, sessionId: string): number[] {
  const sizes = journalBatches(dataDir, sessionId).map(batch => batch.bytes);
  const max = Math.max(...sizes);
  assert.ok(max <= MIB, `the largest journal batch (${max}B) must stay within 1MiB`);
  return sizes;
}

/** The batch sizes as one diagnostic line; long sequences keep only their ends. */
function sizesText(sizes: readonly number[]): string {
  if (sizes.length <= 12) return sizes.join(',');
  return [...sizes.slice(0, 4), '…', ...sizes.slice(-4)].join(',');
}

type Scenario = {
  dataDir: string;
  sessionId: string;
  session: Session;
  protocol: ScriptedProtocol;
  servers: AgentServer[];
  executed: unknown[];
  accesses: Access[];
  raw: string;
  outcome: SubmissionResult;
};

/** One two-round turn over `blob`: the tool call, then the final text. */
async function complete(t: TestContext, blob: string, parse?: (value: unknown) => unknown): Promise<Scenario> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-large-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const raw = JSON.stringify({ blob });
  const executed: unknown[] = [];
  const accesses: Access[] = [];
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'blob', arguments: raw }] },
    { text: 'final' },
  ]);
  const server = largeArgumentsServer(dataDir, protocol, [blobTool(executed, parse)], access => {
    accesses.push(access);
    return true;
  });
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', INPUT)).wait();
  return { dataDir, sessionId, session, protocol, servers, executed, accesses, raw, outcome };
}

/** One completing blob scenario: the tool ran once, the model twice, one persisted copy. */
function assertScattered(t: TestContext, label: string, scenario: Scenario, blob: string): void {
  assert.deepEqual(scenario.outcome, { status: 'completed', output: 'final' });
  assert.equal(scenario.protocol.calls, 2, 'the model was asked twice');
  assert.equal(scenario.executed.length, 1, 'the original tool ran exactly once');
  assert.equal((scenario.executed[0] as { blob: string }).blob, blob);
  assert.deepEqual(entries(scenario.dataDir, scenario.sessionId, 'compaction:'), [], 'the storage scenario fits its declared model window');
  const historyReads = scenario.accesses.filter(access => access.action === 'read' && access.tool?.name === 'blob');
  assert.ok(historyReads.length > 0, 'the next model request rechecks the producing blob tool');
  for (const access of historyReads) {
    assert.deepEqual(access.tool?.arguments, scenario.executed[0]);
    assert.deepEqual(access.sources, []);
  }

  const [record] = callRecords(scenario.dataDir, scenario.sessionId);
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(record.evidence, { value: { bytes: Buffer.byteLength(blob, 'utf8') } });

  // Both persisted facts are references: the raw string and the prepared snapshot.
  const rawMarker = markerOf(record.rawArguments);
  const preparedMarker = markerOf(record.prepared);
  const encoded = JSON.stringify(scenario.raw);
  assert.equal(rawMarker.bytes, Buffer.byteLength(encoded, 'utf8'));
  const declaration = entries(scenario.dataDir, scenario.sessionId, 'message:').find(change => Array.isArray(change.value.toolCalls));
  assert.ok(declaration !== undefined, 'the assistant declaration is committed');
  const declaredCall = (declaration.value.toolCalls as { arguments: string }[])[0];
  assert.equal(markerOf(declaredCall.arguments).ref, rawMarker.ref, 'the declaration names the same artifact');

  // The journal holds markers only: no full copy of either form.
  const journal = journalText(scenario.dataDir, scenario.sessionId);
  assert.equal(journal.includes(scenario.raw), false, 'the journal carries no full argument text');
  assert.equal(journal.includes(encoded), false, 'the journal carries no encoded argument text');

  // Each form survives in exactly one file, and both are the referenced artifacts.
  assert.deepEqual(containing(scenario.dataDir, encoded).map(file => file.path), [artifactPath(scenario.dataDir, scenario.sessionId, rawMarker.ref)]);
  assert.deepEqual(containing(scenario.dataDir, scenario.raw).map(file => file.path), [artifactPath(scenario.dataDir, scenario.sessionId, preparedMarker.ref)]);
  const rawArtifact = readFileSync(artifactPath(scenario.dataDir, scenario.sessionId, rawMarker.ref), 'utf8');
  assert.equal(Buffer.byteLength(rawArtifact, 'utf8'), rawMarker.bytes);
  assert.deepEqual(JSON.parse(rawArtifact), scenario.raw, 'the artifact decodes back to the original text');
  assert.equal(readFileSync(artifactPath(scenario.dataDir, scenario.sessionId, preparedMarker.ref), 'utf8'), scenario.raw);

  // The next request carries the markers, so the wire never carries the blob.
  const second = JSON.stringify(scenario.protocol.requests[1].payload);
  assert.equal(second.includes(scenario.raw), false);
  assert.ok(Buffer.byteLength(second, 'utf8') < 64 * 1024, 'the second request stays far below the argument size');

  const bounded = boundedBatches(scenario.dataDir, scenario.sessionId);
  t.diagnostic(`${label}: blob=${Buffer.byteLength(blob, 'utf8')}B raw=${Buffer.byteLength(scenario.raw, 'utf8')}B encoded=${Buffer.byteLength(encoded, 'utf8')}B batches=${bounded.length} sizes=[${sizesText(bounded)}]B`);
}

test('a) a 200,000-byte argument blob completes with markers and a bounded journal', async t => {
  const blob = blobOf(200_000, true);
  const scenario = await complete(t, blob);
  assertScattered(t, 'a', scenario, blob);
});

test('b) a 490,000-byte blob whose JSON encoding expands completes the same way', async t => {
  const blob = escaping(blobOf(490_000, false));
  assert.equal(Buffer.byteLength(blob, 'utf8'), 490_000, 'the blob itself is 490,000 bytes');
  const scenario = await complete(t, blob);
  const wire = Buffer.byteLength(scenario.raw, 'utf8');
  assert.ok(wire > 490_000 + 100, 'the escaped wire form grew');
  assert.ok(wire < 512 * 1024, 'the wire form stays inside the protocol bound');
  assertScattered(t, 'b', scenario, blob);
});

test('c) a 520,000-byte argument blob completes with markers and a bounded journal', async t => {
  const blob = blobOf(520_000, false);
  const scenario = await complete(t, blob);
  assertScattered(t, 'c', scenario, blob);
});

test('d) a value parse amplifies over 1MiB is refused before dispatch', async t => {
  const blob = blobOf(200_000, false);
  const inflated = 'z'.repeat(MIB + 1);
  const scenario = await complete(t, blob, () => ({ blob: inflated }));
  assert.deepEqual(scenario.outcome, { status: 'completed', output: 'final' });
  assert.equal(scenario.protocol.calls, 2, 'the refusal returns to the model, which continues');
  // Zero external execution: the call never reached the host callback.
  assert.deepEqual(scenario.executed, []);
  assert.deepEqual(scenario.accesses.filter(access => access.action === 'execute' && access.tool?.name === 'blob'), []);

  const [record] = callRecords(scenario.dataDir, scenario.sessionId);
  assert.equal(record.status, 'not-executed');
  assert.deepEqual(record.error, { code: 'tool-arguments-too-large', message: 'arguments exceed the persisted bound' });
  assert.equal(record.prepared, null, 'the refused snapshot is not persisted');

  // The raw fact still persists by reference; the amplified value became no file,
  // so nothing was executed first and rejected by the record bound afterwards.
  const marker = markerOf(record.rawArguments);
  assert.deepEqual(JSON.parse(readFileSync(artifactPath(scenario.dataDir, scenario.sessionId, marker.ref), 'utf8')), scenario.raw);
  assert.deepEqual(containing(scenario.dataDir, inflated.slice(0, 4096)), [], 'the oversized value was never written');
  assert.deepEqual(filesUnder(scenario.dataDir).filter(file => file.bytes > MIB), []);

  const receipt = scenario.session.messages().messages.find(item => item.role === 'tool');
  assert.equal(receipt?.isError, true);
  assert.match(receipt?.content ?? '', /tool-arguments-too-large/);

  const bounded = boundedBatches(scenario.dataDir, scenario.sessionId);
  t.diagnostic(`d: blob=${Buffer.byteLength(blob, 'utf8')}B inflated=${Buffer.byteLength(inflated, 'utf8')}B batches=${bounded.length} sizes=[${sizesText(bounded)}]B`);
});

/** Protocol double that pages one artifact back, one bounded page per round.

    Each round reads the previous `read_artifact` receipt out of the request
    history, so the offsets are whatever the runtime reported — including its
    UTF-8 boundary alignment. */
class PagingProtocol implements ProviderProtocol {
  readonly pages: { offset: number; bytes: number }[] = [];
  assembled = '';
  private started = false;
  private offset = 0;
  private readonly artifactRef: string;
  private readonly limit: number;

  constructor(artifactRef: string, limit: number) {
    this.artifactRef = artifactRef;
    this.limit = limit;
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    const next = this.nextOffset(request);
    if (next === null) {
      yield { type: 'result', text: 'read all', stop: 'stop' };
      return;
    }
    const call = {
      id: `p${this.pages.length + 1}`,
      name: 'read_artifact',
      arguments: JSON.stringify({ artifactRef: this.artifactRef, offset: next, limit: this.limit }),
    };
    yield { type: 'result', text: '', stop: 'tools', toolCalls: [call] };
  }

  /** Fold the previous page into the assembly; the next offset, or null once done. */
  private nextOffset(request: ModelRequest): number | null {
    if (!this.started) {
      this.started = true;
      return 0;
    }
    const last = request.payload.messages.at(-1);
    if (last === undefined || last.role !== 'tool') throw new Error('the previous page was not delivered');
    const page = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
    if (page.artifactRef !== this.artifactRef) throw new Error('the previous page belongs to another artifact');
    this.assembled += page.text;
    this.pages.push({ offset: this.offset, bytes: Buffer.byteLength(last.content, 'utf8') });
    if (page.done) return null;
    this.offset = page.nextOffset;
    return this.offset;
  }
}

test('e) after a restart read_artifact pages the original arguments back in full', async t => {
  const blob = blobOf(200_000, true);
  const scenario = await complete(t, blob);
  assert.deepEqual(scenario.outcome, { status: 'completed', output: 'final' });
  const [record] = callRecords(scenario.dataDir, scenario.sessionId);
  const marker = markerOf(record.rawArguments);
  await scenario.servers[0].close();

  const paging = new PagingProtocol(marker.ref, 4096);
  const reopened = largeArgumentsServer(scenario.dataDir, paging, [blobTool([])]);
  scenario.servers.push(reopened);
  const session = reopened.createSession({ channel: 'chat', sessionId: scenario.sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r2', INPUT)).wait(), { status: 'completed', output: 'read all' });

  const encoded = JSON.stringify(scenario.raw);
  assert.ok(paging.pages.length > 1, 'the artifact was read in several pages');
  assert.equal(paging.assembled, encoded, 'the pages reassemble the whole stored text');
  assert.deepEqual(JSON.parse(paging.assembled), scenario.raw, 'which decodes to the original arguments');
  assert.ok(paging.pages.every(page => page.bytes <= 8192), 'every page receipt stayed inside the model-visible bound');
  // D1 分档:read_artifact 声明 unsafe,每页派发前先落 running 标记行,断言
  // 按 record id 读取最新值,每页仍是一条已提交、已配对的调用。
  const pages = new Map<string, Record<string, unknown>>();
  for (const change of entries(scenario.dataDir, scenario.sessionId, 'call:')) {
    const record = change.value as Record<string, unknown>;
    if (record.name === 'read_artifact') pages.set(change.id, record);
  }
  const reads = [...pages.values()];
  assert.equal(reads.length, paging.pages.length, 'every page is one committed, paired call');
  assert.deepEqual(reads.map(record => record.status), paging.pages.map(() => 'succeeded'));
  assert.deepEqual(entries(scenario.dataDir, scenario.sessionId, 'compaction:'), [], 'the full cold paging history fits this fixture window');

  const bounded = boundedBatches(scenario.dataDir, scenario.sessionId);
  const pageBytes = paging.pages.map(page => page.bytes);
  t.diagnostic(`e: pages=${paging.pages.length} first=${pageBytes[0]}B last=${pageBytes.at(-1)}B read=${Buffer.byteLength(paging.assembled, 'utf8')}B batches=${bounded.length} sizes=[${sizesText(bounded)}]B`);
});
