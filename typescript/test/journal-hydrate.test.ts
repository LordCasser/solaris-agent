/** T6 片 4「hydrate + 尾部重放，等价于 dense」。

    manifest 有效时，open 走「hydrate 已发布前缀 + 只重放未发布尾部」的快速
    路径；任何失配/损坏整体回退片 3 的 dense。行为规范：grok 指南 §5.6/§5.7/§7
    片 4 行、sol 指南 §8（等价命题、三阶段校验责任、dense 差分）与
    t6-dual-review-synthesis §1.8。

    必验不变量（验收即断言）：
    1. dense 差分 oracle：同一 journal 上 records 最新值逐 id 相同、listInputs
       页逐字节相同、公开读与错误分类相同、授权回调计数相同；随机序列含
       append/尾修/进程重启/删 manifest；oracle 是删掉 `.index/` 的 dense 进程。
    2. 损坏矩阵同类拒绝：错 seq、坏 UTF-8、正文摘要不符、完整坏尾、索引页损坏
       （截断/行字节改写）、manifest 篡改（逐字段）——两类路径在各自端点同类
       拒绝或同样成功且读取等价；索引坏 + journal 好 → dense 恢复成功且与从未
       有索引一致。
    3. covered miss ≠ 不存在：被验证覆盖的 keyspace 内查无此 id 才是未接纳。
    4. 尾部语义：尾批引用（含 resultBody）在打开期按现有 decodeResponses 读取
       校验；repairTail 先于 manifest 判定（残尾保留不构成失配）。
    5. append 失效：发布后 append → tail 候选 → 强制发布对账 stateDigest。
    6. 驻留与打开期正文：多数结果 >8KB 的 loop 夹具上，快速路径 E1 不读已闭合
       历史正文（删除闭合 artifact 后 open 仍成功），执行必需集（最新 workflow
       缓存引用的正文）除外——删除必需正文则 open 失败；dense 回退维持现有行为
       （同一卷 dense open 失败）。打开后驻留不含闭合历史正文解析值（物化行数
       有界）。
    7. interactive 等会话形状保持 dense 回退（打开期消费整段历史的路径不切换）。 */

import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { randomUUID } from 'node:crypto';

import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { classifySource, indexDirectoryFor, observeSource, stateDigestOfRecords } from '../src/storage/journalIndex.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3_600_000;
const END = { type: 'object' as const, properties: { answer: { type: 'string' } }, required: ['answer'], additionalProperties: false };
const BIG_TEXT = 'z'.repeat(9000);

type FastSeam = { fast: unknown; openWindow: boolean };
const fastOf = (session: Session): FastSeam => session.journal as unknown as FastSeam;

class FakeTimer implements Timer {
  cancelled = false;
  constructor(readonly at: string, readonly callback: () => void) {}
  cancel(): void { this.cancelled = true; }
}

class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);
  now(): string { return new Date(this.current).toISOString(); }
  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + milliseconds).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }
  at(instant: string): void { this.current = Date.parse(instant); }
  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

/** 每轮两个并行调查（'done' 与 'work'，同 investigation-recovery-budget 的形状，
    使 checkpoint 缓存引用可被后续轮 continuation 复用）。'done' 调查先调 work
    工具再以大文本 + end 收束（> 8192 字节 → resultBody 附件，形状 H 类，逐轮
    唯一）；'work' 调查直接以小文本 + end 收束。调查按其锁定指令区分，步骤按
    既有 assistant 数区分，不依赖轮间顺序。 */
class RoundProtocol implements ProviderProtocol {
  calls = 0;
  private bigCounter = 0;
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const messages = request.payload?.messages ?? [];
    const instruction = [...messages].reverse().find(message => message.role === 'user')?.content;
    const assistants = messages.filter(message => message.role === 'assistant').length;
    if (instruction === 'seed') {
      this.bigCounter += 1;
      yield { type: 'result' as const, text: `${BIG_TEXT}-${this.bigCounter}`, stop: 'stop' as const };
      return;
    }
    if (instruction === 'work') {
      yield { type: 'result' as const, text: `small-${this.calls}`, stop: 'tools' as const, toolCalls: [{ id: `end-${this.calls}`, name: 'end', arguments: '{"answer":"done"}' }] };
      return;
    }
    if (assistants === 0) {
      yield { type: 'result' as const, text: '', stop: 'tools' as const, toolCalls: [{ id: `work-${this.calls}`, name: 'work', arguments: '{"value":"v"}' }] };
      return;
    }
    this.bigCounter += 1;
    yield { type: 'result' as const, text: `${BIG_TEXT}-${this.bigCounter}`, stop: 'tools' as const, toolCalls: [{ id: `end-${this.calls}`, name: 'end', arguments: '{"answer":"done"}' }] };
  }
}

/** Open a server expecting a corrupt-session rejection, closing the lock in
    both paths (assert.rejects must observe the error, not a stuck volume). */
async function rejectsCorruptOpen(harness: Harness, dropIndexFirst: boolean): Promise<void> {
  const server = harness.build(idleProtocol);
  try {
    if (dropIndexFirst) dropIndex(harness.journalPath);
    server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL });
    await server.close();
    assert.fail('expected the open to reject with corrupt-session');
  } catch (error) {
    await server.close().catch(() => undefined);
    assert.ok(corrupt(error), `expected corrupt-session, got ${String((error as { code?: string }).code ?? error)}`);
  }
}

/** The artifact bodies the latest workflow checkpoint cites — the open-time
    essential set's body references on this fixture. */
function essentialArtifactRefs(journalPath: string): Set<string> {
  const rows = readFileSync(journalPath, 'utf8').trimEnd().split('\n');
  // Only the LATEST workflow record is essential: its merged cache carries the
  // citations a continuation would reuse; earlier checkpoints' citations are
  // closed history.
  const cited = new Set<string>();
  let latestRow: { seq: number; changes: { id: string; value: Record<string, unknown> }[] } | null = null;
  for (const line of rows) {
    const row = JSON.parse(line) as { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
    if (row.changes.some(change => change.id === 'workflow')) latestRow = row;
  }
  if (latestRow !== null) {
    for (const change of latestRow.changes) {
      if (change.id === 'workflow' && change.value.requests !== undefined) {
        for (const entry of Object.values(change.value.requests as Record<string, { responseRef?: string }>)) {
          if (entry.responseRef !== undefined) cited.add(`request:${entry.responseRef}`);
        }
      }
    }
  }
  const refs = new Set<string>();
  for (const line of rows) {
    const row = JSON.parse(line) as { changes: { id: string; value: Record<string, unknown> }[] };
    for (const change of row.changes) {
      if (cited.has(change.id) && change.value.resultBody !== undefined) {
        refs.add(`${(change.value.resultBody as { artifactRef: string }).artifactRef}.json`);
      }
    }
  }
  return refs;
}

const idleProtocol: ProviderProtocol = { stream(): AsyncIterable<never> { throw new Error('capture must not dispatch'); } };

type Harness = {
  dataDir: string;
  channel: string;
  sessionId: string;
  journalPath: string;
  clock: FakeClock;
  authCalls: { count: number };
  /** Close the volume's current server (the lock is per dataDir, so servers
      on one volume are strictly serialized). */
  close(): Promise<void>;
  open(protocol: ProviderProtocol): Session;
  swap(protocol: ProviderProtocol): Promise<Session>;
  build(protocol: ProviderProtocol): AgentServer;
};

function workspace(t: TestContext, rounds: number): Harness {
  const clock = new FakeClock();
  const previous = useClock(clock);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-journal-hydrate-'));
  const channel = 'tick';
  const sessionId = randomUUID();
  const authCalls = { count: 0 };
  const servers: AgentServer[] = [];
  let current: AgentServer | null = null;
  t.after(async () => {
    useClock(previous);
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const build = (protocol: ProviderProtocol): AgentServer => {
    const server = createAgentServer({
      dataDir,
      channels: [defineLoopChannel({
        name: channel, version: '1', intervalMs: HOUR_MS,
        execute: { configurations: {
          direct: { model: 'prov/text', instructions: 'Direct.' },
          probe: { model: 'prov/text', instructions: 'Probe.', tools: ['work'], end: END },
        } },
        initial: () => ({}),
        advance: async (_progress: unknown, ctx: WorkflowContext) => {
          await ctx.request('direct', 'direct', 'seed');
          ctx.finish(await Promise.all(['done', 'work'].map(key => ctx.investigate(key, 'probe', key))));
        },
      })],
      providers: [PROVIDER],
      registeredTools: [defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] }, execute: args => args })],
      authorize: () => { authCalls.count += 1; return true; },
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  return {
    dataDir,
    channel,
    sessionId,
    journalPath: join(dataDir, channel, `${sessionId}.jsonl`),
    clock,
    authCalls,
    close: async () => {
      const server = current;
      current = null;
      if (server !== null) await server.close();
    },
    open: (protocol: ProviderProtocol) => {
      assert.equal(current, null, 'one volume owner at a time');
      const server = build(protocol);
      current = server;
      return server.createSession({ channel, sessionId, principal: PRINCIPAL }) as Session;
    },
    swap: async (protocol: ProviderProtocol) => {
      const closed = current;
      current = null;
      if (closed !== null) await closed.close();
      const server = build(protocol);
      current = server;
      return server.createSession({ channel, sessionId, principal: PRINCIPAL }) as Session;
    },
    build: (protocol: ProviderProtocol) => build(protocol),
  };
}

async function completeRounds(session: Session, clock: FakeClock, rounds: number): Promise<void> {
  const first = await session.submit('round-0', 'go');
  await first.wait();
  await session.whenIdle();
  for (let round = 2; round <= rounds; round += 1) {
    clock.at(new Date(Date.parse(START) + (round - 1) * HOUR_MS).toISOString());
    clock.fireDue();
    await new Promise(resolve => setImmediate(resolve));
    await session.whenIdle();
  }
}

/** Serialize every public read the equivalence names, after one flip read so
    the hydrate view is in steady state. The auth counter rides along: 授权回调
    不因索引改变。 */
function capture(session: Session, authCalls: { count: number }): string {
  const journal = session.journal;
  const snapshot = [...journal.snapshot()];
  let firstRequest: string | undefined;
  for (const [id] of journal.records) if (firstRequest === undefined && id.startsWith('request:')) firstRequest = id.slice('request:'.length);
  const classified = (read: () => unknown): unknown => {
    try {
      return read();
    } catch (error) {
      return error instanceof ServiceError ? { error: `${error.code}/${error.status}` } : { error: 'thrown' };
    }
  };
  return JSON.stringify({
    snapshot,
    records: [...journal.records],
    workflowVersions: journal.versions('workflow'),
    firstRequestVersions: firstRequest === undefined ? [] : journal.versions(`request:${firstRequest}`),
    firstRequestBirth: firstRequest === undefined ? null : journal.firstCommitSeq(`request:${firstRequest}`),
    listInputs: session.listInputs({ limit: 50 }),
    view: session.view(),
    safePoints: classified(() => session.safePoints()),
    messages: classified(() => session.messages({ limit: 50 })),
    coveredMiss: session.findInput('does-not-exist-at-all'),
    authCalls: authCalls.count,
  });
}

function manifestOf(journalPath: string): { frontier: { seq: number } } {
  return JSON.parse(readFileSync(join(indexDirectoryFor(journalPath), 'manifest.json'), 'utf8')) as { frontier: { seq: number } };
}

function dropIndex(journalPath: string): void {
  rmSync(indexDirectoryFor(journalPath), { recursive: true, force: true });
}

const corrupt = (error: unknown): boolean => error instanceof ServiceError && error.code === 'corrupt-session';

/** One hydrate capture and one dense capture of the same bytes. The dense pass
    deletes the sidecar; its close republishes, so the next hydrate pass sees a
    manifest again. The oracle is the dense process. A stale manifest (e.g. a
    torn tail that shrank the file below the frontier) is a legitimate reject:
    the assertion pins "installs exactly when the source classification accepts". */
async function captureBoth(harness: Harness): Promise<{ hydrate: string; dense: string; installed: boolean }> {
  await harness.close();
  const accepts = classifySource(harness.journalPath, observeSource(harness.journalPath).stat, { verifyIndex: true, statSignals: true }).kind === 'accept';
  const hydrateServer = harness.build(idleProtocol);
  let hydrate: string;
  let installed: boolean;
  try {
    const session = hydrateServer.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    installed = fastOf(session).fast !== null;
    assert.equal(installed, accepts, 'the hydrate path installs exactly when the full source classification accepts');
    harness.authCalls.count = 0;
    hydrate = capture(session, harness.authCalls);
  } finally {
    await hydrateServer.close();
  }
  dropIndex(harness.journalPath);
  const denseServer = harness.build(idleProtocol);
  let dense: string;
  try {
    const session = denseServer.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.equal(fastOf(session).fast, null, 'without a manifest the replay stays dense');
    harness.authCalls.count = 0;
    dense = capture(session, harness.authCalls);
  } finally {
    await denseServer.close();
  }
  return { hydrate, dense, installed };
}

/** The byte range of the journal line whose changes include `marker`. */
function lineRange(bytes: Buffer, marker: string): { start: number; end: number } {
  const text = bytes.toString('utf8');
  const lines = text.split('\n');
  let start = 0;
  for (let index = 0; index < lines.length; index += 1) {
    const line = lines[index]!;
    const length = Buffer.byteLength(line, 'utf8');
    if (line.includes(marker)) return { start, end: start + length };
    start += length + 1;
  }
  throw new Error(`fixture line with ${marker} not found`);
}

test('hydrate + tail equals dense: records, public pages and auth counts on a tool-round journal', async t => {
  const harness = workspace(t, 3);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 3);
  const before = readFileSync(harness.journalPath);
  await harness.close();
  assert.equal(existsSync(join(indexDirectoryFor(harness.journalPath), 'manifest.json')), true, 'the clean close published');
  assert.deepEqual(readFileSync(harness.journalPath), before, 'close must not touch canonical bytes');

  const { hydrate, dense } = await captureBoth(harness);
  assert.equal(hydrate, dense, 'hydrate and dense must serialize identically');

  // Reopen after the dense pass republished: the hydrate path installs again.
  const server = harness.build(idleProtocol);
  try {
    const reopened = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.notEqual(fastOf(reopened).fast, null);
    assert.equal(
      stateDigestOfRecords(new Map([...reopened.journal.snapshot()])),
      stateDigestOfRecords(new Map([...reopened.journal.records])),
      'the steady snapshot and records folds agree after a hydrate reopen',
    );
  } finally {
    await server.close();
  }
});

test('random append/torn-tail/restart/drop-manifest sequence stays dense-equivalent', async t => {
  const harness = workspace(t, 3);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 3);
  await harness.close();

  // mulberry32, seed fixed before the run; the sequence is part of the record.
  let state = 20261116;
  const random = (): number => {
    state |= 0; state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
  for (let iteration = 0; iteration < 12; iteration += 1) {
    const roll = random();
    if (roll < 0.4) {
      // append one plain batch through the public write path
      const server = harness.build(idleProtocol);
      const live = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
      live.journal.append([{ id: `note:rand-${iteration}`, value: { n: iteration } }] satisfies Change[]);
      await server.close();
    } else if (roll < 0.6) {
      // torn tail: drop the last newline (a complete batch missing its terminator)
      const bytes = readFileSync(harness.journalPath);
      if (bytes[bytes.length - 1] === 0x0a) writeFileSync(harness.journalPath, bytes.subarray(0, bytes.length - 1));
    } else if (roll < 0.8) {
      // process restart happens inside captureBoth anyway; assert the seq survives one
      const server = harness.build(idleProtocol);
      const live = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
      assert.ok(live.journal.seq > 0);
      await server.close();
    } else {
      dropIndex(harness.journalPath);
    }
    const { hydrate, dense } = await captureBoth(harness);
    assert.equal(hydrate, dense, `iteration ${iteration} (roll ${roll.toFixed(3)}) diverged from the dense oracle`);
  }
  void t;
});

test('covered miss is not corruption: unknown ids read as not-admitted inside the covered keyspace', async t => {
  const harness = workspace(t, 2);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 2);
  await harness.close();
  const server = harness.build(idleProtocol);
  try {
    const cold = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.notEqual(fastOf(cold).fast, null);
    assert.equal(cold.findInput('no-such-input'), null, 'a covered keyspace miss reads as not admitted');
    assert.equal(cold.journal.records.has('input:no-such-input'), false);
    assert.equal(cold.journal.firstCommitSeq('input:no-such-input'), undefined);
    const admitted = [...cold.journal.records.keys()].find(id => id.startsWith('input:'));
    assert.ok(admitted !== undefined);
    assert.notEqual(cold.findInput(admitted.slice('input:'.length)), null, 'a covered id resolves');
  } finally {
    await server.close();
  }
  void t;
});

test('tail batches resolve mandatory bodies at open; repairTail precedes the manifest judgment', async t => {
  const harness = workspace(t, 2);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 2);
  await harness.close();
  // The fixture's one externalized body belongs to a closed prefix request.
  const rows = readFileSync(harness.journalPath, 'utf8').trimEnd().split('\n');
  let descriptor: { artifactRef: string; bytes: number } | undefined;
  for (const line of rows) {
    const row = JSON.parse(line) as { changes: { id: string; value: Record<string, unknown> }[] };
    for (const change of row.changes) {
      if (change.id.startsWith('request:') && change.value.resultBody !== undefined) {
        descriptor = change.value.resultBody as { artifactRef: string; bytes: number };
      }
    }
  }
  assert.ok(descriptor !== undefined, 'the fixture externalized one body');
  const artifact = join(dirname(harness.journalPath), `${harness.sessionId}.artifacts`, `${descriptor.artifactRef}.json`);
  assert.equal(existsSync(artifact), true);

  // A torn tail batch whose request cites the body: repairTail runs before the
  // manifest judgment, keeps the content-complete batch, and its hydration
  // reads the cited body at open.
  const writeTornTail = (): void => {
    const current = readFileSync(harness.journalPath, 'utf8').trimEnd().split('\n');
    const physical = { version: 1, seq: current.length + 1, changes: [{ id: 'request:tail-cite', value: { requestRef: 'tail-cite', result: { stop: 'stop' }, resultBody: descriptor } }] };
    writeFileSync(harness.journalPath, Buffer.concat([readFileSync(harness.journalPath), Buffer.from(JSON.stringify(physical), 'utf8')]));
  };
  writeTornTail();
  const keptServer = harness.build(idleProtocol);
  try {
    const kept = keptServer.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.notEqual(fastOf(kept).fast, null, 'the torn tail is a tail candidate, not a manifest mismatch');
    assert.equal(kept.journal.records.has('request:tail-cite'), true, 'repairTail kept the content-complete batch');
  } finally {
    await keptServer.close();
  }

  // The same torn tail with the cited body deleted must fail at open — the
  // tail has no verified standing, in both paths.
  writeTornTail();
  rmSync(artifact);
  await rejectsCorruptOpen(harness, false);
  void t;
});

test('corruption matrix: both paths reject the same class at their endpoints; a broken index restores dense', async t => {
  // 错 seq 与坏 UTF-8 都落在 input:round-0 的最新行上：恢复窗口的整表迭代核该
  // 行摘要，快速路径与 dense 同在 open 端点拒绝。
  const seqShift = workspace(t, 2);
  {
    const session = seqShift.open(new RoundProtocol());
    await completeRounds(session, seqShift.clock, 2);
    await seqShift.close();
  }
  {
    const bytes = readFileSync(seqShift.journalPath);
    const { start, end } = lineRange(bytes, '"input:round-0"');
    const line = bytes.subarray(start, end).toString('utf8');
    const shifted = line.includes('"seq":2') ? line.replace('"seq":2', '"seq":9') : line.replace('"seq":1', '"seq":8');
    assert.notEqual(shifted, line, 'the seq digit must shift within the same byte length');
    writeFileSync(seqShift.journalPath, Buffer.concat([bytes.subarray(0, start), Buffer.from(shifted, 'utf8'), bytes.subarray(end)]));
  }
  await rejectsCorruptOpen(seqShift, false);
  await rejectsCorruptOpen(seqShift, true);

  const utf8 = workspace(t, 2);
  {
    const session = utf8.open(new RoundProtocol());
    await completeRounds(session, utf8.clock, 2);
    await utf8.close();
  }
  {
    const bytes = readFileSync(utf8.journalPath);
    const { start } = lineRange(bytes, '"input:round-0"');
    bytes[start + 10] = 0xff;
    writeFileSync(utf8.journalPath, bytes);
  }
  await rejectsCorruptOpen(utf8, false);
  await rejectsCorruptOpen(utf8, true);

  // 正文摘要不符：闭合历史请求的 artifact 被改写。dense 在 open 端点拒绝；
  // 快速路径 open 成功（不读闭合正文），物化该历史时同类拒绝。
  const body = workspace(t, 2);
  {
    const session = body.open(new RoundProtocol());
    await completeRounds(session, body.clock, 2);
    await body.close();
  }
  const artifactDir = join(dirname(body.journalPath), `${body.sessionId}.artifacts`);
  const essential = essentialArtifactRefs(body.journalPath);
  const artifacts = readdirSync(artifactDir).filter(name => name.endsWith('.json') && !essential.has(name));
  assert.ok(artifacts.length >= 1, 'a closed, non-essential body remains to damage');
  const damaged = join(artifactDir, artifacts[0]!);
  const good = readFileSync(damaged);
  writeFileSync(damaged, Buffer.from(`x${good.toString('utf8').slice(1)}`, 'utf8'));
  {
    const server = body.build(idleProtocol);
    const cold = server.openSession({ channel: body.channel, sessionId: body.sessionId, principal: PRINCIPAL }) as Session;
    try {
      assert.notEqual(fastOf(cold).fast, null, 'the hydrate path does not read the closed body at open');
      assert.throws(() => [...cold.journal.snapshot()], corrupt, 'materializing the damaged history rejects corrupt-session');
    } finally {
      // The close-time settlement iterates records as a consumption and meets
      // the damaged body; the dense path of the same volume fails at open.
      await server.close().catch(error => {
        if (!corrupt(error)) throw error;
      });
    }
  }
  await rejectsCorruptOpen(body, true);

  // 索引页损坏（截断 / 行字节改写）+ journal 完好 → dense 恢复成功且与从未有
  // 索引逐字节一致。
  const intact = workspace(t, 2);
  {
    const session = intact.open(new RoundProtocol());
    await completeRounds(session, intact.clock, 2);
    await intact.close();
  }
  const baseline = await captureBoth(intact);
  assert.equal(baseline.hydrate, baseline.dense);
  const generationDir = join(indexDirectoryFor(intact.journalPath), 'g');
  const truncateTarget = join(generationDir, readdirSync(generationDir)[0]!);
  const generationBytes = readFileSync(truncateTarget);
  writeFileSync(truncateTarget, generationBytes.subarray(0, generationBytes.length - 4));
  const truncated = await captureBoth(intact);
  assert.equal(truncated.hydrate, truncated.dense, 'a truncated generation discards to dense and restores everything');
  const flipTarget = join(generationDir, readdirSync(generationDir)[0]!);
  const flipBytes = readFileSync(flipTarget);
  flipBytes[10] ^= 0xff;
  writeFileSync(flipTarget, flipBytes);
  const flipped = await captureBoth(intact);
  assert.equal(flipped.hydrate, flipped.dense, 'a flipped generation byte discards to dense');

  // manifest 篡改（逐字段）一律废弃回 dense。
  const mutations: readonly ((manifest: Record<string, unknown>) => void)[] = [
    manifest => { manifest.indexVersion = 99; },
    manifest => { (manifest.session as Record<string, unknown>).channel = 'elsewhere'; },
    manifest => { (manifest.frontier as Record<string, unknown>).lineDigest = 'f'.repeat(64); },
    manifest => { (manifest.frontier as Record<string, unknown>).offset = 3; },
    manifest => { (manifest.index as Record<string, unknown>).generation = 'a'.repeat(64); },
    manifest => { (manifest.verification as Record<string, unknown>).stateDigest = 'e'.repeat(64); },
    manifest => { (manifest.verification as Record<string, unknown>).family = 'someone-else'; },
  ];
  for (const mutate of mutations) {
    const tampered = workspace(t, 2);
    {
      const session = tampered.open(new RoundProtocol());
      await completeRounds(session, tampered.clock, 2);
      await tampered.close();
    }
    const manifestPath = join(indexDirectoryFor(tampered.journalPath), 'manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as Record<string, unknown>;
    mutate(manifest);
    writeFileSync(manifestPath, JSON.stringify(manifest));
    const outcome = await captureBoth(tampered);
    assert.equal(outcome.hydrate, outcome.dense, 'a tampered manifest must serve exactly the dense view');
  }
});

test('append invalidation: the tail candidate replays, a forced publication realigns the fold', async t => {
  const harness = workspace(t, 2);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 2);
  await harness.close();
  const server = harness.build(idleProtocol);
  try {
    const cold = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.notEqual(fastOf(cold).fast, null);
    const frontier = manifestOf(harness.journalPath).frontier.seq;
    cold.journal.append([{ id: 'note:after-frontier', value: { ok: true } }]);
    assert.equal(cold.journal.seq, frontier + 1, 'the tail candidate replayed on top of the verified frontier');
    cold.journal.requestForcedPublication();
    cold.journal.append([{ id: 'note:force', value: { ok: true } }]);
    const republished = manifestOf(harness.journalPath);
    assert.equal(republished.frontier.seq, cold.journal.seq, 'the forced publication covers the tail');
    const steady = stateDigestOfRecords(new Map([...cold.journal.snapshot()]));
    assert.equal(steady, stateDigestOfRecords(new Map([...cold.journal.records])), 'records fold matches the snapshot fold');
  } finally {
    await server.close();
  }
  const reopened = harness.build(idleProtocol).openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
  assert.notEqual(fastOf(reopened).fast, null);
  assert.equal(stateDigestOfRecords(new Map([...reopened.journal.snapshot()])), stateDigestOfRecords(new Map([...reopened.journal.records])));
});

test('residency: closed externalized bodies stay unread at open; only the essential set is read', async t => {
  const rounds = 4;
  const harness = workspace(t, rounds);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, rounds);
  await harness.close();
  const artifactDir = join(dirname(harness.journalPath), `${harness.sessionId}.artifacts`);
  const bodies = readdirSync(artifactDir).filter(name => name.endsWith('.json'));
  assert.equal(bodies.length, rounds * 2, 'each round externalized its direct and done bodies');
  const rows = readFileSync(harness.journalPath, 'utf8').trimEnd().split('\n');
  // The essential set at open: the latest workflow checkpoint's cached requests.
  const essentialBodies = essentialArtifactRefs(harness.journalPath);
  assert.equal(essentialBodies.size, 1, 'the essential set cites exactly the latest round body');
  for (const name of bodies) {
    if (!essentialBodies.has(name)) rmSync(join(artifactDir, name));
  }
  const server = harness.build(idleProtocol);
  try {
    const cold = server.openSession({ channel: harness.channel, sessionId: harness.sessionId, principal: PRINCIPAL }) as Session;
    assert.notEqual(fastOf(cold).fast, null, 'the hydrate path opens with every closed body gone');
    const fast = fastOf(cold).fast as { lines: Map<number, unknown> } | null;
    const lineCount = fast?.lines.size ?? -1;
    assert.equal(lineCount, 0, `open residency materialized ${String(lineCount)} whole lines; per-record values must carry the essential set instead`);
    // Page reads parse on demand with digest verification — the closed bodies
    // are gone, so a full materialization fails instead of serving placeholders.
    assert.throws(() => [...cold.journal.snapshot()], corrupt, 'materializing closed history without its bodies is damage, not a placeholder');
  } finally {
    // The close-time settlement iterates the record map as a consumption; on
    // this volume it meets the deleted closed bodies and rejects — the dense
    // path of the same volume already failed earlier, at open.
    await server.close().catch(error => {
      if (!corrupt(error)) throw error;
    });
  }

  // dense on the same volume keeps the existing behavior: open fails.
  await rejectsCorruptOpen(harness, true);
});

test('a missing essential body still fails the hydrate open', async t => {
  const harness = workspace(t, 1);
  const session = harness.open(new RoundProtocol());
  await completeRounds(session, harness.clock, 1);
  await harness.close();
  const artifactDir = join(dirname(harness.journalPath), `${harness.sessionId}.artifacts`);
  for (const name of readdirSync(artifactDir)) rmSync(join(artifactDir, name));
  await rejectsCorruptOpen(harness, false);
});

test('interactive journals keep the dense replay', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-hydrate-interactive-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  mkdirSync(join(directory, 'talk'), { recursive: true });
  const journalPath = join(directory, 'talk', '7f9b1c72-0d1a-4c66-9a34-0f6b0d24e001.jsonl');
  const protocol: ProviderProtocol = {
    async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
      yield { type: 'result' as const, text: 'ans', stop: 'stop' as const };
    },
  };
  const build = (arm: ProviderProtocol): AgentServer => createAgentServer({
    dataDir: directory,
    channels: [defineInteractiveChannel({ name: 'talk', version: '1', model: 'prov/text', instructions: 'Talk.', sampling: { maxOutputTokens: 64 }, tools: [] })],
    providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol: arm,
  }) as AgentServer;
  const first = build(protocol);
  const live = first.createSession({ channel: 'talk', sessionId: '7f9b1c72-0d1a-4c66-9a34-0f6b0d24e001', principal: PRINCIPAL }) as Session;
  await (await live.submit('r1', 'hello')).wait();
  await first.close();
  assert.equal(existsSync(join(indexDirectoryFor(journalPath), 'manifest.json')), true, 'the interactive close published a manifest');

  const second = build(idleProtocol);
  t.after(() => second.close());
  const reopened = second.openSession({ channel: 'talk', sessionId: '7f9b1c72-0d1a-4c66-9a34-0f6b0d24e001', principal: PRINCIPAL }) as Session;
  assert.equal(fastOf(reopened).fast, null, 'interactive reopen walks whole histories at open: dense fallback');
  const page = reopened.listInputs({ limit: 10 });
  assert.equal(page.items.length, 1);
  assert.equal(page.items[0]!.status, 'completed');
});
