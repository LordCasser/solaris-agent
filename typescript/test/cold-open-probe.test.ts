/** T6 片 0 冷开测量协议探针（sol E0 = grok 片 0）。

    本文件是测量任务，不是产品代码：除本文件与结果报告外不改任何源码/合同/文档，
    不做 git 提交。协议依据 docs/reviews/t6-implementation-guide-sol-2026-11-14.md §4、
    t6-implementation-guide-grok-2026-11-14.md §4 与 t6-dual-review-synthesis-2026-11-14.md
    §2 D2（触发门以本文件头部常量为准，跑前写死，不得看结果后调）。

    试验设计：
    - 形状 R：B = 真实 journal fixtures/macro-hourly/f16b87f3-….jsonl 原样前缀
      （连同一份 .artifacts/ 复制到隔离卷）；2B = 同一前缀 + 用公开 SDK 写路径
      （defineLoopChannel+createAgentServer+openSession+recover+调度时钟驱动真实
      loop 轮次）追加已闭合批次至字节约 2 倍，再接两边相同的未收尾尾部
      （2 个完整 note: 批次，跨尺寸仅 seq 不同）。
    - 形状 H：同一生成器从空卷生成的独立 loop 会话，每轮模型结果文本约 1MiB 且
      逐轮唯一（> INLINE_BODY_BYTES=8192，走 resultBody artifact），只用于 N1 正文门。
    - 端点：E4=listSessions（目录仅该冷 session，内部做一次完整冷加载 coldView）
      → E1=openSession（先断言句柄表无该 session，并把尾部重新截成未收尾）
      → E2=listInputs({limit:50}) → E3=messages({limit:50})（loop channel 不支持则如实记）。
    - 分段（探针内计时，不进产品指标）：S1 文件读取（同文件等价 readFileSync 代理 +
      load−replay−repairTail 推导交叉核对）/ S2 行解码+parse（replay−hydrate 段）/
      S3 decodeResponses（hydrate 段，resultBody artifact 字节单计）/ S4 Session.restore /
      S5 投影（E2 计时段）。
    - fresh-process 对照：每样本由父测试 spawn 新 Node 进程；控制臂为只含 1 个初始
      批次的空 loop session；D = median(E1_目标) − median(E1_空)。B/2B 交替各 PAIRS 次。
    - 实现指纹：探针从 journal 自身 system 消息剥出 channel instructions（guard 前缀 +
      END_OBLIGATION 后缀），重建 binding 描述符，其 availableHash 与 journal boundHash
      逐字节一致（b9e21126…），因此 openSession 后 recover() 可通过实现门并续写真实轮次。
    - 运行方式：PATH=/opt/homebrew/bin:$PATH npm run build 后
      `node --test dist/test/cold-open-probe.test.js`（Node ≥ 24）；
      worker 由父测试以 process.execPath 重新 spawn 本编译产物，argv 带 --cold-open-worker。 */

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  closeSync, cpSync, existsSync, ftruncateSync, mkdirSync, mkdtempSync, openSync,
  readFileSync, readdirSync, readSync, rmSync, statSync, statfsSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import os from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { END_OBLIGATION } from '../src/core/tool/end.js';
import { classifySource, foldRowsLatest, indexDirectoryFor, observeSource, parseGeneration, serializeRows } from '../src/storage/journalIndex.js';
import { createAgentServer, defineLoopChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { Session } from '../src/session/session.js';
import { Journal } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';
import type { Timer } from '../src/util/time.js';
import { useClock } from '../src/util/time.js';

/** ---------- 触发门（合成裁决 D2；跑前写死，不得事后调） ---------- */

/** 主门：D(2B) > 1.5 × D(B) 且 D(2B) > 500ms → 触发 T6（按合并切片表从片 3 起）。 */
const GATE_MAIN_RATIO = 1.5;
const GATE_MAIN_ABS_MS = 500;
/** 并列绝对门：形状 R 样本池 E1 p95 > 250ms 或 E2 p95 > 500ms → 触发 T6。 */
const GATE_E1_P95_MS = 250;
const GATE_E2_P95_MS = 500;
/** N1 门（形状 H）：E1 读取的 resultBody artifact 字节 > 100MB 且 S3 中位 > D_H/2
    → 触发 N1（先走片 2 根句子 change），非 T6 直接实施。 */
const GATE_N1_ARTIFACT_BYTES = 100 * 1024 * 1024;
/** 字符串门：形状 R 在整文件 TextDecoder 处失败（上限 536,870,888 UTF-16 单元）
    → 判定「需流式重放（片 1）」，非 T6 触发。 */
const STRING_UTF16_UNITS = 536_870_888;

/** ---------- 试验身份与夹具常量 ---------- */

const PAIRS = 7; // B/2B 交替各 ≥5 次（时间允许 10 次；本机取 7 对）
const CONTROL_SAMPLES = 3;
const H_SAMPLES = 5;
const CHANNEL = 'macro-hourly';
const SESSION_ID = 'f16b87f3-0605-4559-ad51-7307c154ffcc';
const PRINCIPAL = { namespace: 'solaris', id: 'macro-observatory', scope: 'research' };
const MACRO_CALLS_PER_INVESTIGATION = 12;
const H_RESULT_BYTES = 1024 * 1024; // 每轮结果文本字节数（>8192 → resultBody artifact）
const H_ROUNDS = 115; // ≈115MiB resultBody artifact 字节
const CLOCK_START = '2026-11-14T15:01:40.000Z'; // 真实 journal 最后 nextAt 之后
const INTERVAL_MS = 3_600_000;

const tailValue = (): unknown => ({ kind: 'cold-open-probe-tail', note: 'identical-tail-batch', padding: 'p'.repeat(64) });
const tailBatches = (): Change[] => [
  { id: 'note:cold-open-tail-1', value: tailValue() },
  { id: 'note:cold-open-tail-2', value: tailValue() },
];

const thisFile = fileURLToPath(import.meta.url);
const repoRoot = join(dirname(thisFile), '..', '..', '..');
const sourceJournal = join(repoRoot, 'fixtures', 'macro-hourly', `${SESSION_ID}.jsonl`);
const sourceArtifacts = join(repoRoot, 'fixtures', 'macro-hourly', `${SESSION_ID}.artifacts`);

const PROVIDER = {
  id: 'primary',
  type: 'chat-completions' as const,
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer' as const, credentialRef: 'primary-key' },
  outputLimitField: 'max_tokens' as const,
  models: [{ id: 'glm-5.3-flash', contextTokens: 1_000_000, maxOutputTokens: 131_072 }],
};

const SNAPSHOT = (): string => JSON.stringify({ snapshotId: 'probe-snapshot', generated: 'x'.repeat(9000), quotes: [], sources: [] });

function macroSnapshotTool() {
  return defineTool({
    name: 'macro_snapshot',
    description: 'Probe snapshot evidence.',
    parameters: { type: 'object', properties: {}, additionalProperties: false },
    execute: () => SNAPSHOT(),
  });
}

/** 形状 R 协议 stub：一次调查内先 MACRO_CALLS 次 macro_snapshot，再以 end 收束。
    必须显式调用 end：纯文本不结束调查，会触发运行时纠偏反馈循环。 */
function shapeRProtocol(calls: { count: number }): ProviderProtocol {
  return {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      return (async function* () {
        calls.count += 1;
        const messages = request.payload?.messages ?? [];
        const assistants = messages.filter(message => message.role === 'assistant').length;
        if (assistants < MACRO_CALLS_PER_INVESTIGATION) {
          yield { type: 'result' as const, text: '', stop: 'tools' as const, toolCalls: [{ id: `call-${calls.count}`, name: 'macro_snapshot', arguments: '{}' }] };
        } else {
          yield {
            type: 'result' as const, text: '', stop: 'tools' as const,
            toolCalls: [{ id: `end-${calls.count}`, name: 'end', arguments: '{"text":"{\\"snapshotId\\":\\"probe-snapshot\\",\\"title\\":\\"probe\\"}"}' }],
          };
        }
      })();
    },
  };
}

/** 形状 H 协议 stub：首个模型调用即以大文本（>8KB → resultBody）+ end 收束；
    文本逐次唯一，避免内容寻址 artifact 去重。 */
function shapeHProtocol(calls: { count: number }): ProviderProtocol {
  return {
    stream(_request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      return (async function* () {
        calls.count += 1;
        yield {
          type: 'result' as const,
          text: JSON.stringify({ round: calls.count, body: 'z'.repeat(H_RESULT_BYTES) }),
          stop: 'tools' as const,
          toolCalls: [{ id: `end-${calls.count}`, name: 'end', arguments: '{"text":"small-end"}' }],
        };
      })();
    },
  };
}

/** 测量 worker 与夹具准备共同使用的 channel 装配（指令文本逐字节来自 journal）。 */
function buildChannel(instructions: string) {
  return defineLoopChannel({
    name: CHANNEL,
    version: '1',
    intervalMs: INTERVAL_MS,
    limits: { timeoutMs: 55 * 60_000, maxModelCalls: 1000, maxToolCalls: 1000 },
    initial: () => null,
    execute: {
      configurations: {
        analyst: {
          model: 'primary/glm-5.3-flash',
          instructions,
          sampling: { maxOutputTokens: 131_072 },
          tools: ['macro_snapshot'],
          end: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
        },
      },
    },
    async advance(_progress, ctx) {
      const candidate: unknown = await ctx.investigate('research-0', 'analyst', 'go');
      if (candidate === null || typeof candidate !== 'object' || Array.isArray(candidate) || !('text' in candidate) || typeof candidate.text !== 'string') {
        throw new Error('probe investigation did not return an end candidate');
      }
      await ctx.finish(candidate.text);
    },
  });
}

const idleProtocol: ProviderProtocol = {
  stream(_request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
    return (async function* () { throw new Error('probe protocol must not be called by a measurement sample'); })();
  },
};

/** 从 journal 头部（≤512KB，system 消息必在其中）剥出 channel instructions：
    guard 前缀 + END_OBLIGATION 后缀。剥出的文本重建出的实现指纹与 journal
    boundHash 逐字节一致（见探针头注）。 */
function instructionsOfJournal(journalPath: string): string {
  const guard = readFileSync(join(repoRoot, 'typescript', 'src', 'core', 'prompts', 'foundation', 'guard.md'), 'utf8').trim();
  const suffix = `\n\n${END_OBLIGATION}`;
  const head = (() => {
    const handle = openSync(journalPath, 'r');
    try {
      const budget = Buffer.alloc(512 * 1024);
      const read = readSync(handle, budget, 0, budget.length, 0);
      return budget.subarray(0, read).toString('utf8');
    } finally {
      closeSync(handle);
    }
  })();
  for (const line of head.split('\n')) {
    if (line === '') continue;
    const row = JSON.parse(line) as { changes: { id: string; value: { role?: string; content?: string } }[] };
    for (const change of row.changes) {
      if (change.id.startsWith('message:') && change.value.role === 'system' && typeof change.value.content === 'string') {
        const content = change.value.content;
        assert.ok(content.startsWith(`${guard}\n\n`), 'journal system message must carry the guard prefix');
        assert.ok(content.endsWith(suffix), 'journal system message must carry the end obligation suffix');
        return content.slice(guard.length + 2, content.length - suffix.length);
      }
    }
  }
  throw new Error(`no system message in ${journalPath}`);
}

function assembleServer(dataDir: string, instructions: string, protocol: ProviderProtocol): AgentServer {
  return createAgentServer({
    dataDir,
    channels: [buildChannel(instructions)],
    providers: [PROVIDER],
    registeredTools: [macroSnapshotTool()],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

class FakeTimer implements Timer {
  cancelled = false;
  constructor(readonly at: number, readonly callback: () => void) {}
  cancel(): void { this.cancelled = true; }
}

class FakeClock {
  private current = Date.parse(CLOCK_START);
  readonly timers: FakeTimer[] = [];
  now(): string { return new Date(this.current).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = new FakeTimer(this.current + ms, callback);
    this.timers.push(timer);
    return timer;
  }
  advance(ms: number): void { this.current += ms; }
  /** Fire every due timer; resolves microtasks and waits for idle between waves. */
  async fireDue(session: Session): Promise<void> {
    for (let turn = 0; turn < 64; turn += 1) {
      const due = this.timers.filter(timer => !timer.cancelled && timer.at <= this.current);
      if (due.length === 0) return;
      for (const timer of due) {
        timer.cancelled = true;
        const index = this.timers.indexOf(timer);
        if (index >= 0) this.timers.splice(index, 1);
      }
      for (const timer of due) timer.callback();
      await new Promise(resolve => setImmediate(resolve));
      await session.whenIdle();
    }
  }
  /** Advance one interval, fire the schedule and wait for the admitted round. */
  async nextRound(session: Session): Promise<'completed' | 'failed' | 'none'> {
    const known = new Set(session.submissions.keys());
    this.advance(INTERVAL_MS);
    await this.fireDue(session);
    const admitted = [...session.submissions.keys()].filter(id => !known.has(id));
    if (admitted.length === 0) return 'none';
    const result = await session.submissions.get(admitted[0])?.wait();
    await session.whenIdle();
    return result === undefined ? 'none' : result.status === 'completed' ? 'completed' : 'failed';
  }
}

/** 恢复「未收尾尾部」状态：尾部批次的换行若已被上一次 open 的 repairTail 补回，
    截去之；否则原样（夹具在准备后本就以未收尾结尾）。两种情况都断言尾部在位。 */
function ensureUnterminatedTail(path: string): void {
  const bytes = readFileSync(path);
  assert.ok(bytes.length > 1, 'fixture must not be empty');
  const endsWithNewline = bytes[bytes.length - 1] === 0x0a;
  const body = endsWithNewline ? bytes.subarray(0, bytes.length - 1) : bytes;
  assert.ok(body.toString('utf8').slice(-400).includes('note:cold-open-tail-2'), 'tail segment must be present at the file end');
  if (!endsWithNewline) return;
  const handle = openSync(path, 'r+');
  try {
    ftruncateSync(handle, bytes.length - 1);
  } finally {
    closeSync(handle);
  }
}

function copyVolume(target: string): void {
  mkdirSync(join(target, CHANNEL), { recursive: true });
  cpSync(sourceJournal, join(target, CHANNEL, `${SESSION_ID}.jsonl`));
  cpSync(sourceArtifacts, join(target, CHANNEL, `${SESSION_ID}.artifacts`), { recursive: true });
}

function sha256File(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

function directoryBytes(path: string): { files: number; bytes: number } {
  let files = 0;
  let bytes = 0;
  for (const entry of readdirSync(path)) {
    const stat = statSync(join(path, entry));
    if (stat.isFile()) {
      files += 1;
      bytes += stat.size;
    }
  }
  return { files, bytes };
}

type VolumeFacts = {
  journalBytes: number;
  batches: number;
  inputs: number;
  resultBodyFiles: number;
  resultBodyBytes: number;
  evidenceFiles: number;
  evidenceBytes: number;
  responseFiles: number;
  responseBytes: number;
};

/** 逐行扫描 journal：批次数、输入数、resultBody/工具证据 artifact 字节（单计）。 */
function scanVolume(dataDir: string): VolumeFacts {
  const journalPath = join(dataDir, CHANNEL, `${SESSION_ID}.jsonl`);
  const inputs = new Set<string>();
  let batches = 0;
  let resultBodyFiles = 0;
  let resultBodyBytes = 0;
  let evidenceFiles = 0;
  let evidenceBytes = 0;
  const walk = (value: unknown, key: string | null): void => {
    if (Array.isArray(value)) {
      for (const item of value) walk(item, key);
      return;
    }
    if (value === null || typeof value !== 'object') return;
    const record = value as Record<string, unknown>;
    if (typeof record.artifactRef === 'string' && typeof record.bytes === 'number') {
      if (key === 'resultBody') {
        resultBodyFiles += 1;
        resultBodyBytes += record.bytes;
      } else {
        evidenceFiles += 1;
        evidenceBytes += record.bytes;
      }
    }
    for (const [child, childValue] of Object.entries(record)) walk(childValue, child);
  };
  for (const line of readFileSync(journalPath, 'utf8').split('\n')) {
    if (line === '') continue;
    batches += 1;
    const row = JSON.parse(line) as { changes: Change[] };
    for (const change of row.changes) {
      if (change.id.startsWith('input:')) inputs.add(change.id);
      walk(change.value, null);
    }
  }
  const responseArtifacts = join(dataDir, CHANNEL, `${SESSION_ID}.artifacts`);
  const responseDirectory = existsSync(responseArtifacts) ? directoryBytes(responseArtifacts) : { files: 0, bytes: 0 };
  return {
    journalBytes: statSync(journalPath).size,
    batches,
    inputs: inputs.size,
    resultBodyFiles,
    resultBodyBytes,
    evidenceFiles,
    evidenceBytes,
    responseFiles: responseDirectory.files,
    responseBytes: responseDirectory.bytes,
  };
}

/** ---------- fresh-process 测量 worker ---------- */

type WorkerSpec = { arm: 'B' | '2B' | 'control' | 'H'; mode: 'dense' | 'hydrate'; dataDir: string; sessionId: string; expectedInputs: number; expectTail: boolean; instructionsPath: string };
type Spans = { load: number; replay: number; hydrate: number; repairTail: number; restore: number; classify: number };

async function runWorker(spec: WorkerSpec): Promise<void> {
  const started = performance.now();
  const journalPath = join(spec.dataDir, CHANNEL, `${spec.sessionId}.jsonl`);
  const normalizeTail = (): void => {
    if (spec.expectTail) ensureUnterminatedTail(journalPath);
  };

  // 片 4 复测模式：dense 逐样本删掉 .index（等价删 manifest 的 dense 进程）。
  // hydrate 必须在截尾之前把前沿重新收到尾部两批之前：dense 臂的 close 会把
  // 整份文件重新发布到末尾，随后 ensureUnterminatedTail 去掉最后一个换行，
  // 前沿就会落到文件外，classify 拒绝，打开退回 dense，复测变成同路径自比。
  if (spec.mode === 'dense') {
    rmSync(indexDirectoryFor(journalPath), { recursive: true, force: true });
  } else if (spec.expectTail) {
    assert.ok(existsSync(join(indexDirectoryFor(journalPath), 'manifest.json')), 'hydrate arm needs the published manifest');
    const batches = readFileSync(journalPath, 'utf8').split('\n').filter(line => line !== '').length;
    assert.ok(batches > 2, 'hydrate arm needs a prefix plus the two-batch tail');
    trimManifestTo(journalPath, batches - 2);
  }

  // 恢复未收尾尾部（上一样本的 open 已把换行补回）。
  normalizeTail();

  // S1 代理：同一文件、同一字节数的等价 readFileSync（暖缓存，不作磁盘 I/O 下界声明）。
  const s1Started = performance.now();
  const s1Bytes = readFileSync(journalPath).length;
  const s1ProxyMs = performance.now() - s1Started;
  assert.equal(s1Bytes, statSync(journalPath).size);

  // 分段计时挂钩：只挂在探针进程内，不进产品代码与产品指标。
  const spans: Spans = { load: 0, replay: 0, hydrate: 0, repairTail: 0, restore: 0, classify: 0 };
  const resetSpans = (): Spans => {
    spans.load = 0;
    spans.replay = 0;
    spans.hydrate = 0;
    spans.repairTail = 0;
    spans.restore = 0;
    spans.classify = 0;
    return { ...spans };
  };
  type Method = (...args: never[]) => unknown;
  const wrap = (owner: object, key: string, accrue: (ms: number) => void): void => {
    const methods = owner as unknown as Record<string, Method>;
    const original = methods[key];
    methods[key] = function (this: unknown, ...args: never[]) {
      const t0 = performance.now();
      try {
        return original.apply(this, args);
      } finally {
        accrue(performance.now() - t0);
      }
    };
  };
  wrap(Journal.prototype, 'load', ms => { spans.load += ms; });
  wrap(Journal.prototype, 'observeIndex', ms => { spans.classify += ms; });
  wrap(Journal.prototype, 'replay', ms => { spans.replay += ms; });
  wrap(Journal.prototype, 'hydrate', ms => { spans.hydrate += ms; });
  wrap(Journal.prototype, 'repairTail', ms => { spans.repairTail += ms; });
  wrap(Session, 'restore', ms => { spans.restore += ms; });

  const instructions = instructionsOfJournal(spec.instructionsPath);
  const server = assembleServer(spec.dataDir, instructions, idleProtocol);
  const registry = (): number => (server as unknown as { sessions: Map<string, unknown> }).sessions.size;
  const importAssemblyMs = performance.now() - started;
  assert.equal(registry(), 0, 'handle table must not hold the session before open');

  // E4：目录仅该冷 session，listSessions 内部做一次完整冷加载（coldView）。
  resetSpans();
  const e4Started = performance.now();
  const views = server.listSessions({ channel: CHANNEL, principal: PRINCIPAL });
  const e4Ms = performance.now() - e4Started;
  const spansE4: Spans = { ...spans };
  assert.equal(views.length, 1);
  assert.equal(registry(), 0, 'coldView must not register the session');

  // E4 的冷加载会补上换行，并在 close 时把前沿发布到文件末尾。
  // E1 前再次截尾之后必须把前沿收回尾部之前，否则 size < frontier，快速路径被拒绝。
  normalizeTail();
  const hydrateVerdict = spec.mode === 'hydrate' && spec.expectTail ? retargetHydrate(journalPath) : null;
  resetSpans();
  const e1Started = performance.now();
  let session: Session | null = null;
  let e1Ms: number | null = null;
  let e1Error: string | null = null;
  try {
    session = server.openSession({ channel: CHANNEL, sessionId: spec.sessionId, principal: PRINCIPAL }) as Session;
    e1Ms = performance.now() - e1Started;
    assert.equal(registry(), 1, 'openSession must register exactly the target session');
  } catch (error) {
    e1Ms = performance.now() - e1Started;
    e1Error = error instanceof Error && 'code' in error ? String((error as { code: unknown }).code) : 'unknown';
  }
  const spansE1: Spans = { ...spans };

  let e2Ms: number | null = null;
  let e2Items: number | null = null;
  let e2Cursor: string | null = null;
  let e3Ms: number | null = null;
  let e3Code: string | null = null;
  if (session !== null) {
    const e2Started = performance.now();
    const page = session.listInputs({ limit: 50 });
    e2Ms = performance.now() - e2Started;
    e2Items = page.items.length;
    e2Cursor = page.nextCursor;
    assert.ok(e2Items <= 50);

    const e3Started = performance.now();
    try {
      session.messages({ limit: 50 });
      e3Ms = performance.now() - e3Started;
    } catch (error) {
      e3Ms = performance.now() - e3Started;
      e3Code = error instanceof Error && 'code' in error ? String((error as { code: unknown }).code) : 'unknown';
    }
  }

  const facts = scanVolume(spec.dataDir);
  const sample = {
    arm: spec.arm,
    mode: spec.mode,
    inputs: session === null ? null : session.inputs.size,
    batches: session === null ? facts.batches : session.journal.seq,
    journalBytes: facts.journalBytes,
    resultBodyBytes: facts.resultBodyBytes,
    resultBodyFiles: facts.resultBodyFiles,
    evidenceBytes: facts.evidenceBytes,
    evidenceFiles: facts.evidenceFiles,
    importAssemblyMs: Number(importAssemblyMs.toFixed(1)),
    s1ProxyMs: Number(s1ProxyMs.toFixed(1)),
    e1Ms: e1Ms === null ? null : Number(e1Ms.toFixed(1)),
    e1Error,
    e2Ms: e2Ms === null ? null : Number(e2Ms.toFixed(1)),
    e3Ms: e3Ms === null ? null : Number(e3Ms.toFixed(1)),
    e3Code,
    e4Ms: Number(e4Ms.toFixed(1)),
    e2Items,
    e2Cursor: e2Cursor === null ? null : 'present',
    spansE1,
    spansE4,
    hydrateVerdict,
    loadavg: os.loadavg().map(value => Number(value.toFixed(2))),
  };
  console.log(`COLD_OPEN_SAMPLE ${JSON.stringify(sample)}`);
  await server.close();
}

/** ---------- 父测试：夹具准备 + 样本轮转 + 门判定 ---------- */

type Sample = {
  arm: string;
  mode: 'dense' | 'hydrate';
  e1Ms: number | null;
  e1Error: string | null;
  e2Ms: number | null;
  e3Ms: number | null;
  e3Code: string | null;
  e4Ms: number;
  s1ProxyMs: number;
  importAssemblyMs: number;
  inputs: number | null;
  batches: number;
  journalBytes: number;
  resultBodyBytes: number;
  spansE1: Spans;
  loadavg: number[];
  wallMs?: number;
};

function median(values: number[]): number {
  assert.ok(values.length > 0);
  const ordered = [...values].sort((left, right) => left - right);
  const middle = Math.floor(ordered.length / 2);
  return ordered.length % 2 === 1 ? ordered[middle] : (ordered[middle - 1] + ordered[middle]) / 2;
}

function p95(values: number[]): number {
  assert.ok(values.length > 0);
  const ordered = [...values].sort((left, right) => left - right);
  return ordered[Math.min(ordered.length - 1, Math.max(0, Math.ceil(ordered.length * 0.95) - 1))];
}

function spawnSample(spec: Omit<WorkerSpec, 'mode'> & { mode: WorkerSpec['mode'] }): Sample {
  const started = performance.now();
  // 不继承测试运行器的 IPC。Node 26 会在直接执行时跑已注册的 test()；
  // 子进程若连着父运行器的 channel，会被当成又一个测试进程留下。
  const env = { ...process.env };
  delete env.NODE_CHANNEL_FD;
  delete env.NODE_TEST_CONTEXT;
  const result = spawnSync(process.execPath, [thisFile, `--cold-open-worker=${JSON.stringify(spec)}`], {
    encoding: 'utf8',
    env,
    maxBuffer: 8 * 1024 * 1024,
  });
  const wallMs = performance.now() - started;
  assert.equal(result.status, 0, `worker ${spec.arm} failed: ${result.stderr?.slice(0, 2000)}`);
  const line = (result.stdout ?? '').split('\n').find(candidate => candidate.startsWith('COLD_OPEN_SAMPLE '));
  assert.ok(line, `worker ${spec.arm} printed no sample`);
  const sample = JSON.parse(line.slice('COLD_OPEN_SAMPLE '.length)) as Sample;
  sample.wallMs = Number(wallMs.toFixed(1));
  assert.equal(sample.inputs, spec.expectedInputs, `arm ${spec.arm} input count drifted`);
  return sample;
}

async function runProbe(): Promise<void> {
  assert.ok(existsSync(sourceJournal), `source fixture missing: ${sourceJournal}`);
  assert.ok(existsSync(sourceArtifacts), `source artifacts missing: ${sourceArtifacts}`);
  const sourceBytes = statSync(sourceJournal).size;
  const workspace = mkdtempSync(join(tmpdir(), 'solaris-cold-open-probe-'));
  const freeBytes = (() => {
    try {
      const stats = statfsSync(workspace);
      return stats.bavail * stats.bsize;
    } catch {
      return -1;
    }
  })();

  const instructions = instructionsOfJournal(sourceJournal);

  // 形状 R / B：真实前缀原样 + 未收尾尾部（经公开写入器 Journal.append 追加）。
  const volumeB = join(workspace, 'B');
  copyVolume(volumeB);
  const serverB = assembleServer(volumeB, instructions, idleProtocol);
  const sessionB = serverB.openSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
  assert.equal(sessionB.inputs.size, 53);
  for (const batch of tailBatches()) sessionB.journal.append([batch]);
  await serverB.close();
  ensureUnterminatedTail(join(volumeB, CHANNEL, `${SESSION_ID}.jsonl`));

  // 形状 R / 2B：同一前缀 + 公开写路径续写真实 loop 轮次至字节约 2 倍 + 相同尾部。
  const volume2B = join(workspace, '2B');
  copyVolume(volume2B);
  const server2B = assembleServer(volume2B, instructions, shapeRProtocol({ count: 0 }));
  const clock = new FakeClock();
  const restoreClock = useClock(clock);
  const session2B = server2B.openSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
  const targetBytes = 2 * sourceBytes - 700_000;
  let generatedRounds = 0;
  server2B.recover();
  const journal2B = join(volume2B, CHANNEL, `${SESSION_ID}.jsonl`);
  while (statSync(journal2B).size < targetBytes && generatedRounds < 40) {
    const status = await clock.nextRound(session2B);
    if (status !== 'completed') throw new Error(`2B round ${generatedRounds + 1} ended ${status}`);
    generatedRounds += 1;
  }
  assert.ok(generatedRounds >= 1, '2B generation must append rounds through the public write path');
  for (const batch of tailBatches()) session2B.journal.append([batch]);
  await server2B.close();
  useClock(restoreClock);
  ensureUnterminatedTail(journal2B);

  // 形状 H：同一生成器、空卷新会话，多数结果 >8KB 走 resultBody（逐轮唯一正文）。
  const volumeH = join(workspace, 'H');
  const serverH = assembleServer(volumeH, instructions, shapeHProtocol({ count: 0 }));
  const clockH = new FakeClock();
  const restoreClockH = useClock(clockH);
  const sessionH = serverH.createSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
  const firstH = await sessionH.submit('hourly-start', 'go');
  assert.equal((await firstH.wait()).status, 'completed');
  await sessionH.whenIdle();
  serverH.recover();
  for (let round = 0; round < H_ROUNDS; round += 1) {
    const status = await clockH.nextRound(sessionH);
    if (status !== 'completed') throw new Error(`H round ${round + 1} ended ${status}`);
  }
  await serverH.close();
  useClock(restoreClockH);

  // 控制臂：仅 1 个初始批次的空 loop session。
  const volumeControl = join(workspace, 'control');
  mkdirSync(join(volumeControl, CHANNEL), { recursive: true });
  const serverControl = assembleServer(volumeControl, instructions, idleProtocol);
  const sessionControl = serverControl.createSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
  assert.equal(sessionControl.inputs.size, 0);
  await serverControl.close();

  const factsB = scanVolume(volumeB);
  const facts2B = scanVolume(volume2B);
  const factsH = scanVolume(volumeH);
  const tailB = readFileSync(join(volumeB, CHANNEL, `${SESSION_ID}.jsonl`)).subarray(sourceBytes);
  const file2B = readFileSync(journal2B);
  const tail2B = file2B.subarray(file2B.length - tailB.length);
  assert.ok(tailB.length > 0, 'tail segment must exist beyond the common prefix');
  // 尾部按协议「内容跨尺寸仅 seq 不同」：剥掉行 seq 后 changes 必须逐字节相同，
  // 且两侧尾部批次都各自顶在自家前缀之后（seq 连续、各为前缀批数 +1/+2）。
  const tailRows = (bytes: Buffer): { seqs: number[]; changes: string } => {
    const rows = bytes.toString('utf8').split('\n').filter(line => line !== '').map(line => JSON.parse(line) as { seq: number; changes: Change[] });
    return { seqs: rows.map(row => row.seq), changes: JSON.stringify(rows.map(row => row.changes)) };
  };
  const parsedB = tailRows(tailB);
  const parsed2B = tailRows(tail2B);
  assert.deepEqual(parsedB.seqs, [factsB.batches - 1, factsB.batches], 'B tail must sit directly after the common prefix');
  assert.deepEqual(parsed2B.seqs, [facts2B.batches - 1, facts2B.batches], '2B tail must sit directly after its grown prefix');
  const tailsIdentical = parsedB.changes === parsed2B.changes;
  const tailDigest = createHash('sha256').update(tailB).digest('hex');
  const sourceDigest = sha256File(sourceJournal);

  const expected: Record<WorkerSpec['arm'], number> = { B: factsB.inputs, '2B': facts2B.inputs, H: factsH.inputs, control: 0 };
  const samples: Sample[] = [];
  const run = (arm: WorkerSpec['arm']): Sample => spawnSample({
    arm,
    mode: 'dense',
    dataDir: join(workspace, arm),
    sessionId: SESSION_ID,
    expectedInputs: expected[arm],
    expectTail: arm === 'B' || arm === '2B',
    instructionsPath: arm === 'control' ? sourceJournal : join(workspace, arm, CHANNEL, `${SESSION_ID}.jsonl`),
  });

  samples.push(run('control'));
  for (let pair = 0; pair < PAIRS; pair += 1) {
    const order: WorkerSpec['arm'][] = pair % 2 === 0 ? ['B', '2B'] : ['2B', 'B'];
    for (const arm of order) samples.push(run(arm));
    if (pair === Math.floor(PAIRS / 2) - 1) samples.push(run('control'));
  }
  samples.push(run('control'));
  for (let index = 0; index < H_SAMPLES; index += 1) samples.push(run('H'));

  const byArm = (arm: string): Sample[] => samples.filter(sample => sample.arm === arm);
  const e1 = (list: Sample[]): number[] => list.map(sample => sample.e1Ms ?? -1);
  const e2 = (list: Sample[]): number[] => list.map(sample => sample.e2Ms ?? -1);
  const listB = byArm('B');
  const list2B = byArm('2B');
  const listControl = byArm('control');
  const listH = byArm('H');
  const dOf = (list: Sample[]): number => median(e1(list)) - median(e1(listControl));
  const dB = dOf(listB);
  const d2B = dOf(list2B);
  const pooledE1 = [...e1(listB), ...e1(list2B)];
  const pooledE2 = [...e2(listB), ...e2(list2B)];
  const hResultBody = median(listH.map(sample => sample.resultBodyBytes));
  const hS3 = median(listH.map(sample => sample.spansE1.hydrate));
  const dH = median(e1(listH)) - median(e1(listControl));
  const maxDecodeBytes = Math.max(...[...listB, ...list2B].map(sample => sample.journalBytes));
  // 字符串门：任一形状 R 样本 openSession 以 corrupt-session 失败（整文件 TextDecoder 崖）。
  const decodeFailure = [...listB, ...list2B].some(sample => sample.e1Error === 'corrupt-session');

  const gates = {
    main: d2B > GATE_MAIN_RATIO * dB && d2B > GATE_MAIN_ABS_MS,
    absolute: p95(pooledE1) > GATE_E1_P95_MS || p95(pooledE2) > GATE_E2_P95_MS,
    n1: hResultBody > GATE_N1_ARTIFACT_BYTES && hS3 > dH / 2,
    string: decodeFailure,
  };
  const enoughEvidence = tailsIdentical
    && listB.length >= 5 && list2B.length >= 5 && listControl.length === CONTROL_SAMPLES
    && listB.every(sample => sample.e1Ms !== null) && list2B.every(sample => sample.e1Ms !== null);

  const spanOf = (list: Sample[], pick: (sample: Sample) => number): number => median(list.map(pick));
  const armStats = (list: Sample[]) => ({
    e1: e1(list),
    e2: e2(list),
    e4: list.map(sample => Number(sample.e4Ms.toFixed(1))),
    medianE1: median(e1(list)),
    minE1: Math.min(...e1(list)),
    maxE1: Math.max(...e1(list)),
    p95E1: p95(e1(list)),
    medianE2: median(e2(list)),
    medianE4: median(list.map(sample => sample.e4Ms)),
    medianS1Proxy: spanOf(list, sample => sample.s1ProxyMs),
    medianS1Derived: spanOf(list, sample => sample.spansE1.load - sample.spansE1.replay - sample.spansE1.repairTail),
    medianS2: spanOf(list, sample => sample.spansE1.replay - sample.spansE1.hydrate),
    medianS3: spanOf(list, sample => sample.spansE1.hydrate),
    medianS4: spanOf(list, sample => sample.spansE1.restore),
    medianRepair: spanOf(list, sample => sample.spansE1.repairTail),
  });

  const result = {
    protocol: 'sol E0 = grok 片 0',
    pairs: PAIRS,
    samples: { B: listB.length, '2B': list2B.length, control: listControl.length, H: listH.length },
    source: { bytes: sourceBytes, digest: sourceDigest },
    volumes: {
      B: { ...factsB, tailDigest, tailBytes: tailB.length },
      '2B': { ...facts2B, tailDigest, tailBytes: tail2B.length },
      H: { ...factsH },
      control: { ...scanVolume(volumeControl) },
    },
    control: { e1: e1(listControl), medianE1: median(e1(listControl)), medianE2: median(e2(listControl)) },
    B: armStats(listB),
    '2B': armStats(list2B),
    H: {
      e1: e1(listH),
      medianE1: median(e1(listH)),
      minE1: Math.min(...e1(listH)),
      maxE1: Math.max(...e1(listH)),
      medianResultBodyBytes: hResultBody,
      medianS2: spanOf(listH, sample => sample.spansE1.replay - sample.spansE1.hydrate),
      medianS3: hS3,
      medianS4: spanOf(listH, sample => sample.spansE1.restore),
      dH,
      s3ShareOfD: dH === 0 ? null : Number((hS3 / dH).toFixed(3)),
    },
    D: { B: Number(dB.toFixed(1)), '2B': Number(d2B.toFixed(1)), ratio: dB === 0 ? null : Number((d2B / dB).toFixed(3)) },
    pooled: { e1P95: Number(p95(pooledE1).toFixed(1)), e2P95: Number(p95(pooledE2).toFixed(1)), maxDecodeJournalBytes: maxDecodeBytes, stringLimitUnits: STRING_UTF16_UNITS },
    gates,
    enoughEvidence,
    verdict: !enoughEvidence ? '证据不足，维持搁置' : gates.main ? '触发 T6（主门）' : gates.absolute ? '触发 T6（并列绝对门）' : gates.n1 ? '触发 N1（先走片 2 根句子 change）' : gates.string ? '需流式重放（片 1），非 T6 触发' : '不触发，维持搁置',
    freeBytes,
    hostLoad: {
      min: Math.min(...samples.map(sample => sample.loadavg[0] ?? 0)),
      max: Math.max(...samples.map(sample => sample.loadavg[0] ?? 0)),
    },
    raw: samples,
  };
  console.log(`COLD_OPEN_RESULT ${JSON.stringify(result)}`);

  rmSync(workspace, { recursive: true, force: true });
}


/** ---------- 片 4 hydrate E1 复测（dense vs hydrate，同一体积） ---------- */

/** 把 manifest 的 frontier 修剪到 `keep` 个批次（等价"进程在尾部批次落盘后、
    发布前死亡"的现场）：重写生成文件为前 `keep` 行并重算索引/折叠身份。
    journal 字节不动——尾部批次仍在文件里，对 hydrate 臂构成未发布尾部。 */
/** 把已发布前沿收到尾部两批之前，并返回打开会看到的分类结果。 */
function retargetHydrate(journalPath: string): string {
  const batches = readFileSync(journalPath, 'utf8').split('\n').filter(line => line !== '').length;
  trimManifestTo(journalPath, batches - 2);
  const data = readFileSync(journalPath);
  const verdict = classifySource(journalPath, observeSource(journalPath, { data }).stat, {
    verifyIndex: true, statSignals: true, from: { data },
  });
  return verdict.kind === 'accept' ? `accept:${verdict.tailCandidate}:${verdict.frontierSeq}` : `reject:${verdict.reason}`;
}

function trimManifestTo(journalPath: string, keep: number): void {
  const indexDir = indexDirectoryFor(journalPath);
  const manifest = JSON.parse(readFileSync(join(indexDir, 'manifest.json'), 'utf8')) as { [key: string]: unknown; frontier: Record<string, unknown>; index: { generation: string }; verification: { family: string } };
  const rows = parseGeneration(readFileSync(join(indexDir, 'g', `${manifest.index.generation}.idx`)));
  const kept = rows.filter(row => row.seq <= keep);
  assert.equal(kept.length, keep, `manifest trim: ${rows.length} rows -> ${keep}`);
  const generationBytes = serializeRows(kept);
  const generation = createHash('sha256').update(generationBytes).digest('hex');
  writeFileSync(join(indexDir, 'g', `${generation}.idx`), generationBytes);
  const last = kept[kept.length - 1]!;
  const frontierOffset = last.offset + last.length;
  const next = {
    ...manifest,
    frontier: { seq: keep, offset: frontierOffset, lineDigest: last.digest, sizeAtPublish: frontierOffset, mtimeNs: null, ctimeNs: null },
    index: { generation, sha256: generation, bytes: generationBytes.length },
    verification: { family: manifest.verification.family, stateDigest: foldRowsLatest(kept, keep) },
  };
  writeFileSync(join(indexDir, 'manifest.json'), JSON.stringify(next));
}

const HYDRATE_PAIRS = 5;

// Node 26 直接执行 `node file.test.js` 也会跑模块顶层的 test()。
// worker 守卫必须在任何 test() 注册之前：否则每个测量子进程都会再跑整份复测并 spawn 下一层，进程链不退出。
const workerArgument = process.argv.find(argument => argument.startsWith('--cold-open-worker='));
if (workerArgument !== undefined) {
  const spec = JSON.parse(workerArgument.slice('--cold-open-worker='.length)) as WorkerSpec;
  await runWorker(spec);
  process.exit(0);
}

test('T6 片 4 hydrate E1 复测：同一 B/2B 体积上 dense 与 hydrate 对比', {
  timeout: 40 * 60_000,
  skip: existsSync(sourceJournal) ? false : 'fixtures/macro-hourly source journal is not present (gitignored measurement fixture)',
}, async () => {
  const instructions = instructionsOfJournal(sourceJournal);
  const sourceBytes = statSync(sourceJournal).size;
  const workspace = mkdtempSync(join(tmpdir(), 'solaris-hydrate-probe-'));
  const prepare = async (arm: 'B' | '2B'): Promise<number> => {
    const volume = join(workspace, arm);
    copyVolume(volume);
    const server = assembleServer(volume, instructions, idleProtocol);
    const session = server.openSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
    assert.equal(session.inputs.size, 53);
    if (arm === '2B') {
      await server.close();
      const clock = new FakeClock();
      const restoreClock = useClock(clock);
      const grown = assembleServer(volume, instructions, shapeRProtocol({ count: 0 }));
      const growing = grown.openSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
      grown.recover();
      const journalPath = join(volume, CHANNEL, `${SESSION_ID}.jsonl`);
      const targetBytes = 2 * sourceBytes - 700_000;
      let generatedRounds = 0;
      while (statSync(journalPath).size < targetBytes && generatedRounds < 40) {
        const status = await clock.nextRound(growing);
        if (status !== 'completed') throw new Error(`2B round ${generatedRounds + 1} ended ${status}`);
        generatedRounds += 1;
      }
      assert.ok(generatedRounds >= 1);
      useClock(restoreClock);
      for (const batch of tailBatches()) growing.journal.append([batch]);
      await grown.close();
    } else {
      for (const batch of tailBatches()) session.journal.append([batch]);
      await server.close();
    }
    ensureUnterminatedTail(join(volume, CHANNEL, `${SESSION_ID}.jsonl`));
    const facts = scanVolume(volume);
    // hydrate 臂的 manifest 修剪到尾部之前：等价"进程在尾部落盘后、发布前死亡"。
    trimManifestTo(join(volume, CHANNEL, `${SESSION_ID}.jsonl`), facts.batches - 2);
    return facts.inputs;
  };
  const expectedInputs: Record<string, number> = {
    B: await prepare('B'),
    '2B': await prepare('2B'),
    control: 0,
  };
  // control 臂
  {
    const volume = join(workspace, 'control');
    mkdirSync(join(volume, CHANNEL), { recursive: true });
    const server = assembleServer(volume, instructions, idleProtocol);
    const session = server.createSession({ channel: CHANNEL, sessionId: SESSION_ID, principal: PRINCIPAL }) as Session;
    assert.equal(session.inputs.size, 0);
    await server.close();
  }

  const run = (arm: 'B' | '2B' | 'control', mode: 'dense' | 'hydrate'): Sample => spawnSample({
    arm, mode,
    dataDir: join(workspace, arm),
    sessionId: SESSION_ID,
    expectedInputs: expectedInputs[arm],
    expectTail: arm !== 'control',
    instructionsPath: arm === 'control' ? sourceJournal : join(workspace, arm, CHANNEL, `${SESSION_ID}.jsonl`),
  });

  const samples: Sample[] = [run('control', 'dense')];
  for (let pair = 0; pair < HYDRATE_PAIRS; pair += 1) {
    const order: Array<['B' | '2B', 'dense' | 'hydrate']> = pair % 2 === 0
      ? [['B', 'dense'], ['B', 'hydrate'], ['2B', 'dense'], ['2B', 'hydrate']]
      : [['2B', 'hydrate'], ['2B', 'dense'], ['B', 'hydrate'], ['B', 'dense']];
    for (const [arm, mode] of order) samples.push(run(arm, mode));
  }
  samples.push(run('control', 'dense'));

  const e1Of = (arm: string, mode: string): number[] => samples.filter(sample => sample.arm === arm && sample.mode === mode).map(sample => sample.e1Ms ?? -1);
  const medianOf = (values: number[]): number => { const ordered = [...values].sort((a, b) => a - b); const middle = Math.floor(ordered.length / 2); return ordered.length % 2 === 1 ? ordered[middle]! : (ordered[middle - 1]! + ordered[middle]!) / 2; };
  const classifyOf = (arm: string, mode: string): number => medianOf(samples.filter(sample => sample.arm === arm && sample.mode === mode).map(sample => sample.spansE1.classify - sample.spansE1.replay - sample.spansE1.repairTail));
  const denseB = medianOf(e1Of('B', 'dense'));
  const hydrateB = medianOf(e1Of('B', 'hydrate'));
  const dense2B = medianOf(e1Of('2B', 'dense'));
  const hydrate2B = medianOf(e1Of('2B', 'hydrate'));
  const controlE1 = medianOf(e1Of('control', 'dense'));
  const result = {
    protocol: 'T6 片 4 hydrate E1 复测',
    pairs: HYDRATE_PAIRS,
    controlE1: Number(controlE1.toFixed(1)),
    B: { denseMedianE1: Number(denseB.toFixed(1)), hydrateMedianE1: Number(hydrateB.toFixed(1)), hydrateMedianClassify: Number(classifyOf('B', 'hydrate').toFixed(1)), denseSamples: e1Of('B', 'dense'), hydrateSamples: e1Of('B', 'hydrate') },
    '2B': { denseMedianE1: Number(dense2B.toFixed(1)), hydrateMedianE1: Number(hydrate2B.toFixed(1)), hydrateMedianClassify: Number(classifyOf('2B', 'hydrate').toFixed(1)), denseSamples: e1Of('2B', 'dense'), hydrateSamples: e1Of('2B', 'hydrate') },
    ratioHydrateToDense: { B: denseB === 0 ? null : Number((hydrateB / denseB).toFixed(3)), '2B': dense2B === 0 ? null : Number((hydrate2B / dense2B).toFixed(3)) },
    hydrateVerdicts: [...new Set(samples.map(sample => (sample as Sample & { hydrateVerdict?: string | null }).hydrateVerdict).filter(value => value != null))],
    hydrateReplayMs: { B: medianOf(samples.filter(sample => sample.arm === 'B' && sample.mode === 'hydrate').map(sample => sample.spansE1.replay)), '2B': medianOf(samples.filter(sample => sample.arm === '2B' && sample.mode === 'hydrate').map(sample => sample.spansE1.replay)) },
    hostLoad: os.loadavg().map(value => Number(value.toFixed(2))),
  };
  console.log(`HYDRATE_RESULT ${JSON.stringify(result)}`);
  assert.ok(hydrateB < denseB, `hydrate B median ${hydrateB.toFixed(1)}ms must beat dense ${denseB.toFixed(1)}ms`);
  assert.ok(hydrate2B < dense2B, `hydrate 2B median ${hydrate2B.toFixed(1)}ms must beat dense ${dense2B.toFixed(1)}ms`);
  assert.ok(hydrate2B < dense2B * 0.6, `hydrate 2B median ${hydrate2B.toFixed(1)}ms must be far below dense ${dense2B.toFixed(1)}ms`);
  rmSync(workspace, { recursive: true, force: true });
});

// 夹具不入仓库：缺失时跳过而非失败，保证无 fixtures/ 的环境 `npm test` 仍绿。
test('T6 cold-open probe (sol E0 = grok slice 0)', {
  timeout: 40 * 60_000,
  skip: existsSync(sourceJournal) ? false : 'fixtures/macro-hourly source journal is not present (gitignored measurement fixture)',
}, async () => {
  await runProbe();
});
