# Solaris Agent for TypeScript

[English](README.md) | 简体中文

`solaris-agent`（TypeScript，`2.0.1`）是 **Solaris Agent** 通用 Agent 运行时底座的 **Node.js 原生进程内 SDK**，要求 **Node.js `>= 24.0.0`**，采用原生 ESM，零必选第三方运行时依赖。

宿主通过包根入口声明模型目录、领域工具、`Agent Skills` 与 `Profile` 策略，即可在进程内自由装配单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段流水线、多专家蜂群、事件驱动守护或人机协同审批 Agent；SDK 不捆绑 HTTP 服务器或业务 IAM。整体分层与架构图见 [根 README](../README.zh-CN.md)，逐层用法见 [内核参考手册（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见 [根 OpenSpec](../openspec/README.md)，TypeScript 原生约束见 [typescript/openspec/](openspec/README.md)。

---

## 运行环境与本地验证

`package.json` 的 `engines` 要求 **Node.js `>= 24.0.0`**（[src/storage/lock.ts](src/storage/lock.ts) 使用 Node 24 内置 `node:sqlite` 提供跨进程排他锁）。如果本机默认 `PATH` 指向旧版 Node，请在命令前注入 Node 24+ 路径：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm ci
PATH=/opt/homebrew/bin:$PATH npm run check
PATH=/opt/homebrew/bin:$PATH npm test
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

- `npm run build`：编译 TypeScript 到 `dist/`，并将 `src/runtime/prompts/` 下 8 份提示词 Markdown 复制到 `dist/src/runtime/prompts/`。
- `npm run check`：`tsc --noEmit` 严格类型检查。
- `npm test`：先构建再执行 `node --test dist/test/*.test.js` 全量测试（含 6 层 DAG / 0-SCC 静态守卫与真实子进程 `SIGKILL` 崩溃恢复测试）。
- `npm run test:package`：运行 [scripts/check-package.mjs](scripts/check-package.mjs)，在源码目录外安装 `npm pack` 产出的 `.tgz`，验证 ESM 消费、严格 TS 类型解析与冻结负向断言。

---

## 快速上手

从 npm 安装：

```sh
npm install solaris-agent
# 如需接入 MCP stdio 客户端（可选 peer 依赖）：
npm install @modelcontextprotocol/sdk
```

```ts
import { createAgentServer, defineProfile, defineTool } from 'solaris-agent';

const lookupStatus = defineTool<{ service: string }>({
  name: 'lookup_status',
  description: '查询目标服务健康状态',
  parameters: {
    type: 'object',
    properties: { service: { type: 'string' } },
    required: ['service'],
  },
  execute: async ({ service }) => ({ service, healthy: true }),
});

const opsProfile = defineProfile({
  id: 'ops-assistant',
  instructions: '先核实服务状态，再给出简明结论。',
  models: { default: 'openai/gpt-4o', allowed: ['openai/gpt-4o'] },
  tools: ['lookup_status'],
  retention: 'persistent',
  completion: { mode: 'open' },
});

const server = await createAgentServer({
  dataDir: './data/solaris',
  providers: [{
    id: 'openai',
    type: 'chat-completions',
    baseUrl: 'https://api.openai.com/v1',
    auth: { scheme: 'bearer', credentialRef: 'OPENAI_API_KEY' },
    models: [{ id: 'gpt-4o', contextTokens: 128_000, maxOutputTokens: 16_384 }],
  }],
  profiles: [opsProfile],
  registeredTools: [lookupStatus],
  resolveCredential: ref => process.env[ref] ?? '',
});

const session = await server.createSession({ profileId: 'ops-assistant' });
try {
  const main = session.conversations.get('main')!;
  await main.submit('检查支付网关当前健康状态');
  await session.whenIdle();
} finally {
  // close() 仅释放进程内资源句柄，持久会话可随时通过 openSession() 重开
  await session.close();
  await server.close();
}
```

---

## 核心能力（`2.0.0`）

- **四动词正交生命周期与统一五动词句柄**：`close()` 仅释放进程内资源句柄（`AgentServer` / `Session` / `SessionInspector` / `SkillLoader` / `VolumeLock`），`ConversationHandle` 不暴露 `close()`；`cancel()` 停止在途工作并保留 `persistent` 对话可用；`terminate()`（`conversations.terminate(id)` / `conv.terminate()` / 内置工具 `conversation_terminate`）经 `<= 512 KiB` 分批落盘与 `subtree-close:<targetId>` 屏障终结当前分支非根子树（根对话受 `409 cannot-close-root` 保护）并释放 `maxOpenChildren` 槽位；`deleteSession()` 删除静止会话数据。`ConversationHandle` 统一暴露 `submit` / `steer` / `interrupt` / `directive` / `cancel`，另配结构化 `configure()`、前台缺省 `session.resume(id?)`、单锁原子 `session.resumeAll()`、`postToInbox()` 与零轮询 `whenIdle()`。
- **三协议流式接入、有界上游诊断、统一模型错误策略与实时回落**：内置 `chat-completions`、无状态 `openai-responses`（`store: false`）与 `anthropic-messages`（四断点缓存与同源签名隔离），支持单逻辑 Provider 按模型覆写传输（`resolveEffectiveProvider`）、可选 HTTP(S) 代理 `createDefaultProtocol({ proxy })`、`Profile.limits.modelRetry`、封闭 16 枚举 `INVALID_STREAM_REASONS`、结构化 SSE `provider_protocol_error` 归为可重试 `transport`（`sse-error-token`）、有界原样上游错误诊断（`<= 4096` UTF-8 字节、`publicDiagnostics` 按错误码白名单、HTTP 407 零详情快返与 `invalid_request` 上下文溢出分类对齐）以及仅内存态有界 `ModelError.raw`（`UpstreamRawError`，保留 `<= 64 KiB` 原始正文、完整解析 `json` 与凭据脱敏 `cause`）、协议感知 `estimateInputTokens`，以及覆盖全四类请求用途（`turn | sideband | probe | compaction`）的纯运行态 `AgentServerOptions.modelErrorPolicy`（`'default'` 或同步回调，严守硬上限并在非法/异常时 fail-closed 报 `400 invalid-model-error-policy`）。`server.modelDefaults()` 提供 O(1) 无密钥冻结快照（含 `fallbackEffort`）；`bindingFallback` 支持 `'fallback'` / `'strict'` / 自定义同步回调；`server.profiles()` 在关服态返回 `503 server-closed`；`server.updateSurface(patch)` 支持原子热收窄。
- **Schema v8、投影期 `<unit_spine>`、三模态纯本地 `recall_context` 与 Layers 1–5 运行时**：追加式 `SESSION_SCHEMA_VERSION = 8` + `implementationHash` v8（`delegation.maxOpenChildren`），配合派生密集索引 `INDEX_VERSION = 8`（`journal-dense-v8`）实现 `O(working_set)` 冷开。统一 Schema v8 `CompactionViewRecord`（`kind`、`summaryId`、`startUnitId`/`endUnitId`、仅含叶级 `u_<N>` 的 `unitRanges` 与多代压缩吸收 `c_<N>` 的可选 `summaryRanges`），在投影期零 LLM 渲染全 XML 转义 `<compacted_context>` 锚点与按净节省 30% 比例封顶的 `<unit_spine>` 目录，并按压缩状态同源挂载常量 Layer 4a `<recall_context>` 指引。内置 `recall_context` 彻底移除旧版 `recall.synthesis` 与 `'recall'` 采样用途，作为 100% 纯本地确定性终态分页原语提供 Search（零正则纯码点 CJK/标识符分词 + 64 位纯整数定点 BM25F + 抗并发压缩水位游标 `rc1`）、Range（`keep`/`RawTail` 轻量 `in_active_context` 占位 + 4 级防爆窗保底阀）与 MessageSlice（统一原始 UTF-8 坐标系透明无损读取 `p1.` 续读产物与权威 `callId` 参数），受 `Profile.context.recall.{ maxPageBytes, spineMaxBytes }` 约束。另涵盖 12 类原生 `role: 'event'`、`SidebandCommit.recordEvent`、8 个内置协作工具（`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`）、解耦 `delegation:<callRef>` 等待、五车道 `ToolScheduler`、内存实时 `SkillLoader`（`agentskills.io`）、持久化 HITL `session.interactions`、解耦式有界 `WatchStream`（`session-service@1.2.0`）、`usage-statistics@2.0.0` 及无锁只读 `inspectSession`。

---

### 延迟工具与技能发现（`tool-conversations@1.3.0`）

`auto` 模式在主请求展示当前可见的有界延迟工具目录（单条描述折叠换行并截断至 256 UTF-8 字节），总目录超过 6,144 UTF-8 字节时降级为有界分组计数。异步装配工具组时，可用 `toolPool.discovery: 'always'` 保持搜索指引恒定。`search_tools` 采用兼容主流 LLM Provider 的平铺对象 Schema：`search_tools({ query, group?, limit? })` 支持按精确组 ID 筛选并先全量排序再分页返回最多 20 条及 `totalMatched`；仅区分大小写的完整名或唯一 MCP 短名可自动准入；也可用 `search_tools({ names: [...] })` 按顺序原子准入最多 20 个完整名。原先靠模糊查询激活工具的脚本应改用精确名称。只有回执中 `admitted` 指定的工具才会在下一次请求中挂载参数 Schema 和用法说明（`1.0.0`–`1.2.0` 历史日志无 `admitted` 字段时仍兼容回退 `discovery.candidates`）。`search_skills` 对允许访问的目录采用同一排名规则。见[共同变更](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)。

## 公开导出入口（`src/index.ts`）

包根 `solaris-agent`（`dist/src/index.js` 与 `dist/src/index.d.ts`）只暴露稳定的装配与控制面，不暴露内部 `Journal` 或实现类：

| 类别 | 核心导出符号 | 说明 |
| --- | --- | --- |
| **服务与会话** | `createAgentServer`、`Session`、`SessionInspector`、`SESSION_SCHEMA_VERSION`、`resolveSingleToolOutputLimit`、`resolveToolOutputLimit` 及容量常量 | 校验并冻结宿主配置、获取双粒度排他锁并返回 `AgentServer`；支持 `openSession`、`forkSession`、`deleteSession`、`listSessionSummaries`、无锁 `inspectSession`、`modelDefaults`、`profiles`、`updateSurface` 与全套只读轨迹 API。 |
| **Agent Skills** | `createSkillLoader`、`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills`、`isValidSkillId`、`isValidSkillPattern`、`matchesSkillPattern` | 纯内存实时 `SkillLoader`（多根、`transform`、`staticSkills`、singleflight `reload()`、防抖 `lstat` 监听）与零依赖 `agentskills.io` 解析发现工具。 |
| **协议与估算** | `defaultProtocol`、`createDefaultProtocol`、`chatCompletions`、`openaiResponses`、`anthropicMessages`、`estimateInputTokens` | 三内置流式协议、`createDefaultProtocol({ proxy })` 代理路由与协议感知输入 token 估算。 |
| **声明与常量** | `defineProfile`、`defineTool`、`defineMcpTools`、`McpToolSource`、`validateProvider`、`resolveEffectiveProvider`、`modelBindingHash`、`splitModel`、`RESERVED_TOOL_NAMES`、`COLLABORATION_TOOL_NAMES`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`LAYER7_NOTICE_NAMES`、`WATCH_EVENT_TYPES`、`DEFAULT_WATCH_QUEUE_ITEMS`、`MIN_WATCH_QUEUE_ITEMS`、`MAX_CONFIGURED_WATCH_QUEUE_ITEMS`、`DEFAULT_WATCH_QUEUE_BYTES`、`MIN_WATCH_QUEUE_BYTES`、`MAX_CONFIGURED_WATCH_QUEUE_BYTES`、`MAX_PARTIAL_OUTPUT_TEXT_BYTES`、`MAX_PARTIAL_OUTPUT_REASONING_BYTES`、`MAX_PARTIAL_OUTPUT_BLOCKS`、`DEFAULT_RECALL_MAX_PAGE_BYTES`、`MIN_RECALL_MAX_PAGE_BYTES`、`MAX_RECALL_MAX_PAGE_BYTES`、`DEFAULT_RECALL_SPINE_MAX_BYTES`、`MAX_RECALL_SPINE_MAX_BYTES`、`intersectGroupPatterns` | 声明统一 `ProfileDefinition`（含 `RecallOptions`）、多协议 Provider、本机工具、`WatchStream`/取消轮次 `partialOutput`/召回分页与 `<unit_spine>` 限幅常量，以及按需 stdio MCP 工具源（peer `@modelcontextprotocol/sdk` 按需安装）。 |
| **错误契约与恢复策略** | `ServiceError`、`ModelError`、`RETRYABLE_MODEL_CODES`、`TRANSPORT_SOURCES`、`INVALID_STREAM_REASONS`、`DEFAULT_MODEL_ERROR_POLICY` | 携带稳定 `code`、HTTP 状态码、有界结构化诊断详情（含 `<= 4096` UTF-8 字节原样 `upstream.message`）、内存态 `UpstreamRawError` 原始上游透传与宿主 `modelErrorPolicy` 默认常量。 |
| **公开句柄与 DTO** | `AgentServer`、`AgentServerOptions`、`ModelDefaultsSnapshot`、`BindingFallbackPolicy`、`UpstreamRawError`、`DefaultModelErrorDecision`、`ModelErrorDecision`、`ModelErrorSnapshot`、`ModelErrorContext`、`ResolveModelErrorPolicy`、`ModelErrorPolicy`、`PartialOutputBlock`、`TurnPartialOutput`、`RecallOptions`、`ConversationHandle`、`ConversationRegistryHandle`、`ConfigureConversationPatch`、`ConfigureConversationResult`、`ResumeResult`、`PostToInboxOptions`、`PostToInboxResult`、`InteractionChannel`、`SidebandSpec`、`ProbeResult`、`WatchEvent`、`WatchEventType`、`WatchServerOptions`、`WatchOptions`、`ConversationWatchOptions`、`WatchStream`、`StorageOptions`、`UpdateSurfacePatch`、`SkillLoader` | 严格 TypeScript 类型声明，不泄漏内部实现类型。 |

---

## 源码 6 层无环架构与目录导航

源码位于 [src/](src/README.md)，按严格 6 层单向依赖组织（自动化静态测试守卫 `0` 向上依赖、`0` 含 `import type` 边的 SCC），每个目录均维护 `README.md`：

| 层级 | 模块目录 | 核心职责 |
| --- | --- | --- |
| **L0** | [src/errors/](src/errors/README.md)、[src/util/](src/util/README.md) | `ServiceError` / `ModelError`、封闭诊断枚举、规范 JSON、可注入时钟与 `raceWithAbort`（`async.ts`）。 |
| **L1** | [src/definitions/](src/definitions/README.md)、[src/records/](src/records/README.md) | `Profile` / `Provider` / `Tool` / `Skill` 校验与 Schema v8 正交记录键空间（零 I/O）。 |
| **L2** | [src/storage/](src/storage/README.md)、[src/llm/](src/llm/README.md) | 声明式布局、`node:sqlite` 双粒度锁、惰性异步 `Journal`、v8 派生索引与 `fork`；解耦式 `sse` / `usage` / `projection` / `wire` / 三内置协议 -> `estimate.ts`。 |
| **L3** | [src/surface/](src/surface/README.md) | 不可变 `HostSurfaceSnapshot`、`concurrency.ts`、`modelDefaults()`、`bindingFallback`、`SkillLoader`、`ToolPool` 与 `implementationHash` v8。 |
| **L4** | [src/runtime/](src/runtime/README.md)（含 [prompts/](src/runtime/prompts/README.md)、[tools/](src/runtime/tools/README.md)、[scheduler/](src/runtime/scheduler/README.md)、[context/](src/runtime/context/README.md)、[collaboration/](src/runtime/collaboration/README.md)、[execution/](src/runtime/execution/README.md)） | 8 份随包提示词、工具执行门与 MCP 源、五车道调度、8 层上下文与压缩/召回、旁路与 8 协作工具、11 相位 `ReActLoop` 与两阶段恢复。 |
| **L5** | [src/observation/](src/observation/README.md) -> [src/session/](src/session/README.md) -> [src/server/](src/server/README.md) | 只读轨迹/用量与 L5.0 `WatchHub` / 可配置 19 判别值 `WatchStream`（类型过滤 + 因果屏障 `coalesceDeltas`）；私有 `_journal` 会话门面与 5 动词句柄（含 `ConversationHandle.watch`）；`AgentServer` 生命周期（含 `AgentServerOptions.watch`）与原子 `updateSurface`。 |

辅助目录：
- [openspec/](openspec/README.md)：TypeScript 原生运行时规格与语言实施记录。
- [examples/](examples/README.md)：基于 `node:http` 的 HTTP/SSE 与 HITL 参考交付层（不随 npm 包分发）。
- [scripts/](scripts/README.md)：源码外 tarball 消费校验与基准脚本。
- [test/](test/README.md) 与 [test/fixtures/](test/fixtures/README.md)：全量单元、集成、DAG 静态守卫与真实子进程 `SIGKILL` 恢复测试。

---

## 版本与许可证

- **当前版本**：`2.0.1`（兼容政策见 [根 README](../README.zh-CN.md#版本与兼容性)，完整发布历史见 [CHANGELOG.md](../CHANGELOG.md)）。
- **许可证**：Apache License 2.0，详见 [LICENSE](LICENSE)。
