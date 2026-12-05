# Solaris Agent for TypeScript

`solaris-agent`（TypeScript，**`1.0.0`**）是 Solaris Agent 通用 Agent 运行时底座的 **Node.js 原生进程内 SDK**（要求 **Node.js >= 24.0.0**，原生 ESM，零必选第三方运行时依赖）。

作为通用 Agent 底座，本包不固化特定业务形态或通道类型，也不内置业务 IAM 鉴权或 HTTP 服务器；宿主只需通过包根入口声明模型目录、领域工具、技能与 `Profile`，即可在进程内自由组合单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段工作流、多专家委派蜂群、事件驱动守护或人机协同审批 Agent。完整理念与双视角分层架构见 [根 README](../README.md)，逐层权威用法见 [Kernel Reference Manual（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见根 [OpenSpec](../openspec/README.md)，TypeScript 原生约束见 [typescript/openspec/](openspec/README.md)。

---

## 运行环境与快速验证

`package.json` 的 `engines` 要求 **Node.js >= 24.0.0**（[src/storage/lock.ts](src/storage/lock.ts) 使用 Node 24 内置 `node:sqlite` 提供跨进程排他锁）。若本机默认 `PATH` 指向旧版 Node，请在命令前注入 Node 24+ 路径：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm ci
PATH=/opt/homebrew/bin:$PATH npm run check
PATH=/opt/homebrew/bin:$PATH npm test
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

- `npm run build`：编译 TypeScript 至 `dist/`，并复制 `src/runtime/prompts/` 下全部 8 份提示词 Markdown 资产至 `dist/src/runtime/prompts/`。
- `npm run check`：`tsc --noEmit` 严格类型检查。
- `npm test`：先构建再执行 `node --test dist/test/*.test.js` 全量测试套件（含 6 层 DAG / Tarjan 0-SCC 静态检查与真实子进程 `SIGKILL` 崩溃恢复测试）。
- `npm run test:package`：运行 [scripts/check-package.mjs](scripts/check-package.mjs)，在源码目录外安装 `npm pack` 实际 `.tgz` 产物，端到端验证 ESM 运行时消费、严格 TS 类型解析与冻结负向断言。

---

## 快速上手

```ts
import { createAgentServer, defineProfile, defineTool } from 'solaris-agent';

const lookupStatus = defineTool({
  name: 'lookup_status',
  description: '查询目标服务健康状态',
  parameters: {
    type: 'object',
    properties: { service: { type: 'string' } },
    required: ['service'],
  },
  execute: async ({ service }) => ({ service, healthy: true }),
});

const mainProfile = defineProfile({
  id: 'ops-assistant',
  instructions: '你是一位严谨的运维助手，先核实状态再给结论。',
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
  profiles: [mainProfile],
  registeredTools: [lookupStatus],
  resolveCredential: ref => process.env[ref] ?? '',
});

const session = await server.createSession({ profileId: 'ops-assistant' });
try {
  const main = session.conversations.get('main')!;
  await main.submit('检查支付网关当前健康状态');
  await session.whenIdle();
} finally {
  // close() 仅释放进程内资源句柄，持久化会话可随时 openSession() 重开
  await session.close();
  await server.close();
}
```

---

## 核心能力与 1.0.0 稳定契约

1. **四动词正交生命周期与统一五动词句柄**：
   - `close()` 仅用于释放进程内资源句柄（`AgentServer` / `Session` / `SessionInspector` / `SkillLoader` / `VolumeLock` 等），`ConversationHandle` 不提供 `close()`；
   - `cancel()` 仅停止在途工作（`persistent` 对话保留可用）；
   - `conversations.terminate(id)` / `conv.terminate()` / 内置工具 `conversation_terminate` 经 `<= 512 KiB` 可恢复分批提交与 `subtree-close:<targetId>` 持久意图屏障永久终结当前分支非根子树（根对话受 `409 cannot-close-root` 保护）并释放 `maxOpenChildren` 槽位；
   - `deleteSession()` 删除静止会话持久数据。
   - `ConversationHandle` 暴露统一 5 动词：`submit` / `steer` / `interrupt` / `directive` / `cancel`，另配非唤醒结构化回执 `configure()`（`{ conversation, applied, model, effort?, maxOutputTokens? }`）、前台缺省 `session.resume(id?)`（返回 `ResumeResult`）、单锁整批原子 `session.resumeAll()`、宿主收件箱投递 `postToInbox()` 及零轮询 `whenIdle()`（按 `cid` 精确覆盖驱动、压缩器、内存关闭屏障与在途 `sideband`/`probe`）。
2. **原生三协议、多协议模型覆写与实时绑定回落**：
   - 内置 `chat-completions`、无状态 `openai-responses`（`store: false`）与 `anthropic-messages`（四断点缓存与同源签名隔离），支持单逻辑 Provider 按模型覆写传输配置（`resolveEffectiveProvider`）、可选 HTTP(S) 代理 `createDefaultProtocol({ proxy })`、步内退避重试 `Profile.limits.modelRetry`、封闭 16 枚举无散文 `INVALID_STREAM_REASONS` 及协议感知 `estimateInputTokens`。
   - `server.modelDefaults()` 提供 O(1) 冻结无密钥默认快照（含 `fallbackEffort`）；`AgentServerOptions.bindingFallback` 支持 `'fallback'`（默认）/ `'strict'` / 自定义同步回调；`server.profiles()` 在关服态报 `503 server-closed` 并返回深拷贝冻结副本；`server.updateSurface(patch)` 以单一原子入口支持活跃分支收窄热更新。
3. **Layers 1–5 统一运行时与 Schema v7**：
   - 持久日志 `SESSION_SCHEMA_VERSION = 7` + 结构化 `implementationHash` v7（与 `v0.19.0` / `v0.20.0` 数据卷 100% 兼容），侧车派生索引 `INDEX_VERSION = 7`（`journal-dense-v7`）支持 O(working_set) 惰性冷开与 O(本轮委派) 零历史 `pread` 查询。
   - 12 类原生 `role: 'event'` 运行事件、`SidebandCommit.recordEvent`、8 个内置协作工具（`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`）、监督树与 `delegation:<callRef>` 委派专属轮解耦、五车道自动重叠 `ToolScheduler`、实时内存 `SkillLoader`（`agentskills.io`）、闭合单元选择性压缩与 `recall_context` / `read_artifact`、持久化非破坏性 `session.interactions`（HITL）、18 事件有界 `WatchStream`、`usage-statistics@1.0.0` 及完整只读轨迹闭环（`branches` / `turns` / `messagesPage` / `messageSummaries` / `toolFacts` / `artifactSource` / `readArtifact` / 无锁 `inspectSession`）。

---

## 公开导出入口（`src/index.ts`）

包根 `solaris-agent`（对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）仅暴露稳定装配与控制面，不暴露内部 `Journal` 或实现类：

| 类别 | 核心导出符号 | 说明 |
|---|---|---|
| **服务与会话入口** | `createAgentServer`、`Session`、`SessionInspector`、`SESSION_SCHEMA_VERSION`、`resolveSingleToolOutputLimit`、`resolveToolOutputLimit` 及容量常量 | 校验并冻结配置、获取双粒度排他锁并返回 `AgentServer`；支持非阻塞 `openSession`/`forkSession`/`deleteSession`、容错 `listSessionSummaries()`、无锁 `inspectSession()`、`modelDefaults()`、`profiles()`、`updateSurface()` 与全套只读轨迹 API |
| **Agent Skills 加载器** | `createSkillLoader`、`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills`、`isValidSkillId`、`isValidSkillPattern`、`matchesSkillPattern` | 纯内存实时 `SkillLoader`（多根 + `transform` + `staticSkills` + 单飞 `reload()` + 零依赖去抖 `lstat` 监听）与零依赖 `agentskills.io` 解析发现工具 |
| **协议与估算** | `defaultProtocol`、`createDefaultProtocol`、`chatCompletions`、`openaiResponses`、`anthropicMessages`、`estimateInputTokens` | 解耦式三内置流协议、`createDefaultProtocol({ proxy })` 代理路由与协议感知输入 Token 估算器 |
| **声明工厂与常量** | `defineProfile`、`defineTool`、`defineMcpTools`、`McpToolSource`、`validateProvider`、`resolveEffectiveProvider`、`modelBindingHash`、`splitModel`、`RESERVED_TOOL_NAMES`、`isReservedToolName`、`COLLABORATION_TOOL_NAMES`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`LAYER7_NOTICE_NAMES`、`intersectGroupPatterns` | 声明统一 `ProfileDefinition`、多协议 `Provider`、本机工具与可选 stdio MCP 工具源（peer `@modelcontextprotocol/sdk` 按需安装） |
| **错误契约** | `ServiceError`、`ModelError`、`RETRYABLE_MODEL_CODES`、`TRANSPORT_SOURCES`、`INVALID_STREAM_REASONS` | 携带稳定 `code`、HTTP 状态码与无散文有界诊断详情的错误类型与封闭枚举 |
| **公开句柄与 DTO 类型** | `AgentServer`、`AgentServerOptions`、`ModelDefaultsSnapshot`、`BindingFallbackPolicy`、`ConversationHandle`、`ConversationRegistryHandle`、`ConfigureConversationPatch`、`ConfigureConversationResult`、`ResumeResult`、`PostToInboxOptions`、`PostToInboxResult`、`InteractionChannel`、`SidebandSpec`、`ProbeResult`、`WatchEvent`、`StorageOptions`、`UpdateSurfacePatch`、`SkillLoader` 等 | 完整严格 TypeScript 类型声明，无内部实现类型泄漏 |

---

## 源码 6 层无环架构与目录导航

源码位于 [src/](src/README.md)，按严格 6 层单向依赖组织（自动化静态测试强制守卫 **`0` 向上依赖、`0` 含 `import type` 边的 SCC**），每个承载代码的叶子目录均随代码维护 `README.md`：

| 层级 | 模块目录 | 核心职责 |
|---|---|---|
| **L0** | [src/errors/](src/errors/README.md)、[src/util/](src/util/README.md) | `ServiceError` / `ModelError`、封闭诊断枚举、规范 JSON、可注入时钟与 `raceWithAbort`（`async.ts`） |
| **L1** | [src/definitions/](src/definitions/README.md)、[src/records/](src/records/README.md) | `Profile` / `Provider` / `Tool` / `Skill` 声明校验与 Schema v7 正交记录键空间（12 类 `role: 'event'`、`delegation:*`、元数据索引视图；零 I/O） |
| **L2** | [src/storage/](src/storage/README.md)、[src/llm/](src/llm/README.md) | 声明式布局、`node:sqlite` 双粒度锁、惰性异步 `Journal`、v7 派生索引与 `fork`；解耦式 `sse`/`usage`/`projection`/`wire`/三内置协议 → `estimate.ts`（层内严格无环） |
| **L3** | [src/surface/](src/surface/README.md) | 不可变 `HostSurfaceSnapshot`、并发原语（`concurrency.ts`）、`modelDefaults()`、`bindingFallback`、`SkillLoader`、`ToolPool` 与 `implementationHash` v7 |
| **L4** | [src/runtime/](src/runtime/README.md)（含 [prompts/](src/runtime/prompts/README.md)、[tools/](src/runtime/tools/README.md)、[scheduler/](src/runtime/scheduler/README.md)、[context/](src/runtime/context/README.md)、[collaboration/](src/runtime/collaboration/README.md)、[execution/](src/runtime/execution/README.md)） | 8 份随包提示词、工具执行门与 MCP 源、五车道调度、8 层上下文与压缩/召回、旁路与 8 协作工具、11 相位 `ReActLoop` 与两阶段恢复 |
| **L5** | [src/observation/](src/observation/README.md) → [src/session/](src/session/README.md) → [src/server/](src/server/README.md) | 只读轨迹/用量与 18 事件 `WatchStream`；私有 `_journal` 会话门面与 5 动词句柄；`AgentServer` 生命周期与原子 `updateSurface` |

辅助目录：
- [openspec/](openspec/README.md)：TypeScript 原生运行时规格与语言实施变更记录。
- [examples/](examples/README.md)：基于 `node:http` 的 HTTP/SSE 与 HITL 参考交付层（不随 npm 包分发）。
- [scripts/](scripts/README.md)：源码外 tarball 消费校验与基准脚本。
- [test/](test/README.md) 与 [test/fixtures/](test/fixtures/README.md)：全量单元、集成、DAG 静态守卫与真实子进程 `SIGKILL` 恢复测试套件。

---

## 版本升级与许可证

- **`0.20.0` → `1.0.0`**：零破坏性变更，100% 延续 `0.20.0` 冻结公开 API、Schema v7 与 `implementationHash` v7（既有 `0.19.0` / `0.20.0` v7 会话卷直接平滑打开）。自 `1.0.0` 起进入稳定主版本向后兼容承诺；完整历史变更与 `0.x` 升级指南见根 [CHANGELOG.md](../CHANGELOG.md)。
- **许可证**：Proprietary / All rights reserved，详见 [LICENSE](LICENSE)。
