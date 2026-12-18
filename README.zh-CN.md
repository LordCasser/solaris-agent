# Solaris Agent

[English](README.md) | 简体中文

**Solaris Agent** 是一套原生覆盖 **TypeScript**、**Python**、**Rust** 和 **Go** 的进程内 Agent 运行时底座。四端共享同一套行为合同与共同 Schema（`2.0.0`），同时遵循各自语言的工程习惯，不照搬另一门语言的结构。

宿主应用在 SDK 之上自行装配 prompt、领域工具、模型目录、鉴权体系和外部通道（HTTP/SSE、CLI、桌面端、消息队列或 RPC）。Solaris 负责底层最容易出错的运行时机制：追加式会话日志、崩溃恢复、多对话调度、保护 Prefix KV cache 的轮中旁路信号、上下文压缩、人机协同挂起与恢复，以及结构化可观测性。

---

## 核心理念：一套运行时底座，自由组合任意 Agent 形态

大多数 Agent 框架会把系统绑定在某一种编排拓扑上：要么是单轮/多轮聊天循环，要么是固定节点的工作流图，要么是写死角色层级的多 Agent 模板。一旦业务从单对话助手演进到后台委派、人工审批或跨进程重启恢复，团队往往不得不重写底层执行循环。

Solaris 将**运行时机制**与**业务拓扑**拆开。无论根对话还是派生的后台专家，底层都是同一个 `Conversation` 原语，共用一套 ReAct 循环、五车道工具调度器和追加式日志。不同形态的 Agent 只需通过声明式 `Profile` 策略与正交原语组合出来：

| Agent 形态 | 基于 Solaris 的装配方式 |
| --- | --- |
| **单次结构化生成 Worker** | `retention: "ephemeral"`、`completion: { mode: "structured" }` 搭配宿主 `outputValidate`，不启用子对话。 |
| **多轮交互助手** | `retention: "persistent"`、`completion: { mode: "open" }`，订阅 `WatchStream` 流式输出，开启滚动压缩与 `recall_context`。 |
| **自主编码 / CLI Agent** | 本地读、写、命令执行工具按并发属性映射到五车道调度器，配合 `TaskBoard` 进度追踪、`rewind()` / `forkSession()` 分支试错与 `SIGKILL` 崩溃恢复。 |
| **确定性多阶段流水线** | 宿主按阶段调用 `submit()` 与 `whenIdle()` 推进，用 `sideband` / `probe` 做隔离校验，用 `configure()` 按阶段切换模型或推理 effort 档位。 |
| **主从协作 / 多专家蜂群** | 父级 `Profile` 开启 `delegation`（`maxOpenChildren`、`allowConfigure`），通过 `conversation_spawn` / `conversation_delegate` 派生持久或临时子对话，借助 `postToInbox()` 与 `conversation_observe` 协同。 |
| **事件驱动后台守护** | 常驻 `persistent` 对话由外部事件通过 `postToInbox()` 唤醒，受 `ProfileLimits` 与 `modelRetry` 约束，并通过 `WatchStream` 对外回报状态。 |
| **人机协同审批 Agent** | 工具配置静态或动态审批策略，命中时在 `session.interactions` 持久挂起（`ask_user` / `tool_approval`），进程重启后队列不丢，调用 `resolve()` 确定性续跑。 |

Solaris 明确止步于进程内 SDK 边界，不捆绑 HTTP 服务器、业务 IAM、多租户路由或前端界面；各语言的最小 HTTP/SSE 参考接入代码放在包外的 `examples/` 目录。

---

## 运行时能力分层

![Solaris Agent 运行时能力分层](docs/diagrams/runtime-layers.svg)

*源文件：[docs/diagrams/runtime-layers.html](docs/diagrams/runtime-layers.html)*

运行时按职责自底向上划分为六个层次：

- **存储、排他锁与协议接入（Base）**：基于 Schema v8 的追加式 `SessionJournal` 配合派生密集索引，冷启动只需 `O(working_set)` 扫描；双粒度排他租约锁（TypeScript 使用 `node:sqlite`，Python、Rust 与 Go 使用 OS 文件锁，Go 经 `flock` / `LockFileEx` 实现）防止多进程并发写穿；内置三种原生流式协议（`chat-completions`、无状态 `openai-responses`、`anthropic-messages`），支持自定义 `Protocol` 适配器和按需接入的 stdio MCP 工具源（Go 拆在独立可选子模块 `go/mcp/v2` 中）。
- **统一对话核心与生命周期契约（L1）**：根对话与子对话共用一套 `Conversation` 抽象。生命周期拆成四个互不重叠的动词，避免清理句柄时误伤持久化数据：
  - `close()` 只释放进程内资源句柄（`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`），磁盘数据保留并可重新 `openSession()`；`ConversationHandle` 不提供 `close()`。
  - `cancel()` 只停止当前在途工作；`persistent` 对话保留开放，后续仍可提交新轮次。
  - `terminate()` 永久终结当前分支上的非根子树（根对话受 `409 cannot-close-root` 保护），经可恢复的 `subtree-close:<targetId>` 屏障分批落盘并释放 `maxOpenChildren` 名额，历史记录继续可读。
  - `deleteSession()` 删除静止会话的持久存储目录。
- **ReAct 引擎与五车道工具调度器（L2，核心层）**：每个对话轮次运行在 11 相位 `ReActLoop` 上，工具调用由五车道 `ToolScheduler`（`read` / `write` / `exclusive` / `unclassified` / `builtin`）自动编排：只读工具并发重叠，写工具按序串行，排他工具先排空在途调用再独占执行。
- **旁路信号与委派协作（L3）**：宿主通知、子对话回报和外部信号经 `postToInbox()` 与原生 `role: "event"` 记录进入运行时。`sideband` 与 `probe` 调用在不改写主对话 prompt 前缀的前提下完成状态检查或摘要，避免击穿模型端的 Prefix KV cache。监督树名额（`maxOpenChildren`）与委派等待（`delegation:<callRef>`）解耦，长驻专家完成一次委派回到空闲后继续常驻，不阻塞父对话处理其他事务。
- **上下文预算、人机交互与只读观测（L4–L5）**：协议感知的输入 token 估算驱动闭合单元选择性压缩，配合投影期零额外模型成本的 `<unit_spine>` 紧凑索引与 100% 纯本地零 LLM 三模式确定性 `recall_context`（纯整数 BM25F 检索 + 快照水位游标、有界单元区间浏览、统一 UTF-8 字节坐标消息/参数切片，配合 `read_artifact` 续读大产物）。待决审批与提问持久化在 `session.interactions` 中。观测面提供 19 类有界 `WatchStream` 事件，以及全套只读轨迹与用量接口（`branches`、`turns`、`messagesPage`、`messageSummaries`、`toolFacts`、`usageQuery` 和无锁 `inspectSession`）。

---

## 单轮执行与 `BoundaryCommit` 提交路径

![Solaris Agent 单轮执行与 BoundaryCommit 架构](docs/diagrams/turn-execution.svg)

*源文件：[docs/diagrams/turn-execution.html](docs/diagrams/turn-execution.html)*

长程 Agent 的多数线上故障来自并发状态撕裂：工具正在执行时用户发来 steer 指令、流式输出途中收件箱收到子对话信号，或者进程在批量工具落盘前被 `SIGKILL` 终止。

Solaris 通过单一串行提交口 **`BoundaryCommit`** 收敛所有持久状态变化：

1. 宿主指令（`submit` / `steer` / `interrupt` / `directive` / `cancel`）在短锁保护下进入 `Session Control`，路由至目标对话驱动器。
2. `ReActLoop` 向模型发起流式请求，并将模型产出的工具批次交给 `ToolScheduler` 按五车道并发或串行执行。
3. 异步到达的 `postToInbox()` 信号与 HITL 审批回复先停留在旁路/交互平面，不中途篡改正在执行的 prompt 前缀。
4. 在每个安全步边界，`ReActLoop` 与已排空的旁路信号统一通过 `BoundaryCommit` 原子追加进 `SessionJournal v8`，随后由 `WatchStream` 向订阅方广播有序事件。
5. 进程崩溃后再次 `openSession()` 时，两阶段恢复会扫描日志尾部的未闭合工具调用、中断压缩和 `subtree-close` 意图屏障，自动补齐到一致的可继续状态。

---

## 四语言统一源码架构（严格 L5 -> L0 无环 DAG）

![Solaris Agent 六层严格无环源码依赖 DAG](docs/diagrams/source-dag.svg)

*源文件：[docs/diagrams/source-dag.html](docs/diagrams/source-dag.html)*

TypeScript、Python、Rust 和 Go 各自采用符合本语言习惯的并发原语与类型系统，但源码目录共同遵守同一套由静态测试强制校验的六层单向依赖架构：

- **零向上依赖、零强连通分量（SCC）**：所有内部依赖严格从 `L5` 指向 `L0`。
- **L2 与 L4 职责隔离**：`storage/` 与 `llm/` 只承担底层存储、租约锁、流式协议编解码和原始 token 估算；上下文校准、压缩策略与轮次编排完全留在 `L4 runtime/`。
- **L5 封装边界**：顶层内部保持 `server/ -> session/ -> observation/` 单向链路。底层 `Journal`、表面快照与锁句柄对外完全隐藏（TypeScript 不导出内部实现、Python 私有化 `_journal`、Rust 设为 crate 私有模块、Go 由编译器强封装 `go/internal/` 并以 11 个不透明句柄收口），下游应用只依赖公开包入口。

---

## 典型应用领域

Solaris 交付的是可嵌入、可恢复的运行时内核，适用于对可靠性、可控性和长期状态有明确要求的 Agent 系统：

- **自主编码与研发自动化**：只读检索工具并发、文件改写工具串行；借助 `rewind()` 和 `forkSession()` 在代码分支间试错回退；配合 `TaskBoard` 与 `SIGKILL` 崩溃恢复支撑长时间构建和测试任务。
- **DevOps / SRE 与告警响应**：监控告警通过 `postToInbox()` 唤醒常驻运维对话，先并发收集日志和指标，执行高危变更前经 `tool_approval` 挂起等待人工放行，全程留存 `toolFacts` 与 `WatchStream` 审计轨迹。
- **深度研究与长文档分析**：主控对话派生多组不同模型与推理 effort 档位的调研子对话（`configure()`），长上下文由闭合单元压缩控制在预算内，细节通过 `read_artifact` / `recall_context` 随时回溯。
- **企业流程与合规运营**：通过声明式 `Profile` 收紧可用模型、工具与 `Agent Skills`（`agentskills.io`）白名单，支持 `server.updateSurface()` 原子热收窄能力面；人工审批队列持久化在 `session.interactions`，并按 `usage-statistics@2.0.0` 精确核算 token 与调用量。
- **安全研判与数据调查**：利用 `sideband` / `probe` 在不污染主历史、不破坏 Prefix KV cache 的情况下执行旁路核验，结合无锁 `SessionInspector` 支持事后复盘与离线回放。
- **嵌入式产品 Copilot**：TypeScript 与 Python 核心包零必选第三方运行时依赖（`dependencies = []`），Rust 支持 `--no-default-features`、`rustls-no-provider`、`mcp` 等特性门控，Go 核心模块保持极简依赖并将 stdio MCP 隔离在独立可选子模块 `go/mcp` 中，可直接嵌入既有业务后端进程。

---

## 四语言原生 SDK 与快速开始

TypeScript、Python、Rust 统一以 `solaris-agent` 发布（Python 导入名 `solaris_agent`，Rust crate 名 `solaris_agent`）；Go 遵循 Semantic Import Versioning 发布为主模块 `github.com/LordCasser/solaris-agent/go/v2`（根包 `package solarisagent`）与独立可选子模块 `github.com/LordCasser/solaris-agent/go/mcp/v2`：

| 语言 | 公开包 / 安装命令 | 运行基线 | 核心运行时依赖 | 文档 |
| --- | --- | --- | --- | --- |
| **TypeScript** | `npm install solaris-agent`（[npm](https://www.npmjs.com/package/solaris-agent)） | Node.js `>= 24.0.0`，原生 ESM | 零必选（`@modelcontextprotocol/sdk` 按需 peer） | [English](typescript/README.md) · [简体中文](typescript/README.zh-CN.md) |
| **Python** | `pip install solaris-agent`（[PyPI](https://pypi.org/project/solaris-agent/)） | Python `>= 3.12`，原生 `asyncio` | 零必选（`[aiohttp]`、`[mcp]` 按需 extra） | [English](python/README.md) · [简体中文](python/README.zh-CN.md) |
| **Rust** | `cargo add solaris-agent`（[crates.io](https://crates.io/crates/solaris-agent)） | Rust `>= 1.89`，Edition 2024，`tokio` | 按特性门控（`default-tls`、`rustls-no-provider`、`mcp`） | [English](rust/README.md) · [简体中文](rust/README.zh-CN.md) |
| **Go** | `go get github.com/LordCasser/solaris-agent/go/v2@v2.0.1` | Go `>= 1.24.0`，标准库并发 | 极简核心依赖（`github.com/LordCasser/solaris-agent/go/mcp/v2` 独立可选子模块） | [English](go/README.md) · [简体中文](go/README.zh-CN.md) |

### TypeScript 最小示例

通过 `npm install solaris-agent` 安装后直接从 `'solaris-agent'` 导入：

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
  // close() 仅释放进程内资源句柄；持久会话可随时通过 openSession() 重新打开
  await session.close();
  await server.close();
}
```

Python、Rust 与 Go 的完整快速上手示例及公开 API 表，见 [typescript/README.zh-CN.md](typescript/README.zh-CN.md)、[python/README.zh-CN.md](python/README.zh-CN.md)、[rust/README.zh-CN.md](rust/README.zh-CN.md) 和 [go/README.zh-CN.md](go/README.zh-CN.md)。

---

## 版本与兼容性

当前根规格基线版本为 **`2.0.0`**

- 自 **`1.0.0`** 起，四语言公开 SDK 与全部 12 项共同 Schema 遵守严格原生三段式 SemVer（`MAJOR.MINOR.PATCH`）：同一大版本内默认保持向后兼容，破坏性架构演进集中在主版本边界（`2.0.0`）一次完成；`2.0.0` 升级清零与历史 `1.x` 演进详见 [CHANGELOG.md](CHANGELOG.md)。
- **`MAJOR.MINOR` 对齐根规格基线**（当根合同或共同 Schema 变更时，四语言同步对齐至新的 `MAJOR.MINOR.0`）；当根 Spec 未变更时，语言自身的 bug 修复仅独立递增该语言的 `PATCH`（如 `2.0.1`、`2.0.2`，不同语言的 `PATCH` 可不一致但 `MAJOR.MINOR` 保持一致；四语言同步对齐发布使用 `vX.Y.Z` + `go/vX.Y.Z` + `go/mcp/vX.Y.Z`，单语言独立补丁使用 `<lang>/vX.Y.Z`）。共同 Schema 独立编号，仅在结构或可观察语义变化时升版。
- 完整发布历史、`0.x`/`1.x` 升级指引与历史版本映射请查阅 [CHANGELOG.md](CHANGELOG.md) 和 [docs/release.md](docs/release.md)。

### 四语言包版本映射

| 根规格基线 | TypeScript (`solaris-agent`) | Python (`solaris-agent`) | Rust (`solaris-agent`) | Go (`.../go/v2` & `.../go/mcp/v2`；`1.x` 无 `/v2`) |
| --- | --- | --- | --- | --- |
| `2.0.0` | `2.0.1` | `2.0.1` | `2.0.1` | `2.0.1` |
| `2.0.0` | `2.0.0` | `2.0.0` | `2.0.0` | `2.0.0` |
| `1.5.0` | `1.5.0` | `1.5.0` | `1.5.0` | `1.5.0` |
| `1.4.0` | `1.4.0` | `1.4.0` | `1.4.0` | `1.4.0` |
| `1.3.0` | `1.3.0` | `1.3.0` | `1.3.0` | `1.3.0` |
| `1.2.0` | `1.2.0` | `1.2.0` | `1.2.0` | `1.2.0` |
| `1.1.0` | `1.1.1` | `1.1.1` | `1.1.1` | `1.1.1` |
| `1.1.0` | `1.1.0` | `1.1.0` | `1.1.0` | `1.1.0` |
| `1.0.0` | `1.0.0` | `1.0.0` | `1.0.0` | `—` |

四语言同步对齐标签为 `v2.0.1`、`go/v2.0.1` 与 `go/mcp/v2.0.1`；后续单语言独立补丁使用 `typescript/vX.Y.Z`、`python/vX.Y.Z`、`rust/vX.Y.Z` 与 `go/vX.Y.Z` + `go/mcp/vX.Y.Z`。

### 共同 Schema 版本映射

| 根规格基线 | 共同 Schema 标识 | Schema 版本 | 规范文档 |
| --- | --- | --- | --- |
| `2.0.0` | `async-execution-engine` | `2.0.0` | [spec](openspec/specs/async-execution-engine/spec.md) |
| `2.0.0` | `context-compaction` | `2.0.0` | [spec](openspec/specs/context-compaction/spec.md) |
| `2.0.0` | `conversation-delegation` | `1.0.0` | [spec](openspec/specs/conversation-delegation/spec.md) |
| `2.0.0` | `conversation-runtime` | `2.0.0` | [spec](openspec/specs/conversation-runtime/spec.md) |
| `2.0.0` | `human-interaction` | `1.0.0` | [spec](openspec/specs/human-interaction/spec.md) |
| `2.0.0` | `model-catalog` | `2.0.0` | [spec](openspec/specs/model-catalog/spec.md) |
| `2.0.0` | `session-configuration` | `2.0.0` | [spec](openspec/specs/session-configuration/spec.md) |
| `2.0.0` | `session-service` | `2.0.0` | [spec](openspec/specs/session-service/spec.md) |
| `2.0.0` | `sideband-and-collaboration` | `1.0.0` | [spec](openspec/specs/sideband-and-collaboration/spec.md) |
| `2.0.0` | `timeline-branches` | `2.0.0` | [spec](openspec/specs/timeline-branches/spec.md) |
| `2.0.0` | `tool-conversations` | `2.0.0` | [spec](openspec/specs/tool-conversations/spec.md) |
| `2.0.0` | `usage-statistics` | `2.0.0` | [spec](openspec/specs/usage-statistics/spec.md) |

---

## 文档导航与本地验证

- **内核参考手册（v2.0.0）**：[docs/manual/README.md](docs/manual/README.md)（共 10 章，覆盖存储锁、会话生命周期、工具调度、上下文压缩、HITL 与多对话协作）
- **架构与活体设计文档**：[docs/design/README.md](docs/design/README.md) · [docs/README.md](docs/README.md) · [docs/diagrams/README.md](docs/diagrams/README.md)
- **跨语言 OpenSpec 规格**：[openspec/README.md](openspec/README.md)
- **开发、验证与发布**：[docs/development.md](docs/development.md) · [docs/release.md](docs/release.md) · [docs/implementation-matrix.md](docs/implementation-matrix.md) · [CHANGELOG.md](CHANGELOG.md)

本地验证命令：

```sh
# 校验发布基线与 12 项共同 Schema 对齐
python/.venv/bin/python scripts/check-release.py

# TypeScript（需要 Node.js >= 24）
cd typescript && PATH=/opt/homebrew/bin:$PATH npm run check && PATH=/opt/homebrew/bin:$PATH npm test

# Python
cd python && .venv/bin/python -m pytest -q tests

# Rust（验证后请清理本项目 rust/target/，保留 Cargo.lock）
cd rust && cargo test --locked --all-targets && cargo test --all-features

# Go（GOWORK=off 校验核心模块零 MCP 依赖隔离）
cd go && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./... && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...
```

## 许可证

Apache License 2.0，详见 [LICENSE](LICENSE)。
