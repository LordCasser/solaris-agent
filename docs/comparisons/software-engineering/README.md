# Agent 的代码组织与接口边界

本专题记录 DeepSeek Harness、独立 Cordis、Pi 与 Grow 的真实代码组织，回答“各环节放在哪里、怎样封装、接口由谁定义、运行时由谁装配”。

- 它是一份实现比较，不是 Solaris 的目录设计、技术选型或 MVP 建议。
- Solaris 的需求尚未确定，因此只讨论做法、代价与适用条件，不评绝对最佳。

## 阅读入口

| 文档 | 一句话定位 |
|---|---|
| [DeepSeek Harness](deepseek-harness.md) | 能力契约、实现与模型工具分包。 |
| [Cordis](cordis.md) | 插件形状、依赖注入与资源生命周期。 |
| [Pi](pi.md) | 分层包、两套扩展接口与持久任务。 |
| [Grow](grow.md) | Rust crate、会话装配与插件数据边界。 |

- 每篇都有真实模块树、短源码摘录、固定 commit 的文件行链接。
- 树只列相关子集；代码摘录只用于解释接口，未作为可直接运行示例验证。
- 本次只做静态阅读与引用核验，没有执行上游代码或测试。

## 固定证据范围

| 对象 | 固定 commit | 比较单位 |
|---|---|---|
| DeepSeek Harness | `571902028a75c64c1d767f4ae5fd099485f0ddf0` | 产品级 harness 与仓库内 vendored Cordis |
| Cordis | `9aa1415af032f9a8f48253e7138a518da0dc7ed0` | 独立插件运行时，不是完整 Agent |
| Pi | `9a3ca68bda4db67efc506ec114bffe64635e8569` | pi-ai、agent-core、coding-agent、durable 分别核对 |
| Grow | `0a0dd07cd3aa35d39365ae971df8f9b316185c9d` | Rust workspace 与运行时插件目录 |

[Pi Durable 原文](https://earendil.com/posts/pi-durable/)解释设计动机，接口与行为以以上源码快照为准。原文把 Durable 定位为与 coding-agent 并行的框架，这也能在包依赖上验证；不能把两者的扩展 API 或恢复能力混用。

## 先区分四种不同的插件

| 项目 | 作者交付什么 | 谁装载、怎样提供接口 | 最容易误读的地方 |
|---|---|---|---|
| DSH | npm workspace 包，service class 或 namespace/function plugin；bundle 另交 YAML patch | Cordis 根据 `inject` 激活；consumer 从 Context 获取能力；host profile 选择实现 | 契约包也可含 registry/runtime，不等于纯 types 包；包存在不等于默认启用 |
| 独立 Cordis | function、constructor 或有 `apply` 的对象，带 `Config`/`inject` 元数据 | Registry 创建 Fiber；Service 向 Context 提供绑定 | TypeScript module augmentation 只声明类型，不会安装服务；插件隔离不是 OS sandbox |
| Pi Durable | 命名 `Extension` 对象，包含 tools/sections/hooks/wraps/tasks | 应用安装到 Registry；conversation 保存名字；phase 解析 snapshot | `defineExtension` 本身只是类型辅助 identity function；Durable 不是 coding-agent 的同一套 loader |
| Grow | `plugin.json` 加 skills/agents/hooks/MCP/LSP 等目录或配置 | agent 插件 discovery/registry 解读；shell、hooks、MCP 等消费者分别接入 | 这是资源与进程配置包，不等同于 Rust 动态库 ABI，也不同于内置 Tool trait |

证据：[packages/fs/tool-fs/src/index.ts:19–54](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/index.ts#L19-L54)；[packages/core/src/registry.ts:63–99](https://github.com/cordiverse/cordis/blob/9aa1415af032f9a8f48253e7138a518da0dc7ed0/packages/core/src/registry.ts#L63-L99)；[packages/durable/src/harness/types.ts:364–402](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L364-L402)；[crates/codegen/agent/src/plugins/manifest.rs:110–146](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L110-L146)。

## 按 Agent 必备环节查代码

“必备环节”是比较视角，不表示每个项目都提供同名模块，也不表示 subagent 对所有 Agent 产品必需。

| 环节 | DeepSeek Harness | Pi Durable 与 Pi 共用层 | Grow | Cordis 在其中的位置 |
|---|---|---|---|---|
| model | `packages/llm/llm` 契约/registry；`llm-deepseek`、`llm-pi-ai` adapter | `packages/ai`；Durable 从 `HarnessOptions.models` 接入 | `sampler` 的 client → stream adapter → actor/handle；`sampling-types` | 通用 service 注入，不实现模型协议 |
| prompt/context | `core/system-prompt`；`context/*` 提供片段；agent-loop 组装 | `durable/harness/prompt.ts`、`context.ts`；Extension sections | `agent/prompt` 生成层；`chat-state` Timeline 投影；shell 注入运行时控制 | 可托管 provider/effect，无内置 prompt 语义 |
| tools | `core/tools` registry/pipeline；`fs/fs` → provider → `tool-fs` consumer | `ToolRegistration` + `harness/tool.ts`；`tools/`；`env/` | `common/tool-types`、`tool-protocol`、`tool-runtime`；`codegen/tools` 与 ToolBridge | 可托管工具 registry，无内置工具调度协议 |
| state/task | `core/agent` API；`core/agent-loop` driver；`core/session` 事实 | `types.ts` records；`tasks.ts`；`harness/scheduler.ts`；`session/transaction.ts` | shell SessionActor；`chat-state` actor；workflow/task 子系统 | Fiber 是插件执行生命周期，不能直接当 Agent task |
| subagent | `subagent` 服务 + spawn/fork/ACP 等 provider + tool consumer | Conversation + task ownership + 工具自定义组合 | `tools/.../task` 契约/coordinator；`shell/agent/subagent` 运行 child | 没有内置 subagent |
| policy | sandbox/user-approval/tool wrappers 与具体 executor；不是 prompt 本身 | tools 选择、callers、ToolTask hook；实际隔离交 env/host | descriptor/access、shell authorization、workspace permission、sandbox | injection/isolation 管服务可见性，不自动提供权限判定 |
| persistence | session-persistence 契约 + JSONL provider；format/projection 各包 | `Storage` + memory/jsonl/sqlite adapter；可移植 conformance suite | `TimelinePersistence` port；shell persistence actor/storage | config loader 不是 Agent session persistence |

各列对应文件与行证据见四篇子文档。对 DSH 的恢复、审批、历史修复不从模块名推断强保证，另见 [DSH 深入审计](../../research/deepseek-harness/README.md)。

## 五个可独立比较的边界

1. **导入边界**：package `exports`、Rust `pub use` 决定消费者从哪里进。它们不自动决定运行时安装、权限或生命周期。
2. **能力边界**：DSH 的 FileSystem、Pi 的 Storage/ExecutionEnv、Grow 的 Tool/TimelinePersistence 是不同粒度的替换口。是否值得拆包，取决于是否有实际独立消费者或替换实现。
3. **装配边界**：DSH profile/bundle 组装服务图；Pi 应用显式交 models/registry/storage/env；Grow shell 建立 channels、actors、permission 与 AgentBuilder 输入。composition root 指这些依赖被接起来的位置，不等于必须只有一个源码文件。
4. **状态边界**：可执行闭包、AbortSignal、channel/handle、Context 不能因为有 TypeScript/Rust 类型就被当成持久 DTO。Pi 用名称解析 executable；Grow 分开 manifest/domain/ACP DTO；DSH 分开 live-runtime 与 session event vocabulary。
5. **释放边界**：需要看具体 owner、取消传播、停止接新工作与等待完成。仅发现 `dispose()`、`Drop`、`AbortSignal` 或 plugin scope，无法证明外部副作用 exactly-once 或进程内代码可强制终止。

## 测试组织透露了什么

| 项目 | 可核实的测试形状 | 能借鉴的点 | 不能据此宣称 |
|---|---|---|---|
| DSH | 包级 `tests/`、注册释放断言、bundle manifest 检查、app/Loader 组合测试层 | 把“注册后卸载必须消失”写成行为测试，检查真实装配路径 | 一个 unit test 或 YAML 解析测试证明完整产品组合可用 |
| Cordis | core 的 plugin/inject/isolate/dispose/service-dispose tests，loader/include/HMR 各自 tests | 针对 dependency teardown 建 timeline/gate 测试，精确断言顺序 | 新 upstream 的保障自动适用于 DSH vendored 版本 |
| Pi Durable | `src/testing` 公共 conformance API；backend tests 共用；recovery/ownership/registry tests 分列 | 将 adapter 的行为契约作为可复用交付物，与接口一起公开 | 通过储存契约等于每个第三方工具可重放安全 |
| Grow | 内联 `#[cfg(test)]`/相邻 `*_tests.rs`、crate `tests/`、tool taxonomy 契约表、actor manual ACK mocks | 测试 DTO 词汇、descriptor access 与提交确认点，而不只函数返回值 | 目录名 `common` 等于低依赖，或所有模块都可脱离 shell 使用 |

具体例子与固定源码引用均在子文档的测试小节。本次未运行这些测试，测试名称只说明覆盖意图；断言代码才支撑这里记录的契约。

## 可借鉴做法与前提

- **能力契约、provider、模型 consumer 分开**：DSH 的 fs 是完整实例。已有多执行环境、模型工具与 UI/SDK 共用能力时有价值；代价是跨包引用、装配与版本维护。
- **公开 adapter 合规测试**：Pi Durable 的 Storage/Env suite 适合存在多个 backend 或允许外部实现的接口；代价是契约冻结与迁移责任。
- **运行时资源显式归 owner**：Cordis Fiber/effect 与 Grow actor-owned persistence 给出不同机制。前者依赖注入图与 effect 正确注册，后者依赖 channel/actor 关闭与 ACK 协议。
- **插件代码与插件选择状态分开**：Pi Durable 保存 extension/tool 名称，Grow 保存/解析资源 manifest。需要另行处理名称碰撞、缺失实现、版本迁移和可信代码来源。
- **类型层不依赖业务实现**：Grow `extension-types` 的 serde-only runtime dependency 是强实例。收益是前后端/传输两侧共享 DTO；代价是 domain ↔ DTO 映射与协议维护。
- **不要仅由目录判断架构质量**：DSH registry 合约类有运行逻辑，Pi 的 `types.ts` 也含运行常量，Grow `agent` 依赖具体 tools。应结合依赖清单、公开入口和当前调用点评估，没有统一目录模板可直接推出质量排序。

以上均为基于固定源码的工程分析；是否适用于另一个产品，仍取决于生命周期、部署、扩展信任、数据兼容和真实消费者需求。
