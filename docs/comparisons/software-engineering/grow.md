# Grow：Rust crate、会话装配与插件数据边界

[返回总览](README.md)。固定源码：`LordCasser/grow@0a0dd07cd3aa35d39365ae971df8f9b316185c9d`。本文比较代码边界，不把整个 workspace 当成一个轻量 Agent SDK，也不把目录插件理解为 Rust 动态库插件。源码摘录均为原文连续片段，未运行上游代码或测试。

## 1. 模块树与公开入口

相关目录的真实子集如下；注释是本专题对职责的说明：

```text
crates/
├── common/
│   ├── tool-types/src/              # 工具与 subagent 的共享词汇
│   ├── tool-protocol/src/           # 调用协议与 access 等类型
│   └── tool-runtime/src/tool.rs     # typed Tool → ToolDyn adapter
└── codegen/
    ├── agent/
    │   ├── Cargo.toml
    │   └── src/
    │       ├── lib.rs               # pub mod + pub use facade
    │       ├── agent.rs             # 已绑定 session 的 Agent
    │       ├── builder.rs
    │       ├── config.rs            # AgentDefinition
    │       ├── prompt/              # context、template、agents_md、skills
    │       └── plugins/             # manifest、discovery、registry、trust
    ├── tools/src/
    │   ├── bridge.rs                # session 使用的 finalized toolset adapter
    │   ├── registry/
    │   └── types/
    ├── sampler/src/                 # client、stream、actor、handle
    ├── chat-state/src/              # Timeline actor、handle、persistence port
    ├── extension-types/src/lib.rs   # hooks/plugins 的 ACP DTO
    ├── shell/src/
    │   ├── agent/subagent/
    │   └── session/
    │       ├── agent_rebuild.rs     # AgentBuilder 的统一装配配方
    │       └── actor/               # session 运行状态、权限、停止流程
    ├── hooks/
    ├── workspace/
    ├── sandbox/
    └── sqlite-journal/
```

根 `Cargo.toml` 是生成的 workspace 清单，具体依赖应读各 crate 的 manifest。`agent` 不只是声明类型：它直接依赖 `hooks`、`tools`、模板、Git、配置与 Tokio。与之相对，`extension-types` 的运行依赖仅为 serde，是一个更窄的传输类型边界。不能仅凭 `common`、`agent`、`types` 等名字判断依赖方向。证据：[Cargo.toml:1–80](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/Cargo.toml#L1-L80)；[crates/codegen/agent/Cargo.toml:1–30](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/Cargo.toml#L1-L30)；[crates/codegen/extension-types/Cargo.toml:1–15](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/extension-types/Cargo.toml#L1-L15)。

Rust facade 是 `lib.rs` 的显式 re-export：

```rust
pub use agent::Agent;
pub use builder::AgentBuilder;
pub use config::AgentDefinition;
pub use config::preset_names;
pub use config::toolset_for_preset;
pub use config::workspace_grow_build_toolset;
pub use error::AgentBuildError;
pub use prompt::context::{DEFAULT_SYSTEM_PROMPT_LABEL, PromptContext};
```

源码：[crates/codegen/agent/src/lib.rs:19–26](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/lib.rs#L19-L26)。

但同一文件还将 `agent`、`builder`、`config`、`plugins`、`prompt` 等声明为 `pub mod`，所以根 facade 不是唯一公开导入路径；`resource_roots` 则为私有模块。它与 JS `exports` 的共同点是约定入口，差异是 Rust 模块可见性直接参与编译检查。证据：[crates/codegen/agent/src/lib.rs:8–26](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/lib.rs#L8-L26)。

## 2. Agent 定义、已构建 Agent 与 host composition root

这里至少要分三层：

| 层 | 具体对象/模块 | 边界 |
|---|---|---|
| 可复用定义 | `AgentDefinition`、`agent/config` | 名称、角色、工具选择等构建输入 |
| 会话绑定产物 | `Agent` | definition + PromptContext + 已渲染提示层 + `Arc<ToolBridge>` |
| 活的 host | shell `SessionActor`、`AgentRebuildSpec` | channels、模型管理、permission、资源域、actor owner 与运行策略 |

`Agent` 源码明确说明它不可移植，已绑定特定会话；“构建后基本不变”也不是深不可变，ToolBridge 内部仍有锁保护的运行状态。构建阶段切换资源域要求 `Arc::get_mut` 成功，已经共享的 bridge 会报错。证据：[crates/codegen/agent/src/agent.rs:11–39](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/agent.rs#L11-L39)、[crates/codegen/agent/src/agent.rs:101–120](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/agent.rs#L101-L120)。

shell 的 `session/agent_rebuild.rs` 收拢构建配方，初次启动和后续 agent 选择共用。文件说明重建时要复用 session-bound sender，否则可能形成没有消费者的 coordinator；`#[deny(unused_variables)]` 的解构约束使新增配置字段必须显式处理。这比“大家都调用 Builder”多了一层装配一致性约束。证据：[crates/codegen/shell/src/session/agent_rebuild.rs:1–37](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/agent_rebuild.rs#L1-L37)、[crates/codegen/shell/src/session/agent_rebuild.rs:71–95](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/agent_rebuild.rs#L71-L95)。

实际的 host 注入片段：

```rust
        let mut builder = AgentBuilder::new(
            working_directory.clone(),
            terminal_backend.clone(),
            tools_notification_handle.clone(),
        )
        .from_definition(definition)
        .with_memory_enabled(memory_backend.is_some())
        .with_is_non_interactive(*is_non_interactive)
        .with_system_prompt_label(system_prompt_label.clone())
        .with_session_env(session_env.clone())
        .with_resources_persistence(resources_persistence.clone())
```

源码：[crates/codegen/shell/src/session/agent_rebuild.rs:246–256](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/agent_rebuild.rs#L246-L256)。

后续链继续注入 filesystem、subagent 开关、模型名、prompt audience、context window 和 MCP 限制。这些依赖留在 host 装配点，Agent 本身不独占模型调用、permission 或整个 session 生命周期。证据：[crates/codegen/shell/src/session/agent_rebuild.rs:263–295](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/agent_rebuild.rs#L263-L295)；[crates/codegen/shell/src/session/actor/mod.rs:1478–1539](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/mod.rs#L1478-L1539)。

**收益与代价**：可复用构建配方减少 spawn/rebuild 漂移；但 `AgentRebuildSpec` 参数面很大，新增能力需要维护 shell、builder、tool registry 多处的映射。该模式的借鉴条件是确有“保留同一运行会话、替换其 agent 配置”的场景，而非看到 Builder 就应照搬参数规模。

## 3. 两种扩展面：目录插件和原生 Tool

### 3.1 目录插件是资源 manifest

`agent/plugins` 包含 discovery、manifest、registry、trust、安装/刷新与 hooks adapter。一个目录插件携带 `plugin.json`，并可提供 skills、commands、agents、hooks、MCP、LSP 组件；这不是向进程装入一个实现 `Tool` 的 `.so`。manifest 采用 camelCase、拒绝未知字段，插件名称来自必要的 manifest 字段；代码不会用目录名或另一类 manifest 悄悄补出 identity。证据：[crates/codegen/agent/src/plugins/mod.rs:1–31](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/mod.rs#L1-L31)；[crates/codegen/agent/src/plugins/manifest.rs:1–22](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L1-L22)、[crates/codegen/agent/src/plugins/manifest.rs:110–146](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L110-L146)。

组件声明的真实结构：

```rust
    // ── Component path overrides (supplement convention dirs) ──────
    #[serde(default)]
    pub skills: Option<Vec<String>>,
    #[serde(default)]
    pub commands: Option<Vec<String>>,
    #[serde(default)]
    pub agents: Option<Vec<String>>,
    #[serde(default)]
    pub hooks: Option<PathOrInline>,
    #[serde(default)]
    pub mcp_servers: Option<PathOrInline>,
    #[serde(default)]
    pub lsp_servers: Option<PathOrInline>,
}
```

源码：[crates/codegen/agent/src/plugins/manifest.rs:133–146](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L133-L146)。

`PathOrInline` 是 untagged enum，允许路径或 JSON 内联配置；manifest 同时支持约定目录与覆盖路径。路径解析有 containment/canonicalization 检查，但这只能支持“manifest 路径解析约束”的结论，不能代替对 hook/MCP 实际执行环境的安全审计。证据：[crates/codegen/agent/src/plugins/manifest.rs:37–68](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L37-L68)、[crates/codegen/agent/src/plugins/manifest.rs:102–108](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L102-L108)、[crates/codegen/agent/src/plugins/manifest.rs:163–187](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/manifest.rs#L163-L187)。

### 3.2 Manifest、运行域对象、传输 DTO 不是同一结构

| 结构 | 所在 crate | 装什么、不装什么 |
|---|---|---|
| `PluginManifest` | agent | 反序列化用户资源配置；路径可以尚未解析 |
| `LoadedPlugin` / `PluginRegistry` | agent | 稳定 ID、canonical root、scope/origin、trusted/enabled、组件解析结果和统计 |
| `PluginInfo` | extension-types | ACP/pager 展示需要的字符串、枚举、计数、状态；不携带执行对象 |

`extension-types` 在文件头明确禁止放入 domain logic，转换留给 shell handlers。其 DTO 即使包含 `enabled` 等状态，也不应被当成直接控制运行时的对象。证据：[crates/codegen/extension-types/src/lib.rs:1–9](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/extension-types/src/lib.rs#L1-L9)、[crates/codegen/extension-types/src/lib.rs:204–246](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/extension-types/src/lib.rs#L204-L246)；[crates/codegen/agent/src/plugins/registry.rs:14–78](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/registry.rs#L14-L78)、[crates/codegen/agent/src/plugins/registry.rs:102–110](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/registry.rs#L102-L110)。

`trusted` 与 `enabled` 分开记录。此快照的 registry 逻辑要求显式出现在 enabled 列表且不在 disabled 列表；冲突时 disabled 优先，两边都缺失也默认 disabled。不要仅凭 DTO 字段旁较宽泛的注释把它简化为“没禁用就启用”。证据：[crates/codegen/agent/src/plugins/registry.rs:127–145](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/registry.rs#L127-L145)、[crates/codegen/agent/src/plugins/registry.rs:174–202](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/plugins/registry.rs#L174-L202)。

**收益与代价**：manifest/domain/DTO 各自演进，UI 不需要依赖 agent 的全部实现；代价是映射、重复字段和序列化兼容维护。只有资源发现、运行激活、前端协议确实具有不同消费者时，这种拆分才体现实际收益。

### 3.3 原生工具：typed author API 与 erased dispatcher

`common/tool-types` 汇集定义和 subagent vocabulary，`tool-runtime` 定义执行接口，`codegen/tools` 装配具体工具与 session 资源。`Tool` 用关联类型约束输入可反序列化并生成 JSON Schema，输出可序列化且提供 model-facing 表示。`ToolDyn` 则将不同 `Tool` 擦除成同一种 JSON 调用入口。证据：[crates/common/tool-types/src/lib.rs:1–36](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-types/src/lib.rs#L1-L36)；[crates/common/tool-runtime/Cargo.toml:8–19](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/Cargo.toml#L8-L19)；[crates/common/tool-runtime/src/tool.rs:32–64](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs#L32-L64)、[crates/common/tool-runtime/src/tool.rs:303–336](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs#L303-L336)。

实际的通用 adapter 会先做 JSON → typed Args 转换：

```rust
    async fn execute(&self, ctx: ToolCallContext, args: Value) -> ToolStream<TypedToolOutput> {
        let typed_args: T::Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(e) => return terminal_only(Err(ToolError::invalid_arguments(e.to_string()))),
        };

        let tool_id = Tool::id(self);
        let typed_stream = Tool::execute(self, ctx, typed_args).await;
```

源码：[crates/common/tool-runtime/src/tool.rs:357–364](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs#L357-L364)。

统一运行入口是 `execute`，`run` 的默认 adapter 可产出只含 terminal 的 stream；协议允许 progress 帧再到 terminal。这个输入边界不自动等于所有 schema 约束都已被独立 JSON Schema validator 检查，片段直接证明的是 serde 反序列化。输出 adapter 再分别提取序列化值、model output 和 chat-completion output。证据：[crates/common/tool-runtime/src/tool.rs:79–125](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs#L79-L125)、[crates/common/tool-runtime/src/tool.rs:366–404](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/tool-runtime/src/tool.rs#L366-L404)。

`ToolBridge` 在 shell 与 finalized toolset 之间适配，结果区分纯 tool output 与带 reminders 的 prompt text；terminal handle 单独保存，避免 cancellation 被 registry 锁阻挡。这是“通用工具执行类型”和“产品会话交付方式”分开的具体实例。证据：[crates/codegen/tools/src/bridge.rs:25–94](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/bridge.rs#L25-L94)。

## 4. 必备环节的实际接口地图

| 环节 | 入口与协作对象 | 封装逻辑 |
|---|---|---|
| model | sampler 的 `SamplingClient` → stream 转换 → `SamplerHandle`/actor | HTTP/provider chunk 与统一事件、重试/取消分层；shell 持有 owner |
| prompt/context | agent `PromptContext` 与 templates；ToolBridge renderer；chat-state Timeline | 构建输入是内存对象，stable system head 与 mutable role 分开进入运行历史 |
| tools | `Tool` → `ToolDyn` → ToolBridge/finalized toolset | 作者写 typed tool，dispatcher 处理异构 JSON 调用，host 处理 session 资源 |
| state/task | shell `SessionActor`、chat-state actor、tool resource map | channel/actor owner、不可变事实、可恢复工具资源是不同状态类别 |
| subagent | common tool vocabulary；shell `ShellChildRuntime: ChildControl` | child session handle/thread 留在 host，cancel 转成 SessionCommand |
| policy | tool descriptor `max_access` + shell `project_call_access` + permission | 分类/展示、权限上限、单次调用所需权限分开 |
| persistence | `TimelinePersistence`，由 chat-state actor 独占 | 不可变事件提交与 ACK；不尝试序列化活的 Agent/ToolBridge |

模型层的三个 API 级别和公开 re-export 可直接查看 [crates/codegen/sampler/src/lib.rs:1–58](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampler/src/lib.rs#L1-L58)。prompt 的 `PromptContext` 只作为构建状态，不是第二套持久格式；`render` 和 `render_role` 刻意分别处理稳定 head 与可变 agent guidance。证据：[crates/codegen/agent/src/prompt/context.rs:1–53](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/prompt/context.rs#L1-L53)、[crates/codegen/agent/src/prompt/context.rs:97–122](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/agent/src/prompt/context.rs#L97-L122)。

工具资源 map 使用 `TypeId` 和 `Any` 存放 typed 资源，`Params<T>` 与 `State<T>` 的类型身份分开；只有注册的可序列化类别进入持久化，临时资源跳过。这说明“状态有 Rust 类型”与“它是持久 DTO”不是一回事。证据：[crates/codegen/tools/src/types/resources.rs:1–40](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/types/resources.rs#L1-L40)、[crates/codegen/tools/src/types/resources.rs:67–72](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/types/resources.rs#L67-L72)。

subagent 的 `ShellChildRuntime` 持有 session handle/thread/progress；`ChildControl::cancel` 发出带子任务取消选项的命令，panic 路径另发 Shutdown。它不是 Cordis Fiber 的同义对象，也不是只传一份 AgentDefinition 就得到独立执行环境。证据：[crates/codegen/shell/src/agent/subagent/mod.rs:428–475](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/mod.rs#L428-L475)。

权限方面，`ToolKind` 是展示/分类词汇，授权依赖 descriptor-owned capability；shell `project_call_access` 再依据冻结的 typed arguments 缩窄单次调用所需权限。Task 的 capability_mode 是请求，要先经父级 permission gate，而非模型参数自授权限。证据：[crates/codegen/tools/src/types/tool.rs:39–45](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/types/tool.rs#L39-L45)；[crates/codegen/shell/src/session/actor/tool/authorization.rs:97–139](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/authorization.rs#L97-L139)。这些是代码职责边界，不构成对全部 sandbox/permission 路径的完整安全证明。

## 5. 运行生命周期和持久化接口

`SamplerHandle` 可克隆给消费者；`SamplerOwner` 保留 actor 的 JoinHandle，关闭时先 close 再 await，超时路径 abort 后仍等待结束。需要注意同文件也保留只返回 handle 的旧 `spawn` API，所以不能说类型系统已让所有调用方强制使用 owner；当前 shell 的 teardown 显式使用 bounded shutdown 并等待 drainer。证据：[crates/codegen/sampler/src/actor/mod.rs:23–109](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampler/src/actor/mod.rs#L23-L109)；[crates/codegen/shell/src/session/actor/teardown.rs:8–36](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/teardown.rs#L8-L36)。

chat-state 的持久化 port 更窄：actor 独占 `Box<dyn TimelinePersistence>`，可变借用表达唯一写入者，返回 oneshot receiver 表达提交确认。

```rust
pub trait TimelinePersistence: Send + 'static {
    /// Durably append one immutable fact and acknowledge its commit.
    fn persist_timeline_event_and_ack(
        &mut self,
        event: &TimelineEvent,
    ) -> oneshot::Receiver<io::Result<()>>;

    /// Flush pending writes to disk.
    fn flush(&mut self);
}
```

源码：[crates/codegen/chat-state/src/persistence.rs:46–55](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/persistence.rs#L46-L55)。

接口的注释定义了 durable append 的要求，但单靠 trait 不能证明每个 backend 的磁盘语义或崩溃恢复正确；它的价值是把“发出写请求”和“收到 commit ACK”暴露为不同的可测试阶段。整个 Agent 带有 Arc、channel 与 runtime handles，不因部分定义可 serde 就能被完整存储。证据：[crates/codegen/chat-state/src/persistence.rs:38–55](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/persistence.rs#L38-L55)；[crates/codegen/chat-state/src/lib.rs:1–24](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/lib.rs#L1-L24)。

## 6. 测试如何守住这些边界

测试既有相邻内联模块，也有 crate 的 `tests/` 集成测试；不要只查一个顶层 tests 目录。两类有代表性的契约可直接核对：

1. `tools/registry/tool_kind_contract.rs` 枚举内置工具的完整词汇表；泛型 helper 同时检查注册填入的 kind 和 `Tool::capabilities().max_access`，把“元数据改了但授权上限没同步”变成断言失败。证据：[crates/codegen/tools/src/registry/tool_kind_contract.rs:1–19](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/registry/tool_kind_contract.rs#L1-L19)、[crates/codegen/tools/src/registry/tool_kind_contract.rs:35–58](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/registry/tool_kind_contract.rs#L35-L58)、[crates/codegen/tools/src/registry/tool_kind_contract.rs:69–125](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/registry/tool_kind_contract.rs#L69-L125)。
2. `MockTimelinePersistence` 提供 manual ACK 模式，可令写请求已经发出、commit 还未确认的阶段停住，再驱动 actor；这比只替换为永远立即成功的 mock 更能检查时序边界。证据：[crates/codegen/chat-state/src/persistence.rs:70–83](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/persistence.rs#L70-L83)、[crates/codegen/chat-state/src/persistence.rs:103–127](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/persistence.rs#L103-L127)。
3. sampler teardown 的相邻测试保留 weak/strong 引用，检查 join 后资源引用释放。它验证一条明确的 owner 退出路径，不是任意后台工作都可安全 abort 的证明。证据：[crates/codegen/shell/src/session/actor/teardown.rs:38–89](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/teardown.rs#L38-L89)。同文件还专门区分阻塞 fs/sqlite 工作的所有权转移与简单 abort wrapper，见 [crates/codegen/shell/src/session/actor/teardown.rs:92–140](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/teardown.rs#L92-L140)。

这些测试未在本轮执行；这里引用的是断言和测试替身设计，不是测试通过报告。

## 7. 可借鉴点与成立条件

- **crate facade + 窄 DTO crate**：适合多个 host/UI/协议消费者复用同一数据契约；需维护转换与兼容，不应把整个 domain struct 直接搬到 wire。
- **统一装配配方**：适合 session 长寿命、agent 可重建的产品；需要刻意区分复用 sender/资源域与新建对象，Builder 本身不会保证这一点。
- **typed tool / erased dispatcher 分层**：适合原生工具数量多、需要统一 JSON 调度及流式输出时；代价是两层 trait、adapter 与 descriptor 元数据的一致性维护。
- **Actor owner + commit ACK**：适合有异步写入、退出顺序与恢复需求的 runtime；需要逐条定义关闭、drain、超时和错误传播，而不是依赖 Drop 或取消 token 自动完成。
- **manifest/domain/DTO 三层插件模型**：适合资源发现、信任、配置和 UI 展示各有消费者的系统；不能据此假定插件已具备 ABI 隔离、权限隔离或可恢复执行。

这些是固定快照中的实现取舍。Grow 的多 crate 分工呈现出较强的局部类型边界，但 host 集成面也很广；采用相似模式之前，需要先确定真实消费者、运行生命周期和扩展信任要求。
