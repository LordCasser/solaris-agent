# Solaris Agent for Rust

`solaris-agent`（Rust crate，当前版本 **`0.2.1`**，Rust Edition 2024）是 Solaris Agent 的原生异步进程内 SDK。业务应用通过 crate 根导出的声明工厂装配模型服务商（`providers`）、本机工具与可选 stdio MCP 工具源（`registered_tools`/`mcp_sources`）、四类业务通道（`generation`、`workflow`、`interactive`、`loop`）以及三态授权（`Authorize`）与凭证解析（`ResolveCredential`）回调；SDK 基于 Tokio 运行时与 OS 级文件锁（`VolumeLock`）管理会话生命周期、JSONL 原子提交、上下文组装与闭合步阻塞压缩、工具取证、受监督父子对话委派、同文件分支时间线 `rewind`、显式恢复（`recover`）与有界观察流（`watch`）。

对外 HTTP 路由、SSE 编码、身份认证与端口监听由宿主服务自行包装；基于标准库 `TcpListener` 的最小参考交付层见 [examples/http_server.rs](examples/http_server.rs)。跨语言共同行为规格由根 [OpenSpec](../openspec/README.md) 定义，Rust 运行时特有的实现约束见 [rust/openspec/](openspec/README.md)。

## 构建、测试与打包验证

```sh
cd rust
cargo test
cargo test --features mcp
python3 scripts/check-package.py
```

- `cargo test`：运行全部单元与集成测试（默认不开启可选 `mcp` 特性）。
- `cargo test --features mcp`：开启可选 `mcp` 特性（启用 `rmcp` stdio MCP 客户端支持）并运行包含 MCP 端到端用例在内的完整测试。
- `python3 scripts/check-package.py`：运行 [scripts/check-package.py](scripts/check-package.py)，在临时目录执行 `cargo package`、校验 `.crate` 归档文件白名单与包元数据，并在源码目录之外编译运行独立消费者工程。
- 验证结束后可按需清理本地 `rust/target/` 构建产物（保留 `Cargo.lock`）。

## 公开导出入口（`src/lib.rs`）

crate 根 `solaris_agent` 仅导出应用装配、会话调用与可注入测试边界所需的公开类型与函数，内部状态表、存储编码与模块实现细节保持 `pub(crate)` 私有：

| 类别 | 导出符号 | 说明 |
|---|---|---|
| 服务宿主与配置 | `AgentServer`、`ServerOptions` | 校验通道与目录定义、获取数据卷独占锁并提供跨会话管理入口（`AgentServer::close(self)` 按值消费服务并释放卷锁） |
| 通道声明与工厂 | `Channel`、`GenerationChannel`、`InteractiveChannel`、`WorkflowChannel`、`LoopChannel`、`WorkflowConfiguration`、`Delegation`、`ConfigurationDeclaration`、`InstructionPresets`、`Initial`、`Advance`、`Progress`、`ReadOutput`、`ValidateOutput`、`define_generation_channel`、`define_interactive_channel`、`define_workflow_channel`、`define_loop_channel`、`define_delegation` | 声明四类通道、阶段回调、进度投影、委派拓扑与会话配置选项 |
| 工具声明与 MCP | `ToolDefinition`、`Parse`、`Execute`、`ToModel`、`Replay`、`McpToolSource`、`McpSubmitterAttestation`、`define_tool`、`define_mcp_tools`、`define_mcp_tools_with_submitter_attestations` | 定义本机工具（参数解析、异步执行、模型有界投影与重放安全性）、可选 `mcp` 特性下的 stdio MCP 工具源，以及按远端原名 opt-in 的提交者断言与结果投影 |
| 会话、输入与工作流句柄 | `Session`、`Submission`、`Submitter`、`WorkflowContext`、`Authorize`、`Decision`、`ResolveCredential`、`CancelOptions`、`CancelScope`、`QueueChoice` | 会话生命周期、可信提交者接纳、三态授权裁决（`Allow`/`Deny`/`Unknown`）、输入等待与 `workflow` 阶段上下文 |
| 只读查询与观察流 | `ActivityQuery`、`InputQuery`、`MessageQuery`、`ToolFactsQuery`、`ToolValueQuery`、`UsageQuery`、`WatchQuery`、`WatchStream` | 会话活动、输入、消息、工具事实、工具大值分片、五项 Token/缓存统计与有界异步观察流 |
| 协议、时钟与错误 | `Protocol`、`ModelStream`、`Clock`、`use_clock`、`Error` | 可注入模型协议 trait、可注入全局时钟与统一结构化错误类型 |

## 源码模块分层与目录导航

源码位于 [src/](src/README.md)，采用 Rust 2018+ 模块风格（由顶层 `<name>.rs` 声明同名子目录 `<name>/`，无 `mod.rs`）：

| 模块目录 | 架构位置与核心职责 |
|---|---|
| [src/definitions/](src/definitions/README.md) | 校验通道、会话配置、委派、Provider/Model 与本机/MCP 工具声明。`ServerOptions.providers` 支持 [Chat 网关地址、query、header 与单凭证配置](../openspec/specs/model-catalog/spec.md) |
| [src/server/](src/server/README.md) | 进程内服务宿主：`AgentServer` 装配校验、每通道 `implementationHash` 计算、会话内存注册表、MCP 工具刷新与卷锁生命周期管理 |
| [src/session/](src/session/README.md) | 单会话协调核心：输入幂等接纳、三态授权门、取消与停止优先级、两阶段显式 `recover`、`interactive` 空闲手动压缩 `compact`、分支 `rewind`、显式 `rebind`、有界 `watch`、各类只读查询及 [session/interactive/](src/session/interactive/README.md) 队列批次协调 |
| [src/core/](src/core/README.md) | 执行组合层总入口，协调上下文组装、模型请求、工具批次、对话轮次与表面视图投影 |
| [src/core/execution/](src/core/execution/README.md) | 模型请求冻结与派发、调用期资格守卫（`Qualification`）、闭合步阻塞压缩编排、双层调用配额（`tree_quota`）及 `generation`、`interactive`、[workflow/](src/core/execution/workflow/README.md)、[loop/](src/core/execution/loop/README.md) 执行器 |
| [src/core/conversation/](src/core/conversation/README.md) | 主对话与 `Turn` 记录管理、成组消息追加、同步收件箱投递（`inbox`）及 [delegation/](src/core/conversation/delegation/README.md) 受监督父子对话与有向等待图防环 |
| [src/core/context/](src/core/context/README.md) | 模型上下文投影（固定围栏前缀、稀疏物理历史组装、取消轮停止说明）、阻塞压缩纯规则层（`compaction`）及 [prompts/](src/core/context/prompts/README.md) 编译期嵌入提示词资产 |
| [src/core/model/](src/core/model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、三轴归属）、配置 `selection` 换算、单次 `attempt` 发送、流式预览观察与失败诊断脱敏过滤 |
| [src/core/tool/](src/core/tool/README.md) | 工具注册表、参数解析与不可变附件引用化、串行与按 `max_concurrent_tools` 有界并发批次执行（`parallel`）、原始证据与有界投影、`read_artifact`、`end` 及可选 `rmcp` 客户端 |
| [src/core/surface/](src/core/surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、已提交响应、冻结上下文预算、活动快照、工具事实分页、工具事件惰性游标与五项 Token/缓存统计 |
| [src/records/](src/records/README.md) | 持久化记录的语义解释与重放校验：实现绑定、工具来源快照、权威 `attempt` 选择、闭合步边界、`workflow` 检查点、`loop` 调度与 [timeline/](src/records/timeline/README.md) 分支索引 |
| [src/storage/](src/storage/README.md) | 物理存储层：`File::try_lock` 独占卷锁（`VolumeLock`）、JSONL `Journal` 追加与 `sync_all`、尾行修复、内存版本槽、响应正文去重编码（`response`）与按需派生发布索引（`journal_index`） |
| [src/llm/](src/llm/README.md) | 出向模型协议适配：Chat Completions 流式请求发送、SSE 帧解析、语义与传输字节双上限控制、五项 Token 用量归一及错误分类 |
| [src/util/](src/util/README.md) | 零业务状态的横切基础函数：JSON 深拷贝、UUID 生成与校验、可注入时钟（`Clock`）与 ISO-8601 时间换算 |

辅助目录：

- [openspec/](openspec/README.md)：Rust 原生运行时规格（`native-runtime`）与语言内部变更记录。
- [examples/](examples/README.md)：基于标准库 `TcpListener` 的 HTTP/SSE 参考交付层实现。
- [scripts/](scripts/README.md)：源码外 `.crate` 打包与独立消费者验证脚本。
- [tests/](tests/README.md)：集成测试、对抗性边界测试与恢复回归测试套件。

## 并发、存储与资源管理要点

1. **短锁状态转换与锁外异步 I/O**：会话状态由 `SessionState` 互斥锁保护，锁内仅执行内存状态核对与 `Journal` 同步追加（`write_all` + `sync_all`）；所有宿主回调（`authorize`、`resolve_credential`、`initial`/`advance`/`progress`、工具 `execute`）与模型流等待均在锁外执行，返回后通过 `Qualification` 守卫与状态锁复核生命周期及停止决定。
2. **按值消费的优雅关闭与 RAII 卷锁**：`AgentServer::close(self)` 按值消费服务实例，先取消并有界等待全部会话的在途任务与子对话结算，再关闭所有 `Journal` 并释放 `VolumeLock`（基于 `std::fs::File::try_lock`）；若进程遭 `SIGKILL` 异常终止，操作系统内核自动释放文件描述符锁，不留陈旧死锁。
3. **响应去重与按需前缀水合（Hydrate）**：`storage/response.rs` 将超过 8 KiB 的模型响应 `blocks` 内容寻址写入 `<stem>.artifacts/<sha256>.json` 并在派生记录中通过 `responseRef` 引用；`storage/journal_index.rs` 维护 `<stem>.index/` 派生读索引，`loop` 与 `generation` 冷打开时在校验 manifest 通过后仅按需解码活跃记录，避免长周期 `loop` 会话在冷打开时全量扫描历史附件。
