# Changelog

本文件记录 Solaris Agent 的本地交付和正式发布。版本规则见 [根 README](README.md#版本与兼容性)，发布检查与产物记录见 [发布流程](docs/release.md)。

## 0.3.0 — 按需能力与核心交互（2026-11-22）

- **A · COMPATIBLE**　截断的工具结果给出首个未展示字节的偏移，模型可沿同一附件引用分页读完展示文本。[附件分页](openspec/changes/archive/2026-11-22-make-artifact-references-readable/proposal.md)
- **B · BREAKING**　`recall` 支持在已压缩历史中检索、精读和可选合成；升级前须重命名同名宿主工具，用量客户端须识别新增的 `recall` 用途。[历史召回](openspec/changes/archive/2026-11-22-recall-compacted-history/proposal.md)
- **C · BREAKING**　模型可通过 `search_tools` 发现宿主指定的延迟工具，下一次回答按真实 schema 调用；升级前须调整占用该保留名的业务工具或 MCP 前缀及其引用。[工具发现](openspec/changes/archive/2026-11-22-discover-deferred-tools/proposal.md)
- **D · BREAKING**　模型可搜索技能目录并按 ID 从会话快照加载正文；升级前须重命名占用 `search_skills` 或 `load_skill` 的业务工具。[技能发现与加载](openspec/changes/archive/2026-11-22-discover-and-load-skills/proposal.md)
- **E · COMPATIBLE**　`conversation_message` 的 `send` 模式接受可选 `artifactRef`，接收方可在同一输入树内按原生产者的当前读权续读附件。[同树附件交接](openspec/changes/archive/2026-11-22-hand-off-artifacts-within-tree/proposal.md)
- **F · COMPATIBLE**　支持 `manualCompact` 的空闲 interactive 会话可按分支头和 `operationId` 幂等提交手动压缩，后续主轮可召回被压缩的证据。[空闲手动压缩](openspec/changes/archive/2026-11-22-manual-idle-compaction/proposal.md)
- **G · BREAKING**　`interrupt` 可在原 `turnId` 内打断主回答采样并保留已取得的证据和子调查；开放入口前须升级写卷运行时，并让客户端识别 `pending` 投递态及打断说明。[同轮原位打断](openspec/changes/archive/2026-11-22-interrupt-in-turn/proposal.md)

三语言包统一升至 `0.3.0`。六项共同 schema 的新版本及其余五项的映射见[根 README](README.md#版本与兼容性)。本版还包含以下模型接入变更。

- 选中模型的完整目录 key 贯穿授权、凭证和派发。请求级绑定漂移时拒绝恢复发送。同 wire 名目录项各自使用其流上限，技能正文计入冻结请求的上下文预算。 [执行绑定与预算变更](openspec/changes/bind-model-execution/design.md)
- TypeScript、Python 和 Rust 的内置 Chat Completions 支持精确 POST 地址、query、普通 header 与单凭证自定义认证头。自定义网关的有效配置进入已有恢复绑定检查，凭证值仍可轮换。本版采用工作树中已有的 `model-catalog@0.2.0`。 [配置与恢复变更](openspec/changes/configure-chat-gateway/proposal.md)

## 0.2.1 — 本地交付

- Interactive 主对话以最终助手正文完成。未启用的 `end` 保留拒绝回执，workflow/loop 调查和显式结束 schema 的委派子对话继续使用 `end`。升级时删除 TypeScript interactive 的 `readOutput` 或 Python interactive 的 `read_output`，并让主对话提示词要求模型直接输出最终回复。已保存的历史结果仍可读取。 [Interactive 变更](openspec/changes/interactive-main-reply/proposal.md)
- 宿主可给 interactive `followUp` 绑定可信 `submitter`，并为指定 MCP 工具配置按实际调用签发的提交者断言。 [提交者变更](openspec/changes/2026-11-19-tool-submitter/proposal.md)
- Python 在 Windows 延迟加载原生卷锁，派生索引使用二进制定位 I/O。原生 Windows 验收与权威大响应附件的目录同步仍待完成。 [Python Windows 变更](python/openspec/changes/windows-volume-storage/proposal.md)
- 三语言包统一为 `0.2.1`。`session-service`、`interactive-channel` 和 `tool-conversations` schema 升至 `0.2.0`。 [版本映射](README.md#版本与兼容性)

## 0.2.0 — workflow 同 key 在途唯一与通道期限声明（2026-11-19）

### 新增能力与行为修正

- **直接请求同 key 在途唯一**：在 workflow 的同一次 `advance` 调用内，若同一个稳定 key 的 `request()` 仍在执行，第二次同 key 调用会在配置解析、缓存查找与任何外部动作之前以 `invalid-workflow-call` 拒绝。在途直接请求集合独立于子调查集合，不阻塞 `save` 或 `finish`，避免并发重复调用同一稳定 key 造成双次模型采样与缓存静默覆盖（[2026-11-18-unique-direct-request-key](openspec/changes/archive/2026-11-18-unique-direct-request-key/proposal.md)）。
- **workflow 通道期限声明**：`WorkflowChannel` 支持声明可选的 `timeoutMs`（Rust 为 `timeout_ms`），校验规则与 generation、interactive、loop 一致。声明后，普通输入接纳与分支显式续行各自按接纳时刻计算并写入 `deadlineAt`；同一输入执行 `recover` 时沿用原期限而不刷新。会话配置面以通道声明值为上限开放 `limits.timeoutMs`（仅允许收紧，不允许放宽）；`timeoutMs` 与 loop 通道一致，不纳入 `implementationHash`（[2026-11-19-workflow-deadline-declaration](openspec/changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)）。
- **声明与检查点说明对齐**：统一三语言 `advance` 检查点说明（`state` 仅在 `initial` 写入，后续 `save` 追加到 `saved["n"]`），修正 Rust `ValidateOutput` 签名文档的参数顺序说明。

### 版本与共同 Schema

- 整体版本与 TypeScript、Python、Rust 包版本统一升至 `0.2.0`。
- `workflow-channel` 与 `session-configuration` 共同 schema 升至 `0.2.0`；其余 9 项共同 schema 维持 `0.1.0`。

### 兼容性与升级说明

- 未使用上述新增能力时，三语言行为与 `0.1.0` 保持一致。未声明 `timeoutMs` 的 workflow 输入记录不含 `deadlineAt`（缺失表示无期限），`0.1.0` 数据卷可直接冷打开。
- Rust 下游若以结构体字面量直接构造 `WorkflowChannel`，需补充 `timeout_ms: None`（或具体期限值）；通过 `define_workflow_channel` 构造函数声明的代码无需修改。

### 验证记录

- 三语言全量测试通过：TypeScript 2678 项、Python 1694 项（1822 subtests）、Rust 默认与全特性测试全部通过。
- 源码目录外 npm tarball、Python wheel（默认与 `[mcp]`）、Rust `.crate` 独立消费验证通过。

## 0.1.0 — 首个正式发布基线（2026-11-17）

### 交付范围

- TypeScript、Python、Rust 三套原生云端 Agent SDK，共同实现根 OpenSpec 定义的公开接口与执行语义。
- 四类通用 channel：单次 `generation`、`interactive` 多轮对话、`workflow` 检查点调查、`loop` 固定间隔调度。
- 持久接纳、按 `requestId` 幂等返回、三态授权、停止优先、显式 `recover`、请求冻结与进程级数据卷独占锁。
- 本机与可选 MCP 工具注册、原始结果与有界模型投影分离、不可变附件分片读取、普通工具批次有界并发（`maxConcurrentTools`）。
- workflow 必备 `end` 工具、漏调 `end` 的原预算内纠正、已提交工具事实分页读取。
- 受监督的子调查委派：并行创建、`observe(wait=true)` 无采样等待、`ask` 闭合快照问答、`send` 线索投递、局部取消与代数上限控制。
- `interactive` 与 `workflow` 同文件分支时间线、安全截点、`rewind` 分支重选、固定分支历史与显式 `continueWorkflow`。
- 已闭合历史范围的阻塞摘要压缩、`steer` 同轮补充、`interruptAndSend` 原子打断发送。
- 会话配置选项、skills 目录选择、输入树共享执行预算、实现绑定检查与 `interactive` 空闲显式 `rebind`。
- 会话元数据、会话列表、静止删除，以及消息、用量、活动、工具事实、工具值、上下文预算、完整模型响应的固定范围只读查询与 `watch` 异步观察流。

### 版本与共同 Schema

- 整体版本与 TypeScript、Python、Rust 包版本均为 `0.1.0`。
- 11 项共同 schema（`session-service`、`session-configuration`、`generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation`）均为 `0.1.0`。
- 各语言内部 JSONL 格式与内存投影不属于跨语言公共契约，不承诺跨语言互开同一数据卷。

### 边界与已知限制

- SDK 仅交付进程内编程接口；对外 HTTP/SSE 路由、身份认证、部署编排与业务前端由宿主应用实现。
- 主动或提前后台压缩、权限模型分类、按需 `load_skill` 工具、额外内置模型协议、通用 hook、跨会话报告与反馈改进闭环（Feedback）尚未纳入核心包交付范围。
- 许可证为 Proprietary / All rights reserved，仅用于私有 registry 或书面授权交付。
