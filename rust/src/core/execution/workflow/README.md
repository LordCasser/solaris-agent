# `core/execution/workflow/` — 程序受控的分阶段工作流策略

`workflow/` 实现由宿主 `initial` 与 `advance(checkpoint, context)` 回调驱动的分阶段工作流执行器：向宿主暴露类型安全的 `WorkflowContext` 句柄，支持按稳定 `key` 发起无工具直接模型请求（`context.request`）、创建带独立工具循环与必备 `end` 工具的阶段调查子对话（`context.investigate`）、只读查询已提交工具事实（`context.tool_facts`/`context.read_tool_value`），并通过 `context.save` 或 `context.finish` 原子推进阶段检查点。

## 架构位置与职责边界

本子模块的父模块声明位于 [../workflow.rs](../workflow.rs)。本模块位于 [execution/](../README.md) 下，与 [session/workflow.rs](../../../session/workflow.rs) 配合维护工作流状态机：

- **检查点即唯一恢复锚点**：每次阶段推进或进程显式 `recover` 均从最新已提交的 `checkpoint` 进入 `advance`。已完成并落盘的稳定 `key` 直接请求与阶段调查在重入时直接从检查点返回缓存结果（在核对原历史/材料当前读取权后交付），不重复调用模型或重跑外部工具。
- **同阶段多调查并行与同 Key 在途互斥**：`WorkflowContext` 支持通过 `.clone()` 与 `tokio::join!` 在单次 `advance` 内并发等待多个不同稳定 `key` 的 `investigate` 或 `request`，每个调用在独立上下文与配额下运行，提交时按自身 `key` 串行合并进最新检查点；而在同一 `advance` 调用期内对同一个 `key` 并发发起第二个在途 `request` 或 `investigate` 会被立即以 `invalid-workflow-call` 拒绝。
- **调用期资格守卫（`invocation.rs`）**：每次 `advance` 绑定独立的 `Arc<Invocation>`（实现 `Qualification` trait）。当 `advance` 返回、报错、超时或会话被取消/关闭时，该调用期立即关闭并通过 `watch` 通道撤销所有关联的在途等待，且在 `save`/`finish` 前强制核验无未收尾的在途调查。

## 核心能力

1. **稳定 Key 无工具直接请求（`context.rs`）**：
   - `WorkflowContext::request(key, configuration, material)` 使用命名配置及该输入留下的模型选择发起单次无工具请求。直接请求和调查都使用选中模型的 Provider 与目录项。直接采样成功后将文本、权威 `responseRef` 与当前 `inputRef` 同批写入检查点 `requests[key]`。
2. **隔离阶段调查、遗漏 `end` 纠正与受监督委派（`investigation.rs`）**：
   - `WorkflowContext::investigate(key, configuration, material, deadline_at)` 创建独立的单轮调查对话（记录键 `conversation:investigation:<scope>:<key>`），自动注入必备本机 `end` 工具（按配置的 `end` Schema 校验）及可选的四个委派协调工具（作为同会话委派树的第 0 代父级）。
   - 若模型未调用任何工具便以普通文本停止，但尚未调用 `end` 工具，运行时在剩余截止时间与模型调用额度内自动将助手文本与系统纠正提示同批入史，要求模型补调 `end` 提交结构化候选。
   - 当模型调用 `end` 且参数通过校验后，先消费收件箱消息并等待本调查创建的全部子对话收尾（`ready_to_finish`），随后在检查点条目仍为 `active` 时原子写入候选结果。
3. **阶段保存与整单完成门（`context.rs`、`run.rs`）**：
   - `save(next_state)` 在锁外求值可选的同步 `progress(checkpoint)` 投影后，在 `Invocation → SessionState` 锁序下校验版本并提交 `workflow-checkpoint` 安全点；`finish(candidate)` 则经通道 `read_output` 校验后原子提交整单完成终态。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../workflow.rs](../workflow.rs) | 父模块声明，连接 `context`、`investigation`、`invocation` 与 `run`，导出 `WorkflowContext` 与 `run_workflow` |
| [invocation.rs](invocation.rs) | 实现 `Invocation`（实现 `Qualification` trait）：维护单次 `advance` 的调用期有效性、在途调查/直接请求 `key` 集合与撤销通知 |
| [context.rs](context.rs) | 实现公开句柄 `WorkflowContext`：提供 `request`、`investigate`、`tool_facts`、`read_tool_value`（重读 `search_tools` 回执时按调用记录上冻结的目录来源复核当前 `read` 权限）、`save` 与 `finish` 方法及阶段提交门校验 |
| [investigation.rs](investigation.rs) | 实现阶段调查对话的创建与恢复、工具批次与委派协调接线、遗漏 `end` 自动纠正循环以及候选结果原子提交；已采用压缩块的后续轮次补上系统 `recall`；当配置 `deferred_tools` 与有效普通工具交集非空时隐藏延迟工具 Schema、注入系统 `search_tools`、按本调查已提交候选试放准入延迟工具并冻结私有 `discoverableTools`/`admittedTools`，派发批次前按 `deferred_dispatch_face` 锁定当次冻结回答的派发表并绑定到 `Batch` |
| [run.rs](run.rs) | 实现 `run_workflow` 主循环：按检查点 `revision` 循环驱动宿主 `advance`、调用期撤销排空（`quiesce_input`）与停止/超时收尾 |
