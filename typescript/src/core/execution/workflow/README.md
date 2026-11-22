# `core/execution/workflow/` — 程序受控的分阶段工作流策略

`workflow/` 实现由宿主 `initial` 与 `advance(checkpoint, context)` 回调驱动的分阶段工作流执行器：向宿主暴露类型安全的 `WorkflowContext` 句柄，支持按稳定 `key` 发起无工具直接模型请求（`ctx.request`）、创建带独立工具循环与必备 `end` 工具的阶段调查子对话（`ctx.investigate`）、只读查询已提交工具事实（`ctx.toolFacts`/`ctx.readToolValue`），并通过 `ctx.save` 或 `ctx.finish` 原子推进阶段检查点。

## 架构位置与职责边界

本子模块位于 [execution/](../README.md) 下，通过 [`WorkflowPort`](port.ts) 结构化端口与 [session/workflow.ts](../../../session/workflow.ts) 交互：

- **检查点即唯一恢复锚点**：宿主 `advance` 回调在每次进程恢复或阶段推进时从最新已提交的 `checkpoint` 重新进入。已落盘的稳定 `key` 直接请求与已完成调查在重入时直接从检查点返回缓存结果，不重复调用模型或重跑外部工具。
- **同阶段多调查并行与单队列合并**：宿主可在一次 `advance` 中并发发起多个不同稳定 `key` 的 `investigate` 或 `request`（如 `await Promise.all([ctx.investigate("a", ...), ctx.investigate("b", ...)])`）。每个调用在各自的上下文中独立推进，提交时从最新检查点仅合并自身 `key` 的状态；而在同一 `advance` 调用周期内，对同一个 `key` 并发发起第二个在途 `request` 或 `investigate` 会被立即以 `invalid-workflow-call` 拒绝。
- **模型派发绑定**：直接请求与调查轮次均按接纳输入的完整模型 key 冻结 Provider 和目录项的指纹。`WorkflowPort` 为派发检查该 key 的当前执行权，并为冻结绑定中的 Provider 解析凭证。缓存采用与通用执行门仍由原调用生命周期管理。
- **调用期资格撤销（Invocation Revocation）**：每次 `advance` 执行拥有独立的 `WorkflowInvocation` 生命周期。一旦当前 `advance` 返回、抛错、超时或会话被取消/关闭，该 `WorkflowContext` 句柄立即失效，禁止滞留的异步回调在阶段结束后越界调用 `save`、`finish` 或写入缓存。

## 核心能力

1. **稳定 Key 无工具直接请求（`request.ts`）**：
   - `ctx.request(key, configurationKey, material?)` 使用命名配置组装 `[system, user]` 无工具请求并校验窗口预算；采样成功后将文本与 `responseRef` 写入检查点 `requests[key]` 并绑定当前 `inputRef`。
   - 同一 `invocation` 内通过内存 `inFlightRequests` 集合强制同 `key` 在途唯一；重入已完成的同 `key` 请求时直接返回缓存文本（在 `rewind` 续行分支上会先复核原请求的模型与材料读取权限）。
2. **隔离阶段调查与遗漏 `end` 自动纠正（`investigation.ts`、`round.ts`）**：
   - `ctx.investigate(key, configurationKey, material?, deadlineAt?)` 创建独立的调查对话（记录键 `conversation:investigation:<scope>:<key>`），自动注入必备本机 `end` 工具（按配置声明的 `end` JSON Schema 校验参数）及可选的受监督委派工具（作为委派树的第 0 代根）。
   - 调查对话运行“模型请求 ⇄ 工具批次”循环（支持闭合步阻塞压缩与按 `maxConcurrentTools` 分组并发执行工具）。
   - **遗漏 `end` 纠正**：当模型未发起任何工具调用便以普通文本停止（`stop`），但尚未调用 `end` 工具提交结构化结论时，运行时在剩余截止时间与模型调用配额内自动追加一条系统纠正消息，要求模型调用 `end` 提交最终结论，直至模型成功调用 `end`（等待所有子对话收尾后原子写入检查点 `investigations[key]`）或耗尽配额以 `missing-end-tool` 失败。
3. **阶段推进与完成门（`context.ts`、`run.ts`）**：
   - 调用 `ctx.save(nextState)` 或 `ctx.finish(candidate)` 时，强制校验当前 `invocation` 下不存在仍在运行中的未收尾调查；`save` 同批求值可选的宿主同步 `progress(checkpoint)` 投影并递增 `revision`，促使 `runWorkflow` 进入下一轮 `advance`；`finish` 则调用通道 `readOutput(candidate, state)` 校验并提交整单 `completed` 终态。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [port.ts](port.ts) | 定义 `WorkflowPort` 接口：封装 `workflow` 执行器所需的检查点读写、请求与 `attempt` 持久化、授权、凭证解析与工具跟踪能力 |
| [invocation.ts](invocation.ts) | 实现 `invocationPort`：为单次 `advance` 执行绑定固定的 `requestId`、截止时间与取消信号，并在撤销后拦截迟到写入 |
| [context.ts](context.ts) | 定义公开 `WorkflowContext` 接口并实现 `WorkflowInvocation` 类：管理同 `key` 在途互斥、`request`、`investigate`、`toolFacts`、`readToolValue`、`save`、`finish` 与子任务收尾排空（`drain`）。重读已保存的 `search_tools`/`search_skills`/`load_skill` 回执时复核该调用冻结的交付来源，普通调用同步合并冻结的已披露 `skill:` 来源 |
| [request.ts](request.ts) | 实现 `sampleDirect`：处理 `ctx.request` 的缓存与已裁决失败重放、来源权限复核、出向预算冻结与单次无工具模型派发 |
| [investigation.ts](investigation.ts) | 实现阶段调查对话的初始化、恢复、工具链装配（含 `end`、同树显式附件交接的归属预检与委派协调工具）以及 `completeEnd` 原子候选提交 |
| [round.ts](round.ts) | 实现调查对话单轮迭代 `sampleRound`：负责调查历史及出向估值冻结、阻塞上下文压缩、模型派发以及模型未调用 `end` 时的自动纠正反馈组装。已采用范围上的后续轮次保留原业务工具，并补上冻结声明中的系统 `recall`。延迟候选只在本调查 turn 的下一次普通 answer 试放，派发面来自该请求的冻结表 |
| [run.ts](run.ts) | 实现 `runWorkflow` 主驱动循环：按检查点 `revision` 循环调用宿主 `advance`，协调恢复续行与异常/取消/超时收尾 |
