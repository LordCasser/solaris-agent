# `core/execution/workflow/` — 程序受控的分阶段工作流策略

`workflow/` 实现由宿主 `initial` 与 `advance(checkpoint, ctx)` 回调驱动的分阶段工作流执行器：向宿主暴露 `WorkflowContext` 句柄，支持按稳定 `key` 发起无工具直接模型请求（`ctx.request`）、创建带独立工具循环与必备 `end` 工具的阶段调查子对话（`ctx.investigate`）、只读查询已提交工具事实（`ctx.tool_facts`/`ctx.read_tool_value`），并通过 `ctx.save` 或 `ctx.finish` 原子推进阶段检查点。

## 架构位置与职责边界

本子包位于 [execution/](../README.md) 下，与 [session/workflow.py](../../../session/workflow.py) 配合维护工作流状态机：

- **检查点即唯一恢复锚点**：每次阶段推进或进程显式 `recover` 均以最新已提交 `checkpoint` 的净副本（经 `records.callback_view` 剥离内部进度字段）进入 `advance`（支持同步函数或协程）。已完成并落盘的稳定 `key` 直接请求与阶段调查在重入时直接从检查点返回缓存结果（在核对原历史/材料当前读取权后交付），不重复调用模型或重跑外部工具。
- **同阶段多调查并行与同 Key 在途互斥**：宿主可在单次 `advance` 内通过 `asyncio.gather` 并发等待多个不同稳定 `key` 的 `investigate` 或 `request`，每个调用在独立上下文与配额下运行，提交时按自身 `key` 合并进最新检查点；而在同一 `advance` 调用期内对同一个 `key` 并发发起第二个在途 `request` 或 `investigate` 会被立即以 `invalid-workflow-call` 拒绝。
- **调用期资格撤销（Invocation Revocation）**：每次 `advance` 绑定独立的 `WorkflowContext` 调用期资格。当 `advance` 返回、抛错、超时或会话被取消/关闭时，该句柄立即撤销并有限回收在途任务，且在 `save`/`finish` 前强制核验无未收尾的在途调查。

## 核心能力

1. **稳定 Key 无工具直接请求（`context.py`）**：
   - `await ctx.request(key, configuration, material=None)` 使用命名配置发起单次无工具模型请求，采样成功后将文本、权威 `responseRef` 与当前 `inputRef` 同批写入检查点 `requests[key]`。
2. **隔离阶段调查、遗漏 `end` 纠正与受监督委派（`investigation.py`）**：
   - `await ctx.investigate(key, configuration, material=None, deadline_at=None)` 创建独立的单轮调查对话（记录键 `conversation:investigation:<scope>:<key>`），自动注入必备本机 `end` 工具（按配置的 `end` Schema 校验）及可选的四个委派协调工具（作为同会话委派树的第 0 代父级）。
   - 若模型未调用任何工具便以普通文本停止，但尚未调用 `end` 工具，运行时在剩余截止时间与模型调用额度内自动将助手文本与系统纠正提示同批入史，要求模型补调 `end` 提交结构化候选。
   - 当模型调用 `end` 且参数通过校验后，先消费收件箱消息并等待本调查创建的全部子对话收尾（`ready_to_finish`），随后在检查点条目仍为 `active` 时原子写入候选结果。
3. **阶段保存与整单完成门（`context.py`、`run.py`）**：
   - `await ctx.save(value)` 求值可选的同步 `progress(checkpoint)` 投影并提交 `workflow-checkpoint` 安全点；`await ctx.finish(output)` 则经通道 `read_output(output, state)` 校验后原子提交整单完成终态（若 `advance` 返回时既未 `save` 也未 `finish`，则以 `workflow-no-progress` 失败收尾）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `run_workflow` 与 `WorkflowContext` |
| [context.py](context.py) | 实现公开句柄 `WorkflowContext`：管理同 `key` 在途互斥、`request`、`investigate`、`tool_facts`、`read_tool_value`、`save`、`finish` 与调用期撤销门。重读已保存的 `search_tools`/`search_skills`/`load_skill` 回执时复核该调用冻结的交付来源，普通调用同步合并冻结的已披露 `skill:` 来源 |
| [investigation.py](investigation.py) | 实现 `Investigation` 阶段调查载体。负责调查对话初始化与恢复、工具批次与委派协调接线、遗漏 `end` 自动纠正循环以及候选结果原子提交。调用归属来自调查对话。采样前消费同树交接时，具体读权拒绝或不可确认沿调查所属输入的失败或阻塞路径处理 |
| [run.py](run.py) | 实现 `run_workflow` 主循环：按检查点 `revision` 循环驱动宿主 `advance`、异常/超时映射与调用期撤销回收 |
