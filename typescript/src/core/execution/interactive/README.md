# `core/execution/interactive/` — 交互主对话的 Turn 推进策略

`interactive/` 实现 `interactive` 通道主对话单轮（`Turn`）的完整推进循环：从固定历史快照组装并冻结模型请求、执行窗口预算检查与阻塞上下文压缩、发起模型采样、调度工具批次并在主步边界认领中途 `steer` 输入与内部 `send` 消息，直至无工具的助手正文完成本轮。

## 架构位置与职责边界

本子模块位于 [execution/](../README.md) 下，通过 `TurnContext` 结构化端口与 [session/interactive.ts](../../../session/interactive.ts) 协作：

- **本模块职责**：负责单个已启动 `Turn` 内部的“模型请求 ⇄ 工具批次”循环、主步安全边界钩子调用（`beforeRound` 与 `readyToFinish`）、完成条件校验以及压缩替换请求恢复续行（`resumeRound`）。
- **外部队列归属**：外部输入的幂等接纳、`followUp` FIFO 队列顺序、忙时 `interruptAndSend` 停止提交以及终态批次唤醒下一轮均由 `session/interactive.ts` 负责。

## 核心推进流程（`runTurn`）

在每次循环迭代中，`runTurn` 按以下确定顺序推进：

1. **主步前置边界（`beforeRound`）**：在冻结请求前调用会话钩子，续行尚未完成的 `observe(wait=true)` 挂起等待、消费收件箱中已获准的内部 `send` 消息，再按物理接纳顺序一起认领 `pending` 打断输入与有效 `steer`，依已纳入输入收紧 `deadlineAt`。已失效的 answer 退出派发后回到这一边界，使用原轮预算冻结下一次请求。冷恢复复用零 attempt 的冻结请求或已存的有序工具候选。
2. **上下文固定与请求冻结（`freeze`）**：一次性读取并授权当前历史快照与已采用压缩摘要；若紧邻的上一轮为已配齐回执的 `cancelled` 轮次，自动在两轮消息间隙投影一条不落盘的 `system` 停止说明；结合当前输入冻结的 `selection` 确定模型、采样参数、可见工具 Schema 与 `skill:<id>` 来源。直接工具保持本轮开始时的面；本 turn 已提交的延迟候选按命中序试放完整 schema，放不下或定义已变的只写入 `Deferred tools:` 说明。持久化 `answer` 请求记录。仅当该快照里的主输入已带可信 `submitter` 时，才检查同 turn 是否还有第二条已纳入外部输入；恰有这一条时，请求记下内部 `submitterInputId`。缺省输入不做全卷扫描，`submitterInputId`、可发现上限和准入指纹也不进入 provider 出向副本。
3. **预算检查、阻塞压缩与派发（`send`）**：按实际出向投影核算输入预算并在冻结请求中保留估值，若达到预算或远端返回 `context-overflow` 则调用共享 [compaction.ts](../compaction.ts) 执行一次闭合步阻塞摘要与替换；派发时按冻结的完整模型 key 核验 Provider 与目录项的绑定，检查该 key 的当前 `execute` 权限，解析所选 Provider 的凭证，再复核冻结历史和材料来源的 `read` 权限。
4. **响应分支处理**：
   - **纯文本响应**：校验未发生 `length` 截断后，调用 `readyToFinish`（消费新到达的内部消息、等待本轮创建的全部子对话收尾，并检查是否有新到达的 `steer` 输入需要继续下一轮采样）；若全部就绪且无新输入，则把该助手正文原样提交为最终助手消息与 `Turn` 完成终态。
   - **工具调用响应（`toolCalls`）**：若通道未启用工具则直接以 `unexpected-tool-call` 失败；否则将整批调用交由 [core/tool/batch.ts](../../tool/batch.ts) 按 `maxConcurrentTools` 执行。主轮工具面不含 `end`，模型自发的 `end` 按未启用工具配对后继续。普通工具或委派协调工具在全部配对回执落盘后进入下一轮迭代。调查与委派子对话仍以锁定的 `end` 完成。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turn.ts](turn.ts) | 定义 `TurnContext` 端口接口，实现 `runTurn` 主循环、请求冻结 `freeze`、带压缩兜底的派发 `send`、工具批次衔接 `runTools`、完成校验 `validatedOutput` 以及压缩替换请求恢复续行 `resumeRound`。已采用对话的冻结声明带系统 `recall` 时，本轮工具面补上该声明，无业务工具的对话也会因此获得工具链 |
| [submitter.ts](submitter.ts) | 从冻结历史快照解析主 turn 唯一可信提交者：缺省只读主输入；有身份时才拒绝同 turn 的多条已纳入外部输入 |
