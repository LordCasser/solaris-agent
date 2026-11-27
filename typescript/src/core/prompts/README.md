# `core/prompts/` — 系统提示词文本资产

`core/prompts/` 存放随 `solaris-agent` TypeScript 包一起分发的内置系统提示词 Markdown 模板。将固定系统护栏与压缩指令作为纯文本数据维护，使提示词文案审校与运行时代码逻辑解耦。

## 架构位置与打包方式

- **读取入口**：本目录下的模板由 [core/context/messages.ts](../context/messages.ts)（`loadFence`、`loadGuard`）与 [core/context/compaction.ts](../context/compaction.ts)（`summaryInstructions`）在组装模型请求时通过文件系统读取，并写入冻结请求载荷中。调度档位模板由 [core/model/schedulingPrompt.ts](../model/schedulingPrompt.ts)（`schedulingGuidance`）读取并在进程内缓存原文，由 [core/model/scheduleProjection.ts](../model/scheduleProjection.ts) 装配进投影 `version: 5` 的静态系统前缀，供异步工具调度使用。
- **构建与分发**：由于 `.md` 文件不属于 TypeScript 编译输入，`package.json` 的 `build` 脚本在执行 `tsc` 后会将 `src/core/prompts` 完整复制到 `dist/src/core/prompts`，并由 [scripts/check-package.mjs](../../../scripts/check-package.mjs) 在打包检查中强制断言提示词文件存在于发布的 `.tgz` 归档内：一份通用的 `dist/src/core/prompts` 前缀断言，加上 `scheduling/base.md` 与 `scheduling/control.md` 的逐文件断言。

## 资产文件说明

| 文件路径 | 用途与消费方 |
|---|---|
| [foundation/baseline.md](foundation/baseline.md) | 无工具单次生成（`generation`）与 `workflow` 直接请求使用的基础系统护栏：要求模型严格区分系统指令与用户材料，按要求输出且不捏造事实 |
| [foundation/guard.md](foundation/guard.md) | 多轮对话（`interactive`）与调查子对话使用的材料隔离护栏：作为对话初始化 `message:0` 的私有系统前缀，防止工具回执、技能文本或跨对话消息覆盖系统权限边界 |
| [compaction/summary.md](compaction/summary.md) | 阻塞上下文压缩（`summary`）的专用系统指令，自动与手动压缩共用：规定摘要必须严格输出的五个固定章节标题及 `[ref:ID]` 证据引用格式；引用 ID 只能逐字取自请求体随材料下发的 `references` 列表（可引用集合由 [compaction.ts](../context/compaction.ts) 的 `summaryReferences` 给出），只出现在消息里的标识（如 `turnId`）与裸 ID/UUID 都不是有效引用，不得从消息正文照抄，宁可不引用 |
| [scheduling/base.md](scheduling/base.md) | 轻量异步档（`mode: 'overlap'`）的系统提示词：并发上限、同批声明独立调用、未完成调用的 `queued`/`running` ACK 含义，以及迟到结果经 `tool_scheduling_results` 自动交付。消费方为 [core/model/schedulingPrompt.ts](../model/schedulingPrompt.ts) 的 `schedulingGuidance`，由 [scheduleProjection.ts](../model/scheduleProjection.ts) 装配进投影 `version: 5`。预算 ≤80 tokens |
| [scheduling/control.md](scheduling/control.md) | 完整编排档（`mode: 'control'`）在 `base.md` 之后追加的补充提示词：仅说明 `queue_id` 顺序语义、`force_serial` 屏障语义与单次 `background_task` `wait` 的调用条件；任务的字段、类型与参数示例单点归属 [schedulingControl.ts](../tool/schedulingControl.ts) 的工具 schema，此处不得重复。消费方同上。预算 ≤180 tokens |

`scheduling/` 的两份资产使用 `{{limit}}` 占位符表示本对话的并发队列数，由 `schedulingGuidance` 在渲染时逐处替换为实际数字；原文按文件缓存一次，同一进程内每轮渲染的是同一份字节。两份资产分别以 80 与 180 tokens 为上限（按仓库 4 字节/token 的估算，即 320 与 720 字节），预算由 [test/scheduling-prompt.test.ts](../../../test/scheduling-prompt.test.ts) 以单数字替换后的 UTF-8 字节数断言。
