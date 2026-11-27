# TypeScript 异步工具调度实验

## Why

现行共同合同规定固定分组、原序配对、整批闭合后再采样：组内调用可以重叠，空出的执行位要等整组完成才接下一组；同一批内也缺少表达局部先后顺序的字段。显式启用实验的 TypeScript `interactive` 主对话及其委派 child 需要一个 Turn 上的事件调度器：`maxConcurrentTools` 展开为固定编号的逻辑队列，模型用 `queue_id` 表达次序、用 `force_serial` 表达传输确认屏障，普通调用、排队、执行、配对与结果交付解耦，等待由 `background_task` 的零采样等候承担。

## What Changes

- 实验通道声明 `toolScheduling`（含 `serialTools`）与 `limits.maxConcurrentTools = N` 启用实验。`N` 固定 `1..N` 条逻辑队列，普通工具默认可与其他合格工具重叠；`serialTools` 按工具名收紧，child 继承通道策略与自身有效工具集的交集。通道策略纳入实现指纹与会话绑定，延迟发现的工具先经冻结请求准入。
- 向模型发布的工具 schema 末尾附加可选调度字段 `queue_id` 与 `force_serial`。`queue_id` 为 `1..N` 整数时直接入指定队（同批按声明序、跨批 FIFO）；省略时自动分派：有可用空队即选定最小编号并持久提交分配与派发标记，全忙则保持 `queued` 且队列号留空，任一队释放时以最早可运行的未分配调用配最先可用的队。`queue_id` 越界、非整数或与保留字段冲突只拒绝该项，外部调用次数为零。
- 声明、配对、执行、结果交付四件事分离。单写 Journal 原子接纳整批并预检额度、容量与配对大小；冻结下一次普通请求前按声明顺序为每个调用持久配对一次原回执，未完成项使用区别于终态的 `queued`／`running` 回执；普通任务从实际派发起有绝对寿命（原 `maxLifetimeMs`，否则 30 分钟，取其与有效 Turn 期限的较早者）；迟到结果按原 `callRef` 提交独立终态，经有界待交付 buffer 在后续请求交付，不产生第二条 `role:tool` 消息。
- 新增一次性传输确认事件，绑定 `(requestRef, attempt)`：TypeScript 内置 HTTP adapter 以收到成功 SSE 响应头为保守确认点。`force_serial` 调用 F 的最终结果随有效普通请求发送并取得传输确认后，才放行排在 F 之后的调用；确认前断线只重试原冻结请求。
- `background_task` 目标扩展至当前已获准的排队／运行普通任务，保留 `status`、`wait`、`cancel`、`detach`，增加有界 `list`。`wait` 接纳后挂起当前对话采样，挂起期间零新增模型请求。
- 长期服务在宿主 `background` 声明上显式标明 `kind: 'service'`：预留普通启动槽与 Session 资源名额，宿主就绪检查后提交启动结果，就绪事实在单写边界提交后才归还普通启动槽。建议仅显式服务拥有跨 Turn detach 资格。
- 未启用实验的会话按原合同执行；启用通道的普通最终回复与 `end` 仍须经完成门，Turn 拥有未收敛的排队／运行任务时零采样等其收敛，强制屏障先驱动必需的发送。

## Impact

本轮使用 TypeScript 原生 SDK 的 `interactive` 主对话及其委派 child 验证，涉及宿主声明、调度字段投影、队列调度、回执配对、传输确认、待交付 buffer、`background_task` 控制、服务声明与 Session 关停。实验作为候选共同变更留在本目录，不改已交付的共同 baseline 与 schema 版本映射；跨语言采纳根据 TypeScript 验收数据另行评估。本轮按已批准的 TypeScript 单语言 opt-in 范围验收。
