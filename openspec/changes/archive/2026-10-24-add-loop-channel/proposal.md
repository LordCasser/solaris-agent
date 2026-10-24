## Why

现有 generation、workflow、interactive 均不能表达按固定间隔长期重复的无人值守工作。用进程内定时器重复提交会遗漏重启、重叠执行及取消边界；把它放进一个长期对话又会不断累积上下文。

用户要求增加 loop，并确认每轮独立上下文。需求为 [L-01 至 L-05](../../../../docs/prd/loop.md)，优先级 P2，前置为已验收的 add-tool-workflows。用户已确认在对抗性审查后实施；本 change 只交付调度与恢复骨架。

## What Changes

- 增加 loop channel 定义：固定间隔触发有限 workflow，沿用普通模型、工具和检查点接口。
- 一个 session 保存调度；每轮使用独立 submission 和流程记录，按需创建 conversation，不新增执行实体。
- 明确首次启动、时间点去重、串行执行、漏期跳过、当前授权、停止及进程恢复。
- 扩展现有 session/input 视图，不增加调度 CRUD、专用长连接或任务队列。

不实现 cron、补跑、并行轮次或自动热更新。金融信息抓取及归档的业务合同仍待 D-07；不将示例作为生产业务规格。

## Capabilities

### New Capabilities

- `loop-channel`: 固定间隔调度、独立上下文、持久接纳、每轮进度及恢复。

### Modified Capabilities

- `session-service`: loop 的服务生成输入也适用原去重、读取和取消边界；loop 取消须覆盖未来触发，进程关闭保留调度。

## Impact

实现涉及 channel 判别联合与 SDK、session 记录和恢复、定时唤醒、现有 HTTP 视图及测试。继续使用标准库定时器、单写者 JSONL 和现有 workflow 执行模块，不增加运行时依赖。

原三类 channel 的业务合同保持不变。验收证据和未确认业务范围见 tasks 与开发记录。
