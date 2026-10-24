## Context

loop 的需求、时间语义及 SDK 以 [L-01 至 L-05](../../../../docs/prd/loop.md) 和[第 3.5 节](../../../../docs/design/service/03-channels.md#35-固定间隔-loop)为准。既有 workflow 每个 session 只有一条业务输入；本增量只让 loop 在同一 session 中先后创建独立流程，不改变 workflow channel 的单次合同。

## Goals / Non-Goals

提供固定节拍、每轮独立上下文、持久恢复和可停止的长期服务。沿用现有流程、采样和工具的执行路径，不复制运行时。

不建设通用 scheduler、cron、补跑队列或轮次类；不增加数据库、分布式租约和多版本宿主。本次只实现服务骨架，不启动实际采集。金融工具和归档合同尚未确认。

## Decisions

1. `defineLoopChannel` 接受 workflow 的普通字段及 `intervalMs`，不嵌套另一份 channel。`execute.advance` 的上下文增加只读 `scheduledAt`，其他 request/investigate/save/finish 接口不变。每轮使用独立 workflow 检查点，重复使用流程内稳定 key 不会命中前一轮结果。
2. 首次外部提交即第一轮的 submission，同时固定调度起点及输入模板。后续由服务生成新的 submission/requestId，保存可信定时来源和 scheduledAt；不伪装成用户再次输入，不重新 parseInput。每轮接纳以原 scheduledAt 去重，和初始化、活动引用、下一时间点同批提交。
3. 调度只保存固定起点、下一时间点、活动 submission 引用及停止/阻塞事实。等待不占模型/工具许可。标准库定时器只提醒，提交前重新检查时间、当前轮收尾、授权及停止；不用 setInterval 回调直接调用模型或业务代码。
4. 调度与各轮记录共用 session JSONL 和 commitSeq。普通 workflow 仍使用 session 级 input/workflow 键；loop 将每轮记录放在 `l:<submissionId>:` 前缀下，执行时只向现有流程代码提供该轮记录。顶层 `loop` 保存调度位置，接纳与终态均由同一个 Journal 提交，不把其他 channel 改造成循环。工具/child 仍归所属流程输入或 callRef。
5. 普通单轮失败收尾后继续后续时间点。权限不明、撤权或实现不可用阻止未来触发；恢复由宿主显式检查，已结束轮不复活。取消持久停止整个 loop，关闭仅停止本地活动。各轮权限、期限和结果提交采用原停止顺序。
6. 第一轮及后续输入都使用现有查询、分页和单输入 SSE。session.loop 只投影调度事实；不为永久服务设置一次永远不返回的 wait 或 SSE。读取不会促成下一轮。

## Failure and Recovery

已接纳轮沿原期限、预算、工具回执和阶段继续；无活动轮则等待恢复时之后的下一个固定时间点。漏掉的时间点不形成输入记录。创建轮与取消、终态与下一时间点的并发均由同一个提交队列决定，内存回调必须核对原位置，不能采用另一轮的结果。

首次提交响应丢失按原 requestId 查询，后续触发响应不存在外部重试语义。写入结果不明时停止该 session 派发，重新打开日志核对；不再创建一个替代轮。恢复依赖缺失时仍可授权查询和通用取消，不需执行旧 initial/advance 才能收尾。

无限期调度不等于无限制资源使用。每轮仍受全局并发和有限预算限制；记录继续追加，历史不自动删除或压缩。本增量须验证后续轮的模型输入不累积旧历史，但不承诺无限存储容量或任意长日志的恒定恢复耗时。日志保留与分段性能后续依据实测处理，不在此增量预建归档系统。

## Validation

以 tasks 中的故障场景为验收入口。可控时钟验证节拍，真实临时 JSONL 和子进程中断验证恢复。受控工具证明接纳、证据及归档回执的顺序，不以 mock 的成功响应证明真实金融来源或业务归档已接通。
