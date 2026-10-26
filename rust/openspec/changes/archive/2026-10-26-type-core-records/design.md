# 模型 attempt 的类型与持久边界

## 记录闭环与不变量

| 记录 | 当前归属与状态 | 本次边界 |
|---|---|---|
| input | requestId 去重，acceptedAt/deadlineAt，stop 与 terminal；引用工作请求或 turn | 保持原 JSON、授权和停止检查 |
| request | requestRef、冻结 payload、owner/deadline；结果、替代关系及 summary 来源 | 保持原 JSON 与冻结校验 |
| attempt | requestRef/number 定位，recordedAt、累计 usage；已登记 → result 或 error | 采用具名工作类型 |
| conversation | 不可变 history 前缀、turn 当前请求与工具批次 | 保持原 JSON 与历史重建 |
| tool call | 所属 turn、执行次数、evidence/receipt 配对及 replay 策略 | 保持原 JSON 与未知结果恢复 |
| compaction | source/summary/闭合范围及原子 replacement | 保持原 JSON 与来源、采用资格检查 |

`Stored::sample` 同时被 generation、workflow、investigate 和 compact 使用。类型化 attempt 即可移除这个闭环的字符串终态分支，不要求复制整个 core 的动态模型。Atlas 局部 incoming 关系经源码复核；Atlas 不是编译验证。

## 单一事实与 serde

`Records` 仍是 `Arc<BTreeMap<String, Arc<Value>>>` 的不可变快照，作为通用 journal 的唯一权威账本。读单项时反序列化为 `Attempt`，修改完成后消耗该工作值并序列化进原 `Changes`。不新增持久 DTO、typed cache、第二索引或影子状态；原 session guard 继续控制资格、写入和发布。

`Attempt` 的 request_ref、number、recorded_at、usage、usage_final 均必需，显式 camelCase 映射保持现有字段。`Option<AttemptOutcome>` 的 `None` 表示已登记但结果未知；枚举的 `Result` 与 `Error { code, retryable, retry_at }` 互斥，flatten 后仍是原扁平 JSON。serde 对 optional flattened enum 的失败可能返回 None，因此读取边界明确拒绝“JSON 有 outcome 但枚举未解析”的情况，避免坏 tag 或缺少错误字段静默变成未终结。optional flatten 成功解析后仍可能把枚举字段留给后续扩展 map，因此读取时将已解析字段交给枚举唯一持有。code/retryable/retryAt 仅属于 Error；未终结或 Result 携带这些字段时拒绝该非法组合，防止旧字段反向覆盖新的 typed outcome。

usage 使用 JSON map，累计报告覆盖原键，不相加；input/output 缺失继续未知，未知计量键及顶层扩展原样保留。`usageFinal` 仍仅在事件声明完成且 input/output 均已知时成立。业务正文、模型事件和工具证据继续使用 `Value`。

## 验证与限制

静态旧 wire 形状 fixture 包括登记、部分 usage 和 retryable error 三个批次；它是受控 fixture，不冒充真实用户数据卷。测试同时验证 serde 往返的未知字段保留、必需字段/错误字段/非法 tag/互斥字段组合拒绝、key 一致性及坏候选不发布。生产集成测试验证同一次调用多次累计计量只更新一个 attempt、时间不重置和缺失 output 不补齐。

此前 core validator 未检查 attempt 的必需字段；本次将这类坏记录明确归为 corrupt-session，不扩展成所有记录的状态机重写。原恢复、冻结、权限未知、取消优先级、工具配对和摘要来源由全 feature 回归验证，受控测试不代表真实 provider/IAM 联调。
