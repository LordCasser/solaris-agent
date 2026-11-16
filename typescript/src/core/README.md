# core：执行能力与单一提交边界

core 是 SDK 的执行组合层:把已提交记录变成模型请求,把模型返回和工具结果送回同一个提交边界,并向调用方投影只读视图。它不拥有持久事实——记录语义归 [records](../records/README.md),物理追加归 [storage](../storage/README.md),接纳、停止与恢复的资格判定归 [session](../session/README.md)。

## 架构位置与职责边界

在整体架构中 core 位于 [session](../session/README.md) 之下、
- [llm](../llm/README.md) 之上:[execution](execution/README.md) 选择并启动 session 的主工作,
- [conversation](conversation/README.md) 推进具体 turn,
- [model](model/README.md) 管请求与尝试,
- [tool](tool/README.md) 管外部动作与配对,
- [context](context/README.md) 派生模型上下文,
- [surface](surface/README.md) 派生调用方可见视图。
- 它消费 [definitions](../definitions/README.md) 的公开声明和宿主注入的能力,经 llm 出向调用模型,不自行定义 channel 或公开 API。
- 异步等待不持锁跨越远端 I/O,返回后必须复核原执行身份;
- 日志与观察事件不决定业务成功。

core 不反向导入 session:需要写入的能力以结构化端口传入(如 interactive turn 的 `TurnContext`),由 session 在调用点满足。

扩展阅读:[arch_example/core/README.md](../../../arch_example/core/README.md);共同合同:[multilanguage-sdk](../../../openspec/specs/multilanguage-sdk/spec.md)。

TypeScript 把 arch_example 中的 `core/context/prompts` 提到 `core/` 一级;
- `core/context/assembly` 分层经评审判定不立项,不搬迁。
- 对应关系见各子目录 README。
- `surface` 是三层模型中的用户侧视图口径(即 arch_example 的 `core/surface`),历史文档中的 `projection` 名称不再使用。

## 当前能力

generation 最小闭环所需子集已实现:
- context 组装(围栏资产 + 声明指令,含 assistant 工具调用与回执的历史投影),model 冻结 request(含工具 schema)并执行单 attempt,surface 提供 session/submission 只读投影,prompts 携带 L0 文本资产。
- F4 增加 interactive 的一份最小实现:conversation 的首建记录与物理历史、execution/interactive 的整条历史 turn 推进、context 的 guard 前缀与直线历史组装、surface 的 `discarded` 终态与 `messages` 分页投影。
- F5 增加 tool 模块族:批次执行(end 独占/串行)、证据(内联/artifact)、有界投影、call 记录与回执配对、注册表与系统工具,execution/interactive 的 turn 推进扩展为「模型请求 ⇄ 工具批次」循环。
- F6 增加 execution/workflow:宿主 `advance` 阶段推进、`WorkflowContext` 公开句柄、隔离调查(自有 conversation/turn/工具循环/锁定 end schema)与无工具直接请求,经 `WorkflowPort` 结构化端口写入,检查点即恢复锚。
- F7 增加 `conversation/delegation`:四个保留协调工具、受监督子 conversation(独立 id/turn/消息命名空间/锁定工具集)、原 ToolCall 上的阻塞等待与等待图环检测、ask/send、局部取消与显式恢复,经 `DelegationPort` 结构化端口写入;
- interactive 主 conversation 与声明 `delegation` 的 workflow 调查(第 0 代)共用同一套父子机制。
- `assembly` 分层经评审判定不立项;
- 上下文组装在 [context](context/README.md)。
- loop 策略、records 语义、预算接线与压缩触发/提交均已落地（[execution/loop](execution/loop/README.md)、[session/loop.ts](../session/loop.ts)、[records](../records/README.md)、[execution/compaction.ts](execution/compaction.ts)、[execution/treeQuota.ts](execution/treeQuota.ts)；
- endpoint `context-overflow` 与本地预算共用 [execution/dispatch.ts](execution/dispatch.ts) 的一次恢复）。
- generation 执行策略当前仍由 [session](../session/README.md) 层驱动。

## 文件

暂无代码文件(能力在下列子目录中)。

## 子目录

| 子目录 | 职责 | 状态 |
|---|---|---|
| [context](context/README.md) | 模型上下文投影与冻结请求 | 已实现 generation 与 interactive 消息组装(含工具消息)、压缩纯规则层 |
| [conversation](conversation/README.md) | 单个 conversation 的 turn 推进与受监督委派关系 | 已实现 interactive 主 conversation 记录(含工具调用/回执消息)与 F7 委派子模块 |
| [execution](execution/README.md) | 主驱动入口与四类执行策略 | 已实现 interactive、workflow（含隔离调查）与 loop；generation 仍由 session 驱动 |
| [model](model/README.md) | 模型请求、尝试与用量 | 已实现 request 冻结(含工具 schema 与输入已冻结 `selection` 的适配方)+ 单 attempt |
| [prompts](prompts/README.md) | 提示词文本资产 | 已拷入 L0 foundation 资产(baseline/guard) |
| [surface](surface/README.md) | 调用方只读视图 | 已实现最小投影 + interactive 消息页(含工具回执) |
| [tool](tool/README.md) | 工具调用、证据与回执 | F5 已实现 |

上一级:[TypeScript README](../../README.md) · 完整目标结构:[arch_example](../../../arch_example/DIRECTORY.md)
