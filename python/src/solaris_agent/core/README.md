# core:执行能力与单一提交边界

## 用途:

SDK 的执行组合层:组装各执行组件并驱动 session 的主工作。

## 架构位置与职责边界:

- execution 组合四类执行策略,conversation 推进具体 turn,model 管请求尝试,tool 管外部动作和配对,context 生成模型上下文,surface 生成 SDK 只读视图;消费 definitions 公开合同,经 llm 做出向调用。
  - records 是已提交事实的语义层,storage 管物理追加,session 在原资格和停止顺序上采用变更。
  - 职责详情见 [arch_example/core](../../../../arch_example/core/README.md)。

## S4：

- records解释固定版本的闭合step，context选区与投影，execution为interactive主轮及workflow/loop调查执行阻塞摘要；原始消息和冻结请求保全，History复核原prepared来源，ask按原提交上界还原。
  - 关闭、原期限和当前read/execute在采用前复核，摘要重试使用两个独立attempt身份。
  - 实现及边界见[execution](execution/README.md)和[包说明](../../../README.md)。

## 当前功能(F1-F8、F10-1、F11-1):

- context 组装 generation/interactive 消息(围栏前缀+声明指令;interactive 投影冻结由 session History 准备的固定分支模型上下文),
  - 并提供 F10-1 压缩纯规则层(`context/compaction.py`:§8.5 预算算术、闭合选区选择、摘要输入与引用、采用校验、compaction 记录与重放校验;触发/采样/提交归 F10-2),
  - model 冻结 request(采样上限取模型上限的较小值)、做派发前最小上下文预算判定并执行单 attempt(发送前登记 pending attempt,等待可由输入绝对期限有界,取消不被吞掉),
  - execution 提供 generation/interactive/workflow/loop 四类执行策略(interactive 主 turn 推进:组装→
  - 期限/预算检查→
  - 单 attempt→
  - 校验→
  - 终态+assistant 消息落盘→
  - 自动启动下一排队输入;workflow 检查点阶段循环与隔离调查;loop 每轮即一次 workflow 输入,调度推进与轮次终态同批),
  - tool 管 ToolCall 到可审计回执的完整链路(选择/批次/授权/派发/证据/投影/配对,interactive 主 turn、workflow/loop 调查与委派 child 共用),
  - conversation 提供主 conversation/turn/消息记录构造、物理历史读取与委派关系层(delegation,受监督子对话/等待/同树通信),
  - session 侧队列、调度与提交边界见 [session](../session/README.md);
  - surface 提供 session/submission 只读投影、
  - loop 调度段与 interactive 公开消息分页(含 cancelled/blocked/discarded,回放记录形状不完整按 corrupt-session;F11-1 另交付 activity/facts/usage 快照投影与 `views.history_page` 的 records 快照分页入口,授权仍在 session 层);
  - prompts 携带 L0 文本资产与 compaction 摘要模板。
  - 未实现:压缩恢复续做(F10-2b)。
  - 上下文组装在 [context/messages.py](context/messages.py);`assembly` 分层经评审判定不立项。
  - 观察已落地:surface 的 activity/facts/usage 投影，以及 session 的 watch（活动、工具 metadata、input 消息与真实 preview delta/partials）；`history_page` 仍不进 surface 包入口。
  - 分支解析/当前 read 来源授权归 [session History](../session/history.py),context 负责同快照采用的单摘要投影;全物理完整性与分配身份仍归 conversation。

## 文件与目录

- `__init__.py`:包入口,暂无聚合导出。
- [`context/`](context/README.md):按冻结历史准备模型输入(generation/interactive 组装、前缀文本与压缩纯规则层)。
- [`prompts/`](prompts/README.md):上下文组装的文本资产(L0 foundation 资产)。
- [`model/`](model/README.md):模型请求生命周期(request 冻结+单 attempt)。
- [`execution/`](execution/README.md):执行编排与四类策略(generation、interactive、workflow、loop 已实现)。
- [`tool/`](tool/README.md):ToolCall 到可审计回执(批次/授权/证据/投影/配对,共享链路)。
- [`conversation/`](conversation/README.md):主 conversation、物理消息历史、turn 记录与委派关系层([delegation/](conversation/delegation/README.md):受监督子对话、等待环与同树通信,F7)。
- [`surface/`](surface/README.md):已提交事实的只读视图(投影+消息分页)。

## 共同合同:

- [根 openspec](../../../../openspec/) ·
  - [session-service](../../../../openspec/specs/session-service/spec.md) ·
  - [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)
