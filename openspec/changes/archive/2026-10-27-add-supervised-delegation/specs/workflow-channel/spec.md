## MODIFIED Requirements

### Requirement: 程序控制的单次流程

workflow SHALL 每个分支只接纳一次外部输入，由程序决定阶段推进；仅调查需要时创建 conversation，不创建主 conversation，不接纳中途用户输入。初始分支接纳业务正文；通过 timeline-branches 建立的新分支只允许显式接纳引用原输入与安全点的续行，使用全新 requestId 和 submission。requestId 仍在整个 session 内去重。

程序直接创建的调查可作为父 conversation，使用 [conversation-delegation](../../../../../specs/conversation-delegation/spec.md) 的创建、观测、取消及 ask/send 协调多个并行子项。workflow 的单个活动调查及程序检查点不变；父调查只有在后代收尾并完成候选校验后才可交付流程。

#### Scenario: 工作流执行中追加输入
- **WHEN** 调用方对已接纳业务输入的同一分支提交不同的新 requestId
- **THEN** 服务拒绝该输入，不将其解释为后续 turn 或新增阶段；原 ID 重试仍按共享幂等规则返回原视图

#### Scenario: 分支续行不复活原结果
- **WHEN** 原 workflow 已收尾，调用方 rewind 后显式接纳新分支的续行
- **THEN** 新 submission 从所选检查点推进，原 submission 的成功、失败或取消状态保持不变；不重新调用 initial 或重写原输入
