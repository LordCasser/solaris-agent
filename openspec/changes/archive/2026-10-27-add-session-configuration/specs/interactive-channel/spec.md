## MODIFIED Requirements

### Requirement: 连续对话与有界队列

interactive SHALL 使用一个持续主 conversation，历史沿当前分支投影；在空闲时开始下一条有效输入，忙时将 followUp 排队，每次只启动队首一项，不自动合并队列或延长原期限。新输入 SHALL 绑定当前 branchId，后续 turn 使用该输入接纳时锁定的配置及该分支的已提交历史（受限默认选择见 [session-configuration](../../../../../specs/session-configuration/spec.md)），并重新检查材料发送权限；不得只展示历史却将每轮作为无历史的单次生成。没有有效输入时不自行启动业务 turn。rewind 后不继承原队列或截点之后的输入。

主 conversation 可按 [conversation-delegation](../../../../../specs/conversation-delegation/spec.md) 委派并行子项；该能力不改变主输入 FIFO。子项正文及 delta 不进入主公开流；进入主历史的内部 send 消息 SHALL 带 `senderConversationId` 和来源说明，不冒充外部用户输入。当前主 turn 完成前必须收尾其子项，旧 turn 的 child 不成为下一输入的可控对象。

历史 SHALL 从该分支可达的已纳入输入、已提交对话消息及材料投影，包含工具调用及配对回执；不得把 transcript 中的候选回答、原始证据检查点或 attempt 记录直接当作对话消息。公开历史可按读取权限排除整项正文，不代表模型上下文也可删去无权材料继续执行；后者按共享授权与恢复合同处理。

#### Scenario: 工作中收到第二条输入
- **WHEN** 当前 turn 正在执行且队列能力开启、容量允许，followUp 绑定当前分支
- **THEN** 第二条输入持久接纳为 queued，当前 turn 不被中断或改写；前一 turn 成功收尾后才开始处理它

#### Scenario: 重启后在原对话继续提问
- **WHEN** 前一 turn 已保存回答并收尾，服务重启后接纳后续输入，原实现、当前材料权限及预算均满足
- **THEN** 新 turn 仍属于原主 conversation 的当前分支，实际模型请求按路径顺序包含前轮输入、持久回答及工具历史；未纳入输入和旧 partial 不进入上下文，不重做前轮调用

#### Scenario: 回答结束后没有后续输入
- **WHEN** 当前 turn 成功收尾且没有有效排队输入
- **THEN** session 保留可继续提问的状态，但不自行产生新输入或模型请求；查询或重连也不启动下一轮

#### Scenario: 恢复时历史来源已失权
- **WHEN** 恢复尚未派发的 turn 时，原上下文中的必需来源已不可读，且没有应先处理的停止或到期
- **THEN** 服务保持 blocked，不发送原正文、不删去该来源后继续，也不重做前轮取证

#### Scenario: rewind 后接纳新问题
- **WHEN** 从先前 turn 边界建立新分支，调用方以新 requestId 及当前 branchId 提问
- **THEN** 新 turn 只继承该截点内历史，旧后缀及 discarded 输入不自动出现为待办；旧问题与原回答仍可按原 ID 查询
