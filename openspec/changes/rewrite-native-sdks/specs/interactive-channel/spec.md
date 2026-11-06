## ADDED Requirements

### Requirement: steer 在主 step 边界纳入

interactive SHALL 支持外部 steer：输入不绑定目标 turn，在当前主 conversation 有开放 turn 时作为未绑定的 next-step 投递持久接纳，不中止当前模型、工具批或 child。没有开放主 turn 时按普通 next-turn 输入接纳。新 steer 与 followUp 共用原 requestId 幂等、当前读取权、branch 绑定、队列容量和接纳期限；其他 kind SHALL 拒绝 steer。未纳入的 next-step 输入占用 queued 容量。

服务 SHALL 在主 step 的完整工具配对之后、下一模型冻结之前，以及最终候选提交前，按接纳顺序同批纳入全部有效 steer：绑定当前活动主 turn、追加用户消息、标记已纳入。该提交 SHALL NOT 新建 turn 或重置原模型/工具额度；同一 turn 的已纳入输入共享该 turn 的最终结果。纳入后 turn 的期限只可收紧至已纳入输入原期限的最早值。已过期输入同批 discarded/deadline，不写消息、不使仍有效的 turn 失败。

最终候选不能越过有效 steer 完成；先完成原工具回执再纳入新用户消息，继续原 turn 请求模型。当前持久停止、closing、失效 turn 或已到原期限优先。未纳入的 steer 在失败/取消终态同批退化为 next-turn，保持原接纳序、branch 和期限，不受 queue=discard 丢弃；已纳入 steer 随原 turn 收尾。冷开不派发或纳入，显式恢复从原持久记录判定，不重复消息或外部动作。

#### Scenario: 模型采样中接纳 steer
- **WHEN** 主 turn 的模型仍在执行时接纳一个 steer
- **THEN** 接纳不取消该模型，旧完成候选不能结束 turn；在安全边界将 steer 纳入原 turn，下一请求包含其用户消息，原输入与 steer 取得同一 turn 结果

#### Scenario: 工具批中接纳多个 steer
- **WHEN** 同一主 turn 的普通工具批尚未配对时按序接纳多个 steer
- **THEN** 工具批沿原并发和停止合同收尾，全部原回执先配齐，再一次按接纳序纳入 steer；不重排回执、不重置工具额度

#### Scenario: 未纳入前取消与恢复
- **WHEN** steer 尚为 next-step 时主 turn 被取消，随后进程中断并显式恢复
- **THEN** 取消与 next-step 退化为 next-turn 在同一提交内，原 turn 不收到该消息；恢复只沿原 FIFO 和期限启动下一有效输入

#### Scenario: claim 提交被拒绝
- **WHEN** 真实持久层拒绝 steer 绑定与消息的同批写入
- **THEN** 输入保持未纳入、历史不新增部分用户消息，不发布共享结果或第二执行者；恢复按原持久事实处理
