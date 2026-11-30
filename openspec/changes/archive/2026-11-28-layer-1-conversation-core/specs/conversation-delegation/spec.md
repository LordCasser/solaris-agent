## MODIFIED Requirements

### Requirement: 内建生命周期与通信工具
SDK SHALL 将跨 `Conversation` 编排能力拆分为职责正交的五个内置运行时工具：`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send` 与 `conversation_cancel`（取代单一多态动作包装），并根据当前 `Conversation` 的委派与通信配置同源挂载对应工具 Schema 与 Layer 4a 系统提示词。

#### Scenario: 仅开启观测与通信而不允许继续派生的叶节点对话
- **WHEN** 处于最大深度的叶节点对话允许跨对话通信但 `remainingDepth = 0`
- **THEN** 请求中不挂载 `conversation_spawn`，但可按配置正常挂载并使用被允许的观测与通信工具

### Requirement: 稳定创建与并发上限
调用 `conversation_spawn` SHALL 在 `ConversationRegistry` 中分配稳定的 `conversationId`，显式绑定目标 `Profile` 与 `retention: 'persistent' | 'ephemeral'`，并校验父对话当前处于非 `'closed'` 状态的直接子对话数严格小于 `maxActiveChildren`。当已有子对话完成交付转入 `'closed'` 时，其占用的并发槽位 SHALL 立即释放。

#### Scenario: 幂等恢复与槽位动态周转
- **WHEN** 父对话在 `maxActiveChildren = 1` 下派生 `ephemeral` 子对话 `C1`，待 `C1` 收敛为 `'closed'` 后再次派生 `C2`
- **THEN** `C2` 创建成功并获得独立 `conversation:<C2>` 记录，两者历史互不覆盖

### Requirement: 代数双重边界
根 `Conversation` 的拓扑深度 `depth` SHALL 固定为 `0`，由父对话派生的子对话 `depth` 为 `parent.depth + 1`，且 `remainingDepth` 按 `min(parent.remainingDepth - 1, childProfile.maxSubtreeDepth)` 单调递减。当 `depth >= maxDepth` 或 `remainingDepth === 0` 时，SDK SHALL NOT 在工具 Schema 或 Layer 4a 系统提示词中挂载 `conversation_spawn`；创建提交边界 MUST 再次核验深度与活跃槽位，越界返回结构化深度限制错误。模型参数 SHALL NOT 覆盖父身份、深度或 `birthTools`。

#### Scenario: 达到最大深度边界的子对话不再暴露派生工具
- **WHEN** 会话配置 `maxDepth = 2`，深度为 `2` 的孙对话启动采样
- **THEN** 其工具列表与系统提示词均不包含 `conversation_spawn`，且尝试伪造调用时被拒绝

### Requirement: 权限单向收紧与控制归属
跨 `Conversation` 控制边界 SHALL 完全由对话树拓扑与出生快照决定，不依赖宿主三态鉴权：
1. 子对话有效业务工具上限 `birthTools` 单调不超出父对话 `birthTools`；
2. `conversation_cancel` 仅允许严格祖先节点对后代节点发起；
3. 当通过 `reparent(conversationId, newParentId)` 调整父子归属后，后续祖先取消链与活跃子对话槽位统计立即对齐新父节点，而原出生 `birthTools` 与单调 `remainingDepth` 保持不可突破。

#### Scenario: reparent 后新父获得取消权而原父失去后代取消权
- **WHEN** 根对话 `R` 下有并列子对话 `A`、`B`，`A` 派生了孙对话 `C`，随后宿主执行 `reparent('C', 'B')`
- **THEN** 此后 `B` 可合法取消 `C`，而 `A` 再对 `C` 调用 `conversation_cancel` 将被拒绝并返回 `not-descendant`

### Requirement: 局部停止与父级收尾
对子 `Conversation` 执行取消或子对话自身异常终止 SHALL 仅收敛该子对话（及可选级联的其自身后代子树），将该结构化结果返回观测方，SHALL NOT 连带损毁父对话的运行状态；当父对话收到级联停止或会话关闭时，其名下所有未 `'closed'` 后代对话 MUST 在有限时间内完成收口配对并落盘。

#### Scenario: 单个子对话超时失败不影响父对话采纳其余子对话成果
- **WHEN** 父对话并发派生 `C1` 与 `C2`，其中 `C1` 被局部取消而 `C2` 正常产出结论
- **THEN** 父对话观测到 `C1` 的已取消状态与 `C2` 的成功结果，正常继续自身推理并收敛

### Requirement: 同树内显式附件引用交接
跨 `Conversation` 消息投递携带可选 `artifactRef`（格式 `p1.<sha256>`）时，运行时 SHALL 校验该引用隶属于同一 `Session` 且对发送方当前分支可达的已闭合工具产出记录（或发送方已合法接收的同会话交接引用），跨会话、不存在或不可达引用统一返回 `artifact-not-found`。校验通过后，投递记录 SHALL 持久绑定最初真实原生产者的 `callRef`（多跳转发不覆盖原生产者身份），接收方无需拥有原生产工具即可通过 `read_artifact` 确定性分页读取，且不再执行宿主业务 `sources` 血缘重授权。

#### Scenario: 子对话产出大载荷产物并通过多跳转发由根对话直接分页读取
- **WHEN** 孙对话产出 `artifactRef` 交接给父对话，父对话再转发给未注册原采集工具的根对话
- **THEN** 交接记录保留孙对话原 `callRef`，根对话调用 `read_artifact` 成功读取原字节内容
