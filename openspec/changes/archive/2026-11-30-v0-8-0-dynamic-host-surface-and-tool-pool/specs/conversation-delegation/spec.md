## MODIFIED Requirements

### Requirement: 代数双重边界
根 `Conversation` 的拓扑深度 `depth` SHALL 固定为 `0`，由父对话派生的子对话 `depth` 为 `parent.depth + 1`，且 `remainingDepth` 按 `min(parent.remainingDepth - 1, childProfile.maxSubtreeDepth)` 单调递减。当 `depth >= maxDepth` 或 `remainingDepth === 0` 时，SDK SHALL NOT 在工具 Schema 或 Layer 4a 系统提示词中挂载 `conversation_spawn`；创建提交边界 MUST 再次核验深度与活跃槽位，越界返回结构化深度限制错误。模型参数 SHALL NOT 覆盖父身份、深度或突破父对话的 `toolPool` 能力边界。

#### Scenario: 达到最大深度边界的子对话不再暴露派生工具
- **WHEN** 会话配置 `maxDepth = 2`，深度为 `2` 的孙对话启动采样
- **THEN** 其工具列表与系统提示词均不包含 `conversation_spawn`，且尝试伪造调用时被拒绝

### Requirement: 权限单向收紧与控制归属
跨 `Conversation` 控制边界 SHALL 完全由对话树拓扑与工具池策略决定，不依赖宿主三态鉴权：
1. 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 严格基于父对话工具池边界（绝不混入内存覆盖层、临时 `activeBinding` 收窄或准入状态）单调收敛：① 若父为 `locked`、或子 Profile 为 `locked`、或调用显式传入 `tools` 收窄数组，子对话强制为 `locked` 且 `tools = parentBoundaryTools ∩ childCapTools ∩ requestedTools?`；② 若父与子 Profile 均为 `dynamic` 且未传入 `tools` 收窄，子对话为 `dynamic` 且 MUST 显式物化 `allowedTools = parentStaticBoundary ∩ childProfile.tools` 及经确定性前缀交集代数 `intersectGroupPatterns(parentGroups, childProfile.toolPool.groups)` 计算并规范化的 `allowedGroups`；
2. `conversation_cancel` 仅允许严格祖先节点对后代节点发起；
3. 当通过 `reparent(conversationId, newParentId)` 调整父子归属后，后续祖先取消链与活跃子对话槽位统计立即对齐新父节点，而目标子树既有的 `toolPool`（含 `locked` 锁止态与 `allowedTools`/`allowedGroups` 上限）及单调 `remainingDepth` 保持永不扩张。

#### Scenario: locked 父对话与 dynamic 父对话委派派生严格执行单调收敛与前缀交集代数
- **WHEN** 用例 A：`locked` 父对话 `[read_file]` 委派派生引用 `dynamic` Profile 的子对话；用例 B：`dynamic` 父对话（`allowedTools: ['read_file']`, `allowedGroups: ['mcp:*']`）在临时内存禁用 `mcp:github` 期间，委派派生声明 `Profile.tools = ['read_file', 'exec_shell']` 与 `groups: ['mcp:gh*', '*']` 的 `dynamic` 子对话
- **THEN** 用例 A 子对话强制收敛为 `locked: ['read_file']`；用例 B 子对话物化 `allowedTools: ['read_file']`（不含 `exec_shell`）与 `allowedGroups: ['mcp:*']` 规范前缀交集，且内存禁用不被永久固化进子对话池边界

#### Scenario: reparent 后新父获得取消权而原父失去后代取消权
- **WHEN** 根对话 `R` 下有并列子对话 `A`、`B`，`A` 派生了孙对话 `C`，随后宿主执行 `reparent('C', 'B')`
- **THEN** 此后 `B` 可合法取消 `C`，而 `A` 再对 `C` 调用 `conversation_cancel` 将被拒绝并返回 `not-descendant`
