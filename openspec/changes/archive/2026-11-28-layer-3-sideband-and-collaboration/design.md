# Layer 3 架构设计：Conversation 旁路采样原语与无损合成协作

## 1. Gall 定律演进边界

Layer 3 在不改变 Layer 1/2 主推理循环结构的前提下，抽取出通用的 `conversation.sideband` 底层原语：
- **底层机制只做一件事**：从某个 `Conversation` 的最新闭合快照分叉出一次零工具副作用的模型推理，并通过受控的 `SidebandCommit` 在串行提交边界安全回馈状态。
- **上层能力全部组合自同一原语**：本层即刻用 `conversation.sideband` 实现 `conversation.probe`（纯只读 `onComplete`）与 `conversation_ask`（`recordSyntheticExchange` 双端留痕），并预先定义好 `commitCompactionView` 受控写回槽位，使下一层（Layer 4）无需改动 `sideband` 本身即可直接装配选择性单元压缩。

## 2. 核心跨语言架构决策

### 2.1 `conversation.sideband` 的 Prefix KV Cache 100% 命中设计
在大模型服务端（vLLM、SGLang 及主流云厂商网关）中，Prefix KV Cache 的哈希键由 `system prompt + tools schema + messages prefix` 共同决定。若旁路请求为禁止工具调用而将 `tools` 设为空数组，会导致前缀从第 0 个 Token 起全部缓存失效！因此 `sideband` 强制遵守两条黄金准则：
1. **原样携带 `lockedTools` + `tool_choice: 'none'`**：旁路请求精确复用目标 `Conversation` 当前冻结的系统前缀与 `tools` 定义数组，仅在协议层声明 `tool_choice: 'none'`（并在尾部临时追加本次 `directivePrompt`），从而与主循环 100% 共享全部历史前缀 KV 缓存；
2. **只截取闭合边界 `snapshotSeq`**：若目标对话正处于工具批次未闭合中途，快照自动对齐至最近一个完整闭合边界 `snapshotSeq`，保证旁路发出的消息序列绝无悬空 `tool_calls`。

### 2.2 `stagedBackfills` 解决活跃对话连续旁路可见性
当目标 `Conversation` 正在后台长耗时工具执行期间被连续调用两次 `conversation_ask` 时，第一次 `ask` 产出的 `conversation_consulted` 合成记录尚未到达目标的下一次 `BoundaryCommit`。为此，每个 `Conversation` 维护持久化的有序暂存区 `stagedBackfills`：
- `commit.recordSyntheticExchange` 立即将合成工具对写入 `stagedBackfills` 落盘；
- 紧随其后的第二次 `sideband` 在 `captureSnapshot` 时将 `[闭合历史 <= snapshotSeq] + stagedBackfills` 合并投影，立即可见第一次问答内容；
- 当目标对话自身推进到下一个 `BoundaryCommit` 时，将 `stagedBackfills` 原子排空并正式迁入主分支消息流。

### 2.3 严格角色语义与成对合成工具记录（`synthetic: true`）
- **角色纯洁性不变量**：对话历史中的 `role: 'user'` 严格且唯一代表外部宿主（真实人类或顶层业务触发器）提交的输入。
- **成对合成交换**：所有异步跨对话注入（`conversation_consulted`、`conversation_inbox_delivery`）均构造为带 `synthetic: true` 元数据标记的 `assistant(tool_calls: [{ id, name, arguments }])` + `role: 'tool'(tool_call_id: id, content)` 成对记录：
  - 既完美契合所有大模型严格的 `assistant -> tool` 交替语法；
  - 对于强制要求历史带 `tool_calls` 的 `assistant` 消息必须包含 `reasoning_content` 字段的推理模型（如 DeepSeek Reasoner 等），协议编码层对所有 `synthetic: true` 的 `assistant` 消息自动序列化 `reasoning_content: ""`，实现零兼容报错；
  - 配额统计层识别 `synthetic: true` 标记，不将其计入模型的真实工具调用预算（`maxTurnToolCalls`）。

### 2.4 `conversation_observe(wait=true)` 四源唤醒与死锁防护
- `DependencyWaitGraph` 维护会话内实时的有向等待边 `Observer -> Target`（以及 `ask` 的瞬时依赖边），在 `BatchAdmit` 阶段同步做可达性检测；一旦发现环路（如 `A` 等 `B` 期间 `B` 尝试等 `A`），立即向后发起方返回 `isError: true` 的 `deadlock-detected` 回执，零挂起阻塞。
- 挂起在 `SuspendWait` 车道的观察者在以下任一事件发生时立即唤醒闭合回执：① 目标到达 `'idle'` / `'paused'` / `'closed'` 或发生 `reparent`；② 目标向观察者投递了 `conversation_send` 消息；③ 观察者自身收到外部宿主 `steer`、`interrupt` 或 `cancel` 指令；④ `timeoutMs` 超时（返回目标当前实时状态快照而非崩溃异常）。
