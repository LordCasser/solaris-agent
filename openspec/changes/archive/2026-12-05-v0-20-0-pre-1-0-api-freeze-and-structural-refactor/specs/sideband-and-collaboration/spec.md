## MODIFIED Requirements

### Requirement: 可配置的 SidebandCommit 受控写回端口与暂存覆盖层
`conversation.sideband` 的 `onComplete(output, commit)` 回调 SHALL 接收受控事务接口 `SidebandCommit`，仅开放经过结构不变量校验的原子写回原语，禁止任意篡改已有历史节点（回调结束后句柄立即密封，后续调用报 `409 sideband-sealed`）：
1. `commit.recordEvent(spec)`（Python/Rust `commit.record_event(spec)`，彻底取代 `recordSyntheticExchange`）：接受原生事件描述符 `{ event, content, meta?, parts? }`，MUST 严格校验 `spec.event` 属于 9 类持久化规范事件白名单（拒绝未知名称、伪造 `createdAt`/未知键以及 3 类瞬态专属名 `compacted_context_anchor` / `task_board_notice` / `tool_changes_notice`，报 `400 invalid-input`）；三语言统一维护全局不变量 **`lifecycle === 'idle' => stagedEvents.length === 0`**：
   - 若目标对话已 `'closed'` 或正处于关闭屏障中，静默跳过（零孤儿写入）；
   - 若目标对话当前处于 `'idle'`，直接原子物化为一条持久化 `role: "event"` 消息追加至主历史（保持 `stagedEvents` 为空与 `pointReady` 完整）；
   - 若目标对话当前处于 `'active'` 或 `'paused'`，原子追加至该对话的持久 `stagedEvents` 队列，对后续 `sideband` 快照立即可见，并在目标下次 `BoundaryCommit` 或任何迁回 `'idle'` 的原子提交（`completeTurn`、`failTurn`、`cancel`、`recover`）中按序物化为主历史 `role: "event"` 消息并清空 `stagedEvents = []`（`ephemeral` 自动关闭与 `conversations.terminate()` 清空 `stagedEvents = []`；三语言 `pointReady()` 均核验 `stagedEvents.length === 0`）；
2. `commit.commitCompactionView(view)`：通过比较并交换（CAS）校验目标分支未改变且 `view.snapshotSeq` 严格大于当前已生效压缩视图的 `coveredThroughSeq` 时，原子持久化最新压缩视图，过期候选静默丢弃；
3. `commit.setConversationMeta(patch)`：原子更新对话级非历史元数据；
4. 不调用任何 `commit` 方法的纯只读透传返回。

#### Scenario: 同一活跃工具窗口内连续两次旁路留痕立即可见
- **WHEN** 目标对话在单步慢工具运行期间先后处理两次通过 `commit.recordEvent` 留痕的旁路咨询（另测在 `'active'`/`'paused'` 收到 `stagedEvents` 后回归 `'idle'`、对 `'idle'` 对话直接留痕、向 `recordEvent` 传入瞬态名 `task_board_notice` 或伪造 `createdAt`，以及在 `onComplete` 返回后继续调用逃逸 `commit` 句柄）
- **THEN** 活跃对话第二次 `sideband` 的 `captureSnapshot` 通过 `stagedEvents` 立即读取到第一次咨询的完整问答记录，到达下一步 `BoundaryCommit` 或回归 `'idle'` 时按序物化为独立 `role: "event"` 主历史消息且 `stagedEvents` 归空（不毒化 `pointReady`/`rewind`）；`'idle'` 对话直接物化入主历史；传入非法/瞬态事件名或伪造 `createdAt` 报 `400 invalid-input`；逃逸句柄三语言统一报 `409 sideband-sealed`
