## ADDED Requirements

### Requirement: 已取消轮次部分输出的只读投影、分支一致性与观察流轻量隔离
`Session.turns()`、`ConversationHandle.turns()` 与无锁只读 `SessionInspector.turns()`（含显式 `branchId` 分支查询）SHALL 在 `status === "cancelled"` 的轮次条目上统一透传可选的 `partialOutput`（深拷贝隔离，不存在时省略），并与时间线分支、分叉、压缩和实时观察流保持以下不变量：
- **分支与分叉一致性**：`partialOutput` 随 `conv:<cid>:turn:<turnId>` 存储于 `SessionJournal`（零外部产物文件依赖）；`rewind(pointId)` 回退至取消轮次之前的安全点时，新分支 `turns()` MUST 自动不包含该取消轮次及其 `partialOutput`，而冻结旧分支经 `turns({ branchId })` 仍可只读回看；`forkSession()` MUST 无损继承活动分支（或指定安全点前缀）上已提交的 `partialOutput`；
- **分页 O(1) 原位回放契约**：宿主结合 `messagesPage`（任意 `latest`/`before`/`after`/`around` 模式）与 `turns()` 时，可通过 `partialOutput.afterMessageIndex` 直接匹配 `MessageView.index`（或 `null` 时置于对话首部）在单页内 O(1) 精准安放已取消流式草稿，无需额外联表扫描或自建客户端影子历史；
- **存储与实时流兼容零漂移**：新增可选 `partialOutput` 不改变 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7、既有 `MessageRole`（5 项）、`RUNTIME_EVENT_KINDS`（12 项）或 `WatchEvent(turn_cancelled)` 轻量事件形态（不向 `WatchStream` 的 `turn_cancelled` 帧重复塞入大段部分正文），既有 `1.0.0`–`1.4.0` 会话数据卷无需迁移即可直接打开查询。

#### Scenario: 已取消部分输出在冷重开、无锁 inspectSession、forkSession 与 rewind 分支切换间保持确定性一致
- **WHEN** 对话在第 1 轮正常完成后，第 2 轮流式输出 `reasoning` + `text` 中途被 `cancel`；宿主依次执行：① `session.turns()` 与冷重开后 `openSession().turns()` 及无锁 `inspectSession().turns()` 校验；② `forkSession()` 后在新会话查询 `turns()`；③ 回退 `rewind()` 到第 1 轮安全点并分别查询活动分支与旧分支 `turns({ branchId })`
- **THEN** ① 冷/暖/无锁只读三处返回的 `partialOutput`（含 `text`、`blocks`、`requestRef`、`attempt`、`afterMessageIndex`、`truncated`）逐字段一致，修改返回对象不污染内存状态，且实时 `WatchEvent(turn_cancelled)` 未夹带大正文；② 分叉会话完整保留该 `partialOutput`；③ 回退后的新活动分支不包含第 2 轮及其 `partialOutput`，旧冻结分支通过 `branchId` 仍可读回完整 `partialOutput`
