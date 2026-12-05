# `internal/runtime/taskboard` — 对话级任务黑板运行时与 Layer 7 增量投影（L4.0 叶包）

本包位于 Solaris Go SDK L4.0 运行时叶子层，仅依赖标准库、`internal/errors`、`internal/util`、`internal/definitions`、`internal/records` 与 `internal/storage`（零 `surface` / `llm` 或同层兄弟依赖）。

## 职责边界

- 负责分支感知 `conv:<cid>:board` 持久化记录加载与校验（`LoadBoard`、`LoadBoardInBranch`、`ParseTaskBoardRecord`、`BuildInitialTaskBoard`、`BoardChange`）。
- 负责 `task_board` 命令执行与严格校验（`ApplyTaskBoardCommand` 支持 `update`、`replace`、`upsert`、`update_status`、`remove`、`clear`、`read`；强制 Profile 开关 `403 board-access-denied`、跨对话读写授权 `CanReadConversationTaskBoard`、字符与条目上限 `MaxTaskIDChars=64` / `MaxTaskTitleChars=240` / `MaxTaskNoteChars=1000` / `MaxHeadlineChars=240` / `MaxItems`、5 状态枚举与 `rev` 单调递增）。
- 负责 KV-cache 安全的 Layer 7 瞬态 `task_board_notice` XML 渲染（`BuildTaskBoardNotice`、`ComputeTaskBoardNoticeFromMeta` 覆盖 `initial` / `compacted` / `stale` 三类触发与完整 XML 转义）以及 `CompletionGate` `task_board_settle_reminder` 守卫（`ShouldEmitStaleNotice`、`HasIncompleteTasks`、`CheckCleanOnSettle`）。
- 不持有业务会话锁，不向 `system` 前缀写入动态黑板内容。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [taskboard.go](taskboard.go) | 分支感知黑板加载 `LoadBoard` / `LoadBoardInBranch`、初始化构建 `BuildInitialTaskBoard`、`ParseTaskBoardArguments`、`CanReadConversationTaskBoard`、全动作执行器 `ApplyTaskBoardCommand`、XML 转义与 Layer 7 通知构建 `BuildTaskBoardNotice` / `ComputeTaskBoardNoticeFromMeta` 及结算提醒检查 `ShouldEmitStaleNotice` / `HasIncompleteTasks` / `CheckCleanOnSettle` |
| [taskboard_test.go](taskboard_test.go) | 覆盖全部命令动作（`update`/`replace`/`upsert`/`update_status`/`remove`/`clear`/`read`）、分支感知存储往返、`rev` 单调性、字符/数量上限与状态校验、`403 board-access-denied` 与拓扑可见性、Layer 7 通知（`initial`/`compacted`/`stale`）、XML 实体转义及 `task_board_settle_reminder` 检测的单元测试 |
