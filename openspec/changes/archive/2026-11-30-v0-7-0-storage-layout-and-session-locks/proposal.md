# Change: v0.7.0 声明式存储布局、中性锁文件名与会话级排他锁

## Why

1. **锁文件名强绑定 SDK 品牌**：此前三语言在 `dataDir` 根下硬编码 `.solaris-agent.lock`，将底层 SDK 名称直接暴露在宿主产品的数据目录中（如本地 CLI 或桌面应用的 `$APP_HOME/`），缺乏基础设施库应有的中性默认与宿主可配置能力。
2. **扁平分散的目录结构易造成套娃与多入口清理负担**：既有布局固定在 `<dataDir>/sessions/` 下为单个会话散落 `<sid>.jsonl`、`<sid>.artifacts/`、`<sid>.index/`、`<sid>/artifacts/`（及可选 `<sid>.skills.json`）多份同级项。下游若把单会话目录当作独立 `dataDir`，会产生 `<sid>/sessions/<sid>.jsonl` 嵌套；删除与迁移也必须跨多个同级路径拼接。
3. **单一整卷排他锁阻碍无 daemon 本地多终端并发**：当本地 CLI 应用（如 Grow v3）不运行常驻守护进程、允许用户在多个终端并发操作同一数据目录内的不同会话时，整卷排他锁会使第二个进程连 `AgentServer` 都无法创建，进而迫使应用为每个会话建独立子卷，并在 `/fork` 时手工跨目录迁移文件。

## What Changes

- **声明式 `storage` 配置面（三语言同构，全默认开箱即用）**：在 `AgentServerOptions` 新增可选 `storage` 配置：
  - `lockScope`: `'volume' | 'session'`（默认 `'volume'` 保持云端服务强单进程独占；`'session'` 按打开会话持有排他锁，允许同 `dataDir` 下多进程并发操作不同会话）
  - `lockFile`: 默认改为中性无品牌名 `'.lock'`（移除 `.solaris-agent.lock` 硬编码）；允许宿主自定义合法单级文件名（拒绝路径分隔符、`.`/`..`、控制字符与保留项冲突）
  - `layout`: `'per-session-dir' | 'flat'`（**`v0.7.0` 默认切换为 `'per-session-dir'`**，单会话全部数据内聚于 `<sessionsRoot>/<sessionId>/`；`'flat'` 保留兼容既有扁平同级文件布局）
  - `sessionsDir`: 相对 `dataDir` 的会话根子目录（默认 `'sessions'`；传 `''` 可直接落在 `dataDir` 根下消除套娃；严禁绝对路径与 `..` 穿越）
  - `journalFile`: `'per-session-dir'` 下的主日志文件名（默认 `'journal.jsonl'`，支持合法单级 `.jsonl` 文件名；`'flat'` 下若指定非默认值则以 `400 invalid-server-config` 显式拒绝）
- **升级 `per-session-dir` 内聚目录形态（默认）**：每个会话自成 `<sessionsRoot>/<sessionId>/{<journalFile>, artifacts/, index/, skills.json?, <lockFile>?}`；派生索引的会话身份以显式 `sessionId` 绑定，不再从日志 basename 猜测。
- **`lockScope: 'session'` 并发安全与零搬运跨进程 `forkSession`**：
  - `createSession` / `openSession` 仅对目标会话持有带 `FD_CLOEXEC` 与进程退出自动回收的排他锁（同会话被其他进程持有时以 `409 session-already-open` + `details: { constraint: 'storage-owner', sessionId }` 拒绝）；`session.close()` 在排空后台工作与关闭 `Journal` 后立即释放会话锁。
  - `deleteSession` 在持锁验证静止边界后先删主日志与数据、再关锁句柄并清理目录，杜绝删除空窗抢占与活跃跨进程会话误删。
  - `forkSession` 在 `lockScope: 'session'` 下：指定历史 `pointId` 时对源会话执行**严格零副作用只读快照截取**（不抢源会话写锁、不修尾、不写索引），支持终端 2 从终端 1 正在活跃运行的源会话历史安全点直接分叉出独立新会话并硬链接附件；省略 `pointId` 时非阻塞获取源会话排他锁确认静止后释放；目标会话持锁原子写入并将锁直接移交返回句柄。
- **版本与共同 Schema 升版**：`0.x` 允许声明破坏性默认变更（默认锁名 `.lock` 与默认布局 `'per-session-dir'`）；三语言包同步升版至 **`0.7.0`**，共同 schema 仅升版 `session-service@0.7.0`。

## Impact

- Affected specs: `openspec/specs/session-service/spec.md`（`0.6.0 -> 0.7.0`）
- Affected language specs/implementations: `typescript/`、`python/`、`rust/`（全部同步升版 `0.7.0`）
- Affected examples & docs: `examples/macro-observatory`、根 `README.md`、`CHANGELOG.md`、`docs/design/runtime/04-storage.md`、`docs/release.md`、`docs/implementation-matrix.md` 及各语言/模块 `README.md`
