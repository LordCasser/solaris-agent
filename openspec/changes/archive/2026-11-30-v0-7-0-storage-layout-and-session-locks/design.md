# Design: v0.7.0 声明式存储布局、中性锁文件名与会话级排他锁

## 1. 架构目标与边界取舍

### 1.1 为什么用声明式配置而非路径回调函数
开放任意路径拼装回调会破坏三个基础存储不变量：
1. `listSessions()` 需要无外部索引地安全反向枚举有效 `sessionId`；
2. `deleteSession()` 需要确定性且无残留地原子清理单会话全部产物；
3. `forkSession()` 依赖同文件系统内的不可变内容寻址附件硬链接与零路径穿越保证。

因此 `storage` 采用**最小声明式白名单**：5 个正交字段（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），覆盖云端单进程独占、本地多终端按会话并发、内聚目录、兼容扁平布局与去品牌自定义命名，同时将一切路径推导收敛至单一内部 `StorageLayout` / `SessionPaths` 模块，彻底消除散落在 `journalIndex`、`response`、`evidence`、`skillCatalog` 与 `agentServer` 中的 `.jsonl` 字符串切片猜测。

## 2. 路径解析与配置校验规则

设 `sessionsRoot = sessionsDir === '' ? dataDir : join(dataDir, sessionsDir)`：

### 2.1 `'per-session-dir'`（`v0.7.0` 默认）
```text
<dataDir>/
  <lockFile>                   # 仅 lockScope === 'volume'（默认 '.lock'）
  <sessionsDir>/               # sessionsDir === '' 时直接平铺于 <dataDir>/
    <sessionId>/
      <journalFile>            # 默认 'journal.jsonl'
      artifacts/               # 统一内容寻址附件库（<sha256>.json 工具参数/证据/大响应 + <sha256>.bin 图片）
      index/                   # 派生读索引（manifest.json + g/<sha256>.idx）
      skills.json              # 可选技能快照
      <lockFile>               # 仅 lockScope === 'session'（默认 '.lock'）
```
- **附件合并无冲突证明**：工具证据/参数与大响应均为 `<64-hex-sha256>.json`（内容寻址且写入校验字节长度与 SHA-256，碰撞概率 $2^{-256}$；相同字节则天然幂等复用），多模态图片为 `<64-hex-sha256>.bin`，三者共存于单一 `artifacts/` 目录零冲突。
- **派生索引身份绑定**：`SessionPaths` 显式携带 `sessionId` 与 `indexDir`，`journalIndex` 校验 `manifest.source.sessionId` 时使用显式 `sessionId`（回退才用 basename），避免 `journal.jsonl` 导致所有会话身份撞名为 `'journal'`。
- **`listSessions()`**：枚举 `sessionsRoot` 下满足 `SESSION_ID_SHAPE` 且包含常规文件 `<journalFile>` 的子目录，按字典序返回，自动免疫隐藏临时目录（`.fork-*`、`.delete-*`）与空目录。

### 2.2 `'flat'`（兼容既有扁平布局）
```text
<dataDir>/
  <lockFile>                   # 仅 lockScope === 'volume'（默认 '.lock'）
  <sessionsDir>/
    <sessionId>.jsonl
    <sessionId>.artifacts/     # 响应大正文（Python/Rust 同时存所有附件）
    <sessionId>/artifacts/     # 工具证据与图片（TypeScript）
    <sessionId>.index/
    <sessionId>.skills.json    # 可选技能快照（TypeScript）
    <sessionId>.<lockFile>     # 仅 lockScope === 'session'（若 lockFile 以 '.' 开头则为 `<sid><lockFile>`，否则 `<sid>.<lockFile>`）
```
- **`listSessions()`**：枚举 `sessionsRoot` 下以 `.jsonl` 结尾且去掉后缀满足 `SESSION_ID_SHAPE` 的文件，按字典序返回。

### 2.3 配置校验（`createAgentServer` 同步校验，违规一律 `400 invalid-server-config`）
- 长度上限三语言统一按 **UTF-8 字节数**计量；未知 `storage` 字段均返回 `400 invalid-server-config` 且携带 `{ field: 'storage', ... }`；Windows 保留设备名（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`）统一对首段去尾空格（`trimEnd`）且大小写不敏感校验，固定返回 `reason: 'reserved-device-name'`。
- `lockScope`: `'volume' | 'session'`
- `layout`: `'per-session-dir' | 'flat'`
- `lockFile`: 非空单级文件名（UTF-8 长度 `1..=128`，不含 `/`、`\`、`\0` 或 `< 0x20`/`0x7f`/`0x80..=0x9f` 控制字符与 Windows 非法字符，不得为 `.` 或 `..`）：
  - 在 `per-session-dir` + `session` 锁下不得等于 `artifacts`、`index`、`skills.json` 或 `journalFile`（大小写不敏感）；
  - 在 `flat` + `session` 模式下其扁平后缀不得以 `.jsonl`、`.artifacts`、`.index`、`.skills.json` 结尾（大小写不敏感）；
  - 在 `lockScope === 'volume'` 时，若 `sessionsDir` 非空，不得与 `sessionsDir` 首段或其 SQLite sidecar（`-journal`/`-wal`/`-shm`）碰撞；若 `sessionsDir === ''`，不得匹配 `SESSION_ID_SHAPE`、保留名或会话产物后缀（冲突统一返回 `reason: 'conflicts-with-sessions'`）。
- `sessionsDir`: 字符串（UTF-8 长度 `0..=256`）；允许 `''`；非空时禁止绝对路径、禁止 `\` / `:` / `\0` / 控制字符、禁止首尾 `/` 或连续 `//`、禁止任何 `.` 或 `..` 路径段或 Windows 保留设备名。
- `journalFile`: 单级文件名（UTF-8 长度 `7..=128`，严格小写 `.jsonl` 结尾，stem 非空且不以 `.` 开头，不含 `/`、`\`、`\0` 或控制字符，不得与 `lockFile` 或 `skills.json` 冲突）；在 `layout === 'flat'` 时，若显式指定了非 `'journal.jsonl'` 的 `journalFile`，以 `400 invalid-server-config` 拒绝而非静默忽略。

### 2.4 启动期布局错配探测与 `0.6 → 0.7` 升级规程
- `createAgentServer` 在校验通过并（若为 `volume` 模式）取得卷锁后、注册并返回服务前，执行一次零写入 `sessionsRoot` 目录探测：
  - 当 `layout === 'per-session-dir'` 时，若 `sessionsRoot` 下已存在任意非隐藏普通文件以 `.jsonl` 结尾，立即关闭卷锁并以 **`409 storage-layout-mismatch`**（`details: { constraint: 'storage-layout', expectedLayout: 'per-session-dir', detectedLayout: 'flat' }`）拒绝启动；
  - 当 `layout === 'flat'` 时，若 `sessionsRoot` 下已存在任意非隐藏子目录包含普通文件 `journal.jsonl`，立即关闭卷锁并以 **`409 storage-layout-mismatch`**（`details: { constraint: 'storage-layout', expectedLayout: 'flat', detectedLayout: 'per-session-dir' }`）拒绝启动。
- **从 `0.6.0` 升级至 `0.7.0` 规程**：因默认锁文件名由 `.solaris-agent.lock` 切换为 `.lock` 且默认布局由 `flat` 切换为 `per-session-dir`，`0.6` 与 `0.7` 进程不能混跑于同一 `dataDir`。升级前必须先停止全部 `0.6` 实例；若需原地保留既有扁平数据卷，请显式传入 `storage: { layout: 'flat', lockFile: '.solaris-agent.lock' }`（或先迁移目录再以默认配置启动）。

## 3. 锁原语与 `lockScope: 'session'` 并发安全协议

### 3.1 `FileLock` / `VolumeLock` 升级与过期 inode 防脑裂
- 底层 OS 机制三语言保持强排他与句柄不可继承：
  - TypeScript: 伴随生命周期的探测 fd（`openSync(lockPath, 'a')`）+ `node:sqlite` `DatabaseSync(lockPath, { timeout: 0 })` + `BEGIN EXCLUSIVE`（`O_CLOEXEC` + SIGKILL 自动回收 + 模块级 `owners` 以 `realpath(parent)\0lockFile` 防同进程重入）；**`BEGIN EXCLUSIVE` 成功后校验探测 fd 的 `fstat (dev, ino)` 与当前 `stat(lockPath)` 一致（失配回滚关闭并最多重试 8 次），且探测 fd 保持开启直至 `database.close()` 之后再关闭**（防止 POSIX `fcntl` 锁被提前释放）。锁文件属 SDK 内部资源，宿主进程内代码不得打开/关闭锁文件。
  - Python: `open(lock_path, "a+b", buffering=0)` + `os.set_inheritable(fd, False)` + `fcntl.flock` / `msvcrt.locking` + POSIX 加锁后 `(st_dev, st_ino)` 核对（最多重试 8 次）+ 进程内 `_OWNERS` 集合。
  - Rust: `OpenOptions` + `File::try_lock()`（`CLOEXEC` + 进程退出自动回收）+ POSIX 加锁后 `(dev, ino)` 核对与并发 `create_dir` `NotFound` 重试 + 进程内 `OWNERS` 集合。
- 持锁原子清理纪律：POSIX 环境下删除/回滚时必须在持锁期间原子 `rename` 目录或锁文件至 `.delete-*`/`.delete-lock-*`，释放锁后再清理暂存路径；**POSIX 下 `rename` 失败绝不在释放锁后 `unlink` 原锁路径**（仅 Windows 允许回退清理）。
- 错误码区分：
  - 卷级锁冲突：`409 volume-already-open`, `details: { constraint: 'storage-owner' }`
  - 会话级锁冲突：`409 session-already-open`, `details: { constraint: 'storage-owner', sessionId }`

### 3.2 大小写不敏感文件系统别名防线与 `lockScope: 'session'` 关键竞态闭环
0. **大小写不敏感文件系统（macOS APFS / Windows NTFS）别名隔离**：
   - 保留 `sessionId` 大小写兼容（不破坏 ULID、大写 UUID 等现有调用方），三语言在内存中维护基于日志底层文件身份（POSIX `stat` `(dev, ino)`；Windows 文件索引或 `canonicalize` 规范路径）的反向映射 `openByIdentity`（及删除中集合）：
     - 若请求 `openSession(sid)` / `deleteSession(sid)` 未命中精确字符串键，但磁盘 `journalPath` 存在且其底层文件身份已对应另一活跃打开或删除中的会话（如已打开 `'abc'` 时请求 `'ABC'`），立即拒绝（`openSession` 返 `409 session-already-open`，`deleteSession` 返 `409 session-busy` / `409 session-already-open`），绝不打开第二个可写 `Journal` 或删除活会话目录；
     - 若冷读取未打开会话的日志时发现权威 `session:meta.sessionId !== sid`（说明磁盘上仅存在不同大小写的其他会话），统一返回 `404 session-not-found`，与大小写敏感的 Linux 保持一致。
1. **禁止在不存在会话上污染目录**：`openSession`、`deleteSession`、`forkSession`（源会话侧）必须先验证 `existsSync(journalPath)`，不存在立即 `404 session-not-found`，严禁先 `mkdir` 留下孤儿目录或孤儿锁文件；获取锁后须二次检查 `existsSync(journalPath)` 防并发删除竞态。
2. **`createSession` 原子抢占**：先检查 `openSessions`，再非阻塞获取会话锁（锁冲突时若 `journal` 已存在报 `409 session-already-exists`，否则报 `409 session-already-open`）；持锁后二次校验 `!existsSync(journalPath)`，初始化失败时回滚残留并释放锁（且清理新建空目录）。
3. **`openSession` / `session.close()`**：`session.close()` 在排空全部后台任务/压缩/观察者并关闭 `Journal` **之后**调用 `onClose` 移出 `openSessions` 并释放会话锁；`server.close()` 依次关闭全部已打开会话并释放全部会话锁。
4. **`deleteSession` 无空窗清理与未打开静止判定**：
   - 若本 server 已打开该会话：校验 `!hasActiveWork()`（否则 `409 session-busy`），在保持该会话锁不提前释放的前提下关闭 `Session` 与 `Journal`，持锁原子重命名移除数据文件与派生索引，随后关闭锁句柄并清理暂存目录。
   - 若本 server 未打开该会话：验证 `journalPath` 存在后非阻塞获取会话锁（冲突返回 `409 session-already-open`），二次验证存在后以**严格只读 `Journal`** 核验 `session:meta.sessionId === sid`（不匹配返 `404`）与持久化静止态 `pointReady`（不静止如崩溃残留活跃轮次返 **`409 session-busy`**，宿主须先 `open -> recover -> close`），静止确认后持锁原子重命名清理全部产物并释放锁。
5. **`forkSession` 跨进程零搬运双模式**：
   - **目标会话侧**：先验证目标未打开且 `journalPath` 不存在，随后非阻塞获取目标会话锁 `destLock`（持锁后二次检验不存在），先复制引用附件、将重写后的 `journal` 写入临时文件并 `fsync` + 原子 `rename` 到位，最后直接把已持有的 `destLock` 移交给新打开的 `Session`（杜绝释放再重拿窗口）；任一步出错清理全部目标产物、释放 `destLock` 并清理新建空目录。
   - **源会话侧**：
     - 省略 `pointId`（头部 fork）：若本 server 未持有源会话，必须先非阻塞获取源会话锁 `sourceLock`（冲突 `409 session-already-open`），持锁校验 `pointReady`（否则 `409 session-busy`），读完完整字节快照后于 `finally` 释放 `sourceLock`。
     - 指定历史 `pointId`（安全点 fork）：若本 server 未持有源会话，**不抢源会话写锁**，直接对 `sourcePath` 执行一次 `readFile` 内存字节快照并以 **严格只读（`readOnly: true`）** 模式解析截至最后一个完整 `\n` 的已提交前缀——绝不打开可写句柄、绝不 `repairTail`/`truncateTail`、绝不触碰或发布 `.index/`；利用“先附件 `fsync` + `rename`、后日志原子落盘”不变量，安全提取截至 `pointId` 的历史提交与引用附件。
