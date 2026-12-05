# 01 · 物理存储、声明式布局与双粒度排他锁

> 对应共同合同：[session-service@1.0.0](../../openspec/specs/session-service/spec.md#requirement-数据卷单进程独占) · 相关变更：[2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor](../../openspec/changes/archive/2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor/design.md) · [2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns](../../openspec/changes/archive/2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns/design.md) · [2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction](../../openspec/changes/archive/2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction/design.md)

本层定义 Solaris Agent 在本地持久化文件系统上的物理数据边界、并发所有权模型、日志提交原子性、内部存储封装以及启动期防护机制。

---

## 1. 声明式 `StorageOptions` 配置规格

`createAgentServer` 接受可选的声明式 `storage` 配置（不开放任意路径回调函数，以保证 `listSessions()` 反向枚举、`deleteSession()` 原子清理与 `forkSession()` 同卷硬链接的确定性）。

| 字段（TS / Py / Rust） | 类型 / 枚举 | 默认值 | 校验规则（违规一律在触盘前同步报 `400 invalid-server-config`） |
|---|---|---|---|
| `lockScope` / `lock_scope` | `'volume' \| 'session'` | `'volume'` | 决定排他锁作用于整个 `dataDir` 还是单个已打开 `Session` |
| `lockFile` / `lock_file` | `string` | `'.lock'` | 非空单级文件名，**UTF-8 字节长度 `1..=128`**；中性无品牌默认值 |
| `layout` | `'per-session-dir' \| 'flat'` | `'per-session-dir'` | 单会话内聚子目录（默认）或同级扁平兼容布局 |
| `sessionsDir` / `sessions_dir` | `string` | `'sessions'` | 相对 `dataDir` 的安全子路径，**UTF-8 字节长度 `0..=256`**；允许 `''` 直接挂于 `dataDir` 根下 |
| `journalFile` / `journal_file` | `string` | `'journal.jsonl'` | `'per-session-dir'` 下的单级主日志名，**UTF-8 字节长度 `7..=128`**，必须严格以小写 `.jsonl` 结尾且不以 `.` 开头；**在 `'flat'` 布局下显式传入非 `'journal.jsonl'`（含大小写变体 `Journal.jsonl`）直接报 `400`** |

### 1.1 跨语言统一路径安全与命名冲突校验矩阵

所有校验在 `createAgentServer` 建目录或获取 OS 锁**之前**同步完成（失败时保证 `dataDir` 零触盘、零残留）：

1. **长度计量口径**：三语言严格按 **UTF-8 字节数**判定上限（例如 50 个汉字 = 150 字节 > 128，三语言一致拒绝）。
2. **未知键**：TS 与 Python 均拒绝未声明的 `storage` 键，返回 `400 invalid-server-config` 且携带 `{ field: 'storage', unknownFields }`（Rust 为强类型结构体，编译期拦截）。
3. **非法路径与字符**：
   - 单级文件名（`lockFile`、`journalFile`）与 `sessionsDir` 每个路径段均禁止 `.`、`..`、空白/首尾空格、末尾 `.`、`/`、`\`、`\0`、C0（`< 0x20`）/DEL（`0x7f`）/C1（`0x80..=0x9f`）控制字符以及 Windows 非法字符 `<>:"|?*`。
   - `sessionsDir` 非空时禁止绝对路径（首 `/`）、尾 `/`、连续 `//`、`\` 或 `:`。
   - **Windows 保留设备名**：对首段（首个 `.` 之前）执行 `.trimEnd()` 并大小写不敏感匹配 `CON`、`PRN`、`AUX`、`NUL`、`COM1..9`、`LPT1..9`（拦截如 `"CON .lock"`），统一返回 `details: { field, reason: 'reserved-device-name' }`。
4. **保留名与 SQLite Sidecar 碰撞（大小写不敏感）**：
   - `'per-session-dir'` + `lockScope: 'session'`：`lockFile` 及其 `-journal`/`-wal`/`-shm` sidecar 不得与 `artifacts`、`index` 或 `journalFile` 碰撞（`reason: 'reserved-name'`）。
   - `'flat'` + `lockScope: 'session'`：扁平锁后缀（以 `.` 开头为 `<lockFile>`，否则为 `.<lockFile>`）不得以 `.jsonl`、`.artifacts`、`.index` 结尾。
   - `lockScope: 'volume'` + `sessionsDir !== ''`：`lockFile` 及其 `-journal`/`-wal`/`-shm` sidecar 不得等于 `sessionsDir` 的首个路径段（`reason: 'conflicts-with-sessionsDir'`）。
   - `lockScope: 'volume'` + `sessionsDir === ''`：`lockFile` 不得匹配 `SESSION_ID_SHAPE`（`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`）、保留目录名或扁平保留后缀（`reason: 'conflicts-with-sessions'`）；含 `@`/`+`/`#` 等非会话 ID 字符的安全锁名（如 `app@host.lock`）三语言一致放行。

---

## 2. 物理磁盘布局

设 `sessionsRoot = sessionsDir === '' ? dataDir : join(dataDir, sessionsDir)`：

### 2.1 `'per-session-dir'`（默认布局，100% 单会话自包含）

```text
<dataDir>/
  <lockFile>                      # 仅 lockScope === 'volume'（默认 '.lock'）
  <sessionsDir>/                  # sessionsDir === '' 时子目录直接位于 <dataDir>/
    <sessionId>/
      <journalFile>               # 默认 'journal.jsonl'（唯一事实权威源，Schema v7）
      artifacts/                  # 统一内容寻址不可变附件库：
        <64-hex-sha256>.json      #   > 8 KiB 工具证据、> 64 KiB 参数、> 8 KiB 模型大响应正文、> 32 KiB 技能溢出正文
        <64-hex-sha256>.bin       #   > 8 KiB 多模态图片二进制
      index/                      # 可随时丢弃重建的派生读索引（TS v7 / Py & Rust v9）
        manifest.json             #   显式绑定 session.sessionId（绝不取 journal.jsonl basename）
        g/<sha256>.idx
      <lockFile>                  # 仅 lockScope === 'session'（默认 '.lock'）
```

- **零跨会话共享技能目录、零每会话 `skills.json`**：技能统一由进程内内存 **`SkillLoader`** / `HostSurface.skills` 管理与监控热重载，单会话目录 100% 自包含，`deleteSession` 删会话目录即物理清空（零 GC）。
- **单一 `artifacts/` 无冲突保证**：工具证据/参数与模型大响应正文均为 `<sha256>.json` 且以纯内容寻址写入，同字节天然幂等去重；图片为 `<sha256>.bin`，三者零冲突。
- **`listSessions()` 枚举规则**：扫描 `sessionsRoot` 下匹配 `SESSION_ID_SHAPE` 且包含常规文件 `<journalFile>` 的子目录，按字典序排序返回；自动忽略 `.delete-*`、`.tmp-*`、锁文件与空目录，且遍历时对单项并发消失 `ENOENT` 局部容错。

### 2.2 `'flat'`（扁平布局）

```text
<dataDir>/
  <lockFile>                      # 仅 lockScope === 'volume'（默认 '.lock'）
  <sessionsDir>/
    <sessionId>.jsonl             # 主日志
    <sessionId>.artifacts/        # 响应正文附件（Python/Rust 同时存所有附件）
    <sessionId>/artifacts/        # TypeScript 工具证据与图片附件
    <sessionId>.index/            # 派生读索引
    <sessionId><lockSuffix>       # 仅 lockScope === 'session'（如 foo.lock 或 foo.app.lock）
```

> **安全边界**：`'flat'` 布局下 `<sid>` 允许含 `.`（如 `foo.lock` 本身就是合法 `sessionId`）。三语言 `deleteSession` 在 `'flat'` 模式下**绝不对 `join(sessionsRoot, sessionId)` 执行递归删除**，仅精确删除各显式产物并对空目录做非递归 `rmdir`，防止删除会话 `foo.lock` 时误删活会话 `foo` 的锁文件。

---

## 3. 双粒度排他锁与跨进程安全不变量

### 3.1 两种锁粒度的语义差异

| 维度 | `lockScope: 'volume'`（默认） | `lockScope: 'session'`（多终端并发） |
|---|---|---|
| 典型场景 | 云端长驻服务、单容器单卷独占（如 `macro-observatory`） | 无守护进程的多终端本地 CLI / 多窗口编辑器（如 Grow v3） |
| 加锁时机 | `createAgentServer()` 即持有 `<dataDir>/<lockFile>` | `createAgentServer()` 不持整卷锁；仅在 `createSession` / `openSession` / `deleteSession` / 无 `pointId` 的 `forkSession` 时持目标会话锁 |
| 释放时机 | `server.close()` 排空全部会话、在途删除与 MCP 后释放 | `session.close()` 单飞排空后台任务/压缩/观察者并关闭 Journal 后立即释放 |
| 冲突错误码 | `409 volume-already-open` (`{ constraint: 'storage-owner' }`) | `409 session-already-open` (`{ constraint: 'storage-owner', sessionId }`) |
| 不存在会话 | `404 session-not-found` | 先验存在性再加锁（`createDir: false`），**绝不创建空目录或孤儿锁文件** |
| 历史点分叉 `forkSession(id, { pointId })` | 同进程可直接读 | **跨进程无写锁零副作用只读快照**：允许进程 B 在进程 A 活跃运行 `S1` 时并发从 `S1` 历史安全点分叉 |

### 3.2 三语言底层 OS 锁原语与强制安全纪律

| 语言 | 底层 OS 锁原语 | 子进程隔离 | 同进程重入防线 | POSIX 过期 inode 校验 |
|---|---|---|---|---|
| **TypeScript** | `node:sqlite` `DatabaseSync(path, { timeout: 0 })` + `BEGIN EXCLUSIVE`（POSIX `fcntl` / Win32 `LockFileEx`） | SQLite `O_CLOEXEC` + libuv `O_CLOEXEC` | 模块级 `owners`（`realpath.native(dir)\0lockFile`），**先于打开任何 fd 拦截** | 伴随生命周期探测 fd 记录 `(dev, ino)`，加锁后核对 `statSync(lockPath)` 并最多重试 8 次；**探测 fd 严格在 `database.close()` 后关闭** |
| **Python** | POSIX `fcntl.flock(LOCK_EX\|LOCK_NB)` / Windows `msvcrt.locking(LK_NBLCK, 1)` | `os.set_inheritable(fd, False)` | `_OWNERS` + `threading.Lock` | POSIX `os.fstat(fd)` vs `os.stat(lock_path)` `(st_dev, st_ino)` 核对，最多重试 8 次 |
| **Rust** | `std::fs::File::try_lock()`（Unix `flock` / Windows `LockFileEx`） | Rust 标准库 `O_CLOEXEC` | 全局 `OWNERS: Mutex<HashSet>` | Unix `file.metadata()` vs `fs::metadata(&lock_path)` `(dev, ino)` 核对 + `create_dir` 并发 `NotFound` 重试 |

> **关键运行铁律（宿主必须遵守）**：
> 1. **锁文件属于 SDK 内部资源**：同一进程内的宿主代码（尤其是 Node.js/TypeScript，其 SQLite 底层使用进程级 POSIX `fcntl` 锁）**严禁直接打开并关闭锁文件**（例如自行遍历备份 `dataDir` 时必须排除锁文件），否则关闭任意指向同一文件的 fd 都会使 POSIX `fcntl` 锁在内核中静默释放。
> 2. **严禁异构语言 SDK 共用同一可写 `dataDir`**：TypeScript 在 POSIX 上使用 `node:sqlite`（`fcntl` 记录锁），而 Python 与 Rust 在 POSIX 上使用 `flock`；在 Linux/macOS 内核上 `fcntl` 锁与 `flock` 锁互不互斥，且各语言可丢弃派生 `index/` 内部编码与记录细节彼此独立。**同一 `dataDir` 必须仅由同一种语言运行时读写访问**，严禁同时以 TypeScript 与 Python/Rust 进程打开同一可写数据卷。
> 3. **持锁原子摘除**：三语言执行 `deleteSession` 或失败回滚时，均在**仍持有锁的前提下**将目标目录或扁平锁文件 `rename` 至 `.delete-*` / `.delete-lock-*` 隔离路径，关闭锁后再物理删除暂存路径；**POSIX 下绝不在释放锁后 `unlink` 原锁路径**（仅 Windows 允许在 open-file rename 受限时走解锁后回退清理）。
> 4. **协作进程配置一致**：共享同一 `dataDir` 的所有同语言协作进程必须使用相同的 `lockScope`、`lockFile` 与 `layout`；OS 文件锁仅保证同一主机/同一 OS 内核可见语义，不构成 NFS/SMB 跨主机分布式锁承诺。

---

## 4. 启动期布局错配探测、大小写别名防线与 `SESSION_SCHEMA_VERSION = 7`

### 4.1 启动期 `409 storage-layout-mismatch` 防护

`createAgentServer` 在取得卷锁（如有）后、返回服务前对 `sessionsRoot` 执行一次零写入扫描：

- 配置为 `'per-session-dir'` 但发现任意非隐藏普通文件 `*.jsonl` → 立即关闭卷锁并抛出 **`409 storage-layout-mismatch`**，携带 `details: { constraint: 'storage-layout', expectedLayout: 'per-session-dir', detectedLayout: 'flat' }`。
- 配置为 `'flat'` 但发现任意非隐藏子目录包含普通文件 `journal.jsonl` → 立即关闭卷锁并抛出 **`409 storage-layout-mismatch`**，携带 `details: { constraint: 'storage-layout', expectedLayout: 'flat', detectedLayout: 'per-session-dir' }`。

### 4.2 大小写不敏感文件系统（macOS APFS / Windows NTFS）别名防线

为不破坏 ULID、大写 UUID 等现有调用方，`sessionId` 保留大小写兼容（`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`）。三语言在内存中维护基于日志底层文件身份（POSIX `(dev, ino)` / Windows 规范路径或文件索引）的反向表：

- 若会话 `'abc'` 已打开，调用 `openSession('ABC')` 或 `deleteSession('ABC')` 命中底层文件身份 → 立即以 **`409 session-already-open`** 拒绝，绝不双写或误删活会话目录。
- 若会话 `'abc'` 已关闭，调用 `openSession('ABC')` / `deleteSession('ABC')` / `forkSession('ABC')` 时，通过零副作用首行/只读预检发现权威 `session:meta.sessionId === 'abc' !== 'ABC'` → 立即以 **`404 session-not-found`** 拒绝，且不触发尾修或覆写 `index/manifest.json`，与大小写敏感的 Linux 语义 100% 一致。

### 4.3 `SESSION_SCHEMA_VERSION = 7` 零副作用版本预检与兼容边界

- **当前存储格式约定（`v0.19.0` → `v0.20.0`）**：
  - `SESSION_SCHEMA_VERSION = 7` 自 `v0.19.0` 启用，引入原生 `role: "event"` 系统事件、`delegation:<callRef>` 正式委派记录、`subtree-close:<targetId>` 持久子树终结意图及 `usage-statistics@1.0.0` 确认字段。
  - **`v0.20.0` 100% 无缝打开既有 `v0.19.0` v7 会话卷（零 `409`）**：沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 不变；TypeScript 可丢弃派生 `index/` 版本由 `6` 递增至 **`7`**（`journal-dense-v7`，新增委派轮次索引元数据，冷开自动平滑自愈重建），Python 与 Rust 维持 **`9`** 不变（内存维护 `active_delegations_by_turn`）。
- **零副作用首行预检（旧 v6 及未知版本卷）**：`openSession`、`recover`、`forkSession`、`inspectSession` 与未打开会话 `deleteSession` 在打开可写 `Journal`、修尾、写入派生索引或解析任何 `conversation:*` 记录**之前**，先以只读方式预检日志首行 `session:meta.schemaVersion`；凡 `schemaVersion !== 7`（例如 `v0.9.0`–`v0.18.0` 生成的旧 Schema v6 卷或更高未来版本），立即释放会话锁并以 **`409 session-schema-unsupported`**（`details: { found, supported: 7 }`）零副作用拒绝，**绝不误报为 `503 corrupt-session`**。`listSessionSummaries()` 对不匹配版本的卷以 `status: 'unsupported_schema'` 容错返回。
- **升级规程**：`0.x.x` 阶段不提供旧 Schema v6 → v7 的原地自动迁移层；从 `<= v0.18.0` 升级前须先停机并归档旧卷或使用独立新目录。从 `v0.19.0` 升级至 `v0.20.0` 可直接原地打开既有 v7 卷。

---

## 5. `SessionJournal` 写入、存储封装与派生索引不变量

1. **单行原子批次与有界分批提交**：每次提交编码为单行 UTF-8 JSON `{ version, seq, changes: [{ id, value }] }\n`，物理上限 **`MAX_RECORD_BYTES = 1 MiB`**（超限报 `413 record-too-large`），写入后立即 `fsync` 落盘再刷新内存视图并推送 `watch` 事件。对于超宽子树终结（`conversations.terminate()` / `ephemeral` 自动关闭）伴随大积压队列场景，运行时自动采用**零正文复制紧凑取消墓碑**并按 **`<= 512 KiB`** 有界可恢复分批落盘（首批原子落盘 `subtree-close:<targetId>` 意图屏障），杜绝合法积压触发 `413 record-too-large`。
2. **先附件后日志**：大于 `8,192` 字节的响应正文、工具原始证据、多模态图片（`> 8 KiB`）与大于 `65,536` 字节的工具参数，均先写同文件系统临时文件 → `fsync` → 原子 `rename` 至 `artifacts/<sha256>.{json|bin}`，最后才提交携带摘要引用的日志批次。孤立未引用附件不影响恢复；已引用附件缺失或 SHA-256 失配立即判定损坏。
3. **内部存储严格封装（`v0.20.0` 冻结）**：三语言公开 `Session` 句柄**严禁对外直接暴露可写 `Journal` 实例或底层可变记录表**（TypeScript 私有 `journal`、Python 私有 `_journal` 且移除公有 `journal`/`records` 属性、Rust 封装于 `pub(super) SessionCore`），确保全部持久写入严格经由受控提交边界、关闭屏障与兼容守卫执行。
4. **故障熔断**：任意 `write`/`fsync` 失败立即将当前 `Journal` 标记为 `faulted`，拒绝本次及全部后续写入（`503 storage-failed`），不沿旧内存继续推进。
5. **损坏分级**：完整区域（最后一个 `\n` 之前）的中间坏行或 UTF-8 解码错误立即以 `503 corrupt-session` 拒绝且**绝不改写原文件**；仅对可写打开时末尾无换行符的残缺尾字节按规则补换行（若批次完整合法）或 `ftruncate + fsync` 截断修复。
6. **只读模式（`readOnly: true`）与钉死只读快照**：跨进程安全点 `forkSession(pointId)`、未打开会话 `deleteSession` 静止检查、无锁 `inspectSession(sessionId)` 与 `listSessionSummaries()` 均使用单次钉死的只读文件句柄（Windows `share_mode(7)`）与 `snapshotLimitOffset`（截断至最后一个完整 `0x0a` 字节）：绝不创建目录、绝不修尾、绝不写入或覆盖 `index/`，并复用已验真的只读索引（代际轮换 `ENOENT` 时有界重试 1 次）。
7. **O(working_set) 惰性前缀冷开与可重算派生索引（TS v7 / Py & Rust v9）**：
   - `index/manifest.json`（含 `sessionId`、`schemaVersion: 7`、`initializationCommitDigest`、跨平台 `statSignals` 与 O(1) `summary`）与 `index/g/<sha256>.idx`（TypeScript `INDEX_VERSION = 7` / `VALIDATION_FAMILY = 'journal-dense-v7'`、Python `INDEX_VERSION = 9` / `journal-v7-meta`、Rust `INDEX_VERSION = 9` / `journal-v9`；含有序 `ids` + 二级元数据：`messages`［含 `event?`］/`attempts`［含 5 维可空用量、`finalFields` 与 `commitSeq`］/`calls`［含 `preparedArtifactRef`］/`requests`［含 `resultBodyArtifactRef`、`estimatedInputTokens` 与 `modelBindingHash`］及按 `(delegatorCid, delegatorTurnId)` 定向查询活跃委派所需索引元数据，始终保留最近 **2** 代防止并发轮换读空）100% 为可丢弃重建的派生缓存；
   - 暖冷开仅物化活跃工作集与末尾未索引增量，历史消息/轮次/调用记录通过钉死复用只读句柄按需 `pread` 并做浅结果水合 `readRequestResult`（`<= 2` 行 + `<= 1` 产物，绝不级联加载 `request.messages`）；`CompletionGate` Step ② 查询本轮委派复杂度严格为 **O(本轮委派数)**，零全历史 `delegation:*` 扫描与盘读；
   - 日志正文篡改（`lineDigest` 失配）立即报 `503 corrupt-session`；派生 `.idx` `valueDigest` 漂移或 `manifest.frontier.seq` 篡改则自动退回致密 `journal.jsonl` 重放（只读零写入，可写会话在 `close()` 原子覆写自愈，删除开放会话时自动跳过冗余发布），删除索引前后全部公开查询（含 `usage()` 与冻结分支读取）逐字节等价。

---

## 6. 三语言配置示例

### 场景 A：云端长驻服务（默认卷级锁 + 内聚目录）

```ts
// TypeScript
const server = await createAgentServer({
  dataDir: '/var/lib/my-app/agent-data',
  // 默认等价于: { lockScope: 'volume', lockFile: '.lock', layout: 'per-session-dir', sessionsDir: 'sessions', journalFile: 'journal.jsonl' }
  profiles, providers, registeredTools, resolveCredential,
});
```

### 场景 B：无守护进程多终端 CLI（`session` 锁 + 自定义锁名 + 无嵌套 `sessions/`）

```ts
// TypeScript
const server = await createAgentServer({
  dataDir: process.env.GROW_SESSIONS_DIR!, // 每个会话直接落盘为 <dataDir>/<sid>/{events.jsonl, artifacts/, index/, .grow.lock}
  storage: {
    lockScope: 'session',
    lockFile: '.grow.lock',
    layout: 'per-session-dir',
    sessionsDir: '',
    journalFile: 'events.jsonl',
  },
  profiles, providers, registeredTools, resolveCredential,
});
```

```python
# Python
from solaris_agent import StorageOptions, create_agent_server

server = await create_agent_server(
    data_dir=grow_sessions_dir,
    storage=StorageOptions(
        lock_scope="session",
        lock_file=".grow.lock",
        layout="per-session-dir",
        sessions_dir="",
        journal_file="events.jsonl",
    ),
    profiles=profiles,
    providers=providers,
    registered_tools=tools,
    resolve_credential=resolve_credential,
)
```

```rust
// Rust
use solaris_agent::{
    AgentServerOptions, StorageLayout, StorageLockScope, StorageOptions, create_agent_server,
};

let storage = StorageOptions::new()
    .with_lock_scope(StorageLockScope::Session)
    .with_lock_file(".grow.lock")
    .with_layout(StorageLayout::PerSessionDir)
    .with_sessions_dir("")
    .with_journal_file("events.jsonl");

let server = create_agent_server(
    AgentServerOptions::new(grow_sessions_dir, profiles, providers).with_storage(storage),
)?;
```
