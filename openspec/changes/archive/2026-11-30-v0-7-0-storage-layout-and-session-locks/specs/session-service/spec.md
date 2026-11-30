## MODIFIED Requirements

### Requirement: 数据卷单进程独占

服务 SHALL 支持通过可选的声明式 `storage` 配置控制排他锁粒度、锁文件名与会话目录组成，并在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前取得操作系统级非阻塞排他锁（携带不可继承 / `FD_CLOEXEC` 属性，进程退出含 `SIGKILL` 时由操作系统自动回收；同进程重入由进程内真实路径集合拒绝；单次 append 不得重新获取锁；此合同只保证同一操作系统文件锁语义，不构成分布式锁承诺）：
- **`lockScope`**（默认 `'volume'`）：
  - `'volume'` 模式在创建 `AgentServer` 时即持有覆盖整个 `dataDir` 的生命周期排他锁至服务关闭完成或进程退出；冲突时以 `volume-already-open`（409）与 `details: { constraint: "storage-owner" }` 拒绝，不得静默等待或写入卷内容；
  - `'session'` 模式不在创建 `AgentServer` 时持有整卷锁，允许同一操作系统下的多个独立进程共享同一 `dataDir` 并发操作互不重叠的 `Session`；仅在 `createSession`、`openSession`、`deleteSession` 及无 `pointId` 的 `forkSession` 时对目标 `Session` 持有覆盖该 `Session` 生命周期的排他锁，并在 `session.close()` 排空全部后台工作与关闭 Journal 后立即释放；冲突时以 `session-already-open`（409）与 `details: { constraint: "storage-owner", sessionId }` 拒绝，且对不存在的 `sessionId` MUST 先返回 `404 session-not-found` 而不得创建空目录或孤儿锁文件；
- **`lockFile`**（默认中性无品牌名 `'.lock'`）：允许宿主自定义合法单级文件名（UTF-8 长度 `1..=128`，严禁路径分隔符、`.`/`..`、控制字符、Windows 保留设备名及与保留目录/文件冲突），访问同一目录的协作进程 MUST 使用一致的 `lockScope` 与 `lockFile`；锁文件属于 SDK 内部资源，宿主进程内代码 SHALL NOT 直接打开或关闭锁文件；三语言加锁成功后在 POSIX 上 MUST 核对锁文件路径与当前持有句柄的 `(dev, ino)` 一致（失配重试，防止并发删除/重建引发过期 inode 双写），且 POSIX 下严禁在释放锁后 `unlink` 原锁路径；
- **目录组成与启动期布局错配防护**：支持 `layout: 'per-session-dir' | 'flat'`（默认 `'per-session-dir'`，将单会话主日志、统一内容寻址 `artifacts/`、派生 `index/` 与可选技能快照/会话锁内聚于 `<sessionsRoot>/<sessionId>/`；`'flat'` 保留同级扁平布局）、`sessionsDir`（相对 `dataDir` 的安全子路径，UTF-8 长度 `0..=256`，默认 `'sessions'`，允许 `''` 直接挂于 `dataDir` 根下）与 `journalFile`（`'per-session-dir'` 主日志单级严格小写 `.jsonl` 文件名，UTF-8 长度 `7..=128`，默认 `'journal.jsonl'`）；任何非法 `storage` 配置（含路径穿越、非法字符、未知字段、Windows 设备名、保留名冲突或在 `'flat'` 模式下指定非默认 `journalFile`）MUST 在 `createAgentServer` 阶段以 `400 invalid-server-config` 拒绝；若 `createAgentServer` 启动时探测到 `sessionsRoot` 已存在另一布局的持久化会话（`'per-session-dir'` 下发现非隐藏 `*.jsonl` 文件，或 `'flat'` 下发现 `<sid>/journal.jsonl` 子目录），MUST 立即释放已获取锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；
- **大小写不敏感文件系统别名防线**：在保留 `sessionId` 大小写兼容的前提下，服务 MUST 在内部通过日志底层文件身份（POSIX `(dev, ino)` / Windows 规范路径或文件索引）反查当前已打开或正在删除的会话；在大小写不敏感文件系统（如 macOS APFS / Windows NTFS）上，对已打开会话的大小写别名发起 `openSession` / `deleteSession` MUST 以 `409` 拒绝而不得双写或误删活会话；冷读取已关闭会话时若持久化 `session:meta.sessionId` 与请求 `sessionId` 不一致 MUST 返回 `404 session-not-found`。

#### Scenario: 第二服务打开同一卷
- **WHEN** 进程 A 以默认 `lockScope: 'volume'` 持有数据卷的中性锁文件 `.lock`，进程 B 尝试打开同一卷
- **THEN** B 在打开可写 Journal 或执行恢复前以 `409 volume-already-open`（`constraint: 'storage-owner'`）明确失败，不静默等待接管、不降级为可写且不修改该卷

#### Scenario: 同一卷的路径别名
- **WHEN** 两个进程通过不同路径表示同一数据卷并分别请求可写访问
- **THEN** OS 锁按规范化真实路径阻止第二个 owner

#### Scenario: 独立数据卷
- **WHEN** 两个进程分别打开互不相同的数据卷
- **THEN** 两个卷可分别取得 owner 并独立服务

#### Scenario: owner 正常关闭
- **WHEN** 卷 owner 关闭服务
- **THEN** 服务先完成既有 session/Journals 关闭，再释放卷生命周期锁，之后另一个进程可取得 owner 并恢复

#### Scenario: owner 进程异常退出
- **WHEN** 持锁进程异常终止（含 `SIGKILL`）
- **THEN** 操作系统回收进程锁，后续进程可显式打开并按原恢复合同校验数据；锁不代表未提交内容已持久化

#### Scenario: 多进程在 session 锁模式下共享 dataDir 并发操作不同会话并拦截同会话双开
- **WHEN** 进程 A 与进程 B 均以 `storage: { lockScope: 'session', layout: 'per-session-dir', sessionsDir: '', lockFile: '.app.lock' }` 打开同一 `dataDir`，进程 A 创建并运行会话 `S1`，进程 B 创建并运行会话 `S2` 后尝试 `openSession('S1')`
- **THEN** `S1` 与 `S2` 各自落盘于 `<dataDir>/<sid>/{journal.jsonl, artifacts/, index/, .app.lock}` 并完全无锁冲突地并发推进；进程 B 对 `S1` 的 `openSession` 以 `409 session-already-open`（`details: { constraint: 'storage-owner', sessionId: 'S1' }`）被明确拒绝；待进程 A 调用 `S1.close()` 释放会话锁后，进程 B 可立即成功接管 `S1`

#### Scenario: 非法 storage 配置被同步拒绝
- **WHEN** 宿主传入含 `..` 或绝对路径的 `sessionsDir`、含路径分隔符或与 `artifacts`/`journal.jsonl` 冲突的 `lockFile`、或在 `layout: 'flat'` 下传入非默认 `journalFile`
- **THEN** `createAgentServer` 在创建目录或获取锁之前以 `400 invalid-server-config` 明确拒绝

#### Scenario: 启动期探测到与所选 layout 冲突的遗留会话文件时拒绝启动
- **WHEN** `sessionsRoot` 下已存在旧版扁平会话文件 `<sid>.jsonl`，宿主以默认 `layout: 'per-session-dir'` 调用 `createAgentServer`（或反之目录内已有 `<sid>/journal.jsonl` 却以 `layout: 'flat'` 启动）
- **THEN** `createAgentServer` 释放任何已获取的锁并以 `409 storage-layout-mismatch`（`details: { constraint: 'storage-layout', expectedLayout, detectedLayout }`）拒绝启动，不覆盖或静默孤立既有历史会话

#### Scenario: 大小写不敏感文件系统上对已打开会话的大小写别名调用被拦截
- **WHEN** 在大小写不敏感文件系统（如 macOS APFS）的 `lockScope: 'volume'` 服务中已创建并打开会话 `abc`，随后以 `ABC` 调用 `openSession('ABC')` 或 `deleteSession('ABC')`
- **THEN** 调用均被以 `409` 拒绝（若 `abc` 已关闭则冷读取核对权威 `session:meta.sessionId` 不一致返回 `404 session-not-found`），原会话 `abc` 的句柄与磁盘日志完好无损

### Requirement: 仅删除静止 Session
`deleteSession` SHALL 仅在目标 `Session` 内 `ConversationRegistry` 中的全部 `Conversation` 均不处于 `'active'` 运行态且无未收口后台任务时允许物理清理数据卷文件与派生索引；若任一对话仍处于活跃执行态，SHALL 拒绝删除并返回结构化繁忙错误（`409 session-busy`）。对于尚未在当前服务打开的目标会话，服务 MUST 以只读方式按持久化记录判定静止边界（`pointReady`）；若持久化状态仍存在未收口活跃对话（例如崩溃残留）或未决交互，MUST 以 `409 session-busy` 拒绝删除（宿主须先显式 `open` → `recover` → `close` 后再删除）。在 `lockScope: 'session'` 模式下：
- 若目标会话正被另一进程持有，MUST 以 `409 session-already-open`（`details: { constraint: "storage-owner", sessionId }`）拒绝删除；
- 若目标会话已在当前服务打开且静止，MUST 在关闭会话与物理删除主日志及附属产物期间持续持有该会话锁，待主日志与数据清理完毕后再释放锁并清理锁文件/空目录，防止删除空窗被其他进程抢占。

#### Scenario: 子对话仍在活跃运行时拒绝删除 Session
- **WHEN** 根对话等待中而子对话 `C1` 仍处于 `'active'` 状态，宿主调用 `deleteSession`
- **THEN** 调用被拒绝并返回 `409 session-busy`，会话日志与派生索引保持完好

#### Scenario: 拒绝直接删除未打开的崩溃残留非静止会话
- **WHEN** 会话 `S_CRASH` 在轮次活跃执行期间被 `SIGKILL` 中断且当前未被打开，宿主直接调用 `deleteSession('S_CRASH')`
- **THEN** 调用被以 `409 session-busy` 拒绝且磁盘日志完好；待宿主依次执行 `openSession` → `recover` → `close` 使其回到静止边界后，`deleteSession('S_CRASH')` 成功清理

#### Scenario: session 锁模式下拒绝删除被另一进程持有的会话
- **WHEN** 进程 A 打开会话 `S1`，进程 B 在同一 `dataDir` 下调用 `deleteSession('S1')`
- **THEN** 进程 B 被以 `409 session-already-open` 拒绝，`S1` 的全部文件完好无损

### Requirement: 存储层原生跨会话安全点分叉（forkSession）
`AgentServer` SHALL 提供存储层原生的跨会话安全点分叉入口 `forkSession(sourceSessionId, options?)`（`options` 支持可选 `pointId`、`newSessionId` 与 `metadata`）：
- 目标 `newSessionId` 已存在时 MUST 以 `session-already-exists`（409）拒绝；源会话不存在时以 `session-not-found`（404）拒绝，且不得为不存在的源会话创建目录或锁文件；
- 若省略 `pointId`，源会话 MUST 处于静止安全边界（无活跃对话、无未决交互或排队指令，否则以 `409 session-busy` 拒绝）并截取当前活动分支最新安全边界；在 `lockScope: 'session'` 且当前服务未持有源会话时，MUST 非阻塞获取源会话排他锁（若被另一进程持有则以 `409 session-already-open` 拒绝），完成静态前缀读取后释放源锁；
- 若指定 `pointId`，MUST 校验其为源会话时间线上的合法安全点（不存在以 `404 safe-point-not-found` 拒绝）并精确截取截至该安全点的历史分支状态（即使源会话此后已在更晚节点继续推进）；在 `lockScope: 'session'` 且源会话被另一进程持有时，MUST 以严格只读零副作用方式解析源日志截至最后一个完整换行符的已提交前缀（绝不抢源写锁、绝不修尾、绝不写或删源派生索引），支持跨进程并发从活跃源会话的历史安全点分叉；
- 新建会话 MUST 在自身 `SessionJournal` 中持有重写后的独立权威 `session:meta.sessionId = newSessionId`（可选覆盖 `metadata`），将目标会话排他锁（`session` 模式下）原子移交给返回的 `Session` 句柄，并将被引用的内容寻址不可变附件（`<sha256>.json` 与 `<sha256>.bin`）硬链接或原子复制至新会话附件目录，使原会话与分叉会话各自独立演进且 `read_artifact` 与多模态图片完整可读。

#### Scenario: 从历史安全点分叉出独立新会话并在同一 AgentServer 内并发独立演进
- **WHEN** 会话 `S1` 完成第 1 轮（产出大体积附件并记录安全点 `P1`）与第 2 轮后，宿主调用 `server.forkSession('S1', { pointId: 'P1', newSessionId: 'S2', metadata: { branchTag: 'alt' } })`
- **THEN** `S2` 的 `view().sessionId` 精确为 `'S2'`、历史仅包含截至 `P1` 的第 1 轮记录且可正常通过 `read_artifact` 读取第 1 轮附件，`S1` 与 `S2` 随后并发提交新输入互不干扰

#### Scenario: session 锁模式下另一进程从正在活跃运行的源会话历史安全点无锁并发分叉
- **WHEN** 进程 A 以 `lockScope: 'session'` 打开并正在执行会话 `S1` 第 2 轮（已完成含大附件的第 1 轮安全点 `P1`），进程 B 在同一 `dataDir` 下调用 `forkSession('S1', { pointId: 'P1', newSessionId: 'S2' })`
- **THEN** 进程 B 无需等待或抢占 `S1` 的会话锁，零副作用读取 `S1` 至 `P1` 的历史并成功返回独立持锁的新会话 `S2`（可正常读取第 1 轮附件并提交新轮次），且进程 A 中的 `S1` 不受任何干扰继续完成第 2 轮
