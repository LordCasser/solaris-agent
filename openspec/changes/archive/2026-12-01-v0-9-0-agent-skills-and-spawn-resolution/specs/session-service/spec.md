## MODIFIED Requirements

### Requirement: 数据卷单进程独占
服务 SHALL 支持通过可选的声明式 `storage` 配置控制排他锁粒度、锁文件名与会话目录组成，并在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前取得操作系统级非阻塞排他锁（携带不可继承 / `FD_CLOEXEC` 属性，进程退出含 `SIGKILL` 时由操作系统自动回收；同进程重入由进程内真实路径集合拒绝；单次 append 不得重新获取锁；此合同只保证同一操作系统文件锁语义，不构成分布式锁承诺）：
- **`lockScope`**（默认 `'volume'`）：
  - `'volume'` 模式在创建 `AgentServer` 时即持有覆盖整个 `dataDir` 的生命周期排他锁至服务关闭完成或进程退出；冲突时以 `volume-already-open`（409）与 `details: { constraint: "storage-owner" }` 拒绝，不得静默等待或写入卷内容；
  - `'session'` 模式不在创建 `AgentServer` 时持有整卷锁，允许同一操作系统下的多个独立进程共享同一 `dataDir` 并发操作互不重叠的 `Session`；仅在 `createSession`、`openSession`、`deleteSession` 及无 `pointId` 的 `forkSession` 时对目标 `Session` 持有覆盖该 `Session` 生命周期的排他锁，并在 `session.close()` 排空全部后台工作与关闭 Journal 后立即释放；冲突时以 `session-already-open`（409）与 `details: { constraint: "storage-owner", sessionId }` 拒绝，且对不存在的 `sessionId` MUST 先返回 `404 session-not-found` 而不得创建空目录或孤儿锁文件；
- **`lockFile`**（默认中性无品牌名 `'.lock'`）：允许宿主自定义合法单级文件名（UTF-8 长度 `1..=128`，严禁路径分隔符、`.`/`..`、控制字符、Windows 保留设备名及与保留目录/文件［含数据卷级隐藏技能 Blob 目录 `'.skill-blobs'` 及其 SQLite sidecar `-journal`/`-wal`/`-shm`，覆盖 `volume` 与 `session` 两种锁粒度］冲突），访问同一目录的协作进程 MUST 使用一致的 `lockScope` 与 `lockFile`；锁文件属于 SDK 内部资源，宿主进程内代码 SHALL NOT 直接打开或关闭锁文件；三语言加锁成功后在 POSIX 上 MUST 核对锁文件路径与当前持有句柄的 `(dev, ino)` 一致（失配重试，防止并发删除/重建引发过期 inode 双写），且 POSIX 下严禁在释放锁后 `unlink` 原锁路径；
- **目录组成与启动期布局错配防护**：支持 `layout: 'per-session-dir' | 'flat'`（默认 `'per-session-dir'`，将单会话主日志、统一内容寻址 `artifacts/`、派生 `index/` 与可选轻量 `skills.json` 清单/会话锁内聚于 `<sessionsRoot>/<sessionId>/`；`'flat'` 保留同级扁平布局；共享内容寻址技能正文存放于 `<dataDir>/.skill-blobs/`，被会话列表与布局探测自动跳过）、`sessionsDir`（相对 `dataDir` 的安全子路径，UTF-8 长度 `0..=256`，默认 `'sessions'`，允许 `''` 直接挂于 `dataDir` 根下；首段大小写不敏感严禁为 `'.skill-blobs'`）与 `journalFile`（`'per-session-dir'` 主日志单级严格小写 `.jsonl` 文件名，UTF-8 长度 `7..=128`，默认 `'journal.jsonl'`）；任何非法 `storage` 配置（含路径穿越、非法字符、未知字段、Windows 设备名、保留名冲突、`.skill-blobs` 冲突或在 `'flat'` 模式下指定非默认 `journalFile`）MUST 在 `createAgentServer` 阶段以 `400 invalid-server-config` 拒绝；若 `createAgentServer` 启动时探测到 `sessionsRoot` 已存在另一布局的持久化会话（`'per-session-dir'` 下发现非隐藏 `*.jsonl` 文件，或 `'flat'` 下发现 `<sid>/journal.jsonl` 子目录），MUST 立即释放已获取锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；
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
- **WHEN** 宿主传入含 `..` 或绝对路径或首段为 `.skill-blobs` 的 `sessionsDir`、含路径分隔符或与 `artifacts`/`journal.jsonl`/`.skill-blobs` 冲突的 `lockFile`、或在 `layout: 'flat'` 下传入非默认 `journalFile`
- **THEN** `createAgentServer` 在创建目录或获取锁之前以 `400 invalid-server-config` 明确拒绝

#### Scenario: 启动期探测到与所选 layout 冲突的遗留会话文件时拒绝启动
- **WHEN** `sessionsRoot` 下已存在旧版扁平会话文件 `<sid>.jsonl`，宿主以默认 `layout: 'per-session-dir'` 调用 `createAgentServer`（或反之目录内已有 `<sid>/journal.jsonl` 却以 `layout: 'flat'` 启动）
- **THEN** `createAgentServer` 释放任何已获取的锁并以 `409 storage-layout-mismatch`（`details: { constraint: 'storage-layout', expectedLayout, detectedLayout }`）拒绝启动，不覆盖或静默孤立既有历史会话

#### Scenario: 大小写不敏感文件系统上对已打开会话的大小写别名调用被拦截
- **WHEN** 在大小写不敏感文件系统（如 macOS APFS）的 `lockScope: 'volume'` 服务中已创建并打开会话 `abc`，随后以 `ABC` 调用 `openSession('ABC')` 或 `deleteSession('ABC')`
- **THEN** 调用均被以 `409` 拒绝（若 `abc` 已关闭则冷读取核对权威 `session:meta.sessionId` 不一致返回 `404 session-not-found`），原会话 `abc` 的句柄与磁盘日志完好无损

#### Scenario: 卷级 .skill-blobs 与 sessionsDir='' 和 session 锁多进程共享无冲突
- **WHEN** 两个独立进程以 `storage: { lockScope: 'session', sessionsDir: '' }` 共享同一 `dataDir` 并发创建含技能的会话 S1、S2 并列举会话
- **THEN** 两进程无锁并发幂等写入 `<dataDir>/.skill-blobs/<sha256>.md` 且 `listSessions` / 布局探测自动跳过 `.skill-blobs`

### Requirement: Session 实现依赖和显式重绑定
`Session` SHALL 采用 `SESSION_SCHEMA_VERSION = 6` 与收缩至**纯结构契约不变量**的实现指纹 descriptor `version = 6`：
- **活动分支统一 `seedProfileIds` 与 `boundModels`**：`seedProfileIds` 恒为 `{ rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }`（含活动分支已关闭对话，不混入已 `rewind` 冷冻分支），`boundModels` 恒为 `{ p.models.default | p ∈ seedProfiles } ∪ { 当前活动分支对话的 activeBinding.model }`（不含尚未生效的排队指令模型，避免取消/回收排队输入导致假漂移）及其各自 `modelBindingHash`。仅哈希可达 Profile 的结构字段：核心静态工具结构定义（不含软文案 `description`/`usagePrompt`）、`toolPool`、完成门控结构（`mode`/`outputSchema`/`hasValidate`/`hasSettlePolicy`）、`retention`、`delegation` 结构开关（不含增量 `allowedProfiles`）、`toolScheduling`、`background`、`humanInteraction`（不含软超时 `askTimeoutMs`/`approvalTimeoutMs`）与 `taskBoard`；**显式剔除** `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、未使用的增量 `models.allowed`/`defaultEffort`/`maxOutputTokens`、增量 `settlePresets`/`maxSettleBounces`、`server.skills` 与动态 `toolGroups`；
- **原子绑定对账与 `rewind` 门禁**：首次在活动分支引入新 `profileKey`、任意原子提交变更了 `activeBinding.model`（对称覆盖 `M1 -> M2` 与切回 `M2 -> M1`）且重算后 `nextHash !== currentAvailableHash`、或执行 `rewind(pointId)` 切换分支时，三语言 MUST 在同一原子事务内同步对账更新 `BINDING_KEY` 与 `currentAvailableHash`（`rewind` 前核验目标分支结构与引用有效性，防止回退至离线漂移冷冻分支被误判兼容）；`forkSession` 复制源会话轻量 `skills.json` 与全部必填 `continuation.digest` 产物文件，且历史 `p1.` 续读按字面值匹配不受新 `sessionId` 影响；
- **旧持久格式显式版本拒绝**：`openSession`、`forkSession` 与未打开会话只读 `deleteSession` 在加载 `Journal` 后 MUST **最先校验 `session:meta.schemaVersion !== 6`**（覆盖 `< 6` 如 `v0.8.0` 的 `schemaVersion = 5` 与未来 `> 6`，严格早于任何 `conversation:*` 解析），不匹配时立即以独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 6 }`）明确拒绝，严禁误报 `503 corrupt-session`；
- **兼容判定公式与精确引用完整性守卫**：`compatible = (boundHash === availableHash) && referentialIntegrityOk`。修改软提示词、知识技能配置、软配额或新增未使用的模型/预设/技能 SHALL NOT 触发 `409 implementation-incompatible`；`openSession`、`recover` 与 `rebind` MUST 对活动分支对话及排队指令执行精确引用完整性校验（`profileKey ∈ surface.profiles`、`activeBinding.model ∈ surface.modelCatalog` 且满足 `models.allowed`、非空 `activeBinding.instructionPreset ∈ profile.instructionPresets`、非空 `activeBinding.settlePreset ∈ profile.completion.settlePresets`），并在 `implementationInfo()` 暴露缺失诊断；
- **进程内显式热更新同步推进（严禁洗白冷开漂移）**：当宿主在运行中主动调用 `server.updateSurface(...)` 导致结构指纹变化时，仅对更新前**已处于 `compatible === true`** 的已打开会话，在已持有的会话 `commitMutex` 下同步追加落盘最新 `BINDING_KEY`（单会话写入失败通过返回值 `bindingFailures` 逐会话报告，保留原指纹）；原本在冷开时已处于 `compatible === false` 的漂移会话 SHALL NOT 被 `updateSurface` 自动推进，仍须显式 `rebind()`；若 `updateSurface` 仅修改软内容（结构指纹不变），零 `BINDING_KEY` 写入；
- **冷重启结构漂移门禁保持不变**：进程冷重启经 `openSession` 探测到结构指纹漂移或实际引用缺失时，已打开的 `Session` 保持 `compatible: false`、历史可读与通用取消可用，SHALL NOT 静默恢复在途步骤；宿主在全部 `Conversation` 处于静止边界时调用显式 `rebind({ expectedCommitSeq, expectedHash })` 验证结构与引用完整性均成立后原子更新绑定指纹（若引用缺失分别报 `404 profile-not-found`、`400 invalid-model`、`400 invalid-instruction-preset` 或 `400 invalid-settle-preset`）。

#### Scenario: 会话静止边界执行显式 rebind 后无缝接纳新轮次
- **WHEN** 宿主冷重启并升级核心工具结构定义导致指纹变化，确认会话静止后调用 `rebind` 并传入匹配的 `expectedCommitSeq`
- **THEN** 绑定指纹原子更新，历史已提交记录保持不变，后续新输入按新绑定正常执行

#### Scenario: 动态 MCP 组离线重启保持兼容，进程内核心热更同步落盘不自锁且不洗白冷开漂移会话，v0.7 旧日志报 409 session-schema-unsupported
- **WHEN** 用例 A：会话 S1 含 `mcp:github` 跑完一轮后重启且未加载 `mcp:github` 冷开；用例 B：空闲且 `compatible: true` 的 S2 经历核心结构 `updateSurface` 变更后直接提交新轮次并重启，而冷开已 `compatible: false` 的 S3 同时在场；用例 C：尝试打开 `schemaVersion < 6` 的旧日志（如 v0.7 的 4 或 v0.8 的 5）
- **THEN** 用例 A 中 S1 保持 `compatible: true`；用例 B 中 S2 的 `BINDING_KEY` 同步落盘、提交与重启均保持 `compatible: true`，而 S3 保持 `compatible: false` 不被洗白；用例 C 明确返回 `409 session-schema-unsupported`（`supported: 6`）

#### Scenario: 软内容与技能增量更新冷开零 409，rewind+spawn 保持活动分支一致，结构/已绑定模型/在用预设漂移仍精确拦截
- **WHEN** 会话 S1 绑定 `instructionPreset: 'strict'`、经 `Directive` 切换至 `models.allowed` 中非默认模型 `M2`、在安全点 P1 后派生子对话再 `rewind(P1)` 派生另一子对话；重启后版本 A 仅新增 10 张技能卡、修改 `instructions`/`workspaceInstructions`/`limits` 并新增 `models.allowed` 与 `delegation.allowedProfiles`；版本 B 更改 `M2` 的 provider `endpoint`、修改核心工具 `parameters` Schema 或删除 `strict` 预设
- **THEN** 版本 A 冷开 S1 保持 `compatible: true` 且可直接继续推进（`rewind` + `spawn` 不误报 409）；版本 B 冷开 S1 精确标记 `compatible: false`（删除 `strict` 时 `rebind` 返回 `400 invalid-instruction-preset`）

### Requirement: 绑定切换与输入冻结
`Session` 与各 `Conversation` SHALL 支持在不重建会话的前提下显式重绑（`rebind`）、热刷新 `HostSurface` 或切换声明式绑定配置。核心配置（`providers`/`profiles`/`coreTools`/`skills`/`workspaceInstructions`）与会话技能快照（`pinnedSkillSnapshot`）在**轮次接纳（Turn Start）时**锁定快照贯穿全轮，防止轮次中途核心策略或 Layer 3 技能快照突变；动态 `toolGroups` 与三层会话覆盖层在每次 `BoundaryCommit` 生效；已经冻结落盘的模型请求快照 MUST 保持其出生时的模型身份、系统提示词与激活工具 Schema 不变，且各对话的工具集合始终受其 `toolPool`（默认 `'locked'`，或业务声明的 `'dynamic'`）与三层会话覆盖栈约束。

#### Scenario: 轮次边界切换 Profile 不篡改已冻结历史请求
- **WHEN** 宿主在对话运行期间调用 `server.updateSurface` 更新 `skills`（`refreshOpenSessionSkills: true`）、核心 `completion.mode` 与动态工具组，随后对话结束本轮并开启下一轮
- **THEN** 进行中的轮次保持原核心策略、原 `pinnedSkillSnapshot` 与已冻结历史请求不变（动态工具组在下次 `BoundaryCommit` 生效），新一轮接纳时采用更新后的快照
