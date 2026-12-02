## MODIFIED Requirements

### Requirement: 数据卷单进程独占
服务 SHALL 支持通过可选的声明式 `storage` 配置控制排他锁粒度、锁文件名与会话目录组成，并在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前取得操作系统级非阻塞排他锁（携带不可继承 / `FD_CLOEXEC` 属性，进程退出含 `SIGKILL` 时由操作系统自动回收；同进程重入由进程内真实路径集合拒绝；单次 append 不得重新获取锁；此合同只保证同一操作系统文件锁语义，不构成分布式锁承诺）：
- **`lockScope`**（默认 `'volume'`）：
  - `'volume'` 模式在创建 `AgentServer` 时即持有覆盖整个 `dataDir` 的生命周期排他锁至服务关闭完成或进程退出；冲突时以 `volume-already-open`（409）与 `details: { constraint: "storage-owner" }` 拒绝，不得静默等待或写入卷内容；
  - `'session'` 模式不在创建 `AgentServer` 时持有整卷锁，允许同一操作系统下的多个独立进程共享同一 `dataDir` 并发操作互不重叠的 `Session`；仅在 `createSession`、`openSession`、`deleteSession` 及无 `pointId` 的 `forkSession` 时对目标 `Session` 持有覆盖该 `Session` 生命周期的排他锁，并在 `session.close()` 排空全部后台工作与关闭 Journal 后立即释放；冲突时以 `session-already-open`（409）与 `details: { constraint: "storage-owner", sessionId }` 拒绝，且对不存在的 `sessionId` MUST 先返回 `404 session-not-found` 而不得创建空目录或孤儿锁文件；
- **`lockFile`**（默认中性无品牌名 `'.lock'`）：允许宿主自定义合法单级文件名（UTF-8 长度 `1..=128`，严禁路径分隔符、`.`/`..`、控制字符、Windows 保留设备名及与保留目录/文件［`artifacts`、`index`、`journalFile` 及其 SQLite sidecar `-journal`/`-wal`/`-shm`］冲突），访问同一目录的协作进程 MUST 使用一致的 `lockScope` 与 `lockFile`；锁文件属于 SDK 内部资源，宿主进程内代码 SHALL NOT 直接打开或关闭锁文件；三语言加锁成功后在 POSIX 上 MUST 核对锁文件路径与当前持有句柄的 `(dev, ino)` 一致（失配重试，防止并发删除/重建引发过期 inode 双写），且 POSIX 下严禁在释放锁后 `unlink` 原锁路径；
- **纯自包含目录组成与启动期布局错配防护**：支持 `layout: 'per-session-dir' | 'flat'`（默认 `'per-session-dir'`，将单会话主日志、统一内容寻址 `artifacts/`、可丢弃派生 `index/` 与可选会话锁 100% 自包含内聚于 `<sessionsRoot>/<sessionId>/`，不再创建 `<dataDir>/.skill-blobs/` 或任何每会话 `skills.json`；`'flat'` 保留同级扁平布局；`deleteSession` 保留对历史遗留 `<sid>.skills.json` / `<sid>/skills.json` 的尽力清理）、`sessionsDir`（相对 `dataDir` 的安全子路径，UTF-8 长度 `0..=256`，默认 `'sessions'`，允许 `''` 直接挂于 `dataDir` 根下作为一等支持布局）与 `journalFile`（`'per-session-dir'` 主日志单级严格小写 `.jsonl` 文件名，UTF-8 长度 `7..=128`，默认 `'journal.jsonl'`）；任何非法 `storage` 配置（含路径穿越、非法字符、未知字段、Windows 设备名、保留名冲突或在 `'flat'` 模式下指定非默认 `journalFile`）MUST 在 `createAgentServer` 阶段以 `400 invalid-server-config` 拒绝；若 `createAgentServer` 启动时探测到 `sessionsRoot` 已存在另一布局的持久化会话（`'per-session-dir'` 下发现非隐藏 `*.jsonl` 文件，或 `'flat'` 下发现 `<sid>/journal.jsonl` 子目录），MUST 立即释放已获取锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；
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
- **THEN** `S1` 与 `S2` 各自 100% 自包含落盘于 `<dataDir>/<sid>/{journal.jsonl, artifacts/, index/, .app.lock}`（零 `.skill-blobs/` 与 `skills.json`）并完全无锁冲突地并发推进；进程 B 对 `S1` 的 `openSession` 以 `409 session-already-open`（`details: { constraint: 'storage-owner', sessionId: 'S1' }`）被明确拒绝；待进程 A 调用 `S1.close()` 释放会话锁后，进程 B 可立即成功接管 `S1`

#### Scenario: 非法 storage 配置被同步拒绝
- **WHEN** 宿主传入含 `..` 或绝对路径的 `sessionsDir`、含路径分隔符或与 `artifacts`/`index`/`journal.jsonl` 冲突的 `lockFile`、或在 `layout: 'flat'` 下传入非默认 `journalFile`
- **THEN** `createAgentServer` 在创建目录或获取锁之前以 `400 invalid-server-config` 明确拒绝

#### Scenario: 启动期探测到与所选 layout 冲突的遗留会话文件时拒绝启动
- **WHEN** `sessionsRoot` 下已存在旧版扁平会话文件 `<sid>.jsonl`，宿主以默认 `layout: 'per-session-dir'` 调用 `createAgentServer`（或反之目录内已有 `<sid>/journal.jsonl` 却以 `layout: 'flat'` 启动）
- **THEN** `createAgentServer` 释放任何已获取的锁并以 `409 storage-layout-mismatch`（`details: { constraint: 'storage-layout', expectedLayout, detectedLayout }`）拒绝启动，不覆盖或静默孤立既有历史会话

#### Scenario: 大小写不敏感文件系统上对已打开会话的大小写别名调用被拦截
- **WHEN** 在大小写不敏感文件系统（如 macOS APFS）的 `lockScope: 'volume'` 服务中已创建并打开会话 `abc`，随后以 `ABC` 调用 `openSession('ABC')` 或 `deleteSession('ABC')`
- **THEN** 调用均被以 `409` 拒绝（若 `abc` 已关闭则冷读取核对权威 `session:meta.sessionId` 不一致返回 `404 session-not-found`），原会话 `abc` 的句柄与磁盘日志完好无损

#### Scenario: 卷级 .skill-blobs 与 sessionsDir='' 和 session 锁多进程共享无冲突
- **WHEN** 两个独立进程以 `storage: { lockScope: 'session', sessionsDir: '' }` 共享同一 `dataDir` 并发创建含技能的会话 S1、S2 并随后删除 S1
- **THEN** 数据卷中不创建 `.skill-blobs/` 或任何每会话 `skills.json`（技能由内存 `SkillLoader` / `HostSurface.skills` 提供），`listSessions` 准确返回各自会话，删除 S1 后卷内零任何 S1 残留（若存在旧版遗留 `skills.json` 亦一并清理）

### Requirement: Session 实现依赖和显式重绑定
`Session` SHALL 采用 `SESSION_SCHEMA_VERSION = 6` 与收缩至**纯结构契约不变量**的实现指纹 descriptor `version = 6`：
- **活动分支统一 `seedProfileIds` 与 `boundModels`**：`seedProfileIds` 恒为 `{ rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }`（含活动分支已关闭对话，不混入已 `rewind` 冷冻分支），`boundModels` 恒为 `{ p.models.default | p ∈ seedProfiles } ∪ { 当前活动分支对话的 activeBinding.model }`（不含尚未生效的排队指令模型，避免取消/回收排队输入导致假漂移）及其各自 `modelBindingHash`。仅哈希可达 Profile 的结构字段：核心静态工具结构定义（不含软文案 `description`/`usagePrompt`）、`toolPool`、完成门控结构（`mode`/`outputSchema`/`hasValidate`/`hasSettlePolicy`）、`retention`、`delegation` 结构开关（不含增量 `allowedProfiles`）、`toolScheduling`、`background`、`humanInteraction`（不含软超时 `askTimeoutMs`/`approvalTimeoutMs`）与 `taskBoard`；**显式剔除** `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、未使用的增量 `models.allowed`/`defaultEffort`/`maxOutputTokens`、增量 `settlePresets`/`maxSettleBounces`、`server.skills` 与动态 `toolGroups`；
- **原子绑定对账与 `rewind` 门禁**：首次在活动分支引入新 `profileKey`、任意原子提交变更了 `activeBinding.model`（对称覆盖 `M1 -> M2` 与切回 `M2 -> M1`）且重算后 `nextHash !== currentAvailableHash`、或执行 `rewind(pointId)` 切换分支时，三语言 MUST 在同一原子事务内同步对账更新 `BINDING_KEY` 与 `currentAvailableHash`（`rewind` 前核验目标分支结构与引用有效性，防止回退至离线漂移冷冻分支被误判兼容）；`forkSession` 复制全部必填附件与 `continuation.digest` 产物文件（零 `skills.json` 复制），且历史 `p1.` 续读按字面值匹配不受新 `sessionId` 影响；
- **旧持久格式显式版本拒绝**：`openSession`、`forkSession` 与未打开会话只读 `deleteSession` 在加载 `Journal` 后 MUST **最先校验 `session:meta.schemaVersion !== 6`**（覆盖 `< 6` 与 `> 6`，严格早于任何 `conversation:*` 解析），不匹配时立即以独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 6 }`）明确拒绝，严禁误报 `503 corrupt-session`；既有 v6 目录中若残留历史 `skills.json` 文件，打开时静默忽略以保障与 `0.9.0`/`0.10.x` 会话卷无缝兼容；
- **兼容判定公式与精确引用完整性守卫**：`compatible = (boundHash === availableHash) && referentialIntegrityOk`。修改软提示词、知识技能配置、软配额或增删改 `SkillLoader`/`HostSurface.skills` SHALL NOT 触发 `409 implementation-incompatible`；`openSession`、`recover` 与 `rebind` MUST 对活动分支对话及排队指令执行精确引用完整性校验（`profileKey ∈ surface.profiles`、`activeBinding.model ∈ surface.modelCatalog` 且满足 `models.allowed`、非空 `activeBinding.instructionPreset ∈ profile.instructionPresets`、非空 `activeBinding.settlePreset ∈ profile.completion.settlePresets`），并在 `implementationInfo()` 暴露缺失诊断；
- **进程内显式热更新同步推进与冷重启门禁**：当 `server.updateSurface(...)` 导致结构指纹变化时，仅对更新前已 `compatible === true` 的已打开会话同步推进 `BINDING_KEY`（冷开已漂移会话不被洗白，仍须静止边界显式 `rebind`）。

#### Scenario: 会话静止边界执行显式 rebind 后无缝接纳新轮次
- **WHEN** 宿主冷重启并升级核心工具结构定义导致指纹变化，确认会话静止后调用 `rebind` 并传入匹配的 `expectedCommitSeq`
- **THEN** 绑定指纹原子更新，历史已提交记录保持不变，后续新输入按新绑定正常执行

#### Scenario: 动态 MCP 组离线重启保持兼容，进程内核心热更同步落盘不自锁且不洗白冷开漂移会话，v0.7 旧日志报 409 session-schema-unsupported
- **WHEN** 用例 A：会话 S1 含 `mcp:github` 跑完一轮后重启且未加载 `mcp:github` 冷开；用例 B：空闲且 `compatible: true` 的 S2 经历核心结构 `updateSurface` 变更后直接提交新轮次并重启，而冷开已 `compatible: false` 的 S3 同时在场；用例 C：尝试打开 `schemaVersion < 6` 的旧日志（如 v0.7 的 4 或 v0.8 的 5）
- **THEN** 用例 A 中 S1 保持 `compatible: true`；用例 B 中 S2 的 `BINDING_KEY` 同步落盘、提交与重启均保持 `compatible: true`，而 S3 保持 `compatible: false` 不被洗白；用例 C 明确返回 `409 session-schema-unsupported`（`supported: 6`）

#### Scenario: 软内容与技能增量更新冷开零 409，rewind+spawn 保持活动分支一致，结构/已绑定模型/在用预设漂移仍精确拦截
- **WHEN** 会话 S1 绑定 `instructionPreset: 'strict'`、经 `Directive` 切换至 `models.allowed` 中非默认模型 `M2`、在安全点 P1 后派生子对话再 `rewind(P1)` 派生另一子对话；重启后版本 A 经 `SkillLoader` 增删改技能、修改 `instructions`/`workspaceInstructions`/`limits` 并新增 `models.allowed` 与 `delegation.allowedProfiles`（含目录残留旧 `skills.json` 场景）；版本 B 更改 `M2` 的 provider `endpoint`、修改核心工具 `parameters` Schema 或删除 `strict` 预设
- **THEN** 版本 A 冷开 S1 保持 `compatible: true` 且可直接继续推进（`rewind` + `spawn` 不误报 409）；版本 B 冷开 S1 精确标记 `compatible: false`（删除 `strict` 时 `rebind` 返回 `400 invalid-instruction-preset`）

### Requirement: 绑定切换与输入冻结
`Session` 与各 `Conversation` SHALL 支持在不重建会话的前提下显式重绑（`rebind`）、热刷新 `HostSurface`（含 `SkillLoader` 重载）或切换声明式绑定配置。核心配置（`providers`/`profiles`/`coreTools`/`skills`/`workspaceInstructions`）在**轮次接纳（Turn Start）时**通过锁定不可变 `HostSurfaceSnapshot` 内存指针贯穿全轮，防止轮次中途核心策略或 Layer 3 技能正文突变；动态 `toolGroups` 与三层会话覆盖层在每次 `BoundaryCommit` 生效；已经冻结落盘的模型请求快照 MUST 保持其出生时的模型身份、系统提示词与激活工具 Schema 不变，且各对话的工具集合始终受其 `toolPool`（默认 `'locked'`，或业务声明的 `'dynamic'`）与三层会话覆盖栈约束。

#### Scenario: 轮次边界切换 Profile 不篡改已冻结历史请求
- **WHEN** 宿主在对话运行期间通过 `SkillLoader.reload()` 或 `server.updateSurface` 更新 `skills`、核心 `completion.mode` 与动态工具组，随后对话结束本轮并开启下一轮
- **THEN** 进行中的轮次保持 Turn-Start 锁定的 `HostSurfaceSnapshot` 与已冻结历史请求不变（动态工具组在下次 `BoundaryCommit` 生效），新一轮接纳时自动采用更新后的内存快照

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 15 类事件族，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（区分 `text` 与 `reasoning`）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、工具状态变更（`tool`，不含完整参数与结果大载荷）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（摘要上限 512 字符，零日志落盘），以及成对的上下文压缩起止通知：`compaction_started` 与 `compaction_settled`（凡已发出 `compaction_started` 即使被抢占取消也 MUST 成对发出 `compaction_settled`）；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`（携带 `{ type: "tools_changed", conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`）；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface`（含 `profiles` 权限变更）或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话（含 `ephemeral`、不含 `closed`）推送有界瞬态事件 **`skills_changed`**（携带 `{ type: "skills_changed", conversationId, generation, addedSkills, removedSkills, updatedSkills }`，数组按 ASCII 排序，不含技能正文或宿主磁盘路径，计入统一 128 条 / 1 MiB 观察缓冲预算）；
7. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具（及可选 `task_board` 更新），宿主以 `conversationId: 'C1'` 订阅 `watch`
- **THEN** 订阅流首帧收到 `snapshot`，随后仅精确收到 `C1` 的 `turn_started`、`delta`、`tool`、`tool_progress`（及可选 `task_board`）与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

#### Scenario: 动态加载或会话禁用 MCP 工具组时观察流按对话即时收到有界 tools_changed 事件
- **WHEN** 宿主已订阅 `session.watch({ conversationId: 'main' })`，随后调用 `server.updateSurface({ toolGroups: { 'mcp:github': ... } })` 再调用 `session.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } })`
- **THEN** 观察流依次收到两条带 `conversationId: 'main'` 及递增 `generation`/`overridesRev` 的 `tools_changed` 瞬态事件（前者含 `addedGroups: ['mcp:github']`，后者含 `disabledGroups: ['mcp:github']`），且不泄露任何外部命令或凭证

#### Scenario: SkillLoader 变动仅向受影响对话推送 skills_changed 且遵守观察范围与缓冲预算
- **WHEN** 会话内对话 C1 允许 `domain/*`、对话 C2 仅允许 `ops/*`，宿主分别订阅 C1 与 C2 的 `watch`，随后 `SkillLoader` 监测到 `domain/rust/SKILL.md` 正文或元数据更新并重载
- **THEN** C1 观察流收到 `{ type: "skills_changed", conversationId: "C1", generation, addedSkills: [], removedSkills: [], updatedSkills: ["domain/rust"] }`，C2 观察流零噪音事件

#### Scenario: 慢消费者超出缓冲预算收到带 lastCommitSeq 的 slow-observer 并重连恢复
- **WHEN** 观察者停止读取使待交付事件超出有界缓冲上限
- **THEN** 观察流抛出 `slow-observer` 错误且 `details.lastCommitSeq` 精确等于该观察者最后成功接收的已提交序号；重新调用 `watch` 立即获得最新 `snapshot`

### Requirement: Session metadata 原子创建与读取
`Session` SHALL 支持通过 `SessionJournal` 原子创建、合并更新与读取会话级透明 `metadata`（含业务方自定义标题、归属标签、模式或恢复态等纯 JSON 键值；三语言 `Session.view()`、`SessionInspector.view()` 与 `listSessionSummaries()` 均直接返回最新已提交 `metadata` 与派生 `updatedAt` 快照，SDK SHALL NOT 对 `metadata` 执行内置访问控制拦截）：
- **原子更新原语 `session.updateMetadata(patch, options?)`（Python/Rust `update_metadata`）**：
  - 仅限已打开的可写 `Session` 调用（在获取 `commitMutex` 前后均校验打开状态，已关闭报 `503 session-closed`；允许在活跃轮次运行中与 `implementationIncompatible` 漂移态调用，经标准时间线提交路径在短 `commitMutex` 下原子追加 `session:meta` 提交［推进 `branch.head`，不发安全点，不发任何 `WatchStream` 事件］，不要求会话静止）；
  - `patch` MUST 为可持久化普通 JSON 对象（非法值含 TS `undefined` 一律报 `400 invalid-input`），采用**顶层键 Merge-Patch**（非 `null` 设置/覆盖，显式 `null` 删除该顶层键，未提及键保留，嵌套对象整体替换且嵌套对象内部的 `null` 值原样保留）；合并后若为空对象则清除 `session:meta.metadata` 并返回 `undefined`/`None`，否则校验合并结果紧凑 UTF-8 JSON 字节长度 **`<= 16,384`（16 KiB）**（超限报 `400 invalid-input { field: "metadata", maxBytes: 16384 }`）；
  - **空变更零落盘短路**：若合并结果与当前 `session:meta.metadata` 规范等价（不含将历史 `{}` 归一化清除的情形）且未启用 `touchUpdatedAt`，MUST 零日志写入直接返回当前快照副本；若 `touchUpdatedAt === true`，即使 `patch` 为 `{}` 或删除不存在的键仍写入单条 `session:meta` 提交以推进 `updatedAt`；
  - **`updatedAt` 语义**：`options.touchUpdatedAt` 缺省 **`false`**（保持现有 `session:meta.updatedAt` 不变，避免后台元更新扰动对话活跃排序）；传入 `true` 时同步更新 `session:meta.updatedAt` 并由 `Session.view()` / `computeSummary()` / `manifest.summary` / 尾部增量推进即时可见；
  - **严格隔离 `Conversation.metadata`**：`Session.updateMetadata` SHALL NOT 修改任何 `conversation:<cid>.metadata`（保护对话出生隔离边界与并发工具上下文稳定）；
  - **跨 `rewind` 与 `forkSession` 一致性**：`rewind(pointId)` MUST 在 `forkNode` 原子批次内保留实时会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`（仅从目标安全点恢复 `foregroundConversationId`）；`forkSession` 省略 `options.metadata` 时继承切点处已提交的 `session:meta.metadata`（无 `pointId` 头部切点包含最新 `updateMetadata` 与 `rewind` 保留态，指定 `pointId` 切点精确截取历史），传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata` 而 SHALL NOT 覆写新会话 `conversation:<root>.metadata`。

#### Scenario: 宿主利用透明 metadata 存储业务归属并直接读取
- **WHEN** 宿主在 `createSession` 时传入 `{ tenantId: 't-1', ownerId: 'u-9' }` 并随后调用 `view()` 或 `listSessionSummaries()`
- **THEN** SDK 原样持久化并返回该 `metadata` 快照，供宿主层自行执行多租户过滤与鉴权

#### Scenario: 活跃会话原子合并更新与删键 metadata、空变更零落盘、不污染 Conversation.metadata 且经 rewind 与无锁摘要实时可见
- **WHEN** 宿主以 `{ tenantId: 't-1', title: 'Old' }` 创建会话并运行一轮，随后在会话运行或空闲时先后调用 `updateMetadata({ title: 'New', nested: { keepNull: null } })`、`updateMetadata({ title: 'New' })`（空变更）、`updateMetadata({ nested: null })`（删键），再执行 `rewind(p1)` 并通过 `Session.view()`、`listSessionSummaries()`、`inspectSession().view()` 与头部 `forkSession` 查询
- **THEN** 首次更新落盘（零 `WatchStream` 事件）、保留嵌套 `{ keepNull: null }`、`Conversation.metadata` 仍精确保持 `{ tenantId: 't-1', title: 'Old' }` 且 `updatedAt` 默认不变；第二次空变更零日志 `commitSeq` 增长；删键后 `nested` 消失且 `rewind(p1)` 与其后头部 `forkSession` 均完整保留 `{ tenantId: 't-1', title: 'New' }`；冷热态 `Session.view()`、`listSessionSummaries()` 与 `inspectSession().view()` 均 O(1) 返回最新 `metadata` 与 `updatedAt`

### Requirement: 存储层原生跨会话安全点分叉（forkSession）
`AgentServer` SHALL 提供存储层原生的跨会话安全点分叉入口 `forkSession(sourceSessionId, options?)`（`options` 支持可选 `pointId`、`newSessionId` 与 `metadata`）：
- 目标 `newSessionId` 已存在时 MUST 以 `session-already-exists`（409）拒绝；源会话不存在时以 `session-not-found`（404）拒绝，且不得为不存在的源会话创建目录或锁文件；
- 若省略 `pointId`，源会话 MUST 处于静止安全边界（无活跃对话、无未决交互或排队指令，否则以 `409 session-busy` 拒绝）并截取当前活动分支最新安全边界；在 `lockScope: 'session'` 且当前服务未持有源会话时，MUST 非阻塞获取源会话排他锁（若被另一进程持有则以 `409 session-already-open` 拒绝），完成静态前缀读取后释放源锁；
- 若指定 `pointId`，MUST 校验其为源会话时间线上的合法安全点（不存在以 `404 safe-point-not-found` 拒绝）并精确截取截至该安全点的历史分支状态（即使源会话此后已在更晚节点继续推进）；在 `lockScope: 'session'` 且源会话被另一进程持有时，MUST 以严格只读零副作用方式解析源日志截至最后一个完整换行符的已提交前缀（绝不抢源写锁、绝不修尾、绝不写或删源派生索引），支持跨进程并发从活跃源会话的历史安全点分叉；
- 新建会话 MUST 在自身 `SessionJournal` 中持有重写后的独立权威 `session:meta.sessionId = newSessionId`（省略 `options.metadata` 时继承源切点 `session:meta.metadata`，传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata` 而不篡改 `conversation:<root>.metadata`），将目标会话排他锁（`session` 模式下）原子移交给返回的 `Session` 句柄，并将被引用的内容寻址不可变附件（`<sha256>.json` 与 `<sha256>.bin`，零 `skills.json` 依赖）硬链接或原子复制至新会话附件目录，使原会话与分叉会话各自独立演进且 `read_artifact` 与多模态图片完整可读。

#### Scenario: 从历史安全点分叉出独立新会话并在同一 AgentServer 内并发独立演进
- **WHEN** 会话 `S1` 以 `{ tenant: 't1', title: 'v1' }` 创建并完成第 1 轮（产出大体积附件并记录安全点 `P1`），随后调用 `updateMetadata({ title: 'v2' })` 并完成第 2 轮；宿主分别不传 `metadata` 与传入 `{ branchTag: 'alt' }` 从 `P1` 分叉出 `S2` 与 `S3`
- **THEN** `S2` 继承 `P1` 处的 `session:meta.metadata`（`{ tenant: 't1', title: 'v1' }`），`S3` 的 `view().sessionId` 为 `'S3'`、`view().metadata` 为 `{ branchTag: 'alt' }` 且两者的根对话 `Conversation.metadata` 均完好继承源对话出生隔离上下文 `{ tenant: 't1', title: 'v1' }`；`S1`/`S2`/`S3` 零 `skills.json` 依赖且可独立并发推进

#### Scenario: session 锁模式下另一进程从正在活跃运行的源会话历史安全点无锁并发分叉
- **WHEN** 进程 A 以 `lockScope: 'session'` 打开并正在执行会话 `S1` 第 2 轮（已完成含大附件的第 1 轮安全点 `P1`），进程 B 在同一 `dataDir` 下调用 `forkSession('S1', { pointId: 'P1', newSessionId: 'S2' })`
- **THEN** 进程 B 无需等待或抢占 `S1` 的会话锁，零副作用读取 `S1` 至 `P1` 的历史并成功返回独立持锁的新会话 `S2`（可正常读取第 1 轮附件并提交新轮次），且进程 A 中的 `S1` 不受任何干扰继续完成第 2 轮

### Requirement: 容错会话摘要枚举与无锁只读会话检视
`AgentServer` SHALL 提供异步只读枚举入口 `listSessionSummaries()` 与 100% 无锁只读检视入口 `inspectSession(sessionId)`（各语言按惯例命名；服务关闭后调用报 `503 server-closed`；同时支持 `'per-session-dir'` 与 `'flat'` 布局），二者均 MUST 不获取任何 `VolumeLock`（无论 `volume` 或 `session` 锁粒度）、不创建或修改锁文件、不修剪残缺尾行、不写入或删除 `index/`：
- **`listSessionSummaries()`**：按 `sessionId` 升序枚举 `sessionsRoot` 下的候选会话并返回逐项容错的 `SessionSummary[]`（`{ sessionId, status: 'ok' | 'unsupported_schema' | 'corrupt', isOpen, schemaVersion?, createdAt?, updatedAt?, rootProfileId?, foregroundConversationId?, messageCount?, conversationCount?, metadata?, errorCode? }`）：
  - 当前 `AgentServer` 已打开的会话直读内存并返回 `isOpen: true`；
  - 未打开会话优先执行 O(1) 首行 `session:meta`（含 `rootProfileId` 回退自 `conversation:<rootId>.profileKey`）预检 + 验证通过的 `manifest.json` 摘要头（含 `conversationMessageCounts`）；存在新增尾部时仅流式推进尾部（同步精确投影尾部 `session:meta` 更新与删空 `metadata` / `updatedAt`；若尾部包含 `current`/`branch:*`/`rewind:*` 或可疑异常则退化至只读暖 `Journal` 精确计算），无索引时只读流式扫描完整行；`updatedAt` 严格由活动分支逻辑时间戳最大值派生；`isOpen` 严格表示当前 `AgentServer` 实例是否已打开该会话；
  - 单个会话目录为旧版 `schemaVersion !== 6` 返回 `status: 'unsupported_schema'`（`schemaVersion: found`, `errorCode: 'session-schema-unsupported'`，省略其余可选字段），单个会话损坏或目录名与权威 `session:meta.sessionId` 不符返回 `status: 'corrupt'`（`errorCode: 'corrupt-session'`，省略其余可选字段），绝不导致整表失败；枚举期间并发被删除的目录（`ENOENT`）静默跳过。
- **`inspectSession(sessionId)`**：返回独立时间点只读同步句柄 `SessionInspector`（不注册进 `openSessions`；`server.close()` 等待在途 `inspectSession`/`listSessionSummaries` 完成，已返回的独立句柄自持只读句柄直至调用方 `close()`）：
  - 打开 `journal.jsonl` 一次并钉死 `(fd, snapshotLimitOffset = last_nl)`（Windows 以全共享模式打开不阻塞并发写删），绝不因同名会话删除重建发生跨会话串读；首行预检不存在或大小写不敏感文件系统别名不匹配报 `404 session-not-found`，`schemaVersion !== 6` 报 `409 session-schema-unsupported { found, supported: 6 }`，已提交完整区域损坏报 `503 corrupt-session`；
  - 当目标会话正被同一或另一 OS 进程活跃写入（含末尾存在未写完的半行无换行字节或并发轮换 `g/<gen>.idx`）时，MUST 无锁静默忽略未换行尾字节并在遇 `generationMissing` 时有界重试 1 次，基于截至 `snapshotLimitOffset` 的已提交前缀建立一致快照；
  - 统一暴露同步只读方法 `view()`（返回统一 11 字段 `InspectorSessionView`）、`conversations()`、`branches()`、`turns(opts?)`（省略 `conversationId` 取目标分支 `foregroundConversationId`）、`messagesPage()`、`messageSummaries()`、`toolFacts(opts?)`（支持可选 `branchId`，省略 `conversationId` 取目标分支全部对话）、`toolFactsByRefs()`、`toolValue(callRef, opts?)`、`readArtifact(artifactRef, opts?)`、`usage()`、`listSafePoints()` 及幂等 `close()`（关闭后再次调用任何读取方法返回 `503 session-closed`）。

#### Scenario: 混合正常、尾部变基、旧版 v5、损坏目录与并发删除时 listSessionSummaries 逐项容错
- **WHEN** `sessionsRoot` 同时存在已打开的 `s_open`、带热索引且尾部有 `setForeground`/`updateMetadata`/`rewind` 的已关闭 `s_tail`、无索引的 `s_noindex`、`schemaVersion = 5` 的 `s_old_v5` 以及坏 JSON 的 `s_corrupt`
- **THEN** `listSessionSummaries()` 零写锁零改盘返回全部 5 项按 `sessionId` 升序的摘要：`s_open`（`ok`, `isOpen: true`）、`s_tail` 与 `s_noindex`（`ok`, `isOpen: false` 且 `foregroundConversationId`/`messageCount`/`conversationCount`/`metadata`/`updatedAt` 精确一致）、`s_old_v5`（`unsupported_schema`, `schemaVersion: 5`）、`s_corrupt`（`corrupt`, `errorCode: 'corrupt-session'`）

#### Scenario: 活跃写入进程持锁运行并轮换索引且存在未换行半尾行时 inspectSession 无锁零副作用读取
- **WHEN** 进程 A 在 `lockScope: 'session'` 下持有会话 `s1` 锁、持续追加并触发 `index/` 代际轮换（同时日志末尾存在未完成半行字节），进程 B 调用 `inspectSession('s1')`
- **THEN** 进程 B 不抢锁、不修尾、不写 `index/` 且不受旧代际清理影响即成功打开钉死快照，可通过 `view()`、`branches()`、`turns()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue()`、`readArtifact()`、`usage()` 读取全部已完整提交事实且进程 A 写入与后续删除丝毫不受干扰

#### Scenario: 宿主仅凭 SessionInspector 完整导出多分支轨迹与多媒体产物而零直读 journal.jsonl 或 artifacts/
- **WHEN** 会话完成多轮含大工具结果（`> 8 KiB`）、`p1.` 续读展示文本与外置多模态图片（`> 8 KiB` `.bin`）后执行 `rewind` 形成 2 条分支；宿主在另一只读句柄调用 `inspectSession(sid)` 并依次调用 `branches()`、`turns({ branchId })`、`messagesPage({ branchId })`、`toolFacts({ branchId })` 与 `readArtifact(ref, { branchId, offset, limit })`
- **THEN** 无需触碰任何内部磁盘文件即可完整重建两条分支的拓扑、轮次、消息、工具证据与逐字节验签的 `.json`/`.bin`/`p1.` 产物切片；对未引用哈希或跨分支产物返 `404 artifact-not-found`，对文件被篡改的已引用产物返 `503 artifact-unavailable`

## ADDED Requirements

### Requirement: 面向宿主的受控只读产物分片读取（readArtifact）
`Session` 与 `SessionInspector` SHALL 同步暴露面向宿主的受控只读产物读取接口 `readArtifact(artifactRef, options?)`（Python/Rust `read_artifact`），使宿主在零直读内部 `artifacts/` 目录的前提下安全还原工具证据、大参数、响应正文、续读文本与外置多模态图片二进制：
- **输入与有界分片校验**：`artifactRef` 仅接受 `p1.<64-hex>` 或裸 `<64-hex>`（任何路径分隔符、相对路径或非法格式立即报 `400 invalid-arguments`）；`options` 支持可选 `branchId`（默认当前活动分支，未知返 `404 branch-not-found`）、`offset`（字节偏移，默认 `0`，`< 0` 报 `400`）与 `limit`（单次返回字节上限，默认 `1,048,576`［1 MiB］，范围 `1..=20,971,520`［20 MiB］，越界报 `400`）；
- **确定性分支归属、解析优先级与先验签后切片守卫**：MUST 验证 `artifactRef` 确由目标分支内已提交记录引用（不含未提交/排队 `pending-directive` 附件）：
  1. `p1.<64-hex>` 严格字面匹配目标分支可见 `CallMeta.p1 === artifactRef` → `<artifactsDir>/<continuationDigest>.json`（`kind: 'text'`，校验 SHA-256 === `continuationDigest`）；
  2. 裸 `<64-hex>` 按确定顺序匹配：(a) 分支可见 `CallMeta.{evidenceArtifactRef, argsArtifactRef, preparedArtifactRef}`（`kind: 'json'`）→ (b) 分支可见 `RequestMeta.resultBodyArtifactRef`（`kind: 'json'`，TS `'flat'` 布局路由至 `responseArtifactsDir`，且按 `seq`/归属分支严格隔离）→ (c) 分支可见 `CallMeta.continuationDigest`（`kind: 'text'`）→ (d) 分支可见 `MessageMeta.imageArtifactRefs`/`CallMeta.receiptImageRefs`（仅真实外置 `artifactRef`，严禁将 `<= 8 KiB` 内联图片 `sha256` 误判为磁盘外置产物，`kind: 'binary'`，`.bin`）；
  - 不属于目标分支的孤儿文件或未知哈希 MUST 返回 `404 artifact-not-found`；
  - 归属校验通过后，无论 `offset` 是否 `>= totalBytes` 或文件为空，MUST 先检查非符号链接普通文件并校验整文件 SHA-256（缺失、为符号链接或哈希失配一律返回 `503 artifact-unavailable`），通过后再应用 `offset`/`limit` 切片；
- **统一返回结构（`ArtifactSlice`）**：返回 `{ artifactRef, sha256, kind: 'json' | 'text' | 'binary', bytes, offset, totalBytes, done }`；当 `offset >= totalBytes` 时返回空字节与 `done: true`，否则返回 `raw[offset .. min(offset + limit, totalBytes)]` 与 `done = (offset + bytes.length >= totalBytes)`。

#### Scenario: readArtifact 按分支归属与 SHA-256 分片读取三类产物并拒绝孤儿文件、越权分支与内联图片误报
- **WHEN** 分支 A 含外置 `.bin` 图片 `imgRef`、内联 `<= 8 KiB` 图片（仅 `sha256` 无 `.bin`）、工具大证据 `evRef`、响应正文 `respRef`、续读产物 `p1Ref` 与目录内孤立垃圾文件 `<orphanHex>.json`；随后 `rewind` 至早于上述产物的安全点形成分支 B；宿主分别在分支 A 与分支 B 调用 `readArtifact`
- **THEN** 分支 A 按 `offset`/`limit` 分片精确读出 `imgRef`（`kind: 'binary'`）、`evRef`/`respRef`（`kind: 'json'`）与 `p1Ref`（`kind: 'text'`）且 SHA-256 验证通过；读取内联图片 `sha256`、孤立垃圾文件 `<orphanHex>` 或在分支 B 读取分支 A 产物均返回 `404 artifact-not-found`；篡改磁盘 `evRef` 字节后即使传入 `offset >= totalBytes` 亦返回 `503 artifact-unavailable`
