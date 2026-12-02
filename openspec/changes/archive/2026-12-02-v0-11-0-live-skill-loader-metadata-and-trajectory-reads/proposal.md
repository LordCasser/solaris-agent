# Proposal: v0.11.0 统一内存 `SkillLoader`（消除 `.skill-blobs/` 与 `skills.json`）、`Session.updateMetadata` 与只读轨迹闭环

## Why

1. **彻底根除技能持久化历史包袱与跨会话共享目录**：`v0.1.0–v0.8.0` 每会话全量拷贝 `skills.json` 导致写放大，`v0.9.0` 为缓解写放大叠加了卷级共享 `<dataDir>/.skill-blobs/` 与轻量 `skills.json` v2，却反过来打破了单会话目录 100% 自包含模型，衍生出孤儿 Blob GC、`lockScope: 'session'` 多进程 TOCTOU 竞态、`refreshOpenSessionSkills` 两阶段刷盘与 `409 skill-in-use` 卡死文件热重载等连锁复杂度。正确架构应回归第一性原理：**统一的进程内内存 `SkillLoader` 负责磁盘读取、内存枚举与目录变更监控热重载，各 `Session` 按 `Profile.knowledge` 权限实时从不可变内存快照选取，变动时通过 `skills_changed` 通知受影响会话在下一安全边界重读；零 `.skill-blobs/`、零 `skills.json`、零 GC。**
2. **补齐既有 `Session.metadata` 原子更新契约**：根规格 `session-service/spec.md` 已承诺 `Session` 支持通过 `SessionJournal` 原子创建与更新 `metadata`，但当前三语言仅支持创建与分叉时写入，迫使宿主在引擎目录混写 sidecar 文件或维护双写 SQLite。
3. **补齐 `SessionInspector` / `Session` 只读轨迹导出闭环**：宿主彻底退出直接解析 `journal.jsonl` 与直读 `artifacts/` 前，三语言只读接口仍缺分支拓扑枚举 `branches()`、`SessionInspector.turns()`、`toolFacts` 全分支对称支持以及受控验签产物字节读取 `readArtifact()`。

## What Changes

- **BREAKING · 统一内存 `SkillLoader` + 目录变动监控热更，彻底移除 `.skill-blobs/`、`skills.json`、`refreshOpenSessionSkills` 与 `409 skill-in-use`**（`session-configuration@0.7.0`、`conversation-runtime@0.6.0`、`tool-conversations@0.10.0`、`conversation-delegation@0.8.0`、`session-service@0.11.0`）：
  - 新增独立零第三方依赖的统一 `SkillLoader`（TS `createSkillLoader`、Python `SkillLoader` / `create_skill_loader`、Rust `SkillLoader::new`）：统一加载多路径 `roots`（复用 `agentskills.io` 解析器）+ 可选 `staticSkills` + 可选 `transform` 钩子，提供内存只读枚举（`skills()` / `get(id)` / `snapshot()` / `diagnostics()`）、单飞合并 `reload()` 与可选零依赖防抖目录变更监控（`watch: { enabled, pollIntervalMs, debounceMs }`），支持 1-to-1 绑定 `AgentServerOptions.skillLoader`（与 `skills` 互斥；绑定期间直接 `updateSurface({ skills })` 返回 `409 skill-loader-managed` 保持单一写入源）并在 `server.close()` / `loader.close()` 时干净排空关闭；
  - 彻底删除 `<dataDir>/.skill-blobs/`、`skills.json`、`writeSkillBlob`/`readSkillBlob`、`LoadedSkillSnapshot`、`refreshOpenSessionSkills`、`skillsRefreshed`/`skillRefreshFailures` 与 `409 skill-in-use`；单会话目录回归 100% 自包含，`deleteSession` 删目录即 100% 物理清空（并保留对历史遗留 `skills.json` 的尽力清理）；
  - `Profile.knowledge.defaultSkills` 与 `allowedSkills` 收敛为纯声明式权限/默认选择器（仅校验 `SKILL_ID`/`SKILL_PATTERN` 语法，删除磁盘 `SKILL.md` 永不导致 `SkillLoader` 热重载报 `400 skill-not-registered` 或 `409 skill-in-use` 卡死）；
  - `TurnDriver` 在轮次接纳（Turn Start）直接锁定不可变 `HostSurfaceSnapshot` 内存引用（零磁盘 I/O，本轮 Layer 3 Prefix KV Cache 100% 稳定），Layer 3 与 `load_skill` 统一按 `liveCatalog ∩ profileAllowed` 解析，并在 `updateSurface` 导致任意未关闭对话有效技能集或规范元数据变化时按对话发射第 15 类 `WatchStream` 事件 **`skills_changed`**（`{ type: 'skills_changed', conversationId, generation, addedSkills, removedSkills, updatedSkills }`）；历史 `load_skill` 回执（含 `> 32 KiB` `p1.<sha256>`）已固化在本会话日志与 `artifacts/` 中，重放与冷读零外部依赖。
- **ADDED · `Session.updateMetadata` 原子合并更新与 `rewind`/`fork` 一致性**（`session-service@0.11.0`、`timeline-branches@0.5.0`）：
  - 在 `Session` 上新增异步原子方法 `updateMetadata(patch, options?)`（Python/Rust `update_metadata`）：支持顶层键 Merge-Patch（非 `null` 写入/覆盖、显式 `null` 删键、未提及键保留、嵌套对象原样保留），严格隔离 `Session.metadata` 与 `Conversation.metadata`（绝不修改任何 `conversation:<cid>.metadata`），统一 `16 KiB`（`16_384` UTF-8 紧凑 JSON 字节）上限，空变更零日志写入短路，默认 `touchUpdatedAt: false`（不扰动对话活跃排序，可选传 `true` 推进 `session:meta.updatedAt`），经标准时间线提交路径写入（不发安全点、不发 `WatchStream` 事件），允许在活跃轮次与漂移会话调用；
  - 统一修复三语言现存缺口：Python & Rust `rewind(pointId)` 对齐 TypeScript 在 `next_seq` 写入 `forkNode`（在 `forkNode` 批次内同时保留实时 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、恢复目标 `foregroundConversationId` 并对账 `binding`，保证回退后头部 `forkSession` 与 `branches()` 坐标三语言 100% 一致）；`forkSession` 传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata`（不再污染 `conversation:<root>.metadata`），省略时继承源切点 `session:meta.metadata`；三语言 `Session.view()` 齐平返回 `metadata` 与派生 `updatedAt`，补齐 TS `SessionMetaRecord.updatedAt` 与尾追 `null` 清理。
- **ADDED · `Session` 与 `SessionInspector` 完整只读轨迹闭环**（`session-service@0.11.0`、`timeline-branches@0.5.0`）：
  - 新增三语言全齐平的 **`branches()`**（返回按 `(createdSeq ASC, branchId ASCII ASC)` 排序的 `BranchSummary[]`：`branchId`/`head`/`baseHead`/`headSeq`/`baseSeq`/`createdSeq`/`frozen`/`isCurrent`）；
  - 为 `SessionInspector` 补齐 **`turns(opts?)`**，并在三语言 `Session` 与 `SessionInspector` 的 `turns`（省略 `conversationId` 统一取目标分支 `foregroundConversationId`）与 `toolFacts`（省略 `conversationId` 统一取目标分支全部对话）上全齐平支持可选 `branchId`（未知返 `404 branch-not-found`）；
  - 新增受控验签只读产物读取 **`readArtifact(artifactRef, opts?)`**（支持 `<64-hex>` 工具证据/参数/预处理参数/响应正文 `.json`、外置多模态图片 `.bin` 与 `p1.<sha256>` 展示续读文本，校验本会话/目标分支已提交归属、防符号链接并先整文件 SHA-256 验签再执行 `offset`/`limit` 有界分片；三语言统一修复 `MessageMeta`/`CallMeta` 仅索引真正外置的 `artifactRef` 而不混入内联 `<= 8 KiB` 图片 `sha256`，补齐预水合 `RequestMeta.resultBodyArtifactRef` 与按 `seq` 分支隔离索引，强制递增派生 `INDEX_VERSION` 使旧 `index/` 自动重算）。
- **CHORE · 保持 `SESSION_SCHEMA_VERSION = 6` 与清理 Rust 2 条 `dead_code` 告警**：
  - 所有变更零破坏现有 `v6` `journal.jsonl` 格式，无缝打开既有 `0.9.0`/`0.10.x` 会话卷；清理 `rust/src/storage/journal_index.rs::canonical_json` 与 `rust/src/util/json.rs::canonical_json_string` 2 条 `dead_code` warning。

## Impact

- Affected specs: `session-configuration` (`0.6.0 -> 0.7.0`), `session-service` (`0.10.0 -> 0.11.0`), `tool-conversations` (`0.9.0 -> 0.10.0`), `timeline-branches` (`0.4.0 -> 0.5.0`), `conversation-runtime` (`0.5.0 -> 0.6.0`), `conversation-delegation` (`0.7.0 -> 0.8.0`). Remaining 6 shared schemas and `SESSION_SCHEMA_VERSION = 6` stay unchanged.
- Affected code: `typescript/` (`0.11.0`), `python/` (`0.11.0`, `dependencies = []`), `rust/` (`0.11.0`, zero new crates), root & language docs.
