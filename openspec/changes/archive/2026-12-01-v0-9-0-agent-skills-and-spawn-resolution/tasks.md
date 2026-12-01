# Tasks: v0.9.0 Agent Skills 独立解析器、卷级 CAS 技能库、统一 `resolveSpawn`、保 KV Cache `load_skill`、统一 `read_artifact` 与结构化实现指纹

## 0. 根规格与架构审查

- [x] 0.1 编写 `proposal.md`、`design.md`、5 份 delta spec 与 `tasks.md`，通过 `PATH=/opt/homebrew/bin:$PATH openspec validate v0-9-0-agent-skills-and-spawn-resolution --strict --no-interactive`
- [x] 0.2 完成独立 `software-architect` 对抗规格审查，逐条修补 5 项 P0、6 项 P1 与 4 项 P2 缺陷并复验 `openspec validate --strict`

## 1. TypeScript 实现与验证（`typescript/`，Node.js >= 24）

- [x] 1.1 L1/L3：新增 `definitions/skill.ts`（ASCII `SKILL_ID` / `SKILL_PATTERN`、`SkillDefinition`、`DiscoveredSkill`、`SkillResourceEntry`、`SkillSummary`、`SkillDiscoveryDiagnostic`）与零依赖 `surface/skillParser.ts`（`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills`，含块标量安全结束、括号感知 `allowed-tools`、精确 `"SKILL.md"` 检测、无符号链接遍历与 `lenient`/`strict` 诊断）
- [x] 1.2 L1/L2/L3：升级 `definitions/profile.ts`（声明式 `Profile.knowledge`、移除旧磁盘字段、新增 `delegation.inheritSkills`）、`records/conversation.ts`（`ActiveBinding` 统一 `loadedSkills` + `instructionPreset`）、`storage/layout.ts`（禁止 `sessionsDir` 首段与 `lockFile` 冲突 `.skill-blobs`）、`surface/skills.ts`（卷级 `lstat` 无锁 CAS `.skill-blobs/<sha256>.md` + `skills.json` v2 + 损坏报 `503 corrupt-session` + 两阶段原子刷新）、`surface/snapshot.ts`（`HostSurfaceSnapshot.skills` 纳入 `canonicalSurfaceDescriptor` + 全分支增量 `409 skill-in-use` + `instructionPreset`/`settlePreset` 引用预检）、`surface/implementation.ts`（结构化 descriptor v6 + 活动分支 `seedProfileIds` + `boundModels`）
- [x] 1.3 L4/L5/L6：移除 `resolveSpawnMetadata` 并落地统一 `resolveSpawn`（Phase-2 实时复核 + 取消信号竞态 + 锁外安全 `updateSurface` + `400 invalid-spawn-resolution`）、`inheritSkills` 与三入口对称 `skills`/`instructionPreset`；补齐 `conversations.create`/`conversation_spawn` 增量物化 `skills.json`；在 `TurnDriver` 落地 Turn-Start `pinnedSkillSnapshot`；落地保 KV Cache `load_skill({ id })`（32 KiB 内联且 `nonAckRefs` 不写 `schedule.content` 防 `503 corrupt-session` + >32 KiB 经 `addressDisplay` 走 `p1.` 预览溢出并传 `continuation`）、非静默两阶段披露与 `search_skills({ query, prefix?, limit? })`；统一 `read_artifact`（`offset?`/`limit?` 默认与超限限幅、`totalBytes`、`limit=1..3` 推进保障、`toModelParts` `"\n"` 拼接 + `continuation`、完整挂载谓词）；修复 `timeline.ts` `rewind` 的 `BINDING_KEY` 同步对账与活动分支一致性；统一错误码表与 `SESSION_SCHEMA_VERSION = 6`；公开入口 `src/index.ts` 导出
- [x] 1.4 编写完整 `v0.9.0` 对抗与回归测试套件（覆盖 `agentskills.io` 解析、CAS 写放大/断盘/损坏、`resolveSpawn` + `inheritSkills` + 取消/TOCTOU、`load_skill` KV Cache 0% 失效 + 20 KiB 内联 + 48 KiB 溢出 + `toolScheduling`、统一 `read_artifact` 含高转义/多字节/超限 `limit`/`forkSession`、`rewind` + `spawn` 与 descriptor v6 零 409），完成历史死代码清理（净减 1,115 行），更新受影响既有测试与全部模块 `README.md` / `typescript/README.md` / `typescript/openspec/specs/native-runtime/spec.md`，通过 6 层无环 DAG 检验（108 文件 0 向上/0 SCC）、`npm run check`、`npm test`（360/360）与 `npm run test:package`（233 entries）
- [x] 1.5 独立 `software-architect` 代码审查 2 轮达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`

## 2. Python 实现与验证（`python/`，核心零第三方依赖）

- [x] 2.1 L1/L3：新增 `definitions/skill.py` 与纯标准库 `surface/skill_parser.py`（`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`），严格保持 `pyproject.toml` `dependencies = []`
- [x] 2.2 L1/L2/L3：升级 `definitions/config_options.py`、`definitions/profile.py`、`storage/layout.py`（`.skill-blobs` 对 `sessionsDir` 与 `lockFile` 双防护）、`storage/fork.py`（将 `continuation.digest + ".json"` 移入 `required_artifacts` 并复制轻量 `skills.json`）、`surface/skills.py`（卷级 `lstat` CAS + `skills.json` v2 + 损坏报 `503 corrupt-session`）、`surface/snapshot.py`（纳入 `skills` 等价与全分支增量 `409 skill-in-use` / 预设引用预检）、`surface/implementation.py`（descriptor v6 + 活动分支 `seedProfileIds` + `boundModels`）
- [x] 2.3 L4/L5/L6：移除 `resolve_spawn_metadata` 并落地统一 `resolve_spawn`（Phase-2 实时复核 + 取消竞态 + `commitMutex` 内原子释放预留 + 键缺席/`None` 区分）、三入口对称 `skills`/`instruction_preset`、`inherit_skills`；移除出生期拷贝 `profile.instructions` 至 `activeBinding["instructions"]` 并统一 `activeBinding["instructionPreset"]` 与 `Directive(preset=None)`；落地 Turn-Start `pinned_skill_snapshot`；修正 `load_skill({ id })` 彻底去除 `activeBinding["loadedSkills"]` 写操作改为尾部 `role: "tool"` 回执（32 KiB 内联 + >32 KiB `addressDisplay`/`p1.` 溢出）；全面切换 `read_artifact` 至 `{ artifactRef, offset?, limit? }` + `addressDisplay` + `encode_artifact_page`（<= 8192 UTF-8 JSON 硬封顶，移除 `callRef`、`32_000` 字符切片与 `12_000` 字符截断，修复 `send.py` `p1.` 交接与完整挂载谓词）；统一错误码表与 `SESSION_SCHEMA_VERSION = 6`；公开入口 `__init__.py` 导出
- [x] 2.4 迁移既有 Python `read_artifact` 测试（`callRef -> artifactRef`）并编写完整 `v0.9.0` 对抗与回归测试套件，完成历史死代码清理（净减 1,033 行），更新全部模块 `README.md` / `python/README.md` / `python/openspec/specs/native-runtime/spec.md`，通过 6 层无环 DAG 检验（105 文件 0 向上/0 SCC）、`pytest -q tests`（205 passed, 249 subtests passed）与 `check-package.py`（124 entries, `dependencies = []`）
- [x] 2.5 独立 `software-architect` 代码审查 3 轮达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`

## 3. Rust 实现与验证（`rust/`，零新增 crate）

- [x] 3.1 L1/L3：新增 `definitions/skill.rs` 与纯标准库 `surface/skill_parser.rs`（`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`，`From<DiscoveredSkill> for SkillDefinition`），零新增 `Cargo.toml` 依赖
- [x] 3.2 L1/L2/L3：升级 `definitions/profile.rs`、`storage/layout.rs`（`.skill-blobs` 双防护）、`storage/fork.rs`（确认 `continuation.digest` 必填复制与轻量 `skills.json` 复制）、`surface/skills.rs`（卷级 `symlink_metadata` CAS + `skills.json` v2 + SHA-256 校验）、`surface/snapshot.rs`、`surface/implementation.rs`（descriptor v6 + 活动分支 `seedProfileIds` + `boundModels`）
- [x] 3.3 L4/L5/L6：移除 `resolve_spawn_metadata` 并落地统一 `resolve_spawn`（`MetadataOverride::{Inherit, Clear, Set}` + Phase-2 实时复核 + 取消竞态）、三入口对称 `skills`/`instruction_preset`、`inherit_skills`；移除出生期拷贝 `profile.instructions` 并统一 `activeBinding["instructionPreset"]` 与 `preset: null`；落地 Turn-Start `pinned_skill_snapshot`；修正 `load_skill({ id })` 彻底去除 `activeBinding["loadedSkills"]` 写操作改为尾部 `role: "tool"` 回执（32 KiB 内联 + >32 KiB `addressDisplay`/`p1.` 溢出）；全面切换 `read_artifact` 至 `{ artifactRef, offset?, limit? }` + `addressDisplay` + `encode_artifact_page`（<= 8192 UTF-8 JSON 硬封顶，移除 `callRef`，修复 `send.rs` / `events.rs` `p1.` 交接与裸 UUID 拒绝及完整挂载谓词）；统一错误码表与 `SESSION_SCHEMA_VERSION = 6`；公开入口 `lib.rs` 导出
- [x] 3.4 迁移既有 Rust `read_artifact` 测试（`callRef -> artifactRef`）并编写完整 `v0.9.0` 对抗与回归测试套件，完成历史死代码清理（净减 2,537 行并补齐 `storage/response.rs:payload_original`），更新全部模块 `README.md` / `rust/README.md` / `rust/openspec/specs/native-runtime/spec.md`，通过 6 层无环 DAG 检验（0 向上/0 SCC）、`cargo test --locked --all-targets --all-features`（255/255，0 warnings）、`cargo test --locked --all-targets`（253/253，0 warnings）、`check-package.py`（181 entries）并清理 `rust/target/`
- [x] 3.5 独立 `software-architect` 代码审查 2 轮达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`

## 4. 跨语言收口、归档与文档同步

- [x] 4.1 核对并同步三语言包版本与锁文件至 `0.9.0`，归档 `openspec/changes/v0-9-0-agent-skills-and-spawn-resolution` 至 `openspec/changes/archive/` 并更新 5 份根规格与历史 pre-v0.4 规格残留清理
- [x] 4.2 同步根 `README.md`、`CHANGELOG.md`、`docs/release.md`、`docs/manual/`、`docs/implementation-matrix.md`、`docs/prd/README.md`（保留 `examples/macro-observatory` 0.8.0 vendor 独立不动）
- [x] 4.3 运行全仓验证：四根 `openspec validate --all --strict --no-interactive`（根 13 / TS 1 / Py 2 / Rust 1 全绿）、三语言测试与源码外包消费检查、`scripts/check-release.py`（`SDK 0.9.0` 锁文件与 12 schema 全一致），并确认清理 `rust/target/`（保留 `rust/Cargo.lock`）
