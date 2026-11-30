# Tasks: v0.7.0 声明式存储布局、中性锁文件名与会话级排他锁

## 1. 根 OpenSpec 与共同合同
- [x] 1.1 起草 `openspec/changes/v0-7-0-storage-layout-and-session-locks/`（`proposal.md`、`design.md`、`tasks.md` 与 `specs/session-service/spec.md`），定义 `session-service@0.7.0` 增量合同并结合 Claude Opus 5.5 跨语言独立审计结果补齐 POSIX 加锁后 `(dev, ino)` 校验、未打开会话 `deleteSession` 只读 `pointReady` 校验、大小写不敏感 FS 文件身份别名防线、启动期 `409 storage-layout-mismatch` 探测与 UTF-8 字节口径校验，通过 `openspec validate --all --strict`（`14 passed, 0 failed`）

## 2. TypeScript (`0.7.0`)
- [x] 2.1 新增统一存储布局模块 `src/storage/layout.ts`（UTF-8 字节校验、`per-session-dir` 默认布局与 `flat` 兼容布局、`detectStorageLayoutMismatch` 启动探测、显式 `SessionPaths`），升级 `src/storage/lock.ts`（中性默认 `.lock`、伴随生命周期探测 fd + POSIX `(dev, ino)` 校验与 8 次重试、卷级 `volume-already-open` / 会话级 `session-already-open`）、`src/storage/journal.ts`（`readOnly` 零副作用模式 + 显式路径）、`src/storage/newresponse.ts`、`src/storage/journalIndex.ts`、`src/core/model/skillCatalog.ts` 与 `src/server/agentServer.ts`（`lockScope: 'session'` 全生命周期、跨进程只读安全点 `forkSession`、未打开会话 `deleteSession` 只读 `pointReady`、文件身份别名防线与 MCP 建连防泄漏），在 `src/index.ts` 导出配置类型
- [x] 2.2 补齐跨进程 SIGKILL / 多进程并发 / 布局切换 / 路径校验 / `session` 锁下并发 `forkSession(pointId)` / stale-inode / 未打开崩溃删盘 / 大小写别名 / 布局错配对抗测试，更新受影响现有测试与打包脚本 `scripts/check-package.mjs`，升版 `typescript/package.json` 与 `package-lock.json` 至 `0.7.0`，同步模块 `README.md` 与 `typescript/openspec/specs/native-runtime/spec.md`
- [x] 2.3 通过三轮独立架构审查（`0 P0 / 0 P1 / 0 P2 — Approved`）及 Claude Opus 5.5 跨语言独立审计收口，通过 `npm run check`、`npm test`（`335/335`）、`npm run test:package`（`203` 条目、`8` 提示词）与 `openspec validate`

## 3. Python (`0.7.0`)
- [x] 3.1 新增 `storage/layout.py`（含 `detect_storage_layout_mismatch` 与 UTF-8 字节长度校验），升级 `storage/lock.py`（中性 `.lock` + POSIX `(st_dev, st_ino)` 核对重试）、`storage/journal.py`、`storage/response.py`、`storage/journal_index.py`、`session/session.py`、`server/agent_server.py`（`lockScope="session"`、只读安全点跨进程 `fork_session`、文件身份别名防线与 `409 storage-layout-mismatch`）、`util/codes.py` 与 `__init__.py`
- [x] 3.2 补齐多进程并发 / 崩溃恢复 / POSIX 过期 inode / 路径校验 / 布局错配 / 大小写别名与 `fork_session` 对抗测试，更新 `pyproject.toml` / `uv.lock` 至 `0.7.0`，同步模块 `README.md` 与 `python/openspec/specs/native-runtime/spec.md`
- [x] 3.3 通过两轮独立架构审查（`0 P0 / 0 P1 / 0 P2 — Approved`）及 Claude Opus 5.5 跨语言独立审计收口，通过 `pytest -q tests`（`190 passed, 380 subtests passed`）、`scripts/check-package.py`（含 `--mcp`，`115` 条目、`8` 提示词）与 `openspec validate`

## 4. Rust (`0.7.0`)
- [x] 4.1 新增 `storage/layout.rs`（含 `is_valid_session_id` 单一事实源与 `detect_storage_layout_mismatch`），升级 `storage/lock.rs`（中性 `.lock` + POSIX `(dev, ino)` 核对 + `create_dir` 并发 `NotFound` 重试）、`storage/journal.rs`、`storage/response.rs`、`storage/journal_index.rs`、`session/session.rs`（单飞 `watch::Sender::send_replace`）、`server/agent_server.rs`（`ServerLifecycle` 状态机、`HeldSessionLockGuard`、`registered` 回调门控、文件身份别名防线、只读安全点 `fork_session` 与 `409 storage-layout-mismatch`）与 `lib.rs`
- [x] 4.2 补齐多进程并发 / 多线程竞态压测 / future 取消防锁泄漏 / 崩溃恢复 / 路径校验 / 布局错配 / 大小写别名与 `fork_session` 对抗测试，更新 `Cargo.toml` / `Cargo.lock` 至 `0.7.0`，同步模块 `README.md` 与 `rust/openspec/specs/native-runtime/spec.md`
- [x] 4.3 通过两轮独立架构审查（`0 P0 / 0 P1 / 0 P2 — Approved`）及 Claude Opus 5.5 跨语言独立审计收口，通过 `cargo test --offline --locked --all-features`（`246 passed, 0 failed`）、`scripts/check-package.py`（`154` 条目、`8` 提示词）、`openspec validate` 并清理 `rust/target/`（保留 `rust/Cargo.lock`）

## 5. 源码外消费、文档同步与归档发布基线
- [x] 5.1 打包 `solaris-agent-0.7.0.tgz` 并升级 `examples/macro-observatory`（透传可选 `storage` 配置、更新 `docs/macro-observatory.md` 升级规程），验证 `npm run check && npm test && npm run test:package`（`127 passed, 1 skipped`）
- [x] 5.2 归档本 change 至 `openspec/changes/archive/2026-11-30-v0-7-0-storage-layout-and-session-locks/`，合入 `openspec/specs/session-service/spec.md`（`session-service@0.7.0`），同步更新根 `README.md`、`CHANGELOG.md`、`docs/design/README.md`、`docs/design/runtime/01-system.md`、`docs/design/runtime/04-storage.md`、`docs/release.md` 与 `docs/implementation-matrix.md`
- [x] 5.3 通过 `scripts/check-release.py --tag v0.7.0` 与根/三语言 `openspec validate --all --strict --no-interactive`
