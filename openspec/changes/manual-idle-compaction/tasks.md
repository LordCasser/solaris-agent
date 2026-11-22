# 实施与验收任务

本清单供 TypeScript、Rust、Python 三套原生实现分别执行。**排序前提**：依赖[历史召回](../recall-compacted-history/tasks.md)（B 波）三语言交付就绪，使手动压缩采用的范围可被后续主轮 `recall` 使用。勾选任一语言任务前，须记录该语言从公开 SDK 到实际 provider 消息的观察、并发互斥与撤权轨迹、崩溃恢复计数，以及源码目录外实际分发产物消费验证证据。

## 汇合验收证据

| 范围 | 命令与可复核结果 |
|---|---|
| TypeScript | `PATH=/opt/homebrew/bin:$PATH npm test`，2907 通过、2 跳过；`npm run check` 通过。最初与另一次清理 `dist` 的构建并行导致缺少测试文件，串行重跑通过。[互斥与范围](../../../typescript/test/manual-idle-compaction.test.ts) · [五断点](../../../typescript/test/summary-resume.test.ts) · [具体资源撤权](../../../typescript/test/history-compaction.test.ts) |
| Python | `.venv/bin/python -m pytest -q tests`，最终单独运行 2077 通过，另有 1865 个 subtest 通过。并行构建期间，既有 generation 诊断的 20 ms 时限曾在登记 attempt 前耗尽；该用例单跑及最终全量均通过。新增 `test_material_read_at_dispatch_and_adoption` 核对 sources、原 prepared 参数、blocked 重投与停止采用。[操作与恢复](../../../python/tests/test_manual_idle_compaction.py) |
| Rust | `cargo test`，各测试目标合计 1709 通过。补入实际未领取 steer 与各孤立忙源的拒绝断言后，`cargo test --test manual_idle_compaction --test timeline_safe_points` 通过 9+17 项。消费与 HTTP 复核结束后，`cargo clean --target-dir target` 清理 5.6 GiB，确认 `rust/target/` 已移除且 `Cargo.lock` 存在。[互斥与范围](../../../rust/tests/manual_idle_compaction.rs) · [五断点](../../../rust/tests/summary_resume.rs) · [具体资源撤权](../../../rust/tests/recall_compacted_history.rs) |
| 源码外主链 | `npm run test:package`、`.venv/bin/python scripts/check-package.py`、`python3 scripts/check-package.py` 分别以 tarball、wheel、解包 `.crate` 运行。原 W-05 场景和新增 F 场景独立建会话。F 以 `rc1` 同时作业务输入 ID 和操作 ID，手动采用后安全点与 head 保持，冷关重开重投返回原回执。新主轮检索长报告及更正，经 `recall(ref)` 精读原回执和 `read_artifact(p1)` 至 done，逐字还原报告，两项业务工具各执行一次。精读轮收尾后立即发起第二次手动操作，保留尾部完整覆盖该轮，`noop` 且摘要仍只采样一次。随后注入 endpoint `context-overflow`，第二次摘要消费首摘要，replacement 上旧精读引用返回 `recall-not-found`；从采用后安全点分叉可见原手动摘要，从采用前安全点分叉不可见。[tarball](../../../typescript/scripts/check-package.mjs) · [wheel](../../../python/scripts/check-package.py) · [crate](../../../rust/scripts/check-package.py) |
| 五断点 | 各语言从真实接纳到采用的已提交日志分别冷开。按「仅 op / 已冻 / 首 attempt 在途 / 候选已存 / 已采用」顺序，显式恢复所需新派发为 `1/1/1/0/0`，最终 attempt 数为 `1/1/2/1/1`；原候选遇到不可确认授权可重复 blocked，再恢复时总 attempt 恒为 1。另测半行截断、第二次 attempt 已耗尽、取消迟到候选及下一业务输入。 |
| 共同合同 | F 同标题 `usage-statistics` MODIFIED 保留 B 的 `purpose=recall` 并加入 `origin=manual-compaction`、操作 owner 与独立额度；`timeline-branches` MODIFIED 保留原六场景，补 `adoptedOp` 同批、无 replacement 与创建链继承。临时副本先合 B 再合 F，合并后两项归属场景及 12 份规格通过严格验证。根 F、根 `--all`（22 项）与 TS/Python/Rust `--all`（5/5/3 项）通过 `--strict --no-interactive`。[用量](specs/usage-statistics/spec.md) · [分支](specs/timeline-branches/spec.md) |

## 可观察一致性裁定

- 三端能力矩阵 `interactive/generation/workflow/loop = true/false/false/false`。TS、Python 接收 `{operationId, expectedHead}`，Rust 原生接收 `(&str, &Value)`。回执公共键为 `operationId/branch/status/commitSeq`，SDK 另有 `created`。终态与 blocked 可经同参 `compact` 在当前 read 授权下重读，原 `commitSeq` 稳定。
- 校验按 kind → 完整键集 → 操作 ID → expectedHead 键集、branchId、head → 原操作同异参 → 新操作 configure、main execute → 同步复核重入、head、实现、空闲。请求错误为 `unsupported-capability/invalid-input/invalid-request-id/invalid-branch-id/invalid-head`（400）；异参、失配、漂移分别为 `compaction-id-conflict/stale-branch/implementation-incompatible`（409）。授权拒绝/不可确认在接纳前为 403/503。互斥为 `compaction-busy/rewind-busy/session-busy`（409），无匹配取消目标为 `nothing-to-cancel`（409）。
- `noop/failed/cancelled/blocked` 附 `reason`，`pending` 无原因，`adopted` 附 `compactionRef` 与半开 `coveredRange`。非空源超窗为 `failed:context-budget`，无效候选为 `failed:compaction-rejected`。`byOrigin.manual-compaction`、`byPurpose.summary`、session totals/byModel 各按实际 attempt 计；同名业务输入用量及额度保持原值。
- 三个参考服务器通过真实 HTTP 对拍。默认 generation 拒绝能力；独立卷以 `SOLARIS_INTERACTIVE=1` 启动 `text` 后验证首次 201、同参 200、400 校验族、409 冲突/忙、候选无效、在途重投和取消、下一输入与同名用量。有效 JSON 数组原先被 Python/Rust 提前当作解析错误，现把形状交给 compact 的 kind 与参数校验。[参考合同](../../../scripts/check-http-contract.py)

## 1. 三语言共用验收样例

- [x] 1.1 **能力位与入口边界**：创建 `interactive`、`generation`、`workflow`、`loop` 四类会话，核对 `SessionView.capabilities.manualCompact` 分别为 `true`/`false`/`false`/`false`。在后三类通道调用手动压缩返回 400 `unsupported-capability`。在 `interactive` 上测试非法 `operationId`（空串、129 字符、非法字符返回 400 `invalid-request-id` 零写入）、128 字符合法 `operationId`、未知字段拒绝、`expectedHead` 不匹配（409 `stale-branch`）、实现指纹不兼容（409 `implementation-incompatible`），以及空历史或全在 `keepRecentTokens` 保留尾部内返回 `noop` 且零模型采样。
- [x] 1.2 **空闲互斥矩阵与幂等**：验证①活动主轮运行中、存在排队输入、存在未 claim 的 `steer` 投递或活动 child 时发起手动压缩返回 409 `compaction-busy`（零写入）；②手动压缩已持久接纳且摘要在途时，并发 `submit`（`followUp`/`steer`/`interruptAndSend`）与另一新 `operationId` 的 `compact` 返回 409 `compaction-busy`、`rewind` 返回 409 `rewind-busy`、`rebind` 返回 409 `session-busy`，均零写入；③同 `operationId` + 同 `expectedHead` 在途与终态重试均按当前 `read` 返回 200 原记录不重复采样，同 `operationId` + 不同 `expectedHead` 返回 409 `compaction-id-conflict`。
- [x] 1.3 **W-05 复用、原文保留与 B 波 `recall` 联动**：在 `interactive` 多轮完成（含普通工具调用、A 波 `p1.` 截断回执与更正说明）并空闲后执行手动压缩。核对摘要请求无工具、仅覆盖闭合旧前缀并保留 `keepRecentTokens` 尾部；采用后原不可变历史与逻辑 `branch.head` 不变、不新增伪 turn 或伪安全点；测试非法五节/越界 `[ref:ID]`/未缩短候选被拒采且不追加二次采样。采用成功后提交下一轮问题，验证首个 `answer` 使用该手动摘要并保留被覆盖的用户输入原文、自动注入 `recall`（及必要 `read_artifact`），模型通过 `recall` 找回并精读被手动压缩收起的原工具回执，再沿 `p1.` 读完附件，原业务工具全程恰执行 1 次。核对 `GET /usage` 将手动压缩 `attempt` 计入 session 级 `byPurpose.summary` 且不误归到单条业务输入 `requestId`。
- [x] 1.4 **分阶段授权与撤权零交付**：分别在接纳边界拒绝/不可确认 `configure` 与所选模型 `execute`（断言 403/503 且零写入、不占空闲互斥锁）；在接纳后、采样派发前与已存候选采用前分别撤销或置不可确认被覆盖区间内某条工具调用的具体 `prepared` 资源读权（含 `sources` 级与单资源 `prepared` 级），断言明确拒绝则零发送/零采用并收尾授权失败、原历史与原采用不变，不可确认则保持 `blocked` 等待显式 `recover`。
- [x] 1.5 **取消优先、分叉边界与崩溃恢复不重采样**：注入以下断点并冷关重开：①接纳批次半写入（尾部修复回归空闲）；②接纳已落盘但摘要未派发（冷开零派发，`recover` 沿原 `operationId`、原冻结配置与原期限续跑且至多 2 次 attempt）；③**摘要 `result` 已持久化但采用尚未提交**（冷开零派发，`recover` 直接校验已存候选并复核当前材料 `read` 后原子采用，**模型 attempt 计数不增加**）；④采用已提交但回执丢失（同 `operationId` 重试返回 200 原回执）；⑤摘要在途时提交会话取消，迟到合法候选被丢弃且原历史不变；⑥从手动压缩前的较早安全点 `rewind` 建立新分支不继承该手动采用，而从采用后新收尾安全点分叉则继承。

## 2. TypeScript

- [x] 2.1 在 `views.ts` 公开 `capabilities.manualCompact`，在 `session.ts`、`branchAdmission.ts`、`idle.ts`、`compaction.ts`、`summaryResume.ts` 与 `recall.ts` 实现空闲手动压缩的串行互斥、接纳/采样/采用授权、已存候选恢复与 B 波召回衔接，并同步受影响模块 README 与语言规范。[原生规范](../../../typescript/openspec/specs/native-runtime/spec.md) · [视图能力](../../../typescript/src/core/surface/views.ts) · [压缩执行](../../../typescript/src/core/execution/compaction.ts) · [上下文压缩](../../../typescript/src/core/context/compaction.ts) · [会话协调](../../../typescript/src/session/session.ts) · [摘要恢复](../../../typescript/src/session/summaryResume.ts) · [召回](../../../typescript/src/session/recall.ts)
- [x] 2.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `typescript/` 运行 `PATH=/opt/homebrew/bin:$PATH npm test` 与 `PATH=/opt/homebrew/bin:$PATH npm run check`。[压缩触发测试](../../../typescript/test/compaction-trigger.test.ts) · [摘要恢复测试](../../../typescript/test/summary-resume.test.ts) · [重绑互斥测试](../../../typescript/test/session-rebind.test.ts) · [历史召回测试](../../../typescript/test/recall-compacted-history.test.ts)
- [x] 2.3 扩展独立 tarball 消费者覆盖空闲手动压缩 → 已存候选冷恢复（或重开验证）→ 新主轮 `recall` 召回被压缩回执，在 `typescript/` 运行 `PATH=/opt/homebrew/bin:$PATH npm run test:package`。[包消费入口](../../../typescript/scripts/check-package.mjs)

## 3. Python

- [x] 3.1 在 `views.py` 公开 `capabilities.manualCompact`，在 `session.py`、`admission.py`、`idle.py`、`compaction.py` 与 `recall.py` 实现空闲手动压缩的串行互斥、接纳/采样/采用授权、已存候选不重采样恢复与 B 波召回衔接，并同步受影响模块 README 与语言规范。[原生规范](../../../python/openspec/specs/native-runtime/spec.md) · [视图能力](../../../python/src/solaris_agent/core/surface/views.py) · [压缩执行](../../../python/src/solaris_agent/core/execution/compaction.py) · [上下文压缩](../../../python/src/solaris_agent/core/context/compaction.py) · [会话协调](../../../python/src/solaris_agent/session/session.py) · [空闲准入](../../../python/src/solaris_agent/session/admission.py) · [召回](../../../python/src/solaris_agent/session/recall.py)
- [x] 3.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `python/` 运行 `.venv/bin/python -m pytest -q tests`。[压缩触发测试](../../../python/tests/test_compaction_trigger.py) · [摘要恢复测试](../../../python/tests/test_summary_resume.py) · [重绑互斥测试](../../../python/tests/test_session_rebind.py) · [历史召回测试](../../../python/tests/test_recall_compacted_history.py)
- [x] 3.3 扩展独立 wheel 消费者覆盖空闲手动压缩、冷开恢复与新主轮 `recall` 召回主链，在 `python/` 运行 `.venv/bin/python scripts/check-package.py`。[包消费入口](../../../python/scripts/check-package.py)

## 4. Rust

- [x] 4.1 在 `views.rs` 公开 `capabilities.manualCompact`，在 `admission.rs`、`rebind.rs`、`driver.rs`、`compaction.rs` 与 `recall.rs` 实现空闲手动压缩的同步提交守卫互斥（不持锁等待模型 I/O）、分阶段授权、已存候选不重采样恢复与 B 波召回衔接，并同步受影响模块 README 与语言规范。[原生规范](../../../rust/openspec/specs/native-runtime/spec.md) · [视图能力](../../../rust/src/core/surface/views.rs) · [压缩执行](../../../rust/src/core/execution/compaction.rs) · [上下文压缩](../../../rust/src/core/context/compaction.rs) · [准入控制](../../../rust/src/session/admission.rs) · [驱动循环](../../../rust/src/session/driver.rs) · [召回](../../../rust/src/session/recall.rs)
- [x] 4.2 新增/扩展公开入口对抗性测试覆盖第 1 节全部场景，在 `rust/` 运行 `cargo test`（及按需 `cargo test --features mcp`）。[压缩触发测试](../../../rust/tests/compaction_trigger.rs) · [摘要恢复测试](../../../rust/tests/summary_resume.rs) · [重绑互斥测试](../../../rust/tests/session_rebind.rs) · [历史召回测试](../../../rust/tests/recall_compacted_history.rs)
- [x] 4.3 扩展独立 `.crate` 消费者覆盖空闲手动压缩、冷开恢复与新主轮 `recall` 召回主链，在 `rust/` 运行 `python3 scripts/check-package.py`，并在验证结束后按项目约定清理本项目 `rust/target/`、保留 `rust/Cargo.lock`。[包消费入口](../../../rust/scripts/check-package.py)

## 5. 跨语言验收与归档条件

- [x] 5.1 对拍三语言 `capabilities.manualCompact`、空闲互斥矩阵（`submit`/`rewind`/`rebind`/`compact`）、`noop` 零采样、分阶段授权（`configure`+`execute` / 材料 `read`）、已存候选恢复零重采样、B 波 `recall` 联动及三份源码外包消费证据；受控脚本 provider 验收与真实线上模型联调分别记录。
- [ ] 真实线上模型联调（本里程碑使用受控 provider 与本地 SSE endpoint）。
- [ ] 5.2 运行根与三语言 `openspec validate --all --strict --no-interactive` 全部通过后，再同步更新[实施矩阵](../../../docs/implementation-matrix.md)、根/语言文档、模块 README 及统一评估的 schema（`interactive-channel`、`tool-conversations` 及协同的 `usage-statistics`）/发包版本映射并归档。
