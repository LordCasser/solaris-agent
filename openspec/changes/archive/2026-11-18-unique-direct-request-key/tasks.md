# Tasks

设计依据见 [design.md](design.md)；合同 delta 见 [specs/workflow-channel/spec.md](specs/workflow-channel/spec.md)。三语言写入范围互不重叠，可并行；每项独立验收。

## 1. Rust 实现

- [x] 1.1 `rust/src/core/execution/workflow/invocation.rs`：`Gate` 增加 `active_requests` 集合与请求登记入口（gate 锁下 closed/live 检查 + 插入，RAII guard 释放，锁序 gate→SessionState，不持锁跨 await）。
- [x] 1.2 `rust/src/core/execution/workflow/context.rs`：`request()` 在 `stable_key` 校验后、配置解析与缓存查找前登记；所有退出释放。`sample`、`commit_sample`、缓存与重放语义零改动。
- [x] 1.3 测试（Tier 2，真实 advance 入口）：同 key 第二次在途拒绝 + provider 恰一次 + 完成后顺序调用走缓存；在途期间 `save` 可提交；不同 key 并发独立；被拒调用零冻结请求/attempt。
- [x] 1.4 更新 `rust/src/core/execution/workflow/README.md`（当前功能与 context.rs/invocation.rs 文件介绍）。

## 2. TypeScript 实现

- [x] 2.1 `typescript/src/core/execution/workflow/context.ts`：`activeRequests` 集合；`requestOnce` 在 `validKey` 后同步 check-then-add、`finally` 释放；不进 `admissible`/`qualifyPhase`。
- [x] 2.2 测试：同 1.3 三组场景（Node >= 24，`PATH=/opt/homebrew/bin:$PATH npm test`）。
- [x] 2.3 更新 workflow 模块 README 的对应说明。

## 3. Python 实现

- [x] 3.1 `python/src/solaris_agent/core/execution/workflow/context.py`：`_active_requests` 集合；`request` 在 `valid_key` 后 check-then-add、`finally` 与 `_release(task)` 一并释放；不进 `_active_investigations` 门。
- [x] 3.2 测试：同 1.3 三组场景（`.venv/bin/python -m pytest -q tests`）。
- [x] 3.3 更新 workflow 模块 README 的对应说明。

## 4. 根层收尾（架构 agent）

- [x] 4.1 根 spec 主文更新：`openspec/specs/workflow-channel/spec.md` 按本 change delta 增加 Requirement（保持 schema 登记为 `0.1.0`）。
- [x] 4.2 [实现矩阵](../../../docs/implementation-matrix.md)登记本 change 进度。
- [x] 4.3 版本登记：本 change 已在 proposal 声明下次正式发布三语言包统一 `0.2.0`；树内版本字段与 CHANGELOG/README 映射按 [发布流程](../../../docs/release.md) 在正式发布时一次性同步。
- [x] 4.4 三语言验收通过、openspec 校验通过后归档。

## 附：随本批次的独立微项（不属本 change 合同）

- [x] Rust `ValidateOutput` 类型别名补参数顺序说明（`(output, 状态)`，skynet 实测发现的位置歧义，纯文档）。
