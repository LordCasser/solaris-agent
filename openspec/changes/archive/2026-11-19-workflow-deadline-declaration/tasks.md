# Tasks

设计依据见 [design.md](design.md)；合同 delta 见 [specs/workflow-channel/spec.md](specs/workflow-channel/spec.md)。三语言写入范围互不重叠，可并行；每项独立验收。

## 1. Rust 实现

- [x] 1.1 `definitions/workflow_channel.rs`：`WorkflowChannel` 增加 `timeout_ms: Option<u64>`，`define_workflow_channel` 以 `valid_limit` 校验（与 `loop_channel.rs` 同形）。
- [x] 1.2 `definitions/channel.rs`：`timeout_ms()` Workflow 分支改为读取声明；审计全部 `timeout_ms()` 调用点确认无其他 kinds 行为变化。
- [x] 1.3 `session/workflow.rs::admission` 与 `session/continuation.rs` 续行记录：`channel.timeout_ms()` 为 `Some` 时写 `deadlineAt`（`deadline_after`，loop `round_record` 同形）；续行按自己的接纳时刻起算。
- [x] 1.4 `definitions/configuration.rs::limits()` Workflow 分支补 `timeoutMs` 限额项（ceiling = 声明值，loop 同形）。
- [x] 1.5 `server/implementation.rs`：workflow 描述符对 `timeout_ms` 的取舍与 loop 分支既有处理一致。
- [x] 1.6 测试（design 验证计划 1–8，`use_clock` 注入）；`cargo test` 全量。
- [x] 1.7 更新 `definitions` 与 `session/workflow` 相关模块 README。

## 2. TypeScript 实现

- [x] 2.1 `definitions/workflowChannel.ts`：limits 声明增加 `timeoutMs?: number`（校验同 loop）；删除"deadline belongs to a loop round"类过时注释。
- [x] 2.2 `session/workflow.ts::stageAdmission` 写 `deadlineAt`；TS 续行记录构造同形写入（新接纳时刻起算）。
- [x] 2.3 配置面限额键集合对齐（workflow 开放 `timeoutMs`，ceiling = 声明值）。
- [x] 2.4 测试（同 1.6 场景，时钟注入）；`PATH=/opt/homebrew/bin:$PATH npm test` 全量。
- [x] 2.5 更新 workflow 模块与 test README。

## 3. Python 实现

- [x] 3.1 `definitions/workflow_channel.py`：`_limits` 纳入 `timeoutMs`（校验同 loop）。
- [x] 3.2 `session/workflow.py` 接纳记录与 `session/continuation.py` 续行记录写 `deadlineAt`（同形）。
- [x] 3.3 配置面 `allowed` 键集合对齐。
- [x] 3.4 测试（同 1.6 场景）；`.venv/bin/python -m pytest -q tests` 全量。
- [x] 3.5 更新 workflow 模块 README。

## 4. 根层收尾（架构 agent）

- [x] 4.1 根 spec 主文按 delta 增加 Requirement（schema 登记保持 `0.1.0`）。
- [x] 4.2 实现矩阵登记；三语言验收汇总。
- [x] 4.3 openspec 校验通过后归档；版本随下次正式发布统一 `0.2.0`（与 request 同 key 唯一同一批次，树内版本字段按发布流程届时同步）。
