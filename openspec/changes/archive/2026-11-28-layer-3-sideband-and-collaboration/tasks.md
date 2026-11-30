# Tasks: Layer 3 — Conversation 级非侵入 sideband 原语与成对合成跨对话协作

## 1. `conversation.sideband` 核心原语与 `probe`
- [x] 1.1 在 `Conversation` 上实现三阶段 `sideband(spec)` 原语：`captureSnapshot`（闭合边界 `snapshotSeq` + `stagedBackfills` 叠加）、`isolatedSample`（复用 `lockedTools` + `tool_choice: 'none'` + 可选 `outputSchema` 校验 + 豁免前台单轮步数配额）与串行 `onComplete(output, commit: SidebandCommit)`。
- [x] 1.2 实现 `SidebandCommit` 四类受控提交动作（`recordSyntheticExchange`、`commitCompactionView` CAS 槽位、`setConversationMeta`、纯只读返回）及持久 `stagedBackfills` 在 `BoundaryCommit` 的原子排空合入。
- [x] 1.3 基于 `conversation.sideband` 实现零历史污染的宿主探针辅助接口 `conversation.probe`。

## 2. 成对合成工具记录与跨对话通信升级
- [x] 2.1 在消息记录与模型线协议适配层支持 `synthetic: true` 成对 `assistant(tool_calls) + role: 'tool'` 交换，确保启用思维链的模型在序列化合成 `assistant` 节点时自动携带 `reasoning_content: ""`，且不扣减 `maxTurnToolCalls`。
- [x] 2.2 重构 `conversation_ask` 为基于目标 `conversation.sideband` 的双端留痕实现（调用方工具回执 + 目标侧 `conversation_consulted` 合成记录）。
- [x] 2.3 重构 `conversation_send` 为四态零丢弃路由：`'idle'` + `'persistent'`（`autoWake !== false`）入箱并自动唤醒开启新轮次，`'active'`/`'paused'` 安全排队入箱，仅 `'closed'` 返回 `target-closed`；投递内容在目标 `BoundaryCommit` 封装为 `conversation_inbox_delivery` 合成工具对，严禁注入 `role: 'user'`。

## 3. `conversation_observe` 四源唤醒与无环等待图
- [x] 3.1 将 `conversation_observe(wait=true)` 完整接入 Layer 2 的 `SuspendWait` 车道，在 `BatchAdmit` 同步执行 `DependencyWaitGraph` 环路检测（成环返回 `deadlock-detected`）。
- [x] 3.2 打通全部四类唤醒源（目标状态收敛/暂停/重挂载、目标发来 `conversation_send`、观察者收到宿主 `steer`/`interrupt`/`cancel`、`timeoutMs` 到期）及崩溃恢复清理。

## 4. 验证与归档门禁
- [x] 4.1 TypeScript 原生 SDK 完成 Layer 3 实施、Prefix KV Cache 载荷字节一致性断言、连续 `ask` 可见性测试、思维链模型线协议测试、多智能体死锁/唤醒回归测试及独立 Carbon 复审 **`PASS / GO`**（详见 `typescript/openspec/changes/2026-11-28-ts-layer-3-sideband-and-collaboration/`）。
- [x] 4.2 Python 原生 SDK 完成 Layer 3 全部特性与对抗回归（[test_layer_3_sideband_and_collaboration.py](../../../python/tests/test_layer_3_sideband_and_collaboration.py) 及 [test_adversarial_regressions.py](../../../python/tests/test_adversarial_regressions.py)），通过 3 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.3 Rust 原生 SDK 完成 Layer 3 全部特性与对抗回归（[layer_3_sideband_and_collaboration.rs](../../../rust/tests/layer_3_sideband_and_collaboration.rs) 及 [adversarial_regressions.rs](../../../rust/tests/adversarial_regressions.rs)），通过 4 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.4 执行本层契约归档（已合并至 `openspec/specs/` 并归档至 `openspec/changes/archive/`）。
