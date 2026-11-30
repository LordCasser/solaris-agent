# `runtime/prompts/` — 随包分发的系统提示词文本资产（L4）

`runtime/prompts/` 存放随 `solaris-agent` TypeScript 包一起分发的 8 份内置系统提示词 Markdown 模板。提示词作为纯文本资产维护并与能力开关同源按需装配（Layer 4a），确保功能关闭时零提示词残留。

## 架构位置与打包方式

- **构建与分发**：`package.json` 的 `build` 脚本在 `tsc` 编译后将 `src/runtime/prompts` 完整复制到 `dist/src/runtime/prompts`，并由 [scripts/check-package.mjs](../../../scripts/check-package.mjs) 强制断言全部 8 份资产存在于发布 `.tgz` 归档内。
- **同源装配**：[messages.ts](../context/messages.ts)、[compactionPlan.ts](../context/compactionPlan.ts) 与 [scheduleProjection.ts](../scheduler/scheduleProjection.ts) 仅在对应能力启用时加载相应提示词并拼入静态系统前缀，保持 Prefix KV Cache 稳定。

## 子目录与资产文件说明（共 8 份）

| 子目录 / 文件路径 | 层级与用途 |
|---|---|
| [foundation/](foundation/README.md)（[baseline.md](foundation/baseline.md) / [guard.md](foundation/guard.md)） | 基础系统护栏与工具/多轮协作材料隔离护栏 |
| [scheduling/](scheduling/README.md)（[base.md](scheduling/base.md)） | Layer 2 统一异步调度静态提示（预算 ≤320 字节，`{{limit}}` 并发上限与迟到结果交付说明） |
| [runtime/](runtime/README.md)（[submit-output.md](runtime/submit-output.md) / [delegation.md](runtime/delegation.md) / [task-board.md](runtime/task-board.md)） | Layer 1 `CompletionPolicy` 提交流程说明、Layer 1/3 跨对话协作工具说明与可选 `TaskBoard` 维护指引 |
| [compaction/](compaction/README.md)（[selective-plan.md](compaction/selective-plan.md)） | Layer 4 选择性跨度压缩默认导向提示（可被 `Profile.context.compaction.prompt` 覆写） |
| [interaction/](interaction/README.md)（[ask-user.md](interaction/ask-user.md)） | Layer 5 HITL 交互提示（仅在 `allowAskUser: true` 时挂载） |
