# Rust timeline 与共享历史索引

## Why

承接根 [add-timeline-branch-rewind](../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 的共同合同。Rust 原先的可变 `conversation:main` 和线性消息地址不能独立固定旧分支、安全点和请求投影。

## What Changes

- 用同一 JSONL 的不可变 timeline node、safe point、branch、current 和 rewind receipt 保存路径与控制结果；只保存必要的 conversation/checkpoint 版本，不为每个 head 保留完整 BTreeMap。
- `Records` 随候选派生 Arc 分块平衡消息/路径序列及输入、来源和调用稀疏索引；写入成功一起发布，可从日志重建。
- 公开 `InputOptions`、`CancelOptions`、`HistoryOptions`、`SafePointsOptions`、`BranchHead`、`RewindOptions`；interactive/workflow 接纳和取消显式绑定 branch。
- workflow 续行固定原已解析输入与 checkpoint，重新接纳且使用新预算；继承调查事实保持原 owner。

## Impact

首次发布前仍为 `0.1.0`，这次 SDK 参数变更不维护旧调用签名。旧版 interactive/workflow 数据卷缺少 timeline 控制记录时拒绝为 corrupt-session，应离线保留，不能以新运行时静默重写。generation/loop 不新增分支。

本地 change 只定义 Rust 实现约束，不复制共同 HTTP/行为规格。根跨语言验收由根 change 记账；本 change 保持未归档，等待统一审查。
