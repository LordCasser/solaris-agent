# 在 Python 原生运行时实现 timeline 分支

## Why

根 [add-timeline-branch-rewind](../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 要求安全分叉、显式 workflow 续行及固定路径读取。原线性 messageCount 与全文件最新记录无法同时保存 A4 和 A3→B4。

## What Changes

在原 session JSONL 批次内保存不可变 node、branch、point、current 与 rewind receipt。Journal 从每个完整批次派生持久 treap 记录版本、分块平衡消息序列和稀疏输入/调用索引；索引不写入第二个文件。Session 增加 safe_points/rewind，interactive/workflow 新接纳及取消要求显式 branch_id；HTTP 沿同一入口。workflow 新 submission 从截点固定 checkpoint/parsed 值推进，继承事实保持原 owner。

## Impact

Python 内部日志格式发生明确变更，不迁移或覆盖旧数据卷；旧卷须离线保留，以新目录创建本轮格式。包和共同 schema 首次发布前仍为 0.1.0。共同公开行为由根 change 维护，本 change 只规定 Python 的索引、锁、线程与发布边界。全 dict 候选复制与完整 Journal 校验仍是 D-J01 独立债务。
