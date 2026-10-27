# Python Journal 写集候选与受影响校验

## Why

根 [D-J01](../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) 要求把 Journal 容器、值、版本索引与完整校验的成本分开测量。Python 原 dict 候选复制全部条目；每批完整校验还重新投影每个旧冻结请求。消息与请求各 1024 条的受控前缀，一个无关控制记录更新触发 524801 次记录读取。

## What Changes

复用 `timeline.py` 的持久 treap 与不可变分块序列保存当前表及插入顺序，候选只复制 root 引用并更新写集。热校验按不可变记录诞生、少量明确的可变跨引用、消息归属和当前完整状态验证；内存反向边不保存逐消息请求依赖。冷重建逐批继续调用原完整 `_validate`，保留为差分 oracle。

## Impact

仅改变 Python 内部候选容器与校验，没有新增依赖、磁盘文件、启动快照、产品开关、HTTP/SDK 字段、JSONL 格式或错误合同。事件循环所有权、线程追加确认、faulted 与取消/close 等待边界保持不变。版本维持 `0.1.0`。测量、限制和验证证据见 [journal-candidate-validation](../../../../docs/journal-candidate-validation.md)。
