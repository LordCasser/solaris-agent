# 已验证前缀上的 Rust 写集校验

共享行为以根 [multilanguage-sdk 增量](../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md) 为准。详细依赖分析、测量及失败验证在 [journal-candidate-validation](../../../../docs/journal-candidate-validation.md)。

`Journal::open_incremental` 只为同一私有 Journal 选择热校验函数；冷 open/repair 仍用原 full validator。候选仍是共享原 Value 的 Arc/BTreeMap，写入成功才发布 records/seq。逐记录规则只有一份：full 传入全部键，热路径传入本批键，init 和 current/branch 的全局约束每批检查。

追加不改变已验证的固定历史前缀；不可变记录改写在本批与旧值比较。对于会替换旧 history 槽、覆盖已有 history alias、改变原输入来源、改变已引用摘要、改写 compaction 或 branch 创建边界的批次，恢复完整校验。普通 input terminal、call 首次 outcome 和普通 request 首次 result 保存不触发完整回退。不会用手写第二套局部业务规则替代 full 规则。

不相关记录插入跳过 timeline Indexes 的 Arc::make_mut；跟踪的 input/call/conversation/message/history-base/node 继续按原序更新索引。没有反向业务账本，没有后台索引或另一提交锁。main BTreeMap 的首写 COW 和相关 timeline root 映射的 COW 仍线性复制键/Arc；测得的绝对成本不足以证明需要新持久集合依赖或自建 overlay。
