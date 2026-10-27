# 保留 node 第一次提交时的派生 root

`Records` 使用 Arc COW 持有事实表与 `timeline::Indexes`。Rust 的冻结 payload 显式保存 history id/count、compaction 与 notes，没有 Python 的 head 到整份 Records 版本表；node 则固定 conversation 元数据，派生完整路径和资源引用序列。

问题在 `Indexes::insert` 的 node 分支：相同 JSON 再写一次，也从当前父路径和 call 重新构造 resources。一个 evidence 已保存、outcome 尚未终结的 call 可以通过原内部 validator 修改 prepared；同批先写 call 再写旧 node，旧 head 的 `resources` 就从 original 参数变成 changed。旧快照仍为 original，冷重放接受 changed。这会改变 `Stored::access` 对原 head 重新授权时使用的具体工具参数。

最小规则是在 node 索引插入前检查该 key 是否已存在于候选事实表的旧值中。已存在就保留该候选继承的原 path/resources；主事实值仍按原流程写入，原 validator 继续拒绝不同值 node。相同值写入不重建派生身份，cold 逐批重建采用完全相同规则。新 node、后继 node 和 rewind 共享前缀沿用原路径构造，不引入新缓存或不可变 call 规则。

`Pair` 使用独立 optimized/full Journal，各自逐批从持久文件重开完整 oracle。测试覆盖 call/node 两种顺序、合法后续摘要和 conversation、非法旧记录、旧 payload/Arc 快照、安全点、rewind 的 history-base 和新后缀，以及旧资源传给后继 head。现有 read-only writer 故障测试增加同值 node 和候选 call，证明 append 失败时原资源与序号不发布；partial write、关闭所有权与公开 timeline 回归继续保留。

审查还发现已有 compaction 的合法 summary 引用可被内部批次改为另一个合法 summary，从而改变旧 payload；它不依赖 node 复写，属于独立的 compaction 不可变约束债务，记录在 [原生证据](../../../../docs/journal-candidate-validation.md)，本轮不修改其一般规则。
