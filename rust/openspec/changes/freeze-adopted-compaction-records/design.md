# 独立复现与待定规则

`history::read_payload` 按 request 冻结的 `history.compaction` 查当前 `compaction:{id}`，再以其 summary 引用读取保存的 result.text。`validate_changes` 对已有 compaction 变化回退 full，但 full 只验证当前引用能否读取，未限制旧 compaction 自身不可变。因此换成另一个合法 summary 仍能通过。

精简内部 Journal 复现可复用 `journal_candidates.rs` 的 `Pair`：

1. 第一批保存 init、两条 assistant message、`request:s1` 与 `request:s2`，各自 payload 固定相同原历史，result.text 分别为 `old summary`、`new summary`；保存 `compaction:span={historyId:"h",from:0,to:2,summary:"s1",replacement:"request:frozen"}`，并保存 `request:frozen.payload.history={id:"h",count:2,compaction:"span"}`。
2. 捕获 Arc Records 快照并读取旧 payload，包含 `old summary`。
3. 第二批仅写 `compaction:span`，保持原字段但令 `summary:"s2"`，不写 node。
4. 实际 optimized/full Journal 均接受，独立从两份文件 full cold 重开也接受；当前/冷 records 的旧 request 输出 `new summary`，第一批 Arc 快照仍输出 `old summary`。

`Stored::compact` 正常创建新的 span ID，并在相同 source requestRef 已有 span 时复用原保存值，首次采用只补写 replacement；当前公开 runtime 不主动执行上述已采用 span 的 summary 改写。问题是内部持久接纳缺少不变量，不是 D-J02 同值 node 的派生 root 机制。

后续应明确重复同值 compaction 与字段变动的一致规则，依靠现有日志和完整 validator，不新增第二份摘要账本或迁移层；实施前再核对合法摘要采用/恢复批次。当前仅记录，D-J02 不修该规则。
