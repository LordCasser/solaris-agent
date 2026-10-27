# 固定保存字段，只允许一次采用

`history::read_payload` 按 request 冻结的 `history.compaction` 查当前 `compaction:{id}`，再以其 summary 引用读取保存的 result.text。`validate_changes` 对已有 compaction 变化回退 full，但 full 只验证当前引用能否读取，未限制旧 compaction 自身不可变。因此换成另一个合法 summary 仍能通过。

精简内部 Journal 复现可复用 `journal_candidates.rs` 的 `Pair`：

1. 第一批保存 init、两条 assistant message、`request:s1` 与 `request:s2`，各自 payload 固定相同原历史，result.text 分别为 `old summary`、`new summary`；保存 `compaction:span={historyId:"h",from:0,to:2,summary:"s1",replacement:"request:frozen"}`，并保存 `request:frozen.payload.history={id:"h",count:2,compaction:"span"}`。
2. 捕获 Arc Records 快照并读取旧 payload，包含 `old summary`。
3. 第二批仅写 `compaction:span`，保持原字段但令 `summary:"s2"`，不写 node。
4. 实际 optimized/full Journal 均接受，独立从两份文件 full cold 重开也接受；当前/冷 records 的旧 request 输出 `new summary`，第一批 Arc 快照仍输出 `old summary`。

`Stored::compact` 正常创建新的 span ID，并在相同 source requestRef 已有 span 时复用原保存值，首次采用只补写 replacement；当前公开 runtime 不主动执行上述已采用 span 的 summary 改写。问题是内部持久接纳缺少不变量，不是 D-J02 同值 node 的派生 root 机制。

修复位于 `validate_record_set`：旧值完全相同则允许；否则只允许旧 object 的 replacement 尚为 null/缺省、新 replacement 为 string，并且整个新值恰好等于原值补写该字段。因而首次采用不能夹带其他字段变更，采用后不能换值、回退、删除或新增字段。比较完整 JSON，保留未来或开放字段的原身份，不维护字段名单。对象判断只保证本次补写可定义，不顺带为既有未引用记录建立完整 schema 校验。

原 `validate_changes` 对 compaction 变动的 full 回退保留；完整、写集和 cold 都调用同一个逐记录规则。cold 对每个完整批次使用 previous，不允许坏中间行被后来原值写入伪修复。正常首次 span、保存 summary.result、原样补写 replacement 分属原提交；其 source/replacedBy、新 replacement request 与 conversation 仍由 `Stored::compact` 原子采用，不改业务流程、预算或资格检查。

实际回归先以合法 S1→S2 变更触发红测试，再验证每个旧字段变更/删除与同值重复；pending 测试覆盖夹带变更、坏 replacement、候选结果保存后真实 journal 重开、首次采用、采用后 cold 和原始 request/Arc payload。分叉 fixture 继承 S1，在兄弟路径采用 S2/B3 时保留旧摘要、head 与 payload。真实 read-only writer 失败候选也包含 replacement 补写，证明失败不发布；既有运行时的在途 summary 恢复、候选结果恢复、取消前未采用和合法压缩测试共同覆盖公开入口。
