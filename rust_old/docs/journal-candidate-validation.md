# Journal 候选与写集校验

D-J01 只处理 Rust Journal 的候选/校验成本，共同语义见根 [change](../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)，原生约束见 [本地 change](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)。公开 API、HTTP、JSONL 与版本均不变。`148ac13` 的模型身份/usage 未来设计不属于本次实现。

## 测量后的选择

`Records` 包含 `Arc<BTreeMap<String, Arc<Value>>>` 和一个 `Arc<timeline::Indexes>`。快照只递增两个 Arc；候选首写复制整表键与 Arc，正文不复制。原 `insert` 即使写 state/attempt/request，也先对完整 timeline 索引执行 COW。原 validator 每批遍历全部记录，重新读取每个 conversation、每个冻结请求的历史，并分配这些历史的 JSON 投影。

测量使用 `cargo test --lib journal_candidate_costs -- --nocapture` 和 `cargo test --lib unrelated_write_shares_timeline_index_roots -- --nocapture`。`cfg(test)` 线程局部计数器记录实际逐记录校验访问和原消息 Value 克隆次数；候选表与索引容器的键复制数量来自标准库 COW 全表 clone 的确定性边界和共享指针检查。这不是 malloc 次数或总堆字节计数。128 字节正文、16 个冻结请求的受控样本：

| 原消息 | 原记录数 | 单次 full 访问/消息克隆 | state 写集访问/消息克隆 | 两批冷重建访问/消息克隆 |
|---:|---:|---:|---:|---:|
| 256 | 274 | 275 / 4352 | 1 / 0 | 824 / 13056 |
| 2048 | 2066 | 2067 / 34816 | 1 / 0 | 6200 / 104448 |

两批分别保存完整 fixture 和 state，cold 对每批完整验证后再验证最终状态。1000 次快照约 10–18µs。首次基线候选约 30/106µs，full 约 4.76/37.65ms；改后 state 候选约 17/97µs，写集校验约 2.9/5.5µs；两批 cold 约 19.5/141ms。真实文件 parse/read 和 full 的成本包含在 cold 墙钟内；热候选/校验计时不包含 append。数字是本机 debug 样本，不代表吞吐容量、尾延迟或掉电持久性。

另以 256/2048 个 timeline node 构造路径及资源 root：state 更新保留相同 Indexes Arc，将索引映射键复制从 512/4096 降到 0；相关 input 写入仍复制 512/4096 个索引映射键并共享原序列/正文。主记录表仍复制 256/2048 个键/Arc；示例 state 候选约 15/149µs，相关 input 候选约 33/312µs。

本轮消除重复完整历史校验和无关索引 COW。主 BTreeMap 首写、相关 timeline 索引 root 映射首写仍 O(N)；新 request/conversation 的必要历史检查仍按其固定 count 执行。优化后表复制成为小写集样本的主要剩余成本，但绝对值约百微秒，尚不足以要求新持久集合依赖、自建层叠 overlay 或索引账本；不把整次 commit 写成 O(写集) 或 O(log M)。cold 的逐批完整校验保留原成本，以保留历史 oracle。

## 为什么旧引用仍被检查

`validate_record_set` 是 full 和 optimized 共用的规则。full 使用整表迭代，热路径按本批 key 直接 get，不先扫描整表再 filter。init 的 owner/session/kind 及 timeline-current 对 branch/head/frozen 的关系每批检查。原未使用的 histories 临时 Map 删除，不承担任何规则。

合法前缀中的旧记录已经验证过。需要重新检查它们的情况按实际读取关系判断：

| 本次变更 | 旧 reader 与处理 |
|---|---|
| init 的现有值变化 | owner/kind 影响所有历史和分支，full |
| message 写入的位置小于既有 history 长度 | 可能覆盖旧冻结前缀，包含 `:00` 这类别名；full，原 message 改写规则仍拒绝 |
| history-base 的目标 history 已存在 | 可能替换旧 history root，full；branched 的旧 base 同样受不可变规则限制 |
| 旧 input 的 submissionId/parsed/content 变化 | safe-point 固定原输入；compaction 还经 input_by_turn 检查原正文，full |
| 新/旧 input 覆盖已有 turn 的不同正文 | 新 key 也能改变旧来源索引，full；不因 key 首次出现而忽略 |
| 已有 compaction 改写 | 旧 request 通过 compaction 读取原范围、historyId、summary 等，full |
| request 的 result.text 改变，且旧 compaction 引用该 request | 范围查找已有 `compaction:`，重新 full 检查旧压缩请求；普通首次 result 不需要 full |
| 已有 branch.createdSeq 改变 | 旧 rewind 回执比较创建提交，full |

其他依赖保持原不变量：新消息只追加到旧固定 count 之后；新 base 不覆盖旧 root；node/safe-point/rewind/message 的旧值改写在写集与 previous 比较。旧 pending call 不可能已被合法 completed conversation 使用，已终结 call 本身不可变，所以首次 outcome 无需全表回退。旧 request payload 固定，已保存 result 不可改写。conversation 的 id/count/turn/terminal 变化验证该项和所引用 call；旧 node/safe-point 保存的是原 conversation 值，既有 validator 不通过可变 conversation 索引读取它们。新 safe-point 的 workflow revision、previous active child/result 与闭合工具历史仍执行全部原规则。

这是一种有完整回退的依赖证明，不维护第二套反向索引。正常 input stop/terminal、call 首次终结、attempt usage、request 首次 result 以及追加 timeline 的提交都可使用写集。风险字段变更取回完整检查，不按记录名称整体豁免。

## 发布、失败与对照

`Journal::open_incremental` 是私有模块内的装配入口；同步 commit 和原 StateGuard::blocking 不变。candidate 的 Value、主表及相关 timeline root 先生成，validate/编码/append 全部成功才替换 records/seq。runtime 的 owned guard 同时覆盖资格检查、写入、publish 和通知；没有第二锁、产品开关或后台任务。记录校验错误保持原 Error，冷文件错误仍统一 corrupt-session。

冷 open/repair 始终逐批执行 full(previous)，最后再 full(None)。不会只校验最终快照；坏中间行即使后续行伪装修复也被拒绝。文件 append/换行失败仍 fault，不发布候选；完整行保存但调用方丢弃等待时，阻塞所有者保有 guard，close 等到提交及至多一次通知完成，再失效旧资格。

`internal_tests/journal_candidates.rs` 对每个合法/损坏批次分别提交到 optimized Journal 和独立 full Journal，比较结果/Error、records、seq；每批从各自持久文件重新 open(full)，不复用热候选索引。旧 Arc 快照保留原值。覆盖冻结 payload/result、非法 message 位置别名、旧摘要输入/turn 别名、compaction 源、current/branch/node/safe-point/history-base、坏中间批次和实际优化路径的阻塞所有权/丢回执/close。

原 storage、journal 与 integration 测试继续验证半行、read-only writer、失败不发布、rewind 竞争、旧授权/停止/恢复和工具配对；它们与新的冷 oracle 一起作为等价性证据。没有进行真实 provider 联调或断电实验。最终命令与数量见 [development](development.md)。

## D-J02：重复旧 node 保留原资源与路径

对 [Python D-J02](../../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 的独立核对复现了 Rust 的同范围缺陷。Rust 没有 head 到整份 Records 的版本表，冻结 payload 显式固定 history id/count、compaction 与 notes；但 `Indexes::insert` 会对重复旧 node 重建 path/resources。内部批次改动 evidence 已保存、outcome 未终结的 call.prepared，再同值写回旧 node，full/hot 和各自文件 cold 均接受，旧 head 资源参数却从 original 变成 changed，原 Arc 快照仍为 original。`Stored::access` 会以这组资源的 prepared 作为具体工具的当前授权参数。

修复见 [Rust D-J02](../openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)：已提交 node 直接复用其 path/resources，主记录照原流程更新，相同 JSON 允许，不同 JSON 仍由原 validator 拒绝。prepare、publish、cold 都通过同一 `Records::insert`，不增加校验开关、平行版本表或 call 一般不可变规则。后继节点从原资源 root 继承。公开 runtime 当前只创建新 node，保存 evidence 后也不改写 prepared；内部 Journal 是复现入口。

新增两个实际 Journal 回归：`repeated_node_keeps_original_resource_arguments` 覆盖 call/node 双向顺序、非法旧 node 拒绝、后继 root 与独立 cold 的原授权参数；`repeated_nodes_preserve_frozen_payloads_across_later_facts_and_rewind` 覆盖同值 node/compaction、新摘要与 conversation、非法 message/summary/node、旧 payload/快照/安全点、rewind 的 history-base、新后缀与冷重放。read-only writer 的真实 append 失败回归增加候选 call、同值旧 node 和新后继，证明原资源/记录/序号不发布。既有 partial append、owned guard、关闭和公开 timeline 竞争继续通过。

## D-J03 发现记录（D-J02 阶段）

临时内部 probe 使用 `Pair` 的 full/hot Journal：第一批保存 S1/S2 两个合法 summary、指向 S1 的 span 和引用 span 的冻结 request；第二批只把 span.summary 改为 S2，不写 node。full/hot/两份独立 cold 都接受，旧 request 的当前和冷 payload 变为 S2，旧 Arc 快照仍为 S1。该 probe 实际运行后移除，不将确认既有缺陷的断言当成通过的产品回归。精简复现与未完成任务见 [freeze-adopted-compaction-records](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/design.md)。

`Stored::compact` 首次采用会补写 replacement，恢复沿原 span 复用，当前未发现公开 runtime 更换已采用 span.summary；缺口在内部持久接纳规则。它不依赖重复 node，当时按 D-J03 单列，D-J02 没有混入该修复。实施见下。

## D-J03：保存字段固定与首次采用

独立 [change](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 保留原两阶段流程：首次保存 span，summary.result 后续保存，采用只补 replacement，并同批更新 source.replacedBy、新 replacement request 和 conversation。共同 `validate_record_set` 现要求旧 compaction 同值重复，或旧 object 尚未采用时原样补一个 string replacement；完整 JSON 其余部分必须相同，采用后不再接受任何字段变更/删除。原写集对 compaction 变动的 full 回退保留，cold 仍逐批比较 previous，没有新账本或来源规则。

`adopted_compaction_rejects_rebinding_and_field_deletion` 先对合法 S1→S2 红，再覆盖所有保存字段的变更、删除、新字段、replacement 回退与同值重复，比较旧 Arc/当前/各自 cold payload；伪造中间非法 span、尾部写回原值仍被 open/repair 拒绝。`pending_compaction_only_adds_replacement_and_survives_reopen` 保存候选结果后关闭并重开两个实际 Journal，确认原样首次采用和重试合法、夹带变化失败，旧原文请求不变。分叉 fixture 增加 B 上新滚动摘要，A 的 S2 与共享 S1 及旧 payload 保持各自身份，不能把合法兄弟摘要重绑到旧 span。真实 read-only writer 测试的 replacement 候选写入失败后仍保持未采用；公开 summary 在途、保存候选后恢复、取消前未采用和预算路径沿既有 runtime 回归验证。

## D-J04：持久 turn 输入归属

核对 [Python D-J04](../../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 时，实际 Rust Pair 复现了同正文别身份 alias：新增 input 复用旧 turn 后，full/hot/独立 cold 的旧摘要来源由 one/sub 变 alias/other，旧 Arc 保持 one/sub。Rust 索引本来已 COW；根因是持久事实允许 turn 交换输入归属，正文相等不足以证明来源身份相同。

[本地 change](../openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 在共同 validator 固定已绑定 turn 的 turnId/requestId/submissionId，同时比较 candidate/previous 的 turn 持有者。previous 防止跨批替换，candidate 拒绝同批双 input 争用新 turn，最终 full(None) 也能逐 input 发现冲突。没有新增来源索引，queued 初次绑定与 parsed/terminal 合法更新继续沿原路径。

`same_content_turn_alias_preserves_frozen_input_identity` 由红转绿，覆盖同正文 alias、原身份更换/删除、同批双 alias 两种顺序、queued 首次绑定与合法更新、旧 Arc 和各自冷 payload。非法 alias 中间行后即使尾部再写原 input，open/repair 仍拒绝；D-J04 与 compaction 两阶段规则分别有任务和证据，不扩大成一般 input 不可变或完整来源框架。
