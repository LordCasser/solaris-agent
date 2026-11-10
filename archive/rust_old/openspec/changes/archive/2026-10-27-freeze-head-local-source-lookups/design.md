# 来源身份由持久归属保证

`history::summary_messages` 使用 `Records::input_by_turn` 重建历史输入的 requestId/submissionId 和正文。Rust 的该索引随 Records Arc COW，旧快照不会被当前插入直接污染；但合法内部批次仍能新增同正文 alias，改变当前与冷重建用于旧 payload 的来源身份。仅比较 content 不能保持冻结语义。

原输入绑定 turn 后，`turnId`、`requestId`、`submissionId` 不再变化；尚未纳入的 queued 输入仍能首次绑定 turn。每个待校验 input 同时与当前候选、previous 的 `input_by_turn` 比较 requestId/submissionId。previous 约束挡住跨批 alias；候选约束挡住同批多个新 input 共用新 turn，并让最终 full(None) 也能发现冲突。实现留在现有 `validate_record_set`，full、写集和逐批 cold 复用，没有新索引、反向账本或全量入口绕行。

`same_content_turn_alias_preserves_frozen_input_identity` 先以实际 `Pair` 复现：generation、user message、原 input、合法 summary/adopted span 与冻结 request，新增同正文别身份 alias 后，full/hot/cold 的来源从 one/sub 变 alias/other，旧 Arc 仍 one/sub。修复后拒绝该批；同时验证旧 input 身份更换/移除、同批左右两种顺序的 alias、queued 首次绑定，以及 parsed/terminal 合法更新。坏 alias 中间行即使被尾部原 input 写入伪修复，open/repair 仍逐批拒绝。

正文、parsed、期限与安全点之间的既有校验继续生效；本轮只固定持久 turn 归属，不把完整 input 改成不可变记录，不重构历史投影或扩大到一般来源规则。
