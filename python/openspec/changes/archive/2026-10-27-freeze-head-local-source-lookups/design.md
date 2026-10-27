# 来源引用与数据共用同一持久 root

原 `_accepted` 和摘要 references 先查共享可变 turns/calls，随后用索引指向的新 key 访问旧 root；同正文 input alias 还会让无 head 请求输出新的 requestId/submissionId。固定 head 并不能修正这个查找顺序。

`put_record()` 复用既有持久 treap 的 `@turn`/`@call` 编码，为当前 Records 和 timeline Version 同时派生来源引用。Records.copy 继续只共享 root/order，没有完整字典复制。`_accepted` 从本地 root 定位，View 缺失原来源时返回损坏，不扫描全文件或借全局事实；普通 JSON mapping/旧手工 fixture 保留原本地 fallback。`summary_payload` 也只按所选 root 的具体调用引用构造 references，移除共享 calls map。call 的 `(turnId, providerId)` 用 JSON 二元组编码，防止把原 tuple 错误退化为冒号拼接。

剩余共享 turns 仅用于 prepare 的全 session 归属证明，不参与来源读取：先核对同批待定映射与已发布映射，不同 input key 重用 turn 即拒绝；原 full/hot 规则还固定已有 bound input 的 turnId/requestId/submissionId。新 input alias 因而在历史读者之前被拒绝，无 head 路径不依赖缺失的反向边。queued 首次赋 turn、同 key terminal/parsed 更新和正常新 turn 保持有效。派生字典与 treap 均在候选内完成，追加失败不会污染发布索引。

`read_payload` 与 `summary_payload` 共享 `_at_head`：先用本批 candidate_versions，再用已发布版本。明确 head 不存在时返回 corrupt-session，不退回 current；首次采用尚未发布的新 head 也按候选 root 验证。无 head 的 Records 使用自身 root，旧快照不会读取后来 root 的来源 key。

成本是每次 input/call 写入在已有当前 treap 多更新一个来源键，期望 O(log R)，旧快照仍 O(1) 复制 root。正常来源读取 O(log R)，摘要只定位选中区间的稀疏输入及调用坐标，没有每个 request 的逐消息依赖边、完整映射副本或新增全量正文扫描。更多验证和受控范围见 [validation](../../../../docs/validation.md)。
