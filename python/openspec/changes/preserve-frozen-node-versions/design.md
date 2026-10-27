# 先固定节点身份，再准备候选

问题路径是 `timeline.Indexes.prepare` 无条件向 `versions[nodeId]` 写新 root，随后 `publish` 更新共享版本表；`core._validate` 对旧 node 只比较 JSON，而 `history.read_payload` 在准备期仍定位原已发布 root。两个阶段对同一 head 的解释不同。

修复应保留单一绑定规则：已提交 head 的记录版本不能被重新计算成其他内容。复用旧 root 和拒绝重复写入都是候选方案；后续根据内部写入入口及合法冷日志约束决定，不增加兼容开关。实现前须复现正常同值写入，以及同批携带会影响摘要来源的新值；比较 full、hot、publish 后旧 payload、旧快照和独立 cold。

本次只记录问题与验收边界，没有改运行时。更改归入独立 D-J02，不计入 D-J01 的性能结果。
