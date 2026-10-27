# 复现与拟定边界（未实施）

调用路径是 `read_payload()` 先按 head 取得 `View`，`summary_messages()` 对必须保留的输入调用 `_accepted()`；后者先读 `records.indexes.turns`，再用查到的新 key 访问旧 View。`Indexes.publish()` 更新共享 turns，旧 Records snapshot 和旧 View 仍共享该索引，无法靠旧 root 阻止来源漂移。

复现可复用 `tests/test_frozen_node_versions.py` 的 `adopted_log` fixture：真实 interactive 两个 turn，保存并采用摘要，取得绑定原 head 的 replacement payload。分别把原日志复制给 full Journal 与 hot Journal，保存旧 Records snapshot 和已还原 payload；复制 `input:a`，只将 requestId 改为 `alias`、submissionId 改为另一个 ID，保留原 turnId、branchId、historyHead，以 `input:alias` 单独提交。

已实测两条路径均 commit 成功；发布后从当前 Records 以及旧 snapshot 读取原 payload，均得到 `KeyError('input:alias')`；独立 `Journal(path, _validate)` 返回 `corrupt-session`。整个新批次没有 node 写入，D-J02 的重复 node 拒绝规则不能处理该路径。

后续设计须明确固定 View 的来源查询优先级，优先复用其出生 root 已包含的 `@turn:` 引用；未固定 head 的投影和真实新输入 alias 也需分别验证，不能用共享全局索引补齐冻结版本中不存在的事实。方案尚未选定，不新增实现或第二账本。正常公开 runtime 在创建 turn 时使用新 UUID，没有接受宿主任意 turnId 的接纳参数；该边界不等于对内部伪造日志的校验已经正确。
