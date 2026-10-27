# 重复 node 在候选准备时统一拒绝

Python 的每个已提交 head 已在 `Indexes.versions` 中绑定完整 `Version(root, path, points)`。公开 `_Stored._commit()` 生成新 UUID node，不需要重复旧 node；Journal 本身也不是公开接纳 API。因此选择直接拒绝已有 ID，而不为“重复旧 node 夹带新事实”定义额外的无节点提交语义。

`Indexes.prepare()` 在处理 node 前检查该 ID 是否已经存在于已发布的 versions，存在即返回 `corrupt-session`。这两行检查共用于同步/异步准备和 `_decode_log()` 的每个完整冷批次。相同值和不同值都拒绝，未追加字节、不进入 faulted、不改变 seq、records 或旧版本。新 node 的计算、线程追加、循环发布及原 validator 仍沿既有路径，没有新状态表或开关。

`test_frozen_node_versions.py` 使用真实两轮 interactive 历史并采用摘要，保留绑定该 head 的 replacement request。修复前 full/hot 对重复同值 node 单独写入、夹带控制记录、合法摘要范围变化及越界摘要范围四种场景均接受：针对预期拒绝的 8 项红测全部失败。修复后拒绝整批，同时比较原 request payload、旧 Records snapshot、Version/root 身份和独立 cold 内容。伪造重复 node 的完整中间行即使有完整尾行也拒绝；不同值 node 同样拒绝。

正常新 node 继续生效。追加部分字节或完整行后丢回执均不发布候选版本；原对象 faulted，独立 cold 分别保留原 head 或恢复完整新 head，旧 payload 都保持原样。显式可写修复后可继续追加；公开 session 重开保持 ready=false，rewind 不派发，显式 resume 后新输入沿新分支执行。完整验证与包消费见 [验证记录](../../../../docs/validation.md)。

本轮不修改共享 turn 索引的来源定位。无旧 node 写入的 input turn alias 问题另见 [D-J04](../2026-10-27-freeze-head-local-source-lookups/proposal.md)，仍为设计债务；Rust 已采用摘要来源变化也由其独立 change 处理。
