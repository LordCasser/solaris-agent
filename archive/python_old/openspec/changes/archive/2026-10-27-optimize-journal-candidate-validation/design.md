# 在已验证前缀上证明受影响约束

共同等价性边界见根 [D-J01 design](../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/design.md)，Python 的算法、计数与局限见 [原生设计](../../../../docs/journal-candidate-validation.md)。

`Records` 复用现有 treap，并以原不可变分块序列保留首次插入顺序；不建立逐父候选 overlay 链。旧值继续共享，仅新写集经过 JSON 校验/复制。版本/history 索引仍在事件循环内准备，文件线程只追加原字节；确认后事件循环同时发布 records、seq、索引和验证派生状态。

热校验重跑写入记录及明确可变引用的读取者：conversation→call、terminal call→conversation、branch→input/rewind、compaction→未绑定不可变 head 的 request（包含原 `_span` 对缺失 `compaction:None` 的查找）。input 的正文/身份改变及 `turn:` 映射写入会重查未固定 head 的请求。branch 正常扩展以旧 endpoint 在新版本 path 上仍为同一祖先证明旧输入不失效，无需遍历所有旧输入。不可变 message、node、point、history 仍比较旧值；不为冻结请求保存所有正文读取边。

消息唯一归属维护 history 引用集合与无 ref request 的最大前缀；只暂存新增引用/覆盖范围。新 history 不得重新占有旧 history 或先出现的旧 request 前缀。init 改写或非 timeline 可变 history 替换明确回退完整校验并重建内存派生状态。当前 conversation 的历史存在性与受影响 conversation 的工具配对仍执行完整读取，不能把整个提交宣称为 O(W)。

验证派生元数据在 prepare 完整计算；回退所需的新完整派生状态也提前构造。确认后的安装不再解释记录字段，合法 falsey terminal 与 full 相同。验证派生状态不在 prepare 修改。写入失败即使完整行已交给操作系统，也不发布候选或派生状态；原实例 faulted，重开由完整日志确定事实。cold 每批完整验证并在结束后再验证一次，仍拒绝坏中间行，即使尾部恢复原值。不是磁盘/断电性能保证。
