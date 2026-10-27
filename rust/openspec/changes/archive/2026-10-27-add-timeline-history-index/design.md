# Rust 原生实现

共同语义引用 [timeline-branches 增量](../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/specs/timeline-branches/spec.md)，API 与数据结构说明见 [timeline-branches](../../../../docs/timeline-branches.md)。

`Journal` 仍持有唯一权威 `Records`。不可变节点保存前驱、物理提交序号与必要的主 conversation 版本；safe point 保存原输入、checkpoint/progress 版本。分叉只新建消息 history id，并以 `history-base` 引用截点序列前缀；原始正文 Arc 继续共享。完整提交路径独立于消息与摘要请求的私有 history。

`timeline::Sequence` 使用最多 32 项的叶块和带长度/高度/稀疏数量的平衡二叉节点。追加、前缀与替换复制必要 Arc 路径；范围读取按子树边界裁剪，可见消息和保留输入按聚合跳过无关子树。工具具体参数授权来自固定 head 的资源引用序列。输入按 turn、工具调用按 turn/provider id、conversation 按 history id 派生定位；这些引用都共享原 Value，不能成为第二份业务状态。

候选索引由 `Records::insert` 随原候选维护。`StateGuard::blocking` 持有 owned guard 完成校验、append、records/index 发布与通知；取消等待者不取消写入资格。rewind 同一批保存冻结、新 branch/current、回执与 history-base，成功后失效旧执行和观察 generation。冷重放校验不可变节点/回执、安全点父子收尾及原始来源，不依靠索引跳过缺失引用。

上下文只遍历未压缩范围与必须保留的输入；滚动摘要的原始坐标和生效 compaction 保持独立。相同消息 root 的不同摘要/notes 状态仍由冻结请求或节点中的 conversation 元数据区分。没有压缩前驱、全局 compressed 标志、额外磁盘索引、后台 actor 或 provider/model/usage 功能。

D-J01 的候选整 BTreeMap 引用复制与完整校验保留；索引 root 映射亦为 BTreeMap，不能把其复制或整个提交宣称为 O(log M)。验证计数只证明序列路径共享和范围定位；必要正文、输入与授权引用成本单独存在。
