# Python 原生边界

根行为合同：[timeline-branches](../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/specs/timeline-branches/spec.md)。完整语言设计：[timeline-branches.md](../../../../docs/timeline-branches.md)。

`timeline.py` 的 frozen dataclass 和 tuple 组成平衡分块序列；append 复制末端路径，分叉直接复用目标版本。Journal 每批候选通过持久 treap 只更新发生变化的记录引用，保留旧版本，不为每个 node 保留整份 dict。正文只在原记录中持有。原始消息、稀疏输入、call 归属和历史 head 的路径序列均由完整批次重建。

候选记录附带该批未发布版本供完整校验使用。文件线程追加确认后，事件循环发布记录、版本与观察事件。`_Stored.io` 继续持有原 Task；CancelledError 不取消已取得所有权的追加，也不提前释放 asyncio.Lock。半行失败不发布候选 root，完整提交丢回执通过 operationId 找回。

执行使用原 epoch、输入身份和当前 branch 共同检查资格；本地模型/工具/父回调 Task 尚未退出时拒绝 rewind。历史点独立于当前 busy 状态，且重放重新证明 point 的完整本地边界。workflow child end 保留原调查，只有父 save 清除 active 后产生 checkpoint point。续行有新 submission/revision/期限，解析值、checkpoint 和继承调用读取使用种子的固定版本。

冻结模型 payload 绑定 historyRef、head、摘要采用及原始 notes。采用摘要生成新请求；候选估值仅在临时候选内读取，不能让旧 head 隐式借用新采用。摘要原文区间与渲染条目分开；滚动摘要读取已有投影和新增范围，覆盖输入通过稀疏索引保留一次。授权读取所选版本的真实调用及完整参数，拒绝共享前缀失权，排除兄弟后缀。
