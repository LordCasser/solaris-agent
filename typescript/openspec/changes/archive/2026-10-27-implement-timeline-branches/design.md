# Node.js 实现

Journal 保留既有串行提交、整 Map 候选与完整校验边界。每个业务批次有独立 UUID head 和前驱；只保存增量事实，不保存第二份消息正文或全量分支快照。内存的不可变记录 AVL 只复制修改路径，各 head 保存一个 root。分叉共享截点 root，workflow 的活动视图仅保留 init，种子引用原安全点；原事实仍在原版本中，续行不改 owner。

`session-records.timelinePoint` 同时计算追加安全点和复核冷重放元数据；不能通过在完整行上贴 point 字段把 child-end 或活动 turn 变成安全点。外来 session 的 UUID point 不会匹配本 session。

`history.ts` 从完整批次增量派生历史序列：叶块最多 32 项，内部累计数量及外部输入计数。冻结 History.ref 直接定位源 root 与边界；request 固定自身摘要和 notes，即使消息 root 相同也不合并采用状态。稀疏工具索引保存实际 prepared/evidence 的引用，读取时逐资源重查；停止说明在原间隙定位。assistant 的 callRefs 与批次工具事实同写，summary 只采用选区内的原调用引用，provider ID 重用不会串到兄弟分支或同 turn 的另一批。

rewind 在授权前捕获 seq/current/目标，授权后进入原串行边界复核，busy 拒绝。持久提交成功才切换索引和 surface；部分行与完整行丢回执分别通过原尾部修复与幂等回执处理。新分支不调用调度器；workflow 显式 continuation 从已保存 parsed/checkpoint/progress 开始，revision 和调用额度从新执行计算。旧请求、输入与事实仍按原 branch/head 读取。

D-J01 的整 Map 候选、完整校验和冷启动日志扫描仍存在。消息定位计数只证明该索引的范围成本，不宣称整个提交 O(log M)。不增加磁盘索引、启动快照、provider/model 或 usage 新行为。
