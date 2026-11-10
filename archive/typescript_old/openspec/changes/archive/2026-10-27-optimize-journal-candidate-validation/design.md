# Node 写集与反向约束

已验证记录前缀使用 RecordTree 持有值，写入只复制修改路径。commit(make) 收到同一不可变记录 root，无法通过临时 Map 改写已发布状态。timeline 的四类索引同样使用 RecordTree；完整 FileHandle.write 循环成功后才一次替换 State。失败候选的 history/catalog/validation WeakMap 只绑定该候选对象，不改旧 root。

`record-validation.ts` 保存由记录派生的分组、validation unit 依赖及反向引用。get、缺失 get 与 has 分开记录；新 key 触发原缺失依赖，既有 key 值更新不触发纯存在性约束。分组成员的值或成员集合变化触发依赖该组的约束；attempt 按 requestRef、call 按 conversationKey 分组。移组仅重建受影响分组移除旧成员，不保留计数墓碑。普通 attempt/result/terminal 更新不移组。

`session-records.ts` 将热约束拆为 base、request 冻结内容、request 动态归属与 attempt、request 互引、conversation 工具配对、call、interactive 全局边界、计数与 compaction。实际读取决定反向边，既有请求/调用也会因被引用目标变化重新检查。history 原消息不为每个请求登记一份读依赖：写集先拒绝任何既有 message 的改写，新消息由 history 索引的追加位置和对应 conversation/总数约束检查。使用摘要的冻结请求及 compaction 额外依赖 accepted input 分组，覆盖 history 索引内部直接读取的 input 引用。

Journal 仅在完整写入并发布后释放离开前缀的 validation plan（包括 rewind），旧 snapshot/catalog/history 不变；失败保留原计划，rewind 目标首写重新建立，避免历史 head 长期保留动态依赖图。反向依赖移出删除 unit 及空 bucket，32/64 轮 physical/active 均为 424/808，没有 false 墓碑。

原完整 validator 保留为 `validateSessionRecordsFull`，逐行冷重建执行全部约束；差分用新 Map 从原事实独立物化，不复用热校验计划或分组。冷路径保留 Map 容器供完整枚举，避免 RecordTree 的按 key 查找放大完整扫描。重开后的首次热提交重新建立计划；不是启动快照，也不承诺冷启动复杂度改善。init 改写直接走完整校验，后续重新建立计划。

loop 的调度/消息所有权聚合与各 submission 的 round 分开：轮内变更仅使所属 round 的完整约束失效；schedule/input 关系仍检查所有受影响轮次。interactive 工具配对、公开 position/输入与 turn 的聚合、compaction 源区间仍可能读取所属完整历史，不能为计数漂亮省去必要约束。热写入成本取决于实际反向闭包，未宣称所有提交 O(log N)。

计数和墙钟测量入口、失败路径与验收界限见 [Journal 验证记录](../../../../docs/journal-candidate-validation.md)。保留完整校验并不代表自动证明增量等价；逐批合法、损坏、新目标、缺失目标、移组和重开测试共同提供证据。
