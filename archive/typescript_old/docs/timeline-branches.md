# TypeScript：timeline 分支实现设计

状态：实现、共同验收与归档已完成，语言证据见[开发记录](development.md#2026-10-27-timeline-分支与历史索引)。[共同合同](../../openspec/specs/timeline-branches/spec.md)定义行为和 HTTP；[共同架构](../../docs/design/runtime/16-timeline-branches.md)定义截点与分支关系。[原生 change](../openspec/changes/archive/2026-10-27-implement-timeline-branches/proposal.md)保留 Node.js 实现决策，约束已合入当前 native-runtime。

## 数据与投影

`session-records.ts` 承担分支、安全点、种子和回执的只读解释及完整性约束。沿用结构类型与判别联合，区分 interactive 输入和 workflow 续行，避免用多个独立可选字段表示互斥接纳形态。公开接口仍是 Session 与既有 submit；新增安全点查询、rewind 方法，HTTP 仅映射共同字段，不自行读取 Journal。

`journal.ts` 保持唯一追加日志、单行批次和写完后发布。分支 metadata 与当前标记写在原批次中，不为每个分支复制文件，不另写 sidecar。节点引用现有提交身份；旧 key 的历史版本需要通过提交引用保留/重建，当前 `Map` 最新值视图不能直接作为任意截点快照。只读解析不回调 core；历史索引随 Journal 状态一起派生和发布，没有可单独修改事实的缓存入口。

`history.ts` 负责从固定路径展开共享前缀和本分支后缀。现有 `message:<historyId>:<index>` 不能通过把 count 减回去后覆写同一 key 来复用；新增消息必须保留全 session 唯一身份。`StoredPayload.history` 应引用完整路径和边界，`readPayload` 不能读取 current。`compaction.ts` 验证摘要源区间确属该路径，保留原原文和冻结请求。

现有 `historyChanges/readHistory` 保留线性原文，`readPayload` 只投影一个替换块。改造时维持三步职责：固定提交路径及状态版本、定位目标 conversation 的原始消息引用、按冻结压缩及 notes 渲染；不要求请求时逐节点遍历。摘要辅助请求的独立 history 不能混入主对话。不要按 `role` 判断外部输入，不给原消息添加全局 `inContext` 标志，也不持久化第二份渲染消息链。一个批次内的多条消息各自保留引用；不产生消息的批次仍保留前驱关系。

`selectRange` 的位置必须来自该固定原始序列，采用记录固定源路径、首尾消息引用、摘要请求及采用提交。继续一次请求一个 compaction，滚动时保持起点并扩大原始终点；`previous` 不触发叠加渲染。`summaryPayload` 当前的 `readPayload(...).messages.slice(offset)` 依赖线性前缀布局，迁移时须按原始范围构造摘要材料，不能把渲染索引当原始索引。`notes.before` 也要解析到固定原始消息间隙，区间内随摘要材料处理、右边界和尾部原样保留；保留输入块按原 entry 身份重建一次。

当前 `summaryPayload` 从全 conversation 的 `call:` 记录按插入顺序 `slice(before,before+count)` 选择引用。分支后这不再成立：应从选区消息提取调用身份，结合原 turn/conversation 归属定位 callRef 和附件。A4/B4 即使用同一个 provider tool-call ID，也不能互取回执；无需因此增加独立事实索引服务。

摘要采用仍由 core 原子保存 compaction、新替换 request 和 conversation 状态。源消息边界可早于采用提交，但新请求的冻结状态应包含该采用；旧 request 绑定原引用，不能随最新 conversation.compaction 改变。候选未采用、采用半写、缺失原前驱/消息分别按原恢复或损坏语义处理，摘要文本不是修补历史的替代品。

`validateSessionRecords` 从“所有 call 都应在一个最新 conversation 历史中配对”改为按执行归属及原路径验证。旧请求的 count 大于新分支投影数量不构成损坏；但跨分支引用、断裂前驱、改写已闭合事实仍属于结构错误。只增加实际分支模型所需校验，不引入泛化净化层。

## 历史版本的直接读取

在原历史解释层维护 historyRef 到不可变分块序列 root 的映射。用只读节点类型表达内部节点与叶块，内部累计原消息数，叶块仅持原 entry 引用和必要定位元数据；不把整条历史放进每个版本的数组。append 只复制末端路径及必要叶块，fork 直接复用目标版本 root。新增节点的不可变边界不能通过每次深冻结整棵旧树实现。无需给通用 Journal 增加图查询或可插拔索引框架。

加载完整批次和提交新批次时派生索引；候选与记录在同一串行边界发布，读取在 await 前捕获原 root、摘要、notes 和状态版本。Map 查找解决版本定位，区间迭代器直接访问固定前缀与尾部；稀疏计数/引用定位保留输入、说明和授权依赖，不再由 `summaryMessages` 读取整个被覆盖历史后过滤 user。工具调用用原归属定位具体 prepared 参数，权限每次重查。

性能验证统计访问的索引节点、原消息正文和分配节点，而非仅测墙钟：增加无消息提交、空分叉深度或已压缩工具历史时，固定页面和固定尾部读取不能退化为完整路径扫描；单独增加必需输入或授权项时允许相应增长。共享末块追加不改变旧请求/游标，取消及半写不发布候选，丢弃索引后重开结果相同。根架构的 O(log M) 仅覆盖消息索引；现有 `new Map` 候选复制与全量 `validateSessionRecords` 成本另列债务，不在本 change 中重写。

## Promise 与提交资格

复用 StoredSession 的 job、epoch、invocation 与 Journal Promise 提交队列。授权在外部等待完成后，回到提交闭包重读 current、收尾状态和目标引用；只有检查快照仍适用才写入。比较的是完整 `{branchId, head}`，空分支共享同一祖先 head 也不能绕过竞争检查。

rewind 不创建后台 job，也不把 `Promise.race` 当作旧任务已结束。没有未终结输入且本地 job/工具/摘要/父回调已收尾才允许切换。提交后推进现有资格代际，清空 partial；旧异步回调携带 branch 和 execution 身份，不能用新的 current 重新解释旧结果。取消请求同样固定其 branchId，避免授权等待后误取消新分支。

workflow 在 `initial` 的持久提交和 `ctx.save` 的提交处生成安全点。`save` 需保留已处理 child/request 的固定引用，并在原子批次内验证已收尾；`ctx.finish` 的 candidate 不成为安全点。种子的 checkpoint 版本保留原身份；新 submission 的本次 revision/transition 计数从新执行起算，不能把祖先 revision 当作本次已耗预算，也不能改写原 revision。

新 submission 从种子调用 advance。既有 `ctx.request/investigate` 的稳定 key 限于新 submission/revision，同名 key 不寻找祖先的可写调用。`toolFacts/readToolValue` 在新 ctx 内只额外接纳种子闭包明确列出的调查引用；返回原事实身份，不删除原 owner 校验以放开整个 session。

## 观察与验证

session view、input view、messages、watch 和 HTTP 共用分支投影。观察快照在一个 Journal 边界取得 branch/head/seq；授权 await 后不能重新从 current 换路径。旧输入订阅仍绑定旧输入，新的 surface 清除旧 partial。普通输入与取消明确绑定 branchId。

实施时用确定性 Promise 门控制授权、写入和旧回调返回次序；覆盖两个 rewind、取消/新输入竞争、同 head 不同 branch、半行与完整行丢回执、旧摘要污染、跨调查引用及二次分叉。实际 payload 必须能区分 A4 与 B4，不能只检查公开 messages。完成受影响回归与实际 tarball 外部消费后，证据写入 [development](development.md)；已执行的受控验证见开发记录；真实 provider/MCP 和主机断电不在本轮 timeline 验收范围。

压缩专门覆盖：非消息批次仍可遍历、一个提交多消息、S1→S2 的原始范围扩展、摘要与多个输入保留块造成的条目数变化、notes 在 from/内部/to/count、工具批次半选拒绝、A4/B4 同 provider ID 的引用隔离、摘要内部安全点分叉及采用前后重启。比较实际 payload、原消息/前驱、旧冻结请求和公开历史，不能只比较渲染条目数。


## 当前落地

JSONL 业务行保存不可推断顺序的 UUID head、parent 和 branchId；控制行保存 expectedHead、目标、安全点引用及新 branchId，回执按同一完整行恢复。`session-records.timelinePoint` 同时约束正常追加与冷重放，拒绝伪造的活动 turn/child-end 安全点。

`record-tree.ts` 为历史记录版本保存共享 AVL root；现有整 Map 候选与完整不变量校验仍保留。`history.ts` 使用最多 32 条引用的叶块与累计数量节点；History.ref 固定请求源版本，摘要另外固定源 ref、首末原 messageId、previous 和 replacement。停止说明和实际 prepared/evidence 资源采用稀疏索引，不读取已压缩的 assistant/tool 正文来筛选它们。模型请求和摘要 source 均去掉 messageId/turnId/callRefs/position 内部元数据。

SDK 通过对象参数 `submit({requestId,branchId,content})`、`submit({requestId,branchId,continuation:true})`、`cancel({branchId,turnId?})`、`safePoints`、`rewind` 和 `messages({branchId?,head?,untilCommit?,cursor?})` 操作。generation/loop 的 rewind capability 为 false；interactive/workflow 为 true。首次正式发布前版本保持 0.1.0，新日志不为旧线性卷提供兼容迁移。


## D-J02：head 出生版本独立核对

2026-10-27 对 Python 旧 node 同值重写问题进行 TypeScript 独立审查。本实现的 head 是 JSONL 批次元数据，不是通用记录 Map 中的 `node:` key。`Journal.apply` 在构造记录版本及 history 索引前拒绝已存在的 `row.head`；`commit` 正常创建新 UUID。rewind 通过独立控制批次引用原 `point.records`，不重新采样旧 head 的记录 root。未发现需要修改 TypeScript runtime 的同类重绑定路径。

[frozen-head.test.ts](../test/frozen-head.test.ts) 用生产 Journal 和实际五轮压缩日志分别执行完整/增量校验，仅替换 UUID 来源确定性地制造旧 head 碰撞。原批次同值重放、新 attempt、同值 compaction 携带新 attempt、不同 compaction 携带新 attempt 四类提交全部在 validator/history 派生前返回 `corrupt-session`/503；字节、提交序号、current、旧 root 和冻结 payload 不变，Journal 不进入 faulted。恢复正常 UUID 后同一新 attempt 可成功，rewind 直接复用原 point root，独立冷重建还原相同旧快照及压缩前后的 payload。

另直接追加具有合法 next seq/current parent 的完整重复 head 行，分别测试同值/不同值内容及其后再有完整尾行；冷重放均拒绝中间重复身份。原 request 与 replacement 共享消息 history.ref 时，冻结摘要投影仍不同；所有这些断言同时比较旧快照、旧 payload 和重新打开后的内容。既有 timeline/compaction/recovery 测试继续覆盖半行、完整行丢回执与失败候选不发布。

相关 journal/timeline/compaction/validation 测试 **53/53**，新增两组回归后完整 `npm test` **251/251**、`npm run check` 通过；命令见下。runtime、公开 SDK、HTTP、日志 schema 和 0.1.0 版本均未修改，因此未重复执行未变产物的消费者或真实 provider 联调。此结论限定 head 的出生版本身份，不替代对所有可变摘要/来源引用的冻结证明；跨语言其他独立债务由根任务分别记录，不并入本轮完成声明。

一次完整回归中，既有 `loop HTTP accepts one external input and exposes its single-round result` 在 [loop-http.test.ts](../test/loop-http.test.ts):103 的立即读取断言观察到 `working` 而非 `completed`（250/251）。该文件独立运行 3/3、随后未改代码的完整回归 251/251 通过。未稳定复现，未据此判断环境或运行时根因，未修改等待/重试机制，也不将该时序失败算作 D-J02 修复。

```sh
cd typescript
npm run build
node --test dist/test/{frozen-head,journal,journal-validation,timeline,compaction,compaction-recovery,context-persistence}.test.js
npm test
npm run check
```

## D-J03 / D-J04：摘要记录与输入来源独立核对

2026-10-27 核对 Rust 摘要重指与 Python 全局 turn 索引债务时，TypeScript 未发现同类 runtime 缺陷。完整及写集 validator 均固定 compaction 除 `replacement` 外的全部字段，`replacement` 只允许首次填写或同值重写；已保存 summary result 也不可变。`history.ts` 的输入索引由每个记录版本在其 WeakMap 项中保存，以不可变 RecordTree 从前一版本派生；`input:alias` 复用旧 turn 时还必须满足该 turn 的原 `inputRequestId`，不能把新输入身份用作旧输入来源。

[frozen-head.test.ts](../test/frozen-head.test.ts) 新增 full/hot 两组生产 Journal 回归：从真实摘要候选已保存的日志前缀开始，提交原首次采用批次并继续滚动摘要；额外保存同一源请求的合法第二份摘要，确认仍不能把既有 compaction 指向它。覆盖源范围、消息边界、summary、previous、replacement 的改写，previous/replacement 移除，同值重复、summary result 改写、turn alias、缺失来源及原输入主体/来源身份改写。非法候选不发布记录、索引、head、seq 或文件字节，旧 snapshot/head 的全部冻结 payload 保持原值，随后同值合法提交仍成功。独立构造非法完整尾行，两种 cold validator 均拒绝；合法日志分叉后重开，仍还原旧摘要 payload、采用前状态与分叉原文。

相关 Journal、timeline、compaction 和恢复回归 **55/55**，完整 `npm test` **253/253**，`npm run check` 通过。复用上节命令；现有 compaction recovery 测试另覆盖候选保存后恢复、半行采用与原请求/摘要期限。只修改测试和本验证记录，未改变 runtime、公开入口、HTTP、schema 或 `0.1.0`；本轮未重复执行未变产物的 tarball 消费或真实 provider/MCP 联调。
