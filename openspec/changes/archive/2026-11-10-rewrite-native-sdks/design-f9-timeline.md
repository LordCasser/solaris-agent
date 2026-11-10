# F9 timeline 分支(三语言合同)

> S3 实施时以 [当前接线裁决](design-s3-integration.md) 为准。本文 §七之四的 latest origins / turn 终结批归属是历史候选，已被“保留物理批版本、每个业务批建 node、按祖先 seq 集合还原”取代，不能再据此实施。原节点/分支记录与根共同合同继续有效。

参照 design-f5-tools.md 的成功经验:先锁记录形状与语义,三语言再各自实现,避免各自发明。**本文件是合同,不是实现指南。**

依据:openspec/specs/timeline-branches/spec.md(权威)、docs/design/runtime/16-timeline-branches.md。

## 一、记录形状(持久事实,归 records/)

```
node:<nodeId>      { nodeId, parent, seq, depth }         出生即固定,不改写
branch:<branchId>  { branchId, head, baseHead, createdSeq, frozen? }
point:<pointId>    { pointId, nodeId, kind }              可安全分叉点(派生自 node 事实+turn 状态+委派收尾关系)
current            { branchId, head }                     当前选中标记,切换是原子的
```

约束:node 的 parent 必须已存在且 `parent.seq < seq`、`depth = parent.depth + 1`;branch 的 head/baseHead 必须指向存在的 node;frozen 分支不可变(不得重命名/替换/删除已提交的 generation 路径)。

## 二、三个操作的语义分工(不混写)

| 操作 | 归属 | 语义 |
|---|---|---|
| **safePoints** | 查询(session/read) | 列出可安全分叉的 point:该 node 无未终结 input、无排队输入、无在途调用/child、无待提交辅助工作、无活动 loop 调度 |
| **rewind** | 命令(session/commands) | 校验 expectedHead(branchId+head)匹配当前 → 一次持久提交内:冻结原分支 + 建新分支起点 + 更新 current + 写回执。**只准备起点,不接纳输入、不派发、不复活 input** |
| **continuation** | 投递(F8.5 统一投递层,target=next-turn) | 在**已选中**的新分支上接纳新 submission;固定引用目标 point 的原输入与已解析值,**不重跑 initial、不重新解析原业务正文** |

rewind 与 continuation 是两步,不是一个操作(16-timeline-branches:150 明文)。

## 三、不变量(必须存活)

1. **rewind 幂等**:operationId 在 session 内唯一并绑定 pointId+expectedHead;同 ID 同参 → 返回原回执不再切换(回执带 `created` 区分首次/重放,三语言已对齐此形态);同 ID 不同参 → 冲突;两个不同操作竞争同一 expectedHead → 至多一个成功。
2. **忙时拒绝**:存在在途模型/工具调用、排队输入、待执行输入、父级回调、待提交辅助工作或活动 loop → `rewind-busy`/409,不隐式取消/等待/迁移。`blocked` 与 `close` 都**不等于**业务已收尾。
3. **不重解释旧事实**:rebind/rewind 后,旧 input、冻结 request、工具事实、材料读取**按其原绑定与原分支解释**;新分支不继承旧队列、截点之后的候选或活动调用。
4. **绑定继承**:新分支继承截点的 binding;实现不可用时不得因 rewind 自动换成新代码。
5. **提交后才发布**:冻结/起点/current/回执在一次持久提交内完成,确认后才发布 surface;写入失败或提交后进程退出,重开按完整日志判断。
6. **授权复核**:提交前复核当前授权与收尾状态;持久切换后旧回调与旧观察失去交付资格(旧 epoch 不复活)。

## 三之二、分支归属机制(F9-1 交接决策,主代理裁决)

**问题**:记录不逐条带 commitSeq(三语言均如此),读路径如何知道"某条消息属于哪个节点/分支"?

**裁决:归属 = 祖先链上各 node 的 seq 集合(不是连续窗口)。**
- 每个 `node` 记录含 `seq`(产生它的提交批次序号);`visible(index, branch, head)` 返回 `nodes`(根在前的祖先链)+ `baseSeq`/`untilSeq`。
- **权威判据是 seq 集合**:`{index.nodes[n].seq for n in visible.nodes}`。一条记录可见 ⟺ 其所属提交批次的 seq 在该集合内。
- **`baseSeq`/`untilSeq` 只是粗界**(可作快速预过滤),**单独使用会错**:反例——原路径 A1..A4(seq 1..N),从 A3 rewind 建 B(seq N+1),再产生 B4(seq N+2)。B 的连续窗口是 [1, N+2],**会把 A4 包进来**;而 spec 明确要求"A4 不进入 B 的模型上下文或业务进度"。用集合 {1,2,3,N+1,N+2}(A1,A2,A3,B 起点,B4)则 A4 的 seq 不在集合内,正确排除。
- F9-2/F9-3 实现读路径时**必须用 seq 集合过滤**,不得只用窗口上下界。若发现"同一批次内需要区分不同 conversation"的场景(一次提交同时含主对话与 child 消息),再评估更细粒度——**不预先设计**。
- **否决**"让 journal 暴露按 seq 的批次归属":把分支概念下渗到物理存储层,违反 records(语义)/storage(物理)分层。
- **否决**"逐记录打 branchId/nodeId 标记":每条消息多一字段,与 node 链重复表达同一事实。
- **对 F9-1 的反馈**:`visible()` 的实现正确(返回 nodes 链),但 docstring 把 baseSeq/untilSeq 描述为"the physical commit window it covers"会误导后续实现者当成充分判据——F9-2 开工时顺带修正该 docstring(一行注释级改动)。

## 四、读路径都要认识分支(16.5)

所有读取按指定 branch/head 解释:messages、response、context、toolFacts、activity、safePoints。压缩覆盖原始范围但**不剪接历史链**;摘要作为替代表示进入未来请求的投影,不删原消息、不改提交前驱。

## 五、与投递层的关系(F8.5c)

continuation 走统一投递层(design-f85-delivery.md 五段:定位→授权→接纳→唤醒→claim),target=next-turn,wakeup=true。**不新建第三条投递路径**——这是 F8.5a 必须先落地的原因。

## 六、capabilities 与公开面

`capabilities.rewind`:interactive/workflow 为 true,generation/loop 为 false(按 kind,不按"是否已有分支";spec:216)。loop 不支持 rewind(现行边界)。

## 七、明确不做(YAGNI)

不建通用 branch 合并、不建跨 session 分支、不做分支级权限模型、不预建"分支上的并行执行"(一个 session 一个当前分支,串行提交所有者不变)。

## 七之二、F9-3 读路径过滤的 owner 映射(合同补充,2026-11-03)

读路径按 `visible(index, branch, head)` 的 **seq 集合**过滤;每个读入口的过滤落点(owner)如下,三语言同构:

| 读入口 | owner | 过滤方式 |
|---|---|---|
| messages/历史分页 | conversation 层物理历史读取(主 conversation 的 message 记录) | 消息记录按所属提交 seq 归属(消息在 turn 提交批内落盘;turn 记录含 seq 关联或按提交窗口映射——**按提交批的 seq 归属**,不逐消息打标) |
| response/正文 | 同 messages(正文=该 head 可见 turn 的已接受响应) | 同上 |
| context/projection | core/context 组装(主请求构建) | 组装入参=按 seq 集合过滤后的消息+检查点;冻结 request 的 head 绑定在 F9-2 已存 |
| toolFacts/facts | surface 投影 | 调用方先以 seq 集合过滤 records 快照再投影(F11-1 签名已收快照,天然支持) |
| activity/usage | surface 投影 | 同 facts(快照入参) |
| safePoints | session 查询 | 已按 current 分支派生(F9-2a) |

**continuation 投递映射**:F9-3 的 continuation = deliver(target=next-turn, wakeup=true, branchId=新分支)——F8.5 投递层的 deliver 签名在 F8.5b 合同已含分支定位语义(session-service 事务化条款+interactive 投递句);F9-3 实现时 deliver 增加可选 branchId 参数(**默认当前分支**,不破坏 F8.5a 已交付调用方)。

**不做**:读路径不缓存过滤结果(每次按 index 现算,index 本身是派生索引);不为过滤引入第二份消息副本。

## 七之四、读路径归属机制(合同补充,2026-11-03,随 F9-3a 写入面裁决)

**问题**:`Journal.records` 平面映射丢失"记录属于哪个提交批"的物理事实,而 seq 集合判据需要它。

**机制(物理层)**:journal 在 replay/append 维护 `origins: {记录id: 最后写入批次的 seq}`——纯物理事实,无分支语义(§三之二对 storage 的否决约束因此满足:storage 不认识分支,分支解释归读路径)。同 id 重写取最后一次,与 records 的覆盖语义一致;文件格式不变。

**归属规则(语义层)**:消息的归属单位是**它所属的 episode(turn)**,不是单条消息的写入批:
- 带 turnId 的消息(主对话 user 在接纳批、assistant 在完成批):归属其 turn 的**终结批** seq(= F9-3a 写 node 的那个完成批);turn 记录被多次改写时,`origins["turn:<id>"]` 即终结批。
- **在途 turn 的消息属于当前分支**(rewind 忙拒绝保证在途 turn 只存在于当前分支,故无需终结批即可判)。
- 无 turnId 的消息:前缀消息按自身 origin(创建批=根 node 批,天然在链上);**压缩替换块必须携带其服务 turn 的 turnId**(F10-2a 现未带,F9-3b 补上),否则在途轮的上下文组装会丢失它——随 turn 归属后在途可见、rewind 后随 episode 隐藏。
- child/调查对话的消息:归属**拥有它的 episode**——调查对话记录携带其自身 turn(该 turn 的终结批=checkpoint 推进批=node 批,天然在链上);委派 child 对话按其记录携带的归属 turn。F9-3b 须先按对话种类推导这张归属映射表并写入模块 README,判据不是子对话自己的内部 turn——否则冻结分支按名读取时,自己 episode 内的 child 会因"其批无 node"被错误隐藏。

**可见性判据**:turn 可见 ⟺ turn 在途 ∨ `origins[turn 终结记录] ∈ seqs(branch)`;消息继承其归属 turn 的可见性;无 turnId 消息按自身 origin ∈ seqs。

**反例校验**(实现必须以测试钉住):①A4 场景:turn4 终结批 seq 4 ∉ B 的 {1,2,3,N+1,N+2} → turn4 的 user+assistant 全不可见;②在途 turn 的 user 消息在当前分支的读里可见;③压缩块:服务 turn 在途时进入上下文组装,rewind 越过该 episode 后隐藏;④冻结分支按名读取:其 episode 内的 child 对话与工具事实仍可见(终结批在其链上的判据不得漏掉无 node 批的子记录)。

## 七之三、safePoints 响应形状的层级裁决(2026-11-03)

根 spec:212 的 HTTP item `{pointId,branchId,commitSeq,kind,requestId?}` 是**wire 边界形状**;SDK 内部查询(Python session.safe_points / Rust Session::safe_points / TS 同)返回**记录形状** `{pointId,nodeId,kind}`(+分页元)。三附加字段在 HTTP/SSE 适配批(F11/读路径批)派生:branchId=被查询分支、commitSeq=point.node.seq、requestId=该 node 同提交批次内业务输入 id(无则省略)。**记录层不加持久字段**(F9-2a Rust 已按此交付)。limit 越界码各语言沿用 messages 同族(invalid-input),不新增 invalid-limit。

## 八、任务拆分(每项一个 subagent)

| # | 任务 | 模块 |
|---|---|---|
| F9-1 | Python:records 层(node/branch/point 记录+校验+派生索引) | python records/ + storage |
| F9-2 | Python:safePoints 查询 + rewind 命令(幂等/忙拒绝/原子切换) | python session/read + session/commands |
| F9-3 | Python:continuation 经投递层接纳 + 读路径认识分支 | python session + context |
| F9-4/5/6 | TS 同三步(参照 Python) | typescript 同族 |
| F9-7/8/9 | Rust 同三步(参照 Python) | rust 同族 |

F9-1 ✅Python 已交付(records/timeline.py 267 行;165 passed=141+24;17 守卫变异全杀;无分支不虚构 main)。F9-2 需补公开码 invalid-branch-id/invalid-head/stale-branch(F9-1 写入面外)。三语言按 Python 基准跟进。
