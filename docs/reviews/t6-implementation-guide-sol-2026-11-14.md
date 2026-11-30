# T6：journal 持久化派生索引与前沿尾部重放实施指南

独立架构研判；指南日期 2026-11-14，文件核对日期以本次工作区为准。本文是实施建议，不是已交付声明。仓库中的交接材料已追加到 2026-11-15，本文引用这些后续证据时明确注明，不把它倒写成 11 月 14 日已经完成的验收。

**裁决：持久化 T6 等触发，立即执行冷开 B/2B 评估；N2 与冷页增量推进可独立立项。** 当前已证实冷开全量读日志、历史大响应正文在 hydrate 时读回；本次指定材料中未找到一份满足固定工作集、固定尾部、fresh-process 对照及分段归因的 Solaris 冷开 B/2B 报告。已有热路径残留不能替代这个门槛。若评估触发，按本文的行为切片实施，第一版同时覆盖分支转换与恢复校验，不能先宣布“线性 session 完成”再补分支。依据：`typescript/src/storage/journal.ts:102`、`typescript/src/storage/newresponse.ts:347`、`docs/reviews/grow-resume-final-gaps-2026-11-14.md:34`；最新真实样本（2026-11-15 ori5 卷 23,100,312B / 1,525 批 / 53 项，负载 18–30）结果是冷开加首次整页 133.7ms（修复前 151,587.7ms），尚不是独立的 open p95。

## 1. 决策必须服从的原则

下文用 P1–P8 标明决策的服务对象和禁止事项。它们不是新合同；来源与权威层次如下。

| 原则 | 本指南采用的约束 | 权威依据 |
| --- | --- | --- |
| P1 单一权威 | 一个 session 的 append-only JSONL 是唯一提交权威；索引、manifest、统计、开放集引用均为可删除重建的派生物。孤立索引或附件不能证明已接纳、已执行或成功。 | `docs/design/runtime/04-storage.md:7`、`:13`、`:34`、`:42`、`:92` |
| P2 最小闭环 | 先实测触发，再引入必需的索引；不增加第二份可独立修改的“现场状态文件”、兼容层、通用图引擎、产品依赖或分布式租约。 | `AGENTS.md:14`；`docs/design/runtime/04-storage.md:9`、`:68`；用户明确给定的项目哲学 |
| P3 恢复语义完整 | 输入/turn、工具配对、冻结引用、child 归属、停止与队列批次的关系校验不能省略；停止和到期先于执行检查，恢复仍显式。 | `docs/design/runtime/04-storage.md:65`、`:70`；`openspec/specs/session-service/spec.md:72`、`:114` |
| P4 历史身份固定 | 不可变前驱、精确 seq 归属集合、完整状态版本与物理上界各有职责；压缩不改链，缓存不缓存授权，游标不跟随 current。 | `docs/design/runtime/16-timeline-branches.md:19`、`:31`、`:35`、`:166`；`openspec/specs/timeline-branches/spec.md:138`、`:240` |
| P5 单写者与故障边界 | 卷锁先于 Journal 打开、写入或尾修；同进程复用句柄；写入结果不明即停止后续派发，重开查日志。备份仍是停服复制全卷。 | `docs/design/runtime/04-storage.md:50`、`:110`、`:118`；`typescript/src/storage/lock.ts:21` |
| P6 分层与三语言 | 纯语言内部索引优化放语言 change；改变公开行为必须根合同和三语言验收。实现结构不机械互译，不要求三语言互开卷。 | `AGENTS.md:5`、`:7`、`:22`；`docs/README.md:13`、`:15`；`docs/design/runtime/04-storage.md:7` |
| P7 版本与文档 | 首次正式发布前仍为整体、包与已声明 schema 的 0.1.0；内部索引格式有自身辨识，不冒充新公共 schema。README/架构/spec/change 各记自身事实，模块文件介绍随实现同步。 | `AGENTS.md:10`、`:11`、`:24`、`:26`；`README.md:15`、`:41` |
| P8 对抗与证据 | 测持久接纳、幂等、当前授权、停止优先、冻结请求、工具配对、显式恢复；确定性工作量优先于单次耗时，受控与真实样本证据分开。 | `AGENTS.md:15`；2026-11-13 B/2B 五项最小充分验收法（正交扩大规模各自查末端、确定性工作量断言、冷建/热读/续页/追加分验、行为不变量、受控时间/内存补充） |

**权威阅读顺序**：根 spec 判定当前行为，根 design 解释边界且可能含未来目标；语言 spec 规定实现约束，语言 README 和源码说明现状；review/handoff/research 是证据和建议，不能自行覆盖合同。本文后续“建议”“目标”“推断”均不等于当前实现。依据：`docs/README.md:3`、`:15`、`:62`；`README.md:77`、`:95`。本次按要求只写本文，以下所列文档同步均是将来实施任务，未修改其他文件。

## 2. 已核对的 Solaris 事实与证据边界

### 2.1 当前底座究竟做到了什么

| 对象 | 源码事实及实施含义 |
| --- | --- |
| TS Journal 内存索引 | `batches: Change[][]` 和 `versionsById` 留全部逻辑历史；每 id 的版本按提交序号排列；snapshot 仍从 1 扫到上界并深复制选中值，versions 只走该 id。不能把 T1 称作磁盘索引或有界驻留。`typescript/src/storage/journal.ts:80`、`:189`、`:225`、`:284`。 |
| TS 冷开与水合 | load 一次 readFileSync 全文件，找最后换行；replay 整段 UTF-8 decode、split、逐批 hydrate；Journal 层校验版本、连续 seq、批形状与 codec 引用。**并非 Journal 一个类完成 §4.5 全部业务关系校验。** `typescript/src/storage/journal.ts:48`、`:102`、`:123`、`:176`。 |
| TS 写入和尾修 | append 编码物理批，writeAll + fsync 后才 remember；写/fsync 失败 faulted；外层可解析且序号正确的无换行尾批先 hydrate、补换行并保留，其余残尾截断。正文损坏不当残尾修掉。`typescript/src/storage/journal.ts:150`、`:158`、`:356`、`:374`。 |
| sharedSnapshot 的适用范围 | 只做无 seqs 的前缀，前进时 apply delta，但 new Map 仍复制全部键引用；上界低于基座就从头浅重放。值别名已发布批次，调用方须只读；公开 snapshot 仍隔离。`typescript/src/storage/journal.ts:241`、`:252`、`:269`；守护测试 `typescript/test/journal-shared-snapshot.test.ts:33`、`:75`、`:164`。 |
| 输入出生/选择/投影 | admission 首见序与 birth 标量分别维护；nextBirth 二分；selectionKey 使用 seq 内容；无 seqs 走 sharedSnapshot，分支选区仍走 snapshot；投影按最近两个页上界组织，交付再 clone resting/driven，授权双轮仍执行。`typescript/src/session/inputs.ts:33`、`:145`、`:246`、`:310`、`:375`、`:397`、`:481`、`:558`。 |
| 输入游标 | 固定 untilCommit、first-seen request 顺序和 nextPosition，pageIds 才投影；有材料时取本次 physicalSeq 做资格校验。不得改成 change-feed 或“下次从最新继续”。`typescript/src/session/inputList.ts:14`、`:25`、`:35`、`:59`、`:84`。 |
| N2 三处及主成本 | captureHistory 每读 checkedTimeline，然后 snapshot({seqs,untilSeq})；conversationMessages 全 Map 收集、排序配对，checkedMessages 还检查物理全史；conversationKey 展开 Map 后 find；messages 全量 readHistory/messageViews 后切页。`typescript/src/session/history.ts:106`、`:125`、`:178`、`:201`、`:224`、`:245`。 |
| N1 大正文 | INLINE_BODY_BYTES=8192，按 UTF-8 紧凑 `{blocks}` 大小决定内联或 artifact；decodeResponses 对每个外置历史 request 调 readBody，读实际字节、长度、SHA-256、UTF-8、JSON/blocks 后还原逻辑值。**有 digest 字符串不等于校验了正文。** `typescript/src/storage/newresponse.ts:11`、`:270`、`:320`、`:347`。 |
| timeline 归属 | node 的 seq/depth/parent 不可变；visible 的 seqs 是链上节点提交集合，不能以 [min,max] 代替；checkedTimeline 扫 Map 并校验所有节点、分支、point/current 关系。`typescript/src/records/timeline.ts:26`、`:286`、`:306`、`:366`。 |
| rewind 实际批次 | fork 写旧 branch 冻结、新 branch、current、回执；**不新增 node**，新 branch.head 仍可指旧 A3，createdSeq 大于 head.seq 合法。普通业务批才 decorate node/head/current。`typescript/src/session/timeline.ts:465`、`:481`；`typescript/src/session/timelineCommit.ts:75`、`:106`。 |
| session 恢复的历史驻留 | Session.restore 分流 interactive/workflow/loop；adoptInputs 枚举所有 input 并为终态创建 Submission；interactive.reopen 加载全部消息、call、turn、input。**推断**：这些消费者不改，磁盘身份表再快仍会重建随历史增长的驻留对象。`typescript/src/session/session.ts:614`、`:640`、`:648`；`typescript/src/session/interactive.ts:210`。 |
| server 端点 | openSession 是同步方法：先 read 授权、句柄表、Journal、Session.restore、再登记；listSessions 对冷 session 逐个 coldView。T6 不自动等于列表总成本 O(1)。`typescript/src/server/agentServer.ts:502`、`:514`、`:521`、`:545`、`:569`、`:819`。 |
| Python / Rust | Python `_versions` 保存解析值，snapshot 最新上界遍历所有 id，其余上界/选区逐 id 搜版本；冷开 read_bytes 全文件。Rust batches + versions_by_id 槽定位，snapshot 按批 clone，冷开 fs::read 全文件；出生序缓存已有两上界与 Arc 共享。不能宣称 TS 的投影复用已经三语等效。`python/src/solaris_agent/storage/journal.py:75`、`:85`、`:219`、`:307`；`rust/src/storage/journal.rs:92`、`:223`、`:249`、`:300`、`:380`。 |

语言内 change 的现成范例是“不改公共签名/JSONL/错误码，只更换内部读取机制”，不是预授权任意错误时机变化：`typescript/openspec/changes/journal-read-index/proposal.md:5`、`:13`；`typescript/openspec/changes/loop-input-birth-index/proposal.md:9`、`:15`。（P6/P7）

### 2.2 既有数字能证明什么

事故报告证实三层相乘与 22MB/1351 批/约 26 input 的生产形状；原报告建议将 `listInputs` 游标语义改为增量 feed 已被 2026-11-13 裁决明确否决（`timeline-branches@0.1.0` 合同要求游标固定 `untilCommit` 不跟随 current，只优化同 `untilSeq` 的物化成本）。依据：`docs/reviews/loop-inputs-projection-wedge-2026-11-13.md:11`、`:110`。

后续实测证实：增量共享快照（`b28aefb`/`543acfc`/`d61118b`，21.35MB / seq 1363 夹具）将新 upper 页读由 294.78ms / 39,844 clone 降至 5.61ms / 1,131 clone（热读 0.40ms / 0 clone），但仍约 51 次低于 `sharedBase` 的整段浅重放（批次访问 ~3.5 万次，耗时 ~0.93ms）；N2 的 B=1351→2702 `messages` 11.20→22.88ms（`B=1351` 中 `snapshot` 深克隆占 9.69ms / ~93%，`checkedTimeline` 仅 0.33ms / ~3%），单独缓存 `checkedTimeline` 打不中主项；`safePoints` 的 `creatingBranch` point×chain 二次项已由 `0a480a5` 线性化（B=1351 归属链步 217,511→1,351，中位 7.425ms→2.232ms；B=2702 870,044→2,702，27.675ms→4.261ms，独立评审 27 组 oracle 逐字节一致），不能列作待修事实。（P2/P8）

11 月 15 日追加的真实 ori5 样本（`macro-hourly/f16b87f3-…`，经公开入口 `listInputs({limit:200})` 对照 `126ecc2^` 与 `4dfe5e6`）为 23,100,312 字节、1,525 批、53 项；修复前冷开加首次整页 151,587.7ms、热读 139,463.9–161,127.0ms、追加再读 168,879.0ms，现版分别降至 133.7ms、1.574–2.092ms、51.7ms，宿主负载 18–30。它证明事故修复收益和 N1 真实存在（冷开同步读取全部 4 个正文 artifact 共约 64KB），不能证明冷开与总长解耦，也不能与早先“20.8MB journal 冷读 554MB/568ms”的合成页物化数字混用。用户提及的 61MB 存量须另作清点，本文未读取其原件，大小、批数、开放工作与附件量均列为待核实。

## 3. Grow：提炼机制、保留适用边界

以下 G-R / G-T 分别指绝对路径：

- G-R：`/Users/lordcasser/workspace/projects/grow/openspec/changes/archive/2026-11-15-resume-from-working-state/`。
- G-T：`/Users/lordcasser/workspace/projects/grow/openspec/changes/archive/2026-11-15-index-transformed-session-branches/`。

| Grow 事实与来源文档节 | Solaris 采用裁决 |
| --- | --- |
| G-R `design.md` “Commit and recovery boundaries”“First disk-backed slice”：canonical→索引→manifest；完整提交 ACK 丢失依原身份和字节；1MiB 推进；索引不保存 response 正文副本。 | 采用提交顺序、身份表与有界尾部；阈值须同时限制批数/读取工作量，不能把 1MiB 当 Solaris 已验参数。（P1/P2/P8） |
| G-R `design.md` “Dependencies to remove from cold execution”“Remaining executable-state boundary”：闭合身份在磁盘精确查，开放义务到最后一个结算阶段才可退出 fold。 | 采用“未决闭包 + 精确旧身份”，不从 terminal 一个字段推定 child/工具已彻底结算。（P3） |
| G-R `verification.md` “Final release-profile verification”：515.73MB、30000 closed Tool pairs；输入 echo 5037→177ms，hydrate 1 条 257–259B + 665–673B 尾部，median 0.48ms；只证明该固定工作集形状。 | 采用固定工作集方法，不能当 Solaris 工程预算或全家族已经同样有界的证据。（P8） |
| G-R `verification.md` “Fresh executable control on macOS”“Manifest 48 storage and terminal verification”：fresh binary 自身可多秒；先准备所有 fixture 再计时移除了此前规模趋势。 | 独立量启动、handler、hydrate、投影，轮转规模、配对执行，记录原始样本。（P8） |
| G-T `design.md` “Commit boundary”“Display order”：转换结果进入同一 working generation；canonical 身份与选中展示坐标分开；未发布时允许一次 canonical 修复。G-T `verification.md` “Rewind”：load_light 2713→45ms、旧页内部≤1.38ms。 | 采用“转换也是发布边界”，映射 Solaris 的物理 seq、node/head 与 conversation 消息坐标；没有 presentation/domain 双流，不照抄双流字段。（P1/P4） |
| G-R `design.md` “Pre-existing sessions”；G-R `verification.md` “Deferred latest page and migration”：先只读建候选，再取 writer lease 并核目录/日志身份；旧卷直开单列。 | 保留候选先行与最终复核，按 Solaris 卷锁改写顺序，见 §10。（P5） |
| G-T `design.md` “Adversarial cases”：不相关旧分支不能贡献读取量；所需 proof 损坏失败。 | 采用读量约束；**不据此允许忽略 Solaris 的全局结构损坏**，见 §8。（P3/P4） |

不引入 ACP、Pager/native scrollback、UI 就绪门、Grow 的 Sideband/Hook/Goal/Runtime 家族、图片变换协议或 redb 选型。Solaris 是服务端单写者 SDK，公共 API/授权和记录家族已有自己的边界（`README.md:3`、`:49`；`docs/design/runtime/04-storage.md:7`）；Grow redb 的 contained-directory VFS 理由是其自身平台约束，来源 G-R `design.md` “Executable checkpoint implementation”，不构成 Solaris 增依赖理由。（P2/P6）

## 4. T6 触发评估协议

### 4.1 先固定试验身份与 fixture

**建议协议，不是本轮实测结果。** 本轮仅只读核对与写本文；未执行会生成 fixture/构建物的测试或基准。将来评估记录源码内容摘要、包产物 SHA-256、Node 版本、机器/磁盘/宿主负载、配置、生成种子、journal/附件摘要、开放义务和固定尾部摘要；不用读取缓存命中率替代 API 端点。TS 必须 Node≥24，按项目指定 PATH（`AGENTS.md:30`）。

B 表示完整提交批次数，S 表示物理日志字节，N 表示 input 数，W 表示执行必需的未决闭包及其字节，D 表示本页授权依赖，T 表示未发布尾部。测试每次查询**各自末端上界**，不能 B/2B 都查同一个旧上界（否则会漏掉随规模增长的全扫描，这是 2026-11-13 B/2B 五项方法要求的第一条）。建议三组正交生成器：

1. **闭合历史增长组**：B≈1351 / 2B≈2702，S≈22/44MB，再补 61MB 与约 122MB压力点；公共前缀一致。固定选中分支最后一页、W、D、N 和最近模型上下文；增加的是闭合工具/请求/usage 身份或不进入当前依赖的合法历史。单独扩大同 id 修订次数、无关 id 数，不能只加 padding。为闭合执行增长允许增加历史 input，但另报 N 并用正交组拆开影响。
2. **生产形状组**：沿现有公开 loop fixture，26 轮、每轮 `work(7000B)+end`，加入真实 `read_artifact` offset/lineage、纠偏轮与多个历史 upper；N/2N、producers/2producers 分别扫。已有基座位于 `typescript/test/loop-fact-path-reuse.test.ts:10`、`:27`、`:59`；不能只用无材料 `limit: 1` 的夹具冒充整页（T1–T5 评审已指出：Journal `clones=0` 不覆盖 `deliverProjection` 每项 1 次的 `JSON.parse` 深复制，前期 0.003–0.005ms 仅测了 `limit: 1` 无材料页，不可外推至全页有材料读取）。
3. **转换组**：A1..A3→A4，B 从 A3 分出并推进；固定 B 的 W/页/尾部，只增长 A 的不继承后缀；再测多代 rewind、仅摘要采用不增消息、空 B 与 A 同 head。逻辑结果必须先与 dense oracle 相等，依据 `openspec/specs/timeline-branches/spec.md:144`、`:149`、`:250`。

fixture 用公开 SDK 的正常写路径及 stub provider/工具生成；纯存储合成数据只用于低层故障注入，分开标注。**固定W/D的可行性须先用计数核实**：压缩不免除被覆盖输入/具体资源的授权，增长选中路径的输入或工具可能连D一起增长（`docs/design/runtime/16-timeline-branches.md:81`、`:86`）。这类组用于“实际依赖增长”对照，不能冒充无关历史；固定组优先增长已经结束的其他loop轮、所选路径之外的闭合后缀或不影响该页闭包的合法修订。C2另选同一组目标页与依赖，生产整页组则保留真实D并拆出其成本。fixture的逻辑时钟/到期位置也须一致，不能让2B恰好多出deadline收尾。（P3/P4/P8）

生产原件必须停服全卷复制、包含附件，在隔离的 gitignore 目录（如 `/fixtures/`）使用，不向仓库提交；这延续 `docs/design/runtime/04-storage.md:118` 与 ori5 22MB 真实样本隔离取回纪律。不为造 2B 原件随意拼接 JSONL，序号、owner、停止批和冻结引用都必须有效。（P3/P5/P8）

### 4.2 必须测到 API 返回的端点

| 端点 | 起止与排除项 |
| --- | --- |
| C0 fresh process | 父进程 spawn→子进程 import 完成/装配就绪；控制组只 import/创建空卷服务/close，不开 session。构建提前完成。该时间单独展示，不能从总样本中随意减一个“平均启动常数”。 |
| C1 冷开 | 同一新进程内，紧邻 `server.openSession(request)` 前→同步返回或抛错；包括真实 read 授权、Journal 和 Session.restore。先断言句柄表无该 session，不能测成 existing handle。当前顺序见 `typescript/src/server/agentServer.ts:502`。 |
| C2 冷开加首个真实读取 | 同一 C1 起点→`session.listInputs({limit:200})` 返回；另外记录首个 `messages({limit:50})`、safePoints、response/context 的独立返回。页数据与授权计数同时校验。 |
| C3 显式执行恢复 | 紧邻宿主显式 recover/resume 调用→恢复判定返回/被 stub 观测到第一个实际派发门。stub 消除网络等待，但保留冻结来源、当前权限、停止/到期检查。open 返回不等于执行就绪，依据 `openspec/specs/session-service/spec.md:74`。 |
| C4 新提交/续页 | 无关 append 完成→下一次 API 返回；旧 cursor 续读独立计时；首个新接纳从调用→接纳回执，另报 fsync 和索引发布，防止把成本移到第一次写。 |

分段 spans 采用同一单调时钟，父子包含关系明确：handler 总时长包含授权、Journal 加载、Session 还原、交付；Journal 再拆 read、UTF-8/行 decode、codec/正文 artifact、关系校验；候选版增加 index open、manifest 检查、cut hydrate、尾部 replay；读取再拆定位/关系证明复用、当前授权、投影/clone。嵌套 spans 不重复求和。当前 `traceReads` 只覆盖 Journal 的部分扫描/clone，不能覆盖投影 clone、codec artifact 或 host，依据 `typescript/src/storage/journal.ts:326`、`typescript/src/session/inputs.ts:397`。（P8）

### 4.3 执行设计与触发规则

建议先做 10 对新进程探索，再做至少 30 对验收；规模顺序轮转，A/B 次序交替；所有 fixture 在计时前准备完，编译与其他测试停下；同一可执行文件路径复用，fresh executable/control 单列。每次都是新进程，OS cache 分别标“自然温缓存”“受控冷缓存”；没有系统权限清 cache 就诚实标未控制，不把新进程称为冷磁盘。报告 median/p95、全部慢样本与确定性读取计数，不丢 outlier。（P8；Grow 依据 §3 所列 verification 各节。）

**提议立项阈值**（用于可执行裁决，不是已有 SLA）：

- 触发 A：固定 W、D、T 下，2B 的 C1 median/B 的 C1 median >1.35，且差值≥20ms，在独立两轮配对试验重现，增长归因于闭合历史 replay/校验/正文 I/O，而非启动、当前授权或输出量。计数同步显示随 B/S 增长；将来索引版不能通过更大的尾部解释差异。
- 触发 B：在约定支持样本上 C1 p95>250ms，或 C2 p95>500ms，主要成本确认为全量冷恢复/历史正文，并且热态 N2 优化无法解除。即使 B/2B 被噪声掩盖，也可由该绝对预算触发。
- 不触发：两条都不满足，或增长只属于实际 W/D/返回字节、业务 host 等待、fresh-process 启动。若只有 N2 读页失配，实施 N2 后复测，不以它强制引入磁盘协议。
- 证据不足：样本数不足、两边尾部/依赖不同、只有 C2 无 C1、未区分句柄热开、全程高负载；维持“等触发”，不得记成不需要 T6。

阈值应在运行前写入评估记录，不能看结果后调；若 22MB 已足够快而 GB 目标未定义，不以机械外推立项。当前 O(S) 源码事实是长期容量债务（T1 评审估算 100×/2.2GB journal 内存索引约 3–7GB，且整文件解码受 V8 字符串上限 536,870,888 UTF-16 单元约束；N1 历史正文冷开读回已登记为触发式语义决策项，需由生产冷开 p95 超预算或 T6 持久索引触发），不等于已经跨过本轮实测门槛（`typescript/src/storage/journal.ts:102`）。（P2/P8）

## 5. 独立立项裁决与边界

**现在做**：触发评估；N2 的统一版本读取/冷页增量设计与低层可失败测试。**等触发**：持久化 T6 的编码及新增磁盘格式。**不做**：为等待评估预写未使用的序列化框架、把完整 Map 序列化为 working-state 文件、为了“跨语言”强推同一种内部文件编码。（P2/P6；`AGENTS.md:5`、`:14`）

理由不是冷开没有线性成本，而是已有最新真实端点 133.7ms（2026-11-15 ori5 样本冷开+首整页）没分离 C1，也没有 B/2B；历史“材料 × 全表”的触发已由内存级材料定位复用（`3b1e960`，1,040 producers Map 遍历由 17,097,600 降至 8,220、双轮中位由 754.6ms 降至 9.2ms）处理，且热路径优化与持久层成本是不同决策。该裁决保留 G1 的条件，但推翻“所有剩余项都应合并成一个 T6 大任务”的实施方式：共享内部读取边界，分行为交付。（P2/P8）

**合同分界必须提前定**：纯引用索引、版本定位和尾部重放在保持行为等价时是语言内 change，已有 MAY 足够（`openspec/specs/timeline-branches/spec.md:138`）。但 N1 将“历史正文丢失导致 open 失败”改成“open 成功、消费失败”是可观察错误时机变化，不能只因索引叫内部就自动豁免根 change。现有 F11 明确基础打开校验正文、snapshot/versions 读取不再附件 I/O（`openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md:19`、`:23`、`:80`）；TS 当前 spec 也描述冷开先 hydrate（`typescript/openspec/specs/native-runtime/spec.md:43`）。建议 N1 单独根 change 澄清冷开必需集与错误时机，并三语言逐项验收；不改写历史归档任务。版本均留 0.1.0。（P3/P6/P7）

## 6. 若触发：内部读取边界与磁盘格式

### 6.1 先去掉全量 Map 的强制依赖

建议内部增加一个窄的“已验证固定版本读取”接口，能力仅限：按 id/上界读原版本、读某 id 的版本区间、查首次接纳、定位固定 path/conversation 的消息区间、查配对/owner/未决集合。它不是公共 API，也不是 lazy Map 的伪装；枚举全部 records 必须显式走 dense/full-read。迁移 `Session.restore/adoptInputs`、`interactive.reopen`、history/facts/requestMaterial 与去重消费者，否则磁盘索引还会被 `.keys()`、`[...records]`、创建所有 Submission 等动作重新拉全史（现状：`typescript/src/session/session.ts:648`、`typescript/src/session/interactive.ts:211`、`typescript/src/session/history.ts:248`、`typescript/src/session/inputs.ts:323`）。（P2/P3）

内存只保留本次执行闭包 W、页及授权依赖 D、索引页缓存和未发布尾部；closed input/调用身份在磁盘查，公开重复 requestId 返回原结果时按需恢复原句柄。不得把“只留 open”误做只按 status 过滤；未消费回执、停止收尾、owner 资格、原期限、usage finalFields 与 workflow 稳定 key 都可能需要闭合事实。恢复逻辑仍由各原所有者掌握，storage 不导入 Session，不执行授权或业务 hook（职责依据 `typescript/src/storage/README.md:7`；状态恢复依据 `typescript/src/session/session.ts:614`）。（P1/P2/P3）

### 6.2 容器选择：成熟页存储，别自建数据库

**推荐的 TS 首版选型**：一个私有、可删除重建的 session 派生索引数据库，使用 Node 已要求的 `node:sqlite`；manifest 为独立的小文件，数据库事务承载不可变 generation/cut 和引用表。卷锁数据库与索引数据库分开，不复用 `.solaris-agent.lock`。TS 当前已通过 SQLite 持有卷锁，但没有索引库（`typescript/src/storage/lock.ts:4`、`:7`、`:46`；Journal 内存表见 `typescript/src/storage/journal.ts:84`）。这是**建议选型，尚未实现**。（P2/P5）

理由：必须支持历史 id 精确查找、上界裁剪、有序区间、覆盖缺失证明、增量事务与数据库恢复；自己拼排序数组/多代 delta manifest 最终会带来线性段探测和自建 compaction。第一片先测 SQLite 打开和小事务 B/2B、崩溃恢复成本；不得靠全表 `integrity_check` 每开一次实现“验证”而重新线性扫描。Python 可用标准库 SQLite；Rust 当前没有 SQLite 依赖（`rust/Cargo.toml:16`），需本语言 change 评估成熟绑定的必要成本，允许不同物理实现但行为验收相同。不要从 Grow redb 直接推出三语言新增 redb。（P2/P6/P8）

建议使用同 session 文件系统内 `<stem>.index/`，内含 `index.sqlite`、`manifest.json` 与发布临时文件；SQLite 首版可选择回滚日志模式与完整同步，避免把 WAL 清理又变成另一发布协议。具体运行选项和 API 以实现时 runtime 文档及验证为准，本文不宣称已验证某组 SQLite PRAGMA。数据库 transaction 比 manifest 更新更早，**不可因“数据库有更新行”越过 manifest cut**。（P1/P5）

### 6.3 格式：只存定位、关系派生物与根

下列为提议的逻辑格式，类型可按语言惯例表达；数字偏移用精确整数，TS 超出安全整数即拒绝 fast path，转 dense 或报告支持限制，不能静默舍入。

| 表/对象 | 必要字段与使用规则 |
| --- | --- |
| `index_meta` | 私有 format 标识、formatRevision、随机 indexId、producer/validator 兼容标识、session 初始化身份摘要；不等于包/schema 版本，不序列化运行时对象地址。 |
| `commit_ref` | `commitSeq → {byteOffset,byteLength,lineDigest,changeCount}`，长度包含终止换行，offset 精确落完整行。物理 bytes 才是引用根。 |
| `change_ref` | `{recordId,commitSeq,ordinal,commitRef}`，保留**全部变更身份**及同批原序。id 多版本按 seq/ordinal 定位；null 是值，不是删除。引用可以是整行+ordinal，不必首版自写 JSON token 字节切片器。每读最多解码所需的若干≤1MiB 原行，不能称为只读几字节。 |
| 首见/去重表 | recordId 的 birthSeq 与首次 ordinal/插入序；requestId、operationId、callRef 的精确原引用，不以 Bloom/hash 命中代替身份。若索引键用 hash，匹配后比较原 id 与完整有效载荷。旧 branch 身份仍占用全 session 去重空间。 |
| 版本根表 | `physicalCut / stateRoot / timelineRoot / admissionRoot / messageRoots / obligationRoots / relationRoot`。保存根、引用、必要标量，不保存整个 `records`、response blocks、workflow.state/output 或冻结 payload 的第二份正文。 |
| 分支版本表 | 稳定 `branchId,head,createdSeq,physicalUpper,stateVersion`→精确路径/记录版本根。node 前驱索引和分支可达判断分开，空 B 与 A 同 head 不合并。 |
| conversation 序列表 | 每固定版本的原始消息引用序列，带子树计数/范围定位；稀疏 input/说明/材料来源引用同版本保存。正文在原日志/附件。工具声明与全部 receipt 另存配对定位，不依赖页内恰好包含声明。 |
| 未决闭包索引 | input→turn、conversation 开放 slot、pending attempt、开放 call、待结算 child/owner、pending inbox、stop/queue 批、loop 活轮与 schedule、未采用 compaction/冻结请求。只存原引用、关联键、状态派生标量及切点；闭合身份留磁盘。 |
| `generation` | `generationId,parentGenerationId,frontierSeq,frontierByteEnd,roots,coverage,validatorVersion,validationDigest,transformationRef?`。根和 cut 不可修改；普通推进追加新 generation，物理数据库可事务更新。禁止随代存一份全量表副本。 |

**建议的键与查找协议**：`commit_ref` 主键为seq；`change_ref` 主键为`(recordId,seq,ordinal)`，另设`(seq,ordinal)`顺序访问；首见表用recordId主键并按`(birthSeq,ordinal)`分页；generation用generationId主键，root节点用内容摘要/稳定页号定位。无过滤前缀查最后版本时必须`seq≤capturedUpper且seq≤manifestFrontier`，按seq/ordinal倒序取一条，tail中的同id覆盖另在本次固定视图合并。分支读取不能将`seq≤head.seq`当成员关系，须从分支版本根定位所选版本。配对表用`(stateVersion,callRef)`的稳定版本定位或结构共享根，避免为每个stateVersion复制所有call。（P2/P4）

**覆盖证明至少包括**：已连续验证的首尾seq、commit/change计数、全量身份覆盖根、关系家族bitset/版本、未决闭包根、原初始化ref及完整验证摘要；摘要由同一验证transition增量维护，不能每次发布重哈希全库。generation事务先完成所有引用与root，再写generation行；manifest只引用已提交的generation。root节点/引用页携校验摘要，hydrate只查所需路径；某页损坏时整体操作失败或dense重做，不将其读成空子树。SQLite物理事务完整性与应用层引用/coverage校验分别负责，不能假设数据库自动验证了业务关系。（P1/P3/P8）

索引 root 与版本路径建议使用成熟存储上的不可变分块节点/结构共享；append 只改末端路径及被修改 id 的叶，旧 cursor 所需 root 可在持久版本表再定位。不是把每个 head 的完整 seq Set 落一遍盘，也不是每推进一次重写一个 O(B) 大索引。这个目标对应已有架构的结构共享历史版本，但将其落盘仍是新增实施，不能宣称当前已做（`docs/design/runtime/16-timeline-branches.md:61`、`:86`、`:99`）。（P1/P2/P4）

### 6.4 manifest 与源身份绑定

建议 manifest 是固定规模的 JSON，至少包含：

```text
format, formatRevision, indexId, generationId, validatorVersion
session: {channel, sessionId, initializationCommitDigest}
source: {relativeJournalName, directoryIdentity, fileIdentity,
         frontierSeq, frontierByteEnd, lastCompleteLineDigest,
         observedSize, mtimeNs, ctimeNs}
index: {relativeName, databaseIdentity, generationRowDigest, rootsDigest}
coverage: {completeThroughSeq, requiredFamilies, relationCertificateRef}
```

sessionId 相同还不够：停服恢复、删除后同 ID 重建及复制卷会产生新实体，初始化提交 digest 要核；path 字符串不承担身份或授权（`docs/design/runtime/04-storage.md:9`、`:122`；初始化现状 `typescript/src/session/session.ts:579`）。同文件系统路径下核文件/目录实体，不让 manifest 指向任意绝对路径。（P1/P5）

**是否要 inode 类绑定：要，但它是快速失配检测而不是事实权威。** 单写者只能排除合法并发写者，不能排除误用旧 manifest、同名替换、原件复制、截尾后长度恢复。Linux/macOS 可用目录及打开 fd 的 dev/ino 配合高精度 mtime/ctime/size；其他平台采用可获得的稳定文件实体标识。不向 canonical 日志追加一个“索引 epoch”只为建立身份，也不以随机 indexId 代替 journal 身份。若平台拿不到可靠实体/时间信息，禁用该 fast path、dense 重建，不能退化成“长度相同就接受”。（P1/P2/P5）

**建议的源状态判定表**：同实体且`size=frontierByteEnd`时要求发布stamp一致；长度相同而mtime/ctime不同必须dense。`size<frontierByteEnd`必废弃索引。`size>frontierByteEnd`是正常未发布尾部候选，mtime改变本来就可能由append造成：核同一文件实体、cut边界原行digest后，从cut逐批验证连续seq的尾部，不能因尾部存在就无条件dense。当前owner亲自完成的已知append与已证明的尾修可更新观测stamp；不接受无依据的“刷新mtime”。这一增长分支依赖单owner只追加前提，不具备检测“旧前缀被改写同时增加长度”的保证。（P1/P3/P5）

**推断／完整性限制**：mtime/inode 加缓存前缀 hash 不能证明无人重写了未读取的旧字节。任意外部原地篡改、甚至还原所有 stat，再冷开逐字节与 dense 一样发现全部错误，与“不读前缀”无法同时保证；从算法上至少要读被要求验证的字节。Grow 自身也记录“改前缀同时增长文件需要更强 provenance”，来源 G-R `design.md` “Increment status”。本指南只允许在已验证 cut、单 owner append-only 的持久化信任边界内复用证明；任何不符合上表的 stamp/实体变化均废弃索引、全量重放。若评审要求每次 cold open 对任意静默磁盘改写仍全量检出，就保留 dense 路径，不能声称 T6 已达到全部验收；若要改变该错误检测合同，须根 change 与三语验收。（P1/P3/P6）

### 6.5 miss、stale 与 corruption 的分流

- 无 manifest、版本不兼容、库缺失/损坏、coverage 不完整、身份不符：fast path **整体作废**，回到现有 dense replay；dense 成功才允许发布新的完整索引。索引删除绝不删除日志或附件、绝不丢工作。（P1）
- 索引页/引用解码失败：不是 key 不存在。当前操作不得交付已经拼好的部分结果；可在尚未执行/交付之前整体切换 dense 后重做。dense 仍缺原记录/引用则返回原 `corrupt-session`，不能重建为空历史。（P1/P3/P4；`openspec/specs/timeline-branches/spec.md:142`、`:160`）
- 只有被验证覆盖的 keyspace、cut 内 exact lookup 成功且确实无该键，才能给“未接纳/不存在”。当前授权不足按原403/503，不触发索引重建来绕过授权（`typescript/src/session/inputList.ts:59`；`openspec/specs/session-service/spec.md:12`）。（P3/P4）

## 7. 发布协议与崩溃点

### 7.1 普通提交的顺序

建议保留现有单批 canonical 原子边界，增加派生发布，不把索引写失败伪装成业务失败：

1. 原业务所有者在最终资格门后，验证完整 candidate，冻结原行和必需附件；正文附件先持久，按原 encode 校验全部引用。依据 `typescript/src/storage/newresponse.ts:286`、`:220`。（P1/P3）
2. **canonical bytes**：原 JSONL writeAll + fsync 成功。此后该批即使未返回 ACK 也是已提交事实；原 live 内存发布和 watcher 顺序继续，见 `typescript/src/storage/journal.ts:374`、`typescript/src/session/session.ts:2354`。（P1/P5）
3. **index**：从已验证基版本 apply 新提交引用和关系变化，在一个事务里更新所有关联身份/版本根/未决 cut；事务持久后生成新的 generation。尚未发布的 root 对历史 cursor 不可见。（P1/P3/P4）
4. **manifest**：写新临时文件→sync 文件→同目录原子替换→sync 父目录。只有 manifest 指向的新 cut 可供下一进程使用；index 先行行必须受 generation/cut 过滤。manifest 更新失败保留旧 cut，canonical 仍权威。（P1/P5）
5. 若索引故障，新事实仍通过旧 cut+canonical tail 可恢复。不能在 canonical 已成功后返回“未接纳”并鼓励换 ID 重试。若继续写会使未发布尾部突破预算，则在**下一批接纳之前**尝试重建/暂停新接纳，不让派生故障覆盖已有停止与已确认结果；错误分流须单列验收。（P1/P3/P8）

**推进阈值提议**：正常每累计 1MiB 新物理字节或 128 批，以先到为准；新 session 初始化和 rewind/摘要采用等状态转换优先强制发布。为 bounded tail，不能异步无限排队；每批最大1MiB意味着正常崩溃尾部≤阈值加一个最大批（约2MiB），批数≤128加一个提交，另算明确记录的 publication failure 降级。artifact 引用可很小但正文巨大，所以物理阈值不自动约束正文量；执行必需 artifact 字节另列 W 预算，不读取历史 body 来填尾部指标。现有单行上限见 `typescript/src/storage/journal.ts:8`、`:375`。（P2/P8）

强制转换发布失败也不能回滚 canonical rewind；当前进程仍按已提交 current 发布，重开从旧 cut 重放转换即可。如果尾部算法不能重建该转换，显式一次 dense 修复并重发索引，第二次 reopen 必须 bounded。不要把“快索引必须发布成功”加成 rewind 的新业务事务条件（现有原子合同 `openspec/specs/timeline-branches/spec.md:50`、`:64`）。（P1/P4）

### 7.2 对抗用例必须变成可失败测试

以下每行都要覆盖首次发布与推进已有 cut，两侧使用真实子进程强制退出，不能只 mock 返回值。（P8）

| 故障点/攻击 | 预期恢复与关键断言 |
| --- | --- |
| canonical 写入前、部分 write、fsync 拒绝 | 未发布内存候选；原 faulted 规则保留。重开按实际完整行判定，未确认不等于未落盘；恢复后下一 seq 无跳号。 |
| canonical 完整，index 未提交 | 选旧 generation+完整尾部，原 requestId/operationId 找回，工具不重复派发；索引不能证明该批不存在。 |
| index 事务已持久，manifest rename 之前退出 | 选旧 cut，忽略库中更晚行；尾部各完整批一次，exact retry 不重复；验证旧 cut 的 covered miss 不被未来行污染。 |
| manifest rename 之后、ACK 之前退出 | 选新 cut；同一回执、分支、head、usage 和下一身份；不重建第二个分支。分别注入目录 sync 前后并区分进程退出与断电保证。 |
| torn tail / 完整 JSON 无换行 | 两路遵守当前规则：残缺截断；可解析下一批先验证必需引用再补换行保留；完整尾批坏正文不得截断“修好”。`typescript/src/storage/journal.ts:150`。 |
| 修尾后刚好恢复到 manifest 长度 | 只有证明删掉的是 frontier 后残尾才更新 stamp；否则 dense。不能因为 size 恰好相等重新信任旧 manifest。来源参照 G-T `verification.md` “Correctness”。 |
| 同长度、mtime 不同 | 强制 fast path失效→dense；若只是合法内容变更，返回 dense 新视图；若坏引用/JSON，返回 corrupt，绝不继续旧缓存执行。再测同长度且 mtime还原但 ctime变化。 |
| 同名换 inode、目录替换、备份恢复 | 重新验证源身份；整卷复制后索引允许整体失效重建；旧句柄不能向同 ID 新实体提交。 |
| ACK 丢失、不同载荷同 ID | 查 canonical exact ref，包括被冻结/丢弃逻辑后缀；同参数找原回执，改参数冲突；hash碰撞必须比较原 id/字节或原 typed JSON语义，不能只比较摘要键。 |
| 索引句柄重复打开 | 一次 cold load、repairTail 后再加载、同 server 二次 open、close/reopen各测；Journal/index owner共享受控句柄，无第二 writer、无泄漏、异常路径全部close，卷锁最后释放。 |
| 损坏/截断索引页、覆盖漏一表 | 不返回空/半页；fallback后与dense一致。删索引全部文件再开，工作与所有历史仍在。 |
| 转换已 canonical、索引未发布 | B仍被选中，空B不自动执行；允许一次修复，下一次恢复/旧页不得再次全史；旧A requestId仍去重。 |

不要顺手改变尾修合同。根设计写“完整换行才提交”，当前三语实现及已有测试又明确采用“完整JSON缺换行补齐”；这里沿现有实现与测试验收，不在性能优化中偷偷解决文档张力。若正式改此规则，另行共同合同处理（`docs/design/runtime/04-storage.md:42`、`:46`；`typescript/test/journal-shared-snapshot.test.ts:108`；`python/src/solaris_agent/storage/journal.py:140`；`rust/src/storage/journal.rs:415`）。（P3/P6/P7）

## 8. hydrate + 尾部重放怎样保持全量关系校验

### 8.1 等价命题与不能偷换的前提

设 L[1..F] 是已验证完整前缀，V 是同一 validator 语义，I_F 是从它唯一派生的索引和校验证明，tail是 L(F..U]。目标是：

```text
restore_indexed(I_F, tail, current_environment)
  == restore_dense(L[1..U], current_environment)
```

相等对象至少包括：接纳身份与原回执、原输入/turn绑定、队列位置、所有尚未收尾义务、停止原因/处置批、冻结请求及原来源、child归属与待结算阶段、checkpoint/续行种子、分支/head、usage未知/最终字段、原期限和预算、下一个新身份、公开固定页及错误分类。对 tool/provider 外部执行次数，stub必须观测一致；不是只比“页面文字一样”。合同依据 `docs/design/runtime/04-storage.md:68`、`:70`、`:96`；`openspec/specs/session-service/spec.md:114`、`:188`。（P3/P8）

**全量关系语义不等于每次重复执行同一全扫描算法**：发布时的完整验证可以产生可复用关系摘要，但前提是证明覆盖完整 keyspace与cut、索引绑定原前缀、后续修改验证全部受影响关系。不能只存 `{validated:true}`，不能只 hydrate open 记录然后宣称未读 closed 记录都合法。恢复承认的是日志前缀的验证结果，索引文件自身不能授予成功或执行资格。（P1/P3）

### 8.2 三阶段校验责任表

| 关系/内容 | 发布或首次全建时 | 每次 hydrate + tail | 消费时 |
| --- | --- | --- | --- |
| 物理批、版本、seq、change原序 | 从首行流式验证完整prefix，建全部commit/change引用；拒绝完整坏行 | 核manifest身份/覆盖/validator兼容；tail连续seq逐批验证，完整批原子apply | exact read核行边界、seq、ordinal、lineDigest；读不到与不存在分开 |
| 初始化与主体/绑定 | 唯一合法初始化；类型与主conversation；generation/workflow/loop各自关联 | 从原ref恢复身份/原绑定；当前host依赖与权限仍走原门，不从索引恢复grant | 每入口当前owner/生命周期/材料/模型读权复核 |
| 输入↔turn、队列与slot | 建精确membership/唯一slot表，验证不可双绑与同批接纳/处置 | 恢复所有未决binding/FIFO/claim；tail修改已闭合id也查旧ref与反向关系，不只新增id | 原input返回其冻结版本，不借latest turn或兄弟结果 |
| tool声明/执行/证据/回执 | 按原callRef/owner/模型序配对；closed配对存exact refs与闭合摘要 | 恢复open及欠配对；tail receipt连到prefix声明，停止后迟到成功拒绝；pending attempt预算不刷新 | 页外声明精确查；prepared原参数当前读权后才读证据 |
| parent/child与workflow | 核创建owner、唯一初始输入/turn、父checkpoint采用闭包与原批原子性 | child局部terminal但父未采用、usage/通知未settled仍属W；loop活轮/nextAt/stop不遗漏 | 闭合child/result精确原归属查，不把A4成功当B4完成 |
| 冻结请求、消息、摘要 | 校验historySource、原前缀/消息不可变、压缩范围与配对/来源、notes间隙 | 原pending payload/待用结果所需引用同步验证；tail采用摘要发布新状态不改旧payload | 历史正文按需；所有具体材料当前权与来源不能被摘要替代 |
| stop/interrupt/queue撤销 | 保存同批input/turn/取消目标与队列选择引用，校验无部分处置 | 先恢复已保存stop/到期事实与资格撤销；businessblocked不冻结通用收尾 | 读取不推进；原回执重试仍当前授权 |
| N1正文与附件 | 仅在N1共同变更通过后：全建/发布前校验实际body及引用，保存digest与原ref；不另存正文 | W中真实依赖正文仍同步校验；closed历史body只验描述符/已验证引用，不宣称验证当前字节 | 先授权再读，核实际长度/digest/UTF-8/JSON/有序blocks；失败corrupt，无替代正文 |

现有关系校验分散于 Journal codec、timeline、interactive和Session，因此第一项实施须列出逐函数责任/调用入口，而不是凭本文概念表删循环。已核对入口见 `typescript/src/storage/newresponse.ts:347`、`typescript/src/records/timeline.ts:286`、`typescript/src/session/interactive.ts:211`、`typescript/src/session/session.ts:614`、`typescript/src/session/history.ts:224`。（P2/P3）

**增量验证必须覆盖反向影响**：修改一个turn要验证其旧input成员与未收尾请求；改call要验证声明/receipt/child；改workflow singleton要验证对应input和原continuation head。旧closed id仍可被坏tail引用，必须从磁盘精确查；未知记录形状/未覆盖家族使该cut不能用于fast restore，不猜“runtime-neutral”。`newresponse` 当前同批candidate与变化顺序无关，增量实现必须继续先合成整批再验证（`typescript/src/storage/newresponse.ts:286`、`:347`）。（P3）

### 8.3 建议的打开状态机

`acquire volume owner → reuse existing session handle or pin canonical fd → read manifest/index header → classify source stamp → verify generation/coverage → hydrate原ref与未决闭包 → replay完整tail → install一致版本 → return readonly handle`。任一步fast-path失败，丢弃整个候选，转dense并重新验证；不能将已经hydrate的一半对象混入dense结果。tail每批先解码完整candidate、补齐cross-cut引用并验证受影响关系，成功后才推进临时root；直到固定完整上界U才向Session交付。读者不修尾，writer在原所有权内按既有规则处理尾字节。（P1/P3/P5）

安装版本并不释放业务派发：宿主仍须显式recover，先处理原terminal/stop/deadline，再按原配置/实现/当前权限判定，最后才核真正将用到的业务body并派发；已保存停止不能被不相关历史artifact错误覆盖。该顺序服务于现有停止优先与显式恢复规则（`docs/design/runtime/04-storage.md:70`、`:71`；`openspec/specs/session-service/spec.md:114`）。N1未通过共同变更前保留原mandatory-body打开行为，不以这条建议暗改当前实现。（P3/P6）

### 8.4 证明复用的严谨界线

必须区分三个命题：①日志语义的完整关系已验证；②索引数据未损坏且属于该cut；③旧日志字节此刻没有任何未知损坏。①可通过同validator的增量关系摘要复用，②通过generation/coverage/page校验，③若要求任意静默损坏冷开即全检，只能读全前缀。不能把②的root digest当成③的证明。cold fast path与dense的差分对损坏样本也要约定检测端点：已观察源变化和所需原引用损坏必须本次失败；未消费的历史正文损坏只有在N1共同变更通过后才允许延迟；其他全局结构损坏不得套用这个例外。（P1/P3/P6）

因此 **G7“无关分支损坏不阻塞”的泛化不采纳**。无关分支的失权材料不应阻塞B，合同已明确；但无关分支缺前驱、错误owner等全局结构损坏不能被索引遮蔽（`openspec/specs/timeline-branches/spec.md:117`、`:142`；`docs/design/runtime/04-storage.md:70`）。将来如果要放宽这类错误检测/恢复范围，先做根合同裁决，不把它藏在语言内T6。（P3/P4/P6）

### 8.5 dense差分测试设计

建议建立保留的独立dense oracle，不调用候选版的index fold当oracle：使用原逐批顺序恢复/完整关系验证，规范化随机ID但不规范化原seq/owner/页索引。已有T1随机差分可作框架起点，覆盖200批随机序列与选区（`typescript/test/journal-read-index.test.ts:157`）；但它不是Session执行关系的全部验收。（P8）

- 任意完整批后选cut F，分别dense到U、hydrate I_F+tail到U；随机F=0/首批/转换前后/摘要采用前后/终态批/当前上界；比较全部行为投影与下一次新接纳/显式恢复。
- 同状态继续执行同一脚本，比较写出的后续canonical逻辑批、调用次数、request/operation幂等和usage；包含unknown工具、closed result待处理、cancel/deadline/close抢先、授权true→false→unknown和回调内append/rewind/close。
- 损坏矩阵：错seq、坏UTF-8、缺前驱、双turn绑定、孤child、半工具批、错continuation key/head、停止批缺成员、正文摘要不符、完整坏尾。索引开关两边必须在规定端点同类拒绝且不执行；损坏索引但好journal应dense恢复成功。
- 计数反证：扩大closed Tool、Request、Input、Turn、child、usage/compaction家族，各自1→128→更多，W不变，hydrate原记录数/字节不增长；再扩大W证明测试会增长，避免计数器失效。不能只测closed工具就宣称所有家族有界。（P3/P8；Grow反例来源G-R `verification.md` “Turn, Runtime and Surface publication”“Manifest 29 execution verification”。）

## 9. G2：分支转换必须在第一代索引设计内

### 9.1 发布什么

建议普通业务提交发布新node对应的版本根；rewind控制提交发布**新的分支状态版本**，记录 `{physicalCommit,fromBranch,fromHead,toBranch,inheritedHead,receiptRef,stateRoot,historyRoots}`。逻辑head可不变，但physicalCommit和branch发生变化，不能以head或messageCount作generation唯一键。当前rewind没有新增node，必须索引实际旧/新`branch:`、`current`与回执；已有node引用从原日志共享，不补造“转换node”（`typescript/src/session/timeline.ts:465`、`:486`；`typescript/src/session/timelineCommit.ts:106`）。（P1/P4）

generation只在完整canonical rewind批后发布，复用安全点当时的state/history/compaction/notes版本根。current仍从日志派生，不在sidecar单独写一个可独立成立的current。旧请求、安全点和cursor保持旧根；新B等待显式新输入/continuation；operationId丢ACK重试返回原B回执而不切走后来C（`openspec/specs/timeline-branches/spec.md:60`、`:70`、`:190`；`docs/design/runtime/16-timeline-branches.md:140`）。（P1/P3/P4）

### 9.2 B读取不再snapshot({seqs})过滤

终点形态是直接由 `(branchId,head,physicalUpper,stateVersion,conversation)` 定位不可变版本根，按message物理index seek范围，读取页内原ref与配对/来源闭包；shared prefix路径复制，B4不会把A4先放进Map再过滤。压缩仅改变请求投影root/采用引用，不能重写node.parent；一个root消息相同但notes/摘要采用不同，完整状态版本仍不同（`docs/design/runtime/16-timeline-branches.md:61`、`:81`；`openspec/specs/timeline-branches/spec.md:149`）。（P4）

物理seq、node/head路径、conversation消息物理index、投影输出数组下标四者分别保存。seq归属仍严格等价于现有集合选择：对每id取path内且≤upper的最后版本；branch/current/control元数据来自固定物理cut的控制解释，不能把不属于节点链的rewind控制seq混进业务选区以“补齐记录”。目标物化Map、键序和元数据选择必须与旧captureHistory/snapshot oracle逐项对比（`typescript/src/records/timeline.ts:366`；`typescript/src/session/history.ts:106`、`:125`）。（P3/P4）

必须覆盖：空B与A同head；同count不同suffix；A4较早落盘但B不可见；A未来摘要不能继承；旧cursor跨多次rewind仍读原页；B重开不调用initial/advance；ACK后C已推进重试仍原回执。转换未发布崩溃允许一次dense修复，随后再次冷开确定性不访问A未来body。（P3/P4/P8）

## 10. N1/G3与G6：正文必需集、存量迁移

### 10.1 N1不是“只验digest字符串”

推荐的未来规则：首次全建验证全部已提交响应body；普通推进只验证新增/被本批引用影响的body与关系，复用旧cut证明，禁止每次publication重新遍历历史artifact。完整发布前，所覆盖原响应body已经经实际长度、SHA-256、UTF-8/JSON/有序blocks/text一致性和owner/ref校验；索引记录这次验证的原ref与结果摘要。冷开对**历史closed且不在执行闭包**的body只检查描述符与被验证的引用关系，称“复用发布时的验证”，不能称“重新验证了正文digest”。消费时才对实际文件重算digest；digest错误绝不能从旧缓存/另一response/摘要文字补。（P1/P3；当前校验代码`typescript/src/storage/newresponse.ts:270`、`:355`。）

下列仍属同步执行必需集：当前pending/retry冻结payload实际需要的正文；待采用模型结果；当前请求会发送的未压缩消息/已采用摘要；必须逐字保留的输入与notes；构造当前材料授权所需原prepared快照；当前child/observe/ask等待结算所需证据；workflow.advance将读取的checkpoint/direct缓存结果；停止通用收尾真正需要的配对材料。根据操作取闭包，**不要为了cancel读取一切可读正文**，原通用收尾不依赖业务实现/凭证（`docs/design/runtime/04-storage.md:70`、`:74`；`typescript/src/session/history.ts:235`、`:325`）。（P3/P4）

正文artifact先授权再读取用于交付；恢复内部必需性检查不对外泄露body，执行派发仍走当前来源权。full audit/完整导出或原件校验仍可读全史并报坏body。闭合历史缺附件导致open成功这一规则须先由§5的共同change确认；dense oracle设“完整审计模式”与“经批准的新恢复模式”，不能为了差分好看从oracle删掉原校验而不说明。（P3/P6/P8）

不能只改`decodeResponses`一行：现有逻辑request/result、assistant、attempt、turn、冻结messages、workflow.requests缓存均在hydrate期补正文；消费者期待普通完整JSON值，需通过§6.1窄读取边界实现按需还原，不把`resultBody`或Promise泄漏给公共API。当前四阶段解码见`typescript/src/storage/newresponse.ts:347`、`:364`、`:382`、`:393`；旧noFs测试证明现状snapshot/versions零正文I/O，须保留原测试的历史说明并为新私有路径分别补验收（`typescript/test/response-codec.test.ts:127`、`:154`）。（P2/P3/P6）

### 10.2 ori5旧数据的迁移顺序

建议首版采用**停服全卷备份后的离线预建**，因为现有部署合同是单卷owner，无session级跨进程lease。步骤：

1. 停服务，复制完整原卷含artifacts，给副本记录journal/附件清单和源身份；22MB真实样本（2026-11-15 已核 ori5 `macro-hourly` 卷：23,100,312B / 1,525 批 / 53 项 + 4 个正文 artifact 共 ~64KB）按已确认形状，61MB另清点。不得重编码、截断、改JSONL或把索引生成当业务迁移（`docs/design/runtime/04-storage.md:118`）。（P1/P5）
2. 在目标卷取得现有VolumeLock；**不先构造会打开writer并修尾的Journal**。用只读流式scanner固定最后完整边界，验证全量关系与必要正文，建候选索引。无换行尾仅记录为待writer处理，不在预建期修尾。锁必须先于任何卷内索引发布/日志修复；依据`docs/design/runtime/04-storage.md:110`、`typescript/src/server/agentServer.ts:441`、`typescript/src/storage/journal.ts:110`。（P3/P5）
3. 候选完成后，在该session写入准入/最终发布串行段中重新open原文件，核目录/实体/stat/完整边界和竞争publication；没有变化才发布manifest，再进入正常Session还原/显式恢复。若变化，候选丢弃或在已证明纯append前提下验证delta后重建cut，不能拿旧校验释放执行。（P1/P3/P5）
4. 启动服务；读取与recover分开，原loop停止/nextAt与pending工作保持原身份/期限。记录首次有索引开与第二次新进程开，验证没有重复派发。备份演练删全部索引后dense恢复，同样找回全部工作。（P1/P3/P8）

**“先建索引后取writer lease”的Solaris等价解释**：先拿卷所有权，再在session writer准入之前只读建候选，最后串行复核发布。不是在另一个owner仍持卷时独立迁移进程绕过VolumeLock。若后续要同进程后台迁移，可由现有卷owner做scanner任务，发布排入原session提交边界；目录/文件/seq变化即放弃候选。首版不建新lease服务或后台常驻数据库。（P2/P5；Grow参照G-R `design.md` “Pre-existing sessions”。）

### 10.3 未迁移直开必须可见降级

无有效索引直开仍先dense验证，成功后才恢复已接纳义务；不把“没有索引”解释为空session、不重接纳。日志不改，索引可之后生成，但完整校验的首次O(S)成本不可隐藏。建议内部诊断记录`recoveryMode=dense-no-index/dense-stale/indexed`及阶段字节，不新增公共HTTP字段；直接路径和预迁移路径分别计时，不能用二次开替代首次迁移。现有open确实new Journal后Session.restore（`typescript/src/server/agentServer.ts:519`），因此这条降级是保留正确恢复底座，而非兼容层。（P1/P2/P3/P8）

## 11. N2任务族的终点形态与T6关系

**独立于落盘，先把内部读算法做对；T6复用相同版本根/引用语义再换磁盘后端。** 与“先缓存history.ts三函数”不同，N2要消除主成本snapshot全量物化和全量授权定位；现有实测（2026-11-14 B=1351 / 2,868 条记录 `messages` 拆分）显示 `snapshot` 深克隆 9.69ms 占约 93%，`checkedTimeline` 仅 0.33ms 占约 3%，`readHistory` 1.06ms 占约 10%。不能以只省0.33ms的memoization验收全部族。（P2/P8）

| 子问题 | 建议终点 | 与T6关系 |
| --- | --- | --- |
| checkedTimeline每读重建 | 在完整提交验证阶段更新timeline版本；冷建一次，热读固定根；追加只验证受影响node/branch/point关系，旧版本不可变。 | 内存即可；T6将同根/原引用发布，不把校验塞进storage业务循环。现状`typescript/src/records/timeline.ts:306`。 |
| conversationMessages全扫/排序/物理再校验 | 按conversation+精确状态版本直接读原始有序refs/页区间；物理完整性校验有完整cut证明；pair索引按callRef查页外声明，不重新扫全史。 | T6对这些ref按需落盘；不能通过少读而丢失材料依赖。现状`typescript/src/session/history.ts:201`、`:224`。 |
| conversationKey线性find | 同版本`conversationId→recordKey/生命周期ref`精确定位；还要证明属于固定路径，兄弟id不可读。 | 可先内存，后磁盘；不能只用当前CID→key表。现状`typescript/src/session/history.ts:245`。 |
| messages全量后slice/G8 | 按原物理index lower_bound到本页，投影本页+真实配对/来源依赖；不改nextPosition含义。消息压缩不缩短公开原文页。 | 与磁盘页reader共享；不是新公开游标格式。现状`typescript/src/session/history.ts:178`；合同`openspec/specs/session-service/spec.md:176`。 |
| 连续新upper冷页 | 状态根从上一验证版本apply新批次；旧终态的捕获按其firstTerminal/原history状态复用，当前runtime仍即时派生，当前授权逐次执行；不同历史upper不再反复从1浅重放。 | 先内存实现可验；T6冷开hydrate同一根。现状`typescript/src/session/inputs.ts:509`、`typescript/src/storage/journal.ts:269`。 |
| 内存峰值/别名 | 按decode字节+传递引用给总预算，计入projection、askHold、dependencies、page临时对象；返回对象隔离、缓存内部不可变、close释放。条目LRU只作辅助手段。 | T6不能用页数遮掩全JSON对象驻留。既有内存反例：256条投影LRU在22MB样本上冷读前/后/追加后 `heapUsed` 达 54.9→1,202.2→2,327.0MB（连读10个上界达10.16GB）；改为仅留最近2个上界（`f2214d1`）后虽不再随上界数增长，但8/26轮净堆仍呈155/505MB线性（两上界328/1,031MB），随“页内input数×前缀正文×2”结构性增长。 |

先建立一种内部版本读取边界，按行为分别派发写权；`inputs.ts/history.ts/facts.ts`的交叉点由同一任务持有，其他片不并行改它们。T6不要求N2所有墙钟优化先完成，但必须等版本接口和校验所有权稳定，避免落盘一个会立刻废弃的整Map格式。（P2/P6）

## 12. 行为切片：TS先行，逐项三语对照验收

Tier在本文的操作含义：Tier 1=局部纯数据/只读成本；Tier 2=公开读取、固定历史或授权边界，须集成/差分；Tier 3=持久化发布、恢复/执行资格、进程崩溃，须真实子进程与分发消费。既有2026-11-13验收计划将Journal公共读底座（append失效、损坏不放过、缓存vs全量重放随机差分）定为Tier 2；本表的Tier 3是针对新增故障面的建议，不冒充仓库统一规范。

每项先TS达成独立验收，再为Python/Rust实现同一行为；**不采用“TS全做完再打一个Python移植包、Rust移植包”**。每片都带各自语言change、模块README/测试和对应完成证据；尚未完成的语言不标共同完成。（P6/P7）

**写入范围的路径展开（未来任务的建议改动边界，不是本轮写入授权）**：表中的storage/session/records/core分别相对`typescript/src/`、`python/src/solaris_agent/`、`rust/src/`。E1/E2重点为TS的`session/{inputs,inputList,history,facts,factRead,requestMaterial}.ts`；Python候选为`session/{inputs,input_list,history,facts,fact_read,request_material}.py`；Rust候选为`session/{inputs,input_list,history,facts,fact_read,request_material}.rs`，必要纯投影限`core/surface/`。E3–E5/E9的codec分别为TS `storage/newresponse.ts`、Python `storage/response.py`、Rust `storage/response.rs`，Journal均在同目录；新增索引/reader仅放该storage模块。E6/E7只扩到实际恢复所有者及其`core/conversation/delegation/`、`core/execution/{workflow,loop}/`；E8的Python候选为`session/{branches,commit}.py`，Rust为`session/{branch,timeline_commit}.rs`；E10限各自`server/`、storage与维护入口。实现者动手前须检查本语言调用链与更深AGENTS，确认写权，不能因本表列了候选范围就重构整目录。每片测试限TS `test/`、Python/Rust `tests/`及Rust既有模块内测试；语言change放各自`openspec/changes/`，模块README随该片同步；根合同写入仅E9或确有共同可观察变化时启用。（P2/P6/P7）

| 行为项/依赖 | 允许的未来写入面 | 不变量与可独立验收 | Tier |
| --- | --- | --- | --- |
| E0 触发评估，立即 | TS基准/test fixture及评估记录；其他源码只读 | §4五类端点、分段、B/2B各自末端、真材料、fresh-process、原始计数和p95；得到触发/不触发/不足明确结论。 | 2 |
| E1 固定版本读边界与关系责任清单，立即 | 各语言storage/session/records内部读取接口及模块README；TS重点journal/inputs/history/facts | 不改公共cursor/错误/授权；枚举dense显式；同upper不同seq、旧版本、值隔离；TS先核完整调用链。 | 2 |
| E2 N2区间页与新upper增量，依E1 | 各语言history/inputs/facts、纯surface页投影与必要records索引；三者同一执行者持写权 | 页只读本页+依赖；无关append不重建所有历史upper；旧cursor不变；授权回调每次；全页/超LRU/内存字节回归。 | 2 |
| E3 只读流式dense scanner，E0触发后 | storage scanner/codec读入口与故障fixture；不动业务策略 | 最大单行≤现有上限、完整坏行拒绝、残尾只报告不修、全关系验证与原dense等价；不再整文件decode/split。三语分别按I/O惯例。 | 3 |
| E4 精确身份与物理ref索引，依E1/E3 | storage派生库、manifest codec、记录引用reader；Rust必要依赖声明单独评审 | 全部change身份、first-seen序、上界过滤、covered miss、校验错非缺失；删库重建等价；读一次≤所需原行和页，数据不复制body。 | 3 |
| E5 ordinary发布与有限尾部，依E4 | storage append/close/reopen、session成功提交桥、server资源生命周期 | §7全部边界，canonical→index→manifest；不把派生失败反转接纳；tail阈值守住；index句柄不重复开；旧cut看不到未来行。 | 3 |
| E6 输入/turn/请求/工具cut，依E5 | session恢复所有者、records关联索引、storage只接纯派生结果 | 先这一个因果闭包整体闭环：input唯一turn、声明/receipt、pending request、stop/queue；closed查磁盘，W固定增长closed1→128不增hydrate；先stop后恢复。 | 3 |
| E7 child/workflow/loop与欠结算cut，依E6 | delegation/workflow/loop恢复与records/open义务索引 | 局部terminal不漏父采用、通知/usage/配对；checkpoint/inputRef/continuation准确；loop schedule不丢，期限不刷新；真实公开恢复差分。 | 3 |
| E8 G2转换发布，依E4/E5；与E6/E7同里程碑 | session/timeline、timelineCommit、records分支版本、storage generation | rewind实际四类记录同cut；无伪node；空B同head；current原日志唯一；转换两侧崩溃、丢ACK和第二次开bounded。第一版T6最终验收必须含此项。 | 3 |
| E9 N1冷开必需集，先共同合同裁决，依E1/E6/E7 | 根spec/design+根change；各语言response codec与按需消费者、公开read测试 | 执行必需同步；closed body消费才读；坏body错误端点明确；不缓存grant；多阶段响应引用全部复原，禁止物理descriptor漏到API。 | 3 |
| E10 G6迁移/降级，依E3–E9相关片 | 内部维护入口、server写入准入/资源管理、storage候选发布；不改原journal | 卷锁先、只读候选先于sessionwriter、最终复核、直开dense清楚可测；22/61MB副本、停服备份和删索引演练。 | 3 |
| E11 整体验收/文档/分发 | 测试/基准/各层当前事实文档/implementation-matrix | 所有家族差分与B/2B、真实样本、四套门禁、源码外实际产物消费；root只登记实际完成；0.1.0不变。 | 3 |

E6/E7尚未全部覆盖时可发布窄片的代码与测试，但未覆盖的session形状必须明确dense fallback，不能宣称T6一般冷开完成。未知/新记录家族也走同一规则；不加一套“猜状态兼容器”。共同N1变更按行为逐语言链接完成，索引私有格式各语言change链接根约束，不复制共同规格。（P2/P6/P7）

建议的验证入口沿项目要求：TS `cd typescript && PATH=/opt/homebrew/bin:$PATH npm test`；Python `cd python && .venv/bin/python -m pytest -q tests`；Rust `cd rust && cargo test`和`cargo test --features mcp`，完成后按项目要求清理本项目target并保留lockfile。此处是未来执行清单，本轮没有运行它们或执行清理（`AGENTS.md:16`、`:30`）。（P7/P8）

## 13. 可测量的完成标准

### 13.1 正确性与确定性成本先行

| 验收面 | 提议的通过条件 |
| --- | --- |
| dense语义 | §8所有比较对象相等，随机cut+故障cut+真实公开执行；原seed公开；候选先行时旧cut拒未来身份；损坏不返回部分权威。 |
| B/2B | 生产写入形状固定W/D/T；indexed C1/C2在B/2B的median比≤1.20或绝对差≤5ms，p95≤1.35或绝对差≤10ms；同时确定性计数证明不重读closed历史。时钟噪声不允许覆盖计数失败。3档用于发现阈值跨越。 |
| hydrate工作量 | 同一fixture增长closed各家族时，恢复原记录数和正文读量严格恒定；索引查页允许随树高O(logB)变化，另计不可称O(1)；W增大可增长。若总索引文件全部读入则不通过。 |
| 尾部 | 普通健康写入的未发布尾部≤1MiB阈值+一个最大批，批数≤128+1；转换强制发布后只剩受控后续tail。故障降级另报，不冒充bounded正常路径。 |
| artifact | N1通过后，固定W的indexed open对closed历史response body读取文件数=0、字节=0；所有同步读取必须能列出执行依赖ref。读一页只加载其实际body/授权依赖，不随无关历史artifact数增长。删所需body必失败。 |
| 读页 | 固定页定位O(logM+P+实际D)，不构建全branch Map/全requestIds/全conversation消息数组；tool receipt页外声明精确查；当前授权仍按实际闭包执行。M/P/D含义与预算前提保留，参考`docs/design/runtime/16-timeline-branches.md:88`。 |
| 新upper/首新写 | 无关一批append后只apply delta及受影响索引；旧终态捕获不按页上界整组作废；首新接纳不补一次全史；发布批不重写全量索引。 |
| 内存 | 建议首版统一decode/cache总预算32MiB、单页临时预算单列；连续20/100个upper后GC存活量无按upper线性增长。实际执行W和必须返回的大页单独报；预算命中只淘汰重算不改结果。32MiB为工程起点，非公共限制。 |
| 崩溃与资源 | 所有§7故障点恢复与dense相同；真实子进程；二次开不再次dense；一次writer/索引handle；关闭全I/O后才释放卷锁。进程退出测试不宣称主机断电零丢失，依据`docs/design/runtime/04-storage.md:52`。 |

**有界不等于常数总延迟**：输出字节、当前授权闭包、未结束业务W、本次执行必需payload可能很大，MAY索引不赋予压缩它们的许可。messages现有页只限制条数1–200（`typescript/src/session/history.ts:179`），所以不能保证任意页≤64KiB或任意调用≤某毫秒。N3字节续读若立项须另改公共合同，不能为了T6验收截断正文。（P3/P4/P6）

### 13.2 22MB真实样本的工程目标数字

以下为**建议目标，不是本轮已达成绩**，在稳定目标机器/Node≥24、真实授权stub/相同页字节条件下执行至少30对：

- 已迁移indexed C1：median≤30ms、p95≤50ms；C1+首次整页listInputs：median≤100ms、p95≤200ms。若真实材料闭包本身越界，拆出D及实际读取字节后给证据，不靠换limit或去材料凑数。
- 热整页及一次无关append后的同形页：p95≤20ms；分支messages固定50条：p95≤20ms（正文总输出≤64KiB的受控组），旧cursor与新页各验。
- 22→约44MB的fixed-W/T对照满足§13.1，不因真实原件只有4个artifact就省略千级历史artifact增长组。2026-11-15真实现版133.7ms是“冷开+首整页（limit:200，53项）”在宿主负载18–30下的合并结果（对照修复前151,587.7ms；热读1.574–2.092ms；追加再读51.7ms），不能报“open从133ms降到30ms”而未先分离C1。
- 无索引首次迁移时间、峰值内存、artifact总量、正常提交新增索引字节/写放大独立报告，不纳入以上indexed指标。建议正常32KiB以下小批的索引维护p95≤5ms，强制publication另报sync开销；若做不到先归因数据库/目录sync，不偷偷调大tail掩盖。

支持范围的61MB和其2倍样本用同协议，不机械外推22MB结果；GB级是压力与容量声明，不能从某次22MB验收宣称无限历史可持续。可执行容量上限若要公开化另走共同合同，不在内部索引里静默拒绝原来合法session。（P2/P6/P8）

## 14. 风险、开放问题与明确非目标

### 14.1 必须在编码前或对应片验收前收敛的问题

1. **验证信任边界**：是否认可append-only owner下复用完整前缀关系证明？任意静默外部改写是否要求cold open全检？§6.4/§8给出了不能同时满足的边界；不接受时保留dense，不假装靠mtime实现密码学证明。（P1/P3）
2. **N1合同**：现有基础打开校验正文的叙述与按需历史body之间的公开错误时机，以根change明确；不能只更新TS proposal后宣称三语语义没变。依据`openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md:23`。（P6/P7）
3. **关系摘要完整性**：当前恢复不是单一validator函数，尤其检查点/child/停止的逆向义务要逐项建责任清单。未覆盖形状保留dense，不用“terminal就退休”假设。（P3）
4. **索引页存储与恢复开销**：TS标准库SQLite、Rust新增绑定的取舍，具体sync/事务和打开大库的成本要实测；不把锁SQLite看作天然可共用的业务投影库（`typescript/src/storage/lock.ts:46`；`rust/Cargo.toml:16`）。（P2/P5）
5. **增长与版本保留**：磁盘索引和全部原日志本来随历史增长；允许按需页读，不承诺磁盘O(1)。旧root/旧cursor查找不能随generation数线性；首版不做会破坏旧版本的GC，也不让每代全表复制。（P1/P4）
6. **深复制与别名**：共享JSON值来自批次，当前只有调用约定与部分冻结守护；新的查询接口要防返回对象污染历史，不能靠ReadonlyMap类型当运行时不可变。现状`typescript/src/storage/journal.ts:241`；已有测试`typescript/test/journal-shared-snapshot.test.ts:98`。（P3/P4）
7. **用户端预算**：250ms/500ms触发门槛与22MB目标是本文建议，应在E0开始前固定为评估准则；未达预算且无归因，不自动扩大项目范围。（P2/P8）

### 14.2 本任务族不引入的能力

- 不改变loop每轮执行语义，不做scheduled-resume产品模式（2026-11-13已裁决该模式改动loop channel语义、压缩边界与04章存储表述，须作为独立共同change走根目录流程，且不根治append-only读取耦合）。（P2/P6）
- 不改input/messages游标为增量feed，不添加N3字节续读、不截断单条正文；公开合同保持固定分支/head/upper/位置（`openspec/specs/timeline-branches/spec.md:240`；`openspec/specs/session-service/spec.md:178`）。（P4/P6）
- 不建设独立working-state权威文件、第二执行账本、后台日志压缩/GC、全局附件去重、热备份协议、分布式lease或跨语言互开数据卷（`docs/design/runtime/04-storage.md:7`、`:9`、`:34`、`:118`、`:124`）。（P1/P2/P5）
- 不把listSessions的全部目录扫描顺便改成SQLite列表产品。它可另立投影任务；本次只改善单session冷加载，列表多session总成本另量（`typescript/src/server/agentServer.ts:569`；`docs/design/runtime/04-storage.md:92`）。（P2）
- N4 unfinishedCompactions/treeQuota先随真实入口测量；不因Grow有Goal/Workflow cut就为Solaris新增对应状态家族。N4目前仍为观察项（`docs/reviews/grow-full-cost-classes-solaris-audit-2026-11-14.md:30`）。（P2/P8）

## 15. 与现有G1–G8建议的独立对照及交付记录

| 原建议 | 本指南裁决 | 差异/理由 |
| --- | --- | --- |
| G1 持久索引/manifest | 等冷开E0触发；一旦做必须全身份与未决闭包，不只消息索引 | 沿用触发条件，但明确热路径乘性证据不能代替冷开实测。 |
| G2 转换发布 | 必须纳入第一版设计与最终验收 | 修正“node/branch/current一起写”的泛称：rewind不新增node，索引实际控制批及继承版本。依据`typescript/src/session/timeline.ts:465`。 |
| G3 历史body按需 | 机制采纳，单独共同合同裁决与三语验收 | **主要分歧**：延后坏body错误时机不能无条件归语言内T6；原基础打开完整性叙述明确存在，见§5/§10。 |
| G4 精确查+有限retained | 采纳，按实际恢复家族拆片 | 不把N2三个memo等同于完整恢复cut；不得在Session.restore仍遍历所有input时称冷开有界，依据`typescript/src/session/session.ts:648`。 |
| G5 字节续读 | 非本批，另行产品合同 | 条数页与传输字节是独立变量；不为性能偷偷截断合法正文。 |
| G6 迁移 | 采纳候选先行与直开降级 | 修正lease映射：卷锁必须先于卷内迁移；候选在session writer准入前完成，非绕过VolumeLock。依据`docs/design/runtime/04-storage.md:110`。 |
| G7 新对抗面 | 采纳ACK/转换/torn-tail/句柄等；不采纳全局结构损坏隔离的泛化 | 无关branch权限不阻塞B，不等于无关branch缺前驱可以忽略；保持§4.5全关系语义。 |
| G8 索引页定位 | 采纳，N2先行，可独立于磁盘 | 先消灭整Map/全消息再slice的算法；T6复用根与引用，不强绑成一次大移植。 |

本轮完成：按指定顺序阅读根原则、存储/分支完整设计与spec、事故/交接/两份Grow审计/研究全档；核对指定TS/Python/Rust源码、相关恢复调用方与既有测试；读取Grow两套归档change的proposal/design/verification/tasks及G-R paging-design。不存在于当前工作区的`typescript/docs/timeline-branches.md`链接未作为证据；根设计虽仍链接它（`docs/design/runtime/16-timeline-branches.md:202`），实际语言事实以已读的`typescript/src/storage/README.md:7`、`typescript/openspec/specs/native-runtime/spec.md:3`及源码为准。

本轮未运行基准、测试、部署或真实恢复，未取用ori5生产卷；所有既有性能数字明确归属仓库报告，所有预算明确为建议。本指南之外无文件写入，未做git操作。未来验收报告应逐项附：源码/产物身份、生成器与fixture摘要、原始阶段计数/时间、dense差分结果、故障点及进程退出证据、真实样本与受控样本的覆盖边界；在这些证据齐备前，不将本文规划记作T6交付。（P7/P8）
