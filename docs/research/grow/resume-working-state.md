# Grow 的 resume-from-working-state：现场与历史分离的落地研究

核实时间：2026-11-13。固定版本：grow 仓库 `codex/resume-working-state` 分支 `cc9ee17a1`（v2.6.12）；核心提交 `205f3ea91` "Preserve active turns and index session history during writes"（merge-base 为 v2.6.9 `509c6d0ab`）；后续修复 `bb5aeb8fb`（v2.6.11）。设计文档为仓库内 `openspec/changes/resume-from-working-state/`（proposal/design/paging-design/verification/tasks）。本文只记录该分支事实与对 Solaris 的映射建议，不把建议当作已采用方案。

设计师原则（原话）：

> 理论上退出时对于在当前可用组装上下文之外的，都应该是已经落盘的状态，而不是根据历史整体长度而拉长的一个情况。退出时需要保存的是现场，而"历史"应该是天然已经落盘的。resume 时也应该是这个哲学理念，恢复完整需要的现场，而"历史"仍然按需读取，用户面需要看到的历史，可以从后往前加载，异步在后台进行。

## 1. Grow 近期版本发现的问题

该 change 的动机全部是"历史长度出现在不该出现的关键路径上"，verification.md 给了实测：

| 问题 | 证据（修复前 → 后） |
| --- | --- |
| 确认退出（挂起回执）仍折叠/复制已关闭历史来判定挂起状态 | 固定工作集、只增历史：Ctrl+D 退出 1,995ms@34MB、基线每次还要重试 2–4 次启动门禁 → 修复后恒定 ~220ms |
| 冷 resume 读完整 journal、逐条校验、折叠全部 domain 事实 | 409MB 纯 diagnostic journal：解码 25.0s；413MB presentation：首屏 20.4s |
| 加载时校验全部历史采样证据（工件目录 6,857 文件 / 340MB） | 计入冷加载；列为待改为按需校验的 open item |
| 运行时/控制写路径克隆累计 lifecycle 折叠 | 写时成本随历史增长；改为写时折叠当前 Turn |
| 子女对账为拿 child 事实重新折叠父 journal | 改为复用已验证 actor 的索引 lifecycle 事实 |
| ACP load 等待最近页重放完才返回成功 | 改为 load 结果附带独立最近页 + 续读 token |
| 无 checkpoint 的单体 journal 无法有界证明旧记录不含未决义务 | 直开路径实测 ~26s，作为迁移问题单独保留 |

## 2. 修复架构（分片递进，各片独立实测）

1. **常驻挂起路径**：挂起判定只读当前 Turn 与未决交互证据，按精确 call ID 查先前派发；child 挂起查常驻 root owner；open-Hook 索引；不再克隆累计折叠。当前 Turn 进度改为随提交折叠。
2. **presentation 磁盘索引**：不可变 generation 文件存物理记录引用 + 排序的 notice 身份表；manifest 绑定 session 身份、源 inode、已验证物理前沿与索引文件身份；新 journal 数据满 1 MiB 才推进 manifest；冷读只从已发布前沿重放尾部。结果（413MB）：首屏 20,364→294ms、输入 20,790→321ms、退出 269→122ms、旧页 881ms。首次打开（无索引迁移）仍 ~25s。
3. **稀疏 domain 恢复**：diagnostic 观察移出常驻 Timeline，原 domain/物理坐标留在索引；冷加载只折叠 retained 记录 + 校验未发布尾部。409MB：首屏 24,852→186ms。
4. **写时发布**：普通追加即推进索引（不再要求打开/优雅关闭）。409MB 首次 resume：25,355→462ms 首屏。
5. **历史分页**：最近页与更早页独立；更早页走被动 cursor 路由，在 blocking worker 上校验固定 cut；页投影只读索引范围 + 其已验证依赖，不再"全量读取后切片"；显示位置 ≠ live 投递游标，旧页不回退 `last_seen_event_id`、不更新控制权。原生终端 scrollback append-only，无法 prepend，因此用逻辑顺序独立的虚拟历史模型承载旧页。

## 3. 仍未完成的（对 Solaris 最重要的警示）

该 change 过程中出现过**两个**"domain 反例"，勿混淆：

- **已修复（含 2026-11-14 00:36 隔夜数据）**：closed **diagnostic 观察类**——稀疏 domain 恢复（409MB 24,852→186ms）；closed **Turn 内 Tool lifecycle 事实**——机制为**发布 Tool cut**（开放工具 start 引用常驻恢复、closed 身份经 canonical journal 身份索引精确查找、Timeline 折叠只留 `open_tools`，新构造器 `from_indexed_prefix_with_tools`；过程中暴露并修复"torn-tail 修复/二次加载时索引句柄被重复打开"），落地后 492MB 重复打开输入就绪 25,485→260ms、Ctrl+D 12,249→132ms，B 侧仅折叠 3 条 retained 记录（1,044B）+ 673B 尾部（hydrate 62ms）；后续 Request/记账 checkpoint：closed Request/usage 1→128 条时 resident 恒 3 条、与 dense replay 身份一致，且历史 provider body 移出 indexed 折叠（经索引 resume 不读，缺失仅 full load 拒绝）。**仍未开放**：Hook/Input/child lifecycle 冷路径折叠、response ordering 留在 retained 投影、transport-bounded response continuation、通用 executable checkpoint 序列化、旧 session 独立迁移、就绪独立于最近页（仅 fullscreen 快路径实现）。对 Solaris 的逐类对照见 [全量成本问题类审计](../../reviews/grow-full-cost-classes-solaris-audit-2026-11-14.md)。

（若后续版本补上 executable working-state checkpoint，本节应随固定版本重新钉定更新；该修复机制本身即"有界 retained 状态 + 精确查找"，不影响下文对 Solaris 的映射结论。）

对 Solaris 的警示（被本次修复反向加强）：**查询索引化治不了"冷开重建索引/折叠本身 O(S)"**——执行依赖型历史事实（Solaris 的 `input:`/`call:`/`workflow` 记录全是这一类）的冷开成本要到"持久化索引 + 按家族的开放集引用 + 有界常驻折叠"那一层才解耦。Grow 修这个反例选择的不是第二份持久状态文件，而是**扩展已有持久索引承载 per-family cut**。

## 4. 可迁移的对抗性约束（design.md 提炼）

1. 索引/checkpoint 可从 journal 重建，journal 始终是权威；索引失配返回 stale/不可用，**绝不返回空或部分权威**。
2. manifest 绑定 session 身份 + inode + 物理前沿 + 索引身份；lost-ACK 按精确字节判定身份；torn tail 不得替代完整记录。
3. 索引行只存引用与 digest，不拥有正文副本。
4. 等价校验 = 与 dense replay 对比（恢复的 Surface/请求/义务/下一身份逐项相等），不是"变快了"。
5. 无索引旧数据的迁移与正常路径分开测量。
6. 冷写入准入遇到"同长度但时间戳不符"的 journal 不能当作纯追加，回到全量校验。

## 5. Solaris 现状对照

| Grow 的目标 | Solaris 现状（0.1.0，本仓库 src 核实） |
| --- | --- |
| 历史天然落盘 | ✅ 已满足：Journal 每批次 append+fsync，append-only |
| 读取按 id/区间定位，不随历史重放 | ❌→修复中：T1–T5（解析缓存 + id 索引 + 物化复用）是**内存内**等价物；进程重启后索引随冷开重建 |
| 冷开只 hydrate 现场 + 重放尾部 | ❌ `Journal` 构造函数全量重放 + 全量关系校验（`storage/journal.ts` load）；`openSession` 逐 session 重放；`listSessions` 复用 `viewProjection()` 同样要求 session 已打开（`session.ts:921`）；04 章预留的 SQLite 列表投影未实现（SQLite 仅用于卷锁 `storage/lock.ts`） |
| 展示最近页独立于旧历史 | ❌ `messages()` 每页全量物化（T3 范围）；watch/SSE 增量 ✅ |
| 退出只存现场 | 不适用：Solaris 是服务端长驻进程，没有 Grow 的 Ctrl+D 交互退出路径；统一问题就是冷开成本 |

关键差异：Grow 是本地交互进程（退出/恢复是用户可感路径），Solaris 是服务端进程（冷开 = 重启恢复 + `listSessions`/`openSession`）。因此 Solaris **不需要**第二份持久"现场"状态——恢复合同本来就从 journal 单源重建，这是正确性优势；Solaris 缺的是 Grow 已走通的另一半：**持久化派生索引 + 前沿尾部重放**，即 16.1 已规划、合同 MAY 已覆盖、但三语言都没落地的物理层。

## 6. 整体优化分层建议

**第一层（已交接，进行中）**：T1–T5 内存索引化。对应 Grow 的常驻查询改造，解决热路径枚举 wedge。验收用 Grow 的方法论：固定工作集、变历史长度（B、N 独立增长）、交替顺序、端点定义到 API 返回而非 UI。

**第二层（建议立项 T6，三语言）**：Journal 持久化派生索引。

> 2026-11-13 晚间补充：Grow 修复 Tool lifecycle 反例的落地形态为本节提供了直接参照——**扩展持久索引承载 per-family cut**（开放集引用常驻、closed 身份按精确查找解析、折叠只保留 open 家族），而非新建第二份持久状态；并把"恢复工作量有确定上界（解码事实数与字节数）"写进验收，把"索引句柄在 torn-tail 修复/二次加载中不被重复打开"暴露为必须覆盖的对抗用例。T6 若立项，设计形状与对抗用例清单应吸收这两点。

- 内容：journal 旁存不可变索引（record 物理引用 + `id→[(seq, 位置)]` 身份表）+ manifest（绑定 session、物理前沿、索引身份）；打开时 hydrate 索引、只重放未发布尾部；追加满阈值（可取 1 MiB 或按批次数）推进 manifest。
- 不变量：索引可删可重建，journal 是唯一权威；失配/损坏回退全量重放（对 Solaris 即现有路径），不返回部分状态；关系校验语义与全量重放等价（04 章 §4.5 的逐 session 校验不得因 hydrate 跳过——这是与 Grow "index mismatch → stale, never partial authority" 同一条）。
- 收益判据（可证伪）：冷开 `openSession` 时间与 journal 总长解耦，正比于尾部 + 索引 hydrate；22MB 真实 journal 回归样本上冷开从秒级降到十毫秒级。
- 定位：语言内 change（合同 MAY 已覆盖），16.1 的"整体提交与启动优化另列债务"就是这项；本仓库 AGENTS.md 的 04 章 SQLite 投影预留同一方向。
- Grow 反例的直接教训：T6 若只索引"展示型"记录而不索引 `input:`/`call:`/`workflow` 等执行依赖事实，冷开仍会 O(S)——Solaris 的记录几乎全部参与恢复校验，因此**索引必须覆盖全部变更身份**，这点比 Grow 更简单（Solaris 单一 JSONL、无 presentation/domain 双流）。

**第三层（按需再立项）**：

- `listSessions` 的 SQLite/索引投影（04 章已预留）：列出不开卷，`openSession` 才重放/ hydrate。下游 example 的启动导入（逐 session `syncSession` 全枚举）在 T6 前是已知放大器，已记录在 wedge 报告与交接文档。
- `messages()` 首页独立于旧历史（展示分页与执行解耦）：T3 后实测再定；注意实现 session 在途的 `messageViews` 是"全扫后切页"形状，T6 落地前该页成本仍随快照规模走。
- 采样/工件校验按需化：Solaris 的 artifact 校验已是读取时进行（04 章"仅查询不依赖其正文的统计不加载附件"），无 Grow 的加载期全量校验问题，确认无需动作。

**不建议采纳**：为 Solaris 引入独立的"working-state checkpoint 文件"。Grow 做它是为了交互进程的退出确认；Solaris 的冷开收益由 T6 全覆盖，且避免第二份持久状态破坏 04 章"索引丢失不能丢失工作"的单一事实源。Grow 自己也保留了"checkpoint 可从 journal 重建"约束，说明两边哲学同源：**持久化的只能是派生物，权威只能是日志**。

## 7. 与本次 wedge 的关系

T1–T5 解决的是"运行中读取不随历史重放"；T6 解决的是"重启/列举不随历史重放"。二者合起来才是设计师原则在服务端形态的完整对应：现场（索引 + 尾部）常驻且恢复有界，历史（journal 全文）天然落盘、按需读取。业务侧"每 2 秒枚举"在 T1–T5 后可容忍，在 T6 后连重启风暴也免疫。
