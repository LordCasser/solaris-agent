# Grow 全量成本问题类与 Solaris 对照审计

审计日期：2026-11-14。依据：grow 仓库 `codex/resume-working-state` 工作区（HEAD `cc9ee17a1` + 未提交改动，`openspec/changes/resume-from-working-state/` 全套文档更新至 2026-11-14 00:36），对照本仓库 `typescript/src`（行号为当前 src）。Solaris 侧判定均以源码核实为准；归属沿用 2026-11-13 wedge 修复任务划分（T1 TS Journal 解析缓存与 `id→versions` 索引、T2 TS `capture()` loop 兄弟扫描索引化、T3 TS `listInputs` 固定捕获复用、T4 Python 镜像、T5 Rust 镜像、T6 持久化派生索引与前沿尾部重放）。

## 1. Grow 隔夜新证据（背景）

Tool lifecycle 反例已修复并有数字：492MB closed-Tool fixture 重复打开输入就绪 25,485→260ms、首屏 25,109→425ms、Ctrl+D 12,249→132ms；B 侧只折叠 3 条 retained 记录（1,044 字节）+ 673B 未发布尾部（hydrate 62ms）。后续 Request/记账 checkpoint 增量：closed Request/usage 事实 1→128 条时 resident domain 记录恒为 3 条，Surface 身份与 usage 台账与 dense replay 相同。方法论新警示：**fresh-executable control** 发现 macOS 首次启动 549MB 二进制要 6.7–7.3s、与历史无关——时延测量必须排除这类混淆因子；阶段归因（handler/read+decode/projection 分开计时）把 492MB 首开的 233–492ms 差距主要定位到 Shell load handler 与索引打开，而非投影。

## 2. 问题类清单与 Solaris 对照

| # | Grow 遇到的全量问题（证据） | Solaris 判定 | 位置与归属 |
| --- | --- | --- | --- |
| C1 | 冷开读完整 journal + 逐条校验 + 折叠全部事实（26s@418MB → 索引+cut+尾部重放后 ~200ms） | **存在** | `Journal.load` 全量重放；已定 T6 |
| C2 | 加载期读取/校验全部历史正文工件（采样体 340MB/6,857 文件） | **存在（新发现 N1）** | `storage/newresponse.ts:357`：冷开 `decodeResponses` 对每个 >8KB 响应同步 `readBody` 读 artifact 全文；见 §3 |
| C3 | 找一个对象扫全部记录（`prepare_user_skill_loads` 读每条 Timeline 记录找一条 input；旧页逐行走到组边界） | **存在（部分已列 T2/T3，新发现 N2 补充）** | `session/inputs.ts:143`（T2）；`session/history.ts:111` 每次读取重建 `checkedTimeline`、`:201` `conversationMessages` 全扫、`:249` `conversationKey` 线性 find——T1 落地后仍为每次调用 O(state)；见 §3 |
| C4 | 展示全量物化后切片（"slicing bounds only delivery, not journal scanning or peak memory"） | **存在** | `session/history.ts:179-196` `messages()` 全量物化后 slice；`core/surface/views.ts:297-313` 同形状。16.1 明文"公开分页直接在固定版本中定位区间，不先展开整个分支再 slice"——设计句未兑现（合同 MAY，不构成违约）；T3 范围 |
| C5 | 写路径克隆/扫描累计折叠（runtime/control 写克隆 lifecycle fold → 改为写时折叠当前 Turn） | **存在（低常数，观察项 N4）** | `session/summaryResume.ts:50`、`core/execution/compaction.ts:111` 每次提交/恢复 `unfinishedCompactions(records,…)` 全 records 扫描；T1 后重测定级 |
| C6 | 重连/观察者全量重放（leader reconnect per-subscriber full replay） | **缺席（设计良好）** | `session/watch.ts:523-531` notice 驱动 + lazy tool cursor，组内事件交付后即释放；无历史重放路径 |
| C7 | 就绪与展示耦合（ACP load 等最近页重放完才返回 → 就绪独立于最近页） | **不适用（由 T6 覆盖）** | 无 UI 线程；对应物是 `openSession`/`listSessions` 阻塞全量重放（C1） |
| C8 | 大响应传输切分（"still decodes the original canonical record before slicing its text"；oversized 行无法切分；transport-bounded continuation 仍开放） | **部分存在（N3）** | `messages()` 页按条数分页、无字节上界；单条大消息使页字节无界。Grow 的解法（按字节续读、原始记录定位后切文本）可作为后续参照；见 §3 |
| C9 | 索引/检查点作为第二状态的失效面（索引句柄在 torn-tail 修复/二次加载被重复打开；发布身份损坏→索引读报错；同长度改写拒绝；后台迁移在取 writer lease 前建索引） | **预防性采纳** | 已进 T6 对抗用例清单（2026-11-13）；补充 Grow 迁移顺序：先建索引后取 lease、发布时复查 journal+目录 |

## 3. 新发现明细（超出既有交接文本的部分）

**N1（影响 T6 设计，建议进 T6 验收）**：`newresponse.ts:347-363` 的 `decodeResponses` 在冷开重放中对每个带 `resultBody` 的 request 同步读取 artifact 正文（`readBody`）并做 `text===blocksText` 一致性校验。也就是说**冷开的"必需集"包含全部历史大响应正文**，与 Grow 修掉的"加载期校验全部采样体"同型。Grow 的答案：published 历史 body 移出 indexed 执行折叠——经索引 resume 不读它们，缺失只在 full load 时拒绝；执行必需的 prompt blob 保留同步校验。Solaris T6 若立项，需明确决定：持久化索引路径的冷开必需集是否包含历史响应正文（预判：不包含，正文按需读取、digest 即可过校验），否则索引收益会被 artifact I/O 吃掉。**该决定的语义影响（哪些校验推迟到消费时）应在 T6 change 里写清，不是实现细节。**

**N2（建议并入 T3 范围）**：`captureHistory`（`history.ts:111`）每次调用 `checkedTimeline(session.journal.records)`——重建整个 timeline 索引并跑全部关系校验（O(state) 每次读取，T1 的解析缓存不消除它）；`conversationMessages`（`:201`）每次读取遍历全部 records 收集消息再排序配对；`conversationKey`（`:249`）线性 find。T3 的现有文本只覆盖"入口 snapshot 记忆化 + prepareInput 记忆化"；建议明确加入：timeline 索引按 journal 版本记忆化（append 时增量维护或按 seq 失效）、会话消息集按 (conversation, untilCommit) 记忆化。

**N3（记录为 T3/T7 候选，非阻断）**：`messages()` 页无字节上界（`checkedQuery` 只校验条数 1–200）；对照 `read_tool_facts` 有 maxBytes≤64KiB + forceRefs 降级的设计，messages 页在单条大消息场景字节无界。Grow 的 transport-bounded continuation 仍开放，说明这不是容易的问题；先记录形状，不要求本轮解决。

**N4（观察项）**：`unfinishedCompactions` 每次 submit/恢复全 records 扫描（另有 treeQuota 同族）。T1 的 id 索引落地后常数下降，建议 T3 验收时用 B/2B 实测确认是否仍需独立任务。

## 4. 结论

- T1–T5 覆盖了 C3/C4/C5 的主要部分；**N2 是对 T3 范围的具体补充**（三处每次读取 O(state) 扫描）。
- T6 覆盖 C1/C7；**N1 是 T6 的关键设计决策点**（冷开必需集是否含历史正文）与验收增补（冷开 artifact 读取量有界）。
- C6 确认 Solaris 无此问题；C8/N3 记录为候选；C9 对抗用例已采纳并补迁移顺序。
- 方法论：Grow 的 fresh-executable control 与阶段归因应纳入 T3/T6 的时延验收（排除与历史无关的启动混淆、分开计时 handler/重放/投影）。

## 5. 实现方处置回执（2026-11-14）

- **N1**：接受为 T6 的输入决策项（"冷开必需集是否含历史正文"须写进 T6 change 文本，验收加"冷开 artifact 读取量有界"），不并入当前批次。实现方补充了独立佐证：`journal.ts:167` 的 `decodeResponses` 是解码期回调，其冷读实测在 20.8MB journal 上读取 554MB/568ms——冷读成本随全史正文增长，非随当前页。定性暂按单路证据处理（其评审配额限制，复杂架构需双路独立评审后才立项）。
- **N2**：接受，但 T3 写权明确排除了 `session/history.ts`（实现方在途改动），须**单列一项重新划写权**，不是并入 T3 文本。实现方补充实现约束：`messageViews` 现为全扫后切页，`conversationMessages` 记忆化键必须含 `(conversation, untilCommit, journal 版本)`，否则跨上界串页。
- **N3**：记录形状，非阻断。**N4**：观察项，用既有 B/2B 方法学重测定级，不单独造夹具。
- **方法论**：采纳；实现方确认其现有数字均为端到端、无分段计时，T3/T6 验收将要求 handler/重放/投影分别出数。
- **实现进度与未关闭阻断**：T1–T5 及若干伴生项（per-root 合并、ask 选区复用、内存按上界分组、Python/Rust 出生序缓存有界）已提交；一处分组回归在修。**未关闭阻断：持续新上界的页读是冷的（20 次均 560–643ms）**——即按 `untilSeq` 整键记忆化在有新提交推进上界时持续 miss、整页重物化。这正是 Grow 用"发布前沿 + 增量折叠/尾部重放"而非"按版本快照记忆化"解决的问题类：修法方向应是快照按前沿增量推进（应用 delta 批次而非重建），与 N2 单列项同属一个任务族，由实现方在其排期内处置。
- **合并任务判定（2026-11-14 最终）**：实现方接受诊断（其 `f2214d1` 按页上界分组的投影缓存即版本快照记忆化）并采纳"对既有快照 apply 新批次而非重建"的修法方向（不照搬 Grow 实现）；**"持续新上界的冷页读"与 N2 合并为一次写权重划的单列任务**（两者同触 `session/inputs.ts` 与 `session/history.ts` 读取路径，分开派发会互踩）。排期边界两条：① `history.ts` 的在途冻结来源改动收尾前不释放写权，合并任务不得并行改同一文件；② 一项正确性阻断（`groupsOf` 以 Map 身份+size 为键导致同尺寸换 id 静默少一条，属漏读而非报错）优先级高于性能族，合并任务排其后。

本文为调研结论；N1/N2 的最终归属与排期由实现 session 独立判定（回执已同步）。
