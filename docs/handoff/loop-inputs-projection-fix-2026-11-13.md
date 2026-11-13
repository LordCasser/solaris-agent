# 实现交接：journal 读路径成本与 session 规模解耦（loop 输入投影 wedge 修复）

交接日期：2026-11-13。调研方：本仓库另一架构 session（根因分析与三语言核实已完成）；实现方：当前演进 SDK 的实现 session，统一负责本交接全部编码任务。事故报告与生产证据见 [loop-inputs-projection-wedge-2026-11-13](../reviews/loop-inputs-projection-wedge-2026-11-13.md)。

## Architecture Brief

**事故**：下游 macro-observatory（ori5）loop 频道运行 8.5h 后，`listInputs` 单次调用恶化到 ≥47 分钟纯 CPU 同步计算，事件循环死亡 15+h 无自愈。报告的三层根因已由调研方逐条对照本仓库源码核实，全部成立：

| 层 | 位置（当前 src，非 dist） | 问题 |
| --- | --- | --- |
| 存储 | `typescript/src/storage/journal.ts:177-199` | `snapshot()`/`versions()` 每次调用从 seq=1 逐批 `JSON.parse`；批次不可变但无解析缓存、无 id 索引 |
| 投影 | `typescript/src/session/inputs.ts:143-149` | loop 分支 `capture()` 对每个 input 遍历全部 N 个兄弟 input 逐一 `versions()`，仅为求 nextBirth |
| 枚举 | `typescript/src/session/inputList.ts:22-57` | 入口全量 snapshot + 每页对 requestIds 切片逐项 `prepareInput`（每项又触发上两层） |

**设计定位**（`docs/design/runtime/16-timeline-branches.md` §16.1 + `openspec/specs/timeline-branches/spec.md` "索引读取等价于固定历史版本"）：共同合同把增量读取索引写成 **MAY**，语义要求是"索引结果与固定路径原始语义一致"。当前三语言用全量重放/全量物化满足等价场景。**本次修复不改任何公开行为、不改共同合同**——按 AGENTS.md 规则，各语言目录内 change 即可，但乘性结构三语言共有，需逐一修复：

- **TypeScript**（最差）：逐次重解析 + 兄弟扫描 + 每页重投影。
- **Python**（`storage/journal.py:211-235`）：已有 `_versions: id → [(seq, value_json)]` 索引，`versions()` 只解析该 id；但 `snapshot()` 每次调用重新物化全部状态（O(state)），且 `session/inputs.py:180-188` 的 loop 兄弟扫描同形。
- **Rust**（`storage/journal.rs:140-178`）：`batches` 已存解析结果，`snapshot()` 按批克隆；`versions()` 全批扫描；`session/inputs.rs:310-318` 的 loop 兄弟扫描同形。

**对报告第 7/8 节的裁决**（实现方按此执行，不照单全收）：

- 采纳：解析缓存/索引、兄弟扫描索引化、`prepareInput` 记忆化方向。
- **修正措辞**：`listInputs` 游标的**公开语义必须保持不变**（钉住 untilCommit 的固定页，翻页不跟随 current，这是 `timeline-branches@0.1.0` 合同）。改的是增量成本（同一 untilSeq 的物化复用），不是增量语义。报告中"游标语义改为增量"不采纳。
- 不采纳进本批：投影超时预算/yield（治不了复杂度，只推迟僵死；可作为后续可观测性改进单独立项）；scheduled-resume loop 语义（独立产品 change，见 Deferred）。
- limits 定位：成本护栏，不是正确性机制。下游回滚 limits 至 6/6 是应急手段；本修复落地后业务可恢复高 limits。

## Coder Task Spec

按可独立验收的行为拆分，一次派发一项。TS 先行（事故语言、回归样本在 TS），Python/Rust 随后。每项的语言内 change 记录、模块 README 同步、测试随该项交付；版本维持 `0.1.0` 不变（首次正式发布前不递增）。

### T1 · TypeScript：Journal 批次解析缓存与 id→versions 索引

- **Implementation Goal**：同一 journal 上反复调用 `snapshot()`/`versions()` 不再逐批重解析；`versions(id, {untilSeq})` 的成本正比于该 id 的版本数而非批次数。
- **Design Intent**：批次 append 后不可变（`journal.ts` 类注释已声明），这是缓存正确性的依据。`snapshot()`/`versions()` 是全部读路径（findInput/listInputs/facts/history/compaction 的 encodeResponses 回调）的物化底座，本项是 T2/T3 的前置。
- **Allowed Change Surface**：`typescript/src/storage/journal.ts` 及 `typescript/src/storage/` 模块内测试。不改公开签名、不改 session 层调用点。
- **Required Invariants**：
  1. **append 失效**：追加后索引/缓存必须反映新批次，读不到旧视图；
  2. **损坏不因缓存放过**：损坏 journal 打开仍报 `corrupt-session`；缓存命中不得跳过本应执行的校验（校验发生在 load/append 时，读取路径消费已验证数据——保持该分工）；
  3. **结果等价**：`snapshot()`/`versions()` 返回值与全量重放逐字节等价（含 `seqs` 过滤、`untilSeq` 上界语义）；
  4. 尾部修复路径（`repairTail`/`truncateTail`）与 faulted 状态语义不变；
  5. 返回的 Map/数组不被调用方共享可变实例——若做快照级 memoization，先审计全部内部调用点（含 `newresponse.ts` 的 snapshot 回调）确认无人原地修改返回值。
- **Verification Plan**（Tier 2，公共读路径底座）：单元测试覆盖三条等价不变量（append 后新旧视图、损坏样本、随机操作序列差分对比缓存路径 vs 临时重放路径）；入口 `cd typescript && PATH=/opt/homebrew/bin:$PATH npm test`。
- **实现自由度**：按 seq 缓存解析结果、维护 `id → [(seq, value)]` 索引、`batches` 字符串是否保留（若解析结果常驻，序列化字符串可能整体退役）均由实现者定；注意 22MB journal 下解析结果的常驻内存代价（当前生产 RSS 1.96GiB 是参照）。

### T2 · TypeScript：capture() loop 兄弟扫描改索引查找

- **Implementation Goal**：loop 频道投影一个 input 时，nextBirth 的计算成本正比于兄弟 input 数（O(1) 每 id），不再对每个兄弟做全量扫描。
- **Design Intent**：`inputs.ts:143-149` 只需要每个兄弟 input 的 birth commitSeq（其 `versions()[0]`）；T1 的索引已使 `versions()` 便宜，本项可仅消费索引（如暴露 birthSeq 之类的私有访问器，形态由实现者定，不得进公共 API）。
- **Allowed Change Surface**：`typescript/src/session/inputs.ts`（含 T1 提供的私有访问点）；对应测试。
- **Required Invariants**：`nextBirth` 语义不变（取 `> birth.commitSeq` 的最小兄弟出生 seq，含未收尾旧轮的处理与 Python 侧注释所述边界）；非 loop 分支路径不动；`corrupt-session` 判据不变。
- **Verification Plan**（Tier 2）：现有 `session_list_inputs` 等测试全绿；新增 loop 多轮 session 的 nextBirth 边界用例（兄弟未终态、纠偏轮）。

### T3 · TypeScript：listInputs 重复读取的物化复用

- **Implementation Goal**：同一 `(journal 版本, untilSeq)` 上的重复枚举（业务 2s 轮询在无新提交时）与翻页，不再重复物化/投影；单页 `listInputs` 成本与 journal 批次数 B、input 总数 N 解耦（按页大小有界）。
- **Design Intent**：入口的 `snapshot({untilSeq: physicalSeq})` 与每页 `prepareInput` 是轮询热点。T1/T2 落地后先实测剩余耦合再决定本项深度：最小形态是 `snapshot` 按 untilSeq 的 memoization（同一 untilSeq 视图不可变）；若逐项投影仍与 N 相关，再按 `(inputId, upper)` 记忆化 `prepareInput`（终态 input 视图不可变——报告第 8.2 条，方向正确）。**游标公开语义与错误码（invalid-cursor 等）一字不动**。
- **Allowed Change Surface**：`typescript/src/session/inputList.ts`、`typescript/src/session/inputs.ts`（prepareInput 缓存挂点）；对应测试。**不改 `session/history.ts` 与 `core/surface/views.ts`**——这两个文件有实现 session 自己的在途改动（见 Dependencies）。
- **Required Invariants**：授权回调（`checkMetadataRead`/`qualifyInputDelivery`/FactRead.authorize）每次调用仍必须真实执行，**不得随视图缓存**（授权是当前态检查，视图是历史态投影，两者生命周期不同）；游标校验、`corrupt-session`、503 语义不变。
- **Verification Plan**（Tier 2）：成本回归测试（见 Review Plan 的回归样本）+ 现有 inputList/input 测试全绿 + 授权回调每次执行的行为断言（可用计数 host 验证）。

### T4 · Python：journal snapshot 物化成本 + inputs 兄弟扫描

镜像 T1 的 snapshot 部分（`_versions` 索引已在，缺解析值缓存/快照复用：`storage/journal.py:222-235` 每次调用重建全 dict 并重解析 value_json）与 T2（`session/inputs.py:180-188` 兄弟扫描）。不变量与验证同 T1/T2，入口 `cd python && .venv/bin/python -m pytest -q tests`。

### T5 · Rust：versions 全批扫描 + inputs 兄弟扫描

`storage/journal.rs:164-178` 的 `versions()` 全批扫描改索引；`session/inputs.rs:310-318` 兄弟扫描同 T2。snapshot 的按批克隆是否需要记忆化视 T3 实测结论再定。入口 `cd rust && cargo test`（Rust 验证结束清理本项目 `target/`，保留锁文件）。

## Review Plan

- **等价性门禁**（三语言各自）：append 失效、损坏检测不因缓存放过、缓存路径 vs 全量重放差分等价。这三条来自并行 session 的评审建议，已并入各任务 Verification Plan，作为 review 时的核对清单。
- **成本回归样本**：合成 journal 按生产形状生成（B≈1351 批次、N≈26 inputs、含 artifact 分页读取记录），断言单页 `listInputs` 耗时与 B/N 不耦合（如 B 翻倍耗时近似不变，允许常数级浮动）。真实 22MB journal（`macro-hourly/f16b87f3-…`）在 ori5 容器 `/data/runtime/` 下，应急恢复后位于隔离目录 `/data/runtime-before-fix-20261113/`；如需本地跑真实样本，`docker cp` 取回放 gitignore 的 fixtures 目录，**不提交进仓库**。
- **里程碑集成**：T1–T3 完成后在真实入口做一次端到端验证——用复现脚本（报告第 6 节）确认修复前后的耗时曲线从 O(N²·B) 变为平坦；这是三任务合成后的验收，不要求每项单独跑。
- **并行协调**（实现 session 自己的在途改动，已与其对齐，2026-11-13 确认接手）：对方已改 `session/history.ts`（授权来源解析冻结）、`core/surface/views.ts`（`messageViews` 改为先扫完整快照再按游标切页，工具回执 callId 从更早 assistant 声明派生）、`session/session.ts`、`session/watch.ts`，并新增 facts 侧 not-executed 投影（Python `session/facts.py`、Rust `core/surface/facts.rs`）——后者与本次 wedge 同类乘性结构（每次读扫描同 turn 全部声明），**归对方所有**；review 本批时顺带核验其读取成本已与声明数解耦，不越界改写。T3 若需复用投影辅助函数，以当前 `messageViews` 签名为准（全扫后切页形状），不按旧形状假设。T1 动手时间以对方在途审查周期收尾为界（其本轮未触碰 `storage/journal.*`、`session/inputs.*`、`session/inputList.*`，文件层面无冲突）。
- **相邻既有差距备忘**（与本批无关，不在 T1–T5 内）：TS 的 `rawArguments` 存在两份持久（running 记录完整原文 + 成功终态 `argumentsRef` 标记），属"参数单份持久"账的未竟项，由实现 session 另行跟进。
- **文档同步**：各语言 `openspec/changes/` 记录 change；`typescript/src/storage/`、`src/session/` 模块 README 的文件说明如有职责变化同步更新；根层仅在实现偏离本交接时才回来找调研方修订（合同无变化，预期不动根 spec/README）。

## Deferred Concerns（本轮不做，定位清楚）

- **scheduled-resume loop 语义**（报告 7.2/8.5）：轮次复用同一 conversation 的定时续跑。这是共同合同级产品 change（动 loop channel 语义、压缩边界与 04 章存储表述），需单独立项走根目录 change 流程。注意它不治本 wedge：04 章下 journal 仍 append-only 无界，读取成本解耦才是根因修复。上游倾向认可该方向，但未承诺排期。
- **投影超时预算/yield**：可观测性改进（把无声 wedge 变成显式读失败/告警），不改变复杂度；待本批落地后评估是否值得。
- **下游 example 消费方式**：`macro-observatory/src/macro/service.ts` 的 2s 全量枚举改 watch/change-feed 是下游优化，归业务方；SDK 修复后该轮询模式应可容忍。

## 后续提案（2026-11-13 调研方追加；判定状态已回写）

依据 [Grow resume-from-working-state 研究](../research/grow/resume-working-state.md)（固定 `cc9ee17a1`；其查询索引化完成后，执行依赖型历史事实在 418MB 下冷开仍 26s，补磁盘索引+尾部重放后降到 ~200ms——证明 T1–T5 只覆盖热路径，冷开是另一半）。实现方已独立判定（2026-11-13，经一轮前提纠正）：

- **P2 → 有条件采纳，立即生效于在跑的 T1**：索引键用 `commitSeq` 等持久可表达的标识，不依赖运行时对象身份；不预建序列化代码或新文件格式（未使用的持久化能力是投机）。
- **P1（T6）→ 搁置，触发条件明确**：T1–T5 落地后实测——若单页 `listInputs` 成本已与 B、N 解耦，不引入旁路持久状态；若仍有非 B/N 因子的超线性源（如 FactRead/授权路径），以此为触发条件开做 T6。**路径归属已纠正并经双方确认**：journal 旁派生索引属语言内 change（AGENTS.md"只改变语言内部结构"、04 章"目录/文件名/记录键/索引由语言层说明"、timeline-branches@0.1.0 MAY 条款预先授权），走根 change 反而会错误触发三语言同步验收义务。届时验收必须含"索引与 journal 不一致按损坏处理、可从 journal 重建"。
- **P3 → 采纳，增补**：A/B 用同一份合成 journal 的 B 与 2B 两规模，断言"解耦"而非"更快"。
- **P4 → 搁置为独立候选**：`listSessions` 投影化与本次 wedge 无因果，值得另行取证，不进 T1–T5。
- **P5 → 采纳**：复杂度界落各语言 change 或 `storage`/`session` 模块 README 读取成本段，不写进根 spec。

**随移交的开放调研项（归实现方独立研判）**：Grow 研究固定版本 `cc9ee17a1` 上，closed Turn 内 `Tool::Started/Completed` lifecycle 事实的冷开反例（418MB 重复打开 26.1s）仍开放——两个反例的区分与原文见研究文档 §3。若 Grow 后续版本修复（机制预计为 executable working-state checkpoint / 有界 retained 状态），实现方在 T6 触发评估时自行 pin 新版本提取修复机制作参照；该机制对 Solaris 映射的预判（持久化派生索引优于第二份持久现场状态）记录在研究文档 §6，可被新证据推翻。

## Escalation Conditions

- 实现中发现等价不变量与现有行为冲突（例如某内部调用点确实原地修改 snapshot 返回值）：停下修订该调用点归属，属实现内决策；若需要改公共 API 才能解决，回到调研方修订合同。
- T3 实测发现 T1+T2 后仍有非 B/N 因子的耦合源（如 FactRead/授权路径自身超线性）：带证据回来，由调研方定位归属后再派后续任务。

## 实现进度（2026-11-13，实现 session 回写）

| 任务 | 状态 | 提交 | 关键数据 |
| --- | --- | --- | --- |
| T1 TS journal 解析缓存 + `id→versions` 索引 | **已交付** | `126ecc2` | `versions` 从 ~6.6ms → **~10µs（650×）**;22MB/1351 批的常驻索引 **30–70MB**(事故时 1.96GiB 是反复全量 parse 的垃圾);三条等价不变量 **1472 次差分比对全相等**;全量 2458 passed |
| T2 TS `capture()` 兄弟扫描 | 在跑 | — | T1 给的残留点:`versions(id)[0].commitSeq` 已是 O(版本数)但会克隆 value;需私有不拷贝的 seq 访问器 |
| T3 TS `listInputs` 物化复用 | 待 | — | T1 给的残留点:同 `untilSeq` 的 `snapshot()` 仍克隆整份投影(~10ms);不能直接交缓存 Map(会破坏「返回值互不别名」的既有测试) |
| T4 Python | 待 | — | |
| T5 Rust | 待 | — | |

**T1 的设计选择**（供后续里程碑判断）：`batches: Change[][]` 按 seq 存已解析变更；`versionsById: Map<id, {commitSeq, value}[]>` 按 commitSeq 升序；**批次 JSON 字符串不再保留**（解析结果已常驻，再留字符串是第二份正文）；读取经 `util/json.clone` 交出新实例，**没有**把 `snapshot()` 的 Map 做成 memo（`journal-snapshot`/`journal-versions` 测试会原地修改返回值）。

**P2 复核（调研方提案）**：T1 的索引键是 `seq`（持久可表达），未引入运行时对象身份作键，也未预建序列化代码或新文件格式——符合 P2 收窄要求。

## T1 架构评审（sol，2026-11-13）与据此的修订

**结论：T1 可保留为 T2/T3 的底座，无需回退。** 但它解决的是「重复解析」与「按 id 查找」，**没有**解决全量快照、无界历史驻留与所有投影扫描。

### 需要纠正的措辞（已采纳）

- **「批次字符串不保留」接受**，且题述的三项损失不成立：旧 `batches` 存的**从来不是磁盘原文**（冷重放 `hydrate()` 后 `JSON.stringify` 逻辑批次；live append 存的也是逻辑批次），所以冷重放能力仍在、字节级对照能力原本就不由它提供、也没有原文消费者。
- **「解析一次」需收紧**：它只指不再逐批重解析历史。返回对象时的 `clone` **仍执行 `JSON.stringify/JSON.parse`**，不能宣称读路径完全没有 JSON 解析。
- **`snapshot()` 成本不止 10ms**：其循环仍从 `seq=1` 走到上界；历史持续覆盖同一 id 时成本仍增长。
- **外部一致性**：不会持续检测磁盘与内存是否一致，`append` 也不重验旧文件。实测——把值同长度改写，当前句柄仍返回旧值、后续 append 成功、重开才看到新值；清空日志后当前句柄仍返回旧记录。**load 校验磁盘、append 校验待提交批次、热读消费已发布值**这个分工在单 owner 边界内足够，但**不构成外部改写检测保证**。旧字符串缓存同样没有该保证，T1 未引入退化。

### 已知上界（不接受据此宣称极长会话可持续）

- 100× / 2.2GB journal 的索引可能到 **3–7GB**（机械外推，非实测）。
- 没有总量限制、历史淘汰、磁盘索引或有界解码缓存；1MiB 是单行限制，不限制会话总量。
- 冷开的 `load/replay` 整文件读 Buffer 再整段解码 + split，运行时的字符串上限是 **536,870,888 个 UTF-16 单元**——合法大文件可能在该边界失败被归为 `corrupt-session`，而非有界降级。
- 若要支持 GB 级 journal，需要另外解决流式冷重放、历史定位与有界驻留；恢复字符串或调大堆做不到。

### T2 约束（已回传给在跑的任务）

- 只要 `firstCommitSeq(id, {untilSeq}): number | undefined` 这类**仅返回标量**的通用内部查询；不暴露内部 version 数组或 value 访问器。
- journal 提供通用首次提交序号查询（不认识 `input:`/round/workflow）；**session 维护 input 出生顺序及 successor 查询**；`capture()` 不自行遍历全部兄弟。
- **成本纠正**：当前循环遍历 `physical.keys()` 含**所有记录**。仅把 `versions()[0]` 换成标量访问器，仍留下「每个 input 扫描全部物理记录」的成本。作为中间补丁可接受，**不得标为最终解耦**。
- 语义约束见任务书；验收要加**确定性工作量断言**（不触达无关历史），而不是「零 JSON.parse」。

### T3 完成条件（据此重写，原「snapshot memo 后再克隆」不充分）

- **以投影复用为主**，底层 `snapshot` memo 只能是辅助手段。
- `(inputId, upper)` **不能**直接作为整份 `PreparedInput` 的缓存键：同一 `upper` 的旧页会在本地 driver 停止后由 `working` 变 `blocked`（`test/session-list-inputs.test.ts:146` 有显式测试）。**缓存固定 capture，再用本次 runtime 派生交付视图。**
- 每页仍按原顺序执行**当前**授权、owner/lifecycle 检查；可以复用来源定位与已验证结构，**不能缓存 grant**，不能把当前 `FactRead` 当永久授权结果保存。
- 缓存按 Journal 实例隔离，准确区分固定选区（`untilSeq` 相同但 `seqs` 不同不能混用；不能只按可变 Set 的对象身份识别）。
- 缓存必须有**容量边界**；淘汰只能增加重算，不能改变结果。
- **交接材料未覆盖的耦合源**（需一并评估）：`FactRead.historyMessages/checkPair`（每次材料资格检查仍扫物理记录）、`requestIds` 全量构造、`checkedTimeline` 全扫、`drivingRuntime` 对 submissions 的枚举。若现有允许改动面覆盖不了，需明确增加一个窄依赖任务——但**这份证据不足以要求引入持久 sidecar**。

### B/2B 验收（最小充分集合，五项）

1. **正交扩大规模**：B 与 2B 用同一生成器与公共前缀，**分别查询各自末端上界**；还可另设 N vs 2N 与新增无关 record id，以杀死全 Map 扫描。两边查同一旧上界会漏掉问题。
2. **确定性工作量断言**：`versions(target)` 不访问无关批次或其他 id 版本；nextBirth 不逐项复制兄弟正文；热读与续页不重新遍历全部 journal、不构建完整 `requestIds`、不复制全量物理快照；材料定位不随无关历史增长。
3. **分别验收冷建、热读、续页、追加**：首次建索成本单独记录；同版本重复读取与后续页必须复用；追加少量无关变更后旧 cursor 内容不变、新查询看到新上界。
4. **缓存命中仍满足行为不变量**：返回值深层修改隔离、同 upper 的 runtime 变化、授权 true→false/unknown、回调中 append/rewind/close、页外材料撤权不影响本页、冷开与损坏拒绝。
5. **时间与内存作补充证据**：固定机器、预热、重复，报 median/p95 并设噪声余量阈值；重复读取/不同上界/淘汰循环后缓存容量受配置边界约束。

「按页有界」的必要变量：本页输出字节与实际授权依赖闭包变大时工作可以增加；**无关 B、N、记录数增长不应让同一页重复做全局工作**。
