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
  - 2026-11-13 晚间更新：Grow 已在未提交工作区落地 Tool lifecycle 反例修复——**扩展既有持久索引承载 per-family cut**（开放集引用常驻、closed 身份精确查找、折叠只留 open 家族），未建第二份持久状态；为 T6 形状提供实现先例。实现方已采纳其暴露的对抗用例（torn-tail 修复/二次加载时索引句柄重复打开、恢复工作量确定上界断言、生产写入形状 fixture 计时首个新提交操作、manifest 替换两侧崩溃）为 T6 触发后的验收清单；P2 复核加项：T1 索引形状（`batches` + `versionsById`，键可持久表达）兼容，但"开放集"跨 id 聚合视图届时需单独设计。详见[研究文档](../research/grow/resume-working-state.md) §3/§6。进度：T1（126ecc2）、T2（ce5af51）已交付，T3–T5 在跑，T6 维持搁置。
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

## T1–T5 架构评审（sol，2026-11-13）

**可签**：T1–T5 的核心实现、T3 的运行态正确性可保留。T3 的两份视图设计**满足**上一轮约束（runtime 对 `inputView` 的依赖只有「canonical driver 是否属 `drivingInputs`」一个布尔条件，预计算 resting/driven 后按本次 runtime 选择等价）。

**不能签**：「T3 所有页均已与无关历史解耦」与「本事故已最终关闭」。

### 必须修正的表述：「热读工作量全 0」只是 Journal 计数口径

`deliverProjection` 执行 `clone(useDriven ? stored.driven : stored.resting)`，而 `clone` 是 `JSON.parse(JSON.stringify(value))`。Journal 的 `traced.clones` **只在自身 `snapshot/versions` 内递增**，不覆盖这次复制。

实测（预热后真实 `session.listInputs`）：

| 热页返回项数 | Journal `batches/clones/versions/births` | 实际交付 `JSON.parse` |
| --- | --- | --- |
| 1 | 全 0 | **1** |
| 26 | 全 0 | **26** |

且现有 B/2B、N/2N、+无关 id 的平坦性测试**全部用 `limit: 1`**，且主要是**无材料** input。0.003–0.005ms 可信，但不能外推为生产全页、有材料读取的耗时。

**应改为**：缓存命中的固定投影不再触发 **Journal 批次扫描、版本读取与快照复制**；每个返回项**仍深复制交付视图**，材料仍执行本次资格检查。

### 材料路径残留：远大于「扫 message key」

`FactRead.historyMessages`（`factRead.ts:200`）实际执行：遍历整个物理 Map → 遍历所选 snapshot Map → 解析消息并排序 → **对所选消息与物理消息分别 `serialize` 比较正文** → `checkPair` 再遍历。每个 producer 一次；`qualifyInputDelivery` 两轮授权重复执行；`done` 只在单轮内去重。

成本：`O(C·K + Σ Cᵣ·K_snapshotᵣ + Σ Cᵣ·Mᵣ log Mᵣ + Σ Cᵣ·Lᵣ)`（C=本页 producer 数、K=物理记录数、Mᵣ/Lᵣ=conversation r 的消息数与字节）。

真实 `FactRead` 双轮授权实测（26 conversations、每条工具回执 7000 字节；**隔离样本，非生产重放**）：

| 每 conversation producer 数 | 总 producer | 记录集合序列化体积 | 双轮授权 median |
| --- | --- | --- | --- |
| 5 | 130 | ~19.2MB | **14.6ms** |
| 20 | 520 | ~22.2MB | **227.7ms** |
| 40 | 1040 | ~26.1MB | **895.8ms** |

520 producers ≈ **396 万次 Map entry 遍历、305MB 序列化**；1040 ≈ **1286 万次、1.22GB**。

**结论**：原 N² 次全 journal 重解析乘积累已拆掉（收益真实）；但若生产有数百个材料 producer，**百毫秒级残留完全可能**，千级进入秒级。若每轮调用量固定，`C·K` 项仍可能近似按 t² 增长。**不能承诺不会再次积累成事件循环饥饿**——但也没有证据说会在原来 8.5 小时复现。

### 三语一致性：发布与历史语义一致，成本形态不同

一致的：成功 append 后发布索引；拒写/faulted 不发布；完整行与连续 seq 校验；有效整数上界包含；seq 选区与上界取交集；**三语都没有外部改写检测保证**；三语都仍保留完整逻辑历史、仍需整文件读取与冷重放。

**字符串退役三语都做了**（TS 逻辑批次字符串、Python `value_json`、Rust 本就存解析值），不存在只有 TS 去掉的分叉。

**成本差异（须保留）**：
- **三语出生序缓存都没有容量限制**（WeakMap/WeakKeyDictionary 只控 Journal 生命周期，不控活 Journal 内的上界条目数）→ O(Σ各已缓存上界的 input 数)。
- **Rust 命中缓存仍复制整条 `Vec<u64>`**（`journal.rs:249` `cached_seqs`）→ successor 查询还有 O(N) 标量复制；TS/Python 复用数组/tuple 后二分。
- **Python/Rust 没有 T3 同级的分页投影复用**，不能把 TS 的热页收益称为三语共同收益。

### T6 触发裁决：条件已满足，解除搁置；但「必须落盘」不是既定答案

材料路径的 `C·K`、`Cᵣ·Mᵣ`、`Cᵣ·Lᵣ` 已存在，**不能继续以「尚未发现额外超线性源」维持搁置**。

建议：**解除 T6 的条件性搁置，启动派生索引设计与验收**；但**先做内存方案**——按固定路径/conversation 复用已验证的消息与 call 配对定位，同时每次重新执行当前授权。给热路径套磁盘索引**本身不会消除**每 producer 重复扫描同一 conversation 的算法。

持久化应由更具体证据触发：支持规模下冷恢复超出明确预算，或有界内存淘汰后历史定位/重建仍反复突破读取预算。

### 必须在 1.0 前收掉

1. 材料读取中的 **producer × 全表/消息正文** 重复工作，及对应的有材料成本回归。
2. 三语出生序缓存的无界上界条目；Rust 命中时的整向量复制。
3. **内存边界准确性**：256 限制的是 projection **条目数**，不保证最多 256 份记录表——每个条目还可持有 producer 的额外 snapshot，8 项 snapshot LRU 无法约束仍被引用的表；也**没有字节预算**。
4. **新提交后的成本**：新 upper 会让本页全部失配，旧终态项也会重建；无新提交的热读成绩覆盖不到持续写入状态。
5. **大会话支持边界**：流式冷重放、有界驻留或明确可执行的会话容量限制，至少形成完整方案。
6. **生产形状验收**：含真实材料与 artifact 分页 lineage 的 1351 批/26 input 样本，覆盖冷读、热读、新 upper、旧 cursor、淘汰与事件循环延迟。

### 正确性评审（grok，2026-11-13）：读路径正确性可签

**能区分修复前后的探针**（关键——同一断言在修复前会失败）：

| 断言 | 修复后 | 修复前 |
| --- | --- | --- |
| TS `versions('target')` 再解析 `{"version":1…}` 批行 | **0** | **22** |
| TS 第二次 `listInputs` 的 `trace.batches` | **0**（clones/versions/births 也 0） | **6** |
| Python `versions` + `snapshot(until=20)` 的 `json.loads` | **0** | **22** |
| Rust `versions('target')` 访问的批次数 | **0**（槽 2、克隆 2） | **66** |

**五问结论**：
1. **T3 缓存键通过**：同 `untilSeq` 上 driver `settling` 真→假→真，交付依次 `working`→`blocked`→`working`，`historyHead`/`commitSeq` 不变，热读 `batches/clones/versions` 全 0；选区 `Set([3,1,2])` 与 `Set([2,3,1])` 命中同一张 Map，`{1,2}` 与 `{1,3}` 不串缓存；256/8/32 淘汰后原 cursor 尾页、`fixedPrefix`、三条选区与 `admittedRequestIds` **与淘汰前逐字节相同**。
2. **授权通过**：热读 `batches=0` 时宿主回调每次仍发生（`true` 时 `checkMetadataRead` 2 次、`qualifyInputDelivery` 1 次、`FactRead.authorize` 2 次）；`false`→`forbidden` 短路、`null`→`authorization-unavailable`；`'yes'`/`1`/`undefined`/`{allow:true}` 都是 `authorization-unavailable`。**没有记住 grant**。
3. **复制粒度**：「clones 全 0」指**不再从 journal 克隆**，不是零复制——TS 交付视图本身仍 `JSON.parse`。
4. **append/repair/faulted 通过**：旧上界看不见新批次；缺换行尾行补换行后序号加一；无换行残尾被截断而非 `corrupt-session`；两换行之间的坏行 `corrupt-session` 且文件字节不变；写失败后已发布事实继续可读。
5. **三语出生边界语义一致**（r1 `working`/`round-1`、c2 `blocked`/`after-sibling-terminal`、c3 `cancelled`/`born-together`、c4 `blocked`/`correction`）；差异只在「没有下一出生」的表示（TS 用不可截住的上界，Python/Rust 用 `None`），以及成本形态。

**两处实现约定（探针确认存在，但现有调用未踩破）**：
- `snapshotAt` 命中时返回**同一张 Map**——值在建缓存时已隔离，`src/session` 里无人再 `.set`；但谁就地改这张 Map，后续命中会脏。
- `timelineAt` 只按 `untilSeq` 缓存，`inputBirths` **没有容量上限**（与架构评审的「出生序缓存无界」是同一项）。

**签核范围**：读路径正确性（固定选区、每次授权、不重解析、损坏边界、三语 `birth < nextBirth <= upper`）。**性能数字与「热读零复制」不能按字面一起签。**

## 四套门禁（T1–T5 之后，`6f91e27`）

| 套件 | 结果 |
| --- | --- |
| Python | **1628 passed / 1795 subtests / 0 failed** |
| TypeScript | **2472 passed / 0 failed**（连续三次通过） |
| Rust 默认 | **121 目标 / 1424 passed / 0 failed**（`--test-threads=8`） |
| Rust `--features mcp` | **121 目标 / 1436 passed / 0 failed** |

**一次未复现的挂起**：首次串行门禁的 TS 阶段挂了 44 分钟，`node --test` 主进程 CPU 0.0%、RSS 2.5MB（等待而非计算）。kill 后直接 `node --test` 用 **71s** 通过，随后两次 `npm test` 各约 70s 也都通过（2472/0）。据此判为一次性异常并记录；**未能定位成因，也不排除是 T3 引入的间歇性等待**——若再次出现，优先怀疑 `inputList` 的固定捕获缓存与 watch/close 的交互。

## T6（内存级）：材料定位复用（2026-11-13，`3b1e960`）

针对架构评审实测的材料路径残留（520 producers 227.7ms、1040 producers 895.8ms）。

**缓存**：Journal 实例的 WeakMap，不落盘、不存 grant。键为
`物理 Map 身份 + 快照 Map 身份 + branchId + head + untilCommit + 排序后的 seq 集合 + conversation`。
seq 用排序后内容（不用 Set 对象身份）。正在追加的 `journal.records` 不进缓存。容量 256 条定位 + 8 份分组索引，淘汰只重算；损坏结果不写入。`checkPair` 消费缓存好的声明/回执。

**实测**（26 conversations、每条工具回执 7000 字节、双轮 `authorize`）：

| producers | Map 遍历 before → after | serialize 字节 before → after | median before → after | 宿主回调 |
| --- | --- | --- | --- | --- |
| 130 | 2,137,200 → **8,220** | 153.5MB → **15.4MB** | 96.8ms → **7.4ms** | 260 |
| 520 | 8,548,800 → **8,220** | 614.1MB → **15.4MB** | 380.3ms → **8.0ms** | 1040 |
| 1040 | 17,097,600 → **8,220** | 1,228.3MB → **15.4MB** | 754.6ms → **9.2ms** | 2080 |

**after 的遍历次数与字节数不随 C 变化**（8,220 = 两份 Map 各走一遍；未选中的 10 万字节正文不再序列化）。授权 `true→false→null→true` 四次都进回调，后三次遍历 0、序列化 0。清空缓存后重算逐字节相同。超过 256 条后淘汰再读正文不变。`npm test` **2478 passed / 0 failed**。

**每次仍做的**：每个 producer 的宿主 `read`、`checkOpenOwner`、`guard`、`loggedToolSources` 对整份 `toolSources` 的校验（这些不是定位）；某个固定 Map 的第一次分组与该选区第一次的消息解析/正文比对。

**关键前提（待评审证伪）**：缓存键含 **Map 对象身份**。若调用方每个 producer 都克隆新的快照 Map，身份不同 → 不命中。现有列表路径共用 `fixedPrefix`/`snapshotAt` 的那一份 Map，所以页内重复扫描已去掉；但**这条依赖调用方行为，尚未用测试钉住**。

## 独立审计（grok，真实公开 loop 执行）：四个新缺口

**基线 `3b1e960`，真实公开 loop 执行 26 轮，每轮 `work(7000B)` + `end`，B=1351、15.25MB**（合成 fixture，非生产 22MB 样本）：

| 场景 | 耗时 | 工作量 |
| --- | --- | --- |
| `listInputs({limit:200})` 冷读 | **2964ms** | 创建 **404 张 snapshot Map**、遍历 **124890 批**、clone **907754 记录** |
| 新加 1 条无关记录后再读 | **3088ms** | 同上 |
| 静止热读 | **0.58ms** | 0 clone |

**缺口一：`inputProducers → captureFactScope → origin/path` 每个历史 root 全 `snapshot`。**
归属不是「每页一次」——是**每个历史 root 在归属拒绝前先全 snapshot**。我此前把它记成「第一次投影仍各自 snapshot」并当作小残留，**低估了一个数量级**。这直接解释冷读 2964ms，并且说明「新加 1 条无关记录就打回 3088ms」——**每次新 upper 都能把成本打回去**。

**缺口二：`FactRead` 的 ask 路径。** 52 个 ask 各造 22MB Map → **780ms / 1.13GB 复制**。架构评审只提到「还没计入 read_artifact、observe、ask 等闭包展开」，没有量级。与 `message.ts` 的 `readContext` 直接相关，此前未单独审过。

**缺口三：257 条定位跨双轮 LRU 全 miss。** 正是容量上限 256 的边界。此前只验了「淘汰后结果不变」，**没验「超过上限时跨轮次是否退化」**——实测会退化。

**缺口四：T3 只测热读。** 冷读仍走全量重放，不在 T1–T3 解耦范围内。我在 T3 验收时就写明「无新提交的热读成绩覆盖不到持续写入状态」，现在有了具体数字。

### 由此修订的结论

- 「本事故已闭环」**不成立**。生产形状下每次新 upper 的冷读会把成本打回秒级。
- 材料路径的内存复用（T6）在**同页 producer 复用**上有效（遍历 8,220 / 序列化 15.4MB，不随 C 变），但**不解决 per-root snapshot** 与 **ask 路径**。
- 需要新的修复项：`captureFactScope` 的 per-root 全 snapshot、ask 的 per-request 全 Map、定位缓存容量策略。

## sol 复验材料定位复用（2026-11-13）：收益成立，事故未闭环

**22,253,665 字节 / B=1351 / N=26，真实公共 `session.listInputs({limit:200})`**（合成 fixture，非生产原件）：

| 场景 | 同步耗时 | 新快照 Map | 批次访问 | 记录 clone |
| --- | --- | --- | --- | --- |
| 首次整页投影 | **5034ms** | **404** | 124,890 | 907,754 |
| 不追加，再读同页 | 0.612ms | 0 | 0 | 0 |
| 追加一条无关记录，再读同页 | **5138ms** | **404** | 124,891 | 907,755 |

**404 张快照的构成**：当前物理前缀 1 张 + 26 个 input 固定边界 + 材料 scope 中 `1+2+…+26 = 351` 次 root 尝试 + 26 次成功 scope 的后续 path。**历史 root 在归属排除前已经物化。**

每张快照都含相同的 2000 条无关正文 → **累计约 8.48GB 的正文复制**。而定位计数器只报约 **0.466MB** 的正文比较量——**它没有统计 `Journal.snapshot()` 内部的 JSON clone**。因此 T6 报告的「遍历 8,220 / 序列化 15.4MB」只代表**定位层**，不代表公共列表的捕获与依赖恢复成本。

**ask 路径**（真实 `Journal.snapshot()`，目标前缀 1351 批 / 5148 记录 / 21,822,708 字节）：

| ask 数 | 新快照 Map | 快照复制的值 JSON 体积 | 双轮耗时 |
| --- | --- | --- | --- |
| 13 | 13 | 283.7MB | 206ms |
| 26 | 26 | 567.4MB | 373ms |
| 52 | 52 | **1,134.8MB** | **776ms** |

建一个新 `FactRead`（保留已预热的 Journal LRU）再读同样 52 个 ask：**仍建 52 张 Map、267,696 次记录 clone、约 856ms**。同一 reader 第二轮可复用其 dependencies；新建 reader 后又重新发生。

**容量 256 的页内退化已实测**：257 conversations × 2 calls = 514 producers。
- 「全部共用一张 snapshot Map」→ **0 hits / 514 misses**、5,544 次条目遍历；
- 「每个 conversation 各持一张同内容 Map」→ 同样 0 hits / 514 misses，但 **1,427,580 次条目遍历**（每张 Map 2772 条记录，第二遍恢复 257 × 2772 = 712,404 次）。

即：**`256` 限制的不是页内 producer 或依赖闭包规模**；现有「淘汰只重算且结果不变」的测试没有覆盖成本退化。

**通过的部分**：缓存键字段区分正确（branchId/head/untilCommit/seq 内容/conversation 各自 miss，同内容换 Map 身份也 miss）；live `journal.records` 的原地修改**不会**读到旧定位（`mapKey` 对 live records 返回 `undefined`，定位与分组索引都不保存它）；**没有缓存 grant**（热命中下 authorize 4 次、`checkOpenOwner` 8 次、`guard` 8 次、`loggedToolSources` 4 次、完整 `toolSources` 校验 4 次，遍历/序列化 0/0）；改变 principal 仍拒绝，非法来源仍 `corrupt-session`。

**一个残留的正确性前提**：对**已捕获的普通 Map** 做同 size 原地替换，再次定位会返回旧值（`hits=1`）。即正确性仍依赖「捕获 Map 不再修改」。当前未发现调用方违反，但这条未被测试钉住。

### 六项状态更新

| 项 | 状态 |
| --- | --- |
| ① producer × 全表/正文重复 | **部分完成未关闭**：共用定位的直接 producers 已修；ask 新快照、scope 捕获、>256 页内轮转仍在 |
| ② 三语出生序缓存无界；Rust 整向量复制 | **未关闭**（本提交未涉及） |
| ③ 内存边界准确性（条目数≠记录表数，缺字节预算） | **未关闭**：新增 256/8 也只限条目数 |
| ④ 新提交后的成本 | **已证实仍有严重缺口**：追加一条无关记录即恢复 404 张/5.14s |
| ⑤ 大会话支持边界 | **未关闭** |
| ⑥ 生产形状验收 | **未关闭**；现有反例应先成为成本回归门禁 |

**结论**：保留 T6 优化；继续处理 ① `inputProducers → captureFactScope → origin/path` 归属排除前物化、② ask 固定选区复用、③ 页内定位超容量退化。当前证据仍**不要求**先引入磁盘索引。

## grok 复验材料定位复用（2026-11-13）：三个「同尺寸原地改写」反例

共享 Map 上的热读、授权、rewind、淘汰都正确；但**同一张捕获 Map 在尺寸不变时被改写，定位会返回过期正文**。这些反例在 `6f91e27`（本项之前）不存在。

| 场景 | `3b1e960` | 相对不缓存 |
| --- | --- | --- |
| `fixedPrefix` 的 Map 上 `set` 同键（尺寸不变） | 缓存 `v1`，现扫 `replaced-inplace` | **不相同** |
| 删一个键再插入另一个（尺寸仍 3） | 缓存旧的 | **不相同** |
| 先放 `index:99` 坏消息抛 `corrupt-session`，再换成合法 `message:1` | **分组索引仍用旧对象，继续抛 `corrupt-session`** | **不相同** |

**根因**：`mapKey` 是 `fixed:${token}:${map.size}`——**同尺寸替换值不换键**。且**分组索引在校验之前就写入**，所以坏记录会留在索引里。

**性质**：`src/session` 里没人再 `.set` 这些 Map（只有 `journal.ts` 写 `records` / 新建 snapshot）——**这是调用约定，不是缓存自己能发现内容变化**。前两条依赖约定；第三条是**明确的 bug**：一次损坏读之后，即使数据修好，该 Map 的后续读取仍永久 `corrupt-session`。

**grok 同时确认通过**：追加后 live records 每次重扫（`map === journal.records` 不进缓存）；不同 seq / rewind / 授权 / 淘汰都没有过期或串会话；热命中下 `true→false→null→true` 四次都进宿主（`checkOpenOwner` 8 次、`guard` 8 次、`ownKeys` 4 次）；改 principal 在问宿主前就 `forbidden`；键按 Journal 实例隔离；89 项相关回归全过。

**另一处须记录**：缓存里存的是解析后的消息**对象本身**（`parseMessage` 原样返回）。改返回数组里的 `content`，Map 与另一次读取都会变成 `aliased`。`clearHistoryLocations` 没有生产调用，session 关掉也不清；分组索引最多留 8 张 Map 的消息正文，**没有字节上限**。

## 三项后续优化落地（2026-11-13）

### per-root snapshot 合并（`caaf31d`）

**根因**：`inputs.ts` 的 `inputProducers` 对每个 investigation root 调 `captureFactScope`，而 `facts.ts` 的 `origin()` **先 `path()` 建 snapshot、再判归属**——每个历史 root 在 `investigation-forbidden` 之前都付了全快照成本。

**修法**：复用放在 `facts.ts`（`branchId` 与页上界都属于事实路径，continuation/缺输入/损坏判断也在 `origin` 里）。`materializeRequestPath` 按「这个 request、这个上界」建一次；`captureInvestigation` 在这张 records 上做 `selectFactCalls`；`inputs.ts` 的循环只收集根、接住 `investigation-forbidden`。`path`/`captureFactScope` 的单次语义没改，ask 路径没动。

**实测**（26 轮、每轮 `work(7000B)`+`end`、`listInputs({limit:200})`；本机 seq=313 / 2.36MB，审计那次 seq=1351 / 15.25MB）：

| | snapshot Map | 批遍历 | clone | 冷读 median |
| --- | --- | --- | --- | --- |
| 改前 | 403 | 83,239 | 98,985 | 364.5ms |
| 改后 | **52**（26 轮 × 2） | **8,476** | **11,117** | **44.6ms** |
| 加 1 条无关记录后 | **53** | 8,790 | 11,485 | **43.3ms** |

52 **不随根数涨**——多出的 351 张正是每个历史根各建一次。归属语义不变（`investigation-forbidden` / `corrupt-session` 的抛出时机与以前一致，复用路径与逐根调用的 producers SHA-256 相同）。`npm test` 2483 / 0。

**剩余**：每个输入上界不同，26 张输入捕获 + 26 张事实路径仍各走一次 journal；命中的根仍 `selectFactCalls` 两次（与改前单根相同）。

### ask 目标前缀复用（`1197667`）

**根因**：`FactRead.ask` 对每个 ask 调一次 `journal.snapshot()`。快照内容只由三项决定：Journal 实例、父页 `seqs` 滤到 `<= historyUntilCommit` 后的祖先集合（`seqs === null` 时是不带过滤的前缀）、`request.historyUntilCommit`。`conversationKey` 只用于定位冻结的 ask；`branchId`/`head` 会抄到 `HistorySnapshot` 但不进快照。

**实测**（23 批 / 约 5060 条 / 21.37MB）：

| ask 数 | before Map / 值 JSON / median | after Map / 值 JSON / median |
| --- | --- | --- |
| 13 | 13 / 277.8MB / 160.7ms | **1 / 21.37MB / 12.8ms** |
| 26 | 26 / 555.7MB / 326.4ms | **1 / 21.37MB / 13.6ms** |
| 52 | 52 / 1111.4MB / 625.6ms | **1 / 21.37MB / 14.1ms** |

授权仍每次执行（52 个 ask 第二轮 `hosts=52`）。容量 8；**同批共享不会被 LRU 转掉**（一次 `authorize` 临时握住本批每个不同选区）。不同上界/不同 seq 集合各建一张，不串。两个 Journal 互不复用。剩余：每 Journal、每不同 `(过滤后 seq 集合, historyUntilCommit)` 仍克隆一次约 21.4MB / 13ms。

### grok 发现的三个「同尺寸原地改写」反例（待处理）

`mapKey` 是 `fixed:${token}:${map.size}`——**同尺寸替换值不换键**。其中**第三条是明确 bug**：分组索引**在校验之前就写入**，所以坏结果被固化：

> 先放 `index:99` 坏消息 → `corrupt-session`；换成合法 `message:1` → **仍 `corrupt-session`**，而现扫已是两条合法消息。

前两条（同尺寸替换值、删一插一）依赖「捕获 Map 不再修改」这一调用约定——`src/session` 内确实无人再 `.set`，但未被测试钉住。

**另一处**：缓存里存的是解析后的消息**对象本身**（`parseMessage` 原样返回）。改返回数组里的 `content`，Map 与另一次读取都会变成 `aliased`。`clearHistoryLocations` 无生产调用，session 关掉也不清；分组索引最多留 8 张 Map 的消息正文，**无字节上限**。

## sol 终审（2026-11-13）：CPU 改善成立，但内存是新阻断

**同一 22,253,665 字节 / B=1351 / N=26 公共 loop 合成样本**（Node v26.13.1，非生产原件）：

| 场景 | 同步耗时 | 新 snapshot Map | 批次访问 | 记录 clone |
| --- | --- | --- | --- | --- |
| 首次冷读 | **762ms**（另次 743ms） | **53** | 15,027 | 117,536 |
| 静止热读 | 0.594ms | 0 | 0 | 0 |
| 追加一条无关记录后 | **891ms**（另次 881ms） | **53** | 15,028 | 117,537 |

相比上一轮的 5034ms / 5138ms 已改善 **6–8 倍**，但**不能说冷读已与历史规模解耦**。

### 53 不是下界；26 个历史上界各建了**两张**同选区 Map

「1 个物理前缀 + 26 个输入边界 + 26 个成功 scope」= **53**。而记录显示：除当前物理前缀外，**26 个历史上界各建了两张完全相同选区的 Map**——一张来自输入捕获（`inputs.ts:392`），一张来自 `materializeRequestPath`（`facts.ts:112`）。这两份**可以合并**，按不同选区合并可从 53 降到 **27**。

剩余「26 次输入捕获 + 26 次事实路径」在这一样本上仍含约 **1.1GB 量级的重复正文物化**。

### 内存是新的阻断（比 CPU 更严重）

显式 GC 后：

| 检查点 | `heapUsed` |
| --- | --- |
| 冷读前 | **54.9MB** |
| 冷读后 | **1,202.2MB** |
| 追加一条记录再读后 | **2,327.0MB** |
| 清除输入捕获与定位测试缓存后 | **55.4MB** |

**根因**：`StoredProjection`（`inputs.ts:39`）同时保留输入 history 与 producer snapshot；键含页上界，**新上界生成新一组，旧组继续留在 256 条投影 LRU 里**。`INPUT_SNAPSHOT_CAPACITY` 的 8 条**无法约束这些仍被 projection 引用的 Map**。继续读更多新上界，存活量仍有很大增长空间，可能先触及生产进程内存限制（OOM 阈值与 GC 停顿**无法确认**，未把进程推到 OOM）。

### ② 的键完备（已确认）

`Journal.snapshot` 只消费已提交批次、`untilSeq`、可选 `seqs`，**不消费 `branchId`/`head`**。ask 先过滤父页祖先集合并取 records，再 `{...snapshot, untilCommit, seqs, records}` 为本次调用新建 `HistorySnapshot`，分支字段来自本次调用。**rewind 后 branchId 变化但有效 seq 集合与上界相同 → 复用的 records 内容仍正确。** 52 ask 复验 1 张 Map / 21.37MB / 约 14.5ms，授权仍每次执行。**但 ask 定位冻结请求仍有逐 ask 扫描 records 的工作**，不能扩大为整条 ask 路径已完全解耦。

### ③ 未解决

原容量反例精确复现：257 conversations 跨两轮，共用一张 Map 时 5,544 次遍历、各持一张同内容 Map 时 **1,427,580 次**；256 条定位 LRU 跨轮全 miss，不同 Map 又让容量 8 的分组索引轮转。「把发布移到校验之后」没有改变这个成本形状。**不能用「调用方应共用」关闭该项**——公开输入路径本身仍为不同历史边界持有不同 Map。

### 已可签与未关闭

**可签**：per-root 合并的收益、ask 选区键、当前授权继续执行、直接损坏读不发布分组的修复。
**不可签**：本事故闭环。

| 项 | 状态 | 1.0 前必须收掉 |
| --- | --- | --- |
| ① producer × 全表/正文重复 | 显著改善未关闭 | 合并输入捕获与事实路径的同选区物化；不同 Map、超容量轮转、材料闭包剩余重复 |
| ② 三语出生序缓存无界 / Rust 整向量复制 | 未关闭 | 三语上界缓存有界化；消除 Rust 命中后整向量复制 |
| ③ 内存边界准确性 | **未关闭，已有直接反例** | 对缓存传递引用与单次读取峰值建立**字节预算**，覆盖 projection、askHold、dependencies、分组与定位，不能只数 LRU 条目 |
| ④ 新提交后的成本 | 5 秒级已降，未关闭 | 无关 append 后复用旧终态的固定捕获，避免整页重新复制历史正文 |
| ⑤ 大会话支持边界 | 未关闭 | 流式冷重放、有界驻留或可执行的会话容量限制 |
| ⑥ 生产形状验收 | 补到同量级合成反例，未关闭 | 纳入门禁；补真实 artifact 分页 lineage、持续新上界、旧 cursor、淘汰、存活堆与事件循环延迟 |

### 四套门禁（`7194973`）

| 套件 | 结果 |
| --- | --- |
| Python | **1628 passed / 1795 subtests / 0 failed** |
| TypeScript | **2486 passed / 0 failed** |
| Rust 默认 | **121 目标 / 1424 passed / 0 failed** |
| Rust `--features mcp` | **121 目标 / 1436 passed / 0 failed** |

## grok 终审（2026-11-13）：核心声明可签，5 条反例仍在

**已确认正确**：
- `caaf31d` 三个场景都靠**同一张 snapshot 对象**，不是各建一份碰巧相同：同请求两个根共用 `shared.snapshot`（期间 `journal.snapshot` **0 次**）；26 轮里第 13 轮根用第 26 轮请求查 → `investigation-forbidden/403`；continuation 落到另一 head → 对象不同、另取 **3** 次前缀。之后的 append 不会进入已物化的 Map。
- `1197667` 的键**没有漏掉 snapshot 实际使用的维度**（`Journal.snapshot` 只看 `seqs`/`untilSeq`）。rewind 后旧分支只含 `ONLY-A-BODY`、新分支只含 `ONLY-B-BODY`，各建一张；两边都滤到分叉点时只建 1 张，里面既无 A 也无 B。
- `7194973` 修好了「坏记录固化」：`b7e21b4` 上失败后 `indexes:1`、换合法仍 503；`7194973` 上 `indexes:0/locations:0`、换合法返回 `v2-appended|second`。**收益还在**：26 会话 × C=5/20/40 遍历都是 **8220**，不随 C 变。

**未封住的边（新）**：先成功读 `main`（分组索引已发布，里面还有**未校验过的** `other`），再 `set` 掉 `other` 的坏值 → 读 `other` **仍 `corrupt-session`**。索引存的是**当时的对象引用**，不是 Map 里的当前值。

**剩余 5 条反例**：
1. 捕获 Map 同尺寸替换值 → 定位仍返回旧正文。
2. 删一键再插一键（size 不变）→ 定位仍返回旧正文。
3. 同一 Map 上另一会话已成功读过之后，再 `set` 修复本会话 → 分组索引仍用旧对象，继续 `corrupt-session`。
4. 返回数组里的消息对象与分组索引、ask 前缀 Map 是**同一引用**——改返回元素的 `content`，原 Map、同次缓存的下一次读取、另一个 `FactRead` 都变成 `aliased`；ask 缓存里的正文同样如此。
5. 分组索引 8 张、ask 前缀 8 张**都没有字节上限**；200 万字符的正文读完后索引仍留着**原字符串引用**；`session.close()` 不清这两级缓存；`clearHistoryLocations` / `clearAskSnapshots` 仍无生产调用。

**另一处别名风险**：把共享 Map 里第 1 轮 opening 的 `requestId` 改成最后一轮的 id 后，异根查询会**成功**（scope 变成最后一轮，调用集 `[]`）。当前不触发，因为 `inputProducers` 不写这张 Map。

**回归**：`stop` 归一、等待边、MCP 脱敏、单 session 关闭共 74 项全过。

**可签范围**：`7194973` 的声明单独可签。若要把「同尺寸改写不再读旧值」与「缓存正文有界、不互别名」一起签，**证据不够**。

## 内存修复（`f2214d1`）与 sol 配额中断

### 修复设计

投影缓存原以 `(requestId, untilSeq)` 做一条 **256 长**的 LRU；一次 `listInputs` 给每个 input 钉住**两张**完整选区 Map（history 一张、producer 一张），22MB 的 loop 页约留 1GB，256 条能装约 10 个上界。

改为**按页上界分组，只保留最近 2 个上界**（当前轮询的一页 + 上一次提交前发出的游标）。每个上界内仍可放整页 request（上限仍 256，同页热读不互相挤）。同一 `(untilSeq, seq 集合)` 在该上界里**只留一张 records**，history 与 producer snapshot 都指向它；上界被换出时引用归零，GC 可回收。

**没有用弱引用**（热读必须在 GC 后仍命中）；**没有把 256 改小**（否则同页其他 request 被挤掉）。

### 四检查点（22,239,167 字节 / B=1351 / N=26，`global.gc()` 后 `heapUsed`）

| 检查点 | 改前 | 改后 |
| --- | --- | --- |
| 冷读前 | 36.2MB | 36.2MB |
| 冷读后 | 1062.6MB | **550.2MB** |
| 连续 10 个不同上界后 | **10163.4MB** | **1088MB** |
| 再追加一条记录并读取 | 10163.4MB | **1088MB** |
| 清掉输入捕获与定位缓存 | 36.9MB | 36.9MB |

改前从第 2 个上界起每个 **+1GB**（2109、3135、…、10163），第 10 个时 26×10=260 顶满 256 条 LRU 所以不再涨。改后第 2 个到 1085MB，第 3 到第 10 以及追加都**停在 1088MB**——**不再随读取次数增长**。

热读 **0.642ms / 0 遍历 / 0 clone**；冷读页与清缓存重算逐字节相同；授权仍 106 次。`npm test` **2488 passed / 0 failed**。

### 剩余常驻

journal 自身已解析批次（约 **36MB**）+ 两个上界各一份共享选区（约 **0.5GB × 2**）。选区 LRU 的 8 条与这两个上界是同一批 Map，不是第三份。`factRead` 的定位缓存有 256 条上限，清掉后堆回到 36.9MB。`inputBirths` 按见过的上界留一份序号数组，相对 Map 可忽略。

新上界的第一次读取仍要物化那一页（冷读约 550–600ms，临时造 52 张 Map，GC 后只留共享的一半）。**变的是旧上界不再继续占着堆。**

### sol 配额中断

本次复核（内存修复 + 其余待收项）**未能由 sol 完成**：`codex/gpt-6.1-sol` 返回 429 `usage limit reached`，配额窗口到 **Nov 14** 才恢复。剩余复核改由 grok 承担，与 sol 前几轮的结论并列记录，**不声称两方都已复核本轮内存修复**。

## grok 复核内存与分组（2026-11-13）：内存平坦成立，两项阻断

**注意**：sol 配额用尽，本轮**只有 grok 一路**独立证据。

### 内存平坦成立

夹具 1250 批 × 16000 字符 note + 26 轮真实 loop（`seq=1583`、**20,779,679** 字节），`node --expose-gc`：

| 检查点 | heapUsed |
| --- | --- |
| 冷读前 | 49MB |
| 冷读后 | **554MB**（568ms，新建 52 张 snapshot） |
| 同页再读 | **0.6ms** |
| 第 1 个新上界后 | **1079MB**（620ms，新建 53 张） |
| 第 2–20 个新上界 | **1079–1080MB，不再涨** |
| `clearInputCaptures` 后 | 50MB |

对照组（`7194973` 的 `inputs.ts`，同形状缩小到 8 轮）：改前堆 **39 → 51 → 63 → 76MB**、`projections` **16 → 24 → 32 → 40**；同一探针在当前代码上是 **41、41、42、42MB**，`bounds` 一直是 2、`projections` 停在 16。**探针能分开两边，不是空转。**

`holdSelection` 计数：`fresh=547`、`shared=0`、`aliased=1094`、`maxKeys=26`。history 与 producer 已并到同一张 records。**一个上界里仍是 26 张**——每个 input 的 `untilSeq` 不同，键是 `${until}*`。

### 阻断一：持续新上界的页读是冷的（不通过）

20 次「追加一条 + 立刻 `listInputs({limit:200})`」：

| 次第 | 耗时 | 新建 snapshot |
| --- | --- | --- |
| 1 | 620ms | 53 |
| 2 | 643ms | 53 |
| 10 | 578ms | 53 |
| 20 | 566ms | 53 |

**没有一次掉到热读。** 同页热读 0.6ms；**上一上界**的 cursor 在新提交后仍 0.9ms（`bounds=2` 留着它）；再过 20 个上界，最初那个 cursor 要 20.8ms（上界已被淘汰）。

2 秒轮询若每次都赶上新提交，走的就是 **560–640ms**，不是 0.6ms。**「2 秒轮询、每次有新提交仍走热读」不能签。**

### 阻断二：同尺寸换 id 会静默少一条

`groupsOf` 的键仍是 `fixed:${token}:${map.size}`。构造：先读 `main` 发布分组 → 删掉非消息键、插入 `message:other:1`（size 仍 3）→ 读 `other` 得到 `['keep']`、`sawNewcomer: false`、`entries: 3`、`hits: 0`。**不抛错，少一条。** size 再 +1 后重扫才变成 `['keep','newcomer']`。

（生产不出现：append 只 `journal.records.set`，不碰捕获 Map；但缓存合同仍会静默少一条。）

### 内存是结构性的

| 轮数 | 冷读后净堆 | 两个上界后净堆 |
| --- | --- | --- |
| 8 | 204−49 = **155MB** | 377−49 = **328MB** |
| 26 | 554−49 = **505MB** | 1080−49 = **1031MB** |

155/505 = **0.307**，8/26 = **0.308**——**线性**。两个上界约再翻一倍（1031/505 = 2.04）。按 **页内 input 数 × 前缀正文 × 2 个上界** 涨，**0.5GB 不是常数**。

### 五条反例状态

| # | 状态 |
| --- | --- |
| 1. 已定位后同尺寸换值 | **仍开**：返回旧正文 `'v1'`（定位缓存直接交回旧对象，不再 `records.get`） |
| 2. 删一键再插一键（size 不变） | **仍开**：已定位返回已在 Map 里不存在的键；**未定位的新 id 静默缺失** |
| 3. 另一会话读过后 set 修复 / 改坏 | **已关**：修复读到 `['repaired']`；好值改坏正确 503 |
| 4. 返回对象与缓存别名 | **仍开**：改返回的 `content`，Map、下一次读、另一个 `FactRead` 都变成 `'aliased'`；ask 前缀同样 |
| 5. 无字节上限、close 不释放 | **仍开**：删 `message:0` 并补 pad 让 size 不变后，定位缓存仍交出 **2,000,000** 字符；`session.close()` 后 `locations:1, indexes:1`；三个 `clear*` 只出现在测试里 |

### 最小阻断集

1. **持续新上界的页读是冷的**（20 次均 560–643ms）。只签「堆不再随上界数涨」可以；不能签「2 秒轮询、每次有新提交仍走热读」。
2. **同尺寸换 id 静默少消息**；已定位会话的同尺寸换值仍返回旧正文。反例 4、5 本就不在这两笔提交范围内，但也没有被带上。

## 分组只在单次读取内复用（`84d5f9e`）

`groupsOf` 不再把 conversation→消息 id 写进 journal 级索引；`authorize` 打开 staged，其中的 `historyMessages` 加入同一份，调用返回即丢弃。跨调用不再有过期 id 列表；下一次读取按 Map 当前的键重新分组。

**同尺寸换 id**：改前只返回 `[keep]`（`entries:0, hits:0, indexes:1`），**静默少一条**；改后返回 `keep` 与 `newcomer`（`entries:3, hits:0, indexes:0`）。

单次读取内多 producer 仍共用一次扫描：C=5/20/40 的 `afterEntries` 都是 **8220**、`afterBytes` 都是 15,353,392。`npm test` **2493 passed / 0 failed**。`historyLocationRetained().indexes` 恒为 0（字段保留），`HISTORY_INDEX_CAPACITY` 已删除。

**仍依赖「捕获 Map 不变」的三处**（均已登记）：
1. **同一次读取内的 staged id 列表**——宿主回调若在 `authorize` 期间握着该 Map 做同尺寸换键，本次调用里尚未定位的 conversation 仍可能少一条（size 变了会重扫；生产路径的 `append` 只改 `journal.records`，而活 Map 的 `mapKey` 是 `undefined`，从不进入 staged）。
2. **定位缓存**——成功定位后同尺寸改值（含改成坏值）仍返回旧正文。**这是有意保留的热读**；要让它失效就得每次哈希全文或放弃跨调用定位，两者都会拆掉热读。
3. 同尺寸换值在**尚未定位**时已正确反映新值（`bb9c35f` 的收益）。

## 本轮最终状态（2026-11-13）

**已交付并提交**：T1（TS journal 解析缓存+索引）、T2（TS nextBirth 索引导航）、T3（TS listInputs 固定捕获复用）、T4（Python 镜像）、T5（Rust 镜像）、per-root 合并（`caaf31d`）、ask 选区复用（`1197667`）、校验后发布分组（`7194973`）、投影按上界分组内存有界（`f2214d1`）、分组按 id 取值（`bb9c35f`）、Python 出生序缓存有界（`e6a2b39`）、Rust 出生序缓存有界+零复制（`0c0da0f`）、分组只在单次读取内复用（`84d5f9e`）。

**关键数字**（合成 fixture，非生产原件）：

| 维度 | 改前 | 改后 |
| --- | --- | --- |
| 22MB 冷读 CPU | **5034ms** | **约 560–760ms** |
| 同页热读 | — | **0.6ms** |
| 连续 2 个上界存活堆 | 2327MB | **约 1080MB** |
| 连续 20 个上界存活堆 | **10163MB**（10GB） | **约 1080MB，平坦** |
| 52 个 ask 的快照 Map | 52 张 / 1111MB / 626ms | **1 张 / 21.4MB / 14ms** |
| 材料定位遍历（1040 producers） | 17,097,600 | **8,220**（不随 C 变） |

**未关闭的阻断**：**「持续新上界的页读是冷的」**——20 次「追加一条 + 立刻读页」全在 560–643ms，没有一次热读。按 untilSeq 整键记忆化在有新提交推进上界时必然持续 miss。

**方向已定（与调研方分析一致）**：改为「对既有快照 apply 新批次而非重建」（Grow 的「发布前沿 + 增量折叠」），与 N2（`history.ts` 三处每次读取 O(state)）**同族，合并为一次重划写权的单列任务**。排期在当前正确性阻断之后，且需等 `history.ts` 的在途改动收尾。

**其余已登记未收项**：N1（冷开必需集是否含历史正文——T6 的语义决策项）、N3（`messages()` 页只限条数不限字节）、N4（`unfinishedCompactions` 每次 submit 全扫）、别名（返回对象与缓存共享引用）、分组/ask 缓存无字节上限、大会话冷开边界、三语出生序缓存之外的其它上界表、生产形状原件验收。

**评审状态**：sol 在所有改动上都有独立评审覆盖，**唯独内存修复（`f2214d1`）与分组两笔（`bb9c35f`/`84d5f9e`）没有 sol 复核**——`codex/gpt-6.1-sol` 配额窗口到 **Nov 14** 才恢复。这三笔目前**只有 grok 一路证据**，与既定「复杂架构需 sol + grok 双方独立评审」的策略不符，须在 sol 恢复后补一轮。

### 最终四套门禁（`01c065d`）

| 套件 | 结果 |
| --- | --- |
| Python | **1629 passed / 1795 subtests / 0 failed** |
| TypeScript | **2493 passed / 0 failed** |
| Rust 默认 | **121 目标 / 1426 passed / 0 failed** |
| Rust `--features mcp` | **121 目标 / 1438 passed / 0 failed** |

## 2026-11-14 续：sol 复核延后、rustfmt 复验、N1 取证

### sol 复核延后（用户指示）

用户告知 `codex/gpt-6.1-sol` **还需约 12 小时才恢复**，本轮不派 sol。因此「内存修复 `f2214d1` / 分组 `bb9c35f` / `84d5f9e`」三笔仍**只有 grok 一路证据**，与既定「复杂架构需 sol + grok 双方独立评审」不符——**该缺口继续挂账**，待 sol 恢复后补一轮，不得在补完前宣称这三笔已按策略完成验收。

### rustfmt 提交复验（`10300fe`）

之前四套门禁跑在 `01c065d`，其后有 `10300fe style(rust): apply rustfmt across the crate`。已复验：Rust 默认 **121 目标 / 1426 passed / 0 failed**、`--features mcp` **121 目标 / 1438 passed / 0 failed**。格式化提交无行为副作用。

（该提交事前已核对：`git diff -w` 后 471/182 行，但 `+` 行**零新标识符**，确认纯格式化。）

### N1 取证：冷开必需集确实包含全部历史正文

`typescript/src/storage/newresponse.ts:347` 的 `decodeResponses` 在**解码/水合期**（即 cold open 的 `hydrate()` 阶段）对每个带外部 `resultBody` 的 `request:` 变更执行：

```ts
const blocks = external ? readBody(path, value.resultBody) : value.result.blocks;
```

即**冷开会把每一个历史大响应正文从 artifact 读回并校验**。机制与 Grow 修掉的「加载期校验全部采样体（340MB / 6,857 文件）」同型。

**处置：记录为已确认的语义决策项，本轮不改。** 触发条件（任一即开做）：
1. 生产规模 journal 的**冷开 p95** 超出明确预算（当前 22MB 样本冷读约 0.6–0.9s，尚未触及）；
2. 或引入 T6 持久派生索引时——届时必须显式决定「冷开必需集」是否含历史正文，否则索引收益会被 artifact I/O 吃掉。

**候选方向**（届时评估，不预先承诺）：published 历史正文移出冷开必需集，改为读取时按需解析；缺失/损坏在**读取时**报 `corrupt-session` 而非打开时；执行必需的那部分仍同步校验。

**为什么现在不做**：事故是热路径 CPU 楔死，冷开是进程启动的一次性成本；在 22MB 规模尚无证据表明它造成可观察问题。为大而未见的问题先改语义，与「不加投机性扩展」相悖。

## 三语 status 映射取证（2026-11-14）

起因：`demote-http-delivery` 的待办「原生语义断言补位（状态码映射）」。三语处理方式不同——Python 有集中 `ERROR_STATUS`（65 码）+ `status_for`；TS 是 `new ServiceError(code, status = 400)`（652 处抛出，约 295 处只给 code、取缺省 400）；Rust 每处 `Error::new(code, status)` 显式给数字。

**取证结果**：

| 类别 | 个数 |
| --- | --- |
| 三语**有效 status 一致** | **52** |
| 源码 status 不一致 | **7** |
| Rust 生产代码不构造（TS/Python 一致） | **6** |

**52 个一致的码**只是写法不同（集中表 / 抛出点写数字 / TS 缺省 400），有效值相同——属风格差异。

**7 个真实分歧**：

| code | Python | TypeScript | Rust | 宿主可见 |
| --- | --- | --- | --- | --- |
| `invalid-workflow-call` | 400 | 400（缺省） | **409 与 400 并存** | **是**（workflow 上下文 `save`/`finish`） |
| `delegation-generation-limit` | 409 | **400** | 409 | 否（工具错误，status 被丢弃） |
| `target-finished` | 409 | **400**（缺省） | 409 | 否 |
| `wait-deadlock` | 400 | **409** | 400 | 否 |
| `forbidden` | 403 | 3 处三元缺省 → **400** | 403 | 否 |
| `authorization-unavailable` | 503 | 5 处缺省 → **400** | 503 | 否 |
| `invalid-channel` | 400 | 400 | **500**（6 处，按构造不可达） | 否 |

**只有 `invalid-workflow-call` 是宿主可见的契约缺口**：宿主在 workflow 上下文调用时，Rust 得到 409、TS/Python 得到 400。而且 **Rust 自身不一致**——同码在 `session/admission.rs:160` 是 400、其余位置是 409。

**词表差异（另一类）**：`server-closed` 在 TS/Python 存在（503），**Rust 生产代码里没有这个码**——因为 Rust 的 `AgentServer::close(self)` 按值消费服务，关闭后无法再调用，是**类型层面的更强保证**，不是缺口。`invalid-callbacks`/`invalid-instructions`/`invalid-read-output`/`invalid-output` 在 Rust 是类型或只在测试夹具里，同样不是缺口。

**结论**：三语 status **不是**普遍不一致（52/65 一致），而是有 1 个宿主可见缺口 + 5 个当前不外泄的源码级分歧 + 1 个不可达分支。已派修 `invalid-workflow-call`（统一 400）。

## 2026-11-14：把「新上界整页重建」改成增量推进

前一轮留下的阻断是：20 次「追加一条 + 立刻读页」全部 560–643ms，没有一次热读。根因是**按 `untilSeq` 整键记忆化**——新提交推进上界，每个上界各存一张深克隆 Map。

### `b28aefb`：journal 增量共享快照原语

`Journal.sharedSnapshot({ untilSeq })`（内部，不进包入口）：

- **只接受无 `seqs` 过滤**；带 `seqs` 的调用继续走隔离的 `snapshot()`。
- 基座留在实例上；上界递增时只应用 `(prev, next]` 批次，返回 `new Map`（浅拷）。
- **值与已发布批次同一引用**，不再逐值 `isolate`。
- 已返回的 Map 停在当时前缀；尾修/截断后基座失效；冷开是新实例、无旧基座。
- 公开 `snapshot()` 一字未改（仍逐值深克隆）。

计数（20 个递增上界 1..20）：批次访问 **210 → 20**、克隆 **230 → 0**；`append` 后读到新上界只 **1** 次批次访问。

### `543acfc`：`inputs.ts` 消费

`snapshotAt` 只换 `seqs === null` 一支：

```ts
const fresh = seqs === null ? journal.sharedSnapshot({ untilSeq }) : journal.snapshot({ seqs, untilSeq });
```

LRU 键与容量未动；`fixedPrefix`/`fixedPath` 的 null 分支都经过它。

| | 中位数 | 批次访问 | clone |
| --- | --- | --- | --- |
| 改前 | **598.6ms**（574–636） | 每次 +1，累计 75040…75059 | 77735 |
| 改后 | **269.4ms**（261.9–278.7） | **73477，20 次不变** | **38624** |

冷读：558.7ms / 73476 批 / 76117 clone → **293.8ms** / 73476 批 / **38624** clone。热读仍 **0 批 / 0 clone / 0.39ms**。页内容逐字节相同。

**守护测试**：`listInputs does not write the published values a shared prefix aliases`——断言每个 id 的最后发布值与 `sharedSnapshot` 的值 `Object.is`，**冻结这些对象**后再跑 `listInputs`；消费侧若写 `message.content` 一类字段，严格模式赋值即抛。当前通过（`checkedTimeline`/`inputView`/`parseMessage` 都只读或另造对象）。

**剩余热点已定位**：`facts.ts` 的 `path()` 第一支（`branchId === null`）仍对每个 input 做隔离 `snapshot`——22MB 页上约 **38624 次 clone 的大半**。

### `d61118b`：`facts.path` 也走共享快照（最后一个热点）

`path()` 第一支（`branchId === null`，loop/workflow 无分支时每 input 都走）原先每个 input 各做一次隔离重放 + 逐值深克隆。

**消费者核验**（写入面为零）：`records.set` 只出现在 `storage/journal.ts:184`（回放）与 `:387`（提交）的**活 Map** 上；全仓没有 `records.delete` / `records.clear`。点名的只读消费者：`selectFactCalls`、`parseMessage`、`checkPairing`、`locateConversation`、`sameBody`、`historyMessages`、`checkPair`、`artifactProducer`、`captureFactScope`/`origin`/`requestSnapshot`、`holdSelection`、`deliverProjection`。

| 20.9MB 夹具 | 改前 | 改后 |
| --- | --- | --- |
| `facts.path` 该支 clone | **34393** | **0** |
| 整页 clone | 35524 | **1131**（全是 `versions()`） |
| 冷读 | 133.4ms | **7.2ms** |
| 新上界读 | 130.7ms | **7.5ms** |
| 热读 | — | 0 snapshot / 0 批 / 0 clone / 0.398ms |

有 `branchId` 的 seq 集合路径仍走隔离 `snapshot`（`sharedSnapshot` 0 次），值与已发布批次**不是** `Object.is`。页字节逐字节相同。

**冻结守护**：`test/loop-fact-path-reuse.test.ts` 先断言 `path()` 返回值与已发布批次 `Object.is`，再**深度冻结**后跑完整 `listInputs` 与 `toolFacts`；消费侧若有写入，严格模式抛 `TypeError` 即测试失败。

**剩余成本**（清 LRU 后一次读约 16ms）：`sharedSnapshot` 2.6ms（**低于基座**的上界整段重放，67276 批、0 clone）、`versions()` 1.2ms（1131 clone）、其余约 12ms 在事实选择/输入投影/授权。

### 三语 knowledge/技能来源验证（`6e4a34d` / `4fdf378` / `150e3e4`）

三语行为**本就正确**，只补可失败测试：TS `test/knowledge-prefix-sources.test.ts`、Python `tests/test_knowledge_prefix_sources.py` + `test_admission_configuration.py`、Rust `tests/knowledge_prefix_sources.rs`。变异验证：插入技能消息 → 前缀长度断言红；来源解析返回空 → 撤权问询断言红（`sources []`）。

### 四套门禁（`d61118b` + Rust 新测试）

| 套件 | 结果 |
| --- | --- |
| Python | **1632 passed / 1795 subtests / 0 failed** |
| TypeScript | **2502 passed / 0 failed** |
| Rust 默认 | **122 目标 / 1430 passed / 0 failed** |
| Rust `--features mcp` | **122 目标 / 1442 passed / 0 failed** |

**一次不稳定**：`auth_surface::recover_judges_deadline_before_suspended_observe_wait` 在重负载（同时跑 4 套门禁 + 3 个探针）下以 `Elapsed` 失败一次，重跑与 mcp 均通过。其看门狗 `WAIT = 5s`。已派取证区分「看门狗过紧」与「真实时序缺陷」——**不预先假定是前者**。

## grok 独立评审增量快照线（2026-11-14，sol 不可用，仅此一路）

**夹具**：26 轮 loop + 轮间大正文，打开时 **21,349,925 字节 / seq 1363 / 26 条已完成输入**（不是实现方的 22.25MB / B=1351，但是同一形状）。页 SHA-256 两边相同（`cb408444…`）。

| | `bb32758` | `HEAD` |
| --- | --- | --- |
| 冷读 | 588.39ms，批次 35776，clone 38417 | **13.49ms**，批次 34413，clone **1131** |
| 追加一条再读 ×20（中位） | 294.78ms（280.58–447.21），clone 39844 | **5.61ms（5.23–6.66）**，clone **1131** |
| 热读 | 0.46ms / 0 批 / 0 clone | 0.40ms / 0 批 / 0 clone |

**实现方数字的更正**：我此前的「598.6 → 269.4」是只改 `inputs.ts` 的中间态；两端对比以本表为准。毫秒绝对值与实现方差异较大，**以 grok 的独立测量为准**；clone 数一致。

### 正确性：8 项探测全过

20 个递增上界逐项相等（含**键序**）；`append` 后已返回 Map 不变、新上界只走 1 批；基座 10 时读上界 4 → 自己重放 4 批且基座不缩小；`0`/小数/`NaN`/`Infinity`/超 `seq` 与 `snapshot` 一致；`seq` 降到基座以下 → 基座作废重放；截断/撕尾/修尾都是新 `Journal`、从空基座重放；公开 `snapshot()` 在已有基座后仍隔离。**判别力**：同一探针在 `bb32758` 上没有 `sharedSnapshot`。

### 值共享：当前无写入者，但写入即污染批次

`typescript/src` 里 `records.set` 只在 `journal.ts:184`（publish）与 `:387`（append）的**活 Map**；无 `delete`/`clear`。读侧写的是新对象（`inputView`/`toolFacts` 输出经 `clone`；`commitWorkflow` 写 `revise(basis)` 的活记录再 `append`）。探针确认别名边界：改共享返回值的嵌套字段会让后续 `snapshot()`/`versions()` 也看到污染，而 `journal.records` 不变——**这是契约，不是当前消费者 bug**。

### 冻结守护：真能红，但覆盖面有限

`loop-fact-path-reuse.test.ts:179-220` 先断言 `Object.is` 再**深冻结**，ESM 严格模式下赋值抛 `TypeError`。反例实测：冻结后写 `message.content` → `TypeError: Cannot assign to read only property 'content'`，journal 正文不变。

**盖不住**：替换 Map 条目；未走到的路径（ask / history / 交互分支）；冻结之后新 append 的对象；只用一轮小 loop，不是 21MB 夹具。

### 阻断判定（两条不同口径，须分开说）

- **按时间量级：关闭。** 新上界重读 295ms / 4 万 clone → **5.6ms / 1131 clone**，不再是全量克隆重建。
- **按「只应用 `(prev,next]`」：没有关闭。** 批次访问仍是约 **3.5 万次**，与改前同量级——`path()` 不走 `inputs.ts` 的 LRU，页上界先把基座抬到当前 `seq`，26 个历史上界都低于基座，于是**各自从 1 重放且不把基座降下来**。一次新上界页读约 52 次共享读取：1 次补尾 + 约 51 次整段重放。**贵的 clone 没了，批次次数还在。**

### 剩余成本（grok 实测，非实现方口径）

清掉输入 LRU 再读一次，总计 **5.34ms**：`sharedSnapshot` **0.93ms**（52 次里 51 次整段重放）、`versions()` **0.98ms**（1131 clone / 78 次调用）、其余 **3.42ms**。冷读的其余项是 10.84ms、共享前缀只有 1.5ms。

**随时间累积的两项**（热读不是）：① 每个新上界重放全部历史上界 → O(N×B)，放大一个数量级会回到几十到上百毫秒，但**不会**回到「逐份 clone 20MB 正文」；② `versions()` 只跟 input/workflow 版本数走，追加无关记录时 clone 恒为 1131。

`history.ts` 的 `captureHistory` 仍走隔离 `snapshot()`——那是 N2，不属于 `listInputs`。

### 结论

**可以签，带残留签。** 无必须退回的正确性反例。残留一条：新上界页读对历史上界仍是整段浅重放，批次次数不降（当前约 1ms）。若验收要求批次访问也降到尾部，那才是未完成项。

## N2 取证：不建议改 `history.ts`（2026-11-14）

另一 session 的 N2 登记「`history.ts` 三处每次读取 O(state)」。实测（合成 journal、160 条 7KB 公开消息 + 26 条已完成 input，Node v26.13.1）：

| 规模 | records | `messages` 稳态中位 | `safePoints` 稳态中位 |
| --- | --- | --- | --- |
| B=187 | 540 | 1.05ms | 1.97ms |
| B=1351 | 2868 | 11.20ms | **19.93ms** |
| B=2702 | 5570 | 22.88ms | **42.77ms** |

B=1351 的 `messages` 拆分：

| 项 | 耗时 | 占比 |
| --- | --- | --- |
| `snapshot` 深克隆 | 9.69ms（2868 clone / 1351 批） | **≈93%** |
| `checkedTimeline` | 0.33ms | ≈3% |
| `readHistory`（含两次全扫） | 1.06ms | ≈10% |
| `messageViews` | 0.08ms | 可忽略 |
| `conversationKey` | 未进入该路径 | 0 |

**结论：登记的三处都打不中真实成本。**

- **`sharedSnapshot` 用不上**：interactive 的 `visible()` **永远给出 seq 集合**（本次 `seqs` 大小 = B，不是 `null`），按原语的约束必须继续走隔离 `snapshot`。对照：同一份 B=1351 数据上无过滤 `snapshot()` 是 9.54ms / 2868 clone，`sharedSnapshot()` 首次 0.59ms、再次 0.11ms / 0 clone——捷径存在，但不适用于该 API。
- **`checkedTimeline` 不值得记忆化**：0.33ms → 0.66ms（B 翻倍），省下也不改变 11–23ms 的读取。
- **`conversationMessages`/`conversationKey` 不是显著项**：两次全扫加视图投影约 1.1ms。

**翻页不复用**：第 2、3 页的 batch / clone / 耗时与冷读相同——这是 `snapshot` 深克隆的必然结果，不是缓存缺失。

### 由此发现的新二次项：`safePoints` 的 `creatingBranch`

`safePoints` 比 `messages` 多出的部分随 B 增长更快（7.1ms → 20ms）。定位到 `timeline.ts` 的 `creatingBranch`：**对每个 point 各走一遍长度为 B 的 `chain`**，161 个 point × 1351 步 = **217,511 步**。即 O(points × B)——与本次事故同型（只读、纯 CPU、同步）。已派修。

### `0a480a5`：`safePoints` 的 point×chain 二次项

改动前：对**每个 point** 各走一遍长度为 B 的 `chain`。改动后：按本次读取的 `head` 只走**一遍**祖先链，建 `nodeId → {branchId, createdSeq}` 表，point 改查表。表只活在这一次 `checkedTimeline(snapshot.records)` 上；`head` 不同即另一份快照，不共用。链上的分支只扫自己前缀，**头不在这条链上的分支仍单独走自己的 `chain`**，所以「最大 `createdSeq` 且 `createdSeq ≤ node.seq`」的旧规则不变。

| 规模 | points | chain 步 | `safePoints` 中位 |
| --- | --- | --- | --- |
| B=187 | 22 | 4,114 → **187** | 0.393ms → 0.429ms（噪声带） |
| B=1351 | 161 | **217,511 → 1,351** | **7.425ms → 2.232ms** |
| B=2702 | 322 | 870,044 → **2,702** | **27.675ms → 4.261ms** |

改后每节点 0.00229 / 0.00165 / 0.00158 ms——**回到线性**。三档各 3 页逐字节相同；`npm test` 2502 / 0。

**已登记未改**：多分支时建表是「每分支前缀扫一遍」→ 数百分支叠在同一条头上是 O(分支数 × 链长)；当前无此量级。单页仍先物化整条链再切片（B=1351 的 2.232ms 里 `snapshot` 深克隆占 48%、`captureHistory` 占 68%）。

### 四套门禁（`0a480a5`）

| 套件 | 结果 |
| --- | --- |
| Python | **1632 passed / 1795 subtests / 0 failed** |
| TypeScript | **2502 passed / 0 failed** |
| Rust 默认 | **122 目标 / 1430 passed / 0 failed** |
| Rust `--features mcp` | **122 目标 / 1442 passed / 0 failed** |

### grok 独立评审 `0a480a5`：签通过，无阻断

- **对照方法**：以父提交 `07414b1` 的 `creatingBranch` 为对照，另按**改前规则重写一个 oracle**；27 组 `JSON.stringify` 逐字节相同，且改前的语义断言为 0（证明对照不是「改前已有这张表」）。
- **覆盖场景**：单分支三页与 `limit=1`；游标耗尽与越界 `nextPosition`；主干+B+C 多分支的 `kind`/归属；显式 `head` 截到 1/3 与 2/3（先读 B 再读 A，A 不变）；同 head 更大 `untilCommit`；不在路径上的 point 被省略（**没有静默变合法**）；`createdSeq` 晚于节点与相等时的归属。
- **表的作用域**：`creatorsOn` 的 `winners` 是局部 Map，`timeline.ts` **无模块级 Map**；每次 `safePoints` 都是新调用，无跨 `head`/`untilCommit`/`checkedTimeline` 的缓存。
- **拒绝语义**：改前改后的错误 JSON 逐字节相同且零 journal 写入；`invalid-cursor`、游标耗尽、`invalid-input`、`stale-branch`、`rewind-point-not-found` 全部保留；断链仍抛 `corrupt`，不跳过。
- **步数与耗时**（干净的 `/tmp` 夹具，无 fsync）：B=1351 归属链步 217,511 → 1,351、5.752ms → 1.514ms；B=2702 870,044 → 2,702、22.176ms → 3.537ms。**精确纠正**：改后单分支整个 `safePoints` 仍有 **5 次链走**（其余 4 次在既有的 `checkedBase`/默认 head/`visible`），B=1351 总步数 **6,755**，不是 1,351。归属表本身确实只有一遍。
- **多分支不重演事故**：反复 rewind 到尖端（200 分支 / 链长 203）→ 表只走 203 步，改前归属扫描 1,414,309 步 / 19.2ms → 改后 **1.08ms**；合成 800 分支叠在 1351 尖端 → 改前 2904ms → **57ms**，且**公开 `rewind` 无法把 800 个 head 同时写进这条可见链**。剩余代价是 O(分支数 × 该分支自己的链长)，乘的是分支数、不再乘 point 数。
- **回归**：`rewind`、`branch-*`、`timeline-*`、`input-list-reuse`、`loop-fact-path-reuse`、`safe-point-*` 共 **82 / 0**。

## 2026-11-15：真实事故 journal 上的最终对照（关闭「仅合成夹具」限制）

journal：`macro-hourly/f16b87f3-…`（现役 ori5 容器 `/data/runtime/` 下；交接文档所记隔离目录 `runtime-before-fix-20261113/` 实际不存在）。取回为 gitignore 的 `fixtures/macro-hourly/` 快照（journal 23,100,312 字节 + `.artifacts/`），**不进仓库**。注意：打开该 journal 需连同 `.artifacts/` 目录（`newresponse.readBody` 校验响应正文的 sha256 与字节数），且 channel 名 `macro-hourly`、principal `{solaris, macro-observatory, research}`、配置 `analyst`、模型 `primary/glm-5.3-flash`（contextTokens 1,000,000 / maxOutputTokens 131,072）须照 journal 装配——binding 哈希漂移不阻读（`compatible:false` 只进视图）。

实测（探针经公开入口 `defineLoopChannel`+`createAgentServer`+`openSession`，页 `listInputs({limit:200})` 返回 53 项；测量时 load 18–30，两组相近负载下依次执行；旧版为 `126ecc2^` 快照、新版为 `HEAD=4dfe5e6`）：

| 模式 | 修复前 | 当前 HEAD | 倍率 |
| --- | --- | --- | --- |
| 冷开 + 首次整页 | **151,587.7ms** | **133.7ms** | ~1,133× |
| 热读（5 样本） | 139,463.9–161,127.0ms | **1.574–2.092ms** | ~7×10⁴ |
| 追加一条 + 再读整页 | **168,879.0ms** | **51.7ms** | ~3,268× |

修复前每批约 100ms——正是 O(N²) 物化（1,525 批 × 每批逐值深克隆）在真实数据上的形状；事故报告的「单次 `listInputs` ≥47 分钟」发生在更大的负载与更旧的状态下，量级同族。修复后冷读 ~134ms、热读 ~2ms，与合成夹具（sol：14.96ms/0.676ms，21.6MB/1,351 批）同阶。

**附带确认（N1 的真实形状）**：`openSession` 冷开需读全部 4 个 artifact 正文（该会话 `.artifacts/` 共 64KB；历史更长的会话线性更多）——即冷开「读全部历史大响应正文」在真实数据上同样存在，与已登记的 N1 语义决策项一致。

## 2026-11-16：T6 实施记录（片 0/3/4 已验收，片 5 见文末）

- **片 0（测量协议，触发判定）**：探针 `typescript/test/cold-open-probe.test.ts` + 报告 `docs/reviews/t6-cold-open-probe-results-2026-11-16.md`。门跑前写死；形状 R 的 2B 由真实 journal（指纹验证 availableHash=boundHash 后）经公开写路径续写 12 轮至 2.0016×。**判定：触发 T6（并列绝对门）**——合并 E1 p95=272.3ms>250ms，2B 的 E1 95.4% 在 dense 重放（S2+S3）；主门比值 1.959>1.5 成立但绝对段 264.1ms≤500ms 未越；N1 门（S3 占比 13.9%）与字符串门（最大 46.2MB 解码）未中——片 2（根句子）与片 1（流式重放）不由本轮建立。
- **片 3（发布但不切读路径）**：`storage/journalIndex.ts`（不可变生成文件 `g/<sha256>.idx` + `manifest.json` 绑四样 + `classifySource` 源状态判定表）+ journal 写侧发布（canonical→index→manifest 顺序，1MiB/128 批阈值，`requestForcedPublication()` 片 5 钩子，close 补发布，faulted 不发布）。容器形态按 D1 取「不可变生成文件 + 小 manifest」并经裁决方确认。2627 测试全绿含 3 个真实 SIGKILL 窗口。
- **片 4（hydrate + 尾部等价）**：manifest 通过完整分类的 loop/generation 打开不再重放已发布前缀——前沿内值按行按需物化（行摘要核对 + valueDigest 对账 + DigestDrift 整体回退 dense），未发布尾部逐批走 dense decodeResponses；interactive/workflow 及一切失配整体回退 dense。差分 oracle/损坏矩阵/covered miss/驻留断言在 `typescript/test/journal-hydrate.test.ts`。`Session.adoptInputs` 改为 keys()+按 id 取值，只物化 `input:` 记录。
- **片 4 真实 journal 复测（5 对，B/2B 交替）**：冷开 E1 中位 B 140.7→**12.4ms**、2B 270.2→**16.6ms**（hydrate 臂 replay 段=0，分类 accept 尾部候选）；分组全量回归 24 组 2635 项 0 失败。
- **实施中发现并修复的两个缺陷**（记录为后续复查要点）：①探针 worker 守卫写在 `test()` 注册之后且不 `process.exit`——Node 26 直接执行测试文件会自动跑已注册 `test()`，worker 递归重跑整份文件并再 spawn，104 个进程同时存活造成宿主内存压力；修复=守卫前置于一切 `test()` 注册 + `process.exit(0)` + 不继承 `NODE_CHANNEL_FD`/`NODE_TEST_CONTEXT`。②dense 臂 close 会把 manifest 发布到文件末尾，hydrate 臂随后截掉末换行使前沿落到文件外，分类拒绝、复测退化为同路径自比；修复=hydrate 样本截尾后把前沿收回尾部两批之前（`retargetHydrate`）。
- **运行纪律**：全量 `npm test` 单进程曾造成极端内存压力；回归改为分组（≤8 文件/组、组间串行），探针单独跑并配 worker 数量监控。此纪律写入探针文件头注释。
- **片 5（rewind 同代发布，grok-4.7-fast 实施）**：`timeline.fork` 在四记录 `commitChanges` 前调用 `requestForcedPublication()`，rewind 批进入生成文件与 state 折叠、manifest 前沿越过 rewind 批；`replay` 幂等路径不置位。新测试 `typescript/test/rewind-publication.test.ts`（8 项）：rewind 后冷开 hydrate 与 dense 逐字节相同、空分支共享 head 不被合并、回执幂等零 journal 写入、rename 两侧崩溃窗口（真实子进程 kill）恰一次接纳、发布后 rewind 批在折叠内、回退后读取不触 A4 正文（residency）。复测无回归：B 136.8→12.8ms、2B 265.1→15.9ms。全量分组回归 25 组 2643 项 0 失败。
- **T6 第一版验收状态**：TS 侧片 0/3/4/5 完成（片 1/2 未由本轮门建立，维持不做）。已知边界：interactive/workflow 打开仍走 dense（打开期读整历史，属既有行为）；同长度同 mtime 前缀中间改写是单写者已知残留（读取时摘要不符回退 dense）。**Python/Rust 镜像未做**——T6 为语言内 change，跨语言移植由实现 session 另行排期（禁按语言打包派发）。

## 2026-11-16（续）：三语言收口、ori5 缺陷落地与文档同步

- **Python/Rust T6 镜像已完成**（上段「未做」已被本日工作取代）：Python `python/openspec/changes/journal-publication/`（1666→1682 项全绿；child 会话索引已收窄，打开期已闭合正文 0 字节）；Rust `rust/openspec/changes/journal-publication/`（1473 项全绿；驻留收窄后 hydrate 41ms vs dense 207ms；`target/` 已清、Cargo.lock 保留）。Rust 已知边界：workflow 通道仍整份克隆；`conversation:child:` 形状仍整份解码。
- **ori5 transport 缺陷双路研判并落地**：sol/grok 独立报告（`docs/reviews/ori5-transport-defects-analysis-{sol,grok}-2026-11-16.md`）一致——归因诊断立项（三语言 `transport-attribution-diagnostics`：七类封闭来源枚举、默认 stderr 单行 ≤256B、不导出包根/crate 根、attempt 形状与 secrets 边界零变化）；`retryable` 轮内重试不立项。TS 初版经双路评审修三缺陷（补非 SSE 两路、禁 `Error.name`、收回包根导出）；Python/Rust 镜像同标准。测试：TS transport 16、Python 1682 全量、Rust 1473 全量。
- **宿主侧缓解（macro-observatory）**：裁决 A——失败轮 stderr 告警（`retryable` 经同 requestId 幂等 `submit+wait` 读公开分类）；补偿提交因 loop 单外部输入 `input-limit` 409 不可行，另起 generation 留作业务需要时的升级路径；120 项测试过。
- **审计收口**：`factRead.mapKey`「同尺寸改写→静默丢行」**证伪**（论证入模块注释 + `test/fact-location-cache.test.ts` 生产路径钉子）；N2 残留实测线性（B/2B 单页 2.57→5.18ms，`snapshot({seqs})` 克隆占 52–54%），无超线性、不立项。
- **最终回归**：TS 分组 2660/0（deadline 时序断言改为不变量断言后三连绿）、Python 1682/0、Rust 1473/0；TS 探针复测 hydrate 12–17ms 维持。
- **文档同步**：04-storage §4.1 补派生读索引授权边界与两处冷开措辞、16-timeline §16.1 更新、native-sdk-audit 加日期注记（历史不改写）、development.md 退役脚本加时效注、typescript/README 片 4 化、12 个模块 README 修正（断链/文件介绍）、实施矩阵新增本节。**全部未提交**；版本 0.1.0 不变；`docs/prd/*` 与 `examples/macro-observatory/{docs,vendor,package-lock.json}` 为另一 session 未提交工作，未触碰。
