# 设计：interactive 空闲边界手动压缩（I-04a）

本设计供 TypeScript、Rust、Python 三套原生 SDK 实施与评审。公开控制入口、能力位、互斥矩阵、授权与恢复规则以[交互通道增量](specs/interactive-channel/spec.md)为准，与 W-05 阻塞压缩的触发边界衔接见[工具对话增量](specs/tool-conversations/spec.md)。本项排序在[历史召回](../recall-compacted-history/design.md)（B 波）已交付之后。

## 1. 职责切分与所有权

| 所有者 | 读入 | 产出与持久化边界 |
|---|---|---|
| Session 视图与能力投影 | 通道类型（`kind`）与已提交状态 | 在 `SessionView.capabilities` 公开 `manualCompact`（`interactive` 为 `true`，`generation`/`workflow`/`loop` 为 `false`）；在途手动压缩期间使 `whenIdle` 等待其停稳 |
| 空闲控制准入层（与 `submit`/`rewind`/`rebind` 共享串行边界） | `{operationId, expectedHead}`、当前分支状态、空闲判据、实现兼容性与当前 `configure`/`execute` 授权 | 校验身份格式、幂等/冲突、`expectedHead`、空闲与实现兼容；无可压缩范围直接提交 `noop` 回执，否则原子提交 `pending` 手动压缩记录并冻结当前分支默认 `main` 模型/预算/期限配置 |
| 压缩选区与摘要执行层（复用 W-05） | 固定分支快照 `{branchId, head, untilCommit}`、既有已采用压缩、`keepRecentTokens`、冻结摘要模型与 B 波 `recall` 过滤规则 | 选取合法闭合旧前缀、保留固定层与输入原文、发起最多两次 `attempt` 的无工具 `summary` 请求；对候选执行五节结构、`[ref:ID]` 引用与严格缩短校验 |
| 采用提交与显式恢复层 | 已保存候选或未完结手动压缩记录、停止决定、当前 `execute` 与原材料 `read` 授权 | 采用前复核停止与全部必需来源及原具体 `prepared` 资源；通过后单批提交分支压缩采用记录与 `adopted` 回执；崩溃恢复遇到已存候选时直接校验并采用，**绝不重新采样** |
| B 波 `recall` 与后续主轮准备层 | 分支当前已采用压缩记录（不区分由 W-05 阻塞或 I-04a 手动产生） | 下一个 `interactive` 主轮冻结首个 `answer` 时自动识别手动采用区间，按 B 波合同注入 `recall`（及必要 `read_artifact`）与固定指引 |

## 2. 为什么能力位落在 `SessionView.capabilities` 而非 `session-configuration`

- `session-configuration` 的职责是宿主按通道开放的**每输入可选参数**（`GET/PUT /configuration` 的 `options`/`values`），不承载通道控制能力标志。
- 与 `timeline-branches` 的 `capabilities.rewind` 及 `docs/design/runtime/08-context-budget.md` §8.7 的预留保持一致，`manualCompact` 作为布尔能力位公开于 `SessionView.capabilities`：`interactive` 固定为 `true`，`generation`/`workflow`/`loop` 固定为 `false`。
- 空闲手动压缩在接纳边界只读读取并冻结当前分支的 `session-configuration` 默认选择（`main` 的模型、采样/输出上限、`limits.timeoutMs` 及 `implementationHash`），不修改已保存的 `configuration.values`，后续 `PUT /configuration` 也不得影响已在途的手动压缩。

## 3. 共同控制协议、幂等与空闲互斥矩阵

### 3.1 请求与响应形状

共同 HTTP 协议路径为 `POST /channels/{channel}/sessions/{sessionId}/compactions`（三语言 SDK 提供同义原生方法）：

- **请求体**：`{operationId, expectedHead: {branchId, head}}`，拒绝未知字段。
  - `operationId` 沿用与 `requestId`、`rewind.operationId` 相同的身份格式：`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`，非法值返回 400 `invalid-request-id` 且零写入。
  - 非 `interactive` 通道返回 400 `unsupported-capability`。
  - `expectedHead` 必须同时包含合法的 `branchId` 与 `head`；若当前会话尚未建立分支/历史，或与当前分支的 `{branchId, head}` 不一致，返回 409 `stale-branch` 且零写入。
- **回执形状**：`{operationId, branch: {branchId, head}, status, commitSeq, reason?, compactionRef?, coveredRange?}`：
  - `status` 取值：`adopted`（摘要已校验并采用，含 `compactionRef` 与覆盖原始区间端点）、`noop`（无非空可压缩闭合前缀，如 `reason: "nothing-to-compact"`，零模型采样）、`failed`（摘要源超预算、候选校验不通过、授权拒绝或模型失败，保留原历史与原采用）、`cancelled`（被显式取消中断）、`blocked`（执行或材料读权暂不可确认，等待显式 `recover`）或进行中状态。
  - 首次新 `operationId` 受理/完成返回 201（或按控制入口首次创建回执 201）；同 `operationId` + 同 `expectedHead` 的幂等重试经当前 `read` 权限复核后返回 200 及原操作当前/终态回执，不重做、不隐式恢复；同 `operationId` + 不同 `expectedHead` 返回 409 `compaction-id-conflict`。

### 3.2 空闲互斥矩阵

手动压缩与所有状态变更控制面共享同一 session 串行提交边界：

| 到达操作 | 会话已有活动/排队/收尾工作时 | 另一手动压缩在途（未终结）时 | 手动压缩已完成（`adopted`/`noop`/`failed`/`cancelled`）后 |
|---|---|---|---|
| `compact`（新 `operationId`） | 409 `compaction-busy`，零写入 | 409 `compaction-busy`，零写入 | 正常按最新分支状态与既有已采用压缩竞争准入 |
| `compact`（同 `operationId` + 同 `expectedHead`） | 若该 ID 已存在则按当前 `read` 幂等返回原记录；否则 409 `compaction-busy` | 按当前 `read` 返回该在途操作当前状态（200），不重复派发 | 按当前 `read` 返回原终态回执（200），零采样 |
| `submit`（`followUp`/`steer`/`interruptAndSend`） | 按既有 `interactive` 规则处理 | **409 `compaction-busy`，零写入**（不排队、不隐式打断手动压缩） | 正常接纳新主轮，并继承已采用的手动压缩范围 |
| `rewind` | 409 `rewind-busy` | **409 `rewind-busy`，零写入** | 正常按空闲 `rewind` 规则竞争准入 |
| `rebind` | 409 `session-busy` | **409 `session-busy`，零写入** | 正常按空闲 `rebind` 规则竞争准入 |
| `cancel`（session 级取消） | 按既有停止优先规则处理 | **允许**：持久保存停止决定，中止在途采样并收尾为 `cancelled`，原历史与原采用不变 | 返回已空闲/原结果，不撤销已提交采用 |
| `close` / 只读查询（`messages`/`usage`/`view`） | 按既有规则处理 | 允许：`close` 保留检查点供 `recover`；查询不隐式恢复且不改变历史 | 正常返回 |

此外，在途手动压缩与 `PUT /configuration` 不冲突于既有历史，但新配置仅作用于之后接纳的输入或后续新压缩，绝不改写已在途手动压缩的冻结配置；`implementation.compatible === false` 时拒绝接纳手动压缩（409 `implementation-incompatible`），不绕过显式 `rebind`。

## 4. 复用 W-05 选区、原文保留、验证与采用纪律

1. **选区完全对齐 W-05**：
   - 仅处理当前分支主 conversation 固定快照 `{branchId, head, untilCommit}` 内的已提交历史。
   - 固定层（系统护栏、通道/角色指令、工具声明、预选技能正文）永不压缩；
   - 被覆盖区间内全部已接纳外部用户输入原文按原身份与原顺序保留（不改写、不冒充新 user/system 指令）；
   - 按 `keepRecentTokens` 保留近期完整闭合尾部，切点严格落在已闭合步边界；若历史中已有早先已采用压缩 `S1`，则沿 W-05 滚动扩展规则以 `S1` 投影叠加 `S1` 之后至新切点的闭合原文作为本次摘要输入，采用后新摘要 `S2` 替换完整前缀，不叠加旧摘要块；
   - 沿 B 波过滤规则跳过系统 `recall` 声明与回执，不将 `summary`/`ask`/`recall` 私有消息混入业务前缀。
   - 若选出的可压缩前缀为空或未扩展过现有已采用区间，**不发起模型采样**，直接提交 `noop`（`nothing-to-compact`）回执。
2. **无 `replacement` 主请求时的校验与采用**：
   - 摘要采样为独立无工具 `summary` 请求，使用接纳时冻结的默认 `main` 模型与采样参数，最多两次 `attempt`（与 W-05 `SUMMARY_ATTEMPTS = 2` 一致）。
   - 候选校验复用 W-05 全部规则：正常结束、非空、无工具调用、恰含且仅含五节（任务与约束、事实与证据、已完成动作、未决问题、当时的工作位置）、全部引用为 `[ref:ID]` 且指向本次源范围登记的既有 ID。
   - 缩短检查：由“新摘要 + 程序保留的被覆盖输入原文 + 来源说明（含适用 B 波召回固定提示）”组成的完整替换块，其投影体积必须**严格小于**被替换原始范围（含旧摘要若为滚动扩展）的投影体积。
   - 原子采用：校验与采用前权限复核通过后，在同一持久提交批次中写入分支压缩采用记录（含原始区间端点、来源闭包、原生产者定位）及该 `operationId` 的 `adopted` 回执。**不创建伪造的主 turn 或 `replacement` 模型请求，不删除原消息，不改变 `branch.head`，也不额外制造伪安全点**。
   - 失败收束：摘要输入超摘要模型预算（`context-budget`）、候选格式/引用无效或未缩短（`compaction-rejected`）、或两次 attempt 均失败时，保留原历史与既有压缩不变，不得追加修复摘要采样。

## 5. 分阶段授权设计

不新增授权 `action` 词汇，复用 `session-service` 既有词汇表 `{configure, execute, read, cancel}`：

1. **接纳阶段**：
   - 校验主体归属；
   - 校验 `configure`（控制空闲会话上下文状态，与 `rebind` 和 `PUT /configuration` 对齐）；
   - 校验即将冻结的当前分支默认 `main` 模型的 `execute`（该操作将触发真实模型采样与费用消耗）；
   - 若为已有 `operationId` + 同 `expectedHead` 的幂等重试，则按当前 `read` 返回既有记录，不额外要求 `configure`/`execute`；
   - 授权拒绝 → 403 `forbidden`（零写入）；授权不可确认 → 503 `authorization-unavailable`（零写入，不占用空闲互斥）。
2. **采样前与重试/恢复派发前**：
   - 先检查已保存停止决定与原期限（停止优先）；
   - 复核冻结摘要模型的当前 `execute`、当前分支目标历史的当前 `read`、以及被覆盖原始区间内全部必需来源（`sources` 与原产出工具的具体 `prepared` 资源，覆盖 A 波读页、B 波召回与 E 波交接谱系）的当前 `read`；
   - 明确拒绝 → 持久保存授权失败终态并释放空闲互斥，零模型发送；
   - 不可确认 → 检查点保持 `blocked`，零模型发送，等待显式 `recover`。
3. **采用前（含崩溃后复核已存候选）**：
   - 先核对停止决定、原期限与当前分支仍未被外部改写；
   - 再次复核被覆盖区间全部必需来源与原具体 `prepared` 资源的当前 `read`；
   - 明确拒绝 → 丢弃候选、保存授权失败终态，原历史与原采用不变；
   - 不可确认 → 保持 `blocked`（保留已存候选不重采样），待授权恢复后由 `recover` 继续采用。

## 6. 崩溃恢复纪律（已存候选校验后采用不重采样）

| 持久边界 | 冷开与显式 `recover` 行为 |
|---|---|
| 接纳批次未完整落盘 | 尾部修复丢弃未提交批次；冷开零派发，会话保持原空闲态 |
| `pending` 手动压缩已落盘，尚未冻结或派发 `summary` 请求 | 冷开零派发；显式 `recover` 按原 `operationId`、原冻结配置与原期限继续构造并派发同一 `summary` 请求（至多 2 次 attempt），不建第二条记录 |
| `summary` attempt 已登记，但 `result` 尚未持久化 | 冷开零派发；显式 `recover` 沿原 `summary` 请求与剩余 attempt 额度继续，保留已观测 usage，不重置原期限 |
| **`summary` `result` 已持久化，但采用记录尚未提交** | 冷开零派发；显式 `recover` 直接读取已存候选，复核停止/期限/当前材料 `read` 授权与五节/引用/缩短规则；通过则直接原子提交采用并收尾为 `adopted`，**绝不重新采样**；不通过则丢弃候选并收尾失败，不追加二次采样 |
| `adopted` / `noop` / `failed` / `cancelled` 已提交但响应丢失 | 冷开后同 `operationId` + 同 `expectedHead` 重试直接按当前 `read` 返回原回执（200），零采样 |
| 取消决定先于候选采用提交 | 停止决定优先；迟到候选或错误只做有限收尾，绝不替换上下文 |

## 7. 与 B 波 `recall`、分叉及用量统计的联动

- **B 波 `recall` 联动**：手动压缩提交的采用记录与 W-05 采用记录具有同一逻辑结构（分支路径、固定历史端点、被替换原始区间、来源闭包及原生产者定位）。之后在该分支接纳的新 `interactive` 主轮准备首个 `answer` 时，上下文投影看到当前已采用压缩，自动按 B 波合同注入 `recall`（及必要 `read_artifact`）与固定用法指引；模型可立即按问题检索或按 `ref` 精读被手动压缩收起的原始 `assistant`/`tool` 正文，并继续通过 `read_artifact` 读完原工具的 `p1.` 附件。后续再发生 W-05 阻塞压缩或再次手动压缩时，按 B 波滚动采用规则使旧精读引用失效（`recall-not-found`）。
- **分支与 `rewind`**：手动压缩不改变不可变原始消息链与逻辑 `branch.head`。从更早安全点 `P`（提交早于本次手动压缩）`rewind` 建立的新分支，遵循 `timeline-branches` 既有规则，不继承截点之后才采用的手动压缩；在当前分支继续提交新主轮并收尾形成新安全点 `P_next` 后，`P_next` 包含该手动采用，后续从 `P_next` 分叉将自然继承。
- **用量统计协同**：手动压缩的 `summary` 请求不隶属于任何业务输入 `requestId`，因此其真实 `attempt` 归入 session 级 `GET /usage` 的 `totals`、`byModel`、`byPurpose.summary`，且不污染之前或之后任意单条输入的 `GET /usage?requestId=...`。`byOrigin` 按专用值 `manual-compaction` 归组，操作归属见[用量增量](specs/usage-statistics/spec.md)。无 replacement 的同批采用及创建链可见性见[分支增量](specs/timeline-branches/spec.md)。

## 8. 语言实现映射与拟议 Schema 影响

三套原生实现各自在以下对应模块落地本设计：

- **TypeScript**（[原生规范](../../../typescript/openspec/specs/native-runtime/spec.md)）：`core/surface/views.ts`、`core/context/compaction.ts`、`core/execution/compaction.ts`、`session/session.ts`、`session/summaryResume.ts`、`session/branchAdmission.ts`、`session/idle.ts` 与 `session/recall.ts`。
- **Python**（[原生规范](../../../python/openspec/specs/native-runtime/spec.md)）：`core/surface/views.py`、`core/context/compaction.py`、`core/execution/compaction.py`、`session/session.py`、`session/admission.py`、`session/idle.py` 与 `session/recall.py`。
- **Rust**（[原生规范](../../../rust/openspec/specs/native-runtime/spec.md)）：`core/surface/views.rs`、`core/context/compaction.rs`、`core/execution/compaction.rs`、`session/admission.rs`、`session/rebind.rs`、`session/driver.rs` 与 `session/recall.rs`。

拟议共同 Schema 影响：`interactive-channel@0.2.0` 与 `tool-conversations@0.2.0`（及协同评估的 `usage-statistics@0.1.0`）拟在三语言全部完成验收并合入发布时统一递增次版本，本提案阶段不修改现行版本映射。[治理合同](../../specs/multilanguage-sdk/spec.md#requirement-共同数据契约显式版本化) · [任务清单](tasks.md)

## 实现裁定（gemini-4-carbon 与 gpt-6.2-astra 独立判定一致）

1. **入口与序列化**：SDK `SessionHandle.compact({operationId, expectedHead})`（回执带 `created`），HTTP 路由落在参考交付层（201/200）。校验序：kind≠interactive→400 unsupported-capability → 严格键集/ID 正则/expectedHead 形状 → 既有 `compaction-op:<operationId>` 同参经 read 幂等 200、异参 409 compaction-id-conflict → 新 ID 经 configure + 当前分支 main 模型 execute（403/503 零写入）→ **宿主回调返回后的同一同步无 await 提交段**重检同 ID 重入、head/分支一致（409 stale-branch）、实现绑定（409 implementation-incompatible）与 openWork（409 compaction-busy）后原子 append。未终结手动压缩并入 `openWork`/`whenIdle`（自动令 rewind→rewind-busy、rebind/delete→session-busy），submit/steer/interruptAndSend/新 compact 在重放判定后与最终 append 前拦截报 compaction-busy。`capabilities.manualCompact` 按初始化冻结的 `session.kind==='interactive'` 纯投影派生（不改写 session 初始记录，保旧卷兼容与 recall 实例摘要）。接纳时把当前分支 main 模型/采样/timeoutMs/boundHash/sources 冻结进操作记录。反例钉子：同步 authorize 回调内重入 submit/compact 仍须被最终同步提交边界严格串行。
2. **持久形状（双记录最小扩展）**：新增控制/回执记录 `compaction-op:<operationId>`（status∈pending/blocked/noop/adopted/failed/cancelled、expectedHead、branch、冻结配置、commitSeq）；范围与摘要**完全复用** CompactionRecord（键 `compaction:manual:<operationId>`，`source="manual:"+operationId`，新增与 replacement 互斥的 `adoptedOp` 标记）、`request:<summaryRef>`（purpose=summary、summaryFor=manual:opId）与 attempt。空闲采用提交：绕过 decorateTimeline 直接 journal.append 单批原子写 adoptedOp 的 compaction 记录 + adopted 回执，不写 node/point/turn、不造伪 replacement 请求、不动 branch.head。投影拾取：projectMessages 对 adoptedOp 记录直接由 summary result + replacementMessages + RECALL_HINT 构造同形替换块（turn/recall 零新增分支）；关键补齐在 captureHistory/path——把「在 nodes 链上且末节点 targetBranch===op.branch 或后继节点创建分支为 op.branch」的手动压缩非节点批次 seq 并入 range.seqs（不判创建分支则 rewind 前安全点分支误继承）。钉子：手动采用后 head/safePoints 不变、同分支二次 compact 命中→noop、新主轮自动采用并注入 recall/read_artifact、滚动 previous 连续演进且旧 recall 引用失效、P2 直接 rewind 不继承/P_next rewind 继承。
3. **采样归属**：三语言冻结 `purpose="summary"`、`origin="manual-compaction"`、`owner={operationId, conversationKey:'conversation'}`（无 submissionId/turnId）与 summaryFor 双向校验；计入 session 级 totals/byModel/byOrigin/byPurpose.summary，绝不落入单输入 usage（含 operationId 与业务 requestId 同名反例）；maxModelCalls 不计入输入树共享配额，仅自身单逻辑请求 + 2 次 attempt 上限。归属闭包校验（usageScope/activity/requestMaterial）识别该 origin 的操作链。反例钉子：空 owner 或借 interactive-turn+空 owner 会 corrupt-session 或污染输入统计。
4. **noop 与取消**：noop 判定在接纳的同步串行段内：过 configure+execute+空闲+head 校验后，固定快照纯同步算 closedRange（空历史/全在保留尾部/未越过 previous.to）→ 单批写 noop 零采样零材料 read；选出非空 span 但摘要源超窗 → failed:context-budget 不得混作 noop。取消：无 turnId 且无活动主轮的 session.cancel 定位未终结手动压缩，check('cancel') 后单批写 `{id:'stop', value:{status:'cancelled', operationId,…}}` + op(cancelled)，abort 在途采样、有界等待、残留 pending attempt 收 stop-unknown，双重丢弃迟到候选；**stopAddresses 必须排除 operationId 型 stop**，否则下一条业务输入误判自死。钉子：三 noop 场景、源超窗 failed、在途取消迟到候选不采纳且下一轮正常 submit 跑通、带 turnId 的 cancel 不误杀。
5. **恢复矩阵**：冷开/只读/同参重投零派发；recover() 先结算 stop.operationId/deadline，再验 boundHash+execute 后按五断点：①op 已落无 summary 请求→补冻唯一 summary；②已冻无 attempt→复核权限（403→failed:forbidden，503→blocked 零发送）后从 1 号派发；③attempt#k pending→先 stop-unknown 关 k 保留 usage，k=1 才发 #2，k≥2 直接收尾；④**候选已存→零模型调用**，复核通过单批采用（503→保留候选维持 blocked；恢复后二次 recover 直接采用，总 attempt 恒 1）；⑤已采用→重投经 read 幂等 200 原回执。钉子：五断点逐一注入+半行截断、④二次 blocked 变体 attempt 恒 1、在途/blocked/终态的同异参重投 200/409。
