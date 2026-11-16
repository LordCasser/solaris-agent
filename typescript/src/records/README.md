# records：已提交事实的解释层

records 是持久记录的语义规则族:归属与绑定解析、校验、timeline 结构与分支事实、各 channel 的记录形状。它解释"这些字节意味着什么",字节本身归 [storage](../storage/README.md)。

## 架构位置与职责边界

本层冷重放可重建、不持运行态,依赖方向只从本层流向消费方:
- [core/context](../core/context/README.md) 与 [core/surface](../core/surface/README.md) 读它派生视图,[session](../session/README.md) 在提交边界调用它的校验。
- 它不定义物理索引与不可变编码,也不执行 rewind 等 session 命令;
- 运行态、worker 与授权状态都不在此。

扩展阅读:[arch_example/records/README.md](../../../arch_example/records/README.md);共同合同:[timeline-branches](../../../openspec/specs/timeline-branches/spec.md)。

## 当前能力

F6 起承载第一份跨模块记录语义:
- **workflow 检查点记录**([checkpoint.ts](checkpoint.ts));
- F8 增加 **loop 调度记录**([loop.ts](loop.ts));
- F9-1 增加 **timeline 分支记录与派生索引**([timeline.ts](timeline.ts));
- A13-TS1 增加 **attempt 键身份**([attempt.ts](attempt.ts));
- S4 增加 **answer step 闭合前缀**([closure.ts](closure.ts));
- close-contract-gaps C 增加 **实现绑定记录**([binding.ts](binding.ts))。

### 实现绑定记录(`binding.ts`,close-contract-gaps C)

journal 键 `binding`,快照形状 `{boundHash, availableHash, boundAt}`(三者均为非空字符串)。
- 创建批写入首存快照(boundHash=创建时 availableHash);
- 每次 rebind 在同名键下追加新 revision——`Journal.records` 读最新、`versions()` 保留含初始在内的全部历史,旧记录不被覆盖。
- `bindingRecord(availableHash, at)` 是唯一构造点;
- `checkedBinding` 做回放校验,非对象或任一字段缺失/非字符串/空串一律 corrupt-session 503。
- 哈希值本身由 server 装配期计算([server/implementation](../server/README.md)),本模块只定义记录形状与校验。


- **检查点形状**:
  - `workflow` 记录 `{state, saved, investigations, requests, revision, inputRef?, scope?, progress?}`,其中 `saved[顺序键]` 是阶段结果、`investigations[key]` 是 `{conversationKey, status: active|completed|failed, candidate?|code?}`、`requests[key]` 是 `{status:'completed', text, responseRef?}`，显式引用只由实际直接采样者传入；
  - 未传引用的旧 caller 保持原形状、`revision` 每次提交递增。
  - continuation 克隆固定截点的 state/saved/maps/revision 并分配新 scope;
  - 同一 journal id 覆盖式追加,恢复从所选分支版本取锚。
  - loop 轮记录额外携带 `round`(轮序,正整数)与 `schedule`(`{source, scheduledAt, deadlineAt?}`,由服务写入的可信调度事实),普通 workflow 两者都没有。
- **业务投影与回调副本**：
  - 检查点可选私有 `progress?:unknown` 保存已提交业务 details，null／false／0 按键存在保留；
  - 它不属于公共 `WorkflowProgress`。
  - `callbackView(record)` 只剔除此字段再复制普通 JSON，其余字段（包括 inputRef、continuation.scope、loop round／schedule）原样保留，供 progress 与 advance 共用；
  - revision spread 与 continuation 克隆保留投影，不执行宿主回调。
- **调查记录键的 scope**:
  - `investigationKey(key, scope)` 给调查 conversation 记录 id 加 scope 前缀——普通 root workflow 为 `conversation:investigation:<key>`,loop 第 n 轮为 `conversation:investigation:r<n>:<key>`,显式 continuation 为 `conversation:investigation:<UUID>:<key>`。
  - checkpoint 可选 `scope` 必须是现有 UUID helper 的短 UUID,`scopeOf(record)` 优先返回它,否则按 loop round 或空 scope;
  - `scopedKey` 反向取出 stable key。
  - 检查点 map 键仍是 stable key,继承 investigation 条目保留原 conversationKey,只有新建/重试的调查使用新 scope,不覆盖祖先身份。
- **当前输入归属**：
  - 可选 `inputRef` 是当前拥有 checkpoint 的 canonical input，不是缓存采样来源。
  - `bindInput(record, requestId, expectedPrevious?)` 校验后复制完整记录，不增加 revision、不调用宿主；
  - normal（`expectedPrevious === undefined`）首次绑定或核对已有值，continuation 仅对已有字段核对固定 head 选中的 source input 后重绑定，legacy 缺字段保持。
  - `checkedRecord` 以 own field 区分缺失和坏值，显式 undefined、null、空串及非字符串均为 corrupt-session 503。
  - 初始 workflow／loop checkpoint 不预填，只有新成功直接缓存随原批绑定；
  - 缓存命中不补写。
- **调度形状**:
  - `loop` 记录 `{anchorAt, intervalMs, nextAt, active, rounds, first, stoppedAt?, blocked?}`。
  - `active` 是仍持有调度的轮 requestId(无则 null),`rounds` 已接纳轮数,`first` 首次外部轮的 requestId,`stoppedAt` 停止瞬时,`blocked` 阻塞原因码。
  - 首次接纳前的会话级停止是另一形状 `{stoppedAt, rounds:0}`,没有锚点、间隔、下一时点或 input 身份。
- **固定时点算术**
  - (`loop.ts`):`point(anchor, interval, index)` 给出锚点加整数倍间隔,`passedPoint` 取某瞬时之前(含)最近时点(迟到唤醒),`nextAfter` 取**严格晚于**某瞬时的第一个时点(被跳过的点不再返回),`later` 只允许 `nextAt` 前移,`requestId(instant)` 为保留前缀加时点毫秒。
  - `firstRecord`/`admitted`/`settled`/`stopped`/`blocked` 是各调度的下一修订;
  - `settled` 用收尾瞬时算下一时点,`stopped` 在其上记 `stoppedAt` 并冻结 `nextAt`;
  - `stoppedUnadmitted` 只构造首次接纳前的 `{stoppedAt, rounds:0}`。
- **助手**:`initialRecord(state, round?, schedule?)`(revision 0)、`withSaved`/`withInvestigation`/`withInvestigations`/`withRequest`(每次返回下一个 revision)、`validKey`(稳定 key 形状,`invalid-workflow-call`)。
- **重放校验**:
  - `checkedRecord` 校验对象形状、三个 map、
  - `revision` 为非负安全整数、
  - 每个调查条目状态词表与 `completed` 必带 `candidate`、
  - 每个缓存请求为 `completed`+文本，
  - 显式存在的 `responseRef` 必须为非空字符串（包括 own undefined 在内的坏值为 corrupt-session 503），
  - 引用归属与正文一致性由 storage 核对,
  - 并校验可选 `scope` 为 UUID、
  - `round`(正整数)与 `schedule`(`scheduledAt`/`source` 字符串,`deadlineAt` 可选字符串);
  - `checkedLoop` 校验调度记录各字段类型与 `intervalMs`/`rounds` 为正整数;
  - `rounds === 0` 只接受恰好 `{stoppedAt, rounds}` 且 `stoppedAt` 为非空字符串,多出锚点或 input 身份即损坏。
  - 偏差一律 `corrupt-session` 503。

### Timeline 记录与派生索引(`timeline.ts`,F9-1)

**只做记录层**:记录形状、构造器、冷重放校验与派生索引。safePoints/rewind/continuation 三个操作本身、以及读路径的过滤调用方都不在此(归 F9-2/F9-3);F9-2 只在本层**新增**了分叉边界判定 `safePoint`/`hasOpenWork` 与计数形状 `OpenWork`——纯函数,接调用方在同一份快照上取好的计数,本层不读 session。

- **四种记录**:
  - `node:<nodeId>` `{nodeId, parent, seq, depth}`(出生即固定,不再追加);
  - `branch:<branchId>` `{branchId, head, baseHead, createdSeq, frozen?}`;
  - `point:<pointId>` `{pointId, nodeId, kind}`(kind 为 `interactive-start`/`interactive-turn`/`workflow-start`/`workflow-checkpoint`);
  - `current` `{branchId, head}`(切换即重写这一条)。
- **构造即守不变量**:
  - `newNode` 要求 `parent.seq < seq` 并按 `parent.depth + 1` 定深度(根 depth = 1),越界 `invalid-change`;
  - `newBranch` 求 `createdSeq` 为正整数;
  - `withHead` 对 `frozen` 分支抛 `invalid-change`(冻结才是 rewind 不可逆的保证);
  - `freeze`/`newPoint`/`newCurrent`/`pointKind(channel, first)` 各返回一条新记录,不持状态、不做 I/O、不 async。
- **跨记录不变量在重放校验里**:id 之间的引用(`branch.head`/`baseHead`/`point.nodeId` 指向存在的 node、`baseHead` 在本分支路径上、`current` 指向未冻结分支且等于其 `head`)需要同时看见其余记录,故由 `checkedTimeline` 承担,构造器只守单条记录能判定的部分。
- **`checkedTimeline(records)`**:
  - 接受 journal 的 `ReadonlyMap<string, unknown>`(其他 id 前缀的行原样忽略),校验四种形状的字段集合(未知字段即损坏)、journal key 与记录 id 一致、正整数、词表,再校验全部跨记录关系。
  - 有 node/branch/point 却没有 `current` 也是损坏——否则默认读会退化成"全部可见"。
  - 偏差一律 `corrupt-session` 503。
  - 索引持读入批次的副本,后续批次不改变已建索引。
- **`chain(index, head)`**:根在前的祖先链,`parent` 断开或有环都报 `corrupt-session`。
- **`visible(index, branchId?, head?)`**:
  - 返回 `{branchId, head, nodes, seqs, baseSeq, untilSeq}`,**归属判据是 `seqs`——祖先链各 node 的 seq 集合**,不是连续窗口。
  - A1..A4 从 A3 分叉出 B 再产生 B4 时,B 的 `seqs` 是 `{1,2,3,5,6}` 而窗口是 `[1,6]`:窗口会把 A4(seq 4)包进来,集合不会,spec 要求"A4 不进入 B 的模型上下文或业务进度"。
  - `baseSeq`/`untilSeq` 只是粗界(可用于快速预过滤),**单独使用会错**;
  - F9-3 起所有读路径必须测 `seqs`。
  - 无分支记录的 session 返回线性默认(`branchId`/`head`/`seqs` 皆 null、不过滤任何提交),**不虚构 `main`**;
  - 未知分支或落在该分支路径外的 head 返回 null,由读路径报自己的公开错误。

### Attempt 键身份(`attempt.ts`,A13-TS1)

- **键形状**:
  - `attempt:<requestRef>:<number>`——request 引用与 attempt 序数共同构成身份。
  - journal 的 `records` 按 id 后写覆盖,重试若仍用 `attempt:<ref>` 会静默覆盖第一条 attempt(静默少计),因此序数必须进键。
  - `attemptKey(requestRef, number)` 是唯一构造点;
  - `parseAttemptKey(id)` 从**最后一个** `:` 分离引用与序数(引用本身含 `:` 仍能分离),空引用、非规范正整数序数或非法形态返回 null,由读取边界报 corrupt-session。
- **旧键兼容**:`attempt:<requestRef>`(无后缀)仍可读——序数只从记录 `number` 取、不做键一致性校验。它只覆盖 0.1.0 已持久旧卷;全部写方(session 三处与 workflow 的 `commitSample`)已切换后缀键(见 [session](../session/README.md)),新写方一律用后缀形态。
- **混键身份裁决**:同一 `(requestRef, number)` 同时出现旧键与新键(代码版本切换时恰有在途 attempt)时,新键为准;旧 pending 视为被取代、不计入聚合;两条终态且值不同 → corrupt-session,不静默择一。`uniqueAttemptForms` 是 usage/activity 共用的唯一裁决入口,同一身份只计一次。
- **按请求列出 attempt**:`requestAttempts(records, requestRef)` 返回同一冻结请求的全部权威 attempt,按序数从旧到新排序。读者的用途是「这条请求的最后一次发送判定了什么」(恢复重放已判定的失败、已保存的成功答案、崩溃遗留的 pending),因此顺序取自键里的序数而不是物理行序,混键仍由 `uniqueAttemptForms` 去重。
- 本模块只拥有**键身份**,不校验 attempt 记录字段:记录形状与构造仍在 [core/model](../core/model/README.md) 并携带 `usage`/`finalFields`(A13),重放侧只按 `status==='pending'` 读它(收尾弃流),计量事实的形状判据仍由 [core/surface/usage.ts](../core/surface/README.md) 的读取边界 `checkedAttempt` 承担(越界确认 corrupt-session 503)。

### Answer step 闭合前缀(`closure.ts`,S4)

`closedStepEnds(records, conversationKey, messages)` 只读同一固定分支快照的 Map 与已校验、按物理 index 排序的原始消息,返回闭合前缀的物理排他结束位置。
- records 保留物理首插序;
- 扫描时按 turn 关联该 conversation 最近的 answer 与随后 assistant。
- 主对话消息键为 `message:<index>`,调查/child 从原记录的 conversationId 取 `message:<conversationId>:<index>`。
- 无 assistant 的请求不造 step,summary/ask 不覆盖归属,replaces 只归原请求族。

请求族任一有效 attempt pending 即开放,新旧键复用 `attempt.ts` 的身份裁决;
- 其它族、后续 step 或其它 conversation pending 不重开早 step。
- 工具只按同 turnId/callRef 配对,provider id 留在 assistant 的 toolCalls.id,回执不增 callId;
- 错 turn/ref 或重复回执为 corrupt-session,缺回执则保持开放。
- 无工具结束于 assistant.index+1,工具批结束于最后匹配回执.index+1;
- 无 answer 归属或开放工具批阻止越过它选后续切点,稀疏 index 不重编号。
- 函数不依赖 core,不做 I/O、授权或提交,不创建 StepRecord 或持久闭合账本。
- context 的选区与 execution 的压缩触发不由本模块承担,见 [S4 设计](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。

其余记录形状仍就近维护:
- [core/conversation](../core/conversation/README.md) 承担 interactive conversation/turn/消息(含工具调用与回执),
- 调查 conversation 记录由 [core/execution/workflow](../core/execution/workflow/README.md) 定义,
- queue/input 记录由 [session](../session/README.md) 承担,
- compaction 记录(闭合选区+摘要+引用,含重放校验 `checkedCompactions`)由 [core/context/compaction.ts](../core/context/compaction.ts) 定义(F10-1)。

### 原工具读取来源(`readSources.ts`)

新 session 在原初始化批的 `session.toolSources` 保存有效工具面的来源快照：interactive 主 channel、已解析的 workflow/loop configurations 与 delegation targets 的用户工具并集，排除只注册而未被选择的工具；
- 六个保留系统工具均明确为 `[]`。
- 来源数组复制并去重，只保存 JSON 数据，冷开不覆盖或补写。

内部纯函数 `toolSources(records, name)` 先验证整个对象、所有合法工具名及唯一非空来源字符串，再返回所查数组的副本。
- 未声明返回 `undefined`，已声明空来源返回 `[]`；
- 整个字段缺失为 `authorization-unavailable` 503，坏 session、null 或坏字段为 `corrupt-session` 503。
- 它无 I/O、不依赖 Session/core/definitions、不回退当前注册表；
- 本增量不接授权 consumer，也不代表公开 F11 facts 已交付，usage 与无 preview activity 不依赖此字段。

同一文件另提供 **call 记录来源**(`callSources(call)`)：call 记录的可选 `sources` 是派发时冻结的材料集合，缺失表示该记录写于字段出现之前（由调用方回退到 `toolSources` 声明），存在时必须是非空且不重复的字符串数组，其余一律 `corrupt-session` 503。它同样无 I/O、不读当前注册表。

## 文件

- `binding.ts`:实现绑定记录(close-contract-gaps C)的 journal 键(`BINDING_KEY`)、形状(`BindingRecord`)、构造点 `bindingRecord(availableHash, at)` 与回放校验 `checkedBinding`(偏差 corrupt-session 503)。不计算哈希。
- `readSources.ts`:原初始化来源快照的完整校验与单工具来源副本读取(`toolSources`)，以及 call 记录可选冻结集合的校验与副本(`callSources`)；区分旧记录缺失、损坏、未声明和已声明空来源。

- `attempt.ts`:
  - attempt 的 journal 键身份——`ATTEMPT_PREFIX`、
  - `AttemptKey`/
  - `IdentifiedAttempt` 类型、
  - 唯一构造点 `attemptKey(requestRef, number)`、
  - 不抛错的 `parseAttemptKey(id)`(最后一个 `:` 分离;旧无后缀键的序数为 null),
  - 以及 usage/activity 共用的混键裁决 `uniqueAttemptForms`(新键优先、被取代的 pending 不计、终态分歧 corrupt-session),
  - 和按请求列出权威 attempt 的 `requestAttempts`(序数序)。
  - 不校验记录字段。
- `closure.ts`:
  - 固定快照的 answer step 闭合前缀解释。
  - `ClosureMessage` 只声明所需物理消息字段;
  - `closedStepEnds` 按 records 首插序关联逐 turn 的 answer 请求族与 assistant,复用 attempt 身份裁决并严格按 turn/callRef 配对工具,返回不越过开放决策的物理结束位置。
  - 不依赖 core、不持状态、不做 I/O。
- `checkpoint.ts`:
  - workflow 检查点与 loop 轮次检查点的 journal 键、形状(`WorkflowRecord`/`RoundSchedule`/`InvestigationEntry`/`RequestEntry`)、私有可选 inputRef 的纯绑定 `bindInput`、progress 与回调副本 `callbackView`、revision 助手、调查记录 scope(`INVESTIGATION_PREFIX`/`investigationKey`/`scopeOf`/`scopedKey`)、稳定 key 校验与重放校验(`checkedRecord`)。
- `loop.ts`:loop 调度记录的 journal 键(`LOOP_KEY`)、保留前缀(`REQUEST_PREFIX`)、形状(`LoopRecord`)、固定时点算术(`point`/`passedPoint`/`nextAfter`/`later`/`requestId`)、调度修订助手(`firstRecord`/`admitted`/`settled`/`stopped`/`blocked`)与重放校验(`checkedLoop`)。
- `timeline.ts`:
  - timeline 分支记录的 journal 键(`NODE_PREFIX`/`BRANCH_PREFIX`/`POINT_PREFIX`/`CURRENT_KEY`)、
  - 形状(`TimelineNode`/`TimelineBranch`/`TimelinePoint`/`CurrentMarker`/`PointKind`)、
  - 构造器与修订助手(`newNode`/`newBranch`/`withHead`/`freeze`/`newPoint`/`newCurrent`/`pointKind`)、
  - 派生索引类型(`TimelineIndex`/`VisibleRange`)、
  - 重放校验(`checkedTimeline`)、
  - 派生索引(`chain`/`visible`)与分叉边界纯判定(`OpenWork`/`hasOpenWork`/`safePoint`)。

上一级:[TypeScript README](../../README.md)
