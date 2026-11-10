# 异步执行边界:两轮独立架构判断的综合裁决记录

依据:docs/research/deepseek-harness/{turns,async_react}.md(用户提供的调研材料);两轮独立判断(deepseek-flash / claude-opus-4-8 / qwen3.8-max,一轮独立调查+二轮对四开放题的背靠背裁定);锚点为仓库自身目标树 arch_example/ 与 docs/design/runtime/*。

**本文是裁决记录;未获用户批准的条目不立项、不派发。**

后续验收：S4已完成闭合step与压缩接线；[S0.9并行收益实测](design-s09-performance.md)已在2026-11-05完成受控原型与独立审查。实测确认Python既有异步investigate可在宿主全部等待不同key时重叠，不因下文历史spawn/launch提议直接新增句柄。随后用户明确要求先实施S6，[工具批并行设计](design-s6-tools.md)已把普通工具合同修订为缺省串行、宿主 `maxConcurrentTools` 显式有界并行，三语言已完成运行实现、真实入口故障恢复、阶段全量、实际分发消费与独立审查；workflow单活动调查合同不变。S6验收时S5/S7尚未实施；2026-11-05用户随后明确要求完成S5/S7并逐阶段提交，S5执行边界见[steer设计](design-s5-steer.md)，S7另按实测与真实所有者定稿。

## 〇、用户确立的前提

1. 三层控制(Execution/Delivery/History)不是独立新建——已有架构部分实现,重点是融入与目录语义化。
2. 项目文档"不建立 step、StepId"的表述不是合同禁令——按整体架构收益取舍,说明代价。
3. interactive 需要打断语义;workflow 需要异步机制降端到端时长;插入边界理论需参考吸收。
4. **steer 语义方向(2026-11-04 用户裁定)**:steer **不绑定目标 turn**——投递层只确立投递语义(next-step+唤醒),执行控制层与投递层分离确立组合语义;生效时当前 turn 已取消/结束则**退化为下一 turn 的输入**(async_react §2.2 原义),不把新消息送入已中止的计算。落地细节(持久化表达/竞态时点/验收判据)经三方讨论定稿。
5. **术语纪律(2026-11-04 用户指令)**:turn/step 是周知的 agent harness 架构名词,一律用标准词,不自造词(此前文档中 episode 等代称作废)。

## 一、两轮收敛的最终裁决(3/3 一致或实质收敛)

### 裁决 1:不解散 core/,三控制层是横切不变量而非目录

- core 是可 grep 验证的依赖断言(storage→records→core→session→server);Py/TS 0 违规,Rust 20 文件 core→session 反向依赖是**待整改债务**,解散会使其隐形。
- 分层语义的表达方式:各层 README 首行词汇 + core 内少量薄模块 + 每类边界产物唯一归属;不新建 control/、history/、delivery/ 顶层目录。

### 裁决 2:Step 边界 = 派生判定,不建持久 StepRecord(3/3,opus 二轮撤回原提案)

- **身份**:`(conversationKey, 该轮 assistant 决策消息的物理 index)` 已具备持久身份全部性质;journal 键、index 连续、冷重放校验、出生固定。
- **判据**(records/ 纯函数,如 closure):assistant 的 toolCalls 全配对 ∧ 无 pending attempt ⇒ 该轮闭合。
- **监控口径**(仅凭 journal):Step 数 = 该 conversation 已提交 assistant 消息数(先例:investigation.take_model_call 已用此计数做重启稳定额度门,E4);LLM 调用数 = attempt 记录数;同 ref 多 number 即重试。归一化规则(summaryFor/replaces 不计入决策根)必须显式落档并被测试钉住。
- **前置(同 S0 级)**:E3——TS/Rust 的 build_request 必须补 purpose/owner(usage-statistics:26-28 已 SHALL),否则归属链在 TS/Rust 派生不出来。
- 改回持久化的触发条件(三方各自列明,已入档):压缩抹除推导依据且审计要求覆盖已压缩区间 / 派生判据三语言对照反复不等价 / 在线性扫性能不可接受且派生索引不可行。

### 裁决 3:TS 工具批提交粒度 = 按 replay 分档,非无条件对齐也非保持现状

- **E1 精确化**:TS 有 running(协调调用 admitCall),普通工具批批末一次 flush。
- **E2 无条件先修**(与并行无关的现存缺陷):混合批(含 conversation_*)提前 flush assistant 声明后、普通工具执行中崩溃 → checkPairing 判 corrupt-session 503。先写复现测试再修。
- **分档规则**(qwen 方案胜出,接线既有死字段):`replay: unsafe`(默认)→ 派发前逐调用落 running,崩溃收 failed/结果未知;`replay: safe` → 保持批级原子,崩溃收 not-executed。理由:成本与风险成正比;安全工具保留"批级原子"的恢复干净性;不安全工具满足 05-conversations §5.5 三态。`replay` 字段三语言已声明但全仓无消费者,此方案首次接线。
- 并行落地时升级为"每派发段一条 running 批"(段前同批落盘、段末按模型序提交)。
- 文档更正:交付记录"TS 单批原子是优势"应改为"待收敛偏离"——它把真不变量(无悬空声明,两种设计都满足)与非不变量(无中间记录,违 §5.5)混同。

### 裁决 4:降时延杠杆 = 先用已交付的并行 child,新并行一律实测门控

- 根合同明文:普通工具批 SHALL 串行(tool-conversations:14),并行指定走 delegation child(01-system §1.8/§5.4)——已交付(child 并发驱动 + wait_graph join)。
- **合同内第一杠杆**:指导宿主把无依赖子分析结构为并发 delegation children(零 SDK 改动);**真实空洞**=宿主侧扇出入口(WorkflowContext 不能创建 child,只有模型能)——补 spawn(key,target,material) 复用 child.create,不动合同条款。
- **S6(并行工具)/S7(并行调查)均为合同级变更**,一律实测门控:Python 可丢弃原型先行,fixture=W-parallel(K∈{2,4} 调查)/T-parallel(T∈{2,4,8} 工具),受控延迟 Lt/Lm∈{0.1,1,10};阈值(待用户确认):≥1.5× 且另一侧 ≤1.2× 判先做;均 ≤1.2× 则都不做;随 Lt/Lm 反转则按 channel 声明分别启用。
- **实测前置:E5 必修**——Rust BTreeMap 字典序取"最新 attempt"(应改插入序)+ read.rs 数 pending 无活输入守卫(被放弃 attempt 使 rewind 永久 busy);否则 Rust 并行实测失真。

### 裁决 5:session 拆分拆成两件事,分别定时机

- **D-a 文件拆分**(state/admission/terminal/stop/recover/read/driver,行为保持):触发器制——"S6/S7 获准实施时先行"+ 量化触发器(session.py>900 行 / 单批组装函数>100 行 / 出现第二状态所有者)。并行协调代码必须落在可见的串行边界里,这是正确性前提。新行为(cancel 参数化等)一律落新文件(session/stop.py 等),session.py 只自然增长 ~66 行。
- **D-b 三循环收编**(interactive/investigation/child 的 drive):S4 闭合判据被 ≥2 个真实消费者使用之后,且差异可表达为 ≤3 个具名端口(终止条件/预算门/终态提交者);收编后既有断言零修改。三循环已共享 before_round 钩子,steer 消费点已是单函数——收编收益比想象小。TS 另有五份派发副本,S0 顺带只收敛派发 helper(不动循环)。

### 全场不吸收(3/3 一致)

executionEpoch、StepRecord/ExecutionOrigin 契约、Task Graph(Level 3)、resourceKeys/ResourceAccess、priority:immediate、六态 ToolExecutionState 公开词表、Logical/Persistence/Durability 三段(journal 每批 fsync 已最强)、材料 §八 六目录形态、preStep hook 面。

## 二、二轮新发现的前置欠账(全部并入 S0 批)

| # | 欠账 | 证据 | 性质 |
|---|---|---|---|
| E2 | TS 混合批崩溃→corrupt-session | batch.ts:135-139 + checkPairing | 现存缺陷,无条件先修 |
| E3 | TS/Rust request 缺 purpose/owner | request.ts:12-19 / request.rs;usage-statistics:26-28 已 SHALL | 实现欠账 |
| E5 | Rust attempt 选取字典序 + open_work_of 缺活输入守卫 | stop.rs:170-180 / read.rs:159 | 实现欠账,阻塞并行实测 |
| D2 | turn 键/状态词表三语言分歧 | TS turn:<requestId> vs Py/Rust turn:<turnId> | 契约对齐 |
| D3 | TS 公开消息页缺 turnId | conversation.ts vs session-service:154 | 契约对齐 |
| D4 | records/ 未成为记录形状唯一出处 | 四解释者问题;Rust stubs 已指向 arch_example/records/* | 契约对齐(已声明方向) |
| PV | purpose 词表自相矛盾(ask 携带渠道 purpose 违 conversation-delegation:120;usage-statistics:28 vs :92 互斥) | message.py:130 | 根 spec 收敛 |
| TS-DC | TS 五份派发副本 | turn/round/child/generation/request.ts | 派发 helper 收敛(不动循环) |

## 三、待用户批准的立项顺序(合并两轮三方)

```
S0   契约对齐与欠账修复(上表全部 + A13 读侧遗留)——Python 先行项已验证模式
S0.5 session 文件拆分 D-a——触发器制(并行获批时先行 / 量化触发器命中)
S1   turn 级取消 + whenIdle(复用 open_work 判据)
S2   取消三参数 + 事务化打断(F8.5b 合同已立;顺带修 cancel 后不 pump 的 bug)
S3   时间线业务接线 + 分支过滤读路径(F9-3 闭环)
S4   records/closure 派生判据 + 压缩覆盖调查/loop(用户 step 闭合裁决落地)
S0.9 并行收益原型实测(与 S1-S4 并行;前置 E5;按阈值表出数据)
S5   steer/inject(前置:根合同定论 steer 回退策略——arch_example 明言未定)
S6/S7 按实测数据决定是否立项(先指导宿主用已交付并行 child + 评估宿主扇出入口)
S8   后台委派(后置,需根 spec 修订)
D-b  循环收编(S4 后按三判据评估)
```

## 四、首轮与本记录的关系

首轮单方分析中"目录对齐 v1(解散 core)/v2(core 内归组)"之辩由本记录裁决 1 收束;design-layer-structure.md 作废,保留为被否方案存档。

## 五、三轮裁定(2026-11-04,四残留决策项;steer 方向为用户前提)

### 5.1 steer 无绑定落地(3/3 收敛,两个子决策待用户)

收敛设计:**steer 走 `input:` 记录**(公开业务事实:可查询/幂等/可 discarded,与 `inbox:` 内部协调事实不合并)+ 新增 `delivery: "next-turn"|"next-step"|"claimed"` 字段(缺省 next-turn,现有 followUp 零迁移);**不写 targetTurnId**;纳入判定点=step 边界的既有 consume 点(before_round 与 ready_to_finish 两处,复用 inbox.claim 的同批原子),判定块内**先复查目标 turn 活动性**(与 `_dispatch_allowed` 同族守卫)再写 claim 批(claimed+turnId+user 消息入史);**退化=turn 终态批内的字段改写**(next-step→next-turn,与 discard_pending 同位置相反动作,无第二批无中间态);ready_to_finish 处"延后完成"(async_react §9.5:终结回答后仍有 steer→追加一步,同 turn 继续)。配套必改:rewind 忙时判据增加"未消费 next-step 投递";FIFO 推进跳过 pending;多 steer 同边界按接纳顺序全量纳入;隐式目标恒为主 conversation 活动 turn;**无绑定不推广到 interrupt**(interrupt 需精确点名,走执行控制层)。

**子决策 a(2026-11-04 用户裁定:接受建议)**:未 claim 的 steer 在 turn-cancel 时按用户方向**退化**为 next-turn(合同为 steer 写显式例外);next-turn 队列的 followUp 仍受 queue 策略管辖。
**子决策 b(期限)**:从 qwen——保持接纳起算(既有不变量"promotion never restarts"),claim 时已过期→按 §5.1.1 直接 discarded,行为写入文档。

### 5.2 D2 turn 键统一(2/1,建议混合)

deepseek+opus:**键统一 `turn:<turnId>`**(TS 迁移;requestId 键在 steer 落地日即破裂——两 input 一 turn 无键可用)+**生命周期采 TS 延迟创建**(turn 于启动时创建,非接纳时;词表 `running|completed|failed|cancelled|blocked`;**终态唯一所有者在 turn**——input 不双写终态;消息补 turnId 解 D3)。§5.1.1"queued=尚未绑定 turnId"证明 Py 预建 queued turn 违约。qwen 异议:预建 turn 使队列成为持久事实、Rust 已实现、只改 TS。反证:队列序可由 input 记录接纳序重建(Rust state.order 即此);预建模型与 steer 的 N:1 硬冲突。0.1.0 未发布,无迁移成本。**待用户裁定**(建议混合)。

### 5.3 PV purpose 词表(2026-11-04 用户裁定:采纳 opus 两轴方案)

**终稿(两正交字段,均用周知词)**:
```
origin:  "interactive-turn" | "investigation" | "generation" | "loop-round" | "child-<kind>"   # 执行归属(=现 request_attribution 产物改名)
purpose: "answer" | "summary" | "ask"                                                            # 采样角色
owner:   {submissionId, turnId?, conversationKey?}                                              # 不变
```
- 主回答采样:purpose=answer;压缩摘要:purpose=summary(origin 随发起轮,owner 承源);ask:purpose=ask(修 message.py:130 违约)。
- 该设计使 11-execution-boundaries §11.2 与 conversation-delegation:120 **原样成立**(不再矛盾);usage-statistics:28 的闭集**改标为 origin 集合**,:92 的 answer/summary 分组落在 purpose;usage 聚合按 (origin, purpose) 双维。
- step 归一化规则(S4)相应简化:step 只由 `purpose=="answer"` 的请求产生;summary/ask 不产生 step、不计额度门、计入 usage。
- summaryFor 判别标记被 purpose=summary 取代(opus 原案);`replaces` 保留(压缩替换溯源)。落地时核验 snapshot.origin 归属链改走 owner 承继后无断链。
- 深seek/qwen 的单轴方案与"溯源链必需"论证保留为异议记录:若落地中发现 owner 承继不足以重建归属(断链 corrupt),回退到"purpose=summary + summaryFor 并存"的最小合并形态再报用户。

### 5.4 宿主扇出(事实裁决:investigation 载体)

**后续边界（2026-11-05）**：以下launch是实测前候选。S0.9已用现有公开异步investigate证明宿主组合不同key即可重叠，当前S7方向根据[实测记录](design-s09-performance.md)保留该入口，补单驱动、检查点提交门与invocation收尾；不为历史候选增加同义句柄。载体采用investigation与不从裸advance创建child的事实裁决仍成立。

三方中 deepseek+opus 主 investigation 后台化(launch),qwen 主 child-spawn。**主代核验裁决**: `child.create` 以 `record["turnId"]` 为父键(child.py:82→state.child_key),而 workflow 裸 advance 的输入**不建 turn**(stage_admission 只写 input+checkpoint)→ 宿主 child-spawn 产生 `conversation:child:None:*`,children_of 级联断裂→孤儿→冷重放 corrupt(deepseek 事实 3 成立;qwen 方案仅在调查内部有效,而宿主 advance 不在调查内)。**采纳 launch**:`ctx.launch(key, configuration, material) → handle`,`investigate == await launch().result()`(严格超集,零行为变化);复用 investigation.create 全同步原子接纳+稳定 key 找回+stage_closures 已遍历全部 active 调查(deepseek 事实 4)的既有保证;新增:`finish` 前检查无 active 调查(否则 invalid-workflow-call);spec:16 一句措辞修订("每个稳定 key 对应一个活动调查");qwen 保留贡献:句柄绑定本次 advance、同 key 跨 advance 找回、S7 实测前置简化(spawn/launch 使 W-parallel fixture 无需更多 spec 修订)。并发上限按需另立 `limits.maxInvestigations`(不复用 maxChildren)。
