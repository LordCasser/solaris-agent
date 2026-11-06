# S7：同一 advance 内并行等待不同调查

2026-11-05 用户要求完成S5/S7并逐阶段提交。S0.9已证明原异步 `investigate` 的不同key等待可以重叠；S7把这种宿主显式组合正式纳入共同合同，并补齐执行与检查点边界，不新增 launch/spawn 句柄、任务图、持久任务表或第二Session。

## 调用与范围

宿主在一次原 `advance` 中显式同时等待不同稳定key的调查：Python `asyncio.gather`、TypeScript `Promise.all`、Rust `tokio::join!`/现有future组合。每个调查仍是自己的conversation、turn、冻结请求和调用事实；成功候选先提交，宿主随后业务校验并 `save` 或 `finish`。不同key可重叠模型/工具外部等待，每次实际Journal提交仍由原Session串行所有者执行。调用方原生组合的结果位置由其调用顺序确定，运行时不按完成先后重排调查引用。

并行是宿主程序的显式调用结构，不从模型输出或S6工具上限推断；本项不新增调查并发配置与调度队列。宿主决定这次同时等待的有限key集合；原模型/工具额度继续按原调查范围，S6普通工具上限继续按conversation，二者不互相冒充全服务资源池。不同key成功与失败独立记录，父输入停止仍优先，失败传播不得留下在途兄弟写入下一阶段。

同一key只允许一个在途驱动。已完成仍按原稳定key读取与当前来源授权返回候选；同一invocation再次并发请求正在驱动的key SHALL 在外部动作前以 `invalid-workflow-call` 明确拒绝，不启动第二采样/工具循环。按序读取已完成key的行为不变。恢复后上一次invocation已不存在，原active carrier由现有恢复策略处理，不靠永久key锁阻断恢复。

## 状态与提交所有者

checkpoint中的investigations是既有持久事实，Session仍为唯一记录所有者。invocation级在途key集合/取消令牌只用于本次 `advance` 的执行资格与有限收尾，不复制checkpoint或持久记录。Python/TS在开始外部等待前登记key；Rust在原共享invocation结构锁中登记，guard/finally确保所有退出释放。一项真正结束后移除，不按宿主是否又保存结果猜测其生命周期。

兄弟候选提交必须读取最新checkpoint并仅合并自身key：Python/TS为无await的原提交片段，Rust为同一Session state锁；禁止把启动时checkpoint快照整份回写。候选的end回执、turn终态与该条候选仍按原原子批，停止/closing/已关闭invocation失去提交资格，不得覆盖失败、取消或新phase。

`save`/`finish`在任何调查仍在途时以 `invalid-workflow-call` 拒绝，零阶段/成功写入，不自动等待也不替宿主采用候选。原授权及read_output回调后、真实提交片段再次复查invocation与active集合，防止重入开始新调查后旧候选提交。父流程只能在本次全部调查及后代收尾、原input仍有效时提交阶段或最终结果；结束候选与父业务完成保持分离。

Rust的调查登记与阶段/最终提交门须有同一串行裁决点，不能各自检查一个atomic后再提交：在原Session state锁中登记本次key资格，或在同一invocation gate保护下进入原state提交，明确并统一锁顺序；宿主授权、校验及外部等待全部在锁外。close撤销资格后新登记和迟到提交都失败，不靠只在async函数入口查closed。Python/TS同样在最后一个宿主回调之后读取最新集合再同步提交。

## invocation结束与停止

advance正常返回但仍有在途调查属于无效调用，父输入沿原失败路径收尾 `invalid-workflow-call`；不能因本次较早直接request或save产生changed就进入下一phase。异常、取消、session关闭、原期限与正常返回均关闭本次context的执行资格，原driver负责请求在途等待取消并有限收尾。Python/TS宿主创建的等待可能吞取消：它们只能返回本地结果，关闭后不能派发下一模型/工具、提交证据/候选或推进checkpoint。Rust保留原driver持有future的drop纪律，不新增无归属spawn。

取消与deadline要覆盖全部在途模型/工具及被放弃attempt，不只扫描最新一个pending；以同一原输入、conversation、requestRef/attempt身份结算。停止已经保存时迟到局部成功不改变终态。close保留原可恢复事实且无新业务成功；冷开只读，显式recover才按已有策略收尾未确定调查、续等已接纳等待或重建，已完成候选保留复用。恢复额度按原scoped key累计，不赠送旧调用次数/期限。

## 首个增量的内部约定

同 key 驱动资格归本次 WorkflowContext 的 invocation，在调查缓存查找、创建及任何宿主回调之前先登记，函数所有退出及 future drop 都释放。Python/TypeScript 以本 context 的原集合和 finally 兑现；Rust 以 context clones 共享的短 Mutex gate 保存 closed 与 active keys，RAII guard 仅持 key 和共享 gate，不持 SessionState 的锁跨 await。后续阶段提交采用统一 gate→SessionState 锁序；宿主回调不持任一锁，回调后重新取 gate 并进入原 state 提交。gate 不持检查点、input 或业务记录，不进入 Journal。

调查创建先在内存组批，append 成功再注册／采用 carrier；失败不得留下第二个不存在于持久记录的活 carrier。创建与候选均在所有时间／宿主回调之后从最新 checkpoint 合并自身 key。Rust 原 candidate 已在 state 锁内读当前 checkpoint，保留这一保证；Python 的 closed_turn 时钟须先返回再读当前 active 条目和 checkpoint。候选发布只能发生在 append/apply 成功以后。首增量只验收不同 key 重叠及同 key 单驱动，不据此宣称 invocation 迟到撤销或阶段门完成。

TypeScript 当前共享工具批的 standalone end 先 commit 回执再调用 settle，调查 candidate 因而原先另批提交。本轮已由实际调用链确认它不满足根合同的原子完成要求，须由原 end 完成提交者单独闭环：工具链将待提交的 end facts 交给调查完成端口，由该调查在 ready/最终资格成立后与自身候选合批；材料导致 deferred 时先配齐原end再继续原循环。主turn及child既有路径保持各自语义，不为本修复全链替换。候选拒写须零成功发布，拒写时若未进入deferred则不能先持久成功end回执。该修复与同key登记分项验收。

## 阶段提交门的内部约定

save/finish 保留原公开方法与原持久批，初次检查先拒绝在途调查，授权和 read_output 仍在提交之外。所有宿主回调（包括最终时间戳、JSON clone/序列化可能触发的宿主值及 loop 调度组批）结束后，提供者在真实 append 前复查本 invocation 和最新 active 集合，不能只在 Context 方法入口复查。Python/TS可在原提交端口附加本次资格检查函数，最后同步调用后不再进入宿主代码；Rust使用同一 invocation gate → SessionState 锁序在实际提交中裁决。该资格只限制宿主阶段/成功提交，不改失败/停止收尾的所有权。

in-flight只指本 invocation investigate 调用仍未返回（已完成缓存的读取也须在当前read回调结束后释放）；不按checkpoint条目状态猜测，不将正在等待的直接request一并改成禁止save，以免无依据改变既有直接请求用法。相关调查全部返回后，save/finish仍从最新checkpoint派生，并保留原阶段revision及loop调度原子性。最后复查仅看有效资格、原停止和期限，不能重复发送宿主授权问询。

save 从最终资格回调返回后的最新 checkpoint 纯派生，避免时钟回调内嵌套 save 被外层旧快照覆盖。TypeScript 的 finish 仍保留原 closure facts 和回执 staging；若候选拒写被宿主捕获，原持久 active 调查仍需收尾。最终资格之后，只将本批已 stage 的失败条目合并到最新 checkpoint，要求最新条目仍 active 且 conversationKey 匹配；不覆盖最新 saved、requests、兄弟或已完成条目，不重新调用时钟或收尾 helper。

多pending停止记账由 Session 持有：取消按canonical原input限定，close覆盖本session。选择原request.owner.submissionId下所有仍pending的原attempt身份，修订保留number、startedAt、usage和finalFields；后声明兄弟已完成不遮蔽较早pending，不覆盖任何非pending或其他input，新turn的登记也不能被误标。现有单输入latest-only测试中与新合同冲突的“不要回溯其他ref”判据明确被本次替换。

恢复额度的范围是原 `submissionId + conversationKey`，包含 root workflow、loop原round scope和显式continuation，不能只在continuation分支启用。计数取该范围已提交的 answer attempts（pending/stop-unknown也收费）及其原turn上的工具调用；ask、summary、child、其他key和祖先input不算入。现有Python/TS以当前carrier消息或turn计算root/loop额度，会在恢复重建后漏掉先前attempt，须由原额度消费者单项修复，不借此引入新session级计数器。

## invocation 撤销的实施边界

每次 drive 捕获自己的 invocation 资格；不得把可改写的“当前token”挂在复用carrier上，再在下一次advance覆盖它，否则旧future会借新token复活。Python使用原task取消和有界回收，不为每项重建SDK任务所有者；TS将本次AbortController与原input signal合并，Promise拒绝始终被消费；Rust用本invocation通知与原future drop，run持RAII关闭guard覆盖同步host panic和被drop路径。close先撤销资格，再走失败/停止组批；错误路径不能先调用可重入收尾回调再关闭context。

调查入口、每轮准备、所有宿主授权/凭证/解析/投影返回后的新派发、压缩采用以及end最终候选提交均消费捕获的原资格。取消后已派发的pending attempt和已接纳工具配对仍由Session停止/恢复所有者有限收尾；旧drive不得追加新冻结请求、证据或成功候选。直接request不加入“调查在途”集合，但它从旧context发起的异步完成也受同一资格限制，不能用旧checkpoint覆盖新phase。Rust最终候选采用与close共享gate→state提交顺序，不用入口atomic检查冒充最终门；共享工具层只接必要的资格回调/提交端口，不反向依赖WorkflowContext类型或建立新调度器。

workflow 调查创建的 child／孙级也捕获原 invocation 的不可变资格与撤销通知，不能只依赖同 input 的 Session signal；否则旧后代会借下一阶段的有效 input 继续。模型、工具、summary 和协调等待都沿实际创建链消费原资格。Session 从原 input 已拥有的任务中选择本地 child 等待，供原 cleanup 取消并有限收尾；不另建任务表。Unknown 仍保留 blocked 检查点和原 child 持久事实，取消本地等待不把它们改成业务失败；显式恢复重建不带旧进程 token。主 turn／interactive 创建路径缺省沿原生命周期。

原 safe 工具批在组尾才持久声明；撤销发生在 execute 已进入而组尾未提交时，不能因业务资格已关闭而丢弃原外部事实。原批有效时固定 input、turn、assistant 声明、callRef 与位置，撤销后的清理 sink 只接受该固定批的原声明及通用停止配对：实际已派发项为失败／结果未知，未派发项为未执行，已有终态与回执不重写。不得新增批或派发位置，不写新 evidence、成功结果、候选或 checkpoint，不重新运行 parse、授权、投影；声明和回执仍同批，真实拒写零部分采用，Session closing 后不再追加。此例外不把 safe 常规路径改为预先持久 running，也不新增 Session 任务表。

原声明的大参数引用与派发前准备快照也属于本批固定事实：超过既有内联阈值时继续使用原 argumentsRef／preparedRef，不在清理时把内存原值重复塞入 Journal。必要输入快照物化在资格有效、真正 execute 之前完成，清理仅消费纯 JSON 引用，不把尚未开始的项标成已派发。

Rust 的原 invocation watch 通知由调查创建链共享；本地 child 任务从既有表按原 input 选取，abort 后最多等待 100ms，资格已在等待前撤销，超界同步宿主回调返回也不能新增事实。这是内部回收界限，不新增公开超时选项；主 Session 的既有停止入口仍承担持久记账及业务收尾。

Rust共享提交层采用内部 `core/execution/qualification.rs` 端口：`Qualification::enter() -> Result<Box<dyn Permit + '_>>` 持原invocation gate，`cancelled() -> BoxFuture<'_, ()>` 观察关闭；`Permit::check(&SessionState)` 在同gate下纯复查原input、branch、停止/closing及预取时刻对应的原期限。`qualified(session, Option<&dyn Qualification>, operation)` 统一gate→state同步片段，operation只组纯候选、append和完整镜像，不能调用Clock、授权、凭证、parse、投影或timer。时间在enter取gate前预取；配对消息的内容时间也先锁外准备，锁内从当前对话分配物理位置。只有workflow的原context实现资格；request、investigation、summary和共享Batch是实际消费者，主turn/child传None。端口保持pub(crate)，不扩公共trait/API或Journal。已派发事实的停止记账和恢复闭合继续由原Session提供，不被旧资格一律挡掉。

## 实施与验收

实施按单行为分开：同key单驱动与不同key重叠；save/finish的全收尾提交门；invocation结束的资格撤销与有限在途收尾；原多调查停止/恢复事实及额度。每个coder仅接一个模块负责的一项行为及必要调用方和就近文档，父代决定跨模块端口并集成。

Tier3公开入口验收包括：K2/K4确定性同时阻塞与逆序完成、各原key/turn独立及兄弟checkpoint不丢；同key重复零第二执行；一项失败/授权未知与兄弟在途，save/finish提前调用，advance提前返回/异常及吞取消迟到，真实Journal拒写和close/cold/显式恢复，原额度不重置。workflow与loop共用消费者分别验证。里程碑执行三语言全量、实际分发消费、独立审查；更新根合同及语言规格并提交S7，保留S5单独提交。
