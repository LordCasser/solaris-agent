# 同轮原位打断设计

## 1. 所有者与裁决边界

`interactive` 的 `Submission` 拥有一条外部输入，主 `Turn` 拥有共享结果，冻结请求及 attempt 拥有一次具体采样。G 波引入的停止决定指向最后一项。会话准入持有对应的输入与目标关联，主轮驱动持有唯一认领位置；provider 传输的取消通知不能独立决定采样是否仍可采用。对照 Grow 等待 collector 与有序流排空的做法，此处复用 Solaris 的有限收尾时限并隔离迟到发布，不引入上游的固定秒数或第二份任务账本。[Grow 对照](../../../docs/research/grow/control-and-sideband.md) · [执行与监督](../../../docs/design/runtime/05-conversations.md)

一个实际顺序如下。主轮 T 在分支 B 上已经执行一次取证工具并收到配对回执，同时 child C 尚在取证。主 answer `R1/1` 发出临时正文后收到纠正输入 I。

| 边界 | 持久事实与允许的外部动作 |
|---|---|
| 接纳前 | 入口在首个宿主回调前捕获 B、T 与候选 `R1/1`（无候选也固定）。同 ID 先走原重读门，新 ID 按 §3 裁决。每次宿主回调返回后复核，最后一个回调后的同步提交段重验同 ID、同分支、同 T、同 attempt、当前权限与整轮停止/期限。 |
| 接纳提交 | 一个批次记录 I 的正文、原 ID/期限/物理接纳序、`pending`、T、B、独立的 `R1/1` 失效决定、关联的物理控制消息和已观测计量。提交成功才封住旧业务观察、清预览并通知该 attempt 的子控制器取消。提交状态不确定时停止派发、重读权威记录。 |
| 本地收尾 | 从失效点起每个排队回调先按完整身份检查资格，再决定能否发布。丢弃旧业务输出、撤下 partial；本地旧流排空，或在原收尾时限内切断其发布资格。结算旧 attempt，释放许可。C 自己的流和身份持续有效。 |
| 一次认领 | 排空后驱动继续原主循环。在下一 `beforeRound` 先消费合法子 `send`/交接，再复核停止、期限和共享余额。余额已尽则同批关轮并将 I 记为 `discarded/model-call-limit`。可续时按物理接纳序合并 I 与截点前 steer，有效者同批 `included`、各写一条用户消息，记录最早有效期限和唯一续采位置。仅 I 到期仍须续采。认领不预留名额，冻结时再与 child 争用。半批回到未认领，完整批恢复时只读已纳入消息。 |
| 新冻结与派发 | 从 T 已提交历史生成新的 `R2`，保留已取证的闭合步，以原树额度核算并冻结最终 payload；不以 `R1` 的重试或压缩 replacement 身份免除新逻辑请求的开销。登记真实 attempt，当前读权与执行门成立才可出站。返回结果继续按 T 的普通工具或最终助手回复路径推进。 |

资格从本进程实际进入采样（`started === true`）保持到提交裁决，包含传输已返回、完整响应仍待提交的间隙。主轮须在运行、无停止且未到期，最新 `interactive-turn/answer` 请求无 `request.result`，最新 attempt 为 `pending` 且无失效决定。传输 `finally` 会先清除 `isActive`，该标志不能用作资格条件。完整响应先持久接受即关闭窗口，尚未公开终态也不能抢占。若打断先提交，封住观察、拒写旧 attempt 的 succeeded/failed，驱动对该失效采样返回 `null`，使迟到工具候选不能进入派发路径。排空或隔离后旧 attempt 只结算一次 `cancelled`，保留 usage/finalFields。[入口、优先序和错误表](specs/interactive-channel/spec.md)

## 2. 投递迁移与输入树

| 起点 | 条件 | 落点及主轮结果 |
|---|---|---|
| 尚无 I | 首次打断提交成功 | I 为 `pending` 且失效即生效，目标 turnId 已固定，未写 I 的用户消息；不同新 ID 此刻无法再次打断同一个 attempt。 |
| `pending` | 原轮仍有效，I 尚未过期且认领提交 | `included`，与同批 steer 按接纳序进入历史，T 的期限只收紧，I 共享 T 的最终输出或错误。 |
| `pending` | 认领时仅 I 自身到期，T 仍有时间和额度 | `discarded/deadline`，保留 I 的目标 turnId 与说明，不插入 I 的用户消息。T 以有效历史继续一次合法续采。 |
| `pending` | T 在认领前整轮取消、到期或失败 | `discarded`，保留原轮停止／失败原因；不转下一轮。处置已有 followUp 和未认领 steer 仍由各自合同决定。 |
| `included` 或 `discarded` | 整轮终态、重复重投、重开或分叉 | 投递不再回滚。included 读取共享结果，discarded 读取丢弃原因；只有原轮归属链内实际冻结的请求与工具被计数。 |

`queued/next-turn` 和 `queued/next-step` 占队列容量，`pending` 不占 `maxQueuedInputs`，`queue=preserve` 不晋升它。认领前整轮停止或到期先提交使 pending 成为 discarded，仍带目标 `turnId`；认领后整轮停止或到期保留 included 并共享终态。已存停止原因优先。`close` 封住当前本地写资格并保留已提交的续行位置。每次采样从整轮取消信号派生独立子控制器，局部打断只 abort 当前 attempt 的控制器，禁止调用共享 `Submission.abort()` 或按根输入扫描的 stop-unknown。活子调查沿原树推进；认领只按实际 included 输入收紧父轮期限，并立即将有效的更早期限传给已在运行的子采样和等待。父级正在 `observe(wait=true)` 时没有主 answer 可抢占，单纯有存活 child 而主轮正在采样时则可打断。父级最终完成仍执行既有后代收尾门。

## 3. 授权、冻结与身份

入口在调用任一宿主回调前捕获当前分支、目标 turn 和候选 requestRef/attempt。裁决顺序固定为同 ID 重放（当前 `read` 与原身份冲突规则）→ 新 ID 形状校验与 `submit` 授权 → `compaction-busy` → `stale-branch` → `turn-not-found` → `turn-mismatch` → `turn-finished` → `no-interruptible-answer`。新打断不能携带 `submitter`（原生可信入口 `unsupported-capability`，HTTP 正文沿用禁止注入规则）。回调中启动的另一采样不能替代入口捕获的身份。拒绝或无法确认授权时不留下 `pending` 或停止信号。受理与驱动是两次授权边界；已接纳输入不是未来发送历史材料的凭证。认领后冻结时检查原轮选择、来源、完整工具声明、上下文预算与最早绝对期限；实际出站与采用/交付前复核该环节所需的当前材料、原具体 `prepared` 和模型执行资格。运行时确认撤权，按原授权失败终态及监督收尾执行；资格不可确认则保留检查点，修复后经显式恢复。已持久化的停止与已到期限先于继续资格。授权失败不得删去失权历史后继续；输出与观察的 `read` 另行复核。

I 仅贡献已纳入的用户消息与更早的有效期限，不把其接纳时新默认模型、技能或工具配置覆盖到 T。原轮初始业务输入仍是树根。interactive 宿主声明接受 `limits.maxModelCalls` 作为 `configuration.limits.maxModelCalls` 的上限，开放该配置时，根输入接纳时固定的选择约束整棵树；续采首次冻结作为新逻辑 answer 扣一次，树额度耗尽为 `model-call-limit`。既有独立 conversation attempt 上限继续按 `model-limit` 处理。原轮累计至少两条外部输入 `included`（含原输入）时，续采冻结请求的 submitter 置空，需要签发身份断言的 MCP 工具按 `submitter-required` 拒绝、零签发零出站。仅 `pending` 尚未创造一次新的工具执行。旧 `R1` 的冻结内容、计数及已有 `prepared` 证据可按原身份核对。

## 4. 故障断点与观察

认领批包括继续准备新 answer 的位置，冻结批包括唯一新请求身份，派发前登记 attempt。一次认领既不等于一次出站，也不是外部执行恰好一次的保证。完整恢复矩阵覆盖半行、提交丢回执、信号未送、失效未认领、认领未冻结、冻结未发、已可能发送、候选已存及工具外部副作用未知。并发 `recover` 或活驱动重入由同一持久位置串行裁决。仅有 `pending` 而缺失效关联的完整日志属于损坏；未生效的正常状态只会出现在提交前或半批被排除时。[显式恢复与公开投影](specs/session-service/spec.md)

打断说明在生效批占用全卷 `message:<index>` 的下一连续物理槽，与独立失效决定双向校验。公开消息页和 watch 均从该槽投影 `role=system,kind=interrupt` 与固定文案；分支沿原路径读取相同 index。模型历史入口在原消息与 wire 来源对应前统一过滤控制槽，构建请求、摘要、召回、压缩及其原文范围均排除说明。真实更正以认领用户消息出现。输入观察仅在投递 `status === 'included'` 且 attempt 身份仍有效时发布模型 delta。受权用户因而能区分“采样已停”和“更正已进入上下文”，工具声明与回执之间也不会插入一条打断消息。`pending` 先于正式认领可见；活动快照允许同一主轮仍有运行中的 child，使用量与活动计数按原身份去重。`whenIdle` 等待实际驱动及有限收尾，冷开、读取和停稳查询均不能启动续采。[用量](specs/usage-statistics/spec.md) · [分支](specs/timeline-branches/spec.md)

## 5. 与其他根 change 的合并边界

| 提案 | G 波联合验收断言 |
|---|---|
| [A 附件分页](../make-artifact-references-readable/design.md) | `R2` 可读此前已提交的 `p1.` 回执，仍过两道读门；旧流提出的读页不创建调用。原业务工具执行一次。 |
| [B 历史召回](../recall-compacted-history/design.md) | `R2` 从原路径已采用范围装配 `recall`；采样失效不会扩大范围、生成召回回执或重发辅助合成。既有已声明的召回工具批不接受抢占。 |
| [C 按需工具](../discover-deferred-tools/design.md) | 新冻结按已提交的发现命中、原选择及当前权限重建真实声明；旧 attempt 草拟的 `search_tools` 没有回执或披露效力。 |
| [D 按需技能](../discover-and-load-skills/design.md) | 原会话技能快照与可发现集合仍受当前 `skill:<id>` 读权及完整预算约束；未采用的 `load_skill` 不能给新请求增加正文。 |
| [E 同树附件交接](../hand-off-artifacts-within-tree/design.md) | 子调查继续发送；父轮仅消费原约束内的显式交接，已交接的 `sources` 与原生产者 `prepared` 在续采出站前复核；失效不复制 child 或扩大树。 |
| [F 空闲手动压缩](../manual-idle-compaction/design.md) | F 在途时新打断报 `compaction-busy`，G 活轮反向挡住新 compact。此前采用的摘要可供新冻结与 B 波召回；G 的能力声明合并 F 同名 requirement 和原场景。 |
| [主轮最终回复](../interactive-main-reply/proposal.md) | 普通无工具回复才可完成 T，旧采样迟到的 `end`、正文或工具均不进入已接受历史；新采样仍受最终完成和 child 收尾门约束。 |
| [可信提交者](../2026-11-19-tool-submitter/proposal.md) | 已纳入多条外部输入的请求不能沿用首位用户的断言；同 ID 仍由原 `read` 和身份冲突规则裁决。 |
| [模型执行绑定](../bind-model-execution/proposal.md) · [Chat 网关](../configure-chat-gateway/proposal.md) | 续采按 T 的冻结选择绑定准确目录项和网关，使用原版本/凭证授权；迟到用量仍计入旧 requestRef，另一同名 wire 模型不得承接。 |

A–F 表内有六个独立提案，B 的确定性检索与可选合成共用一个 change。主轮最终回复是 G 生效边界直接依赖的另一项既有变更。其余相邻合同按实际职责列出，供合并和验收核对。

## 6. 语言落点

三套原生实现由 session 准入提交失效决定。原采样驱动以 `started` 标记实际采样入口，保持资格到成功、失败或失效的提交裁决；传输返回或 `isActive` 清除后仍须裁决。失效时驱动返回 `null`，不交付响应；排空结算后回到同轮主步认领。成功接受响应的批次私存有序工具候选（provider 调用 ID、名称、参数），以便显式恢复在声明缺失时从原结果继续。各语言验证须从公开 SDK、参考 HTTP、真实存储断点与分发包消费分别取证。[TypeScript 原生设计](../../../typescript/openspec/specs/native-runtime/spec.md) · [Rust 原生设计](../../../rust/openspec/specs/native-runtime/spec.md) · [Python 原生设计](../../../python/openspec/specs/native-runtime/spec.md) · [待验收任务](tasks.md)

## 实现裁定（gemini-4-carbon 与 gpt-6.2-astra 独立判定一致；附需同步修订的提案条款）

1. **线性化点**：在最后一个宿主回调后的同步提交段，单批写入 `input:<id>(status:'pending')`、`interrupt:<requestRef>:<attempt>` 失效决定、物理 `message:<index>` 打断说明与已观测计量；**落盘成功后**才向该 attempt 专属控制器发取消信号并清空预览。在途谓词：主轮 running、无整轮 stop、未到期，最新 `interactive-turn/answer` 请求无 `request.result`、最新 attempt 为 `pending`、无失效决定，且本进程采样的 `started === true`——**不得用 `isActive`**（其 `finally` 在成功提交前即清空，会误报 no-interruptible-answer）。旧 attempt 有界排空后一次性结算 `cancelled`（保留 usage/finalFields）；三道闸口保证迟到零采纳：封口观察、提交拒写 succeeded/failed、**驱动在失效时必须返回 null**（现行对写入被拒仍返回去 responseRef 的响应，会让迟到工具调用真实派发）。
2. **认领与续采**：扩展 `beforeRound` 的主步认领（子收件之后、冻结之前）；排空结算后主轮不退出循环进入下一轮 `beforeRound`；先复核整轮停止、期限与剩余额度（输入树共享额度耗尽时同批关轮、pending→discarded/model-call-limit），再按**物理接纳序**（非队列扫描序）把 pending 与截点前 steer 同批置 included、各写一条用户消息、写入唯一续采位置；仅打断过期时仍续采。续采用全新 requestRef、原历史/选择/输入树额度，期限只由实际 included 输入收紧；≥2 条 included 时 submitter 置空。未认领窗口内不合并不替换：新 ID 一律 no-interruptible-answer，直至新采样实际 started。打断输入不携带 submitter（unsupported-capability）。
3. **持久形状**：复用 `input:<requestId>` 扩 `pending`（不入 queued 容量、不占 maxQueuedInputs、queue=preserve 不晋升；认领前丢弃仍带 turnId，放宽 discarded 禁带 turnId 的断言）。失效决定独立记录（与排空后才落盘的 attempt 终态解耦，使窗口内合法迟到计量可折入）。打断说明占**稠密物理槽位**并与失效决定双向校验（读时插说明会撞游标；跳号触发稠密校验 corrupt；只在构建消息处过滤会令 `sourceMessages` 的 original↔wire 错位——须在构建、压缩、召回、历史入口统一滤除）。pending 计入未结工作；rewind 在授权回调后的最终复核报 rewind-busy 且不生成安全点。
4. **子调查与控制优先级**：每次模型采样派生独立子取消控制器，局部打断只 abort 该控制器，完整保留存活子调查、未消费收件与共享配额；父轮排空后先消费子 send/交接再认领续采，完成门仍等待全部后代；父轮在 `observe(wait=true)` 时无在途主 answer → no-interruptible-answer。裁决序：同 ID 重放(read) → 形状校验与 submit 授权 → `compaction-busy → stale-branch → turn-not-found → turn-mismatch → turn-finished → no-interruptible-answer`（现行的 F 忙态检查先于参数与授权，须后移）。整轮停止/到期始终优先：认领前胜出 pending→discarded，认领后胜出保持 included 共享终态。观察流的 delta 门控须加 `status==='included'`。
5. **恢复矩阵**：先处理终态、整轮 stop、到期，再按持久证据四分派——①已生效未认领：补结旧 cancelled、唯一认领、启动续冻；②已认领未冻结：零重复认领零重插消息，直接冻结一次；③已冻结未派发（零 attempt 即证未发出）：经绑定与 execute 门后以**原 requestRef** 首次派发（不重冻、不双扣额度）；④新 attempt 已登记且无权威结果、无新失效决定：result-unknown 零重发。冷开/查询/同 ID 重投零派发；execute 被拒时 recover 不得写死 result-unknown。认领半批退回未认领；完整 pending 缺匹配决定报 corrupt-session。

上述额度裁定采用 interactive 宿主 `limits.maxModelCalls` 方案。会话配置已有共享树限额合同，开放该字段需要宿主上限；workflow 与 loop 已采用此声明方式。§2、§3 与[同轮认领](specs/interactive-channel/spec.md)沿用其选择和计数口径。投递与恢复的持久断点见[服务增量](specs/session-service/spec.md)，公开入口及失败恢复的三语言验收见[任务 1.3、1.5、2.1](tasks.md)。
