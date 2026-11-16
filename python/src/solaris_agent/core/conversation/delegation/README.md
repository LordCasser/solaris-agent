# delegation:受监督委派与同树通信(F7)

## 用途:

- 让 interactive 主 conversation 与 workflow 调查通过系统 ToolCall 创建并监督 child conversation——`conversation_create`/
  - `conversation_observe`/`conversation_cancel`/
  - `conversation_message` 四个内建生命周期工具、
  - 有界递归(maxGeneration)与并发上限(maxChildren)、
  - 阻塞等待与等待环检测、
  - ask 闭合快照问答与 send 材料投递、
  - 父级成功提交前的子项 join。

## 架构位置与职责边界:

- 本包是 [core/conversation](../README.md) 的关系层——多个 conversation 之间的父子、等待与消息关系;
  - 子对话的记录/消息/turn 复用 [core/conversation/main](../main.py) 的既有机制,工具批次/回执/证据复用 [core/tool](../../tool/README.md) 全链路,冻结模型轮次复用 [core/execution/round](../../execution/README.md)。
  - session(`session/session.py` 与 `session/interactive.py`、`session/workflow.py`、`session/loop.py`)拥有提交边界、恢复与级联收束;
  - 声明解析归 [definitions/delegation](../../../definitions/README.md),装配绑定归 [server](../../../server/README.md)。
  - loop 轮次的调查与主 turn 走同一套关系层:轮内可创建/观测/通信/取消失派 child,轮间无等待关系(F8)。
  - 职责详情见 [arch_example/core/conversation/delegation](../../../../../../arch_example/core/conversation/delegation/README.md)。

## 当前功能(F7、S3):

- 委派的创建/收束、ask 请求、系统回执和 inbox 消费批通过 carrier 的 `_append` 进入 root session 唯一业务写入口;`Child._append` 显式委托 `Session._append`,`_apply_batch` 继续在落盘后执行。
  - 原批次不拆分,interactive/workflow 的每批同批获得 timeline node,委派辅助批不发布 point。
  - 读取时 `state.conversations` 通过 Session 的 `_history_snapshot`/`_history_messages` 显式端口复用同次 History snapshot,core 不反向导入 session。
  - 仅为所选路径上的 conversation 建 entry,状态/消息取该版本;物理 carrier 保留全日志高水位。
  - 未继承的兄弟 child ID 返回 `conversation-forbidden`,不自动跳到原冻结分支。
  - Child 模型 History 与 ask 目标闭合边界按各自 conversation 独立读取并复核 prepared 来源。
  - 父历史的 create 只依赖创建回执;observe 只展开原计数前缀里已配对的工具回执;ask 按原串行调用窗口找到冻结请求,再以其私有 `historyUntilCommit` 在所选路径重建当次已授权目标 History 的来源版本,分支与 loop 均不借用后来的滚动摘要或材料。
  - 显式冻结分支公开历史校验这些实际依赖,不返回 child 正文。

- **声明与注入**:
  - channel 以 `delegation={"maxGeneration": ≥0, "maxChildren": ≥1, "targets": {name: {model, instructions, sampling?, tools?, end}}}` 声明(每个 target 即一个普通 conversation 配置,必须提供 `end` schema;形状错误 →
    - invalid-delegation);
    - 装配时逐 target 解析 provider/model/工具名单。
    - 声明了 delegation 的 channel,其主 turn、调查与子对话的请求工具面注入四个系统工具(深度达到 maxGeneration 的对话不暴露 create,伪造调用得到 failed/`delegation-generation-limit` 回执);
    - 四个工具名与 `end`/`read_artifact` 同为保留名,`define_tool` 注册拒绝。
- **conversation_create**(`child.create`):
  - 参数 `{key, target, material?}`(key 1..64 ASCII 字母/数字/下划线/点/连字符,material ≤16384);
    - 同 turn 同稳定 key 幂等找回同一 child(更换 target/material → failed/`delegation-key-conflict`);
    - 目标未声明 → `delegation-target-not-allowed`(details `{constraint:"target", target, conversationId}`),
    - 代数越界 → `delegation-generation-limit`(`{constraint:"generation", limit, actual, conversationId}`,actual 为尝试创建的代数),
    - session 内未收尾 child 数达 maxChildren → `delegation-capacity`(`{constraint:"capacity", limit, actual, conversationId}`,actual 为当前未收尾数)。
    - details 不含 material 正文。
    - **出生工具上限**(`child._birth_face`)与创建同一提交写入记录 `birthTools`:channel 声明的用户工具上限 ∩ target 配置的工具面 ∩ 原输入冻结选择(`selection.conversations["delegate:<target>"].tools`)∩ 创建时当前授权(逐工具按派发同形的 `execute`+tool+sources 询问宿主,显式拒绝即剔除,不明沿原执行链 blocked),
    - 任一侧未声明即按无限制参与交集——交互 channel 的 `tools=[]` 是"未声明",
    - workflow/loop 本无 channel 级用户工具,
    - 输入未开放该选择位或尚无 `selection` 字段时该侧开放;
    - 交集为空时 child 仍可创建,只是没有用户工具且系统工具照常。
    - child 的面此后只读记录:父级放宽、装配刷新改配置或授权扩大都不扩张已存在的 child,只有之后创建的 child 取得新面;同 key 幂等找回不重算。
    - child 是隔离 conversation:turn 记录、
    - conversation 记录(`conversation:child:<父turnId>:<key>`,携带 parent 链/generation/target/material/status)、
    - 系统前缀(围栏+target 指令+end 义务+自身与父级 conversationId)、
    - 开口材料消息,
    - 与创建回执(`{conversationId, generation, status, wait:{conversationIds,wait:true}}`)**同一批次原子提交**;
    - child 随即作为独立 asyncio 任务驱动(`child.drive`,复用 round+run_batch,完成只能来自按 target end schema 校验的 standalone end,普通文本按遗漏 end 反馈纠正),使用父输入期限,不延长任何额度。
    - child 的每一轮在冻结前经 [tree_quota](../../execution/tree_quota.py) 的 `take_model_call` 占用**它自己 conversation** 的 channel `maxModelCalls`(与该 child 的 answer、summary attempt 及它发出的 ask 同一本账),
    - 与调查 `drive` 同形;
    - 额度耗尽的第 N 轮不冻结、不外呼,child 以 `failed/model-limit` 收尾——它有可观测终态,等待中的父级由该终态唤醒并自行决定后续,而不是被这个局部上限连带失败。
- **conversation_observe**(`observe`):
  - 参数 `{conversationIds?, wait}`——省略 ids 观察当前 turn 的直接 children(>100 → `observation-too-large`);显式 ids 1..100 不重复,按同 session 同归属树解析(跨树/未知 → `conversation-forbidden` 403)。
    - `wait:false` 从已提交事实返回有界摘要 `{conversationId, generation, status, activity, modelCalls, toolCalls}`(不返回历史或正文),reason=snapshot。
    - `wait:true` 在挂起前与每次唤醒后先按序检查:caller 本 turn 有**当前可投递**的未消费消息(`consumable_pending`:按 entry 冻结的来源复查接收方当前 read,空来源可投递,拒绝或不明不可投递)→ reason=message;
    - 任一目标已终结(含无子项)→ reason=completed;
    - 否则先在串行边界结算同 session 内会影响本次判环、且已满足上述返回条件的既有 `observe(wait)`——提交其配对回执后再构图;
    - 写不进去(停止、期限、当前 execute 被拒或不可确认、原执行资格或提交被拒)就不假定它已结束。
    - 复核这条 execute 时,call 记录里的 rawArguments 若已是 `{"argumentsRef","bytes"}` 标记,先经 [evidence.original_arguments](../../tool/evidence.py) 读回模型原文再交给授权;读不回是 corrupt-session,不用标记串放行。
    - 然后按最新提交事实做**等待环检测**(见 wait_graph),成环 → failed/`wait-deadlock` 回执(details=`{constraint:"wait-cycle", conversationId, targetConversationId}`),会话继续;
    - 通过后才**持久接纳**(call 保存原 prepared 并落 running,S6 占位此时才 false→true),再注册唤醒后复查同样两项事实并挂起原调用(无新模型请求/任务),任一目标终结或消息可投递即返回(wait-any:message 优先于 completed);
    - 恢复续等走同一 `_await_targets`。
    - 续等重新 parse 持久化 rawArguments 之前,先经 `evidence.original_arguments` 把 `{"argumentsRef","bytes"}` 标记还原成模型原文;
    - 读不回是 corrupt-session,不把标记交给 `arguments.prepare`(否则解析出的是标记对象,`conversationIds` 丢失,等待会落到直接 children 或空目标)。
    - 旧缺省字段的 `_stored_wait` 回退同样先还原,读失败继续上抛,不当成「不是这次等待」。
    - 重启时已有可投递 pending 就直接以 message 完成原等待,不重新挂起;期限由父 turn 期限约束(到期 → turn failed/deadline)。
- **等待环检测**(`wait_graph`):
  - 依赖图由两类已提交事实派生——未终结 child 的隐式父⇒子 join 边、各对话已接纳且调用仍为 `running` 的 observe(wait) 显式边。
    - 显式边从该调用持久化的 rawArguments 解析目标;超过内联上限时记录里只剩 `{"argumentsRef","bytes"}` 标记,构图前用与授权复核相同的 `evidence.original_arguments` 读回原文再解析,artifact 缺失或损坏同样是 corrupt-session,不把标记当成没有目标的等待。
    - 一次等待是一整组边,指向仍能解析的目标,不看目标此刻是否 `working`。
    - 目标已终结、目标集合为空或 caller 当前有可投递消息,只说明这次等待可以完成,本身不删边;成功回执或取消、失败等配对收尾提交后该调用不再 `running`,整组边消失,恢复不重建。
    - 可读消息同样只决定此刻能否返回,不参与构边——该 read 依赖当前授权,随后拒绝仍须看见原来的边。
    - 隐式父子 join 边不因这次解除改变。
    - 接纳新的阻塞等待时,`observe.run` 在构图前结算会影响本次判环且已满足返回条件的既有等待(`_settle_ready`),先提交配对回执再检测;无法提交则边保留。
    - 不得先省略边再异步补回执。
    - 候选目标沿图可达 caller(含自身)即拒绝,不挂起目标。
    - 唤醒为纯通知:每张终态提交(child close、investigation 收束、主 turn 闭合)与每次已提交接纳的 send(`tools.run_tool` 回执成功之后)调用 `notify` 唤醒全部等待者,各自复查已提交事实;通知只唤醒、不带事实,等待任务不落新账本。
- **conversation_message**(`message`):
  - `ask`——以目标最近闭合边界(全部 toolCalls 已配对)的冻结历史 + 固定问答指令 + 问题构成一次**无工具请求**,
    - 用目标配置的模型采样(attempt 归发送方输入计量,请求 `purpose=ask`,并以私有 `historyUntilCommit` 保存当次已授权目标 `History.snapshot.until_commit`;同一原请求首批还保存 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`,分支/head/上界及目标生命周期身份均来自实际读取的 Context.snapshot,不从目标或 carrier 最新镜像补齐;无 range,两处上界相同,owner/费用仍归发送方。
    - 字段不进入 model wire、不改变预算或增加授权/I/O,旧请求不回填;后续正文 reader 可用该来源与 `messages[:-2]` 经 `source_messages` 还原原 producer,不依赖尚未提交的 ask 回执。
    - 公开 response 由 `Session.response` 读取已采用正文，真实 preview 由 `Session.watch` 交付；两者经 request_material 用本字段还原 producer，不等 ask 回执。
    - `origin` 仍是发送方轮的执行类),回答 `{answer}` 沿原调用回执返回;
    - ask 按发送方采样计量,
    - 故在冻结同一同步窗口经 [tree_quota](../../execution/tree_quota.py) 的 `take_model_call` 占用发送方 conversation 的 channel `limits.maxModelCalls`(与该 conversation 的 answer、summary attempt 同一本账,超出 →
    - `model-limit`、不冻结 ask、provider 零调用、恢复不重复扣;失败范围随载体:调查发出的 ask 使整输入 failed,child 发出的 ask 只让该 child 以 failed 收尾);
    - 上下文超预算 → failed/`context-budget`;
    - 不修改目标历史、不等待目标主 turn。
    - `send`——以原 callRef 为稳定消息身份,accepted 回执与目标活动 turn 的收件事实(`inbox:<callRef>`,`delivery: pending|consumed|discarded`,另冻结 `sources` 与 `senderConversationId`)**同一批次提交**,不调用模型、不推进目标 turn;
    - 这次提交成功后唤醒同 session 的 observe 等待者(只唤醒:消息仍是 pending,由接收方自己的边界 claim),目标已终结 → failed/`target-finished`,失败或拒绝零收件、不通知。
    - `sent_sources` 冻结该消息携带的材料来源:发送方**该 conversation 已提交的全部工具回执**在派发时保存的材料来源(call 记录 `sources`;`read_artifact` 取 producer 的来源,ask 取目标闭合历史的材料闭包;旧普通工具记录缺字段时回退 session 记录里冻结的 `toolSources`,旧 `read_artifact` 记录沿 artifactRef 反查 producer,旧 ask 记录取已保存结果的冻结请求 `sources` 并按其 `historySource`/
    - `historyUntilCommit` 从冻结请求的目标消息补上目标工具材料闭包;来源不可证明 →
    - authorization-unavailable,不按空集合放行;不读当前注册表;不按 turn 过滤:发送方自己的历史就是当前上下文,input 记录的 turn 身份不界定“已接触”)、
    - 该对话已消费内部消息转述来的来源、
    - 该 input 选定的 `skill:<id>` 来源,
    - 去重保序;
    - 只取发送方自己的已接触/已转述事实,不聚合父或兄弟历史。
    - 投递本身走统一投递层的 next-step 段(`inbox.deliver`,F8.5):定位目标与活动 turn、先跑发送方既有材料 read 守卫,
    - 再按 `{action:"read", channel, sessionId, principal, sources}` 以**接收方当前授权**检查同一份来源集合(拒绝 →
    - `conversation-forbidden`,details `{constraint:"material-read", conversationId}`(接收方 id),不含正文,也不指名来源调用;授权不明仍沿原执行链;空来源不发起回调,且不要求来源工具属于接收方可执行工具集合)、
    - 只登记 pending 事实,
    - 不请求推进——接收方在自己的批次边界 claim,
    - 故同一机制下它与人的输入(next-turn,唤醒)语义不同而记录形态不合并。
    - 目标在每轮模型请求前按接纳顺序消费 pending 消息(`observe.before_round` → `message.consume`):逐条按 entry 冻结的来源集合复查接收方当前 read,
    - 拒绝或授权不明的条目本次不消费、留待下一边界(已冻结请求不变),
    - 只把本次检查通过的快照 claim 同批写成标记发送方的内部 user 消息(`Internal message from conversation ...`,不构成新授权,entry 的 `sources` 随正文入史供后续来源复核)并把 delivery 改 consumed(`inbox.claim`:只标记本次快照核对过的消息,期间新到的留给下一次);
    - 对话收束时未消费消息显式落 discarded,不流入后续输入。
    - 转述来源沿历史继续传递:`attach_sources` 把内部消息的 `sources` 与 input 选定 skills 去重后写入后续请求 `sources`(round 用原始消息而非压缩投影),ask 也按同一规则把发送方转述来源并入冻结请求,因此后续 ask/send 不重置为发送方当前来源、也不会洗掉来源。
    - 真正的发送边界由各发送点统一复查该请求的**完整** `sources`(`skill_text.authorize_request_read`,不只 `skill:` 前缀,空集合不询问宿主,位于最后一次宿主回调之后、pending attempt 登记之前):拒绝沿用既有 forbidden/failed、
    - 不可确认沿用既有 authorization-unavailable/blocked,
    - provider 零调用,
    - 且不登记 pending attempt;
    - 因此消费后撤权也会中止下一次派发而不会记成已花费。
    - `skill_text.outbound` 只负责把选定 skill 正文附到协议消息副本。
    - ask/send/create 均经 `require_material_read`:交付材料按当前 read 授权复核(拒绝 → `conversation-forbidden`,不明 → 沿原链 blocked)。
- **conversation_cancel**(`cancel_child`):
  - 仅作用于当前 turn 的直接 child(否则 `conversation-forbidden`);
    - 级联停该 child 及全部后代——每层未配对调用闭合(not-executed/failed)、turn 关闭、记录落 cancelled、pending inbox 落 discarded,同批提交后只协作取消**该目标子树**(root 与后代)的驱动任务;
    - 同 turn 的兄弟子树不属于目标,任务照常驱动并在父级 join 中正常收尾;
    - 已终结目标返回原状态。
    - 本地停止不撤销外部副作用。
- **父级 join 与完成竞争**(`wait_graph.ready_to_finish`):
  - 父对话(主 turn/调查/child)成功提交前——先消费已接纳消息(有则继续下一轮由模型重判,完成候选不越过消息),再等待本 turn 全部 child 终态(join,期限同父输入);join 期间新到的消息同样触发重判。
    - 完成门由 `completion_pending` 返回三态 `CompletionGate{consumable,refused,unconfirmed}`,
    - 逐条按 entry 冻结的来源复查接收方**当前** read(空来源即可投递、不发起回调),
    - 且这一次来源检查排在所有既有停止/关闭/资格/期限/终态归一之后——决定已经先赢的 turn 不再向宿主发回调。
    - 来源检查会重入宿主,所以回调之后重新读一次 turn/checkpoint 终态、`_input_settled`、`_closing` 与原期限:期间保存的停止·关闭·期限·竞争终态先赢,`unjudged_pending` 让回调期间新接纳的消息不被旧候选越过,仍可投递时继续推迟完成。
    - 三态去向:允许 → 推迟完成并由下一轮消费;明确拒绝 → 不消费,输入走既有 `conversation-forbidden` 失败路径(material-read details);不可确认 → 不消费,输入落 `authorization-unavailable` blocked 检查点并保留消息与恢复位置,获准恢复后再消费。
    - child 作为接收方时同一三态:它没有自己的 blocked 状态,
    - 不可确认既不终结也不丢弃——end 回执照常配对、消息保持 pending,
    - 检查点落在创建该 child 的输入上,
    - `Session.recover()` 获准后由 `child.resume_parked` 在同一 child conversation/turn 上重新驱动,
    - 消息在下一边界消费恰一次后以正常终态收束(该重驱只覆盖停在完成门上的位置:无 pending attempt;同一输入下被崩溃打断在模型轮中途、留有待收束 pending attempt 的 child 不是续跑位置,按重启规则收束);
    - 明确拒绝仍走 child 自己的 failed/`conversation-forbidden` 失败路径。
    - 任何成功终态都不得丢弃已接纳消息——终态 turn 的 pending 只在 failed/cancelled 批里由 `discard_closed_turn` 明确标记未处理;`pending_for` 仍是接纳、消费与收束使用的“全部 pending”;观察等待与入口看 `consumable_pending`。
    - end 调用在此语义下可被推迟:回执单独配对入历史,循环继续。
    - S5 主 conversation 可显式传入同步 `interrupted()` 回调,join 每次通知后复查主 pending/turn 失效并返回 false,由原主执行链 claim 后重判;缺省不传时 child/workflow 路径不变,不提前解除已持久接纳的 observe 工具等待。
- **child 终态守卫与授权窗口(P0-C)**:
  - `child.close` 只对 status=working 的 child 提交终态,级联来自模型侧 `conversation_cancel` 或会话停止时,迟到终态不覆盖已提交的那一份、不发布候选。
    - 迟到模型结果在 `child.drive` 的 handle 进 batch 之前由**child 自身终态**与输入是否已收束共同分流(`_own_close_code`、`_discard_late`):局部取消只把该 child 的记录写成 cancelled,
    - 而它所属的父输入仍在 running,
    - 只看 `_input_settled` 会让这一轮照旧派发工具并记成 succeeded;
    - 因此 handle 先读 child 自己的 conversation status,
    - 非 working 即走与输入已收束相同的有限收尾——带 toolCalls 时先 `commit_assistant` 入史,
    - 再由 `close_late_result` 把每个调用闭合成 not-executed 并配对回执,
    - 闭合原因优先取该 child 终态自己的 code(局部取消 → cancelled,无 code 时取它自己的状态),
    - `end` 因此不执行完成动作、不发布候选;
    - 纯文本迟到结果没有完成动作可留,只闭合既有未配对调用。
    - 两条分流都不改写已提交的 child 终态、候选与 turn(child 记录只前进消息计数),也不重入完成门。
    - 真实局部取消与迟到普通调用/迟到 end 见 [test_local_cancel_late_tool.py](../../../../../tests/test_local_cancel_late_tool.py) 与 [test_p0c.py](../../../../../tests/test_p0c.py)。
    - 批次链侧的对称要求见 [core/tool](../../tool/README.md):`conversation_*` 调用在派发前复查输入是否已 settled,
    - 否则停止落盘后 `conversation_create` 仍会建立带驱动任务的 child,
    - 留下父输入已收束而 child 仍 working 的孤儿树,
    - 冷重放按 working 归属核对判 corrupt-session。
- **恢复**(`child.adopt_children`/`resume_after_restart` 与 session recover):
  - 重放重建全部 child 载体(working child 的父对话必须未终结,否则 corrupt-session;工具面取记录 `birthTools` ∩ 当前 target 面——记录是上限,部署后新增的工具不复活,记录里的工具因定义消失而不可派发,缺该字段或形状不合法判 corrupt-session);
    - `Session.recover()` 对挂起在已接纳 observe 等待上的主 turn/调查/child **续等**——从原 running ToolCall 重建等待(不重跑已完成轮次、不重复采样),其子树递归续等;
    - 其余中断点(在途模型轮/工具执行)按该 child 自己最近一轮的判定收束并级联后代——`generation.judged_failure` 只读它自己 conversation/turn 的最后一个 answer attempt,
    - `failed` 且带 `code` 时 child 终态就用该 code(终态只保留 code,允许的 `details` 留在该 attempt 记录上,不降到 `result-unknown`),
    - `pending` 或无 attempt 才是未判定的中断、仍按 `result-unknown`,
    - 唯一例外是已采用压缩 replacement 的 child 位置:`continue_child` 用 `delegation.child.drive(..., resume=(ref, request))` 在原 conversation/turn 上派发该 replacement(不重建 child、不重采样摘要、不新增逻辑 answer 调用),
    - child 走既有终态与父 observe 唤醒,
    - 之后才由同一 resume 处理其余中断 child;
    - 派发之前它先对 child 自己的 turn 执行同一 `resume_after_restart`,于是 child 的 working 后代有已接纳等待的重建驱动、其余按 `result-unknown` 连子树收束——child 结束时的 join 不会等待一个无人驱动的后代。
    - `resume_after_restart` 只处理没有活驱动的 child:仍在运行的 child 有自己的驱动,续行不另起第二条。
    - blocked 检查点的冷开续行走同一判定:该输入下没有活驱动的 working child 里,只有**没有 pending attempt**(停在完成门上)的才经 `resume_parked` 重驱;
    - 遗留崩溃 pending attempt 的在途轮不是续跑位置,交 `resume_after_restart` 的同一位置规则(有已接纳等待重建驱动,其余连子树 `result-unknown` 收束),不重新派发已中断的轮次。
    - 收束只针对仍 `working` 的 child:已终结(completed/failed/cancelled)的 child 保持原终态、不提交任何收束批次,
    - 因此同一 turn 的已终态兄弟不会被重写,
    - 也不会因空批次被 journal 拒为 invalid-change 而使整个恢复失败——`stage_cascade` 本身只为 working 项落记录,
    - `adopt_children` 已保证 working child 的父未终结,
    - 故跳过终态 child 不会留下未收束的 working 后代;
    - 孙级收束释放子级等待,逐级传播至父级完成。
    - S6 observe 只有在真实阻塞等待接纳后才保存 true 与 `prepared.wait=true`,`state.suspended_wait` 同时核对这两项;false 占位、wait:false/省略 wait、wait:true 但无目标/即时完成或消息返回,以及环拒绝都不接纳为续等。
    - 旧缺省字段仍沿原 admitted wait 的 resume 规则。
    - 恢复等待自身先按原身份配对成功或失败回执;在下一模型/压缩前,再沿其原 assistant 声明顺序将后方未配对的 `dispatchStarted:false` 项闭合为 not-executed/result-unknown,不执行尾项、不重做前项,不把旧缺省字段的 running 当作未执行。
    - 原停止、closing 或 deadline 先赢时仍由原 owner 收束,已闭合回执不二写。
    - 系统工具保留先 raw arguments 授权、后 parse/校验的原顺序;通用派发对 observe 不写接纳,只由 `observe.run` 在真实等待前保存 prepared+true,重复 `open_running` 不清空 prepared 或派发事实。

## S7 调查后代的原资格：

- workflow/loop 调查创建 child 时在最终创建时钟返回后先检查，再让新 task 的 `ChildRun` 捕获创建者的不可变 qualification；孙级沿创建链继承，原 `Child` carrier 与 Journal 不保存 token，恢复重建不携旧进程资格。
  - 运行视图复用 [execution/qualification.py](../../execution/qualification.py)，模型/工具/summary/协调回执及 child 最终候选都消费原资格；ask 也将该检查交模型实际 stream 前端口，系统回执在大证据 shape 前复查。
  - 授权 Unknown 保留 blocked 和 working child 的持久事实，但原 input 的既有 child tasks 由 invocation driver 与其他任务一起取消并有限 join；吞取消的迟到返回不得追加反馈、请求、证据或候选。
  - 主 turn 创建的 child 保留原路径，业务取消与恢复配对继续由 Session 收尾。
  - 真实创建时钟撤销、迟到 ask、Unknown held child 与冷开零派发见 [test_workflow_invocation.py](../../../../../tests/test_workflow_invocation.py)。

## S7 调查 child 的提交后采用：

- 带原 `qualify` 的创建调用仅组装 opening 与局部 `PendingChild`，不提前登记 `_children`、不启动 task。
  - `tools.run_tool` 将其中的纯创建回执交给 `receipts.succeed`，仍与 turn、conversation、两条 opening 消息同批真实 append；失败或回执最终 Clock 撤销均丢弃未采用的局部结果，零 ghost carrier、零 child driver。
  - append 成功后 `PendingChild.adopt(batch)` 在不再调用 Clock、授权或 qualification 的同步片段中登记 carrier，交原 Session `_apply_batch` 镜像整批 opening 及成功回执，再启动恰一条捕获原资格的 child driver；这使消息路由保有原 Session 所有权。
  - 重复 key 从原已采用 carrier 返回同一身份，不重复启动。
  - 普通 interactive 无 qualification 的路径保持原配对与生命周期。
  - 真实 Journal 超限拒写、创建回执 Clock 取消，以及成功时完整镜像先于唯一次 driver 启动的验证见 [test_workflow_invocation.py](../../../../../tests/test_workflow_invocation.py)。

## 记录形状:

- child conversation 记录(`conversation:child:<父turnId>:<key>`)在 F4 记录之上增加 `target`/
  - `generation`/`delegationKey`/
  - `birthTools`(创建时的用户工具名,按 target 声明顺序)/`material`/
  - `parent:{conversationKey,conversationId,turnId}`/`status`(working|completed|failed|cancelled,completed 另携 `candidate`);
  - inbox 记录 `inbox:<callRef>`:`{messageId, senderConversationId, targetKey, targetTurn, content, delivery, sources}`(`sources` 为接纳时冻结的材料来源集合,消费后保留;旧记录缺该字段按空集合处理)。

## 偏离(0.1.0 最小闭环,待后续特性补齐):

- ask 回答不跨重启去重(中断的 ask 调用按 result-unknown 收束,重发即重采样);
  - 输入冻结选择的 `selection` 字段随 D3 接纳保存落地,此前接纳的 input 没有该字段,出生上限按"该侧未声明"参与交集;
  - maxChildren 计数为 session 内全部未收尾 child(非逐输入);
  - F11 观察在 Session.watch/activity，本层不另建观察面;
  - F8 loop 的委派随轮次隔离(轮间不共享等待/消息,跨轮 child 不在索引内)。

- Child carrier 与 `ConversationRun` 同时薄转发原 Session 的 `_track_tool(call_ref)` 同步端口；`tools.run_tool` 在原授权、parse 和当前停止/资格复查之后覆盖实际协调 operation（含 observe 与 send/ask await），不把授权或解析纳入活动。
  - `observe.resume` 使用原已接纳 callRef 覆盖实际续等，正常返回、错误或取消均释放；不重复套外围登记，不改等待接纳与回执边界。
  - 本地活动只为下一活动固定读取提供摘要，不构成执行许可。

- Child carrier 与原资格运行视图只薄委托 Session 的 `_observe_attempt`；child answer 和发送方 ask 在 pending 登记后显式以自己的 requestRef/number 取得 handle 并传入 model。
  - ask 的错误保留原 cause 观测，取消/close/有界放弃则由 Session 在原停止批冻结；
  - 发送前资格判定拒绝时，ask 已登记的 attempt 直接经 Session 按原编号收尾（不经过已被该拒绝撤销的运行视图），到期/其他 ServiceError 与停止/关闭分别是 failed 该 code 与 stop-unknown，输入与调用仍沿原 passthrough 映射，登记前被拒保持零 attempt；
  - 目标配置只决定模型，观测身份始终属于发送方，不与 child 或兄弟请求串用。
  - handle 不持有 Session 或旧资格，也不能重新派发。

## 文件

- `__init__.py`:包入口,再导出 `SYSTEM_TOOLS`/`run_tool`。
- `specs.py`:四个系统工具的 schema、固定指引文案与按代数裁剪的 `offer`(深度达标即隐藏 create)。
- `state.py`:session 侧状态——所选路径的对话索引(主/当前轮调查/child 统一 entry:原身份、该快照状态与消息、模型绑定、父链、固定 snapshot),复用 History 解析与物理校验;调查按检查点条目自带的 conversation 键索引。
  - 同树目标解析拒绝路径外 ID;内部挂起定位只看物理 `_messages` 中原 turn 的 callRef;S6 记录须同时具备 true 与 `prepared.wait=true`,旧缺省字段沿原规则,不触发材料授权。
  - 另提供直接 children 查找、有界活动摘要、journal 键与 `specs_for`。
- `wait_graph.py`:等待依赖——唤醒通知(`notify`)/有界等待(`watch`)、
  - 父级 join(`join_children`)与完成前置(`ready_to_finish`,可选同步 `interrupted` 只由主 steer 消费者传入)、
  - 依赖边派生与环检测(`deadlock_target`,含隐式 join 边与显式 observe 边;显式边只来自仍 `running` 的已接纳 observe,目标从还原后的 rawArguments 解析,目标状态与可读消息不删边)。
- `message.py`:`conversation_message` 语义——闭合边界快照(`closed_history`)、ask 复用目标固定 snapshot 的已授权模型投影,
  - 将实际快照的完整 `historySource` 与原 `historyUntilCommit` 在首批冻结后无工具采样(冻结前先占发送方 conversation 的 `model-limit` 额度;成功回答返回 `AskReceipt`,携目标闭合历史工具回执的派发来源与转述来源闭包,由 call 记录同批保存;凭证解析与 execute 检查之后、pending attempt 登记之前对同一冻结目标 History 再做一次 `recheck()`,并复核请求自身 `sources`;拒绝/不明沿既有 forbidden/`authorization-unavailable` 映射,provider 零调用且不登记 attempt;pending attempt 登记后的发送前资格判定(实际 stream 前端口)失败时,已登记的 attempt 由 Session 按原编号写终态——到期落 failed/deadline,停止/关闭落 failed/stop-unknown,其他 ServiceError 落 failed/该 code——异常本身沿既有 passthrough 映射继续传播(输入仍 failed/deadline、调用按收束原因配对),provider 零调用,登记前被拒仍是零 attempt)、
  - send 收件接纳(经统一投递层的 next-step 段)、
  - 消息消费(`consume`,经共享 `inbox.claim`)与收束丢弃(`discard_pending`)、
  - 完成门三态分流(`completion_pending` →
  - `CompletionGate`;
  - `completion_error` 把拒绝映射成 `conversation-forbidden`(material-read details)、把不可确认映射成 `authorization-unavailable`;
  - `unjudged_pending` 覆盖回调期间新接纳的消息;
  - `discard_closed_turn` 让终态 turn 的 pending 明确未处理;
  - `consumable_pending` 同时是 observe 入口与等待复查的判据)、
  - 材料 read 授权复核(`require_material_read` 为发送方守卫,`require_source_read` 按冻结来源集合检查接收方,两者与消费/完成门共用 `skill_text.source_decision`)、
  - 发送来源冻结(`sent_sources`:该 conversation 已提交回执的 call 记录 `sources`、ask 的目标材料闭包与冻结请求 `sources`、`read_artifact` 的 producer 来源 ∪ 已转述内部消息 ∪ 选定 skills;旧普通工具回退 session 记录的 `toolSources`(缺失/未声明 →
  - authorization-unavailable,不按空集合放行),旧 read_artifact 反查 producer,旧 ask 取已保存结果的请求 sources 并用其 `historySource`/`historyUntilCommit` 从请求冻结的目标消息重建目标材料闭包)与消费时逐条来源复查。
- `observe.py`:`conversation_observe` 语义——目标解析(显式 ids/直接 children 与容量上限)、
  - 快照/挂起、
  - 接纳前结算已满足且影响本次判环的既有等待(`_settle_ready`:提交前用该等待原调用的 tool name 与还原后的 raw arguments、在其所属对话上复核当前 `execute`,argumentsRef 标记先读回原文,读失败 corrupt-session 且不得改用标记串;只有明确允许才提交回执;拒绝或不可确认保留边且调用保持 running)、
  - 环检测分派与通过后保存 prepared 的真实等待接纳、
  - `_await_targets` 每次唤醒后与进入等待前先看**本次等待所属 turn** 的可投递消息、
  - 再看目标终态的复查循环(显式 `turn_id`:首次派发取 batch owner 的 turn,恢复取该 carrier 自己的 turn,不取外部 input 记录里的主/父 turn)、
  - 恢复续等(`resume`,配对 owner 使用原目标 `turn_id`,避免把 child 回执写成父 turn;parse 前还原 argumentsRef 标记,读失败 corrupt-session。
  - 旧记录 `_stored_wait` 回退同样还原,不把 corrupt-session 吞成 None)、各循环轮前钩子;原停止/关闭/期限守卫通过且等待自身已配对后,交 tool receipt 闭合原批后方 false 占位再进入下一轮。
  - 恢复调用定位只查物理消息事实,材料授权留给 History/round。
- `child.py`:child 载体(`Child`,镜像工具链所需属性+监督事实)、调用方原资格运行视图(`ChildRun`,不进入恢复记录)、`PendingChild` 仅携带尚未提交创建的局部 handoff，append 成功后负责登记、完整镜像及启动；
  - `create` 原子创建与幂等找回、
  - 出生工具上限(`_birth_face`:channel 上限/目标面/输入冻结选择/创建时授权四侧求交,未声明的一侧开放,写入记录 `birthTools`;`_birth_names` 供 `_adopted` 按记录重建载体面)、
  - `drive` 驱动循环(每轮冻结前经 `take_model_call` 占用本 child conversation 的 channel `model-limit` 额度,超出即关闭该 child 且不发请求;含 join/消息重判/授权映射;可选 `resume=(requestRef, request)` 让首轮直接经 `round.run_frozen_round` 派发恢复采用的 replacement,之后回到原循环)、
  - `continue_child`(恢复时按 conversation 键取 carrier,把该 replacement 交同一 drive 作为 child 自己的驱动任务——停止/关闭照常取消它,返回时 child 已有自己的终态并唤醒父 observe;已终结 child 不再驱动),
  - 工具分支将 round 的完整内部 result 显式交 `run_batch(response=...)`，
  - 由工具声明保留原已采用正文、有序 blocks 与 responseRef；
  - `_own_close_code` 读 child 自己的 conversation status 给出终态原因(仍在 working 为 None),
  - `_discard_late` 是 carrier 自身已终态或输入已收束时的迟到入口——结果带 toolCalls 时先 `commit_assistant` 让迟到声明入史，
  - 再 `close_late_result` 按该 child 自己的终态原因(无则按 input 的收束原因)闭合其未启动调用，
  - 不改写终态或候选;
  - `_remember_plain` 先沿原 `stop_text` 保持 length/停止优先级，缺 end 的普通 stop 在原 assistant＋FEEDBACK user 相邻同批中，仅当结果显式携 responseRef 时为 assistant 保留原引用及独立复制的完整有序 blocks，原 text 不变，runtime 反馈不带引用；
  - 无引用时保留旧纯文本形状，不反查 canonical；
  - `close`/
  - `close_subtree`/`stage_cascade`/
  - `stage_turn_closures` 终态与级联收束(`stage_turn_closures` 把一个 turn 仍 working 的 child 子树收进调用方的批次;可选 `at` 固定子 turn 的 endedAt,缺省仍读宿主时钟——冷恢复预检传入固定宽度时间戳,提交路径不传)(迟到终态的 working 守卫与迟到回执配对;`close` 的完成门复用三态:可投递 →
  - 配对 end 回执并保持 working 让下一轮消费(`_retain_extra` 在消息已 claim 之后按 conversation 的当前计数重新 append 回执消息,不覆盖刚写入的内部消息、计数不回退),明确拒绝 →
  - 局部 failed 并 drop 未提交回执由收束按 not-executed 配对;不可确认 →
  - 配对 end 回执后抛出 `authorization-unavailable`,不写 child 终态、不丢弃消息,由 `_block_owner` 交所属输入的既有 blocked 检查点(child 保持 working,恢复时经 `resume_parked` 重新驱动同一 conversation/turn);
  - 来源回调后重读自身终态、input、期限与 `_closing`,返回值表示本次是否真的闭合)、
  - 驱动任务取消(`cancel_subtree` 按单棵目标子树含后代协作取消,`cancel_tasks` 按 turn 或全部子树取消供会话停止/关闭使用)、
  - `resume_after_restart`(只处理没有活驱动的 working child:有已接纳等待的重建驱动,其余连子树按 `_resume_position` 的单点规则收束——该 child 自己最近一轮已判定的 `code`(`generation.judged_failure`),没有判定时才 `result-unknown`——)/`resume_parked`(blocked 检查点恢复时重驱动该输入下没有活驱动的 working child,但只限无 pending attempt 的 parked 位置;`_rounds_in_flight` 用 `snapshot.attempts` 按冻结请求 owner 的 conversationKey 给出仍留有待收束 pending attempt 的对话,命中的 child 交 `_resume_position` 按重启规则处置而不重新派发)/`adopt_children` 恢复。
- `cancel_child.py`:`conversation_cancel` 处理——直接 child 定位、级联停止、只停目标子树的驱动任务与回执。
- `receipts.py`:系统工具回执配对的共享 staging(succeed/fail/reject)。
  - `succeed` 对已经离开 `running` 的调用直接返回,避免接纳边界先提交的等待回执被挂起驱动再写一份。
  - 失败把 `ServiceError.details` 写入原 call 的 `error.details`,回执文本在有 details 时为 `{error:{code,message,details}}` JSON,否则保持 `Tool error: {code}.`。
  - ask 的 `ModelError` 失败先按 `core.model.attempt.public_diagnostics` 过滤再作为 `ServiceError.details` 上抛,调用回执因此只可能带 `{"upstream":…}` 或只有 `code`(2xx 非 SSE 的私有 `{status, code?}` 不落盘);
  - child 自己的 conversation 终态仍只记 `code`,诊断留在它的 attempt 记录。
  - 成功 append 后可将完整批交本次待采用 child 的内部 adopt 回调,否则沿原 apply;成功处理器可给出本次结果实际读取的材料来源(ask 的目标闭包),与终态同批写入 call 记录。
- `tools.py`:`run_tool` 派发入口——原 raw arguments 授权(execute 三态)→ 参数校验(含未声明字段拒绝)→ 非 observe 系统项当前 S6 false 占位的 prepared+true 提交→ 分派四个处理器；
  - 新 qualified child 的 PendingChild 拆出回执与提交后 adopt 交 receipts,`AskReceipt` 拆出回答与材料来源交 receipts,其他值仍沿原回执路径;
  - 已提交接纳的 send 在 `receipts.succeed` 之后 `wait_graph.notify` 唤醒观察等待者(失败/拒绝不通知),send 本身仍只登记下一步事实;
  - observe 的接纳留给其真实等待入口,deadline/授权不明/存储错误沿原执行链传播,其余降级为单工具 failed 回执。

## 共同合同:

[根 openspec](../../../../../../openspec/) · [conversation-delegation](../../../../../../openspec/specs/conversation-delegation/spec.md)
