# S6：有界普通工具批并行

用户在S0.9实测验收后明确要求实施S6（2026-11-05），本项先于尚未实施的S5/S7推进。[实测](design-s09-performance.md)已显示工具等待占比高时有收益；本设计把普通工具批的串行默认保留，开放宿主显式选择的有界并行。包和共同schema仍属首次发布前0.1.0，不升版；JSONL私有记录增加派发标记，无公开StepRecord或新任务系统。

## 入口与所有者

interactive、workflow、loop允许宿主声明正安全整数 `limits.maxConcurrentTools`，省略等价于1。Rust为各channel的 `max_concurrent_tools: Option<u64>`。它是**同一conversation的一个工具批**的外部普通工具并发上限，不是session/服务全局并发，也不共享委派child名额；child沿用所属channel上限。generation无工具，拒绝此声明。声明大于1表示宿主允许该channel的普通工具批重叠，须自行选择无相互顺序依赖的工具集合；`replay: safe`只描述外部动作能否安全重做，不推导并行资格。

这个值随现有channel/session快照固定，重开不能采用后来部署放大的上限。它不进入模型工具schema或运行时选择器，不新增boolean并行开关、资源锁、依赖图、worker服务或通用调度接口。

- definitions持有声明验证与冻结；Session/已有执行port只传原冻结值和停止、期限，不拥有另一份并发队列。
- core/tool持有批内分组、参数准备/授权、外部等待、证据与回执。复用现有receipt/records与Journal提交，所有写入在原同步/锁边界。
- 原停止/失败/恢复所有者仍决定输入及后代收束，只解释调用上的派发事实；并行批等待由原driver task拥有，不能产生关闭后继续写日志的脱离task。

## 调度与顺序

`maxConcurrentTools==1`走现有串行路径，既有TS safe批原子与unsafe逐调用running语义保持。大于1时：

1. 先按原完整批额度检查与end独占规则处理；含end与其他调用仍整批拒绝，不派发任何项。
2. 一次提交assistant完整原调用声明及各调用未派发占位事实。超大参数仍只用原artifact机制保存，原callRef/provider调用ID不变。
3. 按模型原序扫描：连续普通工具划为至多N个声明位置的组；`read_artifact`及全部保留conversation系统名称单独构成串行边界。先完成/提交前一组，再运行系统调用，之后才准备下一组。未知工具、非法参数和被拒项仍占原序位置，但不占外部执行。
4. 每组按原序完成schema/parse/字节边界/当前工具prepared+sources授权。参数错误、未知工具及明确拒绝按原错误合同形成该位置的**内存结果**，不能先于前项写入后项回执；组尾统一按原序提交。授权未知则本组不启动外部动作：由batch按原声明序提交此前已确定的拒绝/参数错误，组内其余与后续调用以not-executed/authorization-unavailable配对，再交原所有者进入blocked；较早组已完成事实保持。若停止已先落盘，不写第二套回执也不覆盖原停止决定。回调重入取消时，最终停止优先。
5. 对本组允许派发的调用，在同一真实Journal提交保存原prepared与“开始派发”标记，成功后才调用外部处理器。提交拒绝时本组零外部调用；较早组已持久结果不丢失。保存完仍逐个检查停止/关闭/原期限，然后启动各处理器。同步处理器在原runtime执行，不自动放进线程；并行只来自真实异步等待。
6. 全部本组外部等待结束后，按模型原序保存每项证据、投影与配对回执；普通工具失败不跳过同组其它结果，不让单项工具错误变成整批丢失。下一组必须在本组全部配对后才能派发；全部原批配对前不得请求下一模型或压缩。

这是按组推进，不在某一工具提前返回时立即补下组调用，因而不会跨串行边界或改变工具消息顺序。证据可以按完成顺序保存，模型消息必须按原序；若证据已持久而消息尚未保存，继续使用原证据，不为格式化重做外部动作。

## 持久边界与恢复

沿用现有四个call状态，不增加公开词表。并行批声明时 `status=running, dispatchStarted=false` 只表示原模型调用等待调度；某组派发前一次提交将该组的有效调用更新为 `dispatchStarted=true` 并保存prepared。其它组标记保持false。该私有字段不得作为授权依据，缺省字段保持原串行记录含义，不把旧safe/unsafe路径重新分类。

未配对调用遇到业务停止、失败、授权未知或显式恢复收尾：false标记闭合为not-executed；true或原既有running记录闭合为failed并携原收束原因（崩溃为result-unknown）。系统边界调用若已有false占位，其原open_running/admit入口必须更新为true（或移除占位标记恢复原语义）后才执行/等待，不能把已执行的系统调用误记未执行。observe 的可能派发标记不能代替真正等待接纳：`wait:false`、省略 wait、无目标或已有即时结果的 snapshot 调用不能据此成为可恢复等待；仅实际进入 `wait:true` 等待的原调用沿原 admission 续等。已有终态/配对回执保持，绝不能被迟到结果改写。原turn/submission、请求额度、期限、来源与分支闭包继续有效；读取/冷开不得派发，恢复不因并行默许重做unsafe动作。safe声明不要求本项新增自动重试。

恢复已接纳的 observe 等待时，先沿原调用身份完成等待回执，再按该 assistant 原声明序闭合其后仍未配对的显式 false 项为 not-executed/result-unknown，下一模型或压缩之前必须配齐原批。这些项不再执行；不能为了预先收尾而让后项回执早于原 wait 回执。旧 absent/true 的串行恢复规则保持，停止、closing 或保存失败仍阻止新的推进。此组合已在独立审查中以 ordinary→observe(wait)→ordinary 的真实关闭/冷开/恢复复现，不能由 standalone wait 或在前组中断的测试替代。

取消或关闭传播到组内所有等待，仍按现有有界收尾：协作取消应清理本地task；吞取消的处理器即使迟到返回，也没有采用结果、启动下一组、下一模型或复活输入的资格。不以无界gather/join阻塞既有close宽限。Rust组内future可由原driver统一drop；TS继续使用既有AbortSignal/race；Python处理显式创建的task和有界join，不增加Session第二任务所有者。

## 可证伪验收

每项用真实公开channel入口验证，定向Tier3，不只验证分组helper：

- 缺省/显式1串行；N=2时五个独立工具峰值不超过2且确实重叠，下一组在前组全配对后才启动，倒序完成仍按声明序配对，模型调用数不增加。
- 普通→系统→普通混合批不能跨系统调用重叠；end混批零执行；interactive、调查、loop、child共用同一批消费者，真实已有入口逐一覆盖。
- 每个处理器实际收到同份prepared，authorize携同prepared/sources；拒绝项不执行；授权未知/回调重入取消不启动本组或后组，已完成前组不丢失。
- 真实Journal派发组拒写零新外部动作，原全批额度拒绝零执行，超大参数沿原唯一样本/artifact边界；无每个task各自提交导致消息index冲突。
- 中断点在第二组前、组内结果完成但配对前、停止先落盘后迟到返回；冷开可读且零派发，显式recover按false/true给出not-executed/result-unknown；unsafe执行计数保持不重复。
- 当前原deadline、closing和持久停止均阻止下一组/模型；存储拒绝不能使原逻辑已接纳但未开始的项被伪报可能执行。

阶段验收在三语言定向全部完成后运行全量、根/语言spec验证，以及源码外实际wheel/tarball/crate公开入口消费。独立审查分别覆盖Py/TS/Rust的并发所有权、持久边界与授权/停止；父代亲核关键diff与实际证据。新发现若属于独立根因，另派单项修复，不降低已有串行测试预期。文档同步包括tool/definitions/受影响port的README、语言说明、共同运行架构及任务台账。

## 实施增量

1. definitions声明、快照与传递：三语言各自交付一种配置行为的验证，运行未启用时不改变。
2. core/tool有界分组并行：每次coder任务只负责一个工具批调度行为，必要receipt字段、停止解释、原调用方适配与定向测试一起交付；不承包整种语言其它缺口。
3. 里程碑集成、真实分发消费、独立审查与结果收口。S5/S7及宿主并发调查、后台委派、MCP新依赖不在本项。
