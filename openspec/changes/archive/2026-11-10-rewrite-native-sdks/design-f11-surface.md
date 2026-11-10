# F11：原生只读投影与观察

当前实施顺序为用量读取、活动快照、[工具事实和值读取](design-f11-tool-facts.md)、输入查询与观察、[session／conversation 观察与真实预览](design-f11-watch.md)。每项按模块负责的一个公开行为逐语言交付；F12 再检查全部授权动作、来源和恢复分流，不推迟 F11 本身依赖的读取授权。Session 仍唯一持有 Journal、运行态摘要和本地观察者；surface 只消费固定事实并返回普通值，不依赖 Session、不持久化第二份活动或计量账本。HTTP／SSE 编码和认证心跳属于宿主，不在 F11 新增网络服务。

## 第一增量：usage

共同语义以 [usage-statistics](../../../specs/usage-statistics/spec.md) 为准。公开入口为 Python `Session.usage(*, request_id=None, investigation_ref=None) -> dict`、TypeScript `Session.usage(options?: {requestId?: string; investigationRef?: string}): UsageView`、Rust `Session::usage(query: UsageQuery<'_>) -> Result<Value>`（`UsageQuery` 两个可选借用字符串，Default 表示整个 session，并从 crate 根导出）。不接纳 branch／head／from／to／groupBy。

一次读取先确认本地 Session 未 closing／closed，再在原提交边界固定完整物理 records 副本和 commitSeq；以空 sources、无 model／tool 的基础 read 授权检查后，从固定副本定位范围和投影，返回前再作相同当前 read 与生命周期检查。宿主回调可重入提交、关闭或切换分支，因此两次检查之间不得重新读取 latest，也不持有 Rust state 锁。关闭报 session-closed，拒绝403 forbidden，未知503 authorization-unavailable；范围参数错400 invalid-usage-scope，未知输入／非实际根调查404 usage-scope-not-found，记录损坏503 corrupt-session，安全整数求和越界503 usage-overflow。不读材料正文、附件或模型目录，不调用业务函数、凭证、protocol、recover，不修改原终态。

session 用量统计完整物理快照的全部分支，rewind 不减账。一个 requestRef／attempt 身份只计权威形式一次，复用 records 解释，不把子范围小计再加到总量。input 范围按已纳入执行关系确定：未绑定 turn 的 queued／discarded 输入为空；主 turn 的各成员共享该 turn 执行及其监督后代，范围可重叠。程序 workflow／loop 输入自身的直接采样和调查／后代按原 owner.submissionId 归属。调查查询必须同时指定 input 与实际无 parent 的程序调查根引用，包含冻结父关系下的全部后代；conversation:main、child key、conversationId、局部名和其它输入的根均不能充当别名。summary 使用原请求归属，ask 属发送方，原请求 owner 是计量依据。

响应统一为 `{scope,snapshot,totals,byModel,byOrigin,byPurpose}`；三个维度分别完整划分同一唯一 attempt 集合，按 UTF-8 字节序排序，各自合计均等于 totals。保留现有五字段观测／最终确认、未知与零、完整总量和缓存覆盖算法。共同合同原响应示例漏列 byOrigin，按 S0 已裁定的两轴字段补齐；首次正式发布前仍为0.1.0。

Rust 当前停止和调查额度的权威 attempt 选择器在 session/stop.rs；新增纯投影不能反向依赖 Session。先把身份解析与混键裁决移入 records/attempt.rs，输入为固定 records，既有 stop／quota 继续消费同一选择结果，保持原 id、number、usage、finalFields 和 suffix 始终优先的语义。然后实施 usage 纯投影，再接公开读取；三项分别验收，不捆绑新增总账或通用查询框架。

读取依据为该快照内原持久 `session.owner` 的 namespace/id；两次授权回调前后均与当前 principal 比较，不能信任可被宿主原地修改的 live owner 镜像。无 owner 或字段损坏报 corrupt-session；现有 server 允许无可确认 owner 的打开策略不构成本入口的统计授权。Python／TS 从 Journal 的已提交版本捕获物理快照，避免 mutable principal 与 records.owner 的别名混入读取。整体 owner 策略留 F12 对齐。

调查恢复可能用同一 scoped conversationKey 重建另一 conversationId／turnId。旧 request 的 owner 仍是旧 turn 与同一逻辑 key，旧 child 的 parent 仍保存创建时的 key／id／turn；统计不得拿最新根的 id／turn覆盖它。调查成员按原 `parent.conversationKey` 链确定，原 parent.turn 及 owner.turn 必须属于原 input；child 的固定 turn 仍须匹配其原身份。历史调查 turn 没有当前 conversation 占有时，以冻结 owner 为权威，不因当前根已换 turn 拒绝旧消耗。不存在的引用、summary 源缺失／循环／完整 owner 矛盾按 corrupt-session，不将它过滤成更小的完整统计。

目前 `ctx.investigate` 仅交付业务 candidate；F11 的活动快照会在程序调查根项公开 `investigationRef`，用于 usage／工具事实读取，保持 candidate 的既有形态。源码外消费须先从公开活动得到引用，不能拼内部 key 或读取 Journal 冒充公开链路；子项不获得程序根调查别名。

## Rust attempt 已观测计量写入

当前 Rust `run_attempt` 忽略独立 usage 事件，`succeeded_attempt` 仅复制 result.usage，失败记录没有观测值。纯投影不得据此伪造最终确认；F11 的公开用量里程碑必须先补写侧。原 Error 的公开形状保持，计量不能放入 details，也不为记录观测增加每 token／usage 事件的 Journal 批。

SessionState 只保存当前进程 pending attempt 的运行态观测句柄，按真实 `(requestRef,number)` 绑定；core/model 持有该句柄的一份 Arc，独立 usage 与 result 事件按字段覆盖值、按集合累计 finalFields。模型等待退出或 future drop 时只标记本地 dispatch inactive，不追加 Journal；Session 原成功／失败／stop-unknown／直接 request 同批缓存写入路径从该句柄取得冻结观测，合并进原 attempt 终态，并仅在 append 成功后移除对应句柄。记录解释和统计仍只读 Journal，运行态不是第二份持久总账。未观察任何字段不新增 usage/finalFields，确认只来自协议事件，业务成功／stop 不推断；取消、期限、错误及被外层 drop 的等待保留此前已观察计量，迟到工作不能修改已冻结终态。

共享 dispatch 接口显式接收实际 reference 与 attempt number；不得从 frozen request 正文或当前最新键猜测身份。状态锁不跨 stream／await／宿主回调。资格与实际发送仍沿 S7 的原 gate，观测句柄不构成派发许可。该本地真实 dispatch 身份之后可供活动快照区分 running／unknown，不为后续观察预建事件字段或队列。

Python／TS 已有事件累计及失败 cause 传递；取消与有界放弃仍会丢失局部 accumulator，采用同一所有者原则：Session 持按原 reference／number 绑定的本地观测，model 在实际等待前激活、finally 结束本地活动，终态及 stop-unknown 沿原 Journal 批冻结观测并在 append 成功后释放。Python cancel 在 driver 已及时 join 时也须结算原输入的全部 pending；不只超时才结算。已闭合记录不被迟到事件修改，冷开只有持久事实、没有旧运行态。原成功／错误事件确认规则不变，不新增逐事件持久提交或公开凭证／错误字段。

直接 workflow request 的协议结果因 length／tools 被业务拒绝时，原 attempt 仍为 succeeded，保存其计量后再沿原业务错误收尾；稳定 key 不缓存无效正文。有效结果继续把 succeeded attempt 与稳定缓存放在原同一批。原 invocation 已撤销或停止时不能借无效结果提交迟到成功。

## 第一增量验收

公开入口覆盖四种 channel 的已知零与未知、失败用量、原模型／两轴分组、父调查及 child／ask／summary、loop 跨轮同名、共享 turn 的 steer、queued／discarded 空范围、rewind 保留物理消耗、冷开零派发。授权回调重入提交后仍返回原 seq；交付前撤权／未知／关闭零交付，业务状态与 Journal 不变；附件缺失不影响纯数字。每项先运行相关定向，三语言接通后组织真实公开入口集成和最终全量、源码外实际产物消费，独立 Luna／GLM review 由父代派发及验收。新增依赖无必要，包与 schema 版本不递增。

## 第二增量：activity 固定快照

公开入口为 Python `Session.activity(*, conversation_id=None, branch_id=None, head=None)`、TS `Session.activity(options?: ActivityQuery)`，Rust `Session::activity(query: ActivityQuery<'_>) -> Result<Value>`。query 仅 conversationId／branchId／head，空串或非法字段为 `invalid-activity-scope/400`；未知或不在固定路径内的 conversationId 为 `conversation-not-found/404`。分支/head 的解析沿既有 history 合同；generation／loop 没有分支参数。首版快照响应为 `{sessionId,commitSeq,conversations,requests}`，当前本地预览存在时追加 partials；后续 preview 接线扩展同一字段，不先造草稿。原纯投影的 inputs 字段收回到输入进度投影，公开活动不混内部输入表。

Session 在原短提交边界固定所选分支的 records／seq 与本地运行摘要，投影后使用相同固定 owner 及当前 read（空 sources、无 model/tool）检查交付，回调后再次检查生命周期与主体。活动仅含身份、计数和状态，不展开工具参数、结果、消息 content 或模型 payload；含 partial 时另走该请求原材料来源的读取授权。活动读取不能因为 cold 没有 driver 就恢复执行。loop 活动仅显示已提交 active 轮，空闲时显示最近已接纳轮；usage 仍统计全物理 session。

纯 surface 输入只为固定 records、首插 order（语言需要时）、commitSeq 与普通本地摘要：active request 身份、active tool callRef、真实驱动中的 turnId，以及合法 preview。请求的 pending 仅在该原 request 当前 dispatch 活跃时为 running，否则 unknown；succeeded／已接纳 result 为 completed，已失败 attempt 为 failed，owner 的 cancelled／discarded 或实际停止决定使尚未成功者为 cancelled，无 attempt 为 pending。普通 owner 的 completed／failed 不把失败 attempt 改成 cancelled；owner 已收尾则丢弃其 partial，不能用错误的停止分类代替预览清理。更高编号 attempt 决定当前 pending；已提交 succeeded 不因之后 owner 取消降级。请求项携 requestRef／origin／purpose／status／真实 conversationId（直接请求为 null），保留现有两条归属轴，不公布 role 或内部 request owner。

conversation 行由真实主 conversation、程序根调查、child 派生，字段遵循 session-service。根 parentConversationId=null、generation=0；child 按冻结 parent/generation。主 conversation 选择固定路径中的开放主 turn，否则最近已纳入主 turn；无 turn 时 turnId=null、status=idle。根调查和 child 使用自身 turn；当前 turn 的原终态优先，blocked 保持 blocked，未终结且有本地真实 driver 为 working，否则 blocked（冷重开不猜 working）。activity 对终态／无 turn 为 idle；其余按本地实际 model→tool→waiting 显示。等待协调调用属于 waiting：`conversation_observe` 的 inline `wait:true` 与 `conversation_message` 的 `mode:ask` 表示等待；`send` 只登记下个安全边界材料，已有持久 running 且本地 call 实际活跃时按 tool 显示。当前活动模型始终优先。modelCalls 为该 turn 实际唯一 attempt 数（含 answer／ask／summary），toolCalls 为同 turn 唯一已接纳 callRef 数，不复用额度上限或累计计数器。lastEventAt 只取该 turn／request／attempt／call／已提交 message 的现有时间字段的最大值，无保存时间时为 null，不在读取时补当前时间。

根调查行额外携真实不透明 investigationRef，使调用方通过公开 activity 取得后续 usage/facts 引用。恢复换生命周期 id／turn 后，当前根显示新行；旧 request 的真实 conversationId 由冻结 turn 与原开口消息身份 metadata 找回，不能拿 latest 根的 id 替代。child 保留创建时 parentConversationId。conversation scope 只保留指定真实 conversation 及该 conversation 的 request，直接请求不混入。

纯投影先按上述合同补齐，随后 Session 接固定分支和本地摘要；真实工具派发／协调等待的 active 注册由工具执行所有者单独接线，不能以 `call.status==running` 冒充本地活跃。Session 仅持进程内 active callRef 集合，通过内部 `track_tool(callRef)`／`trackTool(callRef)`／Rust RAII guard 端口让原工具批在实际进入调用前登记，等待退出或 drop 时移除；主 turn、调查与 child 通过现有 carrier／ToolChain 端口传同一所有者，不从工具模块导入 Session。登记不构成执行许可，不追加 Journal、不改变 safe／unsafe 的原提交粒度，不把仅声明、解析或授权中的调用列为实际执行。Session 读取在固定 records 的同一短边界复制集合；冷开为空。仅有本地登记但还没有已提交 call 的 safe 调用不构造虚假工具事实。提交后观察复用已验快照，在后续增量接生命周期与有界缓冲；不把本纯函数完成视为观察流已交付。

## 原请求预算的冻结依据

共同响应字段见 [tool-conversations「单次请求预算快照」](../../../specs/tool-conversations/spec.md#requirement-单次请求预算快照)。原生公开 context 读取须依原 requestRef；新部署的同名 model 目录不能改写旧请求窗口。本增量要求 build_request／buildRequest 在实际模型绑定、消息与工具 schema 全部确定后，随原 request 同批保存这次已知的窗口、输入估值、输出预留和 headroom。数据附在原请求，不另建预算账本；各语言采用自身内部记录表示。输出预留为原 request 的实际 maxOutputTokens，headroom 沿当前执行规则固定为0；窗口没有配置时保存未知。估值继续使用现有 wire 输入序列化 UTF-8 字节数除以3向上取整的唯一估算入口，包含实际 messages 与 tools，不包含凭证、模型响应或累计 usage。

压缩的原 answer、summary 与 replacement 是三个独立冻结请求。compactionAttempted 等纯标记修订保留原预算；新 summary 使用自己的 payload 估值；replacement 改变 messages 后必须重估，不能复制原 answer 的估值。窗口和输出预留继续来自同一原模型绑定，不借另一配置或新目录。预算字段不改变实际 wire payload、触发阈值、压缩选择、停止资格或 attempt 归属；本增量不开放 headroom 配置。

后续 context 只读入口在固定物理 seq 捕获请求与原读取资格，响应 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`。剩余量只在四个数值均已知时取 `max(0, W-E-O-H)`，否则为 null；估值与 provider usage 分开。旧记录缺冻结依据时，不能靠当前部署目录或补写日志伪造旧窗口／估值；已保存的原 maxOutputTokens 仍可提供输出预留，其他无法证明的数值为 null。尚未冻结的请求不能借用最近一次请求的预算。公开查询和原材料授权另项实现，不把预算写入视为公开 context API 已交付。

预算公开入口采用 Python `Session.context(request_ref) -> dict`、TS `Session.context(requestRef): ContextBudgetView`、Rust `Session::context(&str) -> Result<Value>`。仅接受非空 opaque requestRef；形状错误为 invalid-context-scope/400，先于关闭状态检查且不问询授权；合法形状随后核对生命周期，未知请求为 request-not-found/404。与 usage 一样，本入口交付数值和身份元数据，不读取 messages 正文、prepared、response body 或 artifact，不发出材料正文；当前 read 使用空 sources、无 model/tool。首个回调前固定完整物理 records／seq 与原 committed owner，先基础 read，再定位该 request 及核对它的原 input／turn／conversation／summary 归属闭包，生成普通数值投影，交付前再次基础 read、主体与生命周期检查。不能用 current branch 或最新 input 过滤旧请求，也不能因新部署移除模型或工具就失去旧数值。response／preview 含正文时的材料来源闭包仍须另行授权，不复用本入口的元数据许可。已保存预算数值违反非负安全整数及原输出预留一致性时，按 corrupt-session 拒绝；缺失依据保持未知，不在读取时重估或回填。具体读取中，contextBudget 缺省或 null 等同没有依据；存在时须为普通 object，数值字段缺省或 null 为未知。已知 W/O 须为正安全整数，E/H 须为非负安全整数；basis O 与原 maxOutputTokens 两者已知时必须一致，basis O 未知时仍可使用合法的原 maxOutputTokens。非法已知值不转成 null；剩余量只在 W/E/O/H 全知时计算。
