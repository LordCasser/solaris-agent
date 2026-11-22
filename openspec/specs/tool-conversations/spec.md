# tool-conversations Specification

共同 Schema：`tool-conversations@0.3.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

设计依据：[对话执行与委派](../../../docs/design/runtime/05-conversations.md)、[服务接口](../../../docs/design/service/02-api.md)。

## Purpose
使调查对话能够在固定配置和当前权限内进行有限的模型与工具交互，保存证据和上下文来源，并在工具错误、预算耗尽、取消或进程重启时保持可解释的结果与恢复行为。

## Requirements

### Requirement: 有界调查与工具权限

调查 SHALL 使用固定工具定义，在执行前检查当前权限及完整参数，并受原期限、模型调用次数和工具数量限制。普通工具批次缺省 SHALL 串行执行；宿主可按下文显式声明有界并行。受监督子 conversation 仍通过 [conversation-delegation](../conversation-delegation/spec.md) 的系统 ToolCall 独立推进，其子项名额不作为普通工具并发额度。

#### Scenario: 模型请求未授权工具
- **WHEN** 模型请求不在允许范围内的工具或资源
- **THEN** 服务不得执行该动作，返回有界工具错误；模型不得借改名或重启获得额外权限和额度

### Requirement: 工具派发携带可选的可信输入提交者

普通工具派发 SHALL 从产生该调用的冻结请求定位本次 interactive 主 turn 的输入归属。恰有一条已纳入的外部输入，且它带可信 `submitter` 时，原生执行上下文与当前工具 execute 授权描述附该提交者的独立快照。来源集合以请求冻结时的当前 turn 为准，历史、排队输入、委派及内部消息不能成为归属。身份 SHALL 不进入 provider 请求、工具 schema、模型参数、公开查询或模型可见结果。既有未参与本能力的路径省略该字段。

宿主 MAY 为某个已声明 MCP 来源的确切工具名配置身份断言策略。该工具 SHALL 在外部派发之前拒绝缺少唯一可信提交者的调用（`submitter-required`）。当前授权和持久派发资格成立时，SDK SHALL 用实际将发送的 prepared 参数、冻结提交者、原输入 ID、稳定调用 ID、宿主配置的目标受众和实际 MCP 工具名请求宿主签发。当前执行授权未通过、签发失败或调用失去派发资格时 SHALL 零 `tools/call`。断言只以 `tools/call.params._meta` 的 `dev.solaris-agent/submitter-attestation` 扩展键发送，禁止从模型参数或工具列表合成该键。宿主与最终服务约定签名和验签策略，验签和业务授权成功后才允许有副作用。每个启用此策略的工具 SHALL 通过其宿主结果投影后才将允许的结果交给 SDK 证据与回执管道。未启用策略时不调用签发器且保持原 wire 形状。

断言不得写入输入、请求、调用证据或公开错误。已经可能执行的 MCP 调用保持原 `unsafe` 未知结果和零自动重派发合同。

#### Scenario: B 在 A 的在途调用中排队
- **WHEN** A 的请求已冻结并派发工具后 B 提交下一轮输入
- **THEN** 此次调用及其接收端验证仍对应 A，B 的下一轮调用对应 B

#### Scenario: 多条外部投递纳入同一轮
- **WHEN** A 的主 turn 已纳入另一条 steer 后冻结请求，模型请求必须有身份的工具
- **THEN** 派发前拒绝该受保护调用，其他工具按原合同继续

#### Scenario: 签发回调期间达到原期限
- **WHEN** 宿主签发已开始，而输入在外部派发前达到原期限
- **THEN** SDK 不发送该调用，按输入期限收尾并配对已接纳的工具调用；已保存的停止决定优先

#### Scenario: 外部写入后没有收到回执
- **WHEN** 独立工具服务已写入登记，而 SDK 恢复时只有原 unsafe 派发记录
- **THEN** SDK 按 `result-unknown` 收束该调用，不再次签发或发送

#### Scenario: MCP 代理改变参数或遗失身份
- **WHEN** 独立服务接到签名覆盖的参数已变动或缺少断言的调用
- **THEN** 独立服务拒绝副作用，SDK 不把断言或敏感错误正文写入模型回执

### Requirement: 显式有界普通工具批并行

interactive、workflow及loop的宿主声明 SHALL 可选提供正安全整数 `limits.maxConcurrentTools`，省略等价于1；generation不支持该字段。该上限随session原配置固定，作用于同一conversation的单批普通工具，不是全服务或委派子项上限。宿主声明大于1表示允许该channel的普通工具相互重叠；服务 SHALL NOT 从 `replay: safe` 推断并行资格，也不得通过运行时配置选择器放大此宿主私有值。

服务 SHALL 按模型原序把连续普通工具分为至多N个声明位置的一组，整组收尾后才开始下一组。`read_artifact`与保留的conversation系统工具 SHALL 作为串行边界；有结束候选合同的调查或委派子对话中的 `end` SHALL 独占原批。interactive 主轮按[最终助手回复合同](../interactive-channel/spec.md#requirement-主轮以最终助手回复完成)处置未启用的 `end`。每组每项仍经原schema/parse、字节预算、同prepared与sources的当前授权和停止/原deadline检查。明确拒绝和参数错误仅影响该项；授权未知时本组不得开始外部动作，并沿原blocked收束。调用额度仍先检查整个模型批，不因分组重置。

服务 SHALL 在外部调用前持久保存该组所有准派发调用的原prepared及可能派发事实，保存失败则该组零派发；已声明但尚未进入派发组的调用不得误记为已执行。外部结果允许以任意顺序返回，但模型可见回执 SHALL 按原声明顺序持久配对。全部原批配对前不得派发下一模型或进行历史压缩。已保存证据用于剩余配对，不为了格式化重做外部动作。

#### Scenario: 五个工具受上限二约束
- **WHEN** N=2且模型一次声明五个普通工具，组内第二项先返回
- **THEN** 至多两个普通工具同时等待，先完整提交前两项原序回执再开始下一组，最终仍为原五项顺序，不增加模型调用

#### Scenario: 读取与委派构成串行边界
- **WHEN** 原批为普通工具、read_artifact或conversation系统调用、普通工具
- **THEN** 前项及其回执完成后才执行系统调用，系统调用收尾后才开始后项，不跨该边界重叠

#### Scenario: 派发组被拒绝保存
- **WHEN** 派发前真实Journal拒绝本组prepared和running事实提交
- **THEN** 本组任何外部工具都不执行，较早组的已保存结果保持，恢复区分本组尚未执行

#### Scenario: 取消发生于并行等待
- **WHEN** 一组普通工具仍在等待时输入停止或session关闭
- **THEN** 停止传给所有本地等待并遵循原有界收尾，迟到结果不得改写已闭合调用、派发下一组/模型或复活输入

#### Scenario: 中断时还有未开始的组
- **WHEN** 进程在一组派发事实已提交后中断，而较后组只有模型声明尚未开始
- **THEN** 冷开不隐式派发；显式恢复保留前组结果未知的事实并将未开始组闭合为not-executed，不静默重做unsafe动作、不重置原额度或期限

#### Scenario: 已接纳等待后仍有未开始调用
- **WHEN** 普通工具、observe等待和后方普通工具在同一批声明，服务在已接纳等待处中断后显式恢复
- **THEN** 先按原调用完成等待回执，再按原声明序把后方未派发调用配对为not-executed/result-unknown；不执行这些调用，也不在原批配齐前请求下一模型或压缩

#### Scenario: snapshot 调用不能成为恢复等待
- **WHEN** observe 的 wait 为false或省略，或 wait=true 但无可等待目标，进程在真实声明提交后中断
- **THEN** 冷开保持零派发，显式恢复不得仅凭可能派发标记将其续为等待；仅实际接纳的 wait=true 调用可按原身份续等

#### Scenario: 恢复保留本 conversation 工具额度
- **WHEN** 主 turn 或 child 在已接纳等待处中断，恢复后下一模型声明会使原累计调用数超过上限
- **THEN** 服务在任何新外部动作前拒绝整个新批；已接纳的系统、非法和未派发位置按原额度计费，同一调用的状态修订不重复计费，父子 conversation 分别计数

### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；当前工具批次取得全部配对回执后才可继续模型。系统创建工具的回执表示 child 已持久创建，允许父模型在 child 运行时继续协调；父调查终态仍须等待其全部后代收尾。其他工具仍以实际调用收尾为配对条件。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作；未知结果仅在原调用允许安全再次执行、当前权限及原额度期限均成立时才可再次执行。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部动作可能已执行，结果未保存且该工具未声明安全再次执行
- **THEN** 服务记录结果未知或中断，不因恢复再次发起动作

#### Scenario: MCP 重连后定义变化
- **WHEN** MCP server 断连后重连且工具 schema 发生变化（新增、修改或移除工具），调用方显式刷新该 MCP 工具源
- **THEN** 注册面跟随刷新后的新 schema：新增工具经 channel.tools 求交后可用，移除工具不再可派发；刷新前的已冻结请求沿其原冻结 schema 与参数执行，不静默改用新参数；刷新失败（仍断连）时沿用原注册面并返回错误，不产生半更新状态

### Requirement: 有界正文与来源读取

工具返回给模型的内容 SHALL 有界，完整材料保留受限来源；知道附件标识或属于同一 session 不构成读取授权。新产生的成功工具回执若省略了本次模型展示正文的后缀，服务 SHALL 在同一正文预算内保留完整 UTF-8 前缀和完整的续读提示。提示 SHALL 明示所引对象为本次完整展示文本，注明是复用原证据字节还是单独保存的展示字节，并给出已装配的 `read_artifact` 及可直接提交的 `{artifactRef,offset,limit}`。`offset` 为该前缀的 UTF-8 字节数，排除提示与分隔符；`limit` 足以读取下一个完整字符且符合工具声明。提示、引用及偏移均须取自本次实际产出。模型可从提示开始无缺口、无重复地读回所有省略的字节，也可从 0 读取同一表示。

新版提示 SHALL 为一个 LF、`[truncated model text; source=<kind>]`、一个 LF 和 `read_artifact({"artifactRef":"<ref>","offset":<offset>,"limit":8192})`，无末尾换行。`kind` 为 `evidence` 或 `projection`。新标记的 `ref` 采用 `p1.` 加 64 位小写十六进制的生产者限定标识。已有裸 64 位内容地址继续可读。底层字节复用与对外生产者定位分别核验。

#### Scenario: 巨大工具结果被保存为附件
- **WHEN** 结果的模型展示正文超过模型正文上限
- **THEN** 模型取得有界前缀及获准引用，后续全文或分段读取重新检查范围和权限；已展示前缀加上从提示偏移开始的所有分页，逐字节等于本次完整展示正文

#### Scenario: 小证据被 formatter 展开为长报告
- **WHEN** 宿主把内联数值渲染为需要截断的多字节报告
- **THEN** 读页取得该次报告的 UTF-8 字节；原数值仍能由宿主从该调用的证据读回，发布引用、翻页以及冷开还原均不再次调用已运行的 formatter

#### Scenario: 展示文本与证据附件相同或不同
- **WHEN** 模型正文被截断，而且原调用已经保存了证据附件
- **THEN** 服务比较写回执时已生成的完整展示字节与原附件；相同则让本次生产者的 `p1.` 引用指向已有附件；不同时才另存此次完整展示字节，并将续读坐标绑定该展示表示和原调用

#### Scenario: 旧引用与短摘要
- **WHEN** 升级后读取旧回执里的附件引用，或大证据经宿主 formatter 生成可完整展示的短摘要
- **THEN** 旧引用自 0 起仍读原附件的 UTF-8 字节，已冻结回执保持原文；短摘要按既有约定展示，允许保留原有证据引用，无须为其增加投影附件、截断提示或强制暴露原证据入口

### Requirement: 工具事实读取的归属范围

按 callRef 读取已提交工具事实（facts、完整值、附件）SHALL 先核对归属：该调用及其所属 turn 必须属于发起读取的同一 submission 树，包含该 submission 经监督委派产生的后代 conversation；或属于 [timeline 分支](../timeline-branches/spec.md) 明确继承的固定前缀。继承读取保持原调用、turn 与 submission 身份，不使截点之后的兄弟事实可用。不满足时以不可寻址拒绝，且 SHALL NOT 发起授权问询。除此之外，跨 submission 的调用即使存在于同一 session 也不构成读取授权。授权描述 SHALL 携带产出工具主体、原 prepared 参数与其声明的材料来源。

#### Scenario: 读取本树后代 child 的事实
- **WHEN** 父 submission 的调查或主 turn 读取其委派 child 用配置工具产出的已提交调用
- **THEN** 归属成立（child 的 turn 携带父输入身份），读取进入授权；授权描述含产出工具名与其声明来源

#### Scenario: 伪造或他人的 callRef 不可寻址
- **WHEN** 读取方提供一个 requestId 或 turn 归属不属本树的 callRef（含日志中真实存在的他人记录）
- **THEN** 以不可寻址错误拒绝，宿主授权回调不被问询，返回值与存在性均不泄露

### Requirement: 完整上下文预算

服务 SHALL 在每次模型调用前对固定内容、历史、工具定义、模型会实际收到的技能正文和输出预留检查完整预算。估算与派发 SHALL 使用相同的模型可见正文，技能由本次请求冻结的来源和会话快照提供。发送前仍须核对当前读取授权。conversation 主请求超预算时仅可采用下文规定的 W-05 阻塞压缩；无合法压缩机会、压缩失败或仍超预算时 SHALL 按 context-budget 收尾，不删除约束或截断历史。generation 和 workflow 的无 conversation 直接请求不进入该压缩路径。恢复不得读取新部署的技能正文来替换原快照，不重置原额度和期限。

#### Scenario: 技能正文使请求达到预算
- **WHEN** 一条请求在实际加入快照中的技能正文后达到或超过输入预算
- **THEN** 依既有一次性压缩规则处理；压缩不可用或仍不够时返回 `context-budget`，超预算请求零发送

#### Scenario: 工具结果加入后预算不足
- **WHEN** 工具回执已保存且配对，下一模型请求超预算，且没有合法压缩机会或压缩后仍无法满足预算
- **THEN** 服务保留历史和证据，按预算失败收尾，不继续生成或截断原输入

#### Scenario: 本地估算允许但服务端报告超限
- **WHEN** endpoint 返回明确的 context-overflow
- **THEN** 服务进入下文规定的阻塞压缩判定；无法压缩时以预算错误结束，不按可重试网络错误反复发送相同内容

### Requirement: 停止传播与收尾

调查及工具 SHALL 沿创建归属接受停止，父级等全部收尾后取得结果或结束；已终结记录不因重启或迟到结果被重新执行。

#### Scenario: 调查尚未开始便被取消
- **WHEN** 调查已持久创建但首个请求尚未派发，父流程停止
- **THEN** 服务直接通用收尾，不为完成取消先调用模型，活动名额在收尾后释放

### Requirement: Conversation 主请求按完整预算阻塞压缩

Conversation 主请求 SHALL 按完整输入估值、输出预留和安全余量计算预算。仅当本地输入达到预算，或 endpoint 明确报告 context-overflow 时，服务才可为当前主请求启动一次阻塞压缩。恢复 SHALL 继续同一压缩机会，不得重置主请求剩余额度或 deadline。除该预算与溢出自动触发路径外，`interactive` 通道主对话另可在空闲边界按 [interactive-channel](../interactive-channel/spec.md) 的显式手动压缩合同主动触发一次压缩；该手动路径共享本规格的闭合步选区、固定层与输入原文保留、五节结构与 `[ref:ID]` 校验、严格缩短及已存候选恢复纪律，不改变 `generation`、无 conversation 直接请求或其他通道的自动触发条件。

#### Scenario: 输入未达到预算
- **WHEN** 完整输入估值 `P` 小于可用输入预算 `B`
- **THEN** 服务可发送冻结的主请求，不创建压缩记录

#### Scenario: 本地输入达到预算
- **WHEN** 完整输入估值 `P` 大于或等于 `B`，且当前主请求有剩余 attempt 和有效期限
- **THEN** 服务持久化一次压缩机会和选定历史范围，使用摘要请求处理；若没有合法历史前缀则按 context-budget 失败并保留原上下文

#### Scenario: endpoint 报告上下文超限
- **WHEN** 本地检查允许发送但 endpoint 返回明确的 context-overflow，且当前请求尚未使用压缩机会
- **THEN** 服务进入同一阻塞压缩路径，不按网络错误重复发送相同 payload

#### Scenario: 同一请求恢复后再次达到预算
- **WHEN** 请求已持久记录本次压缩机会已使用，恢复或后续 attempt 再次触发上下文超限
- **THEN** 服务不得创建第二次压缩，并按预算错误收尾

#### Scenario: interactive 空闲手动触发复用同一压缩纪律
- **WHEN** `interactive` 会话处于空闲且下一主请求尚未存在，调用方通过显式手动压缩入口对已闭合历史前缀触发压缩
- **THEN** 服务按本规格的闭合步选区、原文保留、五节与引用校验、严格缩短及最多两次 attempt 纪律生成并原子采用摘要，不改变原历史且不影响非 `interactive` 通道的触发条件

### Requirement: 摘要只处理闭合的历史前缀

服务 SHALL 只对同一 conversation 中工具调用和回执均已闭合的最老历史前缀生成摘要。选区 SHALL 保留当前 turn 已纳入输入、最近完整交互及至少 `keepRecentTokens` 的近期原文；工具调用及对应结果 SHALL 保持配对。摘要请求 SHALL 使用原主请求的 endpoint、model 和 deadline，不携带工具定义，且最多两次 attempt。摘要输入自身超过上下文预算时 SHALL 失败，不递归拆分或再次摘要。

闭合边界 SHALL 从同一固定分支快照的已提交事实派生，不要求整个 turn 已终结。step 由该 conversation 已提交的 assistant 决策消息标识；仅 answer 采样产生决策，summary、ask 和压缩替换请求不得额外产生 step。该决策所属逻辑请求无 pending attempt、其声明的全部工具调用均按原 callRef 与对应 callId/turn 配对后，该 step 才可进入闭合前缀；后续请求或其它 conversation 的 pending attempt 不使较早 step 重新开放。选区不得越过未闭合 step，也不得读取兄弟分支的回执使原前缀闭合。固定指令与范围外消息保留，范围内已纳入输入仍按下文原文保留合同投影；不增加持久 StepRecord 或独立闭合账本。

#### Scenario: running turn 内已有闭合 step
- **WHEN** 调查或 loop 调查的 turn 仍在运行，较早 answer 的工具回执已全部提交，准备后续 answer 时完整输入达到预算
- **THEN** 服务可以在同一 conversation 的较早闭合 step 末尾选择摘要前缀，保留输入原文、固定指令和近期尾部，不必等整个 turn 终结

#### Scenario: 同名调用标识与兄弟回执不能提前闭合
- **WHEN** 一个 step 的原 callRef 仍未配对，但另一个 step 或兄弟分支已有相同 provider callId 的回执
- **THEN** 原 step 仍未闭合，压缩不能越过它；summary、ask 或替换请求本身不产生额外可压缩边界

#### Scenario: 工具批次尚未闭合
- **WHEN** 历史范围内仍有未配对的 assistant tool call 或 tool receipt
- **THEN** 服务不得切分该工具组或准备摘要请求

#### Scenario: 摘要源超出自身预算
- **WHEN** 选定历史范围连同摘要指令超过摘要请求可用预算
- **THEN** 服务不发送摘要请求，保留原有效历史并按 context-budget 失败

### Requirement: 摘要候选通过验证后才可替换上下文

摘要候选 SHALL 正常结束、非空、无工具调用，并包含且仅包含任务与约束、事实与证据、已完成动作、未决问题、当时的工作位置五节。摘要引用 SHALL 只指向源范围登记的既有 ID，并使用 `[ref:ID]` 形式。服务 SHALL 对摘要、程序保留的原始输入及来源说明组成的完整替换块检查缩短，并重新估算完整主请求；仅当新估值严格小于 `B` 时才可采用。候选无效、替换块未缩短或新请求仍超限时，服务 SHALL 保留原上下文且不得追加修复摘要调用。

#### Scenario: 摘要格式或来源引用无效
- **WHEN** 摘要为空、截断、缺少章节、产生工具调用或引用了选区外/不存在的 ID
- **THEN** 服务丢弃候选，不替换历史，并按 context-budget 失败

#### Scenario: 保留原文后完整请求仍超限
- **WHEN** 摘要文本本身较短，但加入必须保留的输入原文和来源说明后，完整请求仍满足 `P >= B`
- **THEN** 服务不采用候选，保留历史与证据并按 context-budget 失败

#### Scenario: 候选通过并采用
- **WHEN** 候选通过结构、引用、缩短和完整预算检查，且源请求仍为 turn 当前请求
- **THEN** 服务在同一提交中保存替换范围、摘要采用事实和新的主 requestRef；新请求继承源请求剩余 attempt 额度，旧请求与 attempt 保持不变

### Requirement: 压缩保留原始输入并隔离冻结请求

服务 SHALL 从不可变 history 和输入记录重建被替换范围内的已接纳输入原文，按原顺序保留其主体与 requestId、submissionId、messageId 和 entry 标识。摘要不得改写输入原文或将它伪装成 system 指令/新 user 消息。历史日志和既有 request payload SHALL 保持不变；仅带有 `History.compaction` 的新请求可投影摘要替换范围，并保留范围外及后续追加的消息。

#### Scenario: 历史用户输入落入压缩范围
- **WHEN** 压缩范围包含已接纳的外部输入或内部调查初始任务
- **THEN** 新请求保留逐字输入及其来源标识，且不重复输入、不覆盖范围外历史

#### Scenario: 既有请求已冻结
- **WHEN** 压缩创建或采用后，日志中仍有引用旧 history 前缀的 request
- **THEN** 旧 payload 仍按原前缀还原，执行切换至原子提交的替代请求，不再重发被替代请求

### Requirement: 取消和恢复不得采用失效候选

服务 SHALL 在摘要采用、错误处理和恢复时核对源 request 仍是 turn 当前有效请求。阻塞摘要只服务于该源请求；源请求取消或失效后，迟到摘要结果和错误 SHALL 只进行有限收尾，不得替换上下文、终结后续请求或启动独立压缩。恢复 SHALL 对未完成摘要沿用已持久化的摘要请求和原期限；已持久化候选 SHALL 先复核后采用，不得重新采样。

#### Scenario: 取消先于摘要采用提交
- **WHEN** 源主请求取消已先持久化，随后摘要候选或摘要错误返回
- **THEN** 服务取消并收尾摘要，不采用候选、不让迟到错误影响后续 turn

#### Scenario: 摘要已在途时进程重启
- **WHEN** 摘要 attempt 已记录但结果尚未持久化
- **THEN** 服务恢复同一 summary request，在原期限及两次 attempt 上限内继续，不创建第二条 compaction 记录

#### Scenario: 候选已持久化后进程重启
- **WHEN** summary request.result 已保存但 compaction 尚无 replacement
- **THEN** 服务校验并采用原候选，不再次调用摘要模型

### Requirement: 本机与 MCP 工具使用统一执行事实

服务 SHALL 支持宿主在本机定义的工具处理器及可选 MCP 工具，将模型 ToolCall 通过同一语义的参数验证、当前权限、预算、执行登记、证据持久化、配对和恢复边界处理。本机工具 SHALL 不依赖 MCP 服务或 MCP 可选依赖。

#### Scenario: 未安装 MCP 时调用本机工具
- **WHEN** 宿主只安装核心包并登记本机工具，模型提出获准调用
- **THEN** 服务验证参数并执行该处理器，保存证据及配对回执，父流程能读取其已提交事实

#### Scenario: 本机与 MCP 工具发生等价失败
- **WHEN** 两种工具分别发生参数错误、明确失败或可能已执行但结果未保存
- **THEN** 服务按同一语义区分未执行、失败及结果未知，不因工具位于本机而假定可以安全再次执行

### Requirement: 工具事实保留结构化结果状态

服务 SHALL 为公开事实保留足以区分成功、明确失败、未执行、取消和外部结果未知的结构化状态及原因。成功事实 SHALL 以已保存证据、成功配对回执和调用收尾为依据，不根据模型自述、executor 临时返回值或格式化错误文本推断。

#### Scenario: 外部动作结果未知
- **WHEN** 调用可能已经执行，进程中断或连接丢失且没有保存结果证据
- **THEN** 公开事实不能将其表示为成功或确定未执行，恢复仍受原安全再次执行合同约束

#### Scenario: 证据已保存但调用尚未成功收尾
- **WHEN** 结果证据已经提交，而配对回执未提交或最终按取消收尾
- **THEN** 读取能够区分已有证据与调用成功，不能将该记录计作成功配对的工具事实

### Requirement: 全局注册与分层工具选择
SDK SHALL 另提供 MCP 工具源工厂（声明 server 启动命令）；宿主在装配前显式连接该源并列出工具，连接、握手或列出失败属 `invalid-channel` 家族并发生在任何 session 之前。装配 SHALL 保持同步：以已连接源列出的工具名解析注册面并与 channel.tools 求交；未连接的源或未注册名以 `invalid-channel` 拒绝。每个 MCP tool 转换为与本地工具同一形状的工具定义（名称加稳定前缀、parameters 取其 inputSchema、执行调用其 call_tool、来源标识该 server、replay 按外部副作用处理），使其经 registeredTools 参与同一参数验证、当前权限、预算、执行登记、证据持久化、配对与恢复边界。SDK SHALL 提供该工具源的显式刷新入口：重连并重新列出工具后整体替换该来源的注册面；刷新不影响已冻结请求。MCP client 依赖 SHALL 是可选的（Python 固定 modelcontextprotocol python-sdk 2.3.x，其他语言使用其最新稳定官方 client SDK）；未安装时本地工具路径零依赖。

#### Scenario: MCP 工具经统一执行事实路径
- **WHEN** 声明了 MCP 工具源且 channel.tools 允许其名称，模型发起调用
- **THEN** 该调用与本机工具走同一参数验证、prepared 授权、证据保存与回执配对；不因工具来自 MCP server 而绕过任何边界

#### Scenario: 断连后未刷新
- **WHEN** MCP server 断连且调用方未显式刷新
- **THEN** 注册面保持刷新前状态，新调用按原定义执行并由其执行结果表达成败；注册面不自动变化

最终工具 SHALL 是有效用户工具和 SDK 按场景注入的系统工具。系统保留名不接受用户注册；end 与生命周期工具仍受原完成协议、target、代数和控制归属约束。公开 conversation 配置 SHALL 不再接纳 modelTools；实际请求仍冻结当时提供的 schema，模型伪造未提供工具不得执行。

#### Scenario: 默认继承与显式空集合
- **WHEN** channel 允许 A/B，conversation 分别省略 tools 或声明 tools=[]
- **THEN** 前者可使用 A/B，后者无用户工具；适用的系统工具仍按原条件注入

#### Scenario: conversation 选择超过 channel
- **WHEN** 全局注册 A/B/C，channel 允许 A/B，conversation 选择 B/C
- **THEN** 有效用户工具仅 B，C 不进入请求也不得执行

#### Scenario: 无工具单次请求
- **WHEN** generation 或 workflow 直接 request 使用模型
- **THEN** 不因 channel 或其他 conversation 注册了工具而取得工具或创建 conversation

### Requirement: 配置选择与工具执行上下文
workflow SHALL 用 configurations 表达具名普通生成/调查配置，不定义独立 role 运行身份；持久执行选择 SHALL 可由 configurationKey 定位。工具执行上下文 SHALL 包含 configurationKey、generation、parentConversationId（根为 null），以及已有 session/conversation/turn/call 标识；这些信息不替代当前授权。

#### Scenario: 根与 child 执行同一注册工具
- **WHEN** 工具分别在根和 child 中执行
- **THEN** 上下文反映各自真实配置和归属，wrapper 不需依赖 role 字符串辨认执行位置

### Requirement: 活动中的工具调用摘要

活动投影 SHALL 从原工具调用及回执事实派生工具状态，至少能表达 `not-executed`、`running`、`completed`、`failed`、`cancelled` 与 `unknown`。摘要可返回 callRef、工具名、状态、已提交时间及参数摘要，但 SHALL NOT 将工具参数或结果值内嵌在活动/观察事件中。完整工具值 SHALL 仅通过既有 `read_tool_value` 路径交付并逐次检查当前授权。

#### Scenario: 工具未实际派发
- **WHEN** 调用已被拒绝或配对为未执行，且没有外部执行证据
- **THEN** 活动显示 `not-executed`，不能误报 running、completed 或 unknown

#### Scenario: 外部执行结果不确定
- **WHEN** 工具可能已执行，但中断前没有保存结果证据
- **THEN** 活动显示 `unknown`，不得猜测为确定成功或确定未执行

#### Scenario: 工具执行中及完成
- **WHEN** 派发已持久记录，随后工具结果与配对回执已提交
- **THEN** 活动按已提交事实依次呈现 running 和 completed，摘要不包含参数/结果值

#### Scenario: 调用方读取完整工具值
- **WHEN** 调用方通过 `read_tool_value` 请求相应参数或结果且当前权限成立
- **THEN** 服务只返回被授权读取的值；失权时拒绝读取，即使活动摘要已可见

### Requirement: Interactive 工具事实按真实会话读取

既有工具事实与值读取 SHALL 支持 interactive 的 `{requestId,conversationId}` scope，workflow 保留 `{requestId,investigationRef}`；两个选择互斥。事实 SHALL 包含真实 conversationId，workflow 保留真实 investigationRef，interactive 不伪造调查身份。原 input/turn、conversation、callRef 与提交截点共同固定读取范围；游标不得跨 scope。权限 SHALL 从原输入绑定解析材料及工具来源，并检查当前 read 权限，不要求旧工具仍注册为可执行工具。

#### Scenario: 读取旧 turn 的工具事实
- **WHEN** 同一主 conversation 已进入新 turn 或已 rebind，调用方按旧 requestId 与 conversationId 查询
- **THEN** 返回旧 turn 的原工具事实，不混入新 turn、新绑定或其他 child 的调用

#### Scenario: 使用另一 scope 的 callRef 或游标
- **WHEN** 调用方把其他 input/conversation 的 callRef 或游标提交到当前工具值读取
- **THEN** 服务拒绝跨范围读取，不交付该工具参数或结果

### Requirement: 单次请求预算快照

服务 SHALL 允许按 requestRef 只读获得该冻结请求所用模型的 `contextTokens`（窗口）、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 及 `remainingInputTokens`。输入值 SHALL 从该 request 的实际模型身份、序列化 payload、工具定义及既有预算估算规则派生，而非 session 累计 usage。响应 SHALL 为 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`，未知数值为 null。`remainingInputTokens` SHALL 为已知预算差额与零的较大值；无冻结请求时不得借用其他请求的数值。`estimatedInputTokens` SHALL 明确为估值。窗口未知时 SHALL 返回未知，不得猜测默认值。该读取 SHALL 不采样模型、不压缩、不写账本且不改变工作状态。

#### Scenario: 冻结请求具有已知预算
- **WHEN** 调用方查询一个已冻结且 model 窗口已配置的 request
- **THEN** 服务按该 request 的具体模型和 payload 返回窗口、估值、输出预留、headroom 和剩余输入预算

#### Scenario: 实际 usage 与估值不同
- **WHEN** provider 最终报告的 prompt usage 与预算估值不相等
- **THEN** context budget 仍表示冻结 request 的估算值，provider usage 仍由原用量合同表达，两者不互相覆盖

#### Scenario: 模型窗口未知
- **WHEN** request 使用的模型没有已配置的 context window
- **THEN** 服务将窗口及依赖它的余量表达为未知，不借用其他 model 或硬编码默认值

#### Scenario: 同 session 存在不同冻结请求
- **WHEN** session 有历史 request、retry 或摘要后新 request
- **THEN** 每个 requestRef 查询仅返回该 request 自己的模型与 payload 预算，不使用后续输入或替代请求覆盖旧视图

#### Scenario: 只读查询
- **WHEN** 调用方查询预算视图
- **THEN** 服务不发送模型请求、不触发压缩、不追加 Journal 记录，也不修改 frozen payload 或 usage

### Requirement: 工具事实范围和真实身份

interactive 事实读取 SHALL 支持正常完成的主 conversation 和原输入所属 child；child 使用自身 turn 和真实父子归属，不要求其 turnId 与主输入相等。所有返回事实 SHALL 含真实 conversationId；workflow 另含 investigationRef，query scope 仍互斥。跨原输入/turn、未获准目标和跨 scope cursor SHALL 拒绝。

#### Scenario: 已完成 child 查询
- **WHEN** interactive child 正常完成且原调用方具备当前读取权
- **THEN** 原 requestId/conversationId 可读取 child 的工具事实及值，并保留自身 turn/call 范围

#### Scenario: workflow 事实关联活动
- **WHEN** 查询获准 workflow investigation 的工具事实
- **THEN** 每项同时含真实 conversationId 和 investigationRef，可与工具事件关联

### Requirement: 事实句柄永久失效

删除后旧句柄 SHALL 不能交付工具事实、inline 值、artifact 值或空页。读取 SHALL 在异步授权等待前后及交付前复核旧对象可用性，不能从同 ID 新对象取得数据。server/session close 的原观察失效合同 SHALL 同样适用。

#### Scenario: 删除完成后读取旧证据
- **WHEN** 删除空闲 session 完成后通过原 Session 查询工具事实或值
- **THEN** 返回句柄不可用错误，不返回保留在内存中的证据

#### Scenario: 授权等待期间删除并重建
- **WHEN** 旧读取在授权等待期间跨过删除及同 ID 显式重建
- **THEN** 旧读取失败，新 session 的数据不受影响

### Requirement: 工具参数唯一持久事实

模型toolCalls及其原始arguments SHALL 作为原请求的一份不可变事实保存；消息、执行调用、计数和终态更新 SHALL 引用原事实，不因参数重复造成合法响应的record-too-large。恢复 SHALL 保留原provider调用身份、原callRef及工具配对。解析后的执行参数 SHALL 固定为独立快照，不因重启、实现变化或参数同值而重新parse或换来源。

#### Scenario: 大参数与最大范围内的输入合批
- **WHEN** 48,000字节输入收到合法单工具响应，参数blob分别为200,000、490,000和520,000字节，完整默认观察流低于512KiB且无更早停止
- **THEN** 三语言均完成，原工具只执行一次、模型共两次，原事实及值分片正确，所有Journal批次仍不超过1MiB

#### Scenario: 转义和多工具调用
- **WHEN** 原协议限制内的响应包含需要JSON转义的参数或多个provider调用
- **THEN** 历史、工具执行、事实读取与冷恢复保留每个原调用及参数，不交叉配对或因重复编码超限

#### Scenario: 原结果已提交但工具批次未提交
- **WHEN** 模型工具结果已持久保存，后续工具批次部分写入便中断
- **THEN** 冷恢复采用原模型结果建立原工具批次，不重采样，不从孤立文件补成成功，不重复外部工具

#### Scenario: 已解析参数后关闭并恢复
- **WHEN** 执行参数快照已保存，派发前关闭，随后显式恢复
- **THEN** 使用原参数和原callRef，不重跑parseArguments，当前授权和原安全重放规则仍适用

#### Scenario: 参数文件写入失败
- **WHEN** 参数内容文件写入失败且Journal仍可用、没有更早停止
- **THEN** 记录真实storage-failed和未执行事实，不伪装参数校验错误、模型网络重试或工具已执行；Journal自身追加不明仍停止派发并等待明确恢复

#### Scenario: parse扩展后的参数超过存储上限
- **WHEN** 合法原始参数经parseArguments转换后，序列化执行参数超过既有maxArtifactBytes
- **THEN** 三语言均记录tool-arguments-too-large和未执行事实，不写入超限参数文件，也不派发工具

### Requirement: 工具派发以协议适配层接纳并归一化的轮次为依据

工具派发 SHALL 以协议适配层接纳并归一化后的**工具轮次**为依据。满足既有完整流结束条件、且累积调用通过与 `tool_calls` 轮次相同的协议结构校验 `stop` 响应，若携带非空工具调用列表，SHALL 归一化为 `tools`，与 `tool_calls` 响应使用相同的工具处理规则（保留原调用身份、顺序与参数，并照常经过参数校验、当前授权、停止、期限与持久派发）。

普通文本中的工具描述不构成工具调用。`length`、不完整流与错误响应 SHALL NOT 因含有调用片段而升级为可派发工具轮次。

该归一化 SHALL 在协议适配层完成，使结果对象从不携带"普通停止 + 工具调用"这一自相矛盾的形状；下游不得再为其补判据。

#### Scenario: 普通停止标记伴随结构化工具调用
- **WHEN** 响应以 `finish_reason: stop` 结束，且累积调用通过既有工具调用协议结构校验、形成非空列表
- **THEN** 该结果被归一化为工具轮次，工具照常派发；不得把它当作普通文本停止，也不得当作遗漏 end 的纠正输入
- **AND** 三种语言产生相同的归一化结果与相同的派发观察

#### Scenario: 普通停止标记伴随结构不完整的调用
- **WHEN** 响应以 `finish_reason: stop` 结束，但累积调用未通过既有工具调用协议结构校验
- **THEN** 按 `invalid-stream` 拒绝，不派发工具，不将其解释为遗漏 end

### Requirement: 宿主拒绝的参数不改成 SDK 的判定

工具参数准备分两步：SDK 自己解析 JSON 并按声明 schema 校验；通过后交给可选的宿主 `parse` 回调转换，再校验一次。

**SDK 自己判定失败**时 SHALL 用 `invalid-arguments`（附 `$` 起点的字段路径与 `expected`）。**宿主 `parse` 回调自己拒绝**时 SHALL 原样透传它给出的 code 与诊断，SHALL NOT 改写成 `invalid-arguments`——宿主比 SDK 更清楚它为什么拒绝，改写会丢掉宿主报告的真实原因。

`schema` 类失败与宿主 `parse` 失败在判决上同属「已受理但失败」（见上一条），区别只在 code 归属。

#### Scenario: 宿主 parse 抛出自己的拒绝码
- **WHEN** 参数通过 JSON 解析与 schema 校验，但宿主 `parse` 回调以 `forbidden` 拒绝
- **THEN** 该调用记为 `failed`/`forbidden`，工具 `execute` 次数为 0
- **AND** 三种语言产生相同的 code；不得把它改写成 `invalid-arguments`

### Requirement: 参数解析失败是失败，不是未执行

一个已被受理的调用若在派发前因参数无法解析或校验失败而终止，SHALL 记为 `failed`（code 为 `invalid-arguments`），SHALL NOT 记为 `not-executed`。判据是该调用是否已被受理并尝试解释：`not-executed` 只属于「从未被尝试执行」的调用（被批次拒绝、未轮到、被停止抢先闭合），而参数已被模型提交、SDK 已尝试解析并失败的调用是一次**已发生的失败**。

该判据与 `replay` 档位、与协议适配层的归一化无关：无论调用来自 `tool_calls` 轮次还是由 `stop` 归一化而来的轮次，都按同一形状收尾。

#### Scenario: 结构完整但参数不是合法 JSON
- **WHEN** 一个工具轮次里的调用结构完整（id、name 非空且唯一），但参数文本不是合法 JSON
- **THEN** 该调用记为 `failed`/`invalid-arguments`，工具 `execute` 次数为 0
- **AND** 三种语言产生相同的状态与相同的 `code`；不得记为 `not-executed`

### Requirement: 派发前登记时机由 replay 声明决定

工具声明 SHALL 通过 `replay`（`safe` / `unsafe`）声明"重复派发同一调用在外部是否安全"。该声明决定**何时**登记派发事实（`unsafe` 更早，`safe` 紧贴 `execute`），但 SHALL NOT 决定一个尚未派发的调用被读作"已派发"还是"未执行"——后者只取决于该调用是否跨过自己的派发线性化点：

- `unsafe`：在 `execute` 之前先提交该调用为 `running`（连同其声明与批次草稿）。崩溃留下的形状是"结果未知的已发出调用"，绝不是一个没有记录声明的调用。
- `safe`：**不**在授权前登记。它的派发事实在**进入 `execute` 前的那一刻**提交（与 `unsafe` 同一线性化点，见下）。若进程在该事实提交**之前**终止，该调用保持 `not-executed`，宿主据此可知它确定没有发生。
- 一旦派发事实已经提交，两档在任何终止原因下（崩溃、取消、停止、期限）SHALL 留下相同的形状：调用为已派发、结果未知，并保留其材料归属；`not-executed` SHALL NOT 用于派发事实已提交的调用，否则等于伪造"没有发生"。
- 同一模型声明批中的每个调用 SHALL 独立区分**声明事实**与**派发事实**，且该区分 SHALL NOT 由 `replay` 档位决定。声明、配对占位或额度预留本身 SHALL NOT 构成派发。尚未跨过自身持久派发线性化点的调用——包括串行批里未轮到的兄弟（无论其 `replay` 档位）与尚未开始的后续组——冷开读取与显式恢复收尾均 SHALL 为 `not-executed`。
- 并行组的一次派发提交 SHALL 同时构成其覆盖的每个准派发成员的线性化点（不覆盖被拒绝的成员与后续组）。该提交之后仍无已提交结果的成员为结果未知。

**派发的线性化点** SHALL 是那条持久化的派发事实本身：先提交事实，再调用宿主处理器。因此「事实已提交、宿主尚未执行」这个窗口（崩溃、被杀）SHALL 按已派发、结果未知记录。这是刻意的保守方向——一个可能未发生的外部动作被记为未确认，代价是宿主可能放弃一次可重试；反过来把已发出的动作记为未发生，代价是不可恢复的重复副作用。该选择在三种语言实现上 SHALL 一致，且 SHALL NOT 依赖"宿主函数是否真的跑起来"来事后修正。

两档的区别 SHALL 只体现在**崩溃后留下的公开事实**，两者都不 SHALL 触发恢复时的自动重新派发：恢复按既有边界收尾，重试由宿主显式提交新输入。`replay` SHALL NOT 被用于推断并行资格或放宽额度。

#### Scenario: 崩溃窗口下的两档形状不同
- **WHEN** 一批工具在进入 `execute` 之后、回执提交之前进程终止
- **THEN** 已提交派发事实的调用在公开工具事实中为 `running`/结果未知；尚未跨过自身线性化点的调用（无论 `replay` 档位）为 `not-executed`；两者都不被恢复逻辑自动重做
- **AND** 同一声明在三种语言实现上产生相同的公开状态、相同的输入终态与相同的模型调用次数；内部日志编码可以不同

### Requirement: 附件成功页完整编码并按字节推进

系统 `read_artifact` SHALL 继续接收 `{artifactRef,offset,limit}`。`offset` 是目标表示的 UTF-8 字节位置，`limit` 是本次原始片段字节上限（1–8192）。成功工具消息的 `content` SHALL 是一个完整可解析的 JSON 对象，含原请求的 `artifactRef`、字符串 `text`、下个绝对字节位置 `nextOffset` 及布尔 `done`。选片须同时满足原始片段上限和完整 JSON 工具正文的 8192 字节上限，计入字符串转义、字段、坐标及定界符。该系统页 SHALL 用专用编码直接形成最终正文，成功页与调用配对，页对象不再被截断、生成新附件或发布新的续读目标。

起点若落在一个字符内部，沿既有工具语义向前对齐到下一个完整字符。终点须落在完整字符边界。`text` 解码后与所取字节逐字节相符；`nextOffset` 等于实际终点，`done` 当且仅当已到原表示字节末尾。非尾成功页 SHALL 含非空片段且严格推进。

#### Scenario: 满页含需要转义的文本
- **WHEN** 模型请求 `limit=8192`，材料含连续引号、反斜线、换行、控制字符及跨页中文
- **THEN** 下一次 provider 请求的 tool 正文是预算内的完整 JSON，即使本次能放入的原始字节少于 `limit`；逐页使用原引用和 `nextOffset` 可读完，页的 `text` 拼接后与目标字节一致，原业务工具只执行一次

#### Scenario: 最后一页及恰在末尾
- **WHEN** 剩余字节均可放入本页，或请求从末尾开始
- **THEN** 返回 `done=true`、`nextOffset` 等于原长度；从末尾开始时 `text` 为空

#### Scenario: 请求范围非法或不可能前进
- **WHEN** 起点超出原长度、参数越界，或原始片段上限无法容纳对齐后位置的首个完整字符
- **THEN** 返回有界的 `invalid-arguments` 错误且无成功页；完整回执预算也放不下可推进片段时同样显式失败

### Requirement: 续读材料绑定原生产者并保留来源

服务 SHALL 在发布新续读提示前持久保存相应字节，以及能唯一还原本次表示、原产出调用和字节完整性的关联。关联和带提示回执对读者须一同生效。新引用及每个成功读页 SHALL 带有必需的来源依据（provenance），可由受信的已提交记录唯一还原，包括原 callRef、原 conversation/路径归属、原产出工具、原 prepared 快照及声明来源。面向模型的参数仍只有现有三个字段。受信归属不得由正文内自报的引用、同名工具的新配置、磁盘上恰好存在的文件或任意相等的 digest 代替。

读取 SHALL 遵循所选路径及目标 conversation 的可达调用顺序和既有同批串行边界。对不可寻址的调用不问询宿主、不读取正文。对可寻址的调用，先用该页的原读取参数检查 `read_artifact` 操作的当前 `read`，通过后再用原产出工具与其原 prepared 参数检查具体资源的当前 `read`。两项均只携该产出声明的来源。第一项通过前不得解开 prepared 附件；其后只可为第二项还原必要的参数快照，两项都通过之后才可读取并交付目标正文。拒绝与不明分别遵循现行拒绝与 blocked 规则。分支授权合同见[路径固定的读取与来源授权](../../../../specs/timeline-branches/spec.md#requirement-路径固定的读取与来源授权)。

任何再次交付预览或页材料的既有入口，包括后续冻结请求、采用压缩后的请求、冷开历史和宿主读取，SHALL 依其原入口复核此次实际消费的必需来源和原具体资源。保存页值、已允许的读取或压缩均不得消除该依赖。既有引用按原证据语义及原路径归属解释。新展示引用若缺少可验证的必要关联，SHALL 停止交付，不得降级为旧引用、用空来源授权或选取另一业务调用。

#### Scenario: 同一内容在两条路径或同一路径由不同资源产生
- **WHEN** 分支 A 的截点后调用与分支 B 的调用字节相同，或目标 conversation 内先后两次以不同 prepared、来源产生相同字节
- **THEN** 只属于兄弟的调用不可寻址，B 可读取自己可见的继承前缀；每个新提示读回时只按实际发布它的调用授权，撤销其中一项资源后不得从另一个允许的生产者取得该页；共享落盘字节不转移归属

#### Scenario: 撤权发生在连续页之间或下次交付之前
- **WHEN** 第一页曾经获准，之后读取操作被拒绝，或原资源的读取权被拒绝或变为不明
- **THEN** 新页执行遵守两道门及其顺序，零目标正文读取和交付；后续消费已保存页或其必需来源的请求同样按当前权限停止，不发送失权材料

#### Scenario: 采用摘要并冷开后续读
- **WHEN** 产出调用与回执已提交，所在前缀经合法压缩，随后关闭会话、丢弃索引并重新打开
- **THEN** 查询与打开零派发；原路径、会话和权限成立时仍可用原坐标继续读同一字节流；已冻结请求及已提交页用原材料恢复，不重跑宿主 formatter、业务工具或已完成的读页

#### Scenario: 展示材料写入或归属提交中断
- **WHEN** 展示字节写入失败，或文件已写但带归属的回执批次未完整提交
- **THEN** 不发布可续读的成功提示，已有证据保持原义；沿既有存储失败、停止或显式恢复规则收尾，同一调用保持配对，孤立文件不能补成成功，未知外部结果不能为续读而重派发

#### Scenario: 已发布的材料或归属损坏
- **WHEN** 新提示对应的已提交字节缺失、长度或 digest 不符，或其原生产者和来源关系缺失、矛盾或不可还原
- **THEN** 无可达生产者统一返回 `artifact-not-found`。已核实新引用的受信归属并通过两道读权后，文件缺失、长度或 digest 不符返回 `artifact-unavailable`（存储不可用，503）。受信记录自身矛盾沿 `corrupt-session`。各失败均零正文交付，不能改读另一条路径或重新格式化；旧裸引用的既有错误映射继续有效

### Requirement: 在已采用压缩的冻结回答中提供召回

SDK SHALL 在采用了有效压缩块的 conversation answer 冻结 `recall` 的系统身份、schema、适用范围和宿主合成策略，并提供读取摘录中附件的 `read_artifact`。在首次采用时，replacement 与采用事实及对应工具声明 SHALL 原子提交。新增声明及固定用法提示计入实际替换请求预算并满足原采用条件。后续冻结请求按各自采用范围计算。只有这些系统工具可由本次采用新增，业务工具及技能目录披露模式、可加载 ID 与技能工具声明沿用源 answer。新装配或显式 MCP 刷新不得以普通工具占用保留名 `recall`；旧冻结的业务同名调用按其原身份解释。纯 generation、无 conversation 的直接请求、摘要、ask 和辅助合成不得获得召回工具。

系统 `recall` SHALL 作为串行工具批边界，一次已接纳的调用计一份工具额度，有独立 callRef 和配对回执。系统身份取自冻结声明，宿主历史工具同名或模型自行构造名称均不授予系统能力。

#### Scenario: 首个替换请求需要召回
- **WHEN** 首次 W-05 采用将一条带附件引用的回执移出模型视野，且加入两个读工具及指引后仍满足完整预算
- **THEN** 替换请求可立即调用 `recall` 并按返回的原工具回执找到 `read_artifact`；原 requestRef 的工具列表与 payload 仍能按旧版本重建

#### Scenario: 引入召回后预算不成立
- **WHEN** 摘要候选合格但加上新增 schema 和用法后 `P >= B`
- **THEN** 不采用该候选、不产生半有效的召回范围，按原 context-budget 与停止优先级收尾

### Requirement: 以确定坐标精读或按问题查找原文

`recall` SHALL 仅接受 `{query,cursor?}` 或 `{ref,offset?,limit?}` 两种对象，拒绝其它键及混合形状。`cursor` 只能续扫同一问题及采用范围，是上次 `partial` 返回的 1..512 UTF-8 字节不透明字符串。`query` 为去首尾空白后 1..256 个 Unicode 标量；`ref` 为 1..512 个 UTF-8 字节的字符串；`offset` 为非负安全整数字节偏移（默认 0）；`limit` 为 1..4096 的整数原文字节上限（默认 2048）。参数错误为 `invalid-arguments`。精读成功返回 `{ref,role,offset,text,nextOffset,done}`。`role` 为 `assistant` 或 `tool`，`ref` 为本范围可重用的不透明引用。起点在码点中、越过结尾或 limit 装不下下一个码点的请求失败。恰好到结尾允许空尾页，非尾页严格推进。完整编码后的每条成功回执 SHALL 至多 4096 UTF-8 字节，保持可解析、可内联；还受当前父请求的已知剩余窗口限制。无空间装入最小合法结果报 `context-budget`。原消息的工具附件仍按 `read_artifact` 归属和授权读取。

查询成功 SHALL 返回 `{status,evidence,synthesis,answer,citations,next}`。`next` 仅在 `partial` 时为可原样提交的 `{query,cursor}`，随后从第一个未检查的因果单元继续，必须向前推进；其余为 null。游标跨问题、采用、分支或 conversation 失效并返回 `recall-not-found`。`status` 为 `matches`、`no-match` 或 `partial`；`evidence` 至多四项，每项为 `{ref,role,offset,text,nextOffset,done}`，顺序为原文在该范围的时间顺序。每项是一个 UTF-8 连续片段，偏移相对原消息的公开正文。`synthesis` 为 `off`、`skipped`、`answered`、`ambiguous` 或 `unavailable`；`answer` 仅在 `answered` 或 `ambiguous` 时为非空文本，其余为 null。`citations` 为去重的本回执 `evidence[].ref` 数组，有回答时至少一项，其余为空数组。若检索没有完成所承诺语料的检查，用 `partial`，即使暂时零命中。每次从新到旧最多检查 128 个完整单元，`no-match` 只说明此次续查所剩的区间已查完且本批零命中，之前各页的证据继续有效。即使 `partial` 页有合成结果，其回答也只基于已查部分。摘录及引文作历史材料交付。其正文不能引起业务工具重放、摘要采用或新用户输入。

#### Scenario: 中文问题找回两条相互更正的回执
- **WHEN** 摘要略去了超时初测和后续更正，按问题得到两个命中
- **THEN** 返回有原始次序和准确坐标的两段证据，可用其中任一 ref 从 0 精读到尾；取得的是原公开文本，原业务工具调用计数不增加

#### Scenario: 限制扫描与精读中的转义膨胀
- **WHEN** 扫描窗口内无命中而更早仍有未检材料，或精读一页含大量引号及多字节字符
- **THEN** 前者返回 `partial` 和空证据；后者按完整 JSON 编码收缩原片，保留 `nextOffset` 和 `done`，所有成功页按原坐标拼接可还原原文

#### Scenario: 摘要引用不是唯一消息
- **WHEN** 模型传入有效摘要中的 conversation ID 或同一范围内重复的 provider call ID，无法唯一确定可交付原文
- **THEN** 返回 `recall-not-found` 及按问题检索的短提示，既不选择最近一项，也不披露范围外记录是否存在

### Requirement: 召回合成显式开启并限制为一次辅助采样

interactive、workflow、loop 的宿主声明 SHALL 接受可选 `recall: {synthesis: boolean}`，缺省采用纯证据检索。声明冻结于 session 装配快照及实际 answer，后续 PUT 不改变它。作用域为该 channel 的主对话、调查及其子项各自已经采用的范围。声明字段错误或在 generation 上声明报 `invalid-channel`。开启后仅问题查询（含续查）且有材料、授权与额度成立时可启动一次无工具采样，绑定调用方冻结的完整 provider/model、owner、期限和模型预算。完整候选、问题及指令需通过辅助请求输入预算检查，父窗口另须能容纳证据和最终回执。权限未知/明确拒绝或停止时，不得以降级文本掩盖对应 blocked/拒绝/停止状态。

本次调用 SHALL 最多冻结一个逻辑辅助请求、登记一个 provider attempt。精读、零命中、纯检索及预检跳过均零采样。合法合成只可采用本次实际候选的引用，回传回答须同时提供可核对原文的摘录；非法输出或已确定的 provider 失败仅在仍有资格时返回证据和 `unavailable`，保留实际 usage。发出后结果未知按结果未知处理，不得按成功降级。停止与来源变更优先于迟到结果。已提交辅助候选可在原有显式恢复边界内重检并同 callRef 配对一次，缺少执行证据时不得自动重采样。

#### Scenario: 用户只要读已知引用
- **WHEN** channel 启用合成，模型按 ref 读取，随后按问题查询一个无词法命中的范围
- **THEN** 两次执行各只消耗原系统工具额度，均零辅助请求与 attempt；查询返回空证据

#### Scenario: 辅助回答引用了未见过的段落
- **WHEN** 已发送的辅助请求返回伪造引用、重复引文、工具调用、长度截断或无法完整编码进回执的答案
- **THEN** 当前仍准许交付时，仅返回原获准证据及 `synthesis=unavailable`，不以修正提示追加采样，原 attempt 保留其已知用量

#### Scenario: 采样时停止或丢失结果
- **WHEN** 停止决定已提交后辅助采样才返回，或进程停在 attempt 登记之后且没有持久候选
- **THEN** 分别依原停止或保守结果未知边界收尾，同一 callRef 不再派发辅助模型和原业务工具

### Requirement: 延迟发现名单属于宿主的 conversation 声明

宿主 SHALL 可在 interactive 主 channel、workflow/loop 的 `execute.configurations.<key>` 和各自 `delegation.targets.<target>` 的静态声明中，与原 `tools` 同级指定 `deferredTools`。该集合使用完整、区分大小写的普通注册名；MCP 名称包括注册前缀。省略或 `[]` 表示全部直接展示。初始装配 SHALL 拒绝重复、未注册、系统保留或超出该位置静态普通工具上限的条目。非空名单随所属位置的宿主实现绑定固定，目录刷新与命中排序不改变该声明身份。模型、HTTP 输入及 session `configuration` 的 options/values 不得设置此字段。

运行时 SHALL 先按原合同确定本输入本 conversation 的有效普通工具（含 channel/session 上限、位置声明、原输入冻结选择和适用的 child 出生上限）。只有该集合与延迟名单的交集可以被发现，其余有效普通工具直接声明。在启用延迟展示的位置，上述交集是可发现的能力上限；分层选择合同中的本请求最终有效普通工具，由直接项和本次冻结实际准入的延迟项组成。仅工具型 conversation answer 在交集非空时增加专用系统工具 `search_tools`。适用的其他系统工具按各自协议装入，包括 `read_artifact`、带完成协议的 `end`、符合代数/归属条件的委派工具及其他已启用的专用入口。单次 generation、workflow/loop 直接请求、summary、ask 及其他无工具采样 SHALL 保持各自的无工具协议。

#### Scenario: 宿主按位置选中订单查询

- **WHEN** interactive 主轮允许 `clock` 和 `orders_lookup`，仅将后者列入 `deferredTools`，child 有独立工具上限和展示名单
- **THEN** 主轮首个 answer 直接声明 `clock`、`search_tools` 及适用系统工具，隐藏 `orders_lookup` 的 schema；child 按自身名单和出生上限制定工具面，不继承主轮的候选或延迟偏好

#### Scenario: 默认直出、收紧为空和无工具入口

- **WHEN** 宿主省略延迟名单、声明空名单、原输入选择排除了全部延迟目标，或在同一具名配置上执行无工具直接请求
- **THEN** 这些请求均无 `search_tools`；前三种沿原选择决定直接及系统工具，直接请求没有任何工具；调查的 `end` 与主轮的正常助手完成协议继续各自生效

### Requirement: 延迟工具搜索仅返回当前可读的有界目录项

`search_tools` SHALL 只接受 `{query:string}`，拒绝额外字段，去除首尾空白后长度为 1 至 256 个 UTF-8 字节。参数不合法按原 `invalid-arguments` 处理。运行时 SHALL 以发出搜索的冻结 answer 定位原输入及可发现上限，对实际查询检查搜索操作的当前 `read`，仅从一次已发布的注册表快照在上限内取条目，按每项的 `tool-definition:<完整注册名>` 和该定义声明的原来源检查当前 `read`。在成功回执提交与交付边界复核原资格和必需来源，读取和并发刷新不得拼成混合目录。只有通过检查的条目参与可观察的匹配、排序及结果。操作明确被拒绝返回拒绝回执；条目明确被拒绝等同该条目未进入搜索范围；授权不可确认沿用 `authorization-unavailable`/blocked，零交付该次检索结果。该调用不派发目标、签发证明、自动刷新 MCP 或采样模型。

成功回执 SHALL 是完整的 UTF-8 JSON 对象 `{status,matches}`。命中时 `status="matches"`，每个元素仅含 `{name,description}`（完整注册名与有界用途）；无命中时 `status="no_match"` 且 `matches=[]`。每次至多五项，编码后至多 2048 字节；按需缩短用途，保留准确名称和合法 JSON。限定名精确匹配优先，分值相同按完整注册名 ASCII 字节序；具体分词及评分由实现决定。不得返回完整参数 schema、未授权项的数量或标识、凭据、签发信息或私有来源。回执 SHALL 保留原搜索调用及交付条目的身份与读取来源；读取回执、派发含它或其派生材料的请求、重新交付时复核原操作及这些必需来源的当前 `read`，失权或无法确认时沿相应合同拒绝或阻塞整个交付。

#### Scenario: 两个 MCP 服务有相同远端名和用途

- **WHEN** `east_lookup` 与 `west_lookup` 的远端名和描述相同，当前主体只可读前者的目录项，输入选择另排除第三个服务
- **THEN** 模型只能取得 `east_lookup` 及其用途；后两项不改变可观察的匹配、相对排序或数量；以后有权读取目录也不追改该回执

#### Scenario: 区分空命中、非法查询与授权不可确认

- **WHEN** 一次有效查询在可读范围内无命中，另一条查询仅空白，第三次检查目录元数据时授权不可确认
- **THEN** 三种结果分别是完整空结果、参数失败和原授权阻塞，均无真实目标派发；后两种不提交成功候选

#### Scenario: 搜索回执已经闭合后撤销目录来源

- **WHEN** 已保存含 `orders_lookup` 的搜索回执，重读该回执或派发使用其来源的下一请求前，该项当前读取权被撤销
- **THEN** 原成功事实保留，受限正文和 schema 均不交付；运行时不能删除当时的命中、改报空搜索后继续发送

### Requirement: 延迟工具的候选替换与请求冻结

同一原输入归属、分支、conversation 及调查/turn 内，SDK SHALL 将 `search_tools` 作为工具批中的串行边界，按模型声明顺序完成每次搜索。每个成功的原序配对回执（含空结果）原子地替换前一组有序候选；无新成功回执时沿用此前状态。整批闭合及有效 `steer`/内部消息纳入后才准备下一普通 answer。其 `tools` SHALL 在直接及系统工具之外装入实际准入候选的原注册名、原描述和完整参数 schema，并冻结准确执行绑定与材料来源。装入的候选延续到同一调查/turn 的后续普通 answer；每次冻结前重新检查可发现范围、原定义身份/来源、当前读取权及空间。容量落选、移除或定义漂移的项须再经一次成功搜索才能加入。刷新失败沿用原整体注册面。当前会话默认选择、父或兄弟的新搜索与目录刷新都不能改写已冻结请求。

冻结 SHALL 通过与真实发送相同的投影计入固定内容、已配对历史、技能、系统工具及指引、直接工具、候选完整 schema、实际名单及状态说明、输出预留和安全余量。在固定部分之上按命中顺序试放，单项放不下时继续试后项。实际冻结的说明与名单须明确能装入的项、部分或全部因预算落选、需要重新搜索的定义变化；历史回执保持搜索当时的原文。任何候选不得挤掉必需内容或截断 schema，发送要求 `P < B`。连最短说明及固定部分也无法容纳时沿原 W-05 / `context-budget` 处理。候选并非必需材料，仅为挤入落选项不得启动额外压缩、采样或后台重试。

W-05 replacement SHALL 继承源 answer 已冻结的直接和延迟普通工具、搜索入口及对应绑定与状态；summary 无工具。首次采用及重放均不得重搜或利用释放的空间扩充原普通工具表。须对最终 replacement 的实际全部工具、状态和其他合同要求的摘要召回/读取能力重新估算，只有 `P < B` 且原 W-05 采用条件全部满足时才可提交。已冻结 replacement 的尝试、期限和读取授权沿用原合同。

#### Scenario: 同批两次搜索、提前猜名与 steer

- **WHEN** 在没有 A、B schema 的 answer 上模型依次返回搜索 A、调用 A、搜索 B，批中另有 `steer` 到达
- **THEN** 原批逐项计费、按原序配对，A 的猜名调用零外部派发；下一主步纳入有效 `steer`，只试放 B 的完整 schema；已有固定工具保留；未纳入而退为新轮的 `steer` 从空候选开始

#### Scenario: 第二个搜索清空候选

- **WHEN** 一次搜索选中 A，下一次成功搜索无命中
- **THEN** 下一普通 answer 没有 A；若两个搜索间同一原请求本就声明了 A，该原请求中的合法 A 调用仍按原表裁决；新的调查、child、loop 轮次、followUp 新 turn 与 rewind 后的新输入均不继承候选

#### Scenario: 一个完整 schema 太大

- **WHEN** 命中依次为 A、B，只有 B 的完整定义能连同说明一起装入
- **THEN** 下一冻结请求只新增 B 的真实 schema 并说明部分装入；若只有 A 命中则实际集合为空并明示预算不足，可以发送的基线请求仍可继续，不会产生破损 schema 或假装搜索无命中

#### Scenario: 搜索后刷新与首次 replacement

- **WHEN** 搜索命中的 A 在下一普通 answer 冻结前变更 schema 或换源，另一项 B 未变；该 answer 冻结后发生 W-05
- **THEN** 普通 answer 标明 A 需再搜索，只装入能容纳的 B；replacement 保留已冻结的 B、相同发现状态和直接工具，释放的空间不使 A 重新出现；最终估值达到预算则拒绝采用，不再生成第二次摘要

### Requirement: 延迟工具原名派发与冻结身份恢复

SDK SHALL 按产生响应的具体 requestRef 检查冻结的准入名单与可信工具种类，原调用次数及整批额度在任何动作前按既有合同检查。`search_tools` 消耗一个原工具调用位置，后续 answer 和原名目标各自按原模型/工具额度计数，恢复与 replacement 不重复扣同一逻辑位置。原批超额时整批零执行并逐项配对；下一请求额度已尽时不得因搜索成功而额外采样。仅猜名、相同描述、读取权或已被其他请求选中都不允许执行。目标 ToolCall SHALL 保留真实名称、provider call ID 和 callRef，经原 schema/parse、同一 prepared 参数及其原来源的当前 `execute`、持久派发、证据投影和配对；业务 `replay` 与 MCP 签发、受众和可信提交者均取目标自身的绑定及产生真实调用的冻结请求。系统发现不提供 `use_tool` 转发或代理身份。

新装配和 MCP 整体刷新 SHALL 拒绝普通工具占用模型注册名 `search_tools`，包括加前缀后形成该名的 MCP 工具。历史及旧冻结请求中的同名工具仍按原业务身份读取。识别系统发现必须能证明当次冻结用了 SDK 发现声明；不能由字符串、模型参数或 schema 外形推断。缺少可证明的原执行绑定时走既有依赖缺失/未执行边界，绝不转派同名新工具。

SDK SHALL 先处理持久终态、停止与原期限；停止后迟到回执、刷新或签发结果不得建立新候选或复活执行。打开、查询和幂等重读不触发搜索或外部派发。显式恢复从最后的已提交原调用、配对及请求还原状态。已有搜索证据可补完原回执；未提交的候选不得从现目录拼出成功；已冻结请求沿原表及读取来源恢复。真实目标已有证据时只补剩余配对；尚未跨过派发线性化点的按原边界未执行；可能已发出的 unsafe 目标且无证据按 `result-unknown` 收尾，不重签或重发。

#### Scenario: 能读描述但不能执行 prepared 目标

- **WHEN** 已冻结真实 `orders_lookup`，其参数通过准备，宿主对这份 prepared 参数的当前 `execute` 返回拒绝，或签发前发生取消/到期
- **THEN** 保留原调用及配对和原停止优先级，外部 `tools/call` 为零；搜索授权与目录命中不能代签。若目标请求因纳入 `steer` 已无唯一提交者，受保护目标按 `submitter-required` 拒绝，签发为零

#### Scenario: 额度不足的混合批与后续请求

- **WHEN** 模型在一个批次提交搜索和普通调用，整批超过原工具上限，或在另一个输入最后一次获准采样中搜索成功
- **THEN** 前者保存原批及未执行回执，搜索与业务动作均为零；后者保留已提交的真实搜索回执，沿原模型额度收尾，不自动派发目标或额外采样

#### Scenario: 存量同名业务工具冷开

- **WHEN** 旧版的冻结请求声明了名为 `search_tools` 的本机或 MCP 普通工具，在升级部署上冷开或恢复
- **THEN** 打开和读取只返回原已提交事实；需继续时仅能依可证明的原业务绑定和当前授权按原合同处理，找不到时不派发；同名 schema 和旧回执均不能产生发现候选

#### Scenario: 搜索已落盘或目标已出站后断电

- **WHEN** 搜索证据已保存但回执未闭合，或后续原名 unsafe MCP 动作已写入远端而本地缺少结果
- **THEN** 冷开零派发；显式恢复分别从原证据补齐搜索而不重搜、以原 callRef 关闭未知目标而不重签重发；已取消或终结输入只做原收尾

### Requirement: 按冻结请求预算披露技能目录并精确加载

对开启技能发现的 interactive 主对话、workflow/loop 调查和受监督 child 的 answer 请求，SDK SHALL 从所属输入固定的可发现集合中排除已预选的必备项，逐项按 `skill:<id>` 做当前 `read`。只有明确放行项可参与目录、模式、排序、命中数或条目级诊断。明确拒绝的可选项等同不在范围内；本次披露所检查的读权不可确认时沿用 `authorization-unavailable`/blocked，不交付条目或统计。候选全部明确被排除时不加技能提示或工具。generation、workflow/loop 无 conversation 的 direct request、ask 与压缩摘要不得取得这两个工具，也不得得到要求调用它们的新目录提示。消费已有技能材料时仍适用来源检查。

若所有可披露条目的准确 `{id, description, whenToUse}`、使用提示及 `load_skill` schema 能同时装入目录分配额和该请求的完整输入预算，SDK SHALL 一次列全，并仅增添精确加载工具。否则给通用领域提示和 `search_skills` schema。`search_skills({query})` 只接受字符串，去除首尾空白后须为 1 至 256 个 UTF-8 字节，其他输入按 `invalid-arguments` 处理。搜索只访问当前可读的冻结目录元数据。结果是 `{items:[{id,description,whenToUse}, ...]}`，最多五项，只裁掉整项。无匹配返回空数组；有匹配却连一个完整条目也装不下则配对 `skill-catalog-budget`。不得搜索或交付正文、部署目录、文件路径或被排除项的统计。大目录的后续 answer 在有可加载命中时须同时声明搜索和加载。加载限于同一输入、分支、conversation、turn 内最近一次成功且已交付的搜索结果，并须当前仍允许。空结果清空旧命中；同批多次成功搜索按原回执序取最后一次。若含命中时所需的两项声明放不下，按下文目录或上下文预算失败，不反复退回仅搜索。小目录的加载范围限于本次列出的 ID。每个请求冻结实际工具表和可加载的准确 ID；同批新命中不得倒授本批另一调用资格。

`load_skill({id})` SHALL 只接受在该请求可加载集合中的精确字符串。两工具都拒绝多余字段。范围外、猜测、路径、glob 或过期命中均不交付条目存在性或正文。成功回执为 `{id,body}`，`body` 是 session 快照中的完整 `SKILL.md`，按该调用的工具材料交付，不改变角色、指令、工具或委派权限。若完整 JSON 回执（含 ID、引号、转义及 UTF-8 字节）超过工具模型回执上限，须在成功前产生有界的 `skill-too-large` 失败回执，零正文且不给附件/续读承诺。所有实际提示、schema、元数据、必备正文及工具回执均按 provider 实际投影计入原请求预算，保留输出额度和 headroom。最小搜索声明仍放不下或已配对回执令下一主请求估值达到输入预算时，沿用一次阻塞压缩及 `context-budget`，不发送超预算请求。目录分配额本身连最小搜索声明都容不下时以 `skill-catalog-budget` 明确失败。

#### Scenario: 两项小目录精确加载其中一项

- **WHEN** 该输入只开放 `a/review`、`b/review`，二者含独有的正文标记，完整目录能放下
- **THEN** 首次 answer 只见两项元数据和加载工具，没有任一正文。调用 `load_skill({"id":"b/review"})` 得到且只得到后一份完整正文；`review`、`b/*` 或加 `resource` 均不能读取材料

#### Scenario: 大目录先搜索再精确加载

- **WHEN** 完整目录超过分配额，同一批里模型搜索“退款”并提前猜中返回项 `sales/refund`
- **THEN** 首次请求只给搜索入口，搜索交付有界元数据，猜测调用不能加载；下一冻结 answer 才可对已返回的准确 ID 调用加载。返还空列表时零正文、零额外采样

#### Scenario: 压缩替代请求继承技能声明

- **WHEN** W-05 采用摘要使 replacement 的剩余窗口足以从大目录搜索切换为全量列举
- **THEN** replacement SHALL 继承源 answer 的目录模式、已披露元数据、可加载 ID 和技能工具 schema；只允许按独立召回合同新增 `recall` 与必要的 reader。仍须以实际替代请求检查预算与当前 `read`，失权时零发送，不能借压缩缩小来源或扩张技能目录

#### Scenario: 超大正文与完整请求分别越界

- **WHEN** 原始 Markdown 小于 8192 字节，但转义后的成功回执超过当前 8192 字节上限
- **THEN** 配对 `skill-too-large`，无成功标记、正文片段或新附件；若回执恰在上限则可完整交付
- **AND** 即使回执满足字节上限，加入完整历史后的 token 估值若达到可用输入预算，也须按原压缩合同判定，无法容纳时以 `context-budget` 结束、零超预算发送

### Requirement: 技能披露来源随实际消费传播

SDK SHALL 在冻结请求中分别固定所属输入预选的正文清单、实际向模型交付的目录/回执及其必要来源。只有预选正文清单触发从快照展开指导。`skill:<id>` 可以仅表示元数据、历史回执或转述所依赖的材料，通用授权来源集合不得被当作正文展开清单。目录披露前及每次实际发送（包括重试与替代 answer）前检查当前读权。搜索和加载先核对本次冻结系统调用的归属，以实际搜索或加载参数检查操作的当前 `read`，再以 `read` 检查将交付的准确资源。禁止以旧命中、过去的 allow、快照存在或同一 session 代替授权。

每份已披露目录、搜索命中、加载证据和配对回执 SHALL 固定其必要的 `skill:<id>`。若失败回执披露某个可读项太大，它也携带该来源，后续不能把这一事实当成无来源的错误文本。消费这些材料的请求、回复、工具参数及成果、ask/send/observe 转述、压缩摘要、采用摘要的请求和公开正文读取传递原材料的实际来源闭包，包括不再逐字引用的条目。再次发往 provider、向宿主或另一 conversation 交付时复核当前 `read`；按真实依赖检查，不能按全 session 取并集。新请求生成目录前可过滤未放行候选。已冻结/已消费材料失权时，禁止删项、改写原回执或改按新目录发送。可寻址的已披露项明确失权后，精确加载不交付正文；不可确认的必需读权沿既有 `authorization-unavailable`/blocked，公开读维持 403/503 区分。读取既有成果失败不改写原已提交状态。

#### Scenario: 只有目录授权来源而没有预选正文

- **WHEN** 搜索回执包含 `sales/refund` 的简介，下一 answer 的来源相应含 `skill:sales/refund`，其预选正文清单为空
- **THEN** 该请求按准确来源复核读权，模型只看到该回执的元数据。经过摘要、转述或历史引用后仍不能凭该来源自动展开 `SKILL.md`

#### Scenario: 已经展示的目录也有衍生来源

- **WHEN** 模型仅看到 A、B 的目录就给出建议，随后 B 失权；或者已加载 B 并将其结论转述给 child，之后 B 权限不可确认
- **THEN** 前者读取该建议需复核 A、B，后者对消费该转述的发送、摘要与成果交付需复核 B；失败时零相关正文、零越权派发。另一条从未使用 B 的分支不因此被拒绝

### Requirement: 技能系统调用归属、停止恢复及旧同名工具

技能系统调用 SHALL 通过冻结请求明确标为 SDK 提供的操作，并绑定原 session、input、分支路径及 head、conversation、turn、requestRef 和稳定调用身份。按已接纳的 ToolCall 计数，包括失败和未执行项。在原工具批内作为串行边界，依原序保存配对、收齐后才可继续。兄弟 conversation 的命中、分叉之后的事实、其他输入或会话的标识不可寻址；宿主从可达的继承前缀读事实沿用原归属和当前读权，不授予新 turn 加载资格。关停前已提交证据可在显式恢复时经原授权完成同一调用的剩余配对。停止/到期优先，关闭只留检查点，迟到结果不能提交成功；冷开、重绑、轮询、只读查询不得触发执行或重扫目录。

`search_skills`、`load_skill` SHALL 全局保留给 SDK。新登记、装配或显式 MCP 刷新须拒绝普通本机工具或带来源前缀后使用任何一个保留名的 MCP 工具，即使该 channel 关闭技能发现。失败刷新或重绑不发布部分新注册面。新系统身份必须来自受信冻结事实，不能从 tool name、schema 相似性或模型参数猜测。旧冻结请求和旧证据缺少此身份时保持原普通工具的绑定、授权、来源、replay 和结果未知纪律。新系统调用的派发事实已登记但结果未提交时，恢复按原身份收束中断/结果未知，不自动重做搜索或加载；已提交证据可补尚缺的配对。

#### Scenario: 已提交命中后权限变化或进程关闭

- **WHEN** 搜索证据已落盘，配对前进程关闭，旧目录被删除，另一分支或 child 已成功搜索同名 ID
- **THEN** 冷开零采样零工具，显式恢复只按原身份和原快照续配对，不借用其他命中。若取消决定已提交或期限已到则先收尾，迟到元数据或正文不能成为成功

#### Scenario: 旧普通工具与新系统操作同名

- **WHEN** 原请求冻结了宿主的 `load_skill` 普通工具并可能已执行，升级后恢复该调用；同时新注册或显式刷新试图引入同名普通工具
- **THEN** 前者保持原始派发与 replay 规则，缺原绑定按缺依赖或结果未知收束，不能改为 SDK 内部读取或双派发；后者无论部署是否启用发现都在任何新请求之前拒绝冲突

### Requirement: 跨对话交接附件沿原生产者续读

当目标 conversation（如父轮）已装配 `read_artifact`，并在当前固定分支路径上消费了来自同一 session、同一分支、同一输入归属树的显式交接 `p1.` 引用后，目标调用 `read_artifact({artifactRef,offset,limit})` SHALL 通过交接记录中的受信原生产者定位解析真实原产出调用，并完整沿用两道 `read` 门顺序、8192 字节完整 JSON 页编码、UTF-8 码点对齐与严格推进规则。面向模型的 `read_artifact` 参数 SHALL 保持原有三字段，不暴露内部 `callRef` 或 `conversationId`。

跨对话续读的每个成功读页 SHALL 持久化其真实原生产者定位（含跨对话原 `callRef` 归属）与冻结来源。后续消费该读页的模型请求、W-05 压缩摘要、历史召回、公开历史读取、宿主事实查询及再次委派转交 SHALL 还原该真实原生产者并复核具体 `prepared` 资源的当前读取权。若原产出调用在子对话完成后不再活跃，只要交接已提交消费且当前权限成立，续读仍直接读取原不可变展示字节，原业务工具与原 formatter SHALL NOT 重复执行。若交接记录与真实原生产者状态、表示或 `p1.` 不一致，SHALL 按 `corrupt-session` 拒绝，不得降级为裸引用查找或空来源放行。

#### Scenario: 子对话结束后父轮沿两道门续读完大结果
- **WHEN** 子对话产出截断 `p1.` 报告并经 `send(artifactRef)` 交给父轮后正常结束，父轮消费消息并分多页调用 `read_artifact` 直到 `done=true`
- **THEN** 每页依次通过 `read_artifact` 操作读门（携原产出冻结 `sources`）与原工具 `prepared` 资源读门；第一道未通过时不解开 `prepared` 快照，第二道未通过时零目标字节读取；全程原业务工具与 formatter 各自恰执行 1 次

#### Scenario: 读页后撤权阻止后续交付与摘要
- **WHEN** 父轮已成功读取交接附件的第一页，随后宿主撤销该原生产者的具体 `prepared` 资源读取权
- **THEN** 父轮读取第二页、将已读第一页纳入新模型请求或压缩摘要、以及公开历史与宿主事实读取均被拒绝或阻塞，失权内容零交付
