# tool-conversations Specification

共同 Schema：`tool-conversations@0.2.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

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

工具返回给模型的内容 SHALL 有界，完整材料保留受限来源；知道附件标识或属于同一 session 不构成读取授权。

#### Scenario: 巨大工具结果被保存为附件
- **WHEN** 结果超过配置的模型正文上限
- **THEN** 模型取得有界结果及获准引用，后续全文或分段读取重新检查范围和权限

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

Conversation 主请求 SHALL 按完整输入估值、输出预留和安全余量计算预算。仅当本地输入达到预算，或 endpoint 明确报告 context-overflow 时，服务才可为当前主请求启动一次阻塞压缩。恢复 SHALL 继续同一压缩机会，不得重置主请求剩余额度或 deadline。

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
