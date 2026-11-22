# interactive-channel Specification

共同 Schema：`interactive-channel@0.3.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose
让分析人员在同一个受权限约束的 session 中连续提问和观察调查，通过可恢复的输入队列、流式正文和持久历史，在网页刷新、慢连接或服务重启后仍能正确识别每条输入及其回答。

## Requirements

### Requirement: 连续对话与有界队列

interactive SHALL 使用一个持续主 conversation，历史沿当前分支投影；在空闲时开始下一条有效输入，忙时将 followUp 排队，每次只启动队首一项，不自动合并队列或延长原期限。followUp SHALL 经统一投递层登记为 next-turn 目标并唤醒执行（与 conversation-delegation 的 send 共用同一投递机制：定位、授权、持久接纳、唤醒与已消费标记），其排队处置遵循取消的组合参数（session-service「取消的组合语义分解为三个独立参数」）。新输入 SHALL 绑定当前 branchId，后续 turn 使用该输入接纳时锁定的配置及该分支的已提交历史（受限默认选择见 [session-configuration](../session-configuration/spec.md)），并重新检查材料发送权限；不得只展示历史却将每轮作为无历史的单次生成。没有有效输入时不自行启动业务 turn。rewind 后不继承原队列或截点之后的输入。

主 conversation 可按 [conversation-delegation](../conversation-delegation/spec.md) 委派并行子项；该能力不改变主输入 FIFO。子项正文及 delta 不进入主公开流；进入主历史的内部 send 消息 SHALL 带 `senderConversationId` 和来源说明，不冒充外部用户输入。当前主 turn 完成前必须收尾其子项，旧 turn 的 child 不成为下一输入的可控对象。

历史 SHALL 从该分支可达的已纳入输入、已提交对话消息及材料投影，包含工具调用及配对回执；不得把 transcript 中的候选回答、原始证据检查点或 attempt 记录直接当作对话消息。公开历史可按读取权限排除整项正文，不代表模型上下文也可删去无权材料继续执行；后者按共享授权与恢复合同处理。

启动队首前 SHALL 按接纳时保存的绝对期限判断其是否仍有效；已过期的 queued 输入直接保存为 `discarded`，原因为 `deadline`，不创建 turn、不追加其用户消息、不派发模型。随后继续按接纳顺序检查下一项；该规则同样适用于停止收尾后的推进与显式恢复，不延长原期限。

`limits.maxQueuedInputs` SHALL 为可省略的正安全整数，省略表示不设队列容量上限；该项只适用于 interactive。容量只计尚未纳入 turn 的 queued 输入，不计正在执行的输入。新接纳会使队列超过上限时 SHALL 以 `queue-full`/429 拒绝，零追加且不登记新输入句柄；已接纳 requestId 的幂等读取不再次占用容量。事务化打断使用 `queue=preserve` 时 SHALL 按保留的队列加本次新输入判容量，超限不停止旧 turn；`queue=discard` 同批释放旧队列，不得因释放前已满而拒绝本次新输入。

#### Scenario: 已满队列的接纳与打断
- **WHEN** 声明上限的 interactive 队列已满，收到普通新输入或 preserve 打断请求
- **THEN** 返回 queue-full/429，输入与停止决定均不追加；同 ID 重试仍按当前读取权返回原输入，discard 打断可在同批丢弃旧队列并接纳新输入

#### Scenario: 工作中收到第二条输入
- **WHEN** 当前 turn 正在执行且队列能力开启、容量允许，followUp 绑定当前分支
- **THEN** 第二条输入持久接纳为 queued，当前 turn 不被中断或改写；前一 turn 成功收尾后才开始处理它

#### Scenario: 重启后在原对话继续提问
- **WHEN** 前一 turn 已保存回答并收尾，服务重启后接纳后续输入，原实现、当前材料权限及预算均满足
- **THEN** 新 turn 仍属于原主 conversation 的当前分支，实际模型请求按路径顺序包含前轮输入、持久回答及工具历史；未纳入输入和旧 partial 不进入上下文，不重做前轮调用

#### Scenario: 停止后恢复时队首已过期
- **WHEN** 取消保留了排队输入，服务在晋升前中断，显式恢复时队首已超过原接纳期限
- **THEN** 该输入直接 discarded/deadline，未获得 turn 或用户消息；等待方取得该结果，后续仍有效的输入按原顺序启动

#### Scenario: 回答结束后没有后续输入
- **WHEN** 当前 turn 成功收尾且没有有效排队输入
- **THEN** session 保留可继续提问的状态，但不自行产生新输入或模型请求；查询或重连也不启动下一轮

#### Scenario: 恢复时历史来源已失权
- **WHEN** 恢复尚未派发的 turn 时，原上下文中的必需来源已不可读，且没有应先处理的停止或到期
- **THEN** 服务保持 blocked，不发送原正文、不删去该来源后继续，也不重做前轮取证

#### Scenario: rewind 后接纳新问题
- **WHEN** 从先前 turn 边界建立新分支，调用方以新 requestId 及当前 branchId 提问
- **THEN** 新 turn 只继承该截点内历史，旧后缀及 discarded 输入不自动出现为待办；旧问题与原回答仍可按原 ID 查询

### Requirement: 停止与未纳入输入

主 turn 保存失败或取消决定时，服务 SHALL 同批丢弃未纳入的后续 followUp 输入（受取消 `queue` 参数管辖）；被丢弃输入没有回答，不自动复活为下一次调查。未被 claim 的 steer 投递（next-step）例外：SHALL 在同批退化为下一 turn 的 queued 输入（接纳期限不重算），不丢弃、不送入已中止的计算。

调用方 SHALL 能以确切的主 turnId 请求取消；服务每次检查当前取消权，有限收尾后返回目标状态。相同目标已终结时只返回原结果，不扩大到之后的 turn；不带 turnId 的整个 session 取消仍沿用原控制合同，不自动重试。

按 turnId 取消 SHALL 采用与按目标输入取消完全相同的停止批：停止决定点明被停 turn 的输入，`cancel` 终态写在 turn 上，未配对工具调用同批闭合，该 turn 创建的全部委派 child 级联取消，本批同时按取消的 `queue` 参数处置排队输入。目标 turnId 不存在或不属于本 session 的主 conversation SHALL 按非法取消目标拒绝；目标已终结时只读返回原终态。

#### Scenario: 指定 turn 的取消走停止批
- **WHEN** 主 conversation 有活动 turn，调用方以其 turnId 请求取消
- **THEN** 停止决定、该 turn 的 cancelled 终态、其未配对调用的停止回执、其委派 child 的级联取消与排队输入处置（受 `queue` 参数管辖）在同一个提交边界完成；迟到结果只能做有限收尾

#### Scenario: 排队输入对指定 turn 取消的处置
- **WHEN** 以 turnId 取消一个其后仍有排队输入的 turn
- **THEN** 排队输入按取消的 `queue` 参数处置，与不带 turnId 的取消同一规则

#### Scenario: 原 turn 取消后恢复授权并重启
- **WHEN** 后续 queued 输入已随停止被标为 discarded
- **THEN** 恢复只读其终止原因，不启动它们；新输入需收尾后重新接纳

#### Scenario: 取消收尾后在原对话重新提问
- **WHEN** 原 turn 已取消并补齐工具停止回执，重启后恢复检查通过且接纳一条新输入
- **THEN** 新 turn 沿用原已纳入输入、已提交消息及配对停止回执，并从原 turn 记录投影停止状态说明；不采用旧候选回答或 discarded 输入，不将未完成旧目标自动作为待办。旧调用保持停止，不为补历史再次执行

#### Scenario: 指定 turn 的取消回执丢失
- **WHEN** 原 turn 已结束且新 turn 已开始，调用方以原 turnId 重试取消
- **THEN** 服务重新检查取消权后返回原目标结果，不取消新 turn 或其后续输入

#### Scenario: 长历史超限但尚无压缩能力
- **WHEN** 当前 turn 准备请求时完整上下文超预算，W-05 尚未实现，且有后续 queued 输入
- **THEN** 服务保存本轮预算失败和后续输入 discarded，有限收尾后报告失败；保留持久历史，不自动重启本轮或截断消息继续

### Requirement: steer 在主 step 边界纳入

interactive SHALL 支持外部 steer：输入不绑定目标 turn，在当前主 conversation 有开放 turn 时作为未绑定的 next-step 投递持久接纳，不中止当前模型、工具批或 child。没有开放主 turn 时按普通 next-turn 输入接纳。新 steer 与 followUp 共用原 requestId 幂等、当前读取权、branch 绑定、队列容量和接纳期限；其他 kind SHALL 拒绝 steer。未纳入的 next-step 输入占用 queued 容量。

服务 SHALL 在主 step 的完整工具配对之后、下一模型冻结之前，以及最终候选提交前，按接纳顺序同批纳入全部有效 steer：绑定当前活动主 turn、追加用户消息、标记已纳入。该提交 SHALL NOT 新建 turn 或重置原模型/工具额度；同一 turn 的已纳入输入共享该 turn 的最终结果。纳入后 turn 的期限只可收紧至已纳入输入原期限的最早值。已过期输入同批 discarded/deadline，不写消息、不使仍有效的 turn 失败。

最终候选不能越过有效 steer 完成；先完成原工具回执再纳入新用户消息，继续原 turn 请求模型。当前持久停止、closing、失效 turn 或已到原期限优先。未纳入的 steer 在失败/取消终态同批退化为 next-turn，保持原接纳序、branch 和期限，不受 queue=discard 丢弃；已纳入 steer 随原 turn 收尾。冷开不派发或纳入，显式恢复从原持久记录判定，不重复消息或外部动作。

#### Scenario: 模型采样中接纳 steer
- **WHEN** 主 turn 的模型仍在执行时接纳一个 steer
- **THEN** 接纳不取消该模型，旧完成候选不能结束 turn；在安全边界将 steer 纳入原 turn，下一请求包含其用户消息，原输入与 steer 取得同一 turn 结果

#### Scenario: 工具批中接纳多个 steer
- **WHEN** 同一主 turn 的普通工具批尚未配对时按序接纳多个 steer
- **THEN** 工具批沿原并发和停止合同收尾，全部原回执先配齐，再一次按接纳序纳入 steer；不重排回执、不重置工具额度

#### Scenario: 未纳入前取消与恢复
- **WHEN** steer 尚为 next-step 时主 turn 被取消，随后进程中断并显式恢复
- **THEN** 取消与 next-step 退化为 next-turn 在同一提交内，原 turn 不收到该消息；恢复只沿原 FIFO 和期限启动下一有效输入

#### Scenario: claim 提交被拒绝
- **WHEN** 真实持久层拒绝 steer 绑定与消息的同批写入
- **THEN** 输入保持未纳入、历史不新增部分用户消息，不发布共享结果或第二执行者；恢复按原持久事实处理

### Requirement: 实际能力声明

服务 SHALL 明确声明已启用的排队、正文流、分支重选、手动压缩与同轮原位打断能力。`SessionView.capabilities` 对所有通道公开布尔 `manualCompact` 和 `interruptInTurn`，两者在 `interactive` 为 `true`，在 `generation`、`workflow`、`loop` 为 `false`。能力表示通道支持该操作，当前采样资格在接纳时裁决。未启用的控制模式 SHALL 按能力错误拒绝。普通输入文本只作为内容。

#### Scenario: 调用未启用的插入模式

- **WHEN** 调用方以未启用的插入模式提交输入
- **THEN** 服务按能力错误拒绝，不静默退化为 followUp

#### Scenario: 非 interactive 通道调用手动压缩

- **WHEN** 调用方在 `generation`、`workflow` 或 `loop` 会话上调用手动压缩
- **THEN** 服务按能力错误 `unsupported-capability`（400）拒绝，不修改会话状态

#### Scenario: 空闲与忙时读取能力

- **WHEN** 一个 interactive 会话从空闲进入主轮工具批，另一个会话为 workflow
- **THEN** 前者两次读取的 `interruptInTurn` 均为 true，后者为 false；空闲或工具批仍须通过下述采样资格检查

### Requirement: 临时正文不冒充持久结果

interactive SHALL 区分 delta/partial、持久 message 和业务终态。请求失效或正文成为持久消息时 SHALL 清空对应 partial；工具消息持久保存不表示 turn 结束。

#### Scenario: 带工具调用的 assistant 正文保存
- **WHEN** assistant 消息已持久保存而工具仍在执行
- **THEN** 观察先交付 message 再清空 partial，仍显示该输入正在处理；重连不重复显示旧草稿

### Requirement: 主轮以最终助手回复完成

新冻结的 interactive 主请求 SHALL 省略保留工具 `end`。主轮 SHALL 通过无工具调用的正常助手回复完成。运行时 SHALL 在现有完成资格检查通过后提交助手消息及终态，终态输出使用该回复正文。工具已启用的主轮若收到 `end` 调用，SHALL 按未启用工具配对拒绝回执，且不得把调用参数采用为输出。合法同批调用沿原派发规则处理。无工具请求的意外调用沿用原失败规则。

显式声明 `end` schema 的调查或委派子对话 SHALL 沿用结构化候选的完成合同，包括从 interactive 主轮创建的委派子对话。已有的终态和历史按原记录读取。如恢复路径续发旧冻结请求，SHALL 保持其内容；返回的 `end` 调用仍按主轮规则拒绝。

#### Scenario: 查询工具后提交最终回复

- **WHEN** interactive 主轮完成普通工具批次，随后模型正常返回最终助手正文
- **THEN** SDK 在现有完成边界提交该正文，主轮新请求的工具面始终省略 `end`

#### Scenario: 主轮意外收到 end 调用

- **WHEN** 有工具的 interactive 主轮收到单独的 `end` 或 `end` 与合法普通工具同批的响应
- **THEN** 拒绝并配对 `end`，其参数不成为终态输出，合法工具继续按原规则处理，主轮等待模型最终回复

### Requirement: 重连与跨输入补历史

客户端观察合同 SHALL 提供固定分支、逻辑 head 与提交上界的快照和分页历史；输入切换和重连必须能补齐该路径内此前未见消息，并按稳定 ID 与路径顺序合并。当前分支切换后，客户端 SHALL 重新建立 surface，清除旧 partial，不将两条分支的消息集合直接相并。原输入观察不随 current 改绑。

#### Scenario: 排队输入开始时前一 turn 已完成
- **WHEN** 客户端原先只观察排队输入，随后它变为 included
- **THEN** 客户端可重新取得该分支正文快照并补读历史，前一 turn 的回答不会因不属于原订阅而永久遗漏

#### Scenario: 较新状态先于旧历史到达
- **WHEN** 客户端已收到同一分支较新状态，较早的固定快照历史页面随后返回
- **THEN** 路径内未见消息仍按稳定身份纳入，不能只用状态序号过滤旧消息；另一分支的页面不得进入当前 surface

#### Scenario: 切换后旧输入观察迟到
- **WHEN** current 已切换至 B，原 A 输入的观察流或历史页随后到达
- **THEN** 记录仍标识原 A 和输入，只能用于原视图，不替换 B 的状态或正文

### Requirement: 正文连接隔离

观察授权沿用 session-service；客户端 SHALL 隔离不同连接的临时正文。

#### Scenario: 切换账号或旧连接迟到
- **WHEN** 客户端更换主体或已经切换正文连接，旧连接回调随后到达
- **THEN** 旧正文不得写入新视图；重新认证也不改变 session 原归属

### Requirement: Reasoning attempt 流与已接受历史

assistant 内容流 SHALL 保留 text/reasoning block 类型，并分别表示 attempt 临时预览与完整已接受响应。attempt retry、失败或取消 SHALL 废弃该 attempt 未被接受的预览，不得拼入后续 attempt 或持久历史。服务只 SHALL 在完整响应通过既有接纳提交后持久化其 blocks；历史查询与观察流使用一致的 block 顺序和类型。摘要、签名及 opaque 载荷 SHALL 保持非展示/非 reasoning 语义；不存在 reasoning 时不产生伪造块。

#### Scenario: 采样时流出 reasoning
- **WHEN** 当前 Chat Completions attempt 流出 reasoning block
- **THEN** 观察流 delta 标明 `kind=reasoning`，并与普通 text delta 按实际顺序区分

#### Scenario: attempt 重试
- **WHEN** 带有临时 text/reasoning 的 attempt 失败并进入原有重试
- **THEN** 旧 attempt preview 按既有边界 discard，后续 attempt 从自身内容开始，history 不包含旧预览

#### Scenario: 响应已接受并持久化
- **WHEN** 完整响应正常结束且 accepted response 与历史在原提交路径持久化
- **THEN** 已提交 message 事件及后续历史读取包含同样完整、有序的 text/reasoning blocks；业务 input 终态仍保持原 output 语义

#### Scenario: 接受响应时写入中断
- **WHEN** 完整响应写入失败或只写入不完整 Journal 批次
- **THEN** 服务不公开部分持久历史；恢复按原结果事实继续，不重新拼入已丢弃 preview

#### Scenario: reasoning 没有对应文本
- **WHEN** provider 未返回 reasoning，或只返回非展示的摘要/签名/opaque 字段
- **THEN** 观察流/history 不伪造 reasoning 文本，也不把非文本字段当作 reasoning

### Requirement: 空闲边界显式手动压缩

服务 SHALL 为 `interactive` 通道提供空闲边界的显式手动压缩入口（共同协议 `POST /channels/{channel}/sessions/{sessionId}/compactions` 及三语言同义原生入口），请求体为 `{operationId, expectedHead: {branchId, head}}`，拒绝未知字段。`operationId` SHALL 遵循与 `requestId` 一致的格式 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`；非法值返回 400 `invalid-request-id` 且零写入。非 `interactive` 通道调用返回 400 `unsupported-capability`。

公开回执 SHALL 包含 `operationId`、`branch: {branchId, head}`、`commitSeq` 和 `status`。`adopted` 附 `compactionRef` 与 `coveredRange: {from, to}`；`noop`、`failed`、`blocked`、`cancelled` 附 `reason`，`pending` 可由同参重投读取。SDK 回执的布尔 `created` 表示本次新建，HTTP 以 201/200 表达该标志。来源超窗和候选校验失败分别以 `failed` 回执的 `context-budget` 和 `compaction-rejected` 原因公开。

`operationId` SHALL 在 session 内唯一并绑定 `expectedHead`。相同 `operationId` 与相同 `expectedHead` 的重试经当前 `read` 权限复核后 SHALL 返回原操作回执或当前状态（200），不重复发起采样或隐式恢复；相同 `operationId` 携带不同 `expectedHead` SHALL 返回 409 `compaction-id-conflict` 且零写入。`expectedHead` 与当前分支或逻辑 `head` 不匹配时 SHALL 返回 409 `stale-branch` 且零写入。实现绑定不兼容时 SHALL 返回 409 `implementation-incompatible`，不得绕过显式 `rebind`。

手动压缩接纳 SHALL 与新 `submit`（含 `followUp`/`steer`/`interruptAndSend`）、`rewind`、`rebind` 及另一手动压缩竞争同一 session 串行提交边界并严格互斥。接纳时当前分支必须完全空闲：无未终结输入、无排队输入、无未 claim 的 `steer` 投递、无在途模型/工具调用、无活动委派 child、无待提交辅助工作、无另一在途手动压缩；忙时返回 409 `compaction-busy` 且零写入，不隐式取消或打断在途工作。一旦手动压缩持久接纳，至其终结前会话保持非空闲态：并发到达的新 `submit` 与另一新 `operationId` 的手动压缩 SHALL 返回 409 `compaction-busy`（零写入，不排队），并发 `rewind` 返回 409 `rewind-busy`，并发 `rebind` 返回 409 `session-busy`；显式会话取消仍按停止优先规则中止在途手动压缩。

空闲手动压缩 SHALL 复用 W-05 的闭合步选区、固定层与已接纳输入原文保留、五节结构及 `[ref:ID]` 引用校验与严格缩短检查。若当前分支不存在非空的新可压缩闭合前缀（例如空历史、全部历史位于 `keepRecentTokens` 保留尾部内或已被既有已采用压缩完全覆盖），服务 SHALL 零模型采样并持久提交 `noop` 回执。若摘要候选校验通过且替换块严格短于原范围，服务 SHALL 在单次持久提交中原子保存该分支的摘要采用记录与 `adopted` 回执，不创建伪造的业务 turn 或 `replacement` 模型请求，不删除不可变原历史，也不移动逻辑 `branch.head`。若摘要源超预算、候选无效、替换块未缩短或采样失败，服务 SHALL 保留原历史与原已采用压缩不变，不追加修复采样。

手动压缩成功采用后，其采用范围 SHALL 与 W-05 采用共享同一分支范围锚点，供后续在该分支接纳的 `interactive` 主轮自动按历史召回合同注入内置 `recall`（及必要 `read_artifact`），使被手动压缩覆盖的原始 `assistant`/`tool` 消息可按问题查找、按引用精读并按原资源撤权拦截。

#### Scenario: 空闲手动压缩后新主轮可通过 recall 召回原历史
- **WHEN** `interactive` 多轮对话收尾空闲后，调用方以唯一 `operationId` 和当前 `expectedHead` 触发手动压缩并成功采用，随后在同一分支提交新输入
- **THEN** 手动压缩不改变原不可变历史与逻辑 `branch.head`，新主轮首个 `answer` 使用该手动摘要投影并自动获得 `recall`（及必要 `read_artifact`），可找回并精读被手动压缩覆盖的原始工具回执

#### Scenario: 空闲准入与 submit/rewind/rebind 严格互斥
- **WHEN** 手动压缩已持久接纳且摘要采样仍在途，此时并发到达新 `submit`（含 `followUp`/`steer`/`interruptAndSend`）、`rewind`、`rebind` 或另一 `operationId` 的手动压缩
- **THEN** 分别返回 409 `compaction-busy`、`rewind-busy`、`session-busy` 与 `compaction-busy`，均零写入；反之会话忙或有排队输入时发起手动压缩亦返回 409 `compaction-busy`

#### Scenario: 幂等重试与无可压缩范围
- **WHEN** 调用方在手动压缩完成后以相同 `operationId` 和 `expectedHead` 重试，或对已无可压缩新闭合前缀的空闲分支以新 `operationId` 再次触发压缩
- **THEN** 前者在当前 `read` 成立时返回原回执（200）且零模型采样；后者提交 `noop` 回执且零模型采样；相同 `operationId` 换不同 `expectedHead` 返回 409 `compaction-id-conflict`

### Requirement: 手动压缩的授权与显式恢复

空闲手动压缩接纳边界 SHALL 核对当前主体归属、`configure` 权限以及当前分支默认 `main` 摘要模型的 `execute` 权限；明确拒绝返回 403 `forbidden`（零写入），不可确认返回 503 `authorization-unavailable`（零写入，不占用空闲互斥）。接纳时 SHALL 冻结该分支当前的默认 `main` 模型、采样与输出预算、上下文预算参数及声明期限，后续配置更新不得改写已在途的手动压缩。

摘要采样派发前与候选采用前（含显式恢复路径），服务 SHALL 先核对已保存停止决定与原期限，再复核冻结模型的当前 `execute` 以及被覆盖历史区间内全部必需材料来源（`sources` 与原产出工具具体 `prepared` 资源）的当前 `read` 权限。明确拒绝时 SHALL 保存授权失败终态并保留原历史与原采用不变，零发送且零采用；不可确认时 SHALL 保持检查点为 `blocked`，不发送请求、不采用候选，等待显式 `recover`。

手动压缩的摘要请求 SHALL 最多允许两次 `attempt`，不得重置原期限。崩溃后冷开与只读查询 SHALL 零派发；显式 `recover` SHALL 沿原 `operationId` 与原冻结配置继续未完结的摘要请求。若摘要候选（`result`）已持久化但采用记录尚未提交，显式 `recover` SHALL 直接读取已存候选并完成停止、权限、五节结构、`[ref:ID]` 引用与严格缩短校验后原子采用（或按无效收尾），SHALL NOT 重新采样。取消决定先于采用提交时，停止优先，迟到候选或错误不得替换上下文。

#### Scenario: 已存候选崩溃恢复不重采样
- **WHEN** 手动压缩的摘要请求 `result` 已完整持久化，但在提交采用批次前进程退出，随后冷开并调用显式 `recover`
- **THEN** 冷开零派发；`recover` 校验原已存候选并复核当前材料 `read` 权限后直接原子采用，模型 `attempt` 次数不增加

#### Scenario: 接纳缺权与采样或采用前撤销材料读权
- **WHEN** 主体缺少 `configure` 或模型 `execute` 权限发起手动压缩；或者接纳通过后、在采样派发前或已存候选采用前撤销了被覆盖区间内某条工具调用的具体 `prepared` 资源读权
- **THEN** 前者返回 403 零写入；后者分别在派发前零发送或采用前零采用并收尾授权失败，原历史与既有压缩保持不变

#### Scenario: 在途手动压缩被显式取消
- **WHEN** 手动压缩摘要采样仍在途时提交会话取消，随后迟到的合法摘要候选返回
- **THEN** 停止决定优先，操作收尾为 `cancelled`，迟到候选不被采用，原历史与既有压缩保持不变

### Requirement: 精确主轮的打断接纳

服务 SHALL 提供 `submit(requestId, content, {mode:'interrupt', turnId, branchId?})` 的三语言同义入口与 `POST /channels/{channel}/sessions/{sessionId}/inputs`。HTTP 新请求为 `{requestId,content,branchId,mode:"interrupt",turnId}`。服务在首个宿主回调前捕获目标分支（SDK 省略时为当时的 current）、turn 和当时的候选 requestRef/attempt，或固定无候选。`turnId` 是原样回传的非空不透明字符串。新 ID 的 `interrupt` 缺少它、值类型错误或为空，或其他普通 submit 模式夹带 `turnId`，均返回 400 `invalid-input`。非交互通道对合法形状的该模式返回 400 `unsupported-capability`。HTTP 禁止正文注入 `submitter`；原生新 interrupt 携带合法 `submitter` 返回 400 `unsupported-capability`。不接受 `scope`、`queue` 或默认目标。

HTTP 新请求的 `branchId` 缺失、为空或类型错误返回 400 `invalid-branch-id`。对可识别的既有 `requestId` SHALL 先按原重读与可信提交者冲突合同处理。经当前 `read` 返原句柄／HTTP 200，即使正文、分支或目标轮已变；零新增写入、信号、执行或恢复。新 ID 的格式校验后 SHALL 先检查 `submit`，拒绝为 403 `forbidden`、不可确认为 503 `authorization-unavailable`。失效一个 attempt 是此项输入接纳的效力，不要求整轮 `cancel` 授权。宿主回调重入后及最终提交前 SHALL 复核同 ID、分支、全轮停止/期限及目标 attempt 身份；不能从原检查的采样改指随后启动的另一采样。首次成功持久接纳返回原式 Submission／HTTP 202，不等待新答案。

对新 ID，服务 SHALL 在当前授权后按下列顺序裁决业务冲突。拒绝的请求一律零输入、零局部停止、零排队；全轮已有的停止或已到的期限按原合同收尾。

| 最终提交边界所见 | 结果 |
|---|---|
| F 波手动压缩未终结（含 blocked） | 409 `compaction-busy` |
| 提交的或入口捕获的 branchId 与 current 不同 | 409 `stale-branch` |
| `turnId` 未标识本 session 的主轮（含另一 session、child） | 404 `turn-not-found` |
| 指定主轮不属目标分支，或另一个主轮已活动而其 ID 与指定的不同 | 409 `turn-mismatch`，即使所指旧轮已结束 |
| 目标已终结且无其他活动主轮，或其整轮停止决定已生效／已到期 | 409 `turn-finished` |
| 活动目标在下述窗口之外，或候选 attempt 在回调期间已换、已被抢占 | 409 `no-interruptible-answer` |

可打断窗口 SHALL 从主 conversation 最新 `origin=interactive-turn,purpose=answer` 请求的最新已登记 attempt 在本进程实际开始采样（`started === true`）起，保持到其完整响应（含工具候选）被持久接受、失败结算或资格被撤销的首次提交裁决。目标主轮须 running、无整轮停止且未到期，请求无 `request.result`，attempt 为 `pending` 且无失效决定。传输已经返回、`isActive` 已清除但结果尚未提交时仍可打断。已冻结但尚未开始采样、只在冷卷上找到未决登记、等待并发许可、W-05 摘要、`ask`、`recall` 合成、父级 `observe(wait=true)`、已接受响应等待资格/工具执行/配对时均无资格。流过 text、reasoning 或片段工具参数不关闭窗口。采样结果提交与局部失效在同一串行边界二选一；最终助手消息和 turn 终态已提交时走上表终态或失配行。所有拒绝均不改作 `steer`、`followUp` 或 `interruptAndSend`。

#### Scenario: 终态重试、失配与未知目标

- **WHEN** T1 已结束，新 ID 指定 T1，分别在该分支空闲及 T2 采样时提交；另两次分别传子轮 ID、缺少 turnId
- **THEN** 依次为 `turn-finished`、`turn-mismatch`、`turn-not-found`、`invalid-input`；T2 的 attempt 不受影响。一次已接纳请求的同 ID 重投经 read 仍返回 200

#### Scenario: 不在主轮采样窗口

- **WHEN** 主轮已接受工具声明，模型回调迟至此时才尝试打断，或父轮正等待 `observe` 而子轮正在采样
- **THEN** 新 ID 返回 `no-interruptible-answer`；先前已声明的调用依原序配对，等待与子采样继续；目标选择不向后等待下一次 answer

### Requirement: 失效决定与有限排空

服务 SHALL 在同一原子提交内保存输入的 `pending` 投递、当前 branch/主 turn、原 `requestRef` 与 attempt 身份、独立于 attempt 终态的失效决定、与其双向关联的稠密物理控制消息以及已观测计量。这是生效的唯一线性化点。仅在提交成功后向该 attempt 发本地停止信号；完整提交丢回执按已生效处理，未完整提交不发信号、不发布说明。一个 attempt 最多接受一条打断。不同 ID 争用时仅首个提交成功；后续新 attempt 自身进入窗口后可以再次被显式打断。

生效后 SHALL 清空该 attempt 的可见 partial 并以其身份封住在途和缓冲中的 delta、reasoning、完整响应、错误和工具回调。每次采样派生独立子取消控制器，局部取消只 abort 该控制器，禁止调用共享 `Submission.abort()` 或按根输入扫描的 stop-unknown。旧成功/失败提交被拒，驱动对失效采样返回 `null`。在既有有限本地收尾时限内排空或隔离旧流并释放一次许可后，主驱动继续同轮主循环。超时隔离后旧回调再也不能发布业务事件或影响新 attempt；无需等待远端确认。以原身份将旧 attempt 结算为 `cancelled` 一次，按计量合同保留已观测值。旧响应零采纳，零新增助手回复、step、工具声明、派发和回执。更早已提交的工具事实和子调查继续归原轮。

#### Scenario: 流尾与工具调用迟到

- **WHEN** 旧 attempt 已发出预览，打断提交后 provider 无视取消，先返回完整工具调用、再返回正文或错误
- **THEN** 旧预览清空，持久结果中该 attempt 为 cancelled；所有迟到业务输出均被隔离，工具执行数和 step 数增量均为零；新 attempt 的第一条预览只含新内容

#### Scenario: 同批写入失败或竞争

- **WHEN** 两个新 ID 竞争同一 attempt，或第一次追加只写半行
- **THEN** 一个完整获胜批次最多产生一次失效与一次接纳；失败半批无公开输入且不触发取消。若旧响应的接受先提交则两个请求均无权撤销该响应

### Requirement: 同轮认领与下一请求冻结

`pending` SHALL 专属于接受时的目标 turn；每轮同时至多一条未认领 interrupt。它不占只统计 `queued` 的 `maxQueuedInputs`、不进入两个排队目标，也不在 `queue=preserve` 时晋升。在新的主 answer 实际开始采样前，另一个新 ID 对同一仍活动且可续的目标返回 `no-interruptible-answer`，不能合并或替换 pending。排空后原驱动或显式恢复在主步先消费合法子来信，再于冻结前复核整轮停止、原期限及共享模型余额。余额已尽则同批按 `model-call-limit` 结束原轮，未认领的打断输入保留 `turnId` 并记为 `discarded/model-call-limit`。条件满足时按全卷物理接纳序合并 pending 与截点前所有 `next-step` steer，在单批中将有效者标为 `included`、各追加唯一用户消息，记录唯一的同轮续采位置。认领中的过期输入同批 `discarded/deadline`，零用户消息；若仅打断输入自身过期而原轮有效，旧采样仍失效，按原轮有效历史与剩余额度继续。截点后到达的 steer 留待其下一合法主步，`next-turn` followUp 仍按 FIFO 等待。

续采 SHALL 使用新的冻结 `requestRef`、原主 `turnId`、conversation、分支、执行归属、已锁定选择、历史及输入树预算，纳入刚认领的消息与合法可消费来信。原冻结请求与此前闭合步骤保持可复核。冻结和发送遵循完整窗口验算、W-05 以及当前材料（含 `sources` 与原具体 `prepared`）的 `read`、模型 `execute`，不按打断输入换模或重置工具/模型次数。期限取原 turn 与已纳入各输入绝对期限的最早值，未设期限视为无上界。三语言公开 interactive 宿主声明 SHALL 接受可选 `limits.maxModelCalls`，为 `configuration.limits.maxModelCalls` 提供宿主上限；开放配置时，原根输入接纳时固定的选择（缺省取宿主值）约束整棵输入树。认领不预留名额。续采属于新的逻辑 answer，首次冻结与同树并发工作原子争用一个共享名额；输入树额度已满则不冻结、不派发，按 `model-call-limit` 收尾。仅已有独立 conversation attempt 上限的路径使用 `model-limit`。原轮累计至少两条外部输入 `included` 时，续采请求的 submitter 置空，身份保护工具按 `submitter-required` 拒绝。W-05 的替换请求与传输重试仍沿各自原计数规则。所有 `included` 输入共享该轮唯一结果。已存停止决定优先，同次发现期限到达先按 `deadline`。认领前整轮停止、失败或到期时同批令 pending `discarded`、原因随原轮；已认领的输入保持 included、随原轮终态。未认领 steer 仍按既有终态回退合同，followUp 沿既有队列策略。

局部打断 SHALL 保留存活子调查、未消费来信、原输入树额度与有效父期限。认领提交后，父轮须将收紧的期限立即传播至已运行的子采样与等待，按父子最早有效期限继续原 create/observe/send；父轮最终完成仍须等全部受监督后代收尾。整轮停止或失败时按原监督合同级联。失效响应中提议创建的 child 从未受理。

#### Scenario: 满队列、子调查和插入次序

- **WHEN** T 的主 answer 与 child 正在采样，收件箱有子 `send`；物理接纳序为 steer S1、打断 I、steer S2，另有排队的 followUp
- **THEN** 主轮先消费子来信，再依 S1、I、S2 各写一条用户消息，续采 submitter 置空；followUp 等下一轮。child 和在途等待接收收紧期限，父轮最终收尾等待后代。若队列在 I 到达时已满，I 仍可接纳且不占队列容量

#### Scenario: 从宿主声明进入共享树额度

- **WHEN** 三语言宿主分别用公开 interactive 声明设置 `limits.maxModelCalls=2`，在 `configuration.limits` 开放此字段，根输入选择 1 次或沿用宿主的 2 次；首个 answer 消耗一次后被打断
- **THEN** 选择 1 次时，认领前余额为零，pending 与原轮同批按 `model-call-limit` 收尾且没有续采请求。沿用 2 次时，认领保留 included，续采与 child 在冻结时争最后一个名额，至多一个新逻辑请求冻结；另一方触发 `model-call-limit`，已认领输入共享原轮限额结果

#### Scenario: 只有打断输入到期

- **WHEN** I 在认领前到期，T 仍有时间和额度且没有待纳入的 steer
- **THEN** I 带目标 `turnId` 记为 `discarded/deadline`，不写 I 的用户消息。T 使用原有效历史和期限冻结新的 answer，旧采样仍为 `cancelled`

#### Scenario: 全轮取消跨过认领边界

- **WHEN** `queue=preserve` 的整轮取消分别在打断生效后认领前、认领提交后胜出
- **THEN** 前者把 pending 记为 discarded/cancelled，后者保留 included 并共享取消结果；两者均按整轮合同处理后代。没有新的主轮承接该打断输入
