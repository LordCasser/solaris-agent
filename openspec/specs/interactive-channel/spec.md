# interactive-channel Specification

共同 Schema：`interactive-channel@0.2.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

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

服务 SHALL 明确声明已启用的排队和正文流能力，并拒绝尚未实现或未开启的 steer、interrupt、manualCompact；输入中的“停止”等文字不得作为控制指令。

#### Scenario: 调用未启用的插入模式
- **WHEN** 调用方以 steer 模式提交输入，但该能力尚未启用
- **THEN** 服务按能力错误拒绝，不静默退化为 followUp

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
