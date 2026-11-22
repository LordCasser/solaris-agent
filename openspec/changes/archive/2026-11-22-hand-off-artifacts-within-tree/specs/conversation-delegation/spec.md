## MODIFIED Requirements

### Requirement: 内建生命周期与通信工具

SDK SHALL 保留 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 名称，禁止普通 native/MCP 工具覆盖。系统 ToolCall SHALL 经过原参数校验、当前授权、持久接纳、证据及 assistant/tool 配对路径；本地协调不占外部工具许可。workflow 仍由程序推进，并且只需要等待一个父调查；interactive 仍串行接纳主 turn。

`conversation_create` 参数为 `{key,target,material}`；`conversation_observe` 为 `{conversationIds?,wait?}`；`conversation_cancel` 为 `{conversationId}`；`conversation_message` 为 `{mode:"ask",conversationId,content}` 或 `{mode:"send",conversationId,content,artifactRef?}`。`mode="ask"` SHALL 拒绝携带 `artifactRef`；`mode="send"` 的可选 `artifactRef` SHALL 为单个 `p1.<64位小写十六进制>` 引用，不接受数组或旧裸内容地址。创建返回稳定 conversationId、generation、活动状态及 `wait:{conversationIds:[conversationId],wait:true}` 参数，供原 conversation_observe 使用；观测返回有界活动摘要（身份、代数、状态、当前活动及计数），不返回历史或调查正文。取消返回原目标状态。信息问答和补充只使用 ask/send。显式 conversationIds 可选择同一 session/input/有效归属树内其他 conversation；省略时仍为当前 turn 的直接 child。

key 使用 1..64 个 ASCII 字母、数字、下划线、点或连字符；material/content 为 1..16384 字符。显式 conversationIds 为 1..100 个不重复 ID；省略时选择当前 turn 的全部直接子项，超过 100 项返回 `observation-too-large`，不静默截断。工具参数禁止未声明字段。

#### Scenario: 父级创建多个调查
- **WHEN** 父 conversation 顺序调用创建工具创建 A 和 B
- **THEN** 每项创建完成后立即返回稳定身份，A/B 与父级可同时推进；创建回执不等待调查完成

#### Scenario: 伪装系统工具
- **WHEN** 宿主或 MCP 以保留名称注册工具
- **THEN** 装配失败，不使用普通处理器替换 SDK 生命周期行为

#### Scenario: 创建后完成独立工作再等待
- **WHEN** caller 已创建 child 并完成独立工作，后续依赖该 child
- **THEN** 可使用创建回执中的原 ID 等待参数挂起原 observe 调用，不创建新的等待任务或模型请求

#### Scenario: 最大代数仍可等待
- **WHEN** create 因 generation 上限隐藏，而 observe 可用
- **THEN** 固定指引仍说明如何等待已知的同树依赖

#### Scenario: ask 模式携带交接附件参数
- **WHEN** 调用方对 `conversation_message` 传入 `mode:"ask"` 且包含 `artifactRef`，或在 `mode:"send"` 中传入非 `p1.` 格式或数组
- **THEN** 参数校验返回 `invalid-arguments`，不发起问询、不写入收件记录

### Requirement: Send 的接纳与消费

send SHALL 经统一投递层登记（与 interactive 的 followUp 共用同一机制：定位目标 turn、按材料来源授权、持久接纳、唤醒决定、安全边界消费并同批标记已消费），target 为当前 turn 的下一 step 边界且不唤醒执行。send SHALL 以原 callRef 作为稳定消息身份，同一提交保存 accepted 回执和绑定目标 turn 的接收事实；不调用模型、不等待回复。目标在模型/工具批次闭合后按接纳顺序消费，消息 entry 与消费状态同批保存。内部材料 SHALL 标明发送方与来源，不冒充外部用户授权，不修改已冻结请求或创建新 submission/turn。

send SHALL 冻结发送方已接触的工具及转述来源（`sources`），并同时持久化这些材料涉及的原生产者 `callRef` 定位及对应冻结来源，使接收方在接纳、消费、后续模型派发、压缩摘要、公开历史读取、宿主事实读取与再次 `ask`/`send` 转发时，除粗粒度 `sources` 外亦按原产出工具与原 `prepared` 参数复核当前读取权限。历史日志中不含原生产者谱系字段的既有收件与已消费内部消息 SHALL 继续按原 `sources` 语义读取、消费和恢复；新记录若缺失或携带不可还原、跨树或矛盾的原生产者定位，SHALL 按 `corrupt-session` 拒绝，不得降级为仅检查 `sources` 或空来源。不得借内部消息将高权限材料送入低权限接收方或洗掉单条调用的 `prepared` 资源来源。

消费只覆盖本次已检查权限的消息快照；授权等待期间新接纳的消息留到下一次消费，不得搭便车进入历史。撤除任一冻结原生产者的具体 `prepared` 资源读取权后，未消费消息不得进入目标历史，已消费消息及其衍生摘要、历史查询与终态出站均零交付。

最终提交与 send SHALL 在同一串行边界竞争：先接纳消息则处理消息后继续判断；先提交终态则 send 返回 `target-finished`。取消/失败时未消费消息保持明确未处理，不流入下一主输入；恢复不重复投递或消费。此处的消息是绑定目标 turn 的内部 send；interactive 的外部 steer 不绑定目标 turn，其未 claim 投递按 interactive-channel 的例外退化为 next-turn 输入。两者可复用投递机制，但不共用终态后的处置规则。

#### Scenario: 在模型请求执行中补充材料
- **WHEN** 父级向仍在采样的 child send
- **THEN** 原 payload 保持不变，新材料进入后续安全采样；迟到的旧候选不能忽略已经接纳的补充直接完成

#### Scenario: 仅撤销单条调用的具体 prepared 资源读权
- **WHEN** 子对话用工具读取具体资源 R1 并通过 send 把结论发给父轮，随后宿主保留该工具的粗粒度 `sources` 读取权，但撤销 R1 的具体 `prepared` 资源读取权
- **THEN** 父轮在消费该消息、生成压缩摘要、读取历史或提交最终回复时均被拒绝或阻塞，R1 的内容零交付；不含谱系字段的既有旧日志记录仍按原 `sources` 语义正常读取

## ADDED Requirements

### Requirement: 同树内显式附件引用交接

`conversation_message(mode="send")` 携带可选 `artifactRef` 时，服务 SHALL 在任何宿主授权问询或正文字节读取之前，先确认该引用满足 `p1.<64位小写十六进制>` 格式，且属于同一 session、同一分支路径、同一输入归属树内，对发送方自身已可达的已闭合（`succeeded`）产出调用（发送方自身已提交调用，含同批串行先行项，或发送方已消费的同树显式交接）。跨 session、跨输入归属树、跨分支、未闭合或对发送方不可达的引用 SHALL 统一返回 `artifact-not-found`，不问询宿主授权、不泄露该引用是否存在。

可达性通过后，服务 SHALL 在接纳前按接收方当前 `read` 权限复核本次发送材料的冻结 `sources` 及全部谱系原生产者（含所交接 `artifactRef` 对应的真实原生产者 `sources` 与原工具 `prepared` 参数），但不要求原产出工具属于接收方可执行工具集合。授权通过且提交边界核对通过后，服务 SHALL 在同一次持久提交中保存 `send` 的 `accepted` 回执与绑定目标 `targetTurn` 的收件记录，同时固定真实原生产者 `callRef` 定位、原对话归属、表示校验关联及冻结来源。该交接 SHALL 不重新执行原业务工具或原 formatter，也不向未装配 `read_artifact` 的接收方自动注入读工具。

同树多跳转发（如后代交接给中间对话、消费后再交接给父轮）SHALL 始终绑定最初的真实原生产者，不得用中转对话覆盖原生产者身份。冷关闭与显式恢复 SHALL 复用已提交投递与回执，不重复投递、不重做原业务调用。

#### Scenario: 子对话把超大结果显式交给父轮续读
- **WHEN** 子对话执行业务工具产生截断结果并获得 `p1.` 引用，通过 `conversation_message(mode="send", artifactRef=...)` 交给同树父轮；父轮消费后经已启用的 `read_artifact` 逐页读完并冷关重开
- **THEN** 父轮逐字节还原本次模型展示文本，原业务工具与原 formatter 全程各自恰执行 1 次；冷恢复复用已提交投递与读页，不重新投递或重跑原工具

#### Scenario: 跨树或跨分支交接不泄露存在性
- **WHEN** 发送方尝试在 `send` 中交接另一输入归属树、另一 session、兄弟分支或未闭合调用的 `p1.` 引用
- **THEN** 返回 `artifact-not-found`，宿主授权回调零问询，附件字节零读取，不泄露目标引用是否存在

#### Scenario: 交接后撤销原 prepared 资源
- **WHEN** 子对话已提交带 `artifactRef` 的 `send` 投递，在父轮消费前或消费后、以及生成摘要或终态前，宿主撤销该原生产者的具体 `prepared` 资源读取权
- **THEN** 消费、续读、摘要与终态出站均按当前权限拒绝或阻塞，该附件正文与衍生内容零交付
