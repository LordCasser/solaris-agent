# conversation-delegation Specification

共同 Schema：`conversation-delegation@0.2.0`。

## Purpose

让 workflow 的调查 conversation 与 interactive 的主 conversation 使用相同的受监督父子执行机制，支持并行、有界递归、运行中协调和显式恢复。

## Requirements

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

### Requirement: 稳定创建与并发上限

channel SHALL 显式配置 `delegation.targets`、非负整数 `maxGeneration` 和正整数 `maxChildren`；配置随 session 冻结。targets 可为空映射，此时不存在合法创建目标；每个已配置 target 是普通 conversation 配置且必须提供 end schema。相同父 turn 内稳定 key 固定 target/material，重试找回同一 child；更换材料或目标报 `delegation-key-conflict`。父归属、原 submission、子初始输入、唯一 turn、出生权限、代数与创建回执 SHALL 原子保存。maxChildren 限制同一 session 中未全部收尾的委派子项；额度已满报 `delegation-capacity`，已有 child 恢复不重新占名额。创建使用父期限，不延长任何原有额度。

#### Scenario: 创建成功但响应丢失
- **WHEN** 创建批次持久保存后进程中断
- **THEN** 恢复同一 ToolCall/key 返回原 child，不重新创建、采样已完成子项或刷新期限

#### Scenario: 同时竞争最后一个名额
- **WHEN** 不同父项并发创建且仅剩一个名额
- **THEN** 串行提交内重新计算活动数，只允许一项创建；不靠锁外计数或内存 Promise 维护容量事实

### Requirement: 代数双重边界

interactive 主 conversation 和 workflow 直接创建的调查为第 0 代；委派 child 为 parent.generation+1。当当前代数达到 maxGeneration 时，SDK SHALL 不在工具 schema、可用工具提示或目标说明中暴露创建能力；实际创建路径在授权等待之后、提交之前 SHALL 再核对父身份、代数及锁定配置，越界返回 `delegation-generation-limit`。模型不得提供或覆盖 generation、父身份、权限、配置或凭证。有限递归替代旧目标设计中的无条件禁止递归。

#### Scenario: 最深层模型伪造创建调用
- **WHEN** 最深层请求没有创建工具，模型仍输出 conversation_create
- **THEN** 保存拒绝配对回执，不创建 child；改名、重启和直接调用入口均不能绕过

### Requirement: 权限单向收紧与控制归属
子项用户工具 SHALL 由 channel 上限、目标 conversation 配置、原输入冻结选择与创建时当前授权确定，不与父 conversation 自己的用户工具集合求交。子项出生上限 SHALL 持久保存，后续授权或新默认值不得扩张原 child。子项只取得显式材料与获准的固定 channel 材料，不复制父或兄弟历史；来源、模型及具体工具参数在派发和采用时仍检查当前授权。

生命周期观测 SHALL 仅允许同 session、同输入、同一有效归属树内的 conversation 状态摘要，不能借 ID 读取不同根或旧 turn 的目标；取消 SHALL 只作用于同一 turn 创建的直接 child；ask/send 按既有归属树和当前读取权限工作，不转移生命周期归属。代数、target、容量、稳定 key、原期限、取消及收尾保持既有合同。

material、ask/send、摘要和后续转述 SHALL 保留真实稳定来源。读取工具产生的材料 SHALL 检查原工具来源、参数及当前 read 授权，但 SHALL NOT 要求来源工具属于接收方可执行工具集合。权限检查只涉及当前上下文实际采用或明确交付的来源，不聚合无关父兄弟历史。系统调用在异步授权后、提交前仍核对原执行资格和停止。

#### Scenario: 异构父子工具
- **WHEN** 父仅能执行 A，已执行 A 后创建仅配置 B 的获准 target，交付材料的 read 授权成立
- **THEN** child 可执行 B，不能执行 A；不得因父未获 B 或 child 未获 A 拒绝创建

#### Scenario: 材料读取被拒绝
- **WHEN** target 工具选择合法，但接收方对交付材料的当前 read 授权失败
- **THEN** 创建或 send/ask 明确拒绝，原来源继续保存，不通过删除来源绕过

#### Scenario: 子项控制父或兄弟
- **WHEN** 调用方伪造来源引用、控制兄弟或跨输入 child
- **THEN** 按原真实性及归属合同拒绝，不因执行权与读取权分开而扩大控制范围

#### Scenario: 授权后来放宽
- **WHEN** child 创建后全局注册、配置或当前授权扩大
- **THEN** 原出生工具上限保持，恢复不取得新工具

#### Scenario: 兄弟等待
- **WHEN** A 与 B 属于同一有效根和输入，A 获准观察 B
- **THEN** A 可指定 B 等待，但不会取得取消 B 或读取 B 历史的权限

#### Scenario: 跨根或旧 turn ID
- **WHEN** caller 指定另一 session/input/root 或不再满足当前归属的目标
- **THEN** 返回 conversation-forbidden，不生成等待或泄露目标状态

### Requirement: 无采样的 IDLE 观测

`conversation_observe(wait:false)` SHALL 从已提交事实返回当前活动摘要。`wait:true` 在指定同树目标尚未终结且调用方没有待收消息时 SHALL 挂起原 ToolCall，直到至少一个目标终结、调用方收到内部消息、停止/期限或授权阻塞；不得通过重复模型请求、轮询模型或新工具调用等待。等待不占模型或外部工具许可，不创建独立等待任务资源。活动摘要不得通过额外模型采样生成。

等待 SHALL 在注册唤醒后再次检查事实，避免完成与登记竞争；通知只用于唤醒，返回状态以持久记录为准。重启根据原未完成 ToolCall 重建等待，不依赖旧进程 future。观测只表明当前事实，不代替父级通过 ask/已提交完成信息核验结果。

观测回执 reason 在 wait=false 时为 `snapshot`；wait=true 且有待收消息时为 `message`；其余已满足等待的情况（包括没有子项）为 `completed`。多个 ID 的 wait=true 语义 SHALL 为 wait-any；completed 只表示某目标已终结，成功/失败/取消仍看各 item.status。系统协调工具及 end 使用原父 turn 期限，不受普通外部工具的 toolTimeoutMs 限制，也不延长模型请求或 turn 的原期限。

#### Scenario: 模型与工具并发额度均为一
- **WHEN** 父级挂起观测，child 需要模型或工具许可
- **THEN** child 仍能执行，父级等待期间没有新 attempt、工具调用或 token 用量

#### Scenario: 完成与登记等待竞争
- **WHEN** child 在父级注册监听前后完成
- **THEN** 父级从已提交终态及时返回，不丢失唤醒；重启后同样返回原事实

当前等待 SHALL 在原 ToolCall 首次派发时持久接纳，不增加独立 wait ID；调用回执、终态或消息解除条件后不得保留陈旧依赖。完成通知只唤醒原调用，不创建 synthetic turn。所有拥有 observe 的 conversation 固定指引 SHALL 说明：独立工作结束后用原依赖 ID 等待，不通过 sleep 占位任务、快照轮询或额外模型请求等待；只等待下一步所需依赖。

#### Scenario: 子项在登记前后完成
- **WHEN** 指定目标的终态提交与 caller 等待注册并发
- **THEN** caller 及时从原已提交事实返回，不错过通知或等待下一条无关事件

#### Scenario: 消息唤醒但目标未完成
- **WHEN** caller 等待 B 时收到 send 消息，而 B 尚未终结
- **THEN** 原 observe 返回 message 与真实 working 状态，B 继续原工作

#### Scenario: 单许可与显式恢复
- **WHEN** 模型和外部工具并发许可均为一，caller 正在等待或从关闭重开恢复等待
- **THEN** 目标仍可取得许可完成；caller 没有额外模型 attempt、等待任务或重复子项

### Requirement: Ask 使用冻结上下文的独立问答

ask SHALL 使用目标最近已闭合边界的有效模型上下文，加固定问答指令和问题，冻结为发送方 ToolCall 所属的一次无工具请求，沿统一模型许可、attempt、usage、当前授权和期限执行。请求不包含工具定义，不修改目标历史、turn 或在途 payload；不得等待目标主 turn 回答。上下文超预算或来源不可读 SHALL 明确失败，不截断或退化成不完整上下文。已保存回答恢复时不得再次采样。仅当前获准的有限回答进入发送方工具回执，不开放原历史。

ask 请求 SHALL 保留 `purpose=ask`，归发送方 conversation 及原外部 submission 计量，并在冻结请求同一提交中占用发送方原 maxModelCalls 额度；恢复不重复扣额。子项请求归同一外部 submission，不能因 child turnId 不同而漏计。观测等待与 send 不创建模型 attempt。冻结来源包含目标历史中既有 ask 回答的原来源，不能通过多次问答绕过发送方对原材料的当前读取权限。

请求的上下文与来源 SHALL 从同一闭合快照提取。派发、采用及恢复只重验冻结来源的当前权限；目标后来取得的新证据不改变已有 ask 请求的来源集合。

#### Scenario: child 问正在等待自己的父级
- **WHEN** 同树内获准 ask 的目标正挂起观测
- **THEN** 问答从目标冻结快照独立采样，不形成主 turn 等待环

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

### Requirement: 局部停止与父级收尾

取消指定 child SHALL 持久停止该 child 及其后代，保留兄弟与父级可继续执行；本地停止不能宣称撤销外部副作用。子项失败保留可观测终态，父级可据此决定后续动作。父级成功提交前 SHALL 等待所有所属 child 收尾，并处理已接纳消息；父级停止、期限、撤权和 session 关闭 SHALL 传递至后代。关闭保留恢复位置，业务取消不可由恢复撤销。子项正文和 delta SHALL 不混入 interactive 主对话公开流。

#### Scenario: 一个 child 失败而另一个仍运行
- **WHEN** A 模型或工具无法完成，B 仍有效
- **THEN** A 保存局部终态，父级可观测或问询已保存事实，B 不因 A 的局部失败自动被终结

#### Scenario: 父级取消先于子结果采用
- **WHEN** child 结果已保存但父级随后先接纳取消
- **THEN** 保留原子结果，取消覆盖父级最终成功；恢复不重新执行已经闭合的子项

### Requirement: 等待依赖必须无环

接纳阻塞等待 SHALL 在同一 session 串行提交边界核对原 caller/turn、目标及执行资格，并检测显式等待与 parent 必须等待未终结 child 收尾的隐式依赖。候选目标沿现有依赖可达 caller（包括自身）时 SHALL 返回 wait-deadlock，details 为 `{constraint:"wait-cycle",conversationId,targetConversationId}`，不挂起或停止目标。

活动等待 SHALL 从原 ToolCall 的已提交派发与结束事实，以及其所属 conversation、turn 和 batch 派生，不新增通用任务或持久依赖账本。

同一已接纳且尚未持久结束的 `observe(wait)` SHALL 作为**一组**显式依赖处理。目标当前已终结、目标集合为空或调用方当前存在可投递消息，只构成该等待**可以完成**的条件，不单独构成删除其依赖边的依据——目标状态与消息可读性都不是该等待自身的结束事实。该等待的成功回执或取消、失败等配对收尾事实**持久提交后**，整组显式依赖 SHALL 消失；恢复 SHALL NOT 重建已结束调用的依赖。

接纳新的阻塞等待时，服务 SHALL 在同一 session 串行接纳边界内，先结算会影响本次判环且**已满足返回条件**的既有等待，提交其配对回执，再依据最新提交事实构图并检测候选环。SHALL NOT 先省略这些等待的依赖、再异步补写回执。结算仍须服从当前授权、停止、期限及原执行资格；无法提交结束事实时，不得假定该等待已经结束。

多目标 wait-any 的成功回执 SHALL 结束该次等待的整组显式依赖，不按仍 `working` 的目标逐条保留。隐式父子收尾依赖按其自身生命周期处理。

#### Scenario: 已满足但尚未结算的等待
- **WHEN** A 已接纳 `observe(wait)` 等待 (B, C)，C 已终结，而 A 的完成回执尚未提交；此时 B 申请等待 A
- **THEN** 接纳 B 的请求前先为 A 提交完成回执，再按最新事实构图；B 的等待被正常接纳，不因 A 尚存的一条陈旧边收到 wait-deadlock

#### Scenario: 结束事实提交后边不复活
- **WHEN** 一次 `observe(wait)` 的配对回执已持久提交
- **THEN** 该调用不再贡献任何依赖边；即使其后某目标状态再次被读作 `working`，也不重建这次等待的边

#### Scenario: 同时互等
- **WHEN** A 与 B 同时请求等待对方
- **THEN** 串行边界至多先接纳一方，闭环的一方收到 wait-deadlock 普通工具回执并可继续，双方不永久挂起

#### Scenario: 等待祖先
- **WHEN** child 请求等待尚须收尾该 child 才能完成的 ancestor
- **THEN** 即使 ancestor 未显式 observe，也因隐式父子依赖拒绝等待环

#### Scenario: 多级环与清理
- **WHEN** A 等 B、B 等 C，C 等 A，或之前的某等待已因消息/终态解除
- **THEN** 前者拒绝闭环候选；后者按当前已提交事实重建依赖，不保留过期等待边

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
