## MODIFIED Requirements

### Requirement: 内建生命周期与通信工具

SDK SHALL 保留 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 名称，禁止普通 native/MCP 工具覆盖。系统 ToolCall SHALL 经过原参数校验、当前授权、持久接纳、证据及 assistant/tool 配对路径；本地协调不占外部工具许可。workflow 仍由程序推进，并且只需要等待一个父调查；interactive 仍串行接纳主 turn。

`conversation_create` 参数为 `{key,target,material}`；`conversation_observe` 为 `{conversationIds?,wait?}`；`conversation_cancel` 为 `{conversationId}`；`conversation_message` 为 `{mode:"ask"|"send",conversationId,content}`。创建返回稳定 conversationId、generation、活动状态及 `wait:{conversationIds:[conversationId],wait:true}` 参数，供原 conversation_observe 使用；观测返回有界活动摘要（身份、代数、状态、当前活动及计数），不返回历史或调查正文。取消返回原目标状态。信息问答和补充只使用 ask/send。显式 conversationIds 可选择同一 session/input/有效归属树内其他 conversation；省略时仍为当前 turn 的直接 child。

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

## ADDED Requirements

### Requirement: 等待依赖必须无环

接纳阻塞等待 SHALL 在同一 session 串行提交边界核对原 caller/turn、目标及执行资格，并检测显式等待与 parent 必须等待未终结 child 收尾的隐式依赖。候选目标沿现有依赖可达 caller（包括自身）时 SHALL 返回 wait-deadlock，details 为 `{constraint:"wait-cycle",conversationId,targetConversationId}`，不挂起或停止目标。已终结目标或 caller 已有消息应立即按原条件返回，不留下等待边。

活动等待 SHALL 从原未完成 ToolCall 派发事实和当前 turn/batch 派生，不新增通用任务或持久依赖账本。恢复 SHALL 复核相同规则；终态、工具回执、取消、失败或消息使等待条件解除后，不得用陈旧边拒绝后续合法等待。多目标 wait-any 的候选边 SHALL 全部保持图无环。

#### Scenario: 同时互等
- **WHEN** A 与 B 同时请求等待对方
- **THEN** 串行边界至多先接纳一方，闭环的一方收到 wait-deadlock 普通工具回执并可继续，双方不永久挂起

#### Scenario: 等待祖先
- **WHEN** child 请求等待尚须收尾该 child 才能完成的 ancestor
- **THEN** 即使 ancestor 未显式 observe，也因隐式父子依赖拒绝等待环

#### Scenario: 多级环与清理
- **WHEN** A 等 B、B 等 C，C 等 A，或之前的某等待已因消息/终态解除
- **THEN** 前者拒绝闭环候选；后者按当前已提交事实重建依赖，不保留过期等待边
