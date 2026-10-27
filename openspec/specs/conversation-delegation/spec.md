# conversation-delegation Specification

共同 Schema：`conversation-delegation@0.1.0`。

## Purpose

让 workflow 的调查 conversation 与 interactive 的主 conversation 使用相同的受监督父子执行机制，支持并行、有界递归、运行中协调和显式恢复。

## Requirements

### Requirement: 内建生命周期与通信工具

SDK SHALL 保留 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 名称，禁止普通 native/MCP 工具覆盖。系统 ToolCall SHALL 经过原参数校验、当前授权、持久接纳、证据及 assistant/tool 配对路径；本地协调不占外部工具许可。workflow 仍由程序推进，并且只需要等待一个父调查；interactive 仍串行接纳主 turn。

`conversation_create` 参数为 `{key,target,material}`；`conversation_observe` 为 `{conversationIds?,wait?}`；`conversation_cancel` 为 `{conversationId}`；`conversation_message` 为 `{mode:"ask"|"send",conversationId,content}`。创建返回稳定 conversationId、generation 和活动状态；观测返回有界活动摘要（身份、代数、状态、当前活动及计数），不返回历史或调查正文。取消返回原目标状态。信息问答和补充只使用 ask/send。

key 使用 1..64 个 ASCII 字母、数字、下划线、点或连字符；material/content 为 1..16384 字符。显式 conversationIds 为 1..100 个不重复 ID；省略时选择当前 turn 的全部直接子项，超过 100 项返回 `observation-too-large`，不静默截断。工具参数禁止未声明字段。

#### Scenario: 父级创建多个调查
- **WHEN** 父 conversation 顺序调用创建工具创建 A 和 B
- **THEN** 每项创建完成后立即返回稳定身份，A/B 与父级可同时推进；创建回执不等待调查完成

#### Scenario: 伪装系统工具
- **WHEN** 宿主或 MCP 以保留名称注册工具
- **THEN** 装配失败，不使用普通处理器替换 SDK 生命周期行为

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

子项普通工具及模型可见工具 SHALL 不超过父项实际可授予工具、目标配置与创建时当前授权的交集，并持久保存出生上限；后续授权只能进一步收紧。子项只取得显式任务材料与原获准 channel 固定材料，不复制父/兄弟历史。来源、模型及具体工具参数仍须在派发和采用时按当前授权检查。内部消息、子结果和模型自述不成为真实用户授权。

生命周期观测和取消 SHALL 只作用于调用方同一 turn 创建的直接子项；身份引用不授予控制权。子项不得控制父项、兄弟或其他输入/分支的 conversation。ask/send 在同一有效归属树内按当前来源读取权及工具授权工作，不转移生命周期归属或扩大接收方权限。

初始 material SHALL 与 send 一样冻结发送方最近闭合上下文的工具及转述来源，并检查子项出生能力与当前读取权限。该来源随子项持久保存，后续执行、ask/send 和继续创建均保留它。来源不得因创建、摘要或恢复而丢失。执行授权 SHALL 只聚合当前 conversation 的证据和显式继承来源，不因未读取的父/兄弟历史改变子项权限。生命周期摘要和取消不读取目标正文；send 只检查接收方对所交付材料的权限，不要求发送方读取接收方历史。所有系统工具在异步授权检查之后、实际副作用提交之前 SHALL 再检查当前工具授权和原执行归属。

#### Scenario: 子项控制父或兄弟
- **WHEN** 子模型将父、兄弟或另一 submission 的 ID 交给观测或取消
- **THEN** 返回 `conversation-forbidden`，不交付活动或正文、不影响目标

#### Scenario: 授权后来放宽
- **WHEN** 子项出生时没有某工具，恢复时宿主授权了该工具
- **THEN** 原 child 仍不得获得该工具；原出生上限保持不变

### Requirement: 无采样的 IDLE 观测

`conversation_observe(wait:false)` SHALL 从已提交事实返回当前活动摘要。`wait:true` 在指定直接子项尚未终结且调用方没有待收消息时 SHALL 挂起原 ToolCall，直到至少一个目标终结、调用方收到内部消息、停止/期限或授权阻塞；不得通过重复模型请求、轮询模型或新工具调用等待。等待不占模型或外部工具许可，不创建独立等待任务资源。活动摘要不得通过额外模型采样生成。

等待 SHALL 在注册唤醒后再次检查事实，避免完成与登记竞争；通知只用于唤醒，返回状态以持久记录为准。重启根据原未完成 ToolCall 重建等待，不依赖旧进程 future。观测只表明当前事实，不代替父级通过 ask/已提交完成信息核验结果。

观测回执 reason 在 wait=false 时为 `snapshot`；wait=true 且有待收消息时为 `message`；其余已满足等待的情况（包括没有子项）为 `completed`。系统协调工具及 end 使用原父 turn 期限，不受普通外部工具的 toolTimeoutMs 限制，也不延长模型请求或 turn 的原期限。

#### Scenario: 模型与工具并发额度均为一
- **WHEN** 父级挂起观测，child 需要模型或工具许可
- **THEN** child 仍能执行，父级等待期间没有新 attempt、工具调用或 token 用量

#### Scenario: 完成与登记等待竞争
- **WHEN** child 在父级注册监听前后完成
- **THEN** 父级从已提交终态及时返回，不丢失唤醒；重启后同样返回原事实

### Requirement: Ask 使用冻结上下文的独立问答

ask SHALL 使用目标最近已闭合边界的有效模型上下文，加固定问答指令和问题，冻结为发送方 ToolCall 所属的一次无工具请求，沿统一模型许可、attempt、usage、当前授权和期限执行。请求不包含工具定义，不修改目标历史、turn 或在途 payload；不得等待目标主 turn 回答。上下文超预算或来源不可读 SHALL 明确失败，不截断或退化成不完整上下文。已保存回答恢复时不得再次采样。仅当前获准的有限回答进入发送方工具回执，不开放原历史。

ask 请求 SHALL 保留 `purpose=ask`，归发送方 conversation 及原外部 submission 计量，并在冻结请求同一提交中占用发送方原 maxModelCalls 额度；恢复不重复扣额。子项请求归同一外部 submission，不能因 child turnId 不同而漏计。观测等待与 send 不创建模型 attempt。冻结来源包含目标历史中既有 ask 回答的原来源，不能通过多次问答绕过发送方出生上限或当前读取权限。

请求的上下文与来源 SHALL 从同一闭合快照提取。派发、采用及恢复只重验冻结来源的当前权限；目标后来取得的新证据不改变已有 ask 请求的来源集合。

#### Scenario: child 问正在等待自己的父级
- **WHEN** 同树内获准 ask 的目标正挂起观测
- **THEN** 问答从目标冻结快照独立采样，不形成主 turn 等待环

### Requirement: Send 的接纳与消费

send SHALL 以原 callRef 作为稳定消息身份，同一提交保存 accepted 回执和绑定目标 turn 的接收事实；不调用模型、不等待回复。目标在模型/工具批次闭合后按接纳顺序消费，消息 entry 与消费状态同批保存。内部材料 SHALL 标明发送方与来源，不冒充外部用户授权，不修改已冻结请求或创建新 submission/turn。

send SHALL 冻结发送方已接触的工具及转述来源，并在接纳时检查接收方出生能力与当前读取权限；消费及后续模型派发仍须按这些来源检查当前授权。后续 ask/send SHALL 继续传递原来源，不得借内部消息将高权限材料送入低权限 child 或洗掉来源。

消费只覆盖本次已检查权限的消息快照；授权等待期间新接纳的消息留到下一次消费，不得搭便车进入历史。

最终提交与 send SHALL 在同一串行边界竞争：先接纳消息则处理消息后继续判断；先提交终态则 send 返回 `target-finished`。取消/失败时未消费消息保持明确未处理，不流入下一主输入；恢复不重复投递或消费。

#### Scenario: 在模型请求执行中补充材料
- **WHEN** 父级向仍在采样的 child send
- **THEN** 原 payload 保持不变，新材料进入后续安全采样；迟到的旧候选不能忽略已经接纳的补充直接完成

### Requirement: 局部停止与父级收尾

取消指定 child SHALL 持久停止该 child 及其后代，保留兄弟与父级可继续执行；本地停止不能宣称撤销外部副作用。子项失败保留可观测终态，父级可据此决定后续动作。父级成功提交前 SHALL 等待所有所属 child 收尾，并处理已接纳消息；父级停止、期限、撤权和 session 关闭 SHALL 传递至后代。关闭保留恢复位置，业务取消不可由恢复撤销。子项正文和 delta SHALL 不混入 interactive 主对话公开流。

#### Scenario: 一个 child 失败而另一个仍运行
- **WHEN** A 模型或工具无法完成，B 仍有效
- **THEN** A 保存局部终态，父级可观测或问询已保存事实，B 不因 A 的局部失败自动被终结

#### Scenario: 父级取消先于子结果采用
- **WHEN** child 结果已保存但父级随后先接纳取消
- **THEN** 保留原子结果，取消覆盖父级最终成功；恢复不重新执行已经闭合的子项
