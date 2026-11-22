# `core/conversation/delegation/` — 受监督的父子对话委派与同树通信

`delegation/` 实现同一会话内的受监督父子对话创建、观察与无采样挂起等待、级联取消、跨对话无工具快照问答（`ask`）与安全边界线索投递（`send`），以及有向等待图防死锁检查。

## 架构位置与职责边界

本子模块位于 [conversation/](../README.md) 内部，通过 [`DelegationPort`](state.ts) 结构化端口与会话提交边界交互，并由 [core/tool/batch.ts](../../tool/batch.ts) 在识别到四个系统保留协调工具名时转交执行：

- **同会话、同输入树监督**：子对话（`Child`）与父对话共享同一个 `Session` 的 `Journal`、同一条根外部输入的截止时间收紧链与共享调用配额（`maxModelCalls`/`maxToolCalls`），拥有各自独立的 `conversationId`、`turnId`、消息命名空间（`message:<conversationId>:<index>`）与出生锁定的工具集合（`birthTools`）。
- **收尾不变式**：任何父对话在提交最终完成结果前（`readyToFinish`），必须先消费完自身收件箱中的可读消息，并等待其名下创建的全部直接与间接子对话进入终态收尾。

## 核心能力

1. **原子创建与出生工具集冻结（`child.ts`）**：
   - `conversation_create({key, target, material?})` 在父 `Turn` 内按稳定 `key` 幂等定位子对话：相同 `key` 且参数一致时直接返回已有子对话回执；参数不同则报 `delegation-key-conflict`。
   - 依次校验 `target` 是否在 `delegation.targets` 中（否则报 `delegation-target-not-allowed`）、下一代代数是否超过 `maxGeneration`（否则报 `delegation-generation-limit`）、当前会话运行中子对话数是否达到 `maxChildren`（否则报 `delegation-capacity`）。
   - 计算子对话出生工具集 `birthTools`（通道上限 ∩ 目标配置工具 ∩ 输入冻结 `selection` ∩ 当前主体执行权），在同一批次中原子提交子对话记录、系统前缀消息、初始材料消息与父工具回执，随后异步启动子对话的“模型请求 ⇄ 工具批次”循环。
2. **显式观察、无采样挂起等待与有向图防死锁（`observe.ts`、`waitGraph.ts`）**：
   - 主轮认领纠正输入时，更早的父期限会唤醒委派等待。子对话的 caller 在下一次等待时读取当前根期限。
   - `conversation_observe({conversationIds?, wait?})` 支持查看同一有效归属树内目标对话的状态与已提交 `end` 结果摘要。
   - 当 `wait: true` 时，首先在 `waitGraph.ts` 中合并“活动父对话到未终结子对话的隐式收尾边（`Parent → Child`）”与“在途挂起等待的显式边（`Waiter → Target`）”，执行深度优先环路检测：若候选等待边会形成环路（如自等待、子等祖先或兄弟互等），立即返回 `wait-deadlock` 工具错误。
   - 无环时将当前工具调用持久化标记为挂起等待并释放执行槽；当任一目标终结（返回 `completed`）或调用方自身收到新内部消息（返回 `message`）时立即唤醒。
3. **局部与级联取消（`cancel.ts`）**：
   - `conversation_cancel({conversationId})` 仅允许父对话取消其直接创建的子对话，在同一提交批次中将目标及其未完结后代整棵子树标记为 `cancelled`，补齐未配对工具的停止回执并唤醒相关等待者。
4. **同树 `ask` 快照问答与 `send` 安全边界投递（`message.ts`）**：
   - `ask`：捕获目标对话最近一次已闭合步边界的历史快照与材料来源闭包，按发问输入为目标选择器冻结的模型 key 核验绑定和当前执行权，检查发送方模型额度与含技能正文的出向输入预算，使用绑定 Provider 的凭证发起一次 `purpose: "ask"` 的无工具辅助采样；回答直接作为发送方工具回执返回，不污染目标对话历史。
   - `send`：核算发送方已接触材料的来源闭包（`sources`）并校验接收方对该来源集合的当前 `read` 权限。成功的合成 `recall` 回执把全部候选（含未引用项）的来源并入该闭包，并在冻结前按当前读取权复核；通过后将消息（`inbox:<callRef>`）与发送方 `accepted` 回执同批落盘并唤醒目标的 `observe(wait=true)`；目标对话在完成当前工具批次后的安全边界调用 `consume` 批量消费并入上下文。

每条新 `send` 将发送方接触的原调用按 `callRef` 去重保存到 `producers`，消费时随内部消息原子保存。接纳、消费与最终完成会重新询问这些调用的具体 `prepared` 资源。旧收件沿用原 `sources`。`send` 可指定一个 `artifactRef`，发送方可交接本输入本路径的成功产出或自己已消费的交接。多跳交接保留最初生产者的对话、调用及展示字节标识。新输入中显式转交前一输入的引用返回 `artifact-not-found`；普通 `send` 的谱系若依赖前一输入，接纳前返回 `conversation-forbidden`，诊断为 `material-read`。两种情况均在宿主执行问询前配对失败。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [index.ts](index.ts) | 子模块统一导出入口，汇总导出状态、工具、观察、消息、取消与等待图接口 |
| [state.ts](state.ts) | 定义 `DelegationPort`、`MainAdapter`、`ChildRecord`、`InboxRecord` 等核心数据结构，以及子对话与收件箱记录的重放解析函数 |
| [specs.ts](specs.ts) | 定义 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 四个系统协调工具的 JSON Schema、参数解析与代数可见性规则 |
| [tools.ts](tools.ts) | 协调工具派发总入口：衔接参数校验、当前授权、活跃调用跟踪（`trackTool`）并将调用路由至创建、观察、取消或通信实现 |
| [child.ts](child.ts) | 实现 `createChild` 原子创建、`Child` 对话运行循环（含冻结模型绑定派发、出向预算、阻塞压缩、遗漏 `end` 纠正与工具批次执行）、`readyToFinish` 完成门与恢复续行。子对话只有在自己的已采用答案上才补系统 `recall`，不借父对话的采用范围，也不继承父 turn 的延迟候选 |
| [observe.ts](observe.ts) | 实现 `observeConversations` 状态快照查询、`wait: true` 无采样挂起等待与进程重启后的等待恢复 |
| [waitGraph.ts](waitGraph.ts) | 实现内存等待通知器与有向等待图环路检测（`wouldCycle`），涵盖隐式父子收尾边与显式 `observe` 等待边 |
| [cancel.ts](cancel.ts) | 实现 `cancelChild` 直接子对话校验与整棵后代子树的级联取消收尾 |
| [message.ts](message.ts) | 实现 `conversation_message` 的 `ask`（闭合快照无工具采样）与 `send`（来源闭包核算、含已披露技能目录助手回复的 `catalogSkills` 闭包、收件箱写入与安全边界 `consume`） |
| [receipts.ts](receipts.ts) | 构造四个协调工具的标准成功与错误回执载荷及结构化 `details`；恢复挂起等待的 `completeCall` 同样注入调用身份，超长成功回执发布两行 `p1.` 续读标记并写入 `continuation`。崩溃后尚未配对的调用也在这里收口：结果未知时，已声明的系统目录搜索和系统技能调用可以沿用该调用自己已经提交的证据补一次配对；停止、取消和到期保持原收束码。没有系统身份的同名旧工具不走这条补配 |
