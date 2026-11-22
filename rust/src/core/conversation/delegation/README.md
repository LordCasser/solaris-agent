# `core/conversation/delegation/` — 受监督的父子对话委派与同树通信

`delegation/` 实现同一会话内的受监督父子对话创建、观察与无采样挂起等待、级联取消、跨对话无工具快照问答（`ask`）与安全边界线索投递（`send`），以及有向等待图防死锁检查。

## 架构位置与职责边界

本子模块的父模块声明位于 [../delegation.rs](../delegation.rs)。本模块位于 [conversation/](../README.md) 内部，连接 [core/tool/](../../tool/README.md) 的协调工具路由与 [session/](../../../session/README.md) 的提交边界：

- **支持多类委派树根**：在 `interactive` 通道中，主对话（`conversation:main`）作为第 0 代根；在声明了 `delegation` 的 `workflow` 与 `loop` 通道中，每条阶段调查对话（`conversation:investigation:...`）各自作为一棵委派树的第 0 代根。
- **调用期资格继承与收尾门**：从 `workflow` 调查创建的子孙对话继承同一个 `Arc<dyn Qualification>` 守卫；任何父对话在提交最终完成结果前（`ready_to_finish`），必须先消费完自身收件箱中的可读消息，并等待其名下创建的全部子对话进入终态收尾。

## 核心能力

1. **原子创建与出生工具集冻结（`child.rs`）**：
   - `conversation_create` 在父 `Turn` 内按稳定 `key` 幂等定位子对话：相同 `key` 且参数一致时直接返回已有回执，参数冲突报 `delegation-key-conflict`。
   - 依次校验 `target` 合法性（`delegation-target-not-allowed`）、下一代代数上限 `max_generation`（`delegation-generation-limit`）与当前会话活跃子对话数上限 `max_children`（`delegation-capacity`）。
   - 计算并冻结子对话出生工具集 `birthTools`（通道上限 ∩ 目标配置工具 ∩ 输入冻结 `selection` ∩ 当前主体执行权），在同一批次中原子提交子对话记录、系统前缀消息、初始材料消息与父工具回执，随后在后台 Tokio 任务中启动子对话循环。
2. **显式观察、无采样挂起等待与有向图防死锁（`observe.rs`、`wait_graph.rs`）**：
   - `conversation_observe({conversationIds?, wait?})` 查询同一有效归属树内目标对话的状态与已提交 `end` 候选摘要。
   - 当 `wait: true` 时，`wait_graph.rs` 合并“活动父对话到未终结子对话的隐式收尾边（`Parent → Child`）”与“在途挂起 `observe` 的显式等待边（`Waiter → Target`）”，执行环路检测：若候选等待边会形成环路（如自等待、子等祖先或兄弟互等），立即返回 `wait-deadlock` 工具错误。
   - 无环时持久化挂起等待记录并通过 `tokio::sync::watch` 通道无采样等待，当任一目标终结（返回 `completed`）或调用方自身收到新内部消息（返回 `message`）时立即唤醒。
3. **同树 `ask` 快照问答与 `send` 安全边界投递（`message.rs`）**：
   - `ask` 固定目标对话最近一次已闭合步边界的历史快照与材料来源闭包，使用输入选中的 Provider 与目录项发起 `purpose: "ask"` 的无工具辅助采样，并计入发送方模型配额。回答直接作为发送方工具回执返回并冻结目标材料来源闭包。
   - `ask` 按实际出向消息估算输入，技能正文取自会话快照，只附在出向消息中。输入估值与模型原窗口、输出预留及 headroom 一起冻结。登记 attempt 前复核目标历史和请求来源的当前读取权及执行资格、停止和期限。超限直接返回 `context-budget`，跳过压缩和模型派发。
   - `send`：核算发送方已接触材料的来源闭包（`sources`）并校验接收方对该来源集合的当前 `read` 权限，通过后将消息（`inbox:<callRef>`）与发送方 `accepted` 回执同批落盘并唤醒 `observe` 等待者；目标对话在每轮采样前的安全边界（`before_round`）批量消费并入上下文。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../delegation.rs](../delegation.rs) | 父模块声明与内部接口重导出 |
| [state.rs](state.rs) | 定义委派树对话索引（`conversations`）、挂起等待定位（`suspended_wait`）与子对话/收件箱状态读取函数 |
| [specs.rs](specs.rs) | 定义 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 四个系统协调工具的 JSON Schema、参数校验与代数可见性规则 |
| [tools.rs](tools.rs) | 协调工具派发总入口：衔接参数解析、当前授权、活跃调用跟踪并将调用分派至创建、观察、取消或通信实现 |
| [child.rs](child.rs) | 实现 `create_child`、`cancel_child`、子对话运行循环（含阻塞压缩、遗漏 `end` 纠正与工具批次执行）、`ready_to_finish` 完成门与 `join_tasks` 并发关闭。子对话使用完整 key 对应的 Provider，续发已冻结的替换请求时先校验原绑定；仅在自身已采用压缩块的后续回答补系统 `recall`（不借父对话范围），仅按自身目标配置的 `deferred_tools` 与 `birthTools` 交集隐藏延迟工具、注入系统 `search_tools`、按自身已提交候选试放准入延迟工具并冻结私有 `discoverableTools`/`admittedTools`，派发批次前按 `deferred_dispatch_face` 锁定当次冻结回答的派发表并绑定到 `Batch`。 |
| [observe.rs](observe.rs) | 实现 `observe_conversations` 状态快照查询、`wait: true` 无采样挂起等待与进程重启后的等待恢复 |
| [wait_graph.rs](wait_graph.rs) | 实现基于已提交事实的有向等待图构建（含大参数 `argumentsRef` 还原）与环路检测算法 |
| [message.rs](message.rs) | 实现 `conversation_message` 的 `ask`（闭合快照无工具采样）与 `send`（来源闭包核算、收件箱写入与安全边界 `consume_qualified`）；成功 `read_artifact` 页复用 `session::history::resolve_succeeded_page_producer` 统一生产者定位，成功合成 `recall` 回执按 `recallRequestRef` 展开全部候选（含未引用项）并在中转前逐条复核当前读取权，任一候选撤权即拒发 `conversation-forbidden` 零投递 |
| [receipts.rs](receipts.rs) | 构造四个协调工具的标准成功与错误回执载荷及结构化 `details`；超限成功回执（含恢复后的 `conversation_observe`）通过 `ContinuationProducer` 同批发布两行 `p1.` 标记与 `continuation` |
