# `core/conversation/delegation/` — 受监督的父子对话委派与同树通信

`delegation/` 实现同一会话内的受监督父子对话创建、观察与无采样挂起等待、级联取消、跨对话无工具快照问答（`ask`）与安全边界线索投递（`send`），以及有向等待图防死锁检查。

## 架构位置与职责边界

本子包位于 [conversation/](../README.md) 内部，连接 [core/tool/](../../tool/README.md) 的协调工具路由与根 `Session._append` 提交入口：

- **支持多类委派树根**：在 `interactive` 通道中，主对话（`conversation:main`）作为第 0 代根；在声明了 `delegation` 的 `workflow` 与 `loop` 通道中，每条阶段调查对话（`conversation:investigation:...`）各自作为一棵委派树的第 0 代根。
- **调用期资格继承与收尾门**：从 `workflow` 调查创建的子孙对话继承同一个 `Qualification` 守卫；任何父对话在提交最终完成结果前（`ready_to_finish`），必须先消费完自身收件箱中的可读消息，并等待其名下创建的全部子对话进入终态收尾。

主轮打断只取消父级当前采样。`child.py` 每轮读取已纳入输入的最早期限，`wait_graph.py` 与 `observe.py` 在认领唤醒后按收紧的父期限重新等待。主轮完成仍等子调查收尾。

## 核心能力

1. **原子创建与出生工具集冻结（`child.py`）**：
   - `conversation_create` 在父 `Turn` 内按稳定 `key` 幂等定位子对话：相同 `key` 且参数一致时直接返回已有回执，参数冲突报 `delegation-key-conflict`。
   - 依次校验 `target` 合法性（`delegation-target-not-allowed`）、下一代代数上限 `maxGeneration`（`delegation-generation-limit`）与当前会话活跃子对话数上限 `maxChildren`（`delegation-capacity`）。
   - 计算并冻结子对话出生工具集 `birthTools`（通道上限 ∩ 目标配置工具 ∩ 输入冻结 `selection` ∩ 创建时逐工具 `execute` 权限检查），在同一批次中原子提交子对话记录、系统前缀消息、初始材料消息与父工具回执，随后在后台 `asyncio` 任务中启动子对话循环。
2. **显式观察、无采样挂起等待与有向图防死锁（`observe.py`、`wait_graph.py`）**：
   - `conversation_observe({conversationIds?, wait?})` 查询同一有效归属树内目标对话的状态与已提交 `end` 候选摘要。
   - 当 `wait: true` 时，`wait_graph.py` 合并“活动父对话到未终结子对话的隐式收尾边（`Parent → Child`）”与“在途挂起 `observe` 的显式等待边（`Waiter → Target`）”，执行环路检测：若候选等待边会形成环路（如自等待、子等祖先或兄弟互等），立即返回 `wait-deadlock` 工具错误。
   - 无环时持久化挂起等待记录并通过事件通知无采样等待，当任一目标终结（返回 `completed`）或调用方自身收到新内部消息（返回 `message`）时立即唤醒。
3. **局部与级联取消（`cancel_child.py`）**：
   - `conversation_cancel({conversationId})` 仅允许父对话取消其直接创建的子对话，在同一批次中将目标及其全部未完结后代子树标记为 `cancelled`、闭合未配对工具调用并将未消费收件箱标为 `discarded`。
4. **同树 `ask` 快照问答与 `send` 安全边界投递（`message.py`）**：
   - `ask`：固定目标对话最近一次已闭合步边界的历史快照与材料来源闭包，复核双方读取权与发送方模型配额后，按所选完整 key 的同一 provider 与目录项发起一次 `purpose: "ask"` 的无工具辅助采样；回答直接作为发送方工具回执返回并冻结目标材料来源闭包，不修改目标对话历史。
   - `send` 将已接触材料的 `sources` 和原生产者 `producers` 随收件持久化。可选 `artifactRef` 必须是发送方在同一输入树上已产生或已消费的 `p1.`。校验归属后才问询宿主。接纳时 `inbox:<callRef>` 与回执同批提交，消费时标记和内部消息同批提交。两个边界均复核具体资源读权。多跳保留最初生产者，旧收件沿用原有 `sources`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，汇总导出协调工具与状态管理接口 |
| [state.py](state.py) | 定义委派树对话索引（`conversations`）、挂起等待定位与子对话/收件箱状态读取函数 |
| [specs.py](specs.py) | 定义 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 四个系统协调工具的 JSON Schema、参数校验与代数可见性规则 |
| [tools.py](tools.py) | 协调工具派发总入口：衔接参数校验、当前授权、活跃调用跟踪并将调用分派至创建、观察、取消或通信实现 |
| [child.py](child.py) | 实现 `create` 原子创建、`Child` 对话运行循环（含阻塞压缩、遗漏 `end` 纠正与工具批次执行）、`resume_parked` 与 `join_tasks` 并发关闭。子对话的工具执行独立于主输入的可信提交者归属 |
| [observe.py](observe.py) | 实现 `observe` 状态快照查询、`wait: true` 无采样挂起等待与进程重启后的等待恢复 |
| [wait_graph.py](wait_graph.py) | 实现有向等待图构建、环路检测（`would_cycle`）与父级完成门 `ready_to_finish` |
| [cancel_child.py](cancel_child.py) | 实现 `cancel_child` 直接子对话校验与整棵后代子树的级联取消收尾 |
| [lineage.py](lineage.py) | 在固定分支快照内核对原输入树、配对调用、收件和消费消息。按读页声明前的显式交接定位最初生产者，保留其对话身份与冻结来源。 |
| [message.py](message.py) | 实现 `conversation_message` 的 `ask`（闭合快照无工具采样）与 `send`（来源闭包核算、含已披露技能目录助手回复的 `catalogSkills` 闭包、成功 `read_artifact` 页按 `producerCallRef` 严格定位生产者、收件箱写入与安全边界消费）。合成 `recall` 回执的闭包包含全部候选：工具候选贡献该调用冻结的来源，助手候选贡献产生它的请求来源；中转前逐条复核当前读权，回执自己的来源列表不能代替这个闭包 |
| [receipts.py](receipts.py) | 构造四个协调工具的标准成功与错误回执载荷及结构化 `details`。成功回执在调用带有 `callRef` 时走 `receipt_projection`：展示文本超限则同批发布 `continuation` 与 `p1.` 标记；没有调用身份时仍用旧的 `artifactRef` 截断提示 |
