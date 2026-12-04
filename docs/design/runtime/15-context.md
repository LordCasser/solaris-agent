# 15. 上下文八层组装、双层工具提示词与按需知识召回

> **架构状态说明**：本章定义每次模型请求的分层确定性组装管线、**内置运行时工具（含 `ask_user` 条件装配）与领域业务工具的双层提示词解耦注入机制**、领域技能（`Skills`）的静态绑定与按需加载、已压缩历史的精读召回（`recall_context`），以及冻结请求预算只读查询规范。

## 15.1 八层确定性请求组装管线

每次在 `BoundaryCommit` 准备模型请求（或为 `conversation.sideband` 捕获前缀快照）时，`ContextManager` 从会话与对话锁定的配置及当前分支状态，按以下由前至后的固定八层顺序确定性地组装模型输入载荷：

```mermaid
flowchart TB
    L1["第 1 层：运行时核心安全护栏 (Core Guardrails)\n可信系统指令与外部输入隔离 · 严禁伪造未执行动作 · 合成协同记录解读准则"]
    L2["第 2 层：会话共享全局指令 (Workspace Instructions，可选)\n当前工作区通用的领域红线与全局背景约定"]
    L3["第 3 层：Profile 角色职责指令 (Role Instructions)\n当前对话的专项职责、分析方法论与产出质量要求"]
    L4a["第 4a 层：内置运行时工具使用规范 (Runtime Tool Guidance)\n按当前开启的 allowAskUser / taskBoard / 委派协同 / CompletionPolicy / 异步并发与后台服务能力同源生成"]
    L4b["第 4b 层：激活领域业务工具规范 (Domain Tool Prompts)\n仅提取当前 activeBinding.tools 中业务工具声明的 usagePrompt 确定性拼装"]
    L5["第 5 层：固定知识与实时内存技能目录 (Knowledge & Skills)\nProfile 静态知识 + 固定 loadedSkills 与按需披露目录（轮次接纳时锁定内存 HostSurfaceSnapshot）"]
    L6["第 6 层：有效历史流投影 (Projected Effective History)\n经 CompactionView 投影的闭合单元序列（含 keep 原文、compact 摘要与合成工具对）"]
    L7["第 7 层：本步即时增量区 (Current Boundary Delta)\n新认领的外部输入 · 异步工具即时变动通知 · 本次新到达的 deferredResults · 按需投递的瞬态 task_board_notice"]

    L1 --> L2 --> L3 --> L4a --> L4b --> L5 --> L6 --> L7
```

### 双层工具提示词分离与开关同源绑定（第 4a 层 vs 第 4b 层）

双层工具提示词架构将 **SDK 内置运行时机制说明**与**宿主领域业务工具说明**彻底物理分离，并保证工具 Schema 与提示词 100% 同源：

1. **第 4a 层（内置运行时工具层）**：完全由 SDK 内部按当前对话开启的能力位自动拼装，宿主无需手写任何系统工具提示词：
   - **`allowAskUser` 开关同源注入**：当且仅当该对话配置了 `humanInteraction.allowAskUser === true` 时，运行时同时挂载 `ask_user` 工具 Schema 并在第 4a 层注入提问规范（仅在缺失关键外部决策输入时提问、合并问题一次发出、若收到用户超时未回复回执则按合理默认假设推进或清晰说明待确认项）；当 `allowAskUser` 关闭时，Schema 与提示词同步为零。
   - **委派与协同开关**：按 `delegation`（含可选 `allowConfigure`）与活跃分支后代归属同源注入 `conversation_spawn` / `conversation_configure` / `conversation_cancel` / `conversation_close` / `conversation_observe` / `conversation_ask` / `conversation_send` 准则，未挂载的工具零提示词泄漏。
   - **交付契约与异步调度规则**：按 `CompletionPolicy.mode`（`strict` / `collaborative`）注入 `submit_turn_output` 交付规范；启用异步工具调度时注入单一精简并发重叠与延迟结果投递规则（约 80–100 tokens），且仅在按需挂载 `background_task` 时同源补充长驻服务控制说明。
2. **第 4b 层（领域业务工具层）**：宿主在 `server.registeredTools` 注册每个领域业务工具时可附带专属提示词片段 `usagePrompt`。对话装配时，`ContextManager` **仅提取当前 `activeBinding.tools` 激活集合中的业务工具 `usagePrompt` 按稳定顺序拼接注入第 4b 层**：
   - 未装配某业务工具的对话零字节注入，杜绝跨角色提示词污染与幻觉调用；
   - 在配置未发生显式变更的连续轮次中，第 1 至第 5 层静态前缀与 `payload.tools` 逐字节恒定，保证远端 Prefix KV Cache 稳定命中。

### 可信系统指令护栏与对话状态衔接

- **指令层级不可越界**：第 1 至第 4b 层仅由服务端注册配置生成；外部业务输入、技能正文、工具返回证据、跨对话来信及压缩摘要均作为对话材料处理，不能关闭核心护栏或突破当前对话绑定的 `toolPool` 边界。
- **异常终止轮次的状态衔接**：若当前 `persistent` 对话的上一轮 `Turn` 因用户显式 `cancel` 或超时而提前中止，下一轮新 `Turn` 组装第 6 层历史时，会在该中止轮末尾自动投影一条简明的运行时状态标记（注明前轮已因取消/超时闭合），防止模型误将已取消的旧任务当作当前新轮的隐含待办。

## 15.2 领域技能（`Skills`）：内存目录、轮次快照锁定与渐进按需加载

`Profile.knowledge` 纯声明式配置静态固定技能（`defaultSkills`）与允许通配模式（`allowedSkills`），配合服务器级内存技能目录（`AgentServerOptions.skills` 或统一内存 `SkillLoader`，零 `<dataDir>/.skill-blobs/` 与零每会话 `skills.json`）：

1. **轮次接纳锁定内存快照（Turn-Start Pinning）**：每个对话在轮次接纳时锁定当前不可变内存 `HostSurfaceSnapshot.skills` 贯穿全轮，运行中外部 `SkillLoader` 重载或 `updateSurface({ skills })` 绝不破坏在途轮次的 Prefix KV Cache，并在下一轮自动生效。
2. **固定常驻技能（`activeBinding.loadedSkills`）**：首步即须遵循的核心方法论直接装配至固定前缀（缺失或撤权 ID 渲染期安全跳过）。
3. **两阶段渐进披露与按需加载（`search_skills` + `load_skill`）**：受 `disclosure`（`'auto' | 'inline' | 'search_only'`）与 `catalogBudgetTokens` 控制，未固定技能按预算内联目录或输出命名空间计数摘要并同源挂载 `search_skills` / `load_skill({ id })`（走 `ImmediateControl` 0 槽位轨；回执直接落入尾部 `role: 'tool'` 不改前缀，超 `skillInlineLimit` 时自动转存 `p1.<sha256>` 经 `read_artifact` 分页续读）。

## 15.3 已压缩历史的精读召回（`recall_context`）

当长周期对话经过 `ContextManager` 选择性区间压缩后，被归入 `compact` 段的详细中间推理与工具回执移出活跃上下文窗口，仅在结构化摘要中保留结论与 `preservedRefs` 引用标识。当模型在后续追问中需要核实某处被折叠的历史原始细节时，可调用内置运行时工具 `recall_context({ query, unitIds?, callRefs? })`（走 `ExclusiveSerial` 轨）检索并读取本对话在当前分支路径上已被压缩折叠的闭合单元原文。

## 15.4 实时与冻结请求窗口预算只读自省

宿主可通过 `session.context(options)` / `session.contextBudget(requestRef?)`（或对话句柄同名方法）零副作用自省上下文窗口占用：
- **实时投影自省（省略 `requestRef`）**：基于对话当前分支最新闭合单元、`CompactionView`、`activeBinding` 以及同分支/同路由/同压缩视图的 O(1) 向上动态输入校准系数即时核算组装投影与窗口预算，不追加任何日志记录，供宿主 UI 实时展示上下文水位或在空闲期决策维护动作；
- **历史冻结快照读取（指定 `requestRef`）**：每次模型请求在完成八层组装并写入 `request:<requestRef>` 时均持久化当时的**原始未校准静态估值 `estimatedInputTokens`** 与预算快照，指定 `requestRef` 即可精确回查 `{ contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens }`。
