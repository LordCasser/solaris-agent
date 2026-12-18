# 15. 上下文八层组装、四段工具序与按需知识召回

> **架构状态说明**：本章定义 `v2.0.0`（Schema v8）每次模型请求的**八层确定性组装管线**、**四段确定性出站 `tools[]` 排序（含 Segment 2 八个内置协作工具）**、内置运行时工具与领域业务工具的**第 4a/4b 层双层提示词同源装配**（含压缩历史可见时的 Layer 4a `<recall_context>` 指引）、实时内存技能目录（`SkillLoader` / Turn-Start Pinning）与两阶段渐进披露、压缩锚点投影期 `<unit_spine>` 索引与**纯本地零 LLM 三模式确定性历史召回（`recall_context`）**，以及协议感知实时/冻结窗口预算自省。

## 15.1 八层确定性请求组装管线与四段工具排序

每次在 `BoundaryCommit` 准备模型请求（或为 `conversation.sideband` 捕获前缀快照）时，`ContextManager` 按以下由前至后的固定八层顺序确定性地组装模型输入载荷：

```mermaid
flowchart TB
    L1["第 1 层：运行时核心安全护栏 (Core Guardrails)\n可信系统指令与外部输入隔离 · 严禁伪造未执行动作 · 原生 role:event 解读准则"]
    L2["第 2 层：会话共享全局指令 (Workspace Instructions，可选)\n当前工作区通用的领域红线与全局背景约定"]
    L3["第 3 层：Profile 角色职责指令 (Role Instructions)\n当前对话的专项职责、分析方法论与产出质量要求"]
    L4a["第 4a 层：内置运行时工具使用规范 (Runtime Tool Guidance)\n按 allowAskUser / taskBoard / 8大协作工具能力位 / CompletionPolicy / 异步调度 / 发现与召回开关严格同源生成"]
    L4b["第 4b 层：激活领域业务工具规范 (Domain Tool Prompts)\n仅提取当前已激活或已准入领域工具声明的非空 usagePrompt 按确定顺序拼装"]
    L5["第 5 层：固定知识与实时内存技能目录 (Knowledge & Skills)\nProfile 静态知识 + 固定 loadedSkills + 两阶段渐进披露目录（轮次接纳时锁定内存 HostSurfaceSnapshot）"]
    L6["第 6 层：有效历史流投影 (Projected Effective History)\n经 CompactionView 投影的闭合单元序列（瞬态 compacted_context_anchor + keep 原文 + EventUnit + ToolStepUnit）"]
    L7["第 7 层：本步即时增量区 (Current Boundary Delta)\n新认领外部输入 · 持久化 tool_scheduling_results / delegation_settled 等原生事件 · 尾部瞬态 task_board_notice / tool_changes_notice"]

    L1 --> L2 --> L3 --> L4a --> L4b --> L5 --> L6 --> L7
```

### 四段确定性出站 `tools[]` 排序（跨重启、跨语言逐项一致）

出站请求 `tools` 数组严格按四段排列，最大限度稳定 Prefix KV Cache：
1. **Segment 1 — 非延迟静态核心工具**：按 `Profile.tools` 声明序；
2. **Segment 2 — 内置系统工具（固定常量序）**：其中跨对话协作段固定为全部 **8 个正交内置工具**顺序：
   `conversation_spawn → conversation_configure → conversation_cancel → conversation_terminate → conversation_observe → conversation_ask → conversation_delegate → conversation_send`；
3. **Segment 3 — `eager` 动态组工具**：按 `(group, name)` ASCII 码点升序；
4. **Segment 4 — 已准入延迟工具（`delivery: 'deferred'`）**：严格按当前分支成功 `search_tools` 的 `Journal` 物理 `commitSeq` 顺序纯推导追加至末尾，已准入工具永不插入前段破坏缓存前缀。

### 双层工具提示词分离与开关同源绑定（第 4a 层 vs 第 4b 层）

1. **第 4a 层（内置运行时工具层）**：完全由 SDK 按当前对话开启的能力位与活跃分支拓扑自动拼装，未挂载工具零提示词泄漏：
   - **`allowAskUser` 开关**：仅当 `allowAskUser === true` 时同源挂载 `ask_user` Schema 与提问指引；
   - **三档单调粘性协作指引**：`canSpawn` 挂载完整派生+管理+通信指引；`!canSpawn && canManageChildren` 挂载管理+通信指引（不提 `conversation_spawn`）；`!canManageChildren && canComm` 挂载纯通信指引（不提 `spawn`/`configure`/`cancel`/`terminate`）；清晰区分 `conversation_delegate`（结果型专属轮委派，进入 `CompletionGate`）与 `conversation_send`（fire-and-forget 异步信箱）；`conversation_configure` 指引仅当 `canConfigure === true`（`delegation.allowConfigure === true`）时追加；管理工具统一引用 `conversation_terminate`；
   - **交付契约与异步调度**：按 `CompletionPolicy.mode`（`strict` / `collaborative`）注入 `submit_turn_output` 规范；仅按需挂载 `background_task` 时补充后台服务控制说明。
2. **第 4b 层（领域业务工具层）**：仅提取当前已激活或已准入领域工具的非空 `usagePrompt` 确定性拼装；未选中或尚未经 `search_tools` 准入的延迟工具零字节注入。

### 可信系统指令护栏与 Layer 7 尾部通知

- 第 1 至第 4b 层仅由服务端注册配置生成；外部输入、技能正文、工具回执、压缩摘要与原生 `role: "event"` 均不可覆盖核心护栏或突破 `toolPool` 边界。
- 动态工具池变更（`tool_changes_notice`）与黑板陈旧提醒（`task_board_notice`，统一 XML 标签 `<task_board_notice reason="stale" ...>`）作为瞬态 Layer 7 `role: "event"` 置于消息尾部，经共享 L2 `llm/projection` 剥离并折回尾部 `user` 消息，绝不修改第 1–5 层静态前缀导致 Prefix KV Cache 击穿。

## 15.2 领域技能（`Skills`）：内存目录、轮次锁定与渐进按需加载

`Profile.knowledge` 纯声明式配置 `defaultSkills` 与 `allowedSkills`（支持 `SKILL_ID` / `SKILL_PATTERN` 语法校验，零磁盘路径字段，不要求技能在装配当下必须已落盘），配合服务器级内存目录（`AgentServerOptions.skills` 或零依赖 `SkillLoader`，零 `.skill-blobs/` 与零每会话 `skills.json`）：

1. **Turn-Start Pinning**：每个对话在轮次接纳时锁定当前不可变内存 `HostSurfaceSnapshot.skills` 贯穿全轮，运行中外部 `SkillLoader` 重载或 `updateSurface({ skills })` 绝不破坏在途轮次的前缀缓存，并于下一轮自动生效（变更同时推送 `skills_changed` 事件）。
2. **固定常驻技能（`activeBinding.loadedSkills`）**：首步即须遵循的核心方法论装配至固定前缀（当前快照缺失或撤权 ID 渲染期安全跳过）。
3. **两阶段渐进披露与保缓存按需加载（`search_skills` + `load_skill`）**：受 `disclosure`（`'auto' | 'inline' | 'search_only'`）与 `catalogBudgetTokens`（默认 `2048`）控制；未固定技能按预算内联目录或输出命名空间计数摘要，模型经 `load_skill({ id })`（`ImmediateControl` 0 槽位轨）加载正文直接落入尾部 `role: 'tool'` 不改前缀，超出动态内联上限（`>= 32 KiB`）自动转存 `p1.<sha256>` 经 `read_artifact` 分页续读。

## 15.3 已压缩历史的纯本地零 LLM 确定性召回（`recall_context`）

`recall_context`（`v2.0.0` 彻底移除 `question` 参数、`Profile.context.recall.synthesis` 及内部 LLM 合成路径，定位为 100% 纯本地、零模型调用、终态直出绕过二次 `p1.` 截断的分页原语）采用平铺 Provider 兼容参数表 `{ query, cursor, startUnitId, endUnitId, detail, messageIndex, callId, offset, limit }`，提供严格互斥的三种模式：
1. **Search 模式（`{ query, cursor?, limit? }`）**：基于纯 Unicode 码点零正则分词器（含标识符切分与 CJK 2-gram/1-gram）、消息/调用级自回声防卫（跳过 `recall_context`/`read_artifact`）、纯 64 位整数确定性 BM25F（`user(30) > sig(22) > assistant(18) > tool(10)` + 新近加成 `1000..1150`）与 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>` 快照水位游标，在并发后台压缩下锁定语料边界并支持无漂移分页；
2. **Range 模式（`{ startUnitId, endUnitId?, detail?, limit? }`）**：按闭合单元或 `c_<N>` 摘要 ID 精确回读（`keep`/活尾部返回轻量 `in_active_context` 桩），支持原生 `role: "event"`（透传 `event`）、完整工具元数据（`toolCalls[]` 含 `argumentsBytes`）及四级单超大单元熔断梯；
3. **MessageSlice 模式（`{ messageIndex, callId?, offset?, limit? }`）**：在统一原始 UTF-8 字节坐标系下对消息正文、`call.continuation` 截断回执或权威入参（`rawArguments`/`argumentsArtifactRef`）按字节切片续读。

所有返回页严格满足批次感知预算 `serializedInnerJsonBytes <= effectiveRecallBudget`（受 `Profile.context.recall.maxPageBytes`、模型剩余输入窗口与并发批次均分帽共同约束），并在存在已压缩历史时于 Layer 4a 稳定前缀中同源注入 `<recall_context>` 使用指引，配合压缩锚点 `<compacted_context>` 投影期比例受限 `<unit_spine>`（`Profile.context.recall.spineMaxBytes`）形成「目录定位 → 检索/区间回读 → 字节精读」闭环。

## 15.4 协议感知实时与冻结窗口预算自省

宿主可通过 `session.context(options)` / `session.contextBudget(requestRef?)`（或对话句柄同名方法）零副作用自省上下文窗口占用：
- **实时投影自省（省略 `requestRef`）**：基于目标分支最新闭合单元、`CompactionView`、`activeBinding`（若已失效经 `bindingFallback` 内存等效解析）、L2 协议感知 `llm/estimate` 以及 L4 O(1) 同路由向上动态输入校准系数即时核算，零日志写入；
- **历史冻结快照读取（指定 `requestRef`）**：精确回查 `request:<requestRef>` 持久化保存的原始未校准静态估值 `estimatedInputTokens` 与 `{ contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens }`。
