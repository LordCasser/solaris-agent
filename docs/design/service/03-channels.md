# 3. Profile 角色契约、轮次交付策略与宿主层业务编排

> **架构演进说明**：本章定义 `v0.20.0`（Schema v7，`session-configuration@0.10.0`）的声明式角色画像 **`Profile`** 与全模式轮次交付策略 **`CompletionPolicy`**（取代早期 `generation` / `workflow` / `interactive` / `loop` 四类固化通道）。多阶段流程、外部事件循环与业务权限判定全部上移至宿主编排层自由组合。

## 3.1 取消四类固化通道的架构动因

早期版本将对话调度限制在 `generation`、`workflow`、`interactive`、`loop` 四种预设通道中，导致三类摩擦：① 阶段外校验丢弃子对话上下文与远端 Prefix KV Cache；② 硬编码固定间隔 `loop` 无法对齐业务日历与事件流；③ 跨通道能力互斥割裂。剥离四类固化通道后，所有对话统一由 `Profile` 声明能力契约，多轮待命复用、结构化契约与 `onBeforeSettle`、统一 HITL、异步工具并发与旁路采样可在任意对话正交组合。

## 3.2 `Profile`：声明式角色与能力契约（`v0.20.0` 完整结构）

`Profile` 是在 `AgentServer` 装配期注册并支持 `updateSurface` 热更新的角色模板（核心结构字段纳入 `implementationHash` v7，软运行参数如 `delegation.allowConfigure`、`limits.modelRetry`、`context.compaction.{maxOutputTokens, effort}` 纳入规范表面描述符但排除 `implementationHash` v7 以免误触漂移）：

```ts
export interface ProfileDefinition<TOutput = unknown> {
  readonly id: string;
  /** 角色核心职责与研判准则（注入上下文第 3 层），支持可选命名预设 instructionPresets */
  readonly instructions: string;
  readonly instructionPresets?: Readonly<Record<string, string>>;
  /** 模型目录绑定与推理强度范围 */
  readonly models: {
    readonly default: string;             // '<providerId>/<modelId>'
    readonly allowed?: readonly string[];
    /** 仅当配置了兼容 defaultEffort 时出生携带；无配置默认时即使 1 档模型亦出生省略 effort */
    readonly defaultEffort?: ReasoningEffort;
    readonly maxOutputTokens?: number;
  };
  /** 静态核心领域工具白名单（仅引用 'default' 组核心工具）及可选延迟工具列表 */
  readonly tools?: readonly string[];
  readonly deferredTools?: readonly string[];
  /** 中性工具池边界策略（缺省 { mode: 'locked' }；dynamic 允许随 HostSurface 动态刷新） */
  readonly toolPool?: {
    readonly mode?: 'locked' | 'dynamic';
    readonly groups?: readonly string[];  // 支持单星号前缀通配模式，如 'mcp:*'
    readonly dynamicDelivery?: 'deferred' | 'eager';
    readonly discovery?: 'auto' | 'always';
  };
  /** 对接统一 InteractionChannel 的人机交互配置（详见第 20 章） */
  readonly humanInteraction?: {
    /** 是否允许该对话主动向用户发起询问（也是运行期 Directive 可设上限）；同源控制 ask_user 与第 4a 层提示词 */
    readonly allowAskUser?: boolean;
    readonly askTimeoutMs?: number;
    readonly onAskTimeout?: 'return_timeout_notice' | 'fail_tool';
    readonly approvalTimeoutMs?: number;
    readonly onApprovalTimeout?: 'deny_and_fail';
  };
  /** 纯声明式知识与技能权限选择器（零磁盘路径字段；技能驻留内存 HostSurface.skills / SkillLoader） */
  readonly knowledge?: {
    readonly staticText?: string;
    readonly defaultSkills?: readonly string[];   // 校验 SKILL_ID 语法，不要求装配当下已存在于磁盘
    readonly allowedSkills?: readonly string[];   // 校验 SKILL_PATTERN 语法
    readonly disclosure?: 'auto' | 'inline' | 'search_only'; // 默认 'auto'
    readonly catalogBudgetTokens?: number | null; // 默认 2048
  };
  /** 轮次交付契约与全模式结算裁决策略（缺省 { mode: 'open' }） */
  readonly completion?: CompletionPolicy<TOutput>;
  /** 可选结构化任务黑板配置 */
  readonly taskBoard?: {
    readonly enabled?: boolean;
    readonly visibility?: 'self' | 'ancestors' | 'tree';
    readonly requireCleanOnSettle?: boolean;
  };
  /** 子对话委派、管理权限与开放子槽位配置 */
  readonly delegation?: {
    readonly allowedProfiles: readonly string[];
    readonly maxDepth: number;            // 允许的最大委派树层级深度
    /** 父对话可同时占用的未关闭直接子对话（idle|active|paused）+ 在途派生预留名额上限 */
    readonly maxOpenChildren: number;
    readonly defaultRetention?: 'persistent' | 'ephemeral';
    readonly allowCommunication?: boolean;
    /** 是否按单调粘性向该对话挂载第 7/8 内置工具之一 conversation_configure（默认 false） */
    readonly allowConfigure?: boolean;
    /** 子对话派生时声明式技能继承策略（默认 'none'；'intersect' 取父固定技能与子允许集交集） */
    readonly inheritSkills?: 'none' | 'intersect';
  };
  /** 异步工具并发重叠与互斥配置（详见第 18/19 章） */
  readonly toolScheduling?: {
    readonly maxConcurrentTools?: number; // 并发执行池槽位数 N，缺省 1
    readonly serialTools?: readonly string[]; // 仅引用 'default' 组核心工具
  };
  /** 上下文窗口预算、工具输出自适应兜底与显式启用的压缩配置（详见第 8 章） */
  readonly context?: {
    readonly headroomTokens?: number;
    readonly toolOutputContextRatio?: number; // 默认 0.10（按模型上下文 10% 自适应兜底）
    readonly maxToolOutputBytes?: number;     // 默认上限 256 KiB
    /** 省略 compaction 时三语言统一禁用全部自动压缩（仅允许显式 conv.compact()） */
    readonly compaction?: {
      readonly prompt?: string;
      readonly backgroundTriggerRatio?: number; // 默认 0.75
      readonly blockingLimitRatio?: number;     // 默认 0.95（强制 0 < bg < blocking < 1）
      readonly model?: string;
      readonly toolsMode?: 'inherit' | 'disabled';
      readonly maxOutputTokens?: number;        // 省略时取 min(32768, model.maxOutputTokens, max(1024, floor(W/4)))
      readonly effort?: ReasoningEffort;        // 省略时不发 effort（绝不盲目继承主对话 effort）
    };
  };
  /** 单轮自治软配额、单步看门狗、步内 modelRetry 与可选会话确认下界水位（详见第 11 章） */
  readonly limits?: TurnAndWatchdogLimits;
}
```

### 中性工具池边界（`toolPool`）与动态调整（`activeBinding`）

- **工具池单调不扩张**：对话持久化 `toolPool`（`'locked'` 固定静态工具集，或 `'dynamic'` 随 `HostSurface` 实时刷新工具组）。委派派生时子对话 `toolPool` 严格基于父对话池边界单调求交收敛（`locked` 父不可派生 `dynamic` 子），`reparent` 永不扩张工具池。
- **实时模型默认观测与回落基线**：宿主可随时通过 O(1) 的 `server.modelDefaults()` 读取每个 Profile 的 `{ defaultModel, defaultEffort, fallbackEffort, defaultMaxOutputTokens, allowedModels }`；当目录热更新导致既有持久化绑定失效时，由 `AgentServerOptions.bindingFallback` 统一治理。

## 3.3 `CompletionPolicy`：三态轮次交付契约与全模式结算裁决（`onBeforeSettle`）

`Profile.completion` 支持三种交付模式（`open` / `strict` / `collaborative`），并在**全部三种模式**下可选配置默认结算门控 `onBeforeSettle`、命名结算预设 `settlePresets`（运行期可通过 `Directive` `{ type: 'settlePolicy', preset: string | null }` 动态切换并持久化于 `activeBinding.settlePreset`，未注册预设报 `400 invalid-settle-preset`）以及最大轮内回弹次数 `maxSettleBounces`：

| 交付模式 | 是否挂载 `submit_turn_output` | 模型输出纯文本（无工具调用）时的运行时动作 | 模型调用 `submit_turn_output(candidate)` 时的运行时动作 | 典型角色定位 |
|---|---|---|---|---|
| **`open`**（默认） | **不挂载** | 经 `CompletionGate` Step ①/② 排空后进入 Step ③ 评估 `TaskBoard` 与 `onBeforeSettle`（`settle` 完结回 `idle`，`continue` 注入原生 `role: "event"` `completion_settle_feedback` 续跑，`pause` 置 `Paused(host_pause)`） | 按未启用工具返回错误回执 | 多轮主助手、通用协调员 |
| **`strict`** | **挂载**（独占批次） | **不允许结项**：自动注入原生 `role: "event"` **`strict_mode_nudge`** 要求调用 `submit_turn_output` | 校验 `outputSchema` 与宿主 `validate(candidate, ctx)`，再经 `TaskBoard` 与 `onBeforeSettle` 裁决；未通过则原位回传错误工具回执在同轮命中前缀缓存自愈修正 | 定量取证、NL2SQL、确定性阶段处理器 |
| **`collaborative`** | **挂载**（独占批次） | 排空后以对话回复 `{ kind: 'reply', text }` 回到 `idle`（同样支持 `onBeforeSettle`），供用户补充信息后继续下一轮 | 同 `strict`：通过校验后以正式契约 `{ kind: 'contract', data: TOutput }` 结项 | 需求澄清与结构化交付一体化专家 |

> **在 `strict` 流程中结合 HITL 提问**：即使对话处于 `strict` 模式，只要开启 `humanInteraction.allowAskUser: true`，仍可在轮内随时调用 `ask_user` 通过 `InteractionChannel` 向用户澄清条件，拿到答复（或超时提示）后在同一 `Turn` 内调用 `submit_turn_output` 交付结构化契约产出。

## 3.4 宿主编排层标准落地模式

| 业务场景类型 | 宿主编排层组合方式 | 核心优势 |
|---|---|---|
| **单轮受控结构化生成** | `tools: []`、`completion: { mode: 'strict', outputSchema, validate }` 的 `Profile`，经 `conv.submit(...)` 驱动 | 初次违规时在同轮内基于 `validate` 回执原位自愈，零上下文重建 |
| **带 HITL 的半确定性流水线** | 宿主串联专项长驻对话（`strict` + `validate` + 按需 `allowAskUser`/`approvalPolicy`），经 `session.interactions` 对接企微/工单审批 | 跨阶段复用上下文与 Prefix KV Cache；审批与提问走统一非破坏通道并具超时兜底 |
| **多智能体交互工作台** | 根对话开启 `delegation`（含 `maxOpenChildren`、可选 `allowConfigure`）与 `allowAskUser`；通过 `conversation_spawn` / `conversation_delegate` 派发结果型专属轮，用 `conversation_send` 传异步线索，用 `conversation_terminate` 释放槽位 | 监督树与委派等待彻底解耦，支持长驻专家独立唤醒、按子 Turn 结案、焦点击活与 `WUNTRACED`/`SIGTTIN` 容错 |
| **事件驱动与定时巡检** | 宿主外部调度器或告警消费者按需调用 `session.postToInbox({ source, content, coalesceKey, wake })` 投递 | 零无效空转轮询；原生 `role: "event"` 不污染人类输入角色且尊重 `Paused`/`ask_user` 边界 |
