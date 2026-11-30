# 3. Profile 角色契约、轮次交付策略与宿主层业务编排

> **架构演进说明**：本章取代早期架构中的四类预置通道（`generation` / `workflow` / `interactive` / `loop`）定义。最终架构将 SDK 核心收敛为纯粹的对话原语层，通过声明式角色画像 **`Profile`** 与三态轮次交付策略 **`CompletionPolicy`** 描述单个对话的能力边界、人机交互权限与结项契约；多阶段流程、外部事件循环与业务权限判定全部上移至宿主编排层实现。

## 3.1 取消四类固化通道的架构动因

早期版本将对话调度限制在 `generation`、`workflow`、`interactive`、`loop` 四种预设通道中，在复杂业务落地时产生了三类结构性摩擦：

1. **阶段外校验导致上下文与远端缓存浪费**：在旧 `workflow` 中，确定性证据核验位于子对话外部的宿主 `advance` 回调中。一旦单轮调查对话 `research-0` 产出的候选未通过业务规则校验，由于该调查对话已关闭，宿主只能丢弃其全部工具证据与远端 Prefix KV Cache，重新拉起 `research-1` 从头重跑工具。
2. **固定间隔 `loop` 无法对齐业务日历与事件驱动**：硬编码在 SDK 内部的 `anchor + k × intervalMs` 定时器无法感知金融休市日历、突发告警流或自适应退避，在无事发生的窗口仍周期性唤醒大模型空转。
3. **跨通道能力割裂**：四类通道本质上只是对同一套 `Conversation` 机制施加了互斥限制（例如调查子对话不能跨轮保留上下文继续追问、多阶段流程运行中难以按需开启 HITL 向用户发起提问或审批）。

剥离四类固化通道后，所有对话统一由 `Profile` 声明能力契约，多轮待命复用、结构化契约校验、统一 HITL 交互、异步工具并发与旁路采样可在任意对话上正交开启。

## 3.2 `Profile`：声明式角色与能力契约

`Profile` 是在 `Server` 初始化时注册的角色定义模板（纳入 `implementationHash` 一致性校验），创建任何 `Conversation` 时均通过 `profileId` 绑定其基础契约：

```ts
export interface ProfileDefinition<TOutput = unknown> {
  readonly id: string;
  /** 角色核心职责与研判准则（注入模型上下文第 3 层） */
  readonly instructions: string;
  /** 模型目录绑定与推理强度范围 */
  readonly models: {
    readonly default: string;             // '<providerId>/<modelId>'
    readonly allowed?: readonly string[];
    readonly defaultEffort?: 'low' | 'medium' | 'high' | 'max';
    readonly maxOutputTokens?: number;
  };
  /** 允许装配的领域业务工具白名单（省略时默认无领域工具） */
  readonly tools?: readonly string[];
  /** 对接统一 InteractionChannel 的人机交互配置（详见第 20 章） */
  readonly humanInteraction?: {
    /** 是否允许该对话主动向用户发起询问；同源决定是否装配 ask_user 系统工具及对应第 4a 层提示词 */
    readonly allowAskUser?: boolean;
    /** ask_user 超时时间与默认回退（默认超时向 LLM 返回用户超时未回复提示） */
    readonly askTimeoutMs?: number;
    readonly onAskTimeout?: 'return_timeout_notice' | 'fail_tool';
    /** 领域工具权限审批超时时间与默认回退（默认超时拒绝并使该次工具调用失败） */
    readonly approvalTimeoutMs?: number;
    readonly onApprovalTimeout?: 'deny_and_fail';
  };
  /** 固定背景知识与技能目录快照配置 */
  readonly knowledge?: {
    readonly staticText?: string;
    readonly skillsDirectory?: string;
    readonly defaultSkills?: readonly string[];
    readonly onDemandSkills?: readonly string[];
  };
  /** 轮次交付与确定性校验策略（缺省为 { mode: 'open' }） */
  readonly completion?: CompletionPolicy<TOutput>;
  /** 子对话委派与并发上限配置 */
  readonly delegation?: {
    readonly allowedProfiles: readonly string[];
    readonly maxDepth: number;            // 允许的最大委派树层级深度
    readonly maxActiveChildren: number;   // 即时处于活跃/挂起态的直接子对话槽位数上限
    readonly defaultRetention?: 'persistent' | 'ephemeral';
  };
  /** 异步工具并发重叠与互斥配置（详见第 18/19 章，单一自动重叠调度模型） */
  readonly toolScheduling?: {
    readonly maxConcurrentTools?: number; // 并发执行池槽位数 N，缺省 1
    readonly serialTools?: readonly string[];
  };
  /** 上下文窗口预算与压缩配置（详见第 8 章） */
  readonly context?: {
    readonly headroomTokens?: number;
    readonly compaction?: {
      readonly prompt?: string;           // 可自定义压缩导向提示词，省略时采用内置标准模板
      readonly backgroundTriggerRatio?: number; // 触发后台异步压缩的预算比例软水位（如 0.75）
      readonly model?: string;            // 省略时默认沿用当前对话生效模型以复用远端前缀缓存
    };
  };
  /** 单轮自治软预算与单步活性看门狗配置（详见第 11 章） */
  readonly limits?: TurnAndWatchdogLimits;
}
```

### 出生边界锁定与运行期动态调整（`activeBinding`）

- **出生工具天花板（`birthTools`）**：对话实例化时，`birthTools = intersect(profile.tools, requestedTools)` 持久化写入 `ConversationRecord`，任何后续运行期配置变更或 `reparent` 拓扑迁移均不可超出该集合。
- **对话级人机询问开关（`allowAskUser`）**：既可在 `Profile` 中静态指定（例如主协调对话开启 `allowAskUser: true`，纯后台子对话默认 `false`），也可在宿主创建对话或切换某子对话至前台时通过 `Directive` 动态启用，同源控制 `ask_user` 工具与提示词装配。

## 3.3 `CompletionPolicy`：三态轮次交付契约与原位自愈门控

单轮 `Turn` 以何种条件判定完成并交付产出，由 `Profile.completion` 的三种自解释模式定义：

```ts
export type CompletionPolicy<TOutput = unknown> =
  | { readonly mode: 'open' }
  | {
      readonly mode: 'strict';
      readonly outputSchema: JsonSchema<TOutput>;
      readonly validate?: (
        candidate: TOutput,
        ctx: TurnValidationContext,
      ) => ValidationVerdict | Promise<ValidationVerdict>;
    }
  | {
      readonly mode: 'collaborative';
      readonly outputSchema: JsonSchema<TOutput>;
      readonly validate?: (
        candidate: TOutput,
        ctx: TurnValidationContext,
      ) => ValidationVerdict | Promise<ValidationVerdict>;
    };

export type ValidationVerdict =
  | { readonly ok: true; readonly normalizedOutput?: unknown }
  | { readonly ok: false; readonly feedback: string; readonly code?: string };
```

三种交付模式的行为契约对比如下：

| 交付模式 | 是否挂载内置工具 `submit_turn_output` | 模型输出纯文本（无工具调用）时的运行时动作 | 模型调用 `submit_turn_output(candidate)` 时的运行时动作 | 典型角色定位 |
|---|---|---|---|---|
| **`open`**（开放回复模式，默认） | **不挂载** | 进入 `CompletionGate`，待后台在途工具与活跃子对话排空且无未读结果后，将该文本作为本轮产出闭合回 `Idle` | 按未启用工具返回配对错误回执并继续推理 | 开放式多轮对话主助手、自由探索协调员 |
| **`strict`**（严格契约模式） | **挂载**（独占批次执行） | **不允许结项**：若单轮步数预算尚有余量，运行时自动追加系统纠正提示，要求模型调用 `submit_turn_output` 提交结构化结果 | 先校验 `outputSchema`，待在途任务排空后执行宿主 `validate(candidate, ctx)`：**通过**则落盘结构化产出闭合回 `Idle`（或 `ephemeral` 归档）；**未通过**则原位生成带 `feedback` 的错误工具回执，留在当前对话继续下一轮修正 | 定量分析与专项取证子对话、NL2SQL 生成器、确定性阶段处理器 |
| **`collaborative`**（协同契约模式） | **挂载**（独占批次执行） | **允许阶段交互挂起**：排空在途任务后以对话回复 `{ kind: 'reply', text }` 正常回到 `Idle`，供用户或上级对话补充信息后发起下一轮 `followUp` | 与 `strict` 完全一致：通过 `outputSchema` 与 `validate` 核验后以正式契约 `{ kind: 'contract', data: TOutput }` 结项；未通过则原位回插错误回执驱动自愈 | 需求澄清与结构化交付一体化的专家代理、带交互确认的方案规划器 |

> **在 `strict` 流程中结合 HITL 提问**：即使某个对话采用 `strict` 严格契约模式（不允许用纯文本随意结束整个 `Turn`），只要为其开启了 `humanInteraction.allowAskUser: true`，它依然可以在本轮执行中途随时调用内置 `ask_user` 工具通过 `InteractionChannel` 向用户澄清模糊条件、拿到答复（或超时提示）后在同一 `Turn` 内继续调用 `submit_turn_output` 交付结构化契约产出！这完美覆盖了“半确定性固定契约流程 + 中途 HITL 交互 + 组合工具调用”场景。

## 3.4 宿主编排层标准落地模式（替代原四类通道）

在统一的 `Session`、`Conversation`、`Profile` 与 `InteractionChannel` 原语之上，宿主应用可用简洁直观的控制代码表达任意业务拓扑：

| 业务场景类型 | 宿主编排层组合方式 | 相比旧固化通道的优势 |
|---|---|---|
| **单轮受控结构化生成**（原 `generation`） | 配置 `tools: []`、`completion: { mode: 'strict', outputSchema, validate }` 的 `Profile`；向对话发送一条 `followUp` 获取结构化结果 | 初次输出若违反业务白名单或语法约束，可在同一轮内基于 `validate` 回执原位自动修复，无需宿主手写拼接历史重试 |
| **带 HITL 的半确定性流水线**（原 `workflow`） | 宿主按业务状态机串联专项对话（设为 `strict` + `validate` + 按需 `allowAskUser` / 工具 `approvalPolicy`），通过 `session.interactions` 对接企微/工单审批 | 专项对话跨阶段保留完整上下文与远端缓存；中途审批或询问统一走 `InteractionChannel` 并具备默认超时兜底，不永久卡死流水线 |
| **多智能体交互工作台**（原 `interactive`） | `'main'` 开启 `delegation` 与 `allowAskUser: true`；模型按需派生子对话协作，宿主可随时 `setForeground(childId)` 切换人工交互焦点 | 打通子对话跨轮存活复用、挂起等待期间对外部 `steer` 的即时响应，以及主/子对话焦点自由切换 |
| **日历与事件驱动巡检**（原 `loop`） | 宿主使用自身业务调度器（交易日历触发器、告警流消费者、自适应退避队列）在有效业务窗口调用 `session.directive({ control: 'followUp', ... })` | 彻底消除休市/空闲窗口的无意义轮询唤醒，且支持依赖 `ContextManager` 异步压缩沉淀跨周期记忆 |

## 3.5 与上下游运行时模块的协作边界

1. **与 `ContextManager` 及请求组装层（[第 15 章](../runtime/15-context.md)）**：`Profile.instructions` 注入第 3 层角色指令；运行时根据 `Profile` 启用的内置能力（含 `allowAskUser`）同源生成第 4a 层内置运行时工具说明；提取当前激活 `activeBinding.tools` 中各领域工具的 `usagePrompt` 拼装第 4b 层领域工具规范。
2. **与 `InteractionChannel`（[第 20 章](../runtime/20-human-interaction-channel.md)）**：`Profile.humanInteraction` 提供该角色下 `ask_user` 与 `tool_approval` 的开关、默认超时阈值与超时回退策略。
3. **与 `ConversationRegistry`（[第 5 章](../runtime/05-conversations.md)）及 `ReActLoop`（[第 19 章](../runtime/19-async-react-and-directive-state-machine.md)）**：子对话工具上限由子 `Profile.tools` 独立决定；`submit_turn_output` 在 `CompletionGate` 完成在途排空后运行 `CompletionPolicy.validate`。
