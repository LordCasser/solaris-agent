## MODIFIED Requirements

### Requirement: 声明式 Profile 与三模式 CompletionPolicy 完成门控
SDK SHALL 通过声明式 `Profile` 定义 `Conversation` 的系统指令、模型选择、允许工具集、上下文策略、委派边界、可选任务黑板与 `CompletionPolicy`，并支持三类显式完成模式：
- `mode: 'open'`：模型停止发起工具调用并产出合法助手回复后进入 `CompletionGate`，SHALL NOT 挂载 `submit_turn_output` 工具；
- `mode: 'strict'`：运行时 SHALL 自动挂载内置工具 `submit_turn_output`（若声明 `outputSchema` 则以其作为参数 Schema），模型 MUST 成功调用 `submit_turn_output` 并通过 Schema 校验与可选宿主 `validate(candidate, ctx)`（`ctx` 包含只读 `conversationMetadata`）门控后方可进入后续结算；
- `mode: 'collaborative'`：运行时挂载 `submit_turn_output` 供结构化结论交付，同时允许模型在无挂起任务时以普通助手消息进入 `CompletionGate` 结算回到 `'idle'` 等待后续协作信号。

在 `mode: 'strict'` 下：
1. 若模型未调用 `submit_turn_output` 即结束工具调用，运行时 SHALL 在剩余单轮预算内注入完成义务提示并继续采样；
2. 若 `submit_turn_output` 参数未通过 `outputSchema` 校验或宿主 `validate` 返回 `{ accepted: false, feedback }`，运行时 SHALL 将该调用配对为 `isError: true` 且包含具体错误反馈的标准 `role: 'tool'` 回执，SHALL NOT 回删已采样的 `assistant` 消息，以保持前序 Prefix KV Cache 完整命中。

此外，三种完成模式均 SHALL 支持可选的轮次结算裁决策略（`onBeforeSettle`、命名策略表 `settlePresets` 及单轮打回上限 `maxSettleBounces`，缺省 `5`），允许宿主在 `CompletionGate` 对拟结束的轮次执行确定性规则或零污染 `probe()` 评估并返回 `settle`、`continue(feedback)` 或 `pause(reason)`，无需在 SDK 内硬编码单一的业务 `Goal` 流程。

`Profile.context` SHALL 额外支持两项可选软配置字段用于微调动态工具输出与 `read_artifact` 兜底上限：
- `toolOutputContextRatio`（默认 `0.10`，合法范围为有限实数 `(0, 0.5]`，拒绝布尔值、`NaN`/`Infinity`、越界值、显式 `null` 及 Python 同键 camelCase/snake_case 混传）；
- `maxToolOutputBytes`（默认 `262,144`［`256 KiB`］，合法范围为安全正整数 `[4,096, 262,144]`，拒绝非整数、布尔值、越界值、显式 `null` 及同键混传）。

上述两项字段 MUST 在 `defineProfile` 与 `createAgentServer`/`updateSurface` 双入口严格校验（非法报 `400 invalid-profile`），在规范表面描述符中将省略项与显式默认值归一化为同一等价表示（仅补全默认值时 `updateSurface.changed === false`，实际改动时 `changed === true`），并保持随 `Profile.context` 整体排除于 `implementationHash` v6 之外（对既有 v6 会话零 `409 implementation-incompatible`）。

#### Scenario: strict 模式候选被宿主校验器驳回后原地纠偏通过
- **WHEN** `Profile` 声明 `completionPolicy: { mode: 'strict', outputSchema, validate }`，首次 `submit_turn_output` 触发 `validate` 返回 `{ accepted: false, feedback: '缺少风险等级字段依据' }`
- **THEN** 运行时保留原 `assistant` 调用并追加带该反馈的 `isError: true` 工具回执触发重采；模型第二次提交合规结构并通过 `validate` 后轮次成功完成并持久化结构化结果

#### Scenario: 无工具单次推理通过 Profile 直接表达
- **WHEN** 宿主以 `tools: []` 与 `completionPolicy: { mode: 'open' }`（或带 `outputSchema` 的 `'strict'`）运行单轮对话
- **THEN** 对话按声明完成无业务工具推理或结构化输出校验，无需单独通道类型

#### Scenario: open 模式配置 onBeforeSettle 自定义 Goal 门控在同一轮内闭环验收
- **WHEN** `Profile` 声明 `mode: 'open'` 并配置 `onBeforeSettle`，模型首次停止工具调用输出阶段小结时 `onBeforeSettle` 返回 `{ action: 'continue', feedback: '请补跑回归测试确认无回归' }`，模型补跑测试后第二次输出结论时返回 `{ action: 'settle' }`
- **THEN** 对话在第一次候选时保持 `'active'` 不假进 `'idle'`，通过成对 `synthetic: true` 回执无缝继续同轮采样，第二次通过门控后才原子进入 `'idle'` 并发出唯一一次 `turn_completed`

#### Scenario: Profile.context 动态工具输出配置校验、热更新归一化与零 v6 漂移
- **WHEN** 宿主声明越界 `context.toolOutputContextRatio = 0` 或 `0.6`、越界 `context.maxToolOutputBytes = 1024` 或 `512_000`；另将既有 v6 会话 Profile 的 `context` 由省略改为显式默认值 `{ toolOutputContextRatio: 0.10, maxToolOutputBytes: 262_144 }`，再热更新为 `{ toolOutputContextRatio: 0.20, maxToolOutputBytes: 131_072 }`
- **THEN** 非法声明在装配期与热更新期均以 `400 invalid-profile` 拒绝；补全显式默认值返回 `updateSurface.changed === false`；调整为新值返回 `changed === true` 且对既有 v6 会话零 `409 implementation-incompatible`

### Requirement: 对话出生固定技能与指令预设的对称入口、单一事实源与轮次技能快照锁定
SDK SHALL 在根对话创建（`createSession`）、宿主创建子对话（`conversations.create`）与模型委派派生（`conversation_spawn` + `resolveSpawn`）三个对话出生入口对称支持初始化规范化 `ActiveBinding` 字段 `loadedSkills` 与 `instructionPreset`：
- `activeBinding.loadedSkills` SHALL 为当前对话 Layer 3 系统提示词固定技能的**唯一事实源**（出生时按入口规则完成初始化：显式传入 `skills` 时逐项校验存在于实时 `HostSurface.skills` 且在 Profile 允许集内，否则分别报 `400 skill-not-registered` / `400 skill-not-allowed`；省略时取 `Profile.knowledge.defaultSkills` 与实时 `HostSurface.skills` 的交集，不再因磁盘删除某默认技能而崩溃创建），通过 `Directive({ type: 'skills', skills })` 可精确替换该列表（传入 `[]` 显式清空全部固定技能；活跃轮中 `steer`/`interrupt` 对齐 Turn-Start 锁定的 `pinnedSurface.skills` 校验；已排队技能指令在事后 drain 遇技能刚被删除时按已持久化列表落盘并由渲染期安全跳过）；
- Layer 3 系统提示词渲染 `activeBinding.loadedSkills` 时，MUST 从本轮锁定的内存 `HostSurfaceSnapshot.skills` 中按 **`liveCatalog ∩ profileAllowed`** 实时解析正文；已被删除或撤权的技能 ID 在渲染期安全省略（绝不改写 `journal.jsonl` 亦不触发错误，若后续恢复存在且仍被允许则自动重新生效）；
- `activeBinding.instructionPreset` SHALL 持久化指令预设键名，且三语言 MUST 停止在对话出生时将 `profile.instructions` 拷贝固化进 `activeBinding.instructions`；轮次装配时实时从 `profile.instructionPresets[instructionPreset]` 或 `profile.instructions` 解析 Layer 2 指令（`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`）；
- 三语言 `TurnDriver` MUST 在轮次接纳（Turn Start）与恢复待决交互时同步捕获并锁定不可变内存 **`HostSurfaceSnapshot`**（零磁盘技能文件读取）贯穿整轮，防止轮内 `SkillLoader` 重载或 `updateSurface({ skills })` 改变本轮 Layer 3 破坏 Prefix KV Cache；同时 `load_skill` 等控制车道内置工具 SHALL NOT 写入 `call.schedule.content` 调度缓存，确保开启 `toolScheduling` 时内联技能回执绝不触发 `503 corrupt-session`。

#### Scenario: 出生显式传空 skills 清空默认技能、热更预设文案立即生效且轮内刷新技能不破坏在途轮次 KV Cache
- **WHEN** `Profile` 声明 `defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']` 与 `instructionPresets: { strict: 'v1 strict' }`，并启用 `toolScheduling`；宿主以 `skills: []`、`instructionPreset: 'strict'` 创建会话 S1，在 S1 第 1 轮工具执行中途通过 `SkillLoader` / `updateSurface` 更新 `strict` 为 `'v2 strict'` 并修改 `domain/a` 正文、删除 `core/base`，同时第 1 轮加载 20 KiB 技能
- **THEN** S1 第 1 轮全程保持 Turn-Start 锁定的 `HostSurfaceSnapshot`（`v1 strict` 与原技能正文，Layer 3 逐字节不变）且 20 KiB `load_skill` 回执在开启 `toolScheduling` 下完整落盘零损坏；第 2 轮自动采用 `'v2 strict'` 与最新内存技能目录，零 `skills.json` / `.skill-blobs/` 写入且零实现漂移
