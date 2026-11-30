## ADDED Requirements

### Requirement: 带保留重点提示（focus）的显式手动压缩与紧凑输出预算锚定
三语言 SDK 的显式手动压缩入口 `compact(options?)` SHALL 统一支持可选保留重点提示 `focus` 与可选覆盖模型 `model`，且所有上下文压缩请求 MUST 遵守有界输出预算与历史范围锚定边界：
- 当提供非空 `focus` 时，运行时 MUST 将其作为附加保留重点段落拼接在内置 `CompactionPlanSchema` 选择性压缩提示词之后（严禁覆盖连续无遗漏单元分区与 JSON Schema 约束），指导压缩模型优先保留或高密度摘录与 `focus` 相关的上下文单元；
- 若调用带非空 `focus` 的显式手动压缩时，目标对话恰有尚未完成的无 `focus` 后台软水位单飞压缩在途，运行时 SHALL 先中止该零副作用后台旁路采样并按本次 `focus` 重新发起压缩，确保宿主显式指定的保留重点不被静默忽略；
- `purpose: "compaction"` 的旁路摘要请求在未显式覆盖输出上限时 SHALL 默认夹取紧凑输出预算（`min(4096, model.maxOutputTokens)`），避免继承对话大输出预留值导致高水位压缩自身超窗；
- 物化注入上下文的 `compacted_context_anchor` 工具回执 MUST 明确声明摘要仅覆盖被替换的早期历史区间（`scope: "replaced_history_only"`），提示该锚点之后的保留单元与工具回执才是最新权威状态与待续工作。

#### Scenario: 手动压缩传入 focus 保留重点并抢占在途默认后台压缩
- **WHEN** 对话存在一个在途默认后台软水位压缩任务，宿主调用 `conversation.compact({ focus: '保留死锁栈追踪与修复方案' })`
- **THEN** 在途默认后台旁路请求被安全中止，新的压缩 `sideband` 请求以紧凑输出预算携带该 `focus` 提示提交 `CompactionView`，且生成的 `compacted_context_anchor` 回执包含 `scope: "replaced_history_only"`
