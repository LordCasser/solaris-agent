## ADDED Requirements

### Requirement: 按引用批量读取工具事实（toolFactsByRefs）

`Session`、`ConversationHandle` 与只读 `SessionInspector` SHALL 提供正交的批量工具事实查询入口 `toolFactsByRefs(callRefs, options?)`（Python/Rust 为 `tool_facts_by_refs`），用于与 `messagesPage` 解耦配合按需获取单页消息所关联的工具调用事实：
- **输入与上限**：`callRefs` 接受最多 **`256`** 个非空字符串 `callRef`（空数组返回 `{ items: [], missing: [], commitSeq }`；超过 `256` 项或含非法元素报 `400 invalid-arguments`）；支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`）与可选 `includeValues`（默认 `false`）；
- **确定性去重、分支隔离与作用域边界**：按调用方传入顺序稳定去重；仅对目标 `call:<callRef>` 执行 O(k) 分支感知按需查找（冻结分支按 `visible(timeline, branchId).seqs` 在历史版本与二级索引中解析），SHALL NOT 扫描全表 `call:*`；在 `ConversationHandle` 上调用时额外限定 `call.conversationId === this.conversationId`；在目标分支存在且位于作用域内的调用按顺序返回于 `items`，不存在、已在目标分支被 `rewind` 回退或越出对话作用域的引用按顺序归入 `missing`，返回 `{ items, missing, commitSeq }`；
- **默认元数据轻量返回与产物错误统一**：`includeValues` 为默认 `false` 时，每条 `items` 仅返回三语言统一的工具调用结构化元数据（`callRef`、`conversationId`、`turnId`、`requestId`、`name`、`status`、`dispatchStarted` 及可选 `interactionId`/`error`/`effectUncertain`/`evidenceBytes`/`artifactRef`/`continuation`），**零 `artifacts/` 磁盘读取**；仅当显式传入 `includeValues: true` 时按需加载 `value`，若外部证据产物文件缺失、SHA-256 失配或 JSON 损坏，三语言统一返回 **`503 artifact-unavailable`**。

#### Scenario: 批量按引用查询跳过大产物读取并精确区分可见项与回退缺失项
- **WHEN** 会话主分支有已提交调用 `c1`（带 64 KiB 磁盘证据）与 `c2`，子对话有调用 `c3`，历史回退分支曾有已回退调用 `c_rewound`；宿主在主对话 `ConversationHandle` 调用 `toolFactsByRefs(['c2', 'c1', 'c2', 'c3', 'c_rewound', 'c_unknown'])`
- **THEN** 返回 `items` 按顺序包含 `['c2', 'c1']`（默认不含大体积 `value` 且零 `artifacts/` 读取），`missing` 按顺序包含 `['c3', 'c_rewound', 'c_unknown']`；若在 `Session` 上显式指定旧冻结 `branchId` 查询 `['c_rewound']` 则在 `items` 中返回 `c_rewound`（无论有无 `index/` 均一致）；若篡改 `c1` 外部产物文件后调用 `includeValues: true` 则明确报 `503 artifact-unavailable`
