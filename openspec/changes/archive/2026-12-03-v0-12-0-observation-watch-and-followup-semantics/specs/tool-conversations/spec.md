# tool-conversations Delta Specification

共同 Schema：`tool-conversations@0.11.0`（原 `0.10.0`）。

## MODIFIED Requirements

### Requirement: 活动中的工具调用摘要
活动视图（`activity`）与默认推送流中的工具摘要 SHALL 保持轻量有界，**SHALL NOT 内联工具执行大结果证据或无界原始参数**；其中 `WatchStream` 的 `tool` 事件仅在原始参数内联、非内部外置/超限标记且 UTF-8 `<= 4,096` 字节时附带完整 `rawArguments`（超过 `4,096` 字节、外置或超限时省略并保留 `argumentsBytes`［内联为原始参数 UTF-8 字节数、外置为已持久化外置产物载荷字节数、超限时为已记录超限字节数］与 `argumentsOversized`），完整大参数与结果证据通过按需只读接口（`toolFactsByRefs` / `toolFacts` / `toolValue` / `readArtifact`）拉取。

持久化的 `call:<callRef>` 记录在三语言均 SHALL 记录顶层 `callId`（向下兼容读取旧版不含顶层 `callId` 的 v6 记录时回退 `schedule.callId` 或省略），其持久化 `status` 权威取值集严格为以下 5 态：`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`（等待审批或等待人类输入时 `status` 维持 `'running'` 并以 `interactionId` 标识；崩溃后结果未知以 `status: 'failed'` 配合 `effectUncertain: true` 表达；已交接至后台运行的工具维持 `status: 'backgrounded'`，不回改原 `call:` 记录，运行期间通过 `report_progress` 沿原 `callRef` 推送瞬态 `tool_progress`）。

当对话启用异步重叠调度（`toolScheduling`）时，迟到工具在超出合并窗口获得 ACK 时持久写入 `schedule.ack`（`'running' | 'queued'`），并在其终态结果正式经后续步边界采纳交付给模型时（含 `stop` 为 `'stop'`/`'tools'` 时的迟到结果与 `background_task` `deliveredRef`，不含截断丢弃的 `'length'`）在三语言统一持久写入 `schedule.delivered: true` 于原 `call:<callRef>` 记录。

#### Scenario: 工具未实际派发
- **WHEN** 调用已被拒绝或配对为未执行，且没有外部执行证据
- **THEN** 活动显示 `not-executed`，不能误报 running、completed 或 unknown

#### Scenario: 外部执行结果不确定
- **WHEN** 工具可能已执行，但中断前没有保存结果证据
- **THEN** 活动显示 `unknown`（或持久 `status: 'failed'` 配合 `effectUncertain: true`），不得猜测为确定成功或确定未执行

#### Scenario: 工具执行中及完成
- **WHEN** 派发已持久记录，随后工具结果与配对回执已提交
- **THEN** 活动按已提交事实依次呈现 running 和 completed，摘要不包含大参数/结果值

#### Scenario: 调用方读取完整工具值
- **WHEN** 宿主通过 `toolFactsByRefs` / `toolValue` / `readArtifact` 请求当前会话内相应大参数或结果
- **THEN** 服务按 `callRef` 或分支归属返回完整分片/水合值，不把大载荷内嵌在活动摘要或观察事件中

#### Scenario: 排队中与内置工具可观测 callId、轻量参数与异步调度状态，超大参数不污染 Watch 缓冲
- **WHEN** 开启 `toolScheduling` 的对话同批发出在 Serial 泳道排队的 `bash`（小参数）、大参数 `write_file`（`> 4 KiB`）与内置 `search_skills`（小参数），随后 `bash` 超出合并窗被 ACK 并在下一步完成交付
- **THEN** 即使 `bash` 尚未进入宿主 `execute()` 且 `search_skills` 为内置工具，观察流与 `toolFactsByRefs` 均即时暴露其 `callId` 与状态；小参数可直接在 `Watch` `tool` 事件读取，`write_file` 在 `Watch` 中仅带 `argumentsBytes` 不内联大载荷，且 `bash` 的 `schedule.ack` 与 `schedule.delivered: true` 跃迁在 `Watch` 与 `toolFacts` 中均清晰可见

### Requirement: 按引用批量读取工具事实（toolFactsByRefs）

`Session`、`ConversationHandle` 与只读 `SessionInspector` SHALL 提供正交的批量工具事实查询入口 `toolFactsByRefs(callRefs, options?)`（Python/Rust 为 `tool_facts_by_refs`），并与 `toolFacts` 共享同一 `ToolFact` 结构，用于与 `messagesPage` 及 `WatchStream` 解耦配合按需获取关联的工具调用事实：
- **输入与上限**：`callRefs` 接受最多 **`256`** 个非空字符串 `callRef`（空数组返回 `{ items: [], missing: [], commitSeq }`；超过 `256` 项或含非法元素报 `400 invalid-arguments`）；支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`）、可选 `includeValues`（默认 `false`）与可选 **`includeArguments`**（默认 `false`；`Session` 与 `SessionInspector` 的 `toolFacts` 同样支持该可选开关且默认 `false`，Rust 通过非破坏性 `tool_facts_with_options` 提供）；
- **确定性去重、分支隔离与作用域边界**：按调用方传入顺序稳定去重；仅对目标 `call:<callRef>` 执行 O(k) 分支感知按需查找（冻结分支按 `visible(timeline, branchId).seqs` 在历史版本与二级索引中解析），SHALL NOT 扫描全表 `call:*`；在 `ConversationHandle` 上调用时额外限定 `call.conversationId === this.conversationId`；在目标分支存在且位于作用域内的调用按顺序返回于 `items`，不存在、已在目标分支被 `rewind` 回退或越出对话作用域的引用按顺序归入 `missing`，返回 `{ items, missing, commitSeq }`；
- **默认元数据轻量返回（零 `artifacts/` 磁盘读取）**：`includeValues` 与 `includeArguments` 均为默认 `false` 时，每条 `items` 仅返回三语言统一的工具调用结构化元数据（`callRef`、`callId?`、`conversationId`、`turnId`、`requestId`、`name`、`status`、`dispatchStarted` 及可选 `interactionId`/`error`/`effectUncertain`/`evidenceBytes`/`artifactRef`/`continuation`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`），**零 `artifacts/` 磁盘读取**；
- **按需水合参数与产物错误统一**：
  - 仅当显式传入 `includeValues: true` 时按需加载 `value`，若外部证据产物文件缺失、为符号链接、SHA-256 失配或 JSON 损坏，三语言统一返回 **`503 artifact-unavailable`**；
  - 仅当显式传入 **`includeArguments: true`** 时按需填充 `rawArguments`（原始参数字符串：内联直接返回，外置 `> 64 KiB` 则经非符号链接校验 + 整文件 SHA-256 验签后还原；若 `argumentsOversized === true` 则省略 `rawArguments`）与 `prepared`（非 `null` 时返回，外置同样执行非符号链接 + SHA-256 验签还原）；若外置参数或 `prepared` 产物文件缺失、为符号链接、SHA-256 失配或 JSON 损坏，三语言统一返回 **`503 artifact-unavailable`**。

#### Scenario: 批量按引用查询跳过大产物读取并精确区分可见项与回退缺失项
- **WHEN** 会话主分支有已提交调用 `c1`（带 64 KiB 磁盘证据）与 `c2`，子对话有调用 `c3`，历史回退分支曾有已回退调用 `c_rewound`；宿主在主对话 `ConversationHandle` 调用 `toolFactsByRefs(['c2', 'c1', 'c2', 'c3', 'c_rewound', 'c_unknown'])`
- **THEN** 返回 `items` 按顺序包含 `['c2', 'c1']`（默认不含大体积 `value`/`rawArguments` 且零 `artifacts/` 读取），`missing` 按顺序包含 `['c3', 'c_rewound', 'c_unknown']`；若在 `Session` 上显式指定旧冻结 `branchId` 查询 `['c_rewound']` 则在 `items` 中返回 `c_rewound`（无论有无 `index/` 均一致）；若篡改 `c1` 外部产物文件后调用 `includeValues: true` 则明确报 `503 artifact-unavailable`

#### Scenario: 批量按引用查询默认零磁盘产物读取，开启 includeArguments 安全还原内联与外置参数并校验篡改
- **WHEN** 会话主分支有调用 `c_small`（内联 `rawArguments` 与 `prepared`）、`c_big_args`（`> 64 KiB` 外置参数产物 `argsRef`）与 `c_oversized`（`> 1 MiB` `argumentsOversized: true`）；宿主分别以默认选项和 `includeArguments: true` 调用 `toolFactsByRefs(['c_small', 'c_big_args', 'c_oversized'])`
- **THEN** 默认调用零 `artifacts/` 磁盘读即返回 `callId`、`argumentsBytes`、`argumentsArtifactRef`、`argumentsOversized` 与 `schedule` 元数据（不含 `rawArguments`/`prepared`）；`includeArguments: true` 返回 `c_small` 与 `c_big_args` 的完整 `rawArguments`（及非空 `prepared`）并省略 `c_oversized.rawArguments`；若篡改 `argsRef` 磁盘文件后再调用 `includeArguments: true`，三语言统一报 `503 artifact-unavailable`
