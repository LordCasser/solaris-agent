## MODIFIED Requirements

### Requirement: 实际能力声明

服务 SHALL 明确声明已启用的排队、正文流、分支重选与手动压缩能力：所有通道类型的会话视图 `capabilities` SHALL 公开布尔 `manualCompact`，`interactive` 为 `true`，`generation`、`workflow`、`loop` 为 `false`。服务 SHALL 拒绝尚未实现或未开启的控制模式（如未开放的同轮原位 `interrupt`）；输入中的“停止”等文字不得作为控制指令。

#### Scenario: 调用未启用的插入模式
- **WHEN** 调用方以未启用的插入模式提交输入
- **THEN** 服务按能力错误拒绝，不静默退化为 followUp

#### Scenario: 非 interactive 通道调用手动压缩
- **WHEN** 调用方在 `generation`、`workflow` 或 `loop` 会话上调用手动压缩
- **THEN** 服务按能力错误 `unsupported-capability`（400）拒绝，不修改会话状态

## ADDED Requirements

### Requirement: 空闲边界显式手动压缩

服务 SHALL 为 `interactive` 通道提供空闲边界的显式手动压缩入口（共同协议 `POST /channels/{channel}/sessions/{sessionId}/compactions` 及三语言同义原生入口），请求体为 `{operationId, expectedHead: {branchId, head}}`，拒绝未知字段。`operationId` SHALL 遵循与 `requestId` 一致的格式 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`；非法值返回 400 `invalid-request-id` 且零写入。非 `interactive` 通道调用返回 400 `unsupported-capability`。

公开回执 SHALL 包含 `operationId`、`branch: {branchId, head}`、`commitSeq` 和 `status`。`adopted` 附 `compactionRef` 与 `coveredRange: {from, to}`；`noop`、`failed`、`blocked`、`cancelled` 附 `reason`，`pending` 可由同参重投读取。SDK 回执的布尔 `created` 表示本次新建，HTTP 以 201/200 表达该标志。来源超窗和候选校验失败分别以 `failed` 回执的 `context-budget` 和 `compaction-rejected` 原因公开。

`operationId` SHALL 在 session 内唯一并绑定 `expectedHead`。相同 `operationId` 与相同 `expectedHead` 的重试经当前 `read` 权限复核后 SHALL 返回原操作回执或当前状态（200），不重复发起采样或隐式恢复；相同 `operationId` 携带不同 `expectedHead` SHALL 返回 409 `compaction-id-conflict` 且零写入。`expectedHead` 与当前分支或逻辑 `head` 不匹配时 SHALL 返回 409 `stale-branch` 且零写入。实现绑定不兼容时 SHALL 返回 409 `implementation-incompatible`，不得绕过显式 `rebind`。

手动压缩接纳 SHALL 与新 `submit`（含 `followUp`/`steer`/`interruptAndSend`）、`rewind`、`rebind` 及另一手动压缩竞争同一 session 串行提交边界并严格互斥。接纳时当前分支必须完全空闲：无未终结输入、无排队输入、无未 claim 的 `steer` 投递、无在途模型/工具调用、无活动委派 child、无待提交辅助工作、无另一在途手动压缩；忙时返回 409 `compaction-busy` 且零写入，不隐式取消或打断在途工作。一旦手动压缩持久接纳，至其终结前会话保持非空闲态：并发到达的新 `submit` 与另一新 `operationId` 的手动压缩 SHALL 返回 409 `compaction-busy`（零写入，不排队），并发 `rewind` 返回 409 `rewind-busy`，并发 `rebind` 返回 409 `session-busy`；显式会话取消仍按停止优先规则中止在途手动压缩。

空闲手动压缩 SHALL 复用 W-05 的闭合步选区、固定层与已接纳输入原文保留、五节结构及 `[ref:ID]` 引用校验与严格缩短检查。若当前分支不存在非空的新可压缩闭合前缀（例如空历史、全部历史位于 `keepRecentTokens` 保留尾部内或已被既有已采用压缩完全覆盖），服务 SHALL 零模型采样并持久提交 `noop` 回执。若摘要候选校验通过且替换块严格短于原范围，服务 SHALL 在单次持久提交中原子保存该分支的摘要采用记录与 `adopted` 回执，不创建伪造的业务 turn 或 `replacement` 模型请求，不删除不可变原历史，也不移动逻辑 `branch.head`。若摘要源超预算、候选无效、替换块未缩短或采样失败，服务 SHALL 保留原历史与原已采用压缩不变，不追加修复采样。

手动压缩成功采用后，其采用范围 SHALL 与 W-05 采用共享同一分支范围锚点，供后续在该分支接纳的 `interactive` 主轮自动按历史召回合同注入内置 `recall`（及必要 `read_artifact`），使被手动压缩覆盖的原始 `assistant`/`tool` 消息可按问题查找、按引用精读并按原资源撤权拦截。

#### Scenario: 空闲手动压缩后新主轮可通过 recall 召回原历史
- **WHEN** `interactive` 多轮对话收尾空闲后，调用方以唯一 `operationId` 和当前 `expectedHead` 触发手动压缩并成功采用，随后在同一分支提交新输入
- **THEN** 手动压缩不改变原不可变历史与逻辑 `branch.head`，新主轮首个 `answer` 使用该手动摘要投影并自动获得 `recall`（及必要 `read_artifact`），可找回并精读被手动压缩覆盖的原始工具回执

#### Scenario: 空闲准入与 submit/rewind/rebind 严格互斥
- **WHEN** 手动压缩已持久接纳且摘要采样仍在途，此时并发到达新 `submit`（含 `followUp`/`steer`/`interruptAndSend`）、`rewind`、`rebind` 或另一 `operationId` 的手动压缩
- **THEN** 分别返回 409 `compaction-busy`、`rewind-busy`、`session-busy` 与 `compaction-busy`，均零写入；反之会话忙或有排队输入时发起手动压缩亦返回 409 `compaction-busy`

#### Scenario: 幂等重试与无可压缩范围
- **WHEN** 调用方在手动压缩完成后以相同 `operationId` 和 `expectedHead` 重试，或对已无可压缩新闭合前缀的空闲分支以新 `operationId` 再次触发压缩
- **THEN** 前者在当前 `read` 成立时返回原回执（200）且零模型采样；后者提交 `noop` 回执且零模型采样；相同 `operationId` 换不同 `expectedHead` 返回 409 `compaction-id-conflict`

### Requirement: 手动压缩的授权与显式恢复

空闲手动压缩接纳边界 SHALL 核对当前主体归属、`configure` 权限以及当前分支默认 `main` 摘要模型的 `execute` 权限；明确拒绝返回 403 `forbidden`（零写入），不可确认返回 503 `authorization-unavailable`（零写入，不占用空闲互斥）。接纳时 SHALL 冻结该分支当前的默认 `main` 模型、采样与输出预算、上下文预算参数及声明期限，后续配置更新不得改写已在途的手动压缩。

摘要采样派发前与候选采用前（含显式恢复路径），服务 SHALL 先核对已保存停止决定与原期限，再复核冻结模型的当前 `execute` 以及被覆盖历史区间内全部必需材料来源（`sources` 与原产出工具具体 `prepared` 资源）的当前 `read` 权限。明确拒绝时 SHALL 保存授权失败终态并保留原历史与原采用不变，零发送且零采用；不可确认时 SHALL 保持检查点为 `blocked`，不发送请求、不采用候选，等待显式 `recover`。

手动压缩的摘要请求 SHALL 最多允许两次 `attempt`，不得重置原期限。崩溃后冷开与只读查询 SHALL 零派发；显式 `recover` SHALL 沿原 `operationId` 与原冻结配置继续未完结的摘要请求。若摘要候选（`result`）已持久化但采用记录尚未提交，显式 `recover` SHALL 直接读取已存候选并完成停止、权限、五节结构、`[ref:ID]` 引用与严格缩短校验后原子采用（或按无效收尾），SHALL NOT 重新采样。取消决定先于采用提交时，停止优先，迟到候选或错误不得替换上下文。

#### Scenario: 已存候选崩溃恢复不重采样
- **WHEN** 手动压缩的摘要请求 `result` 已完整持久化，但在提交采用批次前进程退出，随后冷开并调用显式 `recover`
- **THEN** 冷开零派发；`recover` 校验原已存候选并复核当前材料 `read` 权限后直接原子采用，模型 `attempt` 次数不增加

#### Scenario: 接纳缺权与采样或采用前撤销材料读权
- **WHEN** 主体缺少 `configure` 或模型 `execute` 权限发起手动压缩；或者接纳通过后、在采样派发前或已存候选采用前撤销了被覆盖区间内某条工具调用的具体 `prepared` 资源读权
- **THEN** 前者返回 403 零写入；后者分别在派发前零发送或采用前零采用并收尾授权失败，原历史与既有压缩保持不变

#### Scenario: 在途手动压缩被显式取消
- **WHEN** 手动压缩摘要采样仍在途时提交会话取消，随后迟到的合法摘要候选返回
- **THEN** 停止决定优先，操作收尾为 `cancelled`，迟到候选不被采用，原历史与既有压缩保持不变
