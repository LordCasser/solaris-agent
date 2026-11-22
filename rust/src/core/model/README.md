# `core/model/` — 逻辑模型请求冻结、Attempt 执行与计量观察

`core/model/` 管理单次逻辑模型请求（`requestRef`）的构建与冻结、输入级配置选择（`selection`）与技能正文注入、单次网络尝试（`attempt`）的生命周期与流式预览观察，以及上游模型失败诊断的脱敏过滤。

## 架构位置与职责边界

本目录的父模块声明位于 [../model.rs](../model.rs)。本模块位于 [core/execution/](../execution/README.md) 之下、[llm/](../../llm/README.md) 之上：

- **逻辑请求与网络尝试分离**：`build_request` 生成不可变的逻辑模型请求记录（固定完整目录身份 `providerId/modelId`、`wireModel`、三轴归属 `origin`/`purpose`/`owner`、窗口预算快照 `contextBudget` 与冻结消息/工具 Schema）；每次实际发送由 `run_attempt` 在该 `requestRef` 下创建带递增序号的 `Attempt` 记录。
- **单向脱敏闸门（`public_diagnostics`）**：作为写入持久 `Attempt` 记录与公开错误详情的唯一过滤门，仅放行形如 `{"upstream": {"type": "<合规token>"}}` 的受控标识，彻底剥离上游自由文本 `message`。

## 核心能力

1. **请求冻结、三轴归属与预算快照（`request.rs`）**：
   - 定义 `Sampling` 与 `Attribution { origin, purpose, owner }`，其中 `origin`（`generation` / `interactive-turn` / `investigation` / `loop-round` / `child-<kind>` / `manual-compaction`）、`purpose`（`answer` / `summary` / `ask` / `recall`）与 `owner` 正交标识本次采样的业务归属。
   - `build_request` 冻结请求载荷并先按未附技能正文的消息写入 `contextBudget`（`contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens`）。来源附上后，调用方用 `save_estimated_input` 改成实际发送投影的估值；`reestimate_budget` 只重算请求里已经写好的消息和工具。二者都不改 `modelBindingHash`。interactive 主回答可另存可选 `submitterInputId`（只引用输入 id），已采用压缩块的回答可冻结 `recallSynthesis`，新摘要请求可冻结 `summaryMaterialVersion`，`purpose = "recall"` 请求另存 `recallFor`（含 `callRef`、`answerRef`、查询参数、预算上限与全部实际候选定位，由 `parse_recall_link` 严格校验），启用延迟发现的回答请求另存私有 `discoverableTools` 上限名单与实际准入指纹 `admittedTools`，启用技能发现的回答请求另存私有 `skillDisclosure` 与 `catalogSkills`。`provider_request` 在技能正文出向副本上去掉 `submitterInputId`、`submitter`、`summaryMaterialVersion`、`recallSynthesis`、`recallFor`、`discoverableTools`、`admittedTools`、`skillDisclosure` 与 `catalogSkills`；`run_attempt` 仍只向协议复制 `wireModel`、消息、输出上限和工具。
2. **输入级配置换算、技能目录披露与正文注入（`selection.rs`、`skill_catalog.rs`、`skill_text.rs`）**：
   - `selection.rs` 将输入接纳时固定的 `selection` 换算为本次请求的 Provider 与模型目录项、输出限额、收窄后的普通工具集、预设系统前缀及 `skill:<id>` 来源。冻结请求续发前按原会话绑定范围解析完整 key，校验 wire 名和绑定指纹。旧记录缺少指纹时须匹配原执行位置的 Provider。
   - `skill_catalog.rs` 只在 interactive 主轮、workflow/loop 调查和受监督子对话的 `answer` 上按输入上限、当前 `read` 权限与双预算披露技能目录（排除已预选 `knowledge`）：小目录一次列全元数据并只注入 `load_skill`；放不下时给固定通用提示并注入 `search_skills`，后续 `answer` 仅按同 turn 最近一次已配对的成功系统搜索命中开放 `load_skill`；授权不可确认以 `authorization-unavailable` 拒绝，目录预算容不下最小搜索声明以 `skill-catalog-budget` 失败；W-05 替换请求直接继承并重放源请求冻结的 `skillDisclosure`；generation、direct、ask 与压缩摘要不走目录披露。
   - `skill_text.rs` 在派发前通过 `authorize_request_read` 复核冻结请求的完整 `sources`（含 `skill:<id>` 与已消费内部消息来源），并在发往协议层的出向请求副本末尾仅附加**当前输入自身预选**的 `SKILL.md` 正文（目录或中转携带的 `skill:` 标签只做读取授权，不自动展开正文，不回写污染持久化的冻结请求或对话历史）。`estimate_outbound` 对这份出向副本做输入估值，计入实际发送的技能正文、指令、历史和工具。
3. **流式预览、单次采样取消与累计用量观察（`observation.rs`）**：
   - `AttemptObservation` 在单次 `attempt` 运行期间维护实际启动标志（`started`）、单次局部中断与动态期限收紧 `watch` 通道（`interrupt` / `tighten_deadline`），并实时接收协议流产出的 `delta` 与 `usage` 事件：在短锁内按字段更新五项累计 Token 用量与已确认集合 `finalFields`，失效后丢弃迟到 `delta`/`result` 预览而保留排空用量，并在释放锁后无阻塞唤醒 `Session::watch` 观察流。
4. **单次 Attempt 发送与记录构造（`attempt.rs`）**：
   - `run_attempt` 在剩余截止时间（含运行期动态收紧的期限）与局部打断信号下发送一次；收到局部打断时非阻塞排空至多 64 条已就绪 `usage` 事件后返回 `ATTEMPT_INTERRUPTED`。未注入协议时，用冻结请求的完整 `model` key 在同一次路由选中的 provider 上精确取目录项，再把该项交给内置 Chat；对不上时返回 `implementation-incompatible`，不按 wire 名取第一条。注入的 `Protocol` 仍接收原来的 `{provider, payload, secret}`。两种路径发出的 wire `model` 都是冻结的 `wireModel`。随后校验流正常结束与有序 `text`/`reasoning` `blocks` 完整性；提供 `pending_attempt`、`succeeded_attempt`、`failed_attempt`、`cancelled_attempt_at`、`stopped_unknown_attempt` 记录构造器及 `public_diagnostics` 脱敏过滤。`request.rs` 的 `submitter_input_id` 在同一 `Turn` 累计至少两条已纳入外部输入时清空 `submitterInputId`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../model.rs](../model.rs) | 父模块声明，连接 `request`、`selection`、`skill_catalog`、`skill_text`、`observation` 与 `attempt` |
| [request.rs](request.rs) | 定义 `Sampling`、`Attribution`、`Purpose`（含 `Recall`）、`RecallCandidateLocator`、`RecallNext`、`RecallRequestLink`，实现 `build_request`、`parse_recall_link`、`reestimate_budget`、`save_estimated_input`、唯一外部输入判定 `submitter_input_id` 与出向剥离 `provider_request`（剥离 `submitterInputId`/`submitter`/`summaryMaterialVersion`/`recallSynthesis`/`recallFor`/`discoverableTools`/`admittedTools`/`skillDisclosure`/`catalogSkills`）。`build_request` 通过同一次目录解析得到的模型 key、Provider 和模型条目计算并保存私有 `modelBindingHash`。 |
| [selection.rs](selection.rs) | 实现输入选择解析 `apply`、冻结请求续发校验 `resolve_frozen`、`selector_of`、普通工具收窄及请求技能来源冻结 |
| [skill_catalog.rs](skill_catalog.rs) | 实现按输入上限、当前 `read` 权限与双预算的技能目录披露（`disclose_answer_skills`）及冻结 `skillDisclosure` 提示重放（`disclosure_prompt`，供 W-05 replacement 继承）；将披露与消费到的 `skill:<id>` 写入 `catalogSkills`/`sources` 而不触发展开正文 |
| [skill_text.rs](skill_text.rs) | 实现 `authorize_request_read`、`authorize_saved_skills`、`outbound` / `outbound_with_preselected`（仅按输入预选附加技能正文）与 `estimate_outbound`（同一投影的输入估值） |
| [observation.rs](observation.rs) | 实现 `AttemptObservation`：管理单次 `attempt` 的流式 `delta` 预览草稿、五项累计 `usage` 折叠与终态封存（`seal`/`discard`） |
| [attempt.rs](attempt.rs) | 实现 `run_attempt`、有序 `blocks` 校验、四类 `Attempt` 记录构造器与 `public_diagnostics` 脱敏闸门 |
