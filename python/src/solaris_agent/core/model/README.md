# `core/model/` — 逻辑模型请求冻结、Attempt 执行与计量观察

`core/model/` 管理单次逻辑模型请求（`requestRef`）的构建与冻结、输入级配置选择（`selection`）与技能正文注入、单次网络尝试（`attempt`）的生命周期与流式预览观察，以及上游模型失败诊断的脱敏过滤。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 之下、[llm/](../../llm/README.md) 之上：

- **逻辑请求与网络尝试分离**：`build_request` 生成不可变的逻辑模型请求记录（固定完整目录身份 `providerId/modelId`、`wireModel`、三轴归属 `origin`/`purpose`/`owner`、窗口预算快照 `contextBudget` 与冻结消息/工具 Schema）；每次实际发送由 `run_attempt` 在该 `requestRef` 下创建带递增序号的 `Attempt` 记录。
- **单向脱敏闸门（`public_diagnostics`）**：作为写入持久 `Attempt` 记录与公开错误详情的唯一过滤门，仅放行形如 `{"upstream": {"type": "<合规token>"}}` 的受控标识或固定的缺失 `aiohttp` 安装提示，彻底剥离上游自由文本 `message`。

## 核心能力

1. **请求冻结、三轴归属与预算快照（`request.py`）**：
   - `build_request` 写入正交的三轴归属：`origin`（`generation` / `interactive-turn` / `investigation` / `loop-round` / `child-<kind>`）、`purpose`（`answer` / `summary` / `ask`）与 `owner`（`{submissionId, turnId?, conversationKey?}`），并调用 `llm.estimate_input_tokens` 计算静态输入估值同批保存 `contextBudget`（`reestimate_budget` 供压缩替换请求在保持原窗口基准下重算估值）。传入的 provider 另写私有 `modelBindingHash`；摘要与压缩替换沿用源请求的同一哈希，不重算预算。
   - `exceeds_context` 在派发前按冻结的 `contextBudget`（窗口、输出预留、headroom；窗口为 null 则不检查）判断出向投影是否放得下。记录里缺的字段才退回目录窗口和请求的 `maxOutputTokens`。
2. **输入级配置换算与技能注入（`selection.py`、`skill_text.py`）**：
   - `selection.py` 将输入接纳时固定的 `selection` 换算为本次请求的模型目录项、输出限额、收窄后的普通工具集、预设系统前缀及 `skill:<id>` 来源，并通过 `attach_sources` 合并历史内部消息转述的 `sources`。显式模型是完整 `provider/model`：`route.py` 在当前绑定范围里取同一 `(provider, entry)`，调用方用这一对派发。已冻结请求在解析凭证前经 `route_persisted` 核对 wire 与 `modelBindingHash`；没有该哈希时，目录 Provider 必须仍是原载体的 Provider。
   - `skill_text.py` 在派发前通过 `authorize_request_read` 复核冻结请求的完整 `sources`，并在发往协议层的出向请求副本末尾附加已冻结的 `SKILL.md` 正文（不回写污染持久化的冻结请求或对话历史）。正文只展开该输入自己预选的 `skill:<id>`；仅作为目录或转述来源的标签仍只做读取复核，不注入正文。会话解析不到输入记录时，才沿用请求自身的 `skill:` 列表并剔除目录标签。`projected_input_tokens` 对这份出向副本估算输入，不计认证、地址或 HTTP 封装。出向副本去掉 `submitterInputId`、`recallSynthesis`、`recallFor`、`summaryMaterialVersion`、私有 `discoverableTools`（本轮隐藏的普通注册名名单）、`admittedTools`（本次冻结准入的指纹）、`skillDisclosure`（本次冻结的技能目录）与 `catalogSkills`（已披露的 `skill:<id>` 元数据来源），自定义协议和 provider 都看不到这些派发事实。
   - `skill_catalog.py` 决定一个 answer 的技能目录披露：从所属输入冻结的 `discoverableSkills` 上限剔除预选项后逐项按当前 `read` 过滤,不可确认即 503 零披露。小目录按声明顺序整份列出并只加 `load_skill`;超额改用固定搜索提示与 `search_skills`,相对同一基础请求的声明增量须装进 `catalogBudgetTokens`、完整输入估值须严格小于冻结窗口(双重约束放不下最小搜索声明即 `skill-catalog-budget`)。大目录的加载资格来自本 turn 最近一次已交付的系统搜索命中(空命中清空旧名单);目录标签与既往回执的 `skill:<id>` 进入 `catalogSkills` 只授权读取,永不展开正文。压缩替换沿用冻结披露的 `disclosure_prompt` 重投影,不借释放的窗口改成全量列举。
3. **单次 Attempt 发送、流式预览与累计用量观察（`attempt.py`）**：
   - 交互树的采样使用独立 asyncio 任务。`started` 在传输返回后保留至持久裁决；局部取消立即封住预览，在有限排空期内继续累计计量。父轮认领后的更早期限可重新设置正在采样的子任务定时器。
   - `AttemptObservation` 在单次 `attempt` 运行期间实时接收协议流产出的 `delta` 与 `usage` 事件：按字段更新五项累计 Token 用量与已确认集合 `finalFields`，折叠有序流式预览块（`preview`）与带递增 `sequence` 的最新增量（`last_delta`），并实时唤醒 `Session.watch` 观察流。
   - `run_attempt` 结合剩余截止时间与可选调用期资格检查（`qualify`）消费协议流，校验流正常结束与有序 `text`/`reasoning` `blocks` 完整性；提供 `pending_attempt`、`succeeded_attempt`、`failed_attempt`、`stopped_unknown_attempt` 记录构造器及 `public_diagnostics` 脱敏过滤。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出请求构造、Attempt 执行、`AttemptObservation` 与 `public_diagnostics` |
| [request.py](request.py) | 实现 `build_request`、`reestimate_budget` 与 `exceeds_context`；有 provider 时写入私有 `modelBindingHash` |
| [route.py](route.py) | 实现 `bound_pair`、`route_selected` 与 `route_persisted`：按完整 key 取绑定范围内的同一 provider 与目录项，并在发送前拒绝缺项、wire 不符或绑定哈希不符 |
| [selection.py](selection.py) | 实现 `selector_of`、`apply_selection`、`selected_tools`、`narrow`、`skill_sources`、`relayed_sources` 与 `attach_sources` |
| [skill_text.py](skill_text.py) | 实现 `authorize_request_read`、`authorize_skill_read`、`authorize_saved_skills`、`projected_input_tokens`（出向副本的输入估值）与 `outbound`（只展开输入预选的技能正文，并去掉 `submitterInputId`、`recallSynthesis`、`recallFor`、`summaryMaterialVersion`、`discoverableTools`、`admittedTools`、`skillDisclosure`、`catalogSkills`）；`source_read` 给出归一化的当前 `read` 三态 |
| [skill_catalog.py](skill_catalog.py) | 实现答案级技能目录披露决策：`disclose_answer_skills`（资格过滤、小/大目录模式与双重预算约束）、`disclosure_prompt`/`list_prompt`、`latest_skill_hits`（本 turn 最近一次已交付命中）与 `consumed_skill_tags`（既往已交付 `skill:<id>` 的来源闭包） |
| [attempt.py](attempt.py) | 实现 `AttemptObservation`、`run_attempt`、有序 `blocks` 校验、四类 `Attempt` 记录构造器与 `public_diagnostics` 脱敏闸门 |
