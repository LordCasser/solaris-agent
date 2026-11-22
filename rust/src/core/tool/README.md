# `core/tool/` — 工具执行门、证据持久化、有界投影与批次调度

`core/tool/` 负责模型工具调用（`ToolCall`）的全生命周期管理：服务级工具注册表与三级可见性求交、参数 JSON Schema 校验与大参数不可变附件引用化、串行与按 `max_concurrent_tools` 有界并发批次调度、原始证据落盘、有界模型投影格式化、内置 `read_artifact` 与 `end` 工具处理，以及可选 `mcp` 特性下的 stdio MCP 客户端协议交互。

## 架构位置与职责边界

本目录的父模块声明位于 [../tool.rs](../tool.rs)。本模块位于 [core/execution/](../execution/README.md) 之下，与 [session/](../../session/README.md) 的提交边界协作：

- **“参数校验 → 权限复核 → 证据落盘 → 有界投影 → 配对回执”单向流水线**：每个工具调用先解析并校验参数（宿主 `authorize` 看到的就是即将执行的已校验 `prepared` 值），复查停止决定与调用期资格守卫（`Qualification`）后派发执行；原始结果先保存为不可变证据（≤ 8 KiB 内联，超限内容寻址写入 `<sessionId>.artifacts/<sha256>.json`），再经 `to_model` 生成受字节上限约束的模型可见投影（每个结果只求值一次，之后才复查资格），最后与 `call:<callRef>` 终态及对话 `tool` 回执消息同批提交。业务成功回执的展示文本超过 8192 字节时，回执保留码点前缀和两行续读标记（一个 LF、`[truncated model text; source=<kind>]`、一个 LF、`read_artifact({...})`，无末尾换行），并在同一条 call 记录上提交 `continuation`（`p1`、`evidence`/`projection`、字节数、摘要）。`offset` 是前缀的 UTF-8 字节数，十进制位数算进切点，反复调整到前缀加标记不超过 8192。`p1.` 是 `p1`、session id、callRef、kind 以 NUL 分隔后的 SHA-256。展示字节与证据附件摘要相同时复用原文件，否则按摘要另存展示 UTF-8；放得下的回执与失败回执保持原样。重放 call 记录时缺省 `continuation` 保持旧语义，出现则必须是这四个键，否则按 `corrupt-session` 拒绝。
- **两档重放登记（`Replay::Safe` vs `Replay::Unsafe`）**：`Unsafe` 工具在进入宿主执行前先持久化 `running`（`dispatchStarted: true`）标记，确保中途崩溃后恢复时收敛为 `result-unknown` 而不盲目重放；`Safe` 工具在进入 `execute` 瞬间登记，支持安全重入。

## 核心能力

1. **工具注册表与三级求交（`registry.rs`）**：
   - 汇总本机工具与已连接 `McpToolSource` 的工具定义，按通道上限与对话声明计算有效用户工具集合。实际启用的用户工具或委派工具带上 `read_artifact`；只有调用方显式给出候选 schema 时才注入 `end`。主轮省略 `end`。
2. **参数校验与大参数唯一持久化（`arguments.rs`、`evidence.rs`）**：
   - 校验模型输出的参数 JSON 与根 `object` Schema，执行宿主可选 `parse` 转换（超过 1 MiB 立即以 `not-executed / tool-arguments-too-large` 拒绝）；超过内联阈值的原始参数或 `prepared` 快照写入内容寻址附件并以 `{argumentsRef, sha256, bytes}` 引用保存，消除历史与调用记录间的重复编码。
3. **串行与按 `max_concurrent_tools` 有界并发批次执行（`batch.rs`、`parallel.rs`）**：
   - **批次纪律**：启用 `end` 时它必须在批次中独占出现，若与其他工具同批出现则整批以 `not-executed / invalid-batch` 拒绝。未启用时（interactive 主轮）自发的 `end` 按 `tool-not-allowed` 配对，同批合法工具继续。强额度的独占/快捷只在 `end` 启用时识别。派发前先核算输入树共享的 `selection.maxToolCalls` 与对话级 `max_tool_calls`。
   - **有界并发分组（`parallel.rs`）**：当 `max_concurrent_tools == 1`（默认）时按序串行执行；当 `max_concurrent_tools > 1` 时，将连续的普通用户工具按上限切分为固定并发组（`read_artifact`、冻结声明匹配系统 schema 的 `recall` / `search_tools` / `search_skills` / `load_skill` 与委派协调工具 `conversation_*` 保持独立串行边界，且不附提交者；历史同名业务工具不因此成为屏障）。主回答的普通工具在 execute 授权与 ToolContext 上附同一份独立提交者快照。串行路径仅在有该快照时复查关闭、停止、settled 与原期限：一次在构造 `execute` future 之前，一次在同步回调（含 MCP 签发）返回之后、第一次轮询之前。并发组进入 execute 前复查停止；带有该快照时，在同步回调返回之后、第一次轮询之前再用同一窗口复查。回调期间停止或期限移过时丢掉尚未轮询的 future。没有提交者的路径不增加轮询前这次复查。并发组先一次性提交 `dispatchStarted: true` 与 `prepared` 快照，通过 `join_all` 并发等待执行完成后，按模型原始声明顺序一次性提交证据、投影与配对回执。
4. **内置 `read_artifact`、`end` 与 `search_tools` 工具（`read_artifact.rs`、`end.rs`、`discovery.rs`）**：
   - `read_artifact`：在当前分支与当前对话已提交历史（含同批更早已完成项）内解析原产出——`p1.` 引用按 `continuation.p1` 精确匹配（畸形、与 `evidence` 矛盾或同路径重复 `p1` 返回 `corrupt-session`；不可寻址或形状非法返回 `artifact-not-found` 且零问询、零 I/O），裸 64 位内容地址沿用最早拥有者规则。先问 `read_artifact` 操作权（携原产出冻结 `sources`），通过后再解原 `prepared` 快照问具体资源读权。两门通过后按 `continuation.digest` 与 `continuation.bytes` 核验字节完整性（缺失/摘要/长度不符返回 `artifact-unavailable` 503，零正文），以专用页编码直接生成完整 JSON `{artifactRef,text,nextOffset,done}`（同时满足 `limit` 1..8,192 与整份 JSON UTF-8 ≤ 8,192 字节双约束，起点向前对齐、终点完整码点、保留 U+FEFF），不走通用投影、不截断、不产新附件、不写 `continuation`，内联 `{value:页对象}` 并在成功页 call 记录写入 `producerCallRef`（重放时严格校验非空无空白、不自指且仅 `read_artifact` `succeeded` 记录可带）。工具说明要求模型见到两行续读标记时按其中参数调用，并沿 `nextOffset` 翻到 `done`。
   - 读取已消费的显式交接 `p1.` 时，`batch.rs` 以执行记录的根 `requestId` 核对输入树。中转子对话与父对话的每一页都绑定最初产出的 `callRef`。
   - `end`：只在调查与带 schema 的委派子对话启用。按锁定 schema 校验结构化结论，校验通过后作为该调查或 child 的显式完成信号提交。主轮不以 `end` 完成。
   - `search_tools`：仅凭冻结 answer 上的系统 schema 识别。校验唯一 `query`（trim 后 1–256 UTF-8 字节）与搜索操作 `read` 权限后，从当次已发布注册表快照取该 answer 的私有 `discoverableTools` 上限逐条核验 `tool-definition:<名>` 与声明来源的当前 `read`（拒绝条目静默跳过，授权未知整次 `authorization-unavailable` 零交付）；生成至多 5 项、≤2048 字节的完整 UTF-8 JSON `{status,matches}`（精确注册名优先，同分按名字节序；仅缩短描述不截断名称），落盘交付条目来源供再读复核；不执行目标、不刷新目录、不采样。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../tool.rs](../tool.rs) | 父模块声明与批次执行、闭合、`deferred_dispatch_face`、证据读取、附件归属解析助手（`continuation_owners`/`resolve_artifact_owner`）及注册表接口重导出 |
| [registry.rs](registry.rs) | 实现全局工具注册（拒绝系统保留名与重复名）、三级工具集合求交、模型可见工具 Schema 生成与工具来源提取 |
| [arguments.rs](arguments.rs) | 实现工具参数 JSON 解析、JSON Schema 校验、宿主 `parse` 调用与 1 MiB 大小限制检查 |
| [dispatch.rs](dispatch.rs) | 实现单次外部工具调用的 `authorize` 权限检查、`ToolContext` 构造与异步 `execute` 调用封装。主回答冻结请求有唯一 `submitterInputId` 时，普通工具的 execute 授权和 ToolContext 各附一份独立 `{namespace,id}`；read、系统工具与无该字段的请求保持原形状 |
| [evidence.rs](evidence.rs) | 实现原始证据与大参数的 8 KiB 内联 / `<sessionId>.artifacts/<sha256>.json` 落盘、展示字节按摘要复用或另存、`p1.` 生产者定位符、`owned_refs`（含合法 `continuation.p1`）、`continuation_bytes` 完整性校验与 `encode_artifact_page`/`read_artifact_page` 专用双约束 JSON 页编码 |
| [projection.rs](projection.rs) | 实现宿主 `to_model` 调用、`committed_session_id` 读取与 UTF-8 字节有界截断；超限成功回执附两行续读标记，切点按 offset 位数迭代并停在码点边界。放得下时不追加续读标记 |
| [receipt.rs](receipt.rs) | 实现 `call:<callRef>` 记录构造、`parse_continuation` 与重放期可选 `continuation`/`producerCallRef`/`recallRequestRef`/`discovery`/`skillHits` 严格校验、来源 `sources` 冻结、收口字节预检以及取消/崩溃时的未配对调用批量闭合（`stage_open_closures` 在 `result-unknown` 恢复时按已保存合法系统目录证据或系统技能回执证据补完配对而不重搜不重载，期限与取消优先于证据补完） |
| [batch.rs](batch.rs) | 实现 `run_batch`、`Batch` 与 `deferred_dispatch_face`：管理批次配额核验、启用时的 `end` 独占检查、`read_artifact` 的 `p1.`/裸引用归属解析与专用成功页落盘（`settle_read_artifact`）、仅凭冻结声明识别的系统 `recall` / `search_tools` / `search_skills` / `load_skill` 串行路由与有界内联回执落盘（`run_recall` 支持可选辅助合成与 `recallRequestRef` 持久化；`run_search_tools` 按已发布快照与当前 `read` 权限生成 ≤2048 字节目录回执并同批持久化 `discovery` 候选指纹与冻结来源；`run_skill_search`/`run_skill_load` 按冻结 `skillDisclosure` 与会话快照检索元数据或加载正文，受停止/取消/到期守卫保护并在 `skill-too-large` 保留 `skill:<id>` 来源；历史同名业务工具保留原身份）、按请求冻结名单与进程内钉/指纹校验构造派发表，以及串行执行循环与向 `parallel` / `delegation` 的分派 |
| [discovery.rs](discovery.rs) | 实现延迟工具发现的纯逻辑与进程内钉：系统 `search_tools` Schema、按交集隐藏延迟工具并按需注入 `search_tools`（`present_deferred`）、`query` 校验（`parse_query`）、目录排序与 ≤2048 字节回执（`rank_directory`/`directory_receipt`）、定义指纹（`definition_fingerprint`）、同 turn 已配对候选读取与后续预算收窄（`committed_discovery`）、按命中序试放完整 Schema 与 `Deferred tools:` 状态说明（`admit_deferred`/`apply_deferred_admission`/`discovery_status_text`）、进程内冻结钉（`pin_admission`/`pinned_tool`）及恢复期已保存目录证据补完（`saved_directory_receipt`） |
| [skill_tools.rs](skill_tools.rs) | 实现系统 `search_skills` 与 `load_skill` 的纯逻辑、schema 身份判定与恢复证据补完：只认冻结请求上的 `skillDisclosure` 与精确 schema（`declares_system_skill_search`/`declares_system_skill_load`/`turn_declares_system_skill`），历史同名业务工具不因此成为系统工具；`parse_query`/`parse_load` 严格校验参数形状；`skill_search` 仅在冻结元数据内按当前 `read` 过滤排序并受双预算与 5 项整项裁剪约束，`skill_load` 仅按冻结可加载集从会话快照返回完整 `{id, body}` 并在完整 JSON 超过 8192 字节时以 `skill-too-large` 失败且零正文；`saved_skill_receipt` 在 `result-unknown` 恢复时仅按已提交精确 `{items}`（同时写回 `skillHits` 与交付项 `skill:` 来源）或 `{id, body}`（同时写回 `skill:` 来源）补配对一次，无证据则按结果未知收束 |
| [parallel.rs](parallel.rs) | 实现 `max_concurrent_tools > 1` 时的连续普通工具分组并发准备、批量派发落盘、并发等待与按原序配对提交 |
| [read_artifact.rs](read_artifact.rs) | 实现内置 `read_artifact` 工具的参数边界核验并委托 `evidence::read_artifact_page` 完成已授权字节的完整性校验与双约束 JSON 页编码 |
| [end.rs](end.rs) | 实现内置 `end` 工具的 Schema 构造、候选参数校验与调查完成提示文本 |
| [mcp.rs](mcp.rs)、[mcp_tests.rs](mcp_tests.rs) | 实现可选 `mcp` 特性下的 `rmcp` stdio 客户端握手、工具列举与调用适配，以及 crate 内端到端测试。默认 `call_tool` 保持原 wire；`call_tool_with_submitter_attestation` 把宿主断言只写入 `tools/call.params._meta["dev.solaris-agent/submitter-attestation"]`，未实现该入口的客户端明确失败而不降级发送 |
