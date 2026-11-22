# `core/tool/` — 工具执行门、证据持久化、有界投影与批次调度

`core/tool/` 负责模型工具调用（`ToolCall`）的全生命周期管理：服务级工具注册表与三级可见性求交、参数 JSON Schema 校验与大参数不可变附件持久化、串行与按 `maxConcurrentTools` 有界并发批次调度、原始证据落盘、有界模型投影格式化、内置 `read_artifact` 与 `end` 工具处理，以及 stdio MCP 客户端协议交互。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 之下，通过 `ToolChain` 结构化端口与会话提交边界协作：

- **“证据 → 投影 → 配对回执”单向流水线**：每个外部工具调用先在执行门内完成参数解析、权限复核与 `running` 派发标记落盘；宿主 `execute` 返回后，先将原始结果保存为不可变证据（内联或写入 `<stem>.artifacts/` 文件），再经纯函数 `toModel` 格式化为受 UTF-8 字节上限约束的模型可见投影，最后与 `call:<callRef>` 终态及对话 `tool` 回执消息同批提交。展示文本被截断时，该终态同时带上 `continuation`。
- **配对与收口保证**：在写入 `running` 派发标记前，运行时预先核算崩溃恢复（`recover`）收口批次所需的单行 JSON 字节数；若超出单批 1 MiB 上限则直接以 `not-executed / record-too-large` 拒绝派发，确保任何已落盘 `running` 的工具调用在崩溃或异常后都必定能写入配对回执。

## 核心能力

1. **工具注册表与三级求交（`registry.ts`）**：
   - 汇总本机注册工具与已连接 `McpToolSource` 的工具定义，提供 `resolveConversationTools` 按通道上限与对话声明计算有效用户工具集合。每个启用工具的对话面都有 `read_artifact`；`end` 只在调用方显式传入锁定完成工具时加入（调查与委派子对话）。委派协调工具 Schema 由委派装配另行放入。
2. **大参数一次解析与附件持久化（`arguments.ts`）**：
   - 将模型输出的参数 JSON 字符串解析并校验一次（上限 1 MiB，超出报 `tool-arguments-too-large`）。参数的内联上限是 64 KiB；超限的原参数用 `{argumentsRef, bytes}`、已准备参数用 `{preparedRef, bytes}` 引用会话附件。冷恢复时直接从该快照还原 `prepared`，绝不重复解析或重复拷贝大参数。
3. **串行与按 `maxConcurrentTools` 有界并发批次执行（`batch.ts`）**：
   - **批次纪律**：定义面上确有系统 `end` 时，它必须独占批次；与其他工具同批则整批以 `not-executed / invalid-batch` 拒绝。面上没有 `end` 时，该名字走普通 `tool-not-allowed` 配对，同批合法工具照常派发。
   - **执行分组**：当 `maxConcurrentTools = 1`（默认）时按序串行执行；当 `maxConcurrentTools > 1` 时，将连续的普通外部工具调用按上限切分为有界并发组同时派发，`read_artifact`、系统 `recall`、系统 `search_tools`、系统 `search_skills`/`load_skill` 与委派协调工具（`conversation_*`）均构成串行边界。并发组先一次性提交组内各调用的派发状态，待组内全部工具完成证据与投影后，按模型原始调用顺序一次性提交终态与配对回执。
   - **延迟目录**：`search_tools` 只认冻结 answer 上的系统 schema。它先复核搜索操作的当前 `read`，再从一次已发布注册表快照里取该 answer 的可发现上限；条目被拒绝就不参与匹配，授权不可确认则整次检索零交付。成功回执是完整 JSON `{status,matches}`，至多 5 项、2048 字节，并保存交付条目的 `tool-definition:` 与声明来源。同一次提交写入有序候选（含空命中）及其定义指纹；失败、未执行和明确拒绝不替换。它不执行目标、不刷新目录、不采样。下一次普通 answer 才按命中序试放完整 schema。
4. **原始证据、有界投影与 `read_artifact`（`evidence.ts`、`projection.ts`）**：
   - 原始证据的序列化结果超过 8192 字节时写入会话的 `artifacts/`，调用记录保留 `{artifactRef, bytes}`。不超过该上限的证据保持内联。
   - 展示文本不超过 8192 个 UTF-8 字节时，模型回执保持原样；证据已经外置时仍可在正文后附加 `[artifact:<digest>]` 行。
   - 展示文本超过 8192 字节时，回执是完整码点前缀、一个 LF 和两行标记：`[truncated model text; source=<kind>]` 与 `read_artifact({"artifactRef":"p1.<hex>","offset":<N>,"limit":8192})`，没有末尾换行。`N` 是前缀的 UTF-8 字节数，整份回执不超过 8192 字节。`kind` 为 `evidence`（展示字节与已有证据附件相同，复用该文件）或 `projection`（把该次展示文本的 UTF-8 按内容摘要另存，原证据保持原样）。内联原值不再因投影超限而被物化。
   - 产出 `call:` 记录在同一次提交里写入可选 `continuation`（`p1`、`kind`、`bytes`、`digest`）。`p1` 由 `producerRef` 从 sessionId、callRef 与 kind 推导，不是附件文件名；没有这条关联就不会发布续读标记。
   - `read_artifact({artifactRef,offset,limit})` 在所选路径、目标 conversation 的已提交调用及本批已 staged draft 中解析生产者：`p1.` 引用按 `continuation.p1` 精确解析（重复或矛盾报 `corrupt-session`），裸 64-hex 保持既有最早拥有者规则；不可寻址报 `artifact-not-found`（零宿主问询、零附件 I/O）。可寻址时依序复核 `read_artifact` 操作与原工具具体资源的当前 `read`（均携生产者冻结 sources）；两门通过后，`p1.` 按 `continuation.digest` 读字节并校验 SHA-256 与 `continuation.bytes`，文件缺失、长度或摘要不符报 `artifact-unavailable`（503，有界失败回执，零正文交付）。
   - `read_artifact` 成功页用专用编码直接生成完整可解析 JSON `{artifactRef,text,nextOffset,done}`，同时受 `limit`（1..8192 原始字节）与整份 JSON ≤ 8192 UTF-8 字节约束，保留 U+FEFF 码点，非尾页严格推进；不再走通用投影、不再截断、不产生页附件或 `continuation`。页证据内联 `{value: 页对象}`，并在成功页的 `call:` 记录持久 `producerCallRef`（裸引用与 `p1.` 读取均写入）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.ts](registry.ts) | 实现 `ToolRegistry`：管理全局工具注册、三级工具集合求交（`resolveConversationTools`）与模型可见工具 Schema 生成。`read_artifact` 的说明告诉模型：见到两行续读标记就用其中的参数调用，并用返回的 `nextOffset` 翻到 `done` |
| [schema.ts](schema.ts) | 实现工具参数与 `end` 候选的运行时 JSON Schema 校验器（支持 `type`、`enum`、`properties`、`required`、`items`、`additionalProperties`） |
| [arguments.ts](arguments.ts) | 实现工具已校验参数的 64 KiB 内联 / `.artifacts/<sha256>.json` 附件落盘、1 MiB 上限检查、冷重放还原，以及 `ownedRefs`（枚举单条调用对外暴露的裸引用与合法 `continuation.p1` 引用） |
| [evidence.ts](evidence.ts) | 实现工具原始证据的内联/不可变附件写入、展示文本的内容寻址复用或另存（`addressDisplay`）、`p1` 定位（`producerRef`）、SHA-256 与长度校验（`artifactBytes`、`continuationBytes`），以及内置 `read_artifact` 的保留 BOM、UTF-8 码点对齐与整页 ≤ 8192 字节 JSON 专用编码（`encodeArtifactPage`、`readArtifactPage`） |
| [projection.ts](projection.ts) | 实现工具输出的纯文本格式化与 UTF-8 字节有界截断（`boundedText`）。放得下的正文保持原回执；超长正文截到完整码点并接上两行续读标记 |
| [end.ts](end.ts) | 实现内置 `end` 工具的 Schema 构造与候选参数校验 |
| [discovery.ts](discovery.ts) | 按带有业务输入与轮次归属的请求恢复已准入工具，实现延迟目录的展示（`presentDeferred`）、系统 `search_tools` schema、一次快照内的排序和有界回执，以及候选准入（`admitDeferred`）。精确注册名优先，同分按注册名 UTF-8 字节序；用途可缩短，名称不截断。准入只追加放得下的完整 schema，并用 `Deferred tools:` 说明装入、预算落选、定义漂移和当前不可读。预算落选项留到下一次成功搜索。冻结时钉住当时的定义，刷新不能把已冻结请求交给同名新处理函数 |
| [skillTools.ts](skillTools.ts) | 系统 `search_skills` 与 `load_skill`。只认冻结 answer 上的 schema、`skillDisclosure` 和可加载 id；搜索只查快照元数据，加载只返回快照正文。完整 JSON 回执超过 8192 字节时以 `skill-too-large` 失败且不带正文。历史同名业务工具不因此变成系统工具。显式恢复只在结果未知、且该 turn 的冻结请求声明了对应系统 schema 时，用该调用已经提交的回执证据补上缺失配对并写回交付项 `skill:` 来源；没有这份证据就按结果未知收束，不重新搜索或加载。停止、取消和到期不采纳迟到正文 |
| [records.ts](records.ts) | 定义 `call:<callRef>` 结构与状态转换构造器。成功且截断的记录可带 `continuation`（`p1`、`kind`、`bytes`、`digest`），成功读页记录可带 `producerCallRef`，触发辅助合成的 `recall` 记录可带 `recallRequestRef`，成功的系统目录搜索可带 `discovery`（产生它的 requestRef 与有序候选指纹），成功的系统技能搜索可带 `skillHits`，均在 `parseCall` 中严格校验；缺少这些字段的旧记录仍按原样解析 |
| [batch.ts](batch.ts) | 实现 `runToolBatch`：协调输入树与单对话工具配额检查、串行与有界并发分组派发、收口字节预检、证据与投影流水线、显式 `send(artifactRef)` 的执行授权前归属预检，`read_artifact` 对本地 `p1.`/裸引用及同树已消费 `p1.` 交接的归属解析与专用成功页落盘（含 `producerCallRef`）以及 `end`/协调工具路由。系统 `recall` 只认冻结声明里的 `system: 'recall'`，作为串行边界并支持异步辅助合成，成功回执保持内联且不超过 4096 字节（含可选 `recallRequestRef`），额度耗尽/停止/期限/绑定漂移沿原有终态穿透；历史同名业务工具不因此获得该身份。`deferredDispatchFace` 只派发该请求冻结表上的直接工具和指纹仍相符的已准入延迟工具。普通工具在冻结归属存在时，向 execute 上下文和授权描述各附一份独立的 `submitter` 快照及 `sessionId`，并在该上下文上非枚举挂上 `recheckMcpDispatch`（只复查当前 signal、deadline 与 dispatch，不再授权）。该门自己检出的原 deadline 走批次既有的 deadline 关闭；保存的 stop 优先，宿主抛出的 `deadline` 不充当这个信号 |
| [mcp.ts](mcp.ts) | 封装对可选 peer 依赖 `@modelcontextprotocol/sdk`（`Client` 与 `StdioClientTransport`）的动态导入、工具列表/调用适配，以及仅由带断言调用写入的 `params._meta` 键；`recheckMcpDispatch` 是不进入包入口的私有派发门 |
