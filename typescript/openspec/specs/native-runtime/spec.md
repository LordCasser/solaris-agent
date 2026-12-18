# native-runtime Specification

## Purpose

规定 Solaris TypeScript SDK 的原生实现约束：存储引擎与提交顺序、事件循环与生命周期边界、11 相位异步 ReAct 与 5 泳道工具调度、模型协议适配、错误映射、依赖与打包边界、记录解释层与模块落点。共同功能、公开 API 字段、幂等、停止、冻结请求、旁路采样、选择性压缩、HITL 交互与恢复语义由根 OpenSpec 规定；本规格只说明 TypeScript/Node.js（>= 24）如何兑现它们，链接[根共享规格](../../../../openspec/specs/)，不复制行为条款，也不另行定义公开行为。

本规格按语言分层引用：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md)、[context-compaction](../../../../openspec/specs/context-compaction/spec.md)、[human-interaction](../../../../openspec/specs/human-interaction/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `typescript/src/`（ESM，包入口 `src/index.ts`，构建产物在 `dist/src/`），只交付进程内 SDK；HTTP/SSE 交付与身份认证归宿主应用。卷锁使用 Node.js >= 24 内置 `node:sqlite`，`storage/journalIndex.ts` 与 `storage/response.ts` 在 Windows 上跳过不支持的目录/只读 `fsync`。MCP 工具源在 `src/runtime/tools/mcp.ts` 内以动态 `import()` 按需加载可选 peer 依赖。

## Requirements

### Requirement: 已提交活动观察由Session持有
`Session` 实例（`src/session/session.ts` 与 `src/observation/watch.ts`）SHALL 统一持有全会话与各 `conversationId` 的已提交状态及实时流式活动总线，覆盖所有声明式 `Profile` 对话，不再按旧固定通道切分独立观察器。

#### Scenario: 单一 Session 总线同时分发根对话与子对话活动事件
- **WHEN** 宿主通过 `session.watch({ conversationId })` 订阅指定对话事件
- **THEN** `watch.ts` 从统一会话事件源按 `conversationId` 精确过滤投递且慢消费者有界缓冲彼此隔离

### Requirement: 显式主turn终态引用由storage可逆编码
任意 `Conversation` 轮次终态对已冻结模型响应与结构化提交结果的持久引用 SHALL 由 `src/storage/response.ts` 与 `src/records/conversation.ts` 统一执行两层可逆编码还原，不再区分旧 `generation` 或 `interactive` 专属终态外壳。

#### Scenario: 冷启动重放精确还原任意 Profile 轮次的最终响应引用
- **WHEN** 包含多轮对话与 `strict` 结构化输出的会话关闭后重新 `openSession`
- **THEN** 存储层可逆还原每轮最终采纳的模型响应引用与结构化输出对象

### Requirement: 工具声明在原批消费实际已采用响应
工具批次准入模块在持久化 `call:<callRef>` 记录时 SHALL 直接绑定当前 `Conversation` 轮次实际采纳并落盘的冻结 `assistant` 响应引用，统一适用于根对话与任意层级子对话。

#### Scenario: 工具调用记录精确回溯至产生该调用的冻结 assistant 响应
- **WHEN** 模型响应包含多个 `tool_calls` 并进入批次准入
- **THEN** 每条持久 `call:<callRef>` 均准确关联该已采用响应引用

### Requirement: 冻结payload的原assistant引用由storage两层还原

TypeScript SHALL 在 `storage/response.ts` 中复用原 message 校验，并将冻结 `request.messages` 第一层显式引用与 candidate 中原消息的全部 metadata 及 canonical 正文核对；新旧请求的来源 key/CID 须一致，旧 turn 不改绑新 owner。Journal 仍持完整逻辑批次，codec 先还原 canonical requests，再原消息／attempt，再嵌套消息并保原 change 顺序；物理只省 content/blocks，完整损坏尾不修补。范围与错误语义链接根[F11 冻结引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)，业务采用、原材料权限与 source 坐标全校验仍归 Session。legacy 无引用与深层业务 JSON 不递归处理；独立 codec fixture 与真实 producer 派发分别验收。

#### Scenario: 冻结请求按原消息身份还原
- **WHEN** request.messages 第一层携带显式 assistant 引用，candidate 原消息 metadata 与 canonical 正文一致
- **THEN** codec 按 canonical request、原消息/attempt、嵌套消息顺序还原并保持 changes 顺序；身份不符为损坏

### Requirement: 冻结逻辑assistant保原身份而端点仅投影wire字段
存储层（`src/storage/response.ts` 与 `src/records/runtimeEvent.ts`）SHALL 完整保留真实逻辑 `assistant` 消息的原始身份与原生 `role: 'event'` 运行事件载荷（严禁写入 `synthetic` 元数据标记或历史死字段 `kind`），而 `src/llm/projection.ts` 与三内置协议适配器在向外部端点投影 wire 载荷时仅输出协议合法字段（`compacted_context_anchor` 原文透传、其余 11 类事件封装为 `<runtime_event name="...">` `user` 块并保留有效图片，绝不向外部端点发出未声明的合成 `tool_calls` 或空白 `reasoning_content: ""`）。

#### Scenario: 投影包含原生运行事件的上下文至推理模型端点仅输出协议合法字段
- **WHEN** `protocol.ts` 为推理模型序列化含原生 `role: 'event'` `conversation_inbox_delivery` 的历史消息数组
- **THEN** 出站 JSON 将该事件投影为 `<runtime_event name="conversation_inbox_delivery">` `user` 消息，不合成虚假 `assistant(tool_calls)` 也不注入空白 `"reasoning_content": ""`

### Requirement: 摘要材料由context纯投影且reader复用
`src/runtime/context/units.ts` 与 `src/runtime/context/messages.ts` SHALL 以无副作用纯函数从同一分支快照构造压缩候选闭合单元投影与 `recall_context` 检索切片，保证压缩输入与召回读取共享完全一致的单元定界逻辑。

#### Scenario: 压缩输入单元切分与 recall_context 坐标还原逐条对应
- **WHEN** `units.ts` 派生出 `u_1..u_10` 并折叠 `u_2..u_4` 后由 `recall.ts` 读取 `u_2..u_4`
- **THEN** 召回精读还原的消息集合与压缩前 `u_2..u_4` 投影逐字一致

### Requirement: 主 steer 由 InteractiveSession 原提交者采用
主对话与任意委派子对话的 `steer` 指令均 SHALL 统一由对应对话驱动器在其下一个 `BoundaryCommit` 相位原子认领并合并更新 `liveBinding` 与分支历史，SHALL NOT 限定于主对话纯文本追加。

#### Scenario: 向活跃子对话提交带配置与消息的 steer 在下一步 BoundaryCommit 原子生效
- **WHEN** 子对话正在执行工具，宿主以子 `conversationId` 提交包含 `effort` 与 `message` 的 `steer` 指令
- **THEN** 子对话在当前工具批次封口后的 `BoundaryCommit` 单批落盘新 `liveBinding` 与用户消息并进入下一轮采样

### Requirement: 声明与宿主回调分离
`src/definitions/` 下的所有 `ProfileDefinition`、模型目录与工具 Schema 声明 SHALL 保持可做结构哈希计算的纯数据与显式函数槽位分离：模型凭证获取、自定义请求头、业务工具 `execute` 与 `CompletionPolicy.validate` 作为显式宿主回调注入，且不再包含任何 `Authorizer` 或 `Submitter` 鉴权回调槽位。

#### Scenario: 修改宿主工具闭包内部实现不影响未变纯声明的结构指纹校验
- **WHEN** 工具名称与参数 JSON Schema 保持不变，宿主重启进程并重新注入同签名 `execute` 函数打开会话
- **THEN** `src/surface/implementation.ts` 计算的声明指纹保持兼容，无需强制 `rebind`

### Requirement: 包根导出面与服务句柄
`@solaris/agent` 包根 `src/index.ts` SHALL 导出 `createAgentServer`、统一 `Session`、`Conversation`、`ConversationRegistry`、`ProfileDefinition`、`ToolDefinition`、`ServiceError` 及相关公开类型，不再导出 `GenerationSession`、`WorkflowSession`、`InteractiveSession`、`LoopSession` 或 `Principal` 类型。

#### Scenario: 外部 TypeScript 消费者仅从包根导入即可完成多对话编排
- **WHEN** 外部包通过 `import { createAgentServer, type ProfileDefinition } from '@solaris/agent'` 编译运行
- **THEN** TypeScript 严格模式类型检查与运行期调用全部通过，无内部私有路径泄漏

### Requirement: 宿主回调的同步与 Promise 边界
业务工具 `execute`、MCP 客户端调用、Provider 凭证解析与 `CompletionPolicy.validate` SHALL 统一支持同步值或 `Promise` 返回并在异步边界捕获异常映射为结构化诊断；所有内存索引读取与 `Journal` 提交前预检 MUST 保持纯同步无 `await` 间隙。

#### Scenario: 宿主工具抛出同步异常与返回 rejected Promise 具有一致错误封装
- **WHEN** 两个业务工具分别直接 `throw new Error('boom')` 与返回 `Promise.reject(new Error('boom'))`
- **THEN** 运行时均捕获并持久化结构化工具失败记录而不导致未处理异常崩溃进程

### Requirement: 工具注册与各层工具上限
`src/surface/snapshot.ts`、`src/runtime/context/registry.ts` 与 `src/runtime/context/selection.ts` SHALL 统一校验核心工具（启动 `mcpSources` ∪ `registeredTools`，严格 `group: 'default'`）、动态 `toolGroups`、`Profile.tools`（仅允许核心工具）以及子对话持久冻结的中性 `ConversationToolPool` 单调收窄边界，并在装配期拒绝任何与内置保留工具名（含 `submit_turn_output`、`ask_user`、`task_board`、`tool_changes_notice`、`conversation_*` 等）重名的注册项及跨组/重名冲突（`409 tool-name-conflict`）。

#### Scenario: 子对话装配期自动按父 toolPool 收紧可用业务工具边界
- **WHEN** 父对话 `toolPool` 为 `locked`（含 3 个工具）且子 `Profile.tools` 声明 5 个工具，或双 `dynamic` 对话按组通配符委派且未显式指定 `tools`
- **THEN** `registry.ts` / `selection.ts` 计算并持久冻结子对话 `toolPool` 为严格的父子边界交集（`locked` 为精确工具名交集，双 `dynamic` 同时物化 `allowedTools` 与规范化 `intersectGroupPatterns` 交集）

### Requirement: 延迟工具按冻结请求准入并按原名派发
`src/runtime/context/discovery.ts` 与 `src/runtime/context/request.ts` SHALL 在每次 `search_tools` 准入延迟工具后，于下一冻结请求中同时装入该工具的原始参数 Schema 与非空 `usagePrompt`，并在派发期按原注册名校验该工具属于当前冻结准入集。

#### Scenario: 准入后的延迟工具按原名派发并携带其 usagePrompt
- **WHEN** 延迟工具经 `search_tools` 准入后在下一轮被模型按原名调用
- **THEN** 请求组装包含其 `usagePrompt` 且派发器直接命中原 `ToolDefinition.execute`

### Requirement: 目录身份在装配期解析,请求冻结 model 与 wire
`src/runtime/context/selection.ts` SHALL 在服务装配期校验全部 `Profile` 引用的 `provider/model` 目录身份，并在每次模型请求冻结时持久记录逻辑目录键与协议 wire model 名，移除请求材料上的业务 `sources` 血缘数组字段。

#### Scenario: 请求冻结后持久化逻辑模型键与实际出站 wire model
- **WHEN** 目录映射逻辑键 `corp/fast` 到 wire 名 `gpt-4.1-mini` 并发起请求
- **THEN** 冻结请求同时保留 `corp/fast` 统计归属与 `gpt-4.1-mini` 出站协议字段

### Requirement: 普通工具组由原 Promise 驱动收束
`ConcurrentPool` 中的所有异步宿主工具执行均 SHALL 直接由其原始 `Promise` 完成回调驱动 `TurnScheduler` 槽位补位与 `SchedulingTurn` 事件合并窗口（配合可清理的合并窗定时器），SHALL NOT 使用固定间隔轮询器扫描在途状态。

#### Scenario: 工具 Promise 全部在聚拢窗内完成时立即唤醒闭合原序回执
- **WHEN** 同批 3 个普通工具在数毫秒内全部 resolve 且无后台遗留项
- **THEN** 原始 `Promise` 完成链直接触发 `0ms` 即时唤醒闭合唯一原序 `role: 'tool'` 回执，零多余定时器等待

### Requirement: 单事件循环拥有执行状态,提交就地串行
单个 `Session` 在 Node.js 进程内由单一事件循环实例独占持有内存运行态（`ConversationRegistry`、在途采样与调度器），所有持久状态跃迁 MUST 经 `Journal.append` 串行队列落盘并在同一回调链内原地同步 `adopt` 到内存视图。

#### Scenario: 多个子对话并发完成工具调用时按到达顺序串行写入 Journal
- **WHEN** 同一 `Session` 内 3 个活跃子对话在同一事件循环 tick 内几乎同时完成工具调用
- **THEN** 三次提交经 `Journal` 串行队列顺序 `fsync` 与同步 `adopt`，内存序号与磁盘行序严格一致

### Requirement: 普通输入的同步分支接纳
向任意未关闭 `Conversation` 提交新输入时，`src/session/branchAdmission.ts` SHALL 在同步预检帧内校验目标 `conversationId`、分支头兼容性与幂等 `operationId`，随后经单次 `Journal.append` 持久接纳，不再分支处理四套旧通道接纳逻辑。

#### Scenario: 分支头匹配时同步完成预检并单批落盘接纳输入
- **WHEN** 宿主向根对话或指定子对话提交带 `operationId` 的输入
- **THEN** 预检与持久接纳沿单一通用路径原子完成

### Requirement: interactive 的候选队列容量接纳
活跃会话的 `followUp` 待处理输入队列容量检查 SHALL 在接纳预检同步帧内按已排队条数上限（`maxQueuedInputs`）强制执行，超出上限时立即同步拒绝并返回 `queue-full` 结构化错误。

#### Scenario: 待消费 followUp 达到队列上限时同步拒绝溢出提交
- **WHEN** 会话排队中的 `followUp` 已满 `maxQueuedInputs` 上限，宿主继续提交新 `followUp` 指令
- **THEN** 接纳预检在写入 `Journal` 前立即抛出 `queue-full` 错误

### Requirement: 取消目标的捕获与原提交复查
执行 `cancel` 或 `interrupt` 时，运行时 SHALL 在同步帧校验当前分支与目标活跃轮次身份，并在单一串行提交边界落盘停止标记、待决指令处置与未配对工具收口回执，确保不会跨分支或跨轮次误伤新任务。

#### Scenario: 对话轮次已自然结束后迟到的定向打断安全处理
- **WHEN** 目标对话轮次已结束，迟到的空行为集 `interrupt([])` 到达
- **THEN** 同步预检识别无活跃轮次并以幂等 `noop` 返回而不产生错误篡改

### Requirement: 组合打断的分支绑定与可读幂等
携带行为集的 `Directive` SHALL 绑定当前活跃 `branchId` 与幂等 `requestId`；重复提交已落盘的 `requestId` 在通过 `read` 校验后直接返回原 `DirectiveReceipt`，显式传入过期 `branchId` 则拒绝为 `stale-branch`。

#### Scenario: 分支切换后旧分支绑定的指令请求被安全拒绝
- **WHEN** 会话已通过 `rewind` 切换至新分支，携带旧 `branchId` 的 `directive` 请求到达
- **THEN** 同步预检检出 `branchId` 失配并以 `stale-branch` 拒绝执行，新分支不受干扰

### Requirement: Journal 是批次落盘与内存发布边界

> 来源:旧 native-runtime「Node 文件提交与历史引用」;改写(删除候选 root、写集热校验与共享不可变树;新增损坏分级与尾修判据)。

存储引擎 SHALL 是每 session 一个追加式 JSONL 文件（按 `storage/layout.ts` 决定落点：默认 `'per-session-dir'` 为 `<sessionsRoot>/<sessionId>/<journalFile>`，`'flat'` 为 `<sessionsRoot>/<sessionId>.jsonl`，见 `storage/journal.ts`）,每批一行 `{version:1, seq, changes:[{id,value}]}`;不引入数据库承载业务记录、作为第二权威的独立索引或跨 session 日志。Journal MAY 另行发布由 canonical JSONL 重建、可整体删除的派生读索引;索引缺失、版本不识、前沿或摘要失配时 SHALL 整体回退到日志重放,不得部分采用或把索引当作提交权威。`Journal.append` SHALL 在写入前校验:批次非空、变更 id 匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]*$` 且非 `.`/`..`(不另设总长上限)、批内 id 唯一(违者 `invalid-change`),JSON 不可编码、含非有限数字或孤立 surrogate → `invalid-json`,单行超过 `MAX_RECORD_BYTES`(1 MiB)→ `record-too-large`/413。公开 requestId 的 1..128 字符限制 SHALL 仍由 `session/input.ts` 校验;Journal SHALL 保留调用方的 id 字面值,不解释 `input`/`rewind` 等前缀,内部组键不得消耗公开 requestId 的长度额度(共同合同见根 [session-service](../../../../openspec/specs/session-service/spec.md)「持久接纳与原 ID 去重」)。写入成功后 SHALL 才更新 `records` 与 `seq`;`writeSync`/`fsyncSync` 任一失败 SHALL 置 faulted,并以 `storage-failed`/503 拒绝本次及全部后续 append,不以旧内存快照继续确认成功。冷重放 SHALL 逐行校验 `version`、`seq` 自 1 连续与批次形状,UTF-8 解码失败或完整区域内任何坏行(含中间坏行)SHALL 以 `corrupt-session`/503 拒绝且不修改文件;末行缺换行符时 SHALL 先按完整批次判据尝试保留并补写换行,解析失败才 `ftruncate` 截断尾修。`session/session.ts` SHALL 只在 append 返回后 adopt。

#### Scenario: 批次追加抛错
- **WHEN** 写入或 fsync 失败,或只完成部分追加
- **THEN** 不发布本批记录与序号,调用方得到 `storage-failed`/503,该 Journal 进入 faulted,后续 append 一律拒绝

#### Scenario: 内容完整但缺换行的尾行
- **WHEN** 末行可解析为下一个合法批次(version/seq/changes 形状成立)且只缺换行符
- **THEN** 补写换行并 fsync 保留该批次,不当作撕裂写入截断,已提交终态不重跑

#### Scenario: 冷日志中间坏行
- **WHEN** 完整区域中间存在坏行,而其后还有合法行
- **THEN** 冷重放以 `corrupt-session` 拒绝整份日志,不跳过坏行、不按最终记录表掩盖中间损坏

#### Scenario: 派生读索引失配
- **WHEN** 派生读索引缺失、版本不识,或其前沿/摘要与 canonical JSONL 不一致
- **THEN** 打开整体回退为从日志重放,公开读结果与索引存在时逐字节相同;不修改日志、不采用部分索引

### Requirement: 批次确认以 fsync 为前提

> 来源:旧 native-runtime「Node 文件提交与历史引用」的落盘确认部分;迁移(措辞按持久句柄实现校准)。

`storage/journal.ts` 的 `Journal.append` SHALL 在一次调用内对打开的追加句柄完成 `writeSync` 整行 + `fsyncSync`,只有 fsync 返回后才 SHALL 发布 `records`/`seq` 并让调用方确认;确认 SHALL NOT 依赖后续 `close()` 刷新用户态缓冲。尾修补换行的路径 SHALL 同样 fsync。该约束只声明"完整字节落盘后才发布",不扩大为跨主机、分布式文件系统或目录项元数据的一致性保证。

#### Scenario: 确认后直接终止进程
- **WHEN** 接纳或完成结果已交付给调用方,进程未执行 close 即被 SIGKILL
- **THEN** 新进程从原数据目录找到完整批次,原输入与已完成结果不丢失、不重跑

### Requirement: 数据卷由 node:sqlite 独占事务锁定

> 来源:根 [数据卷单进程独占](../../../../openspec/specs/session-service/spec.md#requirement-数据卷单进程独占) 与旧 native-runtime「Node 数据卷 OS 独占锁」;升级支持声明式 `storage` 配置（中性默认 `.lock`、自定义锁名与布局、以及 `lockScope: 'volume' | 'session'` 双粒度排他锁）。

`createAgentServer` SHALL 先经 `storage/layout.ts` 严格校验可选 `storage` 配置（按 UTF-8 字节长度校验上限、拒绝未知键并携带 `field: 'storage'`、拒绝非法路径/Windows 设备名/保留名冲突/`flat` 下非默认 `journalFile`，一律以 `400 invalid-server-config` 在触盘前拒绝），再按 `lockScope` 取得基于 `node:sqlite` `DatabaseSync`（`timeout: 0` + `BEGIN EXCLUSIVE`）的非阻塞排他所有权（`storage/lock.ts` 的 `VolumeLock`，默认中性锁文件名 `.lock`），并执行零写入 `detectStorageLayoutMismatch` 探测（若 `'per-session-dir'` 下发现遗留 `*.jsonl` 扁平文件或 `'flat'` 下发现 `<sid>/journal.jsonl` 子目录，释放锁并以 `409 storage-layout-mismatch` 拒绝启动），随后才连接可选 `mcpSources`（失败时关闭已连接 MCP 并释放锁）：
- `lockScope === 'volume'`（默认）在访问任何 Journal 之前锁定 `<realpath(dataDir)>/<lockFile>` 并持有至 `AgentServer.close()` 或进程退出，busy/locked（errcode 5 或 6）或同进程重复取得 SHALL 映射为 `volume-already-open`/409（`details: { constraint: 'storage-owner' }`）；
- `lockScope === 'session'` 在 `createSession`/`openSession`/`deleteSession` 与无 `pointId` 的 `forkSession` 时仅锁定目标会话路径（`'per-session-dir'` 为 `<sessionDir>/<lockFile>`，`'flat'` 为 `<sessionsRoot>/<sid><lockFile>`（若 `lockFile` 以 `.` 开头）或 `<sessionsRoot>/<sid>.<lockFile>`），在 `session.close()` 单飞排空并关闭 Journal 后立即释放；冲突 SHALL 映射为 `session-already-open`/409（`details: { constraint: 'storage-owner', sessionId }`）；指定历史 `pointId` 的跨进程 `forkSession` SHALL 以 `Journal({ readOnly: true })` 零副作用读取源前缀而不抢源写锁；未打开会话的 `deleteSession` SHALL 以只读 `Journal` 核验 `session:meta.sessionId` 与 `pointReady` 静止态（未静止返 `409 session-busy`）；
- 大小写不敏感文件系统别名防线：服务在内存中维护基于日志底层文件身份（`statSync(..., { bigint: true })` `(dev, ino)`）的反向表，对已打开/删除中会话的大小写别名发起 `openSession` / `deleteSession` 返回 `409`；冷读取已关闭会话时若 `session:meta.sessionId` 与请求不符返回 `404 session-not-found`。

SQLite 文件锁在 POSIX 下按进程生效（锁文件属 SDK 内部资源，宿主进程不得直接打开或关闭）：同进程重复取得 SHALL 在打开任何句柄前由模块级 `realpath.native(dir) + '\0' + lockFile` `owners` 集合拒绝；POSIX 加锁前打开伴随生命周期的探测 fd 记录 `(dev, ino)`，`BEGIN EXCLUSIVE` 成功后复核 `statSync(lockPath)` `(dev, ino)`（失配回滚关闭并最多重试 8 次），且探测 fd 严格保持至 `database.close()` 之后关闭以防提前释放 POSIX `fcntl` 锁；目录创建、realpath、打开或事务的其他失败 SHALL 映射为不含底层 message 与路径的 `storage-failed`/503（`createDir: false` 且目录不存在时映射为 `404 session-not-found`）。`close()` SHALL ROLLBACK 后关闭数据库连接与探测 fd 并移出 owners（常规关闭保留锁文件；`deleteSession` 与失败回滚在持锁期间先原子重命名移除会话目录或扁平锁文件后再关锁清理，POSIX 下绝不在解锁后 `unlink` 原锁路径）。实现不声明跨主机或分布式文件系统语义。

#### Scenario: 同卷进程冲突与路径别名
- **WHEN** 一个进程已创建服务,另一进程以同一路径或其符号链接别名再次创建
- **THEN** 后者在打开任何 Journal 前得到 `volume-already-open`/409,既有日志字节不变

#### Scenario: 构造失败与异常退出
- **WHEN** 事务取得后构造阶段抛错,或持锁进程被 SIGKILL
- **THEN** 锁由 close 或操作系统释放,数据库文件保留,后续 owner 可取得所有权并沿冷重放恢复原记录

### Requirement: 提交不可取消,关闭按序收尾
一旦某次状态变更批次已进入 `Journal.append` 底层写入队列，外部 `AbortSignal` 或 `session.close()` SHALL NOT 中断正在进行的物理写入与 `fsync`；`session.close()` MUST 等待已在队尾的提交完成并对活跃 `Conversation` 执行有界收口后再释放文件句柄与 `VolumeLock`。

#### Scenario: 调用 session.close 时等待在途 Journal 写入完整落盘后再释放锁
- **WHEN** 某轮回执批次正处于 `fsync` 阶段时宿主调用 `await session.close()`
- **THEN** 该批次完整落盘并更新内存后才关闭底层文件描述符与 SQLite 锁

### Requirement: session 绑定 channel 与 owner,重开不自动恢复
`Session` 持久元数据（`session:meta`）SHALL 绑定 `sessionId`、schema 版本、实现兼容性哈希与宿主透明 `metadata`（不再绑定固定 `channel` 枚举或强制 `owner` 主体鉴权对象）；`openSession` 仅重放/水化持久状态而不自动启动未完成的采样或工具重跑。

#### Scenario: 重开崩溃会话仅还原状态而不触发网络请求
- **WHEN** 重新调用 `openSession` 打开含未决步骤的会话目录
- **THEN** 内存精确还原崩溃前最后一次 `fsync` 批次，网络请求计数为 `0`

### Requirement: 实现指纹与显式 rebind 的模块落点
`src/surface/implementation.ts` SHALL 基于会话实际使用的模型协议配置、`Profile` 完成门 Schema 及注册工具签名计算确定性哈希（不再按通道分桶），并由 `Session.rebind` 在全会话对话静止边界执行 CAS 更新。

#### Scenario: 新增未被当前会话引用的全局 Profile 不破坏既有会话指纹兼容性
- **WHEN** 宿主在服务配置中新增一个全新具名 `Profile` 并重新打开仅引用旧 `Profile` 的既有会话
- **THEN** 既有会话兼容性检查保持通过，可直接继续交互

### Requirement: 工具批并发上限的声明与 session 快照
通道声明的 `maxConcurrentTools` 与单一模型 `toolScheduling`（`serialTools`）SHALL 纳入通道实现指纹并在会话创建时持久快照并发上限，供运行期与崩溃恢复一致沿用。

#### Scenario: 会话重开恢复时按持久快照并发上限与通道指纹校验收口
- **WHEN** 配置 `maxConcurrentTools = 4` 与 `toolScheduling: { serialTools: ['bash'] }` 的会话中断后重新打开执行 `recover()`
- **THEN** 恢复逻辑校验证明实现指纹兼容并按快照收口全部未决调度批次记录

### Requirement: 委派以显式载体与持久 ToolCall 推进
八个正交协作工具（`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`）在 `src/runtime/collaboration/` 中均 SHALL 通过持久 `call:<callRef>` 与 `delegation:<callRef>` 记录驱动状态演进，确保进程重启与 `recover()` 时不重复派生子对话、不重复委派、不重复投递信箱消息。

#### Scenario: 重放已落盘的 conversation_spawn 与 conversation_send 工具记录零重复副作用
- **WHEN** 包含已完成 `conversation_spawn` 与 `conversation_send` 的会话重开并执行 `recover()`
- **THEN** 注册中心与目标信箱精确保持单份子对话与单份投递记录

### Requirement: 同树等待从原 ToolCall 派生无环依赖
`src/runtime/collaboration/waitGraph.ts` SHALL 在 `turnScheduler.admitBatch` 的同步准入帧内基于活跃等待边执行有向图可达性检测（覆盖 `conversation_observe(wait=true)` 与同步 `conversation_ask`），成环立即同步返回 `deadlock-detected` 错误回执，并在 `try ... finally` 中保证等待边随任意四类唤醒源（含外部宿主 `steer`/`interrupt`/`cancel`）100% 释放。

#### Scenario: 宿主 steer 唤醒观察者后等待边立即从 waitGraph 移除
- **WHEN** `A` 挂起等待 `B` 期间收到宿主 `steer` 唤醒，随后 `B` 反向调用 `conversation_observe({ targetId: 'A', wait: true })`
- **THEN** 因 `A -> B` 边已在唤醒时同步清理，`B -> A` 合法获准而不误报死锁

### Requirement: 已提交工具事实按归属绑定读取
`src/session/facts.ts` 与 `src/observation/facts.ts` SHALL 直接从内存已提交索引按 `sessionId`、可选 `conversationId` 与分支路径同步投影工具事实，移除 `src/session/factRead.ts` 中的异步三态宿主授权门。

#### Scenario: 同步或轻量调用工具事实查询零宿主鉴权回调开销
- **WHEN** 宿主分页读取某子对话的已提交工具调用列表
- **THEN** 直接从内存索引返回确定性分页结果，不触发任何外部授权函数

### Requirement: 工具参数与证据的唯一持久副本

> 来源:旧 native-runtime「Typed model-content blocks and durable responses」的参数持久部分;改写(阈值按新树常量校准,并在 `0.15.0` 解耦 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 历史回放预算与 `call:<ref>.rawArguments` 64 KiB 外置边界)。

`call:<ref>.rawArguments` 序列化后超过 `ARGUMENTS_INLINE_BYTES`(64 KiB)时,`runtime/tools/arguments.ts` SHALL 将 call 记录里的 `rawArguments` 替换为 `{argumentsRef, bytes}` 标记(`referenceArguments`),全文唯一副本写入 `<sessionId>/artifacts/<sha256>.json`;prepared 快照超限同样引用化为 `{preparedRef, bytes}`(`referencePrepared`)。同时 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 由 `selectMessageToolArguments` 独立预算:单调用未超大且 `serializedInnerJsonBytes <= 262_144`(256 KiB)且整批在 `min(393_216, max(0, 896 KiB - fixedCommitOverhead))` 内时原样保留完整参数供后续模型回放,超限或 `> 1 MiB` 降级为合法紧凑 JSON 摘要(Tier-1 `<= 8,192` 序列化字节或 Tier-2 最小摘要)。派发前 SHALL 预检原文与 prepared 序列化均不超过 `ARGUMENTS_MAX_BYTES`(1 MiB),超出即以 `tool-arguments-too-large` 收束该调用(`not-executed`、零外部动作、不询问宿主授权):原文越界在 `runOne` 于定义查找之前拒绝,`parse` 放大出的 prepared 越界在授权之前拒绝且 `prepared` 持久为 `null`,两种拒绝都不写越界那份文件,而已成为事实的原文仍按引用持久(`callBase` 的 `referenceArguments`)。证据 SHALL 由 `runtime/tools/evidence.storeEvidence` 在 `INLINE_EVIDENCE_BYTES`(8 KiB)以内内联 `{value}`,超限写同一 artifact 目录并记 `{artifactRef, bytes}`;artifact 写入 SHALL 幂等、以 sha256 复核读取,写失败为 `storage-failed`/503 而不伪装成参数非法。`readArtifact` 分片 SHALL 在 UTF-8 字符边界前进,无法前进的分片报 `invalid-arguments` 而非返回空页。`read_artifact` SHALL 核对本对话已提交或本批先行调用拥有的引用；`p1.` 亦可凭当前分支、同一输入树内本对话已消费的显式交接定位最初生产者，不可寻址即 `artifact-not-found`/503 且零授权问询。

#### Scenario: 超大参数只存一份且 200 KiB 历史原文保真回放
- **WHEN** 模型给出 200 KiB 合法 JSON 的 `rawArguments`,且 `parse` 放大出另一个超 64 KiB 的 `prepared`
- **THEN** `call:<ref>` 记录里出现唯一 `argumentsRef` 与 `preparedRef` 标记且两个全文各在 artifact 目录存一份,`conv:<cid>:msg:<idx>.toolCalls[].arguments` 原样保留 200 KiB 完整参数供下一轮模型回放,批次仍不超过 1 MiB

#### Scenario: 超过派发前界的参数
- **WHEN** 原文或 parse 后的 prepared 序列化超过 1 MiB
- **THEN** 该调用 `not-executed`/`tool-arguments-too-large`,不写参数文件、不调用宿主 execute,且消息历史中的对应参数降级为合法紧凑 JSON 摘要(`_argumentsOversized: true`)

### Requirement: 协议解码分离正文与推理

> 来源:根[完整响应合同](../../../../openspec/specs/session-service/spec.md)与[F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)；协议内容、Session 原结果采用和逐项消息引用接线分别由原模块承担。

`llm/protocol.ts` SHALL 把 `delta.content` 与 `delta.reasoning_content` 解码为有序 `ContentBlock`(`text`/`reasoning`):同帧正文先于推理,相邻同类 block 就地合并,`ModelResult.text` 只含正文;summary、signature、encrypted 等其他 provider 字段 SHALL NOT 被猜成文本。`runtime/execution/sampling.succeededAttempt` SHALL 保存已校验的完整有序 blocks，由 Session 将其与原 request.result 同批采用；`wireInput` SHALL 将输入 assistant blocks 的实际 reasoning 回送为 `reasoning_content`，不混入正文或业务 output。conversation 消息生产者与 `runtime/context/messages.ts` 的完整引用接线分别按 [F11 tasks](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)验收；已接线的路径须保留原 blocks 和身份，旧无引用历史不补造推理。正文、推理与工具参数文本的 UTF-8 字节 SHALL 受语义上限约束,传输层读取字节 SHALL 另受传输上限约束,二者独立计量;公式与错误码见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。未声明 `streamByteLimit` 时传输上限用该公式;声明值须为正整数且不超过 64 MiB,只替换传输上限。单个 SSE 帧及其未完成残留超过 1 MiB 时以不可重试的 `ModelError('model-stream-too-large')` 结束,语义超限为不可重试的 `ModelError('model-output-too-large')`。

#### Scenario: 混合正文与推理流
- **WHEN** provider 在分片或同一帧内交错发送 `content` 与 `reasoning_content`
- **THEN** result 的 blocks 按到达顺序保留两类内容，`text` 只含正文；原成功 attempt 与 request.result 保存同一完整逻辑内容，消息引用及下一轮历史的实际接线按 F11 独立任务验证

#### Scenario: 未提供 reasoning
- **WHEN** 正常响应只有 `content` 或不含任何推理字段
- **THEN** blocks 只含 text 或整体省略,不合成空白或推测的推理

### Requirement: 模型协议是可注入的异步适配边界
`src/llm/types.ts` 与 `src/llm/protocol.ts` SHALL 为所有 `Conversation` 的主采样、旁路 `sideband` 与辅助合成提供统一的可注入模型传输适配接口，支持流式文本/推理块解码与传输确认回调。

#### Scenario: 注入自定义测试模型适配器即可驱动完整多对话树测试
- **WHEN** 单测注入确定性内存流式模型适配器运行父子多对话协作
- **THEN** 主推理与子对话完全通过该统一协议端口交互，零真实外部网络依赖

### Requirement: 默认 Chat Completions 的发送、凭证与失败分类

> 来源:旧 native-runtime「模型客户端替换的单次发送保真」;改写(改为记录当前 fetch 实现的连接与分类约束,删除候选 SDK 评估场景)。

`llm/protocol.ts`（经 `llm/httpTransport.ts#postSseRequest`）SHALL 每次 `stream` 只发一个 HTTP POST（地址由 provider 的 `endpoint.url` 直接指定，或由 `baseUrl` 解析 `chat/completions`，再按根合同编码 `endpoint.query`），直连走 `fetch(..., { redirect: 'manual' })`、代理经 `node:http`/`node:https`/`node:tls` 且同样不跟随 3xx，使 3xx 落入分类表而不是被跟随或伪装成传输失败，不维持跨请求连接池、不设自有超时。声明期有效性 SHALL 由 `definitions/provider.httpUrl` 承担根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)「baseUrl 声明期基本有效性」,其字符级取值集是本语言实现决定:先以**原始串**判定 C0/空格、反斜杠与 DEL、U+0080–U+009F、NBSP、非法百分号转义(`%(?![0-9a-fA-F]{2})`)、任何位置的 `?`/`#`、scheme 后缺非空 `//authority`(`RAW_AUTHORITY`)与 authority 内任何 `@`(含空 userinfo),最后才 `new URL` 判 scheme 与端口/主机字面量;合法地址 SHALL 原样保留供协议组合,不重序列化、不小写化、不百分号编码——被 WHATWG 修复过的空 query/fragment/userinfo 在解析结果里已无法与"从未声明"区分,因此这些判定不能改在解析后进行。协议层按根合同合并 `endpoint.headers`；认证 SHALL 只用本次 `ModelRequest.secret` 生成 `auth` 选择的单头，SHALL NOT 缓存或复用前一请求的认证头或 cookie。失败 SHALL 先在读取错误体前对真实 HTTP `429`/`503` 解析首条 `Retry-After`（非负整数秒数饱和钳位或严格 RFC 7231 IMF-fixdate 仅 GMT，钳位 `<= 300_000 ms`），再有界读取错误体的 `error.code`/`error.type`（首块、不超过 8 KiB，正文本身不持久化也不外泄）按状态归类：`context_length_exceeded`/`context_overflow` → `context-overflow`（不可重试，剥离 `retryAfterMs` 与 `transport`），401/403 → `model-auth`（不可重试），429 → `rate-limit`（可重试，`details` 含 `status: 429` 与可选合法 `retryAfterMs`），≥500 与发送期异常 → `transport`（可重试），其余非 2xx（含代理 HTTP `407`）→ `invalid-request`（不可重试，`details === undefined`），2xx 非 SSE → `invalid-stream`（`{ status, code? }`）。取消与期限 SHALL 原样传播为 `AttemptAborted`，不归入 `transport`；流的 `finally` SHALL `cancel` 并释放 reader。重试裁决 SHALL 由 `runtime/`（`modelRetry.ts` / `execution/sampling.ts` / `sideband.ts` / `execution/builtins.ts`）执行。`transport` 的每条归并（发送期异常、真实 HTTP ≥500、SSE 与非 SSE 正文命中 transport 词表、这两处错误对象内嵌的 5xx、读流期间非 `ModelError`）SHALL 通过 `llm/transportDiagnostics.ts` 构造并钳位有界无散文 `TransportDiagnostic`（`source` 取自 7 枚举、`elapsedMs` 钳位 `0..=86_400_000`、`bytes?` 钳位 `0..=67_108_864`、`status?` 仅在真实 HTTP 5xx 与两类 embedded 来源取 `500..=599`）并直接挂入 `ModelError.details.transport`；**默认 sink SHALL 为无操作 no-op（零 `stderr` / `fd 2` 字节输出）**，仅在测试显式调用 `installTransportDiagnostics(sink)` 时转发给收集器；SHALL NOT 含响应体、帧、`error.message`、异常栈、URL、header、凭证、token 原文或 `Error.name`。

#### Scenario: 多请求使用不同凭证
- **WHEN** 同一协议实例先后或并发处理不同 BYOK 请求
- **THEN** 每次只发送自身凭证的 header,不继承前一请求的认证头

#### Scenario: provider 返回重定向
- **WHEN** `baseUrl` 指向会 302 的服务
- **THEN** 该 3xx 按 `invalid-request` 分类为配置错误(不可重试),不跟随跳转也不报成传输故障

#### Scenario: 传输失败的结构化脱敏归因与默认零 stderr
- **WHEN** 一次内置协议调用因发送失败、真实 HTTP 5xx、SSE 或非 SSE 的 transport 词表、错误对象内嵌的 5xx、或读流异常归为 `transport`
- **THEN** 进程默认 `stderr` / `fd 2` 写入 0 字节；返回的 `ModelError` 为可重试 `transport` 且 `details.transport` 包含经钳位的有界无散文归因（`source` 区分 7 类来源且内嵌状态不记成真实 HTTP 状态）；模块内测试 seam 可选收集相同结构化诊断
- **AND** 非 `transport`、主动取消与 deadline 不触发传输诊断

### Requirement: attempt 是唯一计量事实,混键在读取边界裁决
`src/records/attempt.ts` 与 `src/observation/usage.ts` SHALL 以持久 `attempt` 记录作为唯一 Token 计量事实源，按 `conversationId`、模型与用途（`turn | sideband | probe | compaction | recall`）聚合，保持旧历史混合字段名在读取投影边界向后兼容归一。

#### Scenario: 汇总含主轮与辅助用途的会话计量精确对齐各 attempt 记录之和
- **WHEN** 会话内产生多次不同用途的模型调用后读取 `session.getUsage()`
- **THEN** `totals` 与 `byConversation`、`byPurpose` 严格等于底层唯一 `attempt` 集合的精确折叠

### Requirement: usage 固定物理快照与当前交付权限
`session.getUsage` SHALL 在单次同步调用栈内固定当前最新已提交 `commitSeq` 物理快照并直接返回聚合统计，移除旧 `src/core/surface/usageScope.ts` 中基于业务主体读权的逐项过滤逻辑。

#### Scenario: 并发采样进行中调用 getUsage 获得自洽的单一时刻快照
- **WHEN** 后台仍有新采样流式进行时调用 `getUsage()`
- **THEN** 返回对象中的所有分组小计均精确对应同一个已提交 `commitSeq`

### Requirement: surface 只交付同步纯投影
`src/observation/` 下的全部视图构造函数 SHALL 保持无副作用、无 I/O、无异步宿主鉴权等待的纯函数投影，接收内存不可变快照并输出公开只读 DTO。

#### Scenario: 高频轮询会话状态摘要零磁盘写入零异步阻塞
- **WHEN** 宿主连续多次读取会话与对话状态视图
- **THEN** 每次读取均直接从内存快照同步构造返回且 `commitSeq` 不变

### Requirement: activity 同步固定所选路径与实际运行态
`src/observation/activity.ts` SHALL 从同一事件循环时刻的 `ConversationRegistry` 持久分支快照与内存活跃运行态（当前相位、流式缓冲与在途工具摘要）同步合成对话活动视图，不再受 `sources` 撤权遮罩或固定通道分支影响。

#### Scenario: 活跃对话活动视图同时一致反映分支 head 与当前执行相位
- **WHEN** 对话正在执行工具批次时读取其活动快照
- **THEN** 快照同步返回一致的当前 `branchId`、`head` 与活跃工具计数

### Requirement: Session 工具事实页由原路径与原 producer 当前读取限定
工具事实分页查询（`src/observation/facts.ts`）SHALL 按指定分支祖先路径与真实原生产 `callRef` 确定性切片排序，移除原生产者当前主体读权复核。

#### Scenario: 分支切换后指定游标稳定翻页读取历史工具事实
- **WHEN** 按固定分支游标连续翻页读取超过单页上限的工具调用记录
- **THEN** 各页无重无漏覆盖该分支路径上的全部已提交工具调用

### Requirement: Session 原请求预算只读数字快照
`src/session/context.ts` 与 `src/observation/context.ts` SHALL 直接返回指定 `Conversation` 最近一次冻结请求或当前窗口的只读数字预算快照（含系统层、工具层、历史投影层与剩余输出空间），移除主体授权前置拦截。

#### Scenario: 直接读取指定子对话的当前上下文窗口占用数字快照
- **WHEN** 宿主查询子对话 `C1` 的上下文预算快照
- **THEN** 立即返回各分层字节/Token 估算值与窗口比例

### Requirement: Session 单项 InputView 固定原生版本与当前材料资格
`src/session/input.ts` 与 `src/observation/inputs.ts` SHALL 按 `operationId` 返回固定绑定提交序号与所属 `conversationId` 的只读输入进度视图，不再执行原材料业务主体资格重检。

#### Scenario: 查询已完成的输入操作 ID 稳定返回最终轮次关联视图
- **WHEN** 输入对应的对话轮次已完成收敛后按 `operationId` 查询
- **THEN** 返回包含所属 `conversationId`、`turnId` 与完成状态的稳定视图

### Requirement: Session InputView 列表固定全物理接纳序并逐页授权
`src/session/inputList.ts` SHALL 按 `SessionJournal` 物理接纳顺序提供固定上界（1–200，默认 50）的稳定游标分页，移除逐页回调宿主鉴权函数的开销。

#### Scenario: 新输入持续到达期间旧分页游标保持原接纳顺序不漂移
- **WHEN** 获取第 1 页游标后会话又接纳了 10 条新输入，继续用原游标拉取第 2 页
- **THEN** 第 2 页紧接第 1 页末尾物理序号返回，不发生跳项或重复

### Requirement: Session 工具原值按严格 UTF-8 字节位置分片
`src/session/toolValue.ts` 与 `src/runtime/tools/projection.ts` SHALL 对任意 `Conversation` 的工具参数与结果产物按严格 UTF-8 码点安全边界执行字节分片读取，不再排除任何特定对话配置。

#### Scenario: 包含多字节中文字符与 Emoji 的大产物分片边界零乱码截断
- **WHEN** 分片边界恰好落在 4 字节 UTF-8 字符中间时调用字节分页读取
- **THEN** 分片器自动对齐至完整码点边界并返回精确下一次续读偏移量

### Requirement: timeline 记录形状与可重建派生索引
`src/records/timeline.ts` 与 `src/storage/journalIndex.ts` SHALL 在会话级统一维护不可变时间线分支树（`branch:<branchId>`、`node:<nodeId>`、`point:<pointId>`、`current`）与安全点，并将全部 `conversation:<cid>` 及 `conv:<cid>:*` 记录纳入派生索引生成文件（当前 `INDEX_VERSION = 7` / `VALIDATION_FAMILY = 'journal-dense-v7'`）与 `stateDigest` 校验折叠；任何索引缺失或校验失配 MUST 自动回退至 canonical JSONL 全量重放，公开读取结果逐字节等价。

#### Scenario: 删除派生索引目录后重开多对话会话公开读取逐字节一致
- **WHEN** 手工删除会话派生索引目录（默认 `<sessionDir>/index/` 或扁平模式 `<session>.index/`）后重新 `openSession`
- **THEN** 存储层自动回退全量 JSONL 重放，所有对话分支、历史与状态与删除前完全一致

### Requirement: session History 固定版本与稀疏消息

`src/session/session.ts`、`src/session/inspector.ts`、`src/storage/secondaryIndex.ts` 与 `src/observation/{views,facts,artifacts}.ts` SHALL 满足根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的固定分支读取与跨分支隔离合同：
1. 在同步帧内按全日志 `checkedTimeline` 解析 `branchId`/`head` 与谱系可见提交序号集合（含按分支起始序号区间映射的无时间线节点会计提交），通过 `LazyBranchView` / `SecondaryMetaIndex` 按需提取各 `conversation:<cid>` 对应的 `conv:<cid>:msg:<index>` 记录并按物理 `index` 升序返回；物理完整性对照全日志密集消息与配对校验，不把分支稀疏间隙视为损坏；
2. 公开消息查询（`Session`/`ConversationHandle`/`SessionInspector` 的 `messagesPage` 与 `messageSummaries`）直接基于内存索引与按需浅读交付，不再经逐页 IAM 授权门（`session.read`/`checkTool('read')`）；已冻结 payload 不从 `current` 重建，私有摘要或尝试提示词不被当作消息；已采用压缩视图的模型投影由 `runtime/context/messages.ts` 提供而公开历史保持原文；
3. 产物读取（`read_artifact` 工具与宿主只读 `readArtifact`/`artifactSource`）严格在目标分支谱系可见调用/消息范围内核验归属与 SHA-256 完整性，拒绝孤儿或跨分支兄弟产物引用。

#### Scenario: 稀疏分支页保持原物理身份
- **WHEN** A4 已提交后从 A3 建 B 并追加 B 输入，调用方在切换或冷开后按分支 A 或 B 查询 `messagesPage` 与 `messageSummaries`
- **THEN** 各分支严格按自身谱系可见提交集合返回原物理 `index` 与内容，不把 A4 或后续 B 混入对端分支、不因视图间隙报损坏

#### Scenario: 跨分支产物与兄弟分支历史严格隔离
- **WHEN** 分支 B 共享分支 A 的前缀，分支 A 在分叉后产出新的外置产物与消息
- **THEN** 在分支 B 查询 `artifactSource`/`readArtifact` 或通过工具读取仅属分支 A 的产物引用时均被拒绝为 `artifact-not-found`，不泄漏兄弟分支数据

### Requirement: records 从固定快照派生 answer step 闭合前缀
`src/records/closure.ts` 与 `src/runtime/context/units.ts` SHALL 从固定的分支提交快照确定性识别最后一个完整配对闭合的 `ContextUnit` 序号 `snapshotSeq`，排除任何尚未写入全部 `role: 'tool'` 回执的在途批次。

#### Scenario: 存在未配对在途批次时闭合边界精确停在上一完整单元
- **WHEN** 快照末尾存在刚登记准入但尚未进入 `PairReceipts` 的工具声明
- **THEN** 派生出的 `snapshotSeq` 严格指向该未闭合批次之前的最后一个完整闭合单元

### Requirement: 压缩纯规则与采用一次
`src/runtime/context/compactionPlan.ts` 的连续区间完备性与净收益校验 MUST 为确定性纯函数；`SidebandCommit.commitCompactionView` 在 `Journal.append` 串行提交帧内检查 `branchId` 一致且 `snapshotSeq > coveredThroughSeq`，确保任何候选至多被采纳落盘一次，过期异步候选自动丢弃。

#### Scenario: 两个不同快照序号的压缩候选先后到达提交点时仅采纳推进更远者
- **WHEN** `snapshotSeq = 12` 的压缩视图已先行落盘，随后 `snapshotSeq = 8` 的旧候选进入 `commitCompactionView`
- **THEN** CAS 校验同步拒绝旧候选且不触发多余磁盘写入

### Requirement: 提示词资产随包分发,组装只投影已提交历史
`src/runtime/prompts/` 下的基础守卫提示词与全部 Layer 4a 内置能力提示词资产 MUST 随 npm 包 `files` 清单完整分发（由 `scripts/check-package.mjs` 强制校验）；`src/runtime/context/request.ts` 在组装请求消息时仅投影已持久提交的历史快照与显式同源激活的提示词层。

#### Scenario: 源码外独立目录安装打包产物后所有内置提示词正常加载
- **WHEN** 执行 `npm pack` 并在源码仓外部临时目录安装运行包含委派与严格输出模式的会话
- **THEN** 所有内置 Markdown 提示词资源零文件缺失正常装配

### Requirement: 错误映射与细节边界
`src/errors/serviceError.ts` 与 `src/errors/modelError.ts` SHALL 统一映射结构化错误码（含新增的 `not-descendant`、`deadlock-detected`、`target-closed`、`interaction-already-settled` 等），剥离内部堆栈与宿主敏感凭证后再对外暴露 `details`。

#### Scenario: 模型网关鉴权失败时错误详情不泄露原始 Authorization Bearer 密钥
- **WHEN** 上游网关返回 401 错误
- **THEN** 映射后的 `ServiceError` 准确标识凭证/上游失败分类且 `details` 中不含明文密钥

### Requirement: 持久时间戳为 ISO-8601 UTC,按解析比较
所有持久写入 `SessionJournal` 的时间戳字段（创建时间、轮次截止时间、交互过期时间 `expiresAt` 等）SHALL 统一格式化为标准 ISO-8601 UTC 字符串，并在比较先后与超时判定时按解析后的毫秒纪元值比较而非字符串字典序比较。

#### Scenario: 不同毫秒精度的 ISO-8601 UTC 时间戳按真实时刻准确比较先后
- **WHEN** 比较省略毫秒的整秒 UTC 时间戳与带三位毫秒的 UTC 时间戳
- **THEN** `src/util/time.ts` 解析为数值毫秒后给出准确顺序

### Requirement: 阻塞摘要沿执行端口原子采用并固定 ask 来源
`BlockingCompact` 相位与手动 `conversation.compact()` 均 SHALL 统一沿 `runConversationSideband` -> `SidebandCommit.commitCompactionView` 原子落盘生效，后续组装模型上下文时直接将 `CompactionView(<= coveredThroughSeq)` 与 `RawTail(> coveredThroughSeq)`（含期间已合入的 `conversation_consulted` 等合成记录）无锁拼接。

#### Scenario: 压缩期间发生的旁路咨询合成记录在压缩落盘后保留于 RawTail
- **WHEN** 在 `snapshotSeq = 10` 启动压缩期间，对话在 `seq = 11` 合入了一条 `conversation_consulted` 记录，随后 `coveredThroughSeq = 10` 的压缩落盘
- **THEN** 下一次组装模型上下文时，`seq = 11` 的咨询记录作为 `RawTail` 完整保留在折叠前缀之后

### Requirement: 打包与依赖边界

> 来源:新增(重写后零运行时依赖、单入口 exports、文本资产随构建复制)。

`typescript/package.json` SHALL 声明 `"type": "module"`、`engines.node >= 24`(`node:sqlite` 与 `DatabaseSync` 的可用下限)、`exports` 只含 `.` 入口,并 SHALL NOT 声明 `dependencies` 或 `optionalDependencies`;第三方运行时包只允许两类例外:`@modelcontextprotocol/sdk` 作为可选 `peerDependencies`(配 `peerDependenciesMeta.optional`,并在 `devDependencies` 固定测试版本),以及仅用于测试的 `devDependencies`(`typescript`、`@types/node`)。`tsconfig.json` SHALL 以 `module`/`moduleResolution` = `NodeNext`、`target` = `ES2024`、`strict`、`declaration` 编译 `src` 与 `test` 到 `dist`,import 说明符 SHALL 带 `.js` 扩展名以匹配 NodeNext ESM 解析。`npm run build` SHALL 在 `tsc` 之后把 `src/runtime/prompts` 整目录复制到 `dist/src/runtime/prompts`,`npm test` SHALL 先构建再以 `node --test dist/test/*.test.js` 运行。包 SHALL 是纯 TypeScript 实现,不含编译扩展、数据库引擎或跨语言子进程包装。

#### Scenario: 干净环境安装与导入
- **WHEN** 使用方在干净目录安装本包产物并 import 根入口
- **THEN** 包根公开 API 导出全部可用,Node 24+ 上无需额外安装第三方运行时依赖(MCP 工具源只在其显式 `connect()` 时才需要可选 peer 依赖);缺失 prompts 资产时按上一条款暴露读取失败

#### Scenario: 更旧 Node 上的行为
- **WHEN** 运行时低于 `engines` 下界
- **THEN** 导入包入口即因 `node:sqlite` 不是已知内置模块而失败(`ERR_UNKNOWN_BUILTIN_MODULE`,实测 Node 22),该组合不在支持范围内,SDK 不提供降级锁实现

### Requirement: MCP 工具源的模块落点
`src/runtime/tools/mcpTool.ts` 与 `src/runtime/tools/mcp.ts` SHALL 将 MCP 工具源统一接入全局业务工具注册表供任意 `Profile` 选用（支持可选 `usagePrompt` 与延迟加载），共享同一参数持久化、产物落盘与超时取消链路。

#### Scenario: MCP 工具被根对话与子对话按各自 Profile 复用
- **WHEN** 注册 MCP 工具源并在根对话与允许的子对话 `Profile` 中启用
- **THEN** 两侧调用均复用 `mcp.ts` 统一传输与证据落盘路径

### Requirement: ConversationRegistry 与正交记录键的模块落点
TypeScript 实现 SHALL 在 `src/records/conversation.ts` 与 `src/session/registry.ts` 中承载 [conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md) 定义的统一会话注册中心与正交记录格式：
1. `SessionJournal` 记录键空间 SHALL 统一采用会话级时间线键（`session:meta`、`branch:<branchId>`、`node:<nodeId>`、`point:<pointId>`、`current`）与对话级正交键（`conversation:<cid>`、`conv:<cid>:msg:<index>`、`conv:<cid>:turn:<turnId>`、`conv:<cid>:inbox:<msgId>`、`conv:<cid>:pending-directive:<id>` 等），移除根 `'conversation'` 与 `conversation:child:*` 的分裂存储逻辑；
2. `ConversationRegistry` 在单事件循环内存中维护父子邻接表、活跃子对话瞬时计数与 `foregroundConversationId`；`setForeground(cid)` 与 `reparent(cid, newParentId)` 的全部拓扑与容量预检 MUST 在调用 `journal.append` 之前的同一同步调用栈内完成，严禁跨 `await` 间隙校验，`fsync` 成功后立即同步 `adopt` 更新内存图。

#### Scenario: reparent 在单事件循环同步帧内拦截环路且零 Journal 写入
- **WHEN** 调用 `session.conversations.reparent('A', 'B')` 且内存邻接表显示 `B` 为 `A` 的后代
- **THEN** `registry.ts` 在发起任何异步 I/O 前同步抛出结构化约束错误，`journal.append` 调用次数为 `0`

### Requirement: Profile、CompletionPolicy 与 submit_turn_output 的模块落点
TypeScript 实现 SHALL 在 `src/definitions/profile.ts` 中定义纯数据声明 `ProfileDefinition` 与 `CompletionPolicy`，并在 `src/runtime/tools/submitTurnOutput.ts` 中实现内置 `submit_turn_output` 门控工具（移除旧 `src/core/tool/end.ts`）：
1. `completionPolicy.validate(candidate, ctx)` 支持同步返回或 `Promise` 返回，运行时通过与工具执行超时绑定的 `AbortController` 隔离宿主回调；
2. 当 Schema 校验或 `validate` 返回拒绝时，原采样 `assistant` 消息引用保持不变，在同一 `Journal.append` 回执批次写入 `isError: true` 的标准 `role: 'tool'` 记录。

#### Scenario: 异步 validate 回调返回拒绝时写入原地错误回执
- **WHEN** `ProfileDefinition` 注入异步 `validate` 函数并返回 `{ accepted: false, feedback: '字段不完整' }`
- **THEN** `submitTurnOutput.ts` 在原调用 `callRef` 上记录失败证据并写入配对 `isError: true` 工具消息，已冻结 `assistant` 响应引用不发生回退或删除

### Requirement: 双层提示词同源装配与三维配额计数器的模块落点
TypeScript 实现 SHALL 在 `src/runtime/context/request.ts` 与 `src/runtime/execution/quotas.ts` 中分别落地双层工具提示词装配与三维解耦配额（移除旧 `src/core/execution/treeQuota.ts`）：
1. 每个内置工具的系统提示词构造器 MUST 与该工具的激活判定函数在 `src/runtime/context/selection.ts` 同源共址计算；业务 `ToolDefinition.usagePrompt` 仅对当前冻结 `activeBinding.tools` 中的非空项按确定性顺序拼接；
2. `src/runtime/execution/quotas.ts` 在每次 `Conversation` 状态切回 `'idle'` 时同步清零单轮软预算计数器，使用独立重置的 `AbortController` 驱动 `streamIdleTimeoutMs`（每个 SSE chunk 刷新定时器）与 `toolExecutionTimeoutMs`，并在累计 Token 越过 `maxSessionTokens` 时在批次闭合边界提交 `lifecycle: 'paused'`（`pauseReason: 'quota_paused'`）。

#### Scenario: SSE 流持续到达分片时刷新 streamIdleTimeoutMs 不误判超时
- **WHEN** 配置 `streamIdleTimeoutMs = 200`，模型总耗时 600ms 但每 80ms 稳定到达一个流分片
- **THEN** `quotas.ts` 在每次分片到达时重置空闲看门狗定时器，整次流式采样正常完成不触发中止

### Requirement: 单一自动重叠五车道 ToolScheduler 与按需后台控制的模块落点
TypeScript 实现 SHALL 移除多档位 `ToolSchedulingMode`（`'overlap' | 'control'`）及业务工具 `queue_id` / `force_serial` Schema 注入，在 `src/runtime/scheduler/`（含 `scheduleProjection.ts`、`turnScheduler.ts`、`schedulingTurn.ts` 与 `background*.ts`）中统一落地 [async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md) 的单一自动重叠五车道状态机：
1. 启用 `toolScheduling` 的通道 SHALL 保持业务工具与委派 `end` Schema 原样透传，统一采用 `base.md` 静态前缀、`<tasks view="active"|"settled"/>` 差量通知与 `{"status":"running"}` / `{"status":"queued"}` 占位回执，且仅在声明 `channel.background` 或可达工具声明 `tool.background`（含 `kind: 'service'`）时挂载 `SCHEDULE_CONTROL_TOOL`（`background_task`）；
2. 路由至 `SuspendWait`（`conversation_observe(wait=true)`、`background_task(wait)`）的调用 MUST 在批次准入同一事件循环同步帧取得 `beginWait()` 租约且不占用 `ConcurrentPool` 槽位，保证封口时不生成 `queued` 占位回执；
3. `CompletionGate` 在检测到排空期间存在未向模型披露的终态或后台失败记录时，立即退回下一轮 `BoundaryCommit` 重新采样。

#### Scenario: 普通异步通道零控制工具挂载而常驻 service 通道自动挂载 background_task
- **WHEN** 通道 A 声明 `toolScheduling: {}` 与普通工具，通道 B 声明 `toolScheduling: {}` 与 `background: { kind: 'service' }` 工具
- **THEN** 通道 A 出站请求不含 `background_task` 且业务工具无额外字段，通道 B 自动挂载 `background_task` 支持管理该常驻服务

### Requirement: 正交 Directive 三阶段事务与 Paused 驻留的模块落点
TypeScript 实现 SHALL 在 `src/session/directive.ts`、`src/session/session.ts` 与 `src/runtime/execution/turnDriver.ts` 中承载面向 `'main'` 及任意子 `conversationId` 的正交 `Directive` 事务：
1. 阶段 1 在无 `await` 的同步帧完成 `requestId` 幂等检查与无序 `BehaviorItem[]` 属性槽归约（同槽冲突抛 `conflicting-behaviors`）；
2. 阶段 2 在中断任何在途流或写入 `Journal` 前完成权限校验与目标态 `preflightTargetBinding` 联合预检（校验模型目录、`reasoning` 模型与 `effort` 兼容性、`toolPool` 池边界（越界抛 `403 tool-outside-pool`，`tools: null` 清除收窄）及输出限额）；
3. 阶段 3 按 `control` 边界执行单批 `Journal` 提交：`interrupt` 仅掐断目标对话在途采样/摘要流（空行为集置 `paused: true` 进入零采样 `Paused` 驻留），`steer` 在下一 `BoundaryCommit` 原子合并 `liveBinding` 与消息，`cancel` 级联关闭目标对话子树。

#### Scenario: 子对话定向 interrupt 掐流暂停不影响主对话与兄弟子对话
- **WHEN** 主对话派生两个并发子对话 `childA` 与 `childB`，宿主对正在流式采样的 `childA` 提交空行为集 `interrupt([])`
- **THEN** `childA` 采样流中止并进入 `paused` 状态（其已派发工具继续运行），而主对话与 `childB` 零中断照常完成

### Requirement: conversation.sideband、SidebandCommit 与 stagedEvents 的模块落点
TypeScript 实现 SHALL 在 `src/runtime/sideband.ts` 中落地 [sideband-and-collaboration](../../../../openspec/specs/sideband-and-collaboration/spec.md) 的旁路采样、单次有效封口 `SidebandCommit` 与只读 `probe` 契约：
1. `captureSnapshot` MUST 在单事件循环同步帧内读取目标 `Conversation` 最近闭合边界 `snapshotSeq` 的不可变历史切片并拼接持久 `stagedEvents`，直接复用目标冻结绑定的 `lockedTools` 引用并将 `tool_choice` 置为 `'none'`；
2. `SidebandCommit` 实例仅在 `onComplete` 回调周期内有效（Stage 3 先原子落盘 `request.result` 与 `attempt(succeeded)` 再于锁外执行回调，回调抛错将 `sideband:<runId>` 结算为 `'failed'`），回调结束后立即封口拒绝迟到异步误调用（`409 sideband-sealed`），`recordEvent(spec)` 严格校验 9 类持久化事件白名单并将受控写操作组装为单次 `Journal.append` 批次原子提交。

#### Scenario: onComplete 返回后异步延迟调用 commit 方法被封口守卫立即拒绝
- **WHEN** 调用方在 `onComplete` 中未等待便在 `setTimeout` 里逃逸调用 `commit.setConversationMeta` 或 `commit.recordEvent`
- **THEN** `sideband.ts` 同步抛出 `409 sideband-sealed` 封口误用错误，不向 `Journal` 提交悬空变更

### Requirement: 原生 role:event 事件记录与四态无损协作的模块落点
TypeScript 实现 SHALL 在 `src/records/runtimeEvent.ts`、`src/records/delegation.ts` 与 `src/runtime/collaboration/{ask,delegate,delegationLifecycle,send,observe,spawn,configure,cancel,terminate}.ts` 中落地无损协作机制：
1. `src/runtime/collaboration/inbox.ts` 与 `runtimeEvent.ts` 构造的所有跨对话留痕、委派与信箱投递 MUST 使用原生 `role: 'event'` 记录（归属 9 类持久化事件白名单，严禁写入 `synthetic` 且严禁产生伪造 `role: 'user'` 记录）；
2. `send.ts` 在 `Journal.append` 提交入箱后，若目标对话处于 `'idle'` 且 `retention === 'persistent'` 且 `autoWake !== false`，SHALL 在同一微任务链触发目标 `turnDriver` 启动新一轮 `BoundaryCommit`。

#### Scenario: 向 idle 的 persistent 子对话执行 send 后在同一事件循环链自动拉起目标轮次
- **WHEN** 主对话调用 `conversation_send` 投递消息至处于 `'idle'` 的持久子对话
- **THEN** `send.ts` 完成单批入箱落盘后立即唤醒子对话驱动器消费原生 `role: 'event'` `conversation_inbox_delivery` 事件记录

### Requirement: ContextUnit 归并索引与 CompactionPlanSchema 旁路配方的模块落点
TypeScript 实现 SHALL 在 `src/runtime/context/units.ts`、`src/runtime/context/compactionPlan.ts` 与 `src/runtime/execution/compaction.ts` 中落地 [context-compaction](../../../../openspec/specs/context-compaction/spec.md) 的单元压缩契约：
1. 上下文压缩 MUST 复用 `src/runtime/sideband.ts`（`tool_choice: 'none'` 保留 `lockedTools`）与 `CompactionPlanSchema` 驱动，不得另建绕过 `SidebandCommit` 的裸写通道；
2. 每个 `Conversation` 实例维护唯一单飞句柄 `inFlightCompaction`：后台触发分支 MUST 内部消化传输/校验失败而不产生未捕获 Promise 拒绝，阻塞触发分支（`BlockingCompact`）遇到非空 `inFlightCompaction` 时直接 `await` 同一 Promise。

#### Scenario: 后台压缩采样遇到网络错误时静默降级零 unhandledRejection
- **WHEN** `0.75` 水位触发的后台压缩 `sideband` 因瞬时网关 502 失败，而前台主推理正在正常执行工具
- **THEN** `compaction.ts` 安全清理 `inFlightCompaction` 句柄且 Node.js 进程零 `unhandledRejection` 事件，前台轮次不受中断

### Requirement: 持久化非破坏性 InteractionChannel 的单事件循环落点
TypeScript 实现 SHALL 在 `src/records/interaction.ts` 与 `src/runtime/interaction.ts` 中落地 [human-interaction](../../../../openspec/specs/human-interaction/spec.md) 的持久化待回复队列契约：
1. `session.interactions.listPending` 与 `get` MUST 为无异步 I/O、无状态突变的纯同步内存快照投影；`subscribe({ replayPending: true })` 与 `onInteraction` 通知在任何宿主回调抛错或网络中断场景下均不得将 `pending` 条目移出待回复集合；
2. `session.interactions.resolve(interactionId, resolution)` MUST 在同步预检帧通过 `src/util/json.ts` 的规范化 JSON 比对判定同载荷幂等重放与异载荷 `interaction-already-settled` 冲突，并严格在 `await journal.append(...)` 完成物理 `fsync` 与内存 `adopt` 后才唤醒挂起的工具等待 Promise。

#### Scenario: onInteraction 宿主推送回调抛出网络异常不影响后续 listPending 重拉回复
- **WHEN** 宿主注入的 `onInteraction` 回调因外部 Webhook 断连抛出异常，随后宿主恢复连接调用 `session.interactions.listPending()`
- **THEN** 异常被安全捕获隔离，目标交互单在内存与 `Journal` 中仍保持 `status: 'pending'` 并由 `listPending()` 完整返回，随后调用 `resolve` 正常落盘唤醒对话

### Requirement: ask_user 与 tool_approval 槽位释放及有界看门狗的模块落点
TypeScript 实现 SHALL 在 `src/runtime/interaction.ts` 与 `src/runtime/prompts/interaction/ask-user.md` 中落地内置人工交互工具、工具审批门控与超时看门狗：
1. `ASK_USER_TOOL` 与 `ask-user.md` MUST 在 `src/runtime/context/selection.ts` 中按 `Profile.humanInteraction.allowAskUser === true` 同源共址装配（纳入 `scripts/check-package.mjs` 打包校验），并路由至 `turnScheduler.ts` 的 `SuspendWait` 车道；
2. `evaluateToolApproval` 在判定业务工具需审批并写入 `pending` 记录后，MUST 同步归还其刚占用的 `ConcurrentPool` 槽位并立即推进队列中下一个无需审批的调用；
3. 所有 `expiresAt` 到期定时器 MUST 由 `Session` 集中托管并在 `resolve`、`cancel` 或 `await session.close()` 时执行 `clearTimeout` 清理；到期触发时在同一串行 `Journal.append` 队列原子落盘 `'expired'` 状态并分别生成 `ask_user` 超时未回复通知回执或 `tool_approval` 默认拒绝失败回执（`isError: true`）。

#### Scenario: 调用 session.close 后托管审批超时定时器零残留不挂住 Node.js 事件循环
- **WHEN** 会话内存在尚未到期的长时 `pending` 审批单，宿主调用 `await session.close()`
- **THEN** `interaction.ts` 清理全部托管定时器句柄，Node.js 进程可立即自然退出而无需强制 `process.exit`

### Requirement: 三内置线协议分发与来源模型推理签名隔离的模块落点
TypeScript 实现 SHALL 在 `src/definitions/content.ts`、`src/storage/response.ts`、`src/llm/{defaultProtocol,attempt,protocol,openaiResponses,anthropicMessages}.ts` 与 `src/runtime/context/{messages,request}.ts` 中落地 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 的多协议适配、无损推理块往返与来源模型签名隔离边界（当前 `SESSION_SCHEMA_VERSION = 7`）：
1. `createAgentServer` 在未注入自定义 `protocol` 时默认挂载 `defaultProtocol`，按 `provider.type ?? 'chat-completions'` 路由至 `chatCompletions`（对含图 `role: 'tool'` 回执生成 `[Image omitted in chat-completions tool result: ...]` 文本占位符）、`openaiResponses`（固定 `store: false` 无状态输入）或 `anthropicMessages`（管理 `<= 4` 个 `cache_control: { type: 'ephemeral' }` 断点，并将 `responseFormat` 作为独立第 2 个未缓存 `system` 块追加以保护主静态 `system[0]` 缓存命中）；
2. `ContentBlock(type: 'reasoning')`、`storage/response.ts` 与 `llm/attempt.ts` 白名单统一允许可选非空字段 `reasoningFormat?: 'content' | 'summary'`（严格校验枚举值）与 `reasoningSummary?: string`；`ConversationTurnDriver` 在持久化 `assistant` 消息时写入精确 `model: "<providerId>/<modelId>"` 与可选 `modelBindingHash`；L4 `providerRequest` / `providerToolReceiptMessages` 与 L2 `anthropicMessages` / `openaiResponses` 在编码历史 `assistant` 推理块时，MUST 严格核对 `isSameOriginModel(message, activeModelKey, activeModelBindingHash)`，跨模型或跨网关切换时自动剥离 `signature` / `redactedData` / `encryptedContent` / `reasoningId` / `reasoningFormat` / `reasoningSummary` 并安全省略不透明推理块；
3. `openaiResponses` SHALL 无损解码全部 SSE 推理事件（`response.output_item.added`、`response.reasoning_summary_text.{delta,done}`、`response.reasoning_text.{delta,done}`、`response.output_item.done` 及 `response.completed`/`response.incomplete` 中 `response.output` 回退提取），按 `content` vs `summary` 确定性归并；出站时仅在 `sameOriginModel` 成立时按 `reasoningFormat === 'content'`（无 `encryptedContent` 时省略 `id`）或官方 `summary` + `encrypted_content`（绝不发出 `content`）回放，对非 `'none'` 的 `effort` 注入 `reasoning: { effort, summary: 'auto' }` 与 `include: ['reasoning.encrypted_content']`（`effort === 'none'` 仅发 `reasoning: { effort: 'none' }`），剥离尾部全部 `LAYER7_NOTICE_NAMES` 瞬态原生 `role: 'event'` 通知折叠至尾 `user` 项，并将剩余原生 `role: 'event'` 仅在出站线层经 `projectRuntimeEvent` 投影为结构化 `user` 项（`compacted_context_anchor` 原样透传、其余封装 `<runtime_event>` 并保留 `input_image`，不改持久日志），仅在 `tools` 非空时发送 `tool_choice`，并在 `toolChoice === 'none'` 收到 `function_call` 时抛 `ModelError('invalid-stream')`。

#### Scenario: 同协议跨模型切换自动剥离旧模型 thinking 签名与 OpenAI Responses 推理元数据
- **WHEN** 对话先由 `anthropic/claude-opus-4-6` 产出带 `signature` 的 `thinking` 块或由 `ds/deepseek-reasoner` 产出带 `reasoningFormat: 'content'` / `reasoningSummary` / `encryptedContent` 的推理块，随后 `steer` 切至另一模型或网关
- **THEN** L4 `providerRequest` 与 L2 协议适配器检测到 `message.model` 与目标模型不一致，自动剥离 `signature` / `redactedData` / `encryptedContent` / `reasoningId` / `reasoningFormat` / `reasoningSummary` 并省略旧模型推理项，保留文本与工具调用正常发送

### Requirement: 多模态图片校验、内容寻址 .bin 原子落盘与跨模型降级的模块落点
TypeScript 实现 SHALL 在 `src/runtime/tools/imageArtifact.ts`、`src/runtime/tools/projection.ts` 与 `src/session/directive.ts` 中落地多模态图片契约：
1. `imageArtifact.ts` 在同步预检帧校验 MIME（`image/png | image/jpeg | image/webp | image/gif`）、拒绝外部 URL、解码校验文件头魔数与 `<= 20 MiB` 字节上限并提取像素宽高；仅在 `preflightDirectiveBinding` 模态联合预检通过后，才将 `> 8192` 字节图片经临时文件写入、`fsyncSync` 与 `renameSync` 原子落盘至会话附件目录 `<artifactsDir>/<sha256>.bin`，会话主日志与 `FrozenRequest` 仅保存 `artifactRef` 引用；
2. `estimateInputTokens` 按瓦片公式计算图片输入预算而不将 Base64 字符串计入 JSON 字节膨胀；`runAttempt` 的 `outbound` 钩子在派发前按目标模型 `inputModalities` 从 `.bin`（校验 SHA-256）还原 Base64 或无损降级为 `[Image omitted: ...]` 文本占位符。

#### Scenario: 大于 8 KiB 的图片仅在预检通过后原子落盘 .bin 且保持日志紧凑
- **WHEN** 向支持 `['text', 'image']` 的视觉模型提交 `32 KiB` PNG 图片后又切换至纯文本模型继续对话
- **THEN** 原始二进制原子写入 `<artifactsDir>/<sha256>.bin`，会话日志消息记录不含内联 Base64，后续纯文本模型出站载荷收到结构化 `[Image omitted: ...]` 说明

### Requirement: 全事件有界 WatchStream、宿主 postToInbox、对话 metadata 与关闭排空的模块落点
TypeScript 实现 SHALL 在 `src/observation/watch.ts`、`src/runtime/collaboration/inbox.ts`、`src/session/session.ts`、`src/session/events.ts` 与 `src/storage/lock.ts` 中兑现观察、异步事件汇合与卷锁排空保证：
1. `SessionWatchObserver` 维护独立有界缓冲（`MAX_WATCH_QUEUE = 128` 且累计 JSON `<= 1 MiB`）与 `lastDeliveredSeq` 游标，统一推送 `snapshot`、`activity`、`delta`、`turn_started`/`completed`/`failed`/`cancelled`、`conversation_state`、`tool`、`tool_progress`（全领域工具注入 `reportProgress` 并截断至 512 字符）、`interaction` 与 `compaction_started`/`settled`；溢出时清空缓冲并以 `503 slow-observer`（`details: { constraint: 'observation', lastCommitSeq }`）结流，`session.close()` 时清空缓冲并干净结束迭代；
2. `ConversationRecord.metadata`（`<= 16 KiB`）在创建与 `conversation_spawn` 时校验落盘，并在每次工具分派时深拷贝冻结透传至 `ToolContext.conversationMetadata`；`session.postToInbox` / `conversation.postToInbox` 在提交互斥锁内复用 `conv:<cid>:inbox:<msgId>`（保持 v7 幂等键 `post-event:<cid>:<rid>`、支持同 `coalesceKey` 未交付记录原地合并、三态 `wake` 及对 `Paused` / 在途 `ask_user` 的零干扰保护），在 `BoundaryCommit` 物化为单条原生 `role: 'event'` `conversation_inbox_delivery`；
3. `CompactionCoordinator.compactNow(options)` 在校验完所有显式覆盖参数后抢占在途默认后台软水位压缩，`compaction` `sideband` 默认不继承主对话 `effort` 并按 `min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`（不锁死 `4096`）解析默认输出预算，并在 `compacted_context_anchor` 标记 `scope: "replaced_history_only"`；`VolumeLock` 基于 `node:sqlite` `O_CLOEXEC` 隔离锁描述符，`server.close()` 先排空全部会话调度器、后台任务、旁路与压缩器并关闭 `Journal` 后再释放卷锁。

#### Scenario: 慢观察者超出 128 条缓冲返回精确 lastCommitSeq 且重连首帧恢复 snapshot
- **WHEN** 观察者读取首帧 `snapshot` 后暂停消费，对话连续产生超过 128 条增量与状态事件
- **THEN** 下一次迭代抛出 `503 slow-observer` 且 `details.lastCommitSeq` 等于最后已交付提交序号，重新调用 `session.watch()` 首帧即收到最新 `snapshot`

### Requirement: 通用结算门控、可选对话级 TaskBoard、动态子对话隔离与原生 forkSession 的模块落点
TypeScript 实现 SHALL 在 `src/definitions/profile.ts`、`src/records/taskBoard.ts`、`src/runtime/taskboard.ts`、`src/runtime/execution/turnDriver.ts`、`src/storage/fork.ts` 与 `src/server/agentServer.ts` 中兑现 [conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md) 与 [session-service](../../../../openspec/specs/session-service/spec.md) 的 `0.6.0` 契约：
1. `CompletionGate` 在排空后台工具与本轮发出的活跃委派后，依次检查 `strict` 契约、`TaskBoard` 防悬空守卫（`requireCleanOnSettle`，每个 `rev` 至多提醒一次）及宿主 `SettlePolicy`（由 `activeBinding.settlePreset` 选中的 `settlePresets` 或默认 `onBeforeSettle`，提供包含候选回复的零污染 `ctx.probe()`）；返回 `continue` 时在 `maxSettleBounces` 上限内单批落盘单条原生 `role: 'event'` `completion_settle_feedback` 留在本轮续跑，返回 `pause` 时置入 `Paused(host_pause)`；
2. `Profile.taskBoard` 启用时同源装配第 1 车道 `ImmediateControl` 内置工具 `task_board` 与 `src/runtime/prompts/runtime/task-board.md`（纳入 `scripts/check-package.mjs` 打包校验），单写持久化 `conv:<cid>:board` 并在 `Session.publishWatchEvents` 同步推送第 13 类 `task_board` 事件；第 7 层增量提示通过 `providerRequest` 尾部的瞬态原生 `role: 'event'` `task_board_notice` 投递，保持第 1–5 层 `system` 前缀在全部三种协议下逐字节不变；
3. `AgentServerOptions.resolveSpawn`（`0.9.0` 取代旧 `resolveSpawnMetadata`，旧字段一律报 `400 invalid-server-config`）在通过委派与拓扑同步预检后于提交锁外异步求值并校验 `<= 16 KiB` 元数据、技能、指令预设与初始任务，统一将元数据只读透传至 `ApprovalEvaluationContext`、`ToolContext`、`TurnValidationContext` 与 `TurnSettleContext`；`AgentServer.forkSession` 截取目标安全点前缀重写 `session:meta.sessionId` 并硬链接（跨设备回退复制）源会话附件目录（默认 `<sourceDir>/artifacts/` 或扁平模式 `<source>/artifacts/` 与 `<source>.artifacts/`）下全部被引用的不可变附件。

#### Scenario: 跨压缩与多步执行期间 TaskBoard 保持 system 前缀逐字节不变且 forkSession 保留附件可读性
- **WHEN** 启用 `taskBoard: true` 的会话在执行多步工具、压缩及 `forkSession` 分叉后于新会话内继续运行并调用 `read_artifact`
- **THEN** 各步出站 `system` 前缀恒定不变，压缩后自动于第 7 层补投黑板快照，且分叉新会话独立拥有重写后的 `sessionId` 并正常分页读取分叉前产物

### Requirement: 动态宿主表面、中性 ToolPool、Schema 版本门禁、三层覆盖与 sideband 折叠的模块落点
TypeScript 实现 SHALL 在 `src/surface/snapshot.ts`、`src/surface/toolPool.ts`、`src/surface/implementation.ts`、`src/surface/skills.ts`、`src/server/agentServer.ts`、`src/server/surfaceUpdate.ts`、`src/records/conversation.ts`、`src/runtime/context/selection.ts`、`src/runtime/context/request.ts`、`src/runtime/execution/turnDriver.ts`、`src/runtime/sideband.ts`、`src/llm/anthropicMessages.ts`、`src/session/session.ts` 与 `src/session/overrides.ts` 中兑现 `0.8.0+` 动态宿主表面与中性工具池契约：
1. **不可变 `HostSurfaceSnapshot`、单入口 `updateSurface` 与加锁/重入防线**：`src/surface/snapshot.ts` 封装不可变表面快照，`src/surface/concurrency.ts` 独立封装基于 `AsyncLocalStorage` 的 `CommitMutex` 重入检测（重入 `updateSurface`、`SkillLoader.reload()` 或 `setOverrides({ scope: 'session' })` 同步抛 `409 reentrant-surface-update`，后台循环与定时器经 `runDetachedFromCommitLock` 脱离提交锁上下文）与按 `ToolDefinition` 对象身份跟踪在途及已批待派发调用的 `ToolRetirementTracker`；`AgentServer.updateSurface(patch)` 严格按 `updateMutex` -> 升序 `sessionId` 全部打开/打开中会话 `commitMutex` 顺序加锁，执行全分支引用校验（`409 surface-in-use` / `409 model-in-use`）、仅替换非启动 `mcpSources` 静态核心工具、区分结构无变化且函数引用恒等的真 no-op 与仅闭包变更的静默快照交换（`changed: false`、同 `generation`、零 `tools_changed`/`<tool_changes>` 但返回真实 `retired` Promise），且交换后仅对更新前原本 `compatible === true` 的会话同步推进 `BINDING_KEY`（绝不自动 rebind 冷打开的不兼容会话）；
2. **Schema 版本显式拦截与中性 `ToolPool`**：当前持久格式为 `SESSION_SCHEMA_VERSION = 7` 且实现描述符采用纯结构 `version = 7`；`openSession`、`forkSession`、`inspectSession` 与冷 `deleteSession` 在解析任意 `conversation:*` 记录之前先校验 `session:meta.schemaVersion === SESSION_SCHEMA_VERSION`（不符一律抛 `409 session-schema-unsupported { found, supported: 7 }`，绝不报 `503 corrupt-session`）；`ConversationRecord.toolPool` 取代 `birthTools` 并在委派与 `reparent` 中保持严格单调边界收敛；
3. **三层覆盖栈、6 态 `listTools` 与 4 段出站序**：`session.setOverrides(patch, { scope?: 'memory' | 'session' })` 维护内存与分支持久（`session:overrides`，随 `rewind` 回退、随 `forkSession` 继承）覆盖层并推送第 14 类 `WatchEvent` `tools_changed`；`selection.ts` 按统一三层解析 6 态（`active | deferred | narrowed_by_binding | disabled_by_session | disabled_by_server | outside_pool`）与单一 `effectiveDelivery` 优先级，以纯 Journal 物理 `commitSeq` 序派生 `admittedDeferredTools`，并按 `[非延迟核心工具(Profile.tools 序)] -> [内置系统工具(固定序)] -> [即时动态工具((group, name) ASCII 序)] -> [已准入延迟工具(Journal commitSeq 序)]` 组装出站 `tools`（存在活跃后台任务时保持 `background_task` 挂载）；
4. **轮次核心固定、统一 Layer 7 `<tool_changes>` 与三点原子派发前重检**：`ConversationTurnDriver` 在轮次开始时固定核心 surface 并在每个 `BoundaryCommit` 读取实时动态 `toolGroups` 与三层覆盖；`FrozenRequest` 保存 `layer7Notices`（固定序 `[task_board_notice, tool_changes_notice]`，`<= 2048` UTF-8 字节条目级截断与 XML 转义）、`announcedToolPool` 与 `toolFingerprints`；`anthropicMessages.ts` 以 `while` 循环先剥离全部尾部属于 `LAYER7_NOTICE_NAMES` 的成对瞬态通知再执行 BP3 与 `hasUnsignedTailAssistant` 判定，安放 BP3 后按原序折叠回尾 `user` 消息；`CallRecord.toolFingerprint` 配合三点原子重检（审批策略前、写 `dispatchStarted: true` 前、`resumeRecoveredPendingInteractions` 重启恢复）拦截热禁用或热修改工具（`not-executed` + `tool-disabled` / `tool-changed`）；
5. **`sideband.toolsMode: 'inherit' | 'disabled'` 折叠**：`sideband.ts` 在 `toolsMode: 'disabled'` 下省略 `tools` 与 `toolChoice`、排除工具预算，并经 `foldToolHistoryToPlainText` 将历史 `toolCalls` / `role: 'tool'` 消息确定性折叠为纯文本块以保证三协议零 400 兼容。

#### Scenario: 热更新动态工具组触发三点重检拦截已批待派发调用并推送 tools_changed
- **WHEN** 动态工具调用进入 `tool_approval` 后宿主通过 `updateSurface` 禁用或修改该工具并重启/批准该交互单
- **THEN** 会话收到 `tools_changed` 事件，派发前原子重检在写入 `dispatchStarted: true` 前拦截并记录 `not-executed`（`tool-disabled` 或 `tool-changed`），且后续轮次在第 7 层收到 `<tool_changes>` 而不破坏第 1–5 层 `system` 与 Anthropic BP3 缓存

### Requirement: Agent Skills 独立发现、纯内存目录、统一 resolveSpawn、保 KV Cache 渐进披露与纯结构指纹 v6 的模块落点
TypeScript 实现 SHALL 在 `src/definitions/skill.ts`、`src/surface/{skillParser,skillLoader,skills,snapshot,implementation}.ts`、`src/storage/layout.ts`、`src/records/conversation.ts`、`src/runtime/context/{discovery,selection,registry}.ts`、`src/runtime/tools/{evidence,projection}.ts`、`src/runtime/execution/{builtins,dispatch,turnDriver,recovery}.ts`、`src/session/{conversation,directive,registry,timeline,session}.ts` 与 `src/server/{agentServer,surfaceUpdate}.ts` 中兑现跨语言 Agent Skills 共同合同（零新增运行时依赖，保持 6 层无环 DAG）：
1. **独立 `agentskills.io` 解析与发现**：`src/definitions/skill.ts` 定义统一 ASCII `SKILL_ID`/`SKILL_PATTERN` 与严格 `isValidSkillPrefixFilter`（可选单末尾 `/`、总长 `<= 128` 字节且主体满足 `isValidSkillId`）校验器及纯数据 `SkillDefinition`/`DiscoveredSkill`/`SkillSummary`；`src/surface/skillParser.ts` 提供零依赖 `parseSkillMarkdown`（剥离 BOM、归一化 CRLF、块标量内缩进 `---` 不误闭合、一级 `metadata` 拒绝非标量报 `invalid-metadata`、括号深度感知 `allowed-tools` 切分、Unicode 小写 `name` 检出 `non-ascii-skill-name`、`lenient`/`strict` 两档且缺失/空白 `description` 恒报 error）、`parseSkillDir`（经 `readdirSync` 核对精确大小写 `"SKILL.md"`、`lstatSync` 不跟随符号链接、零预读枚举资源清单与 `sha256`）与 `discoverSkills`（`maxDepth = 6`、`maxDirectories = 2000`、`first-wins`/`last-wins`/`error`）；
2. **纯内存 `HostSurface.skills` 与零磁盘技能快照**：彻底移除 `.skill-blobs/` 与每会话 `skills.json`（及 `refreshOpenSessionSkills` 与 `409 skill-in-use`）；技能由不可变内存 `HostSurfaceSnapshot.skills`（直接传入 `skills` 或经 L3 `SkillLoader` 实时重载）提供，打开既有 v6 会话时静默忽略遗留 `skills.json`，`deleteSession` 尽力清理遗留 `skills.json`；`TurnDriver` 在 Turn Start 与 `resumeRecoveredPendingInteractions` 锁定不可变 `pinnedCoreSurface`（含内存 `skills`），保证整轮 Layer 3 与 `load_skill` 稳定；
3. **统一 `resolveSpawn`、`inheritSkills` 与对称出生**：彻底移除 `resolveSpawnMetadata`（传入报 `400 invalid-server-config`），`SpawnResolveContext`/`SpawnResolution`/`ResolveSpawn` 归位至 L1 `src/definitions/profile.ts`，由 `src/session/spawnDelegate.ts` 实现两阶段短锁 `resolveSpawn(ctx) -> SpawnResolution | null | undefined`（与调用/批次/会话取消信号竞态、`finally` 锁内原子释放槽位、锁外安全 `updateSurface`、Phase 2 复核实时内存 `HostSurface`）；`createSession`/`conversations.create`/`conversation_spawn` 对称支持 `skills`/`instructionPreset` 并持久化规范化 `ActiveBinding.{loadedSkills,instructionPreset}`；
4. **保 KV Cache 严格交集 `load_skill`、非静默两阶段披露与统一终态 `read_artifact`**：`load_skill` 永不修改 `loadedSkills` 或 Layer 3，严格校验 `id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds(profile, pinnedSurface)`，`<= 32 KiB` 内联经 `storeEvidence` 落盘且 `dispatch.ts` 对 `nonAckRefs` 不写 `schedule.content`（防 `toolScheduling` 误判 `503 corrupt-session`），`> 32 KiB` 将原始 UTF-8 `body` 经 `addressDisplay` 挂接 `p1.` `continuation`（经 `admitSystemBuiltin` 持久化）并返回 `<= 8192` 字节预览（剩余预算 `< 512` 字节时自动截断 `resources` 并标 `resourcesTruncated: true`）；超预算（默认 `2048` tokens，`null` 不限）或 `search_only` 输出 `<available_skills mode="search" total="N">` 命名空间计数并首轮恒定同时挂载 `search_skills` 与 `load_skill`；`read_artifact` 统一 `{ artifactRef, offset?, limit? }`（默认 `0`/`8192`、`> 8192` 自动限幅、`limit ∈ {1,2,3}` 多字节单码点严格推进、返回 `{ artifactRef, text, nextOffset, totalBytes, done }` 严格 `<= 8192` JSON 字节、终态旁路零二次产物、`forkSession` 字面匹配 `p1.`、`toModelParts` 以 `"\n"` 拼接并续读、全谓词同源挂载、未知引用报 `404 artifact-not-found`）；
5. **`SESSION_SCHEMA_VERSION = 6` 与纯结构 `implementation_hash` v6**：`surface/implementation.ts` 仅基于活动分支 `seedProfileIds` 与 `boundModels`（不含排队指令与软文案/技能/软配额/增量白名单）计算 `version: 6` 指纹，`session.ts` 与 `timeline.ts` 在引入新 `profileKey`、切换 `activeBinding.model`（`M1 <-> M2`）及 `rewind(pointId)`（带离线漂移防洗白守卫）时同批原子对账 `BINDING_KEY`，`implementationStatus()` 叠加活动分支 `referentialIntegrityOk` 并暴露诊断数组，`rebind()` 按缺失项返回精确错误码。

#### Scenario: 轮中重载技能保持 Turn-Start 锁定快照且 44 KiB 溢出技能与多字节 read_artifact 逐字节还原
- **WHEN** 活跃轮次开启后宿主通过 `SkillLoader.reload()` 或 `updateSurface({ skills })` 更新内存技能，随后模型调用 `load_skill` 加载 44 KiB 多字节技能正文并以 `read_artifact` 分页续读至结束
- **THEN** 本轮各步 `system[0]` 保持逐字节不变（次轮生效新快照），`load_skill` 溢出回执严格 `<= 8192` 字节且 `preview + read_artifact` 拼接结果与原始 UTF-8 正文逐字节完全一致

### Requirement: O(working_set) 惰性前缀冷开、索引化分页与摘要读路径、非阻塞异步服务与无锁只读检视的模块落点
TypeScript 实现 SHALL 在 `src/records/{branchMetaView,metaIndex}.ts`、`src/storage/{journalIndex,journalCodec,secondaryIndex,journal,response,fork,layout}.ts`、`src/observation/{views,facts,usage,activity,response,inputs}.ts`、`src/session/{session,inspector,conversation,timeline,registry,events,attempts}.ts` 与 `src/server/{agentServer,sessionReadOnly}.ts` 中兑现 `0.10.0+` 跨语言共同合同（链接根 [session-service](../../../../openspec/specs/session-service/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 与 [v0-10-0-lazy-session-open-and-indexed-reads](../../../../openspec/changes/v0-10-0-lazy-session-open-and-indexed-reads/design.md)，零新增依赖、维持 `SESSION_SCHEMA_VERSION = 6` 与严格 6 层无环 DAG）：
1. **L1 共享元数据提取与零拷贝叠层**：`src/records/branchMetaView.ts` 定义无内部环依赖的 `BranchMetaView` 与 `MessageMeta`/`AttemptMeta`/`CallMeta`/`RequestMeta`/`LifecycleMeta`/`TimelineRowMeta`/`RowMeta` DTO 及 `WeakMap` 绑定器；`src/records/metaIndex.ts` 下沉 Unicode 标量码点安全截断（`truncateCodePoints`）与 `extractMessagePreviewAndBytes`（纯图片消息 `contentBytes = 0` 且回退 `"[image]"`）、严格在响应还原后执行的 `extractRowMeta`、零全表拷贝提交叠层 `OverlayRecords` 与确定性 `computeBranchSummary`；
2. **L2 索引 v4、统一 `SecondaryMetaIndex`、钉死只读 `fd` 与浅结果水合**：`storage/journalIndex.ts` 采用 `INDEX_VERSION = 4` / `VALIDATION_FAMILY = 'journal-dense-v4'`（有序 `ids` 键值对、`RowMeta`［含拆分 `CallMeta.preparedArtifactRef`、预水合 `RequestMeta.resultBodyArtifactRef` 与清理内联 `<= 8 KiB` 图片 `sha256`］、`manifest.summary` 含 `conversationMessageCounts`、确定性活动分支 `updatedAt` 与 `rootProfileId` 回退），`cleanupGenerations` 保留最近 2 代索引文件防并发轮换读空，`checkStatSignals` 兼容 Windows `ctimeNs === null`；`storage/secondaryIndex.ts` 在暖前缀、尾部重放、冷重放、实时 `append` 与 `rewind` 中统一维护 `SecondaryMetaIndex`（永不丢弃历史版本，提供按分支 `visible(timeline, branchId).seqs` 懒解析的 `LazyBranchView`）；`storage/journal.ts` 彻底移除整文件 `readFileSync`，支持非阻塞分块 `openAsync`/`openFromPinnedFdAsync`（钉死复用 `readFd` + `snapshotLimitOffset`，`readOnly` 启用只读暖索引并带 1 次 `generationMissing` 重试且零写盘），按需 `pread` 中间行逐行校验 SHA-256（篡改报 `503 corrupt-session`），提供浅 `readRequestResult`（`<= 2` 日志行 + `<= 1` 附件，零 `request.messages` 级联）与浅 `readRequestAnnouncedToolPool`；`storage/fork.ts` 以有界首行读取替代整文件校验并提供非阻塞异步分叉；
3. **L3–L5 全热路径接通与索引化只读 API**：`Session.branchRecords` 替换为 `LazyBranchView` 并在 `updateSurface`/提交/回退路径以 `OverlayRecords`、`BranchMetaView` 与 `allPhysicalConversationRefs()` 消除 O(N) 拷贝与历史 `pread`；`usage()` 通过 `allPhysicalAttempts()` 零 `pread` 聚合全部物理分支；`Session`、`ConversationHandle` 与 `SessionInspector` 统一实现 `messagesPage`（四模式 + 紧凑 UTF-8 `maxBytes` 无洞连续扩展 + 单条保底 + 饱和 `hasOlder`/`hasNewer` + 目标分支前台解析 + 持久 `tool.callId`）、`toolFactsByRefs`（上限 256、保序去重、默认零 `artifacts/` I/O、补齐 `evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`、`includeValues: true` 缺失或篡改报 `503 artifact-unavailable`）与 `messageSummaries`（暖索引 0 正文 `pread`、`tool.createdAt = null`、Unicode 标量码点截断）；
4. **非阻塞异步服务、逐项容错摘要与 100% 无锁只读检视**：`server/agentServer.ts` 使用 `fs/promises` 实现非阻塞 `openSession(sessionId, { signal? })`、`forkSession` 与冷 `deleteSession`，通过 per-`sessionId` 的 `exclusiveSessionOps`、`openingSessions`（并发双开幂等收敛、取消原子释放锁）与同步注册的 `forkReaders`（阻断并发删除分叉源）消除竞态；`server/sessionReadOnly.ts` 实现零锁零写盘的 `listSessionSummaries()`（逐项容错 `ok | unsupported_schema | corrupt`、跳过并发 `ENOENT`、支持 `'per-session-dir'` 与 `'flat'`）及 `inspectSession(sessionId)`（钉死 `(fd, snapshotLimitOffset)`、容忍活写入半尾行不截断、拦截 APFS 大小写别名 `404`、返回 11 字段 `InspectorSessionView` 与幂等 `close()` 的 `SessionInspector`）。

#### Scenario: 105 轮 responseRef 会话暖开与全热路径 O(working_set) 有界 pread 且无锁检视隔离活跃写入
- **WHEN** 含 105 轮外置大响应的会话关闭后以暖索引重新 `openSession`，依次执行 `view`/`usage`/`activity`/`messageSummaries`/`recover`/`listTools`/`postToInbox`/`updateSurface` 与 `messagesPage({ mode: 'latest', limit: 1 })`，并在另一服务实例对持锁写入且含未换行半尾行的活跃会话调用 `inspectSession`
- **THEN** 暖开仅读取有界工作集，`view`..`updateSurface` 全链路触发 `0` 次历史前缀 `pread`，`messagesPage(latest, limit=1)` 触发 `<= 2` 次日志行 `pread`；`inspectSession` 零锁成功且不截断半尾行，且已有 `SessionInspector` 在源会话删除重建后仍只读取原钉死快照

### Requirement: 实时内存 SkillLoader、Session.updateMetadata、完整只读轨迹闭环与索引 v4 的模块落点
TypeScript 实现 SHALL 在 `src/surface/{skillLoader,skills,snapshot}.ts`、`src/records/{branchMetaView,conversation,metaIndex}.ts`、`src/storage/{journalIndex,secondaryIndex,journal,layout,fork}.ts`、`src/runtime/{collaboration/inbox,collaboration/spawn,context/discovery,context/selection,execution/boundary,execution/builtins,execution/recovery,execution/turnDriver,execution/types}.ts`、`src/observation/{artifacts,views,inputs,facts,watch}.ts`、`src/session/{session,inspector,conversation,directive,overrides,timeline}.ts` 与 `src/server/{agentServer,surfaceUpdate,sessionReadOnly}.ts` 中兑现 `0.11.0` 跨语言共同合同（链接根 [v0-11-0-live-skill-loader-metadata-and-trajectory-reads](../../../../openspec/changes/v0-11-0-live-skill-loader-metadata-and-trajectory-reads/design.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 6` 与严格 6 层无环 DAG）：
1. **L3 统一实时内存 `SkillLoader` 与去磁盘化**：`src/surface/skillLoader.ts` 通过 L3 抽象回调 `SkillSurfaceSink` 与 L5 `AgentServer` 解耦（0 向上导入），实现 `[...transformedDiscovered, ...staticSkills]` 合并去重、剥离宿主磁盘路径、`'lenient'`/`'strict'` 语义、只读内存 API、单飞合并 `reload()`（关闭后 `503 loader-closed`）、无锁重入安全 `onReload`（`generation` 仅在绑定且变更生效时提供）、零依赖去抖 `lstat(..., { bigint: true })` 轮询监听（覆盖目录项、`SKILL.md` 及绑定资源文件）与 1-to-1 延迟原子绑定（在所有异步启动检查成功后绑定并返回实时快照，`skills` 与 `skillLoader` 互斥，绑定后外部 `updateSurface({ skills })` 报 `409 skill-loader-managed`，`server.close()` 先解绑排空 `SkillLoader`）；彻底移除 `.skill-blobs/`、`skills.json`、`refreshOpenSessionSkills` 与 `409 skill-in-use`（打开既有 v6 会话静默忽略残留 `skills.json`，`deleteSession` 尽力清理）；`Profile.knowledge` 仅在启动/热更新校验语法，`TurnDriver` 在 Turn Start 锁定不可变 `HostSurfaceSnapshot`，Layer 3 与 `load_skill` 严格执行 `pinnedSurface.skills ∩ effectiveAllowedSkillIds`，`observation/watch.ts` 与 `session/overrides.ts` 在每次 `updateSurface` 规范技能描述符变化时对全部未关闭对话（含 `ephemeral`）扇出第 15 类 `skills_changed` 事件；
2. **`Session.updateMetadata` 与跨操作一致性**：`records/conversation.ts` 补齐 `SessionMetaRecord.updatedAt` 与严格递归平面 JSON 校验 `assertStrictMetadataPatch`（拒绝非对象、`undefined` 属性/数组槽、非有限数与孤立代理对）；`session/session.ts` 实现 `updateMetadata(patch, { touchUpdatedAt? })`（锁前后双 `requireOpen()`、顶层 Merge-Patch 保留嵌套 `null`、删空省略并返回 `undefined`、`<= 16_384` UTF-8 字节上限、规范无变化零落盘短路、`emitWatch: false`、允许活跃轮次与漂移态调用、严禁触碰 `conversation:<cid>.metadata`）；`Session.view()`、`computeBranchSummary` 与 `tryAdvanceSummaryOverTailAsync` 统一投影 `metadata` 与派生 `updatedAt`；`timeline.ts` 的 `rewind` 在 `forkNode` 原子批次保留实时 `session:meta.{metadata, updatedAt, maxSessionTokens}` 并恢复目标 `foregroundConversationId`；`storage/fork.ts` 保证 `options.metadata` 仅覆写新会话 `session:meta.metadata` 而不篡改 `conversation:<root>.metadata`；
3. **完整只读轨迹闭环与索引 v4**：`storage/journalIndex.ts` 升级至 `INDEX_VERSION = 4` / `VALIDATION_FAMILY = 'journal-dense-v4'`，拆分 `CallMeta.preparedArtifactRef`、在 `storage/journal.ts` 水合前捕获 `RequestMeta.resultBodyArtifactRef`、在 `records/metaIndex.ts` 与 `runtime/collaboration/inbox.ts` 彻底清除 `<= 8 KiB` 内联图片 `sha256` 误索引；`observation/views.ts`、`observation/inputs.ts` 与 `observation/facts.ts` 分别提供 `projectBranches`（暖索引 0 正文 `pread`，按 `(createdSeq ASC, branchId ASCII ASC)` 排序）、`projectTurns`（省略 `conversationId` 解析目标分支前台对话，未知报 `404`）与 `ToolFactsQueryOptions`；`observation/artifacts.ts` 实现 `readBranchArtifact`（严格分支已提交引用校验与 `p1.` / `<64-hex>` 四级解析优先级，含无时间线节点会计提交的时间线区间规则与 `'flat'` 布局 `responseArtifactsDir` 路由；无论 `offset` 与文件大小均先执行 `lstatSync` + `O_NOFOLLOW` 防符号链接与整文件 SHA-256 验签后再切片，失败报 `503 artifact-unavailable`），并在 `Session` 与 `SessionInspector` 对称暴露 `branches()`、`turns(opts?)`、`toolFacts(opts?)` 与 `readArtifact(ref, opts?)`。

#### Scenario: 实时内存 SkillLoader、Session.updateMetadata 与多分支受控 readArtifact 端到端闭环
- **WHEN** 宿主以 `createSkillLoader({ roots, watch: { enabled: true } })` 装配 `AgentServer`，在运行期间修改磁盘技能及绑定资源触发 `skills_changed`，随后调用 `session.updateMetadata`、`rewind` 与 `inspectSession` 并经 `branches()`、`turns({ branchId })`、`toolFacts({ branchId })` 与 `readArtifact(ref, { branchId, offset, limit })` 导出轨迹与产物
- **THEN** 磁盘零 `.skill-blobs/` 与 `skills.json`；受影响未关闭对话精确收到 `skills_changed`；`updateMetadata` 零 `WatchEvent` 且经 `rewind` 与暖/尾/冷摘要完整一致；`Session` 与 `SessionInspector` 均零正文 `pread` 返回确定分支拓扑并逐字节验签读取 `.json`/`.bin`/`p1.`/`resultBody`/`preparedRef`，拒绝内联图片/孤儿/跨分支（`404`）与符号链接/篡改文件（`503`）

### Requirement: 纯绑定控制语义、工具参数与调度观测、零盘 artifactSource 与第 16 类 usage Watch 事件的模块落点
TypeScript 实现 SHALL 在 `src/records/{branchMetaView,metaIndex}.ts`、`src/storage/secondaryIndex.ts`、`src/runtime/{sideband,context/request,tools/records,tools/arguments,tools/evidence,scheduler/schedulingTurn,execution/types,execution/boundary,execution/sampling,execution/builtins,execution/dispatch,execution/recovery,execution/turnDriver}.ts`、`src/observation/{artifacts,facts,toolEvents,watch}.ts` 与 `src/session/{directive,events,inspector,session}.ts` 中兑现 `0.12.0` 跨语言共同合同（链接根 [v0-12-0-observation-watch-and-followup-semantics](../../../../openspec/changes/v0-12-0-observation-watch-and-followup-semantics/design.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 与 [session-service](../../../../openspec/specs/session-service/spec.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION = 4` 与严格 6 层无环 DAG）：
1. **纯绑定指令与轮次后顺序排空**：`session/directive.ts` 经 `execution/boundary.ts#applyBindingDelta` 执行顺序预检（`steer`/`interrupt` 仅投影待决 `interrupt`/`steer`，`followUp` 再沿已排队 `followUp` FIFO 投影），且边界与排空应用均按最新 `activeBinding` 顺序合入增量（含跨模型清理 `effort`、夹紧 `maxOutputTokens` 与 `nextMaxSessionTokens`）而绝不以过期提交快照覆盖；`execution/turnDriver.ts` 对 `idle` 纯绑定 `followUp`/`steer`/非空 `interrupt` 在无既有队列时直接原位提交（同批原子对账 `BINDING_KEY`、按 `pointReady` 写安全点、`lifecycle: 'idle'`、不创建幽灵轮次且省略 `turnId`），当 `followUp` 遇既有持久化排队指令时严格 FIFO 入队并同步分配 `drainPromise`；轮次收口、`resume()` 与兼容态 `recover()`（经 `TurnDriverHost.isCompatible` 与 `SessionRecoveryContext.drainIdleConversation` 守卫）在单提交锁内单批顺序吸收全部连续前导纯绑定指令（遇消息指令仅开唯一轮次；无消息指令且无待决 `ask_user` 时自动唤醒 `wake: 'always'` 收件箱；仅吸收纯绑定则保持 `idle` 并写安全点）；`driver.whenIdle()` 与 `session.whenIdle()` 同步等待 `drainPromise`；
2. **工具 `callId`、参数检视、`schedule.delivered` 与有界 `WatchEvent(tool)`**：`runtime/tools/records.ts` 在 `CallRecord` 顶层持久化可选 `callId`（兼容旧 v6 日志回退 `schedule.callId`）并在 `CallSchedule` 新增可选 `delivered?: boolean`；`runtime/scheduler/schedulingTurn.ts#buildScheduleDeliveredChanges` 与 `runtime/execution/sampling.ts` 严格在启用调度且 `stop === 'stop' | 'tools'` 时于同一原子提交批次将已投递（含 `scheduling.results` 与 `immediateReceipts`）非运行源调用置为 `schedule.delivered = true`；`runtime/tools/arguments.ts#inspectRawArguments` 在 `<= 4096 B` Watch 判定前先按精确键集合区分 `{ argumentsRef, bytes }`（`bytes > 65536`）与 `{ _oversizedBytes }`（`> 1048576`），`runtime/tools/evidence.ts#readVerifiedRegularArtifact` 提供统一防符号链接与整文件 SHA-256 验签（失败报 `503 artifact-unavailable`）；`observation/facts.ts` 在 `ToolFactView` 常驻零 `artifacts/` I/O 元数据（`callId`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`）并为 `toolFacts`/`toolFactsByRefs` 新增 `includeArguments?: boolean`（默认 `false`，开启时还原 `rawArguments`［超大省略］与 `prepared`［保留 `false`/`0`/`""`/`{}`］）；`observation/toolEvents.ts` 丰富 `ToolEvent` 字段且仅在严格非内部标记内联且 UTF-8 `<= 4096 B` 时附带 `rawArguments`；
3. **零磁盘 I/O `artifactSource` 与 `ArtifactSlice.source`**：`records/branchMetaView.ts` 与 `storage/secondaryIndex.ts` 暴露 `firstCallChangeIndex` 与 O(1) `attemptByKey`；`observation/artifacts.ts#resolveBranchArtifactSource` 零 `artifacts/` 读取且零日志正文 `pread` 实现跨语言确定性归属优先级与破平序（`p1.` → `(a1) evidence` → `(a2) args` → `(a3) prepared`［各按最早 `(firstCommitSeq, changeIndex)`］→ `(b) RequestMeta.resultBody`［合并时间线与会计请求按 `(commitSeq, requestRef)`］→ `(c) continuationDigest` → `(d1) CallMeta.receiptImageRefs` 优先于 `(d2) MessageMeta.imageArtifactRefs`［`(conversationId, messageIndex)`］），由 `Session` 与 `SessionInspector` 对称暴露 `artifactSource(artifactRef, options?)` 并在 `readArtifact` 返回的 `ArtifactSlice.source` 上附带同一归属元数据；
4. **第 16 类 `WatchEvent(usage)` 与 `probe` 用途对齐**：`runtime/context/request.ts` 将 `RequestPurpose` 对齐为 `'turn' | 'sideband' | 'probe' | 'compaction' | 'recall'` 并在 `runtime/sideband.ts` 将 `spec.kind === 'probe'` 映射至 `'probe'`；`runtime/execution/builtins.ts` 在 `recall_context` 辅助合成失败时提交 `failedAttempt` 消除泄漏；`session/session.ts#commitInternal` 在追加前以 O(1) `attemptByKey` 采集 `prevAttemptStatuses` 并将 `AttemptObservations` 富集后的实际落盘批次传入 `session/events.ts#publishSessionWatchEvents`；`events.ts` 在早阶段严格早于同批 `turn_completed`/`turn_failed`/`turn_cancelled` 发射 `UsageWatchEvent`（仅当 `attempt:*` 首次跳变至终态且过滤后的五维用量含至少一个非负安全整数［含 `0`］）。

#### Scenario: 四大支柱在单会话端到端闭环且零新增依赖、零盘 artifactSource 与早阶段 usage 排序成立
- **WHEN** 会话依次提交 `idle` 纯绑定变更与排队连续绑定+消息指令、执行异步调度工具（含 `<= 4 KiB` / `> 4 KiB` / `> 64 KiB` / `> 1 MiB` 参数与假值 `prepared`）、运行 `probe`/`sideband`/`compaction`/`recall` 并删除磁盘产物后调用 `artifactSource`
- **THEN** `idle` 纯绑定变更零幽灵轮次且排队顺序吸收零覆盖；`ToolFactView` 与 `WatchEvent(tool)` 精确呈现 `callId`、`schedule.delivered` 与安全参数边界；`artifactSource` 零盘 I/O 且按确定性破平序返回归属；`WatchEvent(usage)` 覆盖全部 5 类用途并严格早于同批轮次终态事件发射

### Requirement: 自动模型退避重试、无散文结构化诊断、第 17 类 attempt_retry 与可选 DefaultProtocol 代理支持的模块落点
TypeScript 实现 SHALL 在 `src/errors/modelError.ts`、`src/definitions/profile.ts`、`src/surface/snapshot.ts`、`src/llm/{proxy,httpTransport,defaultProtocol,transportDiagnostics,protocol,openaiResponses,anthropicMessages,attempt}.ts`、`src/runtime/{modelRetry,sideband,execution/types,execution/quotas,execution/sampling,execution/builtins,execution/settle}.ts`、`src/observation/{views,watch}.ts`、`src/session/{events,conversation,session}.ts` 与 `src/index.ts` 中兑现 `0.13.0` 跨语言共同合同（链接根 [v0-13-0-model-retry-and-transport-diagnostics](../../../../openspec/changes/v0-13-0-model-retry-and-transport-diagnostics/design.md)、[async-execution-engine](../../../../openspec/specs/async-execution-engine/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md) 与 [session-service](../../../../openspec/specs/session-service/spec.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION = 4` 与严格 6 层无环 DAG）：
1. **`Profile.limits.modelRetry` 双入口校验与规范归一化**：`definitions/profile.ts` 与 `surface/snapshot.ts` 共同校验 `ModelRetryOptions`（拒绝未知键、越界/非整数、非布尔及有效 `maxDelayMs < initialDelayMs`［含 `maxAttempts === 1`］报 `400 invalid-profile`），并将缺省、`{}` 与显式默认值归一化为同一 4 字段规范描述符（保证 `updateSurface.changed` 无误报且不进入 `implementationHash` v6）；`session/session.ts#updateLimits` 严拒未知键（含 `modelRetry`）报 `400 invalid-limits`；
2. **步内有界指数退避重试与第 17 类 `attempt_retry`**：`runtime/modelRetry.ts` 位于 `L4 runtime/` 且严格低于 `sideband.ts` 与 `execution/`，提供等抖动退避与 `Retry-After` 上界钳位、基于 `util/time.ts#callLater` 的 0ms 抢占休眠及 `buildAttemptRetryEvent`；`execution/sampling.ts`、`sideband.ts` 与 `execution/builtins.ts`（`recall_context` 辅助合成，同步接入 `streamIdleTimeoutMs`）统一实现同 `requestRef` 多尝试序号 `attempt:<ref>:1, 2, ...`（不重写 `request:<ref>`）、逐次独立 `AttemptObservation` 与凭证重解析、失败提交前捕获 `hadDelta` 供 `retryOnMidStream` 裁决、休眠后推进 `maxTurnModelCalls`（不掩盖模型错误）、`turnDurationMs` 休眠超期收敛、旁路休眠取消守卫，并在失败尝试提交后（晚于同批 `usage`）发射经关闭会话守卫的 `AttemptRetryWatchEvent`（非轮次用途省略 `turnId` 且 `hadDelta: false`）；
3. **协议/L2 无散文结构化诊断、严格抢占序与 15 码单源 `modelRetryable`**：`llm/transportDiagnostics.ts` 默认 sink 为 no-op（零 `stderr` 输出）；`llm/{protocol,openaiResponses,anthropicMessages}.ts` 统一解析 `Retry-After` 并附带受控 `details`；`llm/attempt.ts` 将空流归类为可重试 `incomplete-stream`、将 `stream-idle-timeout` 归一为可重试 `ModelError` 并执行 `external cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占序，提供按码白名单 `publicDiagnostics(code, details)`（保留 `model-error` 的 `upstream.type` 并剥离 `upstream.message`）与 `attemptNumber` 参数化记录构造；`execution/settle.ts#finalizeFailedTurn` 保留脱敏 `ModelError.details` 与非模型 `ServiceError.details`；`observation/views.ts` 维护 15 码单源 `MODEL_FAILURES`/`RETRYABLE_FAILURES` 读期派生 `retryable`（不落盘）；
4. **零依赖可选 `DefaultProtocol` 代理支持**：`llm/proxy.ts` 实现构造期 `400 invalid-proxy` 校验、UTF-8 Basic 认证（含 `user@`）、统一 `noProxy` 匹配器（`*`/域名后缀/精确主机与 IP/`[::1]`/`:port`/IPv4+IPv6 CIDR）与每请求 `env` 解析（小写优先、无 `://` 归一 `http://`、非法/`socks5://` 时 fail-closed 为无泄露错误）；`llm/httpTransport.ts` 基于 Node 标准库 `http`/`https`/`tls` 实现直连 `fetch` 快路径与代理正向/HTTPS `CONNECT` 隧道（TLS-in-TLS、`socket.unshift(head)`、IP 字面量省略 SNI、零上游头泄露、`204/205/304` 空体 `Response`、`rawHeaders` 保留重复头、禁跟随 3xx 与全阶段 `AbortSignal` 清理且不抢占协议错误归因）；`llm/defaultProtocol.ts` 保持直连 `defaultProtocol` 并导出 `createDefaultProtocol({ proxy })`，通过私有 `WeakMap` 在 `llm/attempt.ts` 中维持共享 `wireModelId` 的精确目录项路由。

#### Scenario: 五大支柱端到端协同且默认零 stderr、零新增依赖与零代理凭据泄露
- **WHEN** 宿主使用 `createDefaultProtocol({ proxy })`（覆盖默认直连、`env` 含 fail-closed `socks5://` 与带 UTF-8 Basic 认证/`noProxy` 的 `custom` HTTP/HTTPS-CONNECT 代理）及含 `limits.modelRetry` 的 Profile 运行主推理与辅助用途，依次遭遇可重试传输/限流/流空闲超时、中段 delta 失败、退避休眠中取消与前向代理 `407`
- **THEN** 默认进程 `stderr` 输出 0 字节；可重试故障自动按序提交 `attempt:<ref>:k` 并轮换凭证、发射 `attempt_retry` 且在 `turns()`/`turn_failed.details` 保留脱敏结构化诊断；代理请求严禁向 `CONNECT` 发送上游认证头、严禁自动跟随 3xx、`407` 落无详情 `invalid-request`，且任何错误、日志或 `WatchStream` 均不泄露代理凭据

### Requirement: 单逻辑 Provider 多协议模型级覆写的模块落点
TypeScript 实现 SHALL 在 `src/definitions/provider.ts`、`src/surface/snapshot.ts`、`src/llm/{attempt,defaultProtocol,protocol,openaiResponses,anthropicMessages}.ts` 与 `src/index.ts` 中兑现 `0.14.0`（`model-catalog@0.6.0`）跨语言共同合同（链接根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION = 4` 与严格 6 层无环 DAG）：
1. **模型级 5 项传输覆写与 TOCTOU 防护校验**：`src/definitions/provider.ts` 导出 `ProviderAuth`、`ProviderEndpoint` 与 `resolveEffectiveProvider`（经 `src/index.ts` 重导出），将 `ProviderModel`（以 `ProviderModelAddress` 联合类型约束单层 `baseUrl` 与 `endpoint.url` 互斥）与 `MODEL_KEYS` 扩展为 13 个 camelCase 键；`validateModels` 一次性读取每条模型的全部字段（借助 `readEndpointObject` 与 `validateAuth`）并返回零 `undefined` 自有键的新纯对象副本，严格拒绝显式 `null`，第 7 步仅按 14 个保留头+`'x-api-key'`+同对象大小写唯一性校验 `model.endpoint.headers`（不传入 `provider.auth.header`），第 8 步按有效 `type` 校验 `model.outputLimitField`，第 9 步统一在有效 `(effectiveAuth, effectiveHeaders)` 执行跨层 `auth.header` 冲突检查（`400 invalid-endpoint`）；
2. **幂等 `resolveEffectiveProvider`、剥离兄弟覆写与零漂移指纹**：`resolveEffectiveProvider(provider, entry)` 保持逻辑 `provider.id` 不变，对返回副本的 `models[]` 全量剥离 5 项传输覆写键（保留 8 项能力/身份键），按跨协议重置规则处理 `outputLimitField`、整对象替换 `auth`、按规则组合 `baseUrl`/`endpoint.{url,query,headers}`（支持空 `endpoint: {}` 继承与 `headers: {}`/`query: {}` 显式清空）且不产出 `undefined` 自有键，保证 `validateProvider(eff)` 恒通过且自定义 `Protocol` 装饰器改写不被下游 `defaultProtocol` 静默覆盖；`modelBindingHash` 基于 `resolveEffectiveProvider` 计算且保持既有单协议 Provider 与 v6 会话按位完全一致；
3. **目录预物化、规范 `updateSurface` 比较与协议路由贯通**：`src/surface/snapshot.ts` 的 `buildModelCatalog` 在每条 `ModelBinding` 上存储 `resolveEffectiveProvider(provider, entry)` 与剥离传输覆写的能力条目（保持 `surface.providers` 为原始已校验 `Provider[]`），统一覆盖 `sampling.ts`、`sideband.ts` 与 `builtins.ts`（`recall_context`）全五类采样用途的凭据解析与出站派发；`surfaceProviderCanonical` 同步归一化顶层与模型级 `endpoint.headers`/`auth.header` 大小写使仅大小写变更返回 `changed: false`；`llm/attempt.ts` 在派发至内置协议与自定义 `ProviderProtocol` 装饰器前统一物化有效 Provider（自定义协议采用非抛错条目查找），`llm/defaultProtocol.ts` 在 `defaultProtocol`/`createDefaultProtocol().stream` 中先调用 `uniqueWireEntry` 解析模型覆写再按有效 `type` 分发，`streamDefaultProtocol` 及三内置协议直调亦同步幂等解析。

#### Scenario: 单逻辑多协议网关端到端贯通全五类用途且装饰器改写完整保活
- **WHEN** 宿主注册含 `openai-responses`、`anthropic-messages` 与继承 `chat-completions` 模型的单一逻辑 Provider `router`，在会话中通过 `steer` 跨协议切换、`conversation_spawn` 派生子画像、执行 `sideband`/`probe`/`compaction`/`recall` 并经自定义 `Protocol` 装饰器改写 `req.provider` 后委托 `defaultProtocol.stream`
- **THEN** 全链路按规范目录键 `router/<slug>` 放行并解析各自有效 `credentialRef`/地址/头/协议线格式，跨模型切换剥离异源推理元数据并触发 Anthropic 无签名尾降级，装饰器对 `req.provider` 的运行时改写完整送达上游，既有单协议 Provider 的 `modelBindingHash` 按位不变且仅大小写热更新返回 `changed: false`

### Requirement: 工具参数历史完整性、上下文百分比感知输出上限与 L2 透明 requestBody 外置的模块落点
TypeScript 实现 SHALL 在 `src/util/json.ts`、`src/definitions/profile.ts`、`src/records/metaIndex.ts`、`src/surface/snapshot.ts`、`src/storage/{response,journalCodec,journal,fork}.ts`、`src/llm/anthropicMessages.ts`、`src/runtime/tools/{arguments,records,evidence,projection}.ts`、`src/runtime/context/{discovery,registry}.ts`、`src/runtime/scheduler/{scheduleProjection,schedulingTurn}.ts`、`src/runtime/execution/{dispatch,builtins,recovery,sampling}.ts` 与 `src/index.ts` 中兑现 `0.15.0` 跨语言共同合同（链接根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[conversation-runtime](../../../../openspec/specs/conversation-runtime/spec.md) 与 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION = 4` 与严格 6 层无环 DAG）：
1. **L0/L1/L3 动态输出预算与 `Profile.context` 规范化**：`util/json.ts` 提供 `sanitizeUtf8String`、`serializedInnerJsonBytes`、`alignUtf8Down`、`nextUtf8CodepointEnd`、`utf8CodepointPrefix`、`serializedPrefix`、`hasOnlyFiniteNumbers` 与 `parseStrictFiniteJson`；`definitions/profile.ts` 与包根 `index.ts` 导出 10 项输出上限常量（`TOOL_OUTPUT_BYTES_PER_TOKEN = 4`、`DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO = 0.10`、`MAX_TOOL_OUTPUT_CONTEXT_RATIO = 0.50`、`MIN_TOOL_OUTPUT_BYTES = 8_192`、`MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES = 4_096`、`MAX_TOOL_OUTPUT_BYTES = 262_144`、`DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES = 65_536`、`BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES = 393_216`、`MIN_BATCH_PER_CALL_OUTPUT_BYTES = 1_024`、`ERROR_CONTENT_MAX_BYTES = 8_192`）及确定性 IEEE-754 `resolveSingleToolOutputLimit` / `resolveToolOutputLimit`；`ContextOptions` 扩展 `toolOutputContextRatio?: number`（`(0, 0.5]`）与 `maxToolOutputBytes?: number`（`[4_096, 262_144]` 安全整数），由 `defineProfile` 与 `surface/snapshot.ts#buildHostSurfaceSnapshot` 双入口校验（拒 `null`/布尔/非有限/越界报 `400 invalid-profile`），并在 `surfaceProfileCanonical` 始终发射含有效默认值的规范 `context` 对象（不进入 `implementationHash` v6）；
2. **Pillar 1 历史参数完整性与 Anthropic 线层防御性回放**：`runtime/tools/arguments.ts` 实现 `minimalArgumentSummary`、`summarizeToolArguments`（null-prototype 防 `__proto__` 污染、UTF-8 码点序键排序、Tier-1 `<= 8,192` 序列化字节硬封顶、`_omittedFields` `<= 2,048` B / `<= 128` B/key / 最多 64 项 + `_omittedFieldCount`、`_preview <= 1,024` B 及均匀 `> 2 MiB` 处理）与 `selectMessageToolArguments`（在 `dispatch.ts` `BatchAdmit` 中扣减实际物理固定开销对 `896 KiB` 行上限留足余量，单调用 `<= 256 KiB` 序列化且整批 `<= 384 KiB` 原文保真，超限确定性降级 Tier-1 → Tier-2，保持 `call:<ref>.rawArguments` `64 KiB` 外置边界与 `inspectRawArguments` 不变）；`llm/anthropicMessages.ts#parseToolUseInput` 将空/空白转 `{}`、合法有限 JSON 对象原样透传、合法非对象 JSON 封装为 `{"_value": ...}`、非法/非有限/历史遗留截断字符串降级为 `<= 8,192` UTF-8 字节的 `{"_raw": ...}`，绝不静默丢弃为 `{}`；
3. **Pillar 2 全链路动态输出缩放、无冗余调度内容与分块安全**：全 4 处领域工具投影（`dispatch.ts` 前台/后台终态/后台服务就绪及 `recovery.ts` 存活待决审批续跑）与 `builtins.ts`（`read_artifact`、`load_skill`）统一注入按活跃模型 `contextTokens`、`profile.context` 与 `batchSize` 解析的 `effectiveLimit`；`projection.ts` 对带 `parts` 的 `toModelParts` 减半文本预算（同时在续读提示保留完整 `"limit":<effectiveLimit>`）、以基于 `serializedInnerJsonBytes` 的 UTF-8 码点二分查找取代 8 轮线性 `continuedText`、检测 `[artifact:<sha256>]` 追加越界转入 `continuedReceipt` 并将 `errorContent`/`boundedText` 独立封顶于 `8,192` 序列化字节；`evidence.ts` 移除内部 8192 限幅并二分保障 `serializedInnerJsonBytes(encoded) <= maxJsonBytes` 且保持 `{ value: page }` 内联零二次产物，`registry.ts` 同步更新 `READ_ARTIFACT_TOOL` 描述；`discovery.ts` 按 `skillInlineLimit`、`serializedInnerJsonBytes`、`minPreviewBudget` 与 `entry.name` 收缩构造 `load_skill` 回执；`dispatch.ts` 停止在新落盘 `call:<ref>` 写入冗余 `schedule.content`，`schedulingTurn.ts` 全部读点改经 `records.ts#resolveScheduledCallContent` 读取非运行 `receiptContent` 回退，同步更新 `records.ts#isCallResultProducer` 与 `records/metaIndex.ts#isResultProducer`、`parseCallSchedule`/`boundedResult` 放宽至 `MAX_TOOL_OUTPUT_BYTES` 序列化字节、`SCHEDULE_RESULT_BYTES = 393_216` 含单条保底前向推进；`dispatch.ts#commitBatchReceipts` 与 `sampling.ts` `deliveredChanges` 在单批预估超 `768 KiB` 时安全按 `<= 512 KiB` 分块落盘，且 `recovery.ts` 在同步配对带 `schedule.ack` 的未配对调用时同步标 `schedule.delivered = true` 并在 `schedulingTurn.ts#scheduleDeliveredAt` 尊重该标志杜绝崩溃恢复重投；
4. **L2 存储层透明 `requestBody` 外置**：`storage/response.ts` 新增 `INLINE_REQUEST_PAYLOAD_BYTES = 65_536` 与 `readRequestBody` 强校验器（校验精确允许键子集与 `Array.isArray(messages)`），拒绝输入预含 `requestBody` 字段；物理编码超 `64 KiB` 的 `request:<ref>` 自动将 `{ messages, tools?, scheduling?, schedulingHistory? }` 原子写入 `responseArtifactsDir` 并以 `requestBody: { artifactRef, bytes }` 替换（保留其余顶层内联字段以零开销维持浅 `readRequestResult`/`readRequestAnnouncedToolPool`、`metaIndex` 与 `artifactSource`），在 `decodeResponses` 中对任意含 `requestBody` 的 `request:` 行（含无 `result` 的 attempt-1 行）先行水合；`journalCodec.ts#collectCodecRefs`、`journal.ts`（`candidateFor`/`materializeRecordUncached`/`openWindow`）与 `fork.ts`（将 `requestBody.artifactRef + '.json'` 纳入 `responseFiles` 且忽略 `msg.toolCalls[].arguments` 中的 `_artifactRef`）全面贯通暖冷读与分叉。

#### Scenario: 200 KiB 工具参数原文保真、200K 上下文动态输出缩放与 10×120 KiB 透明 requestBody 外置端到端闭环
- **WHEN** 会话在 Anthropic/OpenAI/Chat Completions 上连续发出 16 KiB/200 KiB/350 KiB/1.1 MiB 与 10×55 KiB 并行 `write_file` 调用、在 200K 模型执行大输出/`toModelParts`/`\u0000` 转义/8 路并行/`read_artifact`/`load_skill` 与后台服务就绪暖索引续读，并在 10 轮 120 KiB 多轮对话后冷重开、`forkSession` 与 `inspectSession`
- **THEN** 16 KiB 与 200 KiB 参数在后续线协议 100% 原文回放且 350 KiB/1.1 MiB/并行溢出与遗留截断日志安全降级为合法摘要或 `{"_raw": ...}`；每条物理日志行严格 `<= 1 MiB`；200K 工具输出按 80,000 B（多模态减半 40,000 B、8 路并行 20,000 B、错误解耦 8,192 B）动态缩放且零二次 `read_artifact` 产物；新落盘调用零冗余 `schedule.content` 且暖索引 `read_artifact` 与恢复防重投成立；所有 `> 64 KiB` 的 `request:<ref>` 透明外置 `requestBody` 并经冷重开、`forkSession` 与 `SessionInspector` 无损还原

### Requirement: 模型全生命周期控制、跨协议热切加固、1M 压缩恢复闭环与 O(1) 向上校准的模块落点
TypeScript 实现 SHALL 在 `src/definitions/{profile,tool}.ts`、`src/records/{branchMetaView,conversation,metaIndex,runtimeEvent}.ts`、`src/storage/{journalIndex,secondaryIndex}.ts`、`src/surface/snapshot.ts`、`src/llm/{wire,projection,types,attempt,protocol,openaiResponses,anthropicMessages}.ts`、`src/runtime/{collaboration,context,execution,sideband}.ts`、`src/observation/{watch,activity}.ts`、`src/session/{session,conversation,directive,events,registry,timeline}.ts` 与 `src/server/surfaceUpdate.ts` 中兑现模型全生命周期、跨协议热切与压缩校准跨语言共同合同（链接根 [v0-18-0-model-lifecycle-cross-protocol-and-compaction](../../../../openspec/changes/v0-18-0-model-lifecycle-cross-protocol-and-compaction/design.md)，零新增运行时依赖、配合当前 `SESSION_SCHEMA_VERSION = 7` 与侧车 `INDEX_VERSION = 6` / `VALIDATION_FAMILY = 'journal-dense-v6'` 并保持严格 6 层无环 DAG）：
1. **模型/`effort` 出生绑定统一与安全边界热切**：`runtime/context/selection.ts` 提供统一出生绑定解析 `resolveInitialBinding`（`ProviderModel.reasoningEfforts` 省略视为 `[]`、统一 `400 model-not-allowed`［`allowedModels`］/`400 effort-not-allowed`［`supportedEfforts`］/`400 invalid-sampling`［`{ maxOutputTokens, limit }`］、兼容 `activeBinding.effort = null` 与 `maxOutputTokens = null`）；`CreateChildConversationInput`、`conversation_spawn`、`SpawnResolveContext`/`SpawnResolution` 与 `conversation_observe` 齐平模型与推理档位字段；`turnDriver.ts` 的 `waitForRound` 改用 `hasInterruptiveBoundary() || wakeableInbox`；新增 `session.conversations.configure`、`handle.configure`、可选 `Profile.delegation.allowConfigure`（默认 `false`）及第 7 内置协作工具 `conversation_configure`（单调粘性挂载）与第 18 类 `WatchEvent` `conversation_binding`（`session.ts` 预提交快照 `prevConvBindings`）；
2. **跨协议与同键换网关热切加固**：`assistant` 消息持久化可选 `modelBindingHash`，`ModelPayload` 顶层透传 `(activeModelKey, activeModelBindingHash)` 给 L2 三协议与 `estimateInputTokens`；三协议（含 `chat-completions`）统一经 `isSameOriginModel` 门控并由 `llm/projection.ts` 按固定管线序执行 `buildProtocolToolIdMap`（仅扫描真实工具 ID，合规零改动）与 `sanitizeWireToolArguments`；`records/runtimeEvent.ts` 与 `RESERVED_TOOL_NAMES` 登记 `route_handoff`，在 `BoundaryCommit`（暂停/配额检查之后）单次原子追加同轮实际换路由原生 `role: 'event'` 交接；
3. **1M 压缩恢复闭环与 O(1) 同路由向上校准**：`Profile.context.compaction.{maxOutputTokens, effort}` 与手动 `compact()` 前置参数严检齐平，移除 `4096` 硬锁与压缩盲目继承 `effort`；收紧 `llm/wire.ts` 零散文 `isContextOverflow`（含 2xx 非 SSE 信封与防限流/`max_tokens` 误伤），在 `execution/sampling.ts` 落地单次 `BlockingCompact` + 全新冻结 `request:<newRef>` 恢复重发（先检配置/额度/截止、不重扣 `maxTurnSteps`、按 `cancel > interrupt > turnDurationMs` 先判抢占）并统一前检 `400 context-overflow` 与封闭 `compaction_settled` 诊断（`'no-units'`/`'stop-length'`/`'compaction-input-too-large'`）；`FrozenRequest` 与 `RequestMeta` 持久化/索引原始未校准 `estimatedInputTokens` 与 `modelBindingHash`，配合 `INDEX_VERSION = 6` 按分支区间可见性与 `requestCommitSeq > max(coveredThroughSeq, compactionViewCommitSeq)` 及 `'input' ∈ finalFields` 实现严格 O(1) 暖冷等价向上校准；
4. **`updateSurface` 活跃分支收窄与 `rewind()` 完整性门禁**：`server/surfaceUpdate.ts` 仅扫描活跃分支、活跃排队 `pending-directive` 与 `pendingSpawn` 预留（含 `{ profileKey, model, effort? }`）并启用 `surfaceShrunk` 快路径；`session/timeline.ts` 的 `executeSessionRewind` 在入口校验 `ensureCompatible()` 并在提交 `forkNode` 前核验目标分支（含 `rootProfileId` 与已关闭对话）引用完整性及当前 Schema v7 单哈希结构漂移，失配一律原子返回 `409 implementation-incompatible`。

#### Scenario: 跨协议热切、1M 溢出单次阻塞压缩重发、INDEX_VERSION v6 暖冷等价校准与活跃分支 updateSurface/rewind 门禁端到端成立
- **WHEN** 会话完成模型配置切换（含 `configure()` 与 `conversation_configure`）、跨协议长/特殊 `tool_call_id` 切换、上游 `context-overflow` 触发单次阻塞压缩重发、高密度载荷向上动态校准（暖开与删索引冷开对比），并执行冻结分支模型退役热更新后尝试 `rewind` 至该冻结分支
- **THEN** 全链路行为与跨语言合同逐项一致，`INDEX_VERSION = 6` 暖冷开校准结果完全等价，冻结分支退役热更新成功放行且 `rewind` 原子返回 `409 implementation-incompatible`

### Requirement: Schema v7 原生运行事件、按委派子 Turn 解耦的正式委派引擎与三语言用量/错误码齐平的模块落点
TypeScript 实现 SHALL 在 `src/definitions/{taskBoard,tool}.ts`、`src/errors/serviceError.ts`、`src/records/{branchMetaView,closure,conversation,delegation,message,metaIndex,runtimeEvent,timeline}.ts`、`src/storage/journalIndex.ts`、`src/surface/{implementation,snapshot}.ts`、`src/llm/{anthropicMessages,attempt,openaiResponses,projection,protocol,types}.ts`、`src/observation/{artifacts,usage,views,watch}.ts`、`src/runtime/{interaction,sideband,taskboard}.ts`、`src/runtime/collaboration/{ask,delegate,delegationLifecycle,inbox,observe,send,spawn,waitGraph}.ts`、`src/runtime/context/{messages,recall,registry,request,selection,units}.ts`、`src/runtime/execution/{boundary,builtins,compaction,dispatch,recovery,sampling,settle,turnDriver,types}.ts`、`src/runtime/scheduler/{scheduleProjection,schedulingTurn}.ts`、`src/runtime/tools/{imageArtifact,projection,records}.ts`、`src/runtime/prompts/runtime/delegation.md`、`src/server/sessionReadOnly.ts`、`src/session/{conversation,directive,events,registry,session,timeline}.ts` 与 `src/index.ts` 中兑现 `0.19.0`（Schema v7 架构收口）跨语言共同合同（链接根 [v0-19-0-schema-v7-native-events-and-delegated-turns](../../../../openspec/changes/v0-19-0-schema-v7-native-events-and-delegated-turns/design.md)，零新增运行时依赖、严格保持 6 层无环 DAG）：
1. **Pillar 1 — Schema v7、索引 v6 与原生 `role: "event"`**：升级 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` descriptor `version = 7`（旧版含 v6 与未来版在首行预检一律报 `409 session-schema-unsupported { found, supported: 7 }`）与侧车索引 `INDEX_VERSION = 6`（`VALIDATION_FAMILY = 'journal-dense-v6'`）；新增 `src/records/runtimeEvent.ts` 彻底取代并删除 `src/records/synthetic.ts` 与遗留死代码 `kind?: 'interrupt'`/`isInterruptNote`，定义封闭 12 类 `RUNTIME_EVENT_KINDS`（9 类持久化 + 3 类瞬态专属）与 `ROUTE_HANDOFF_CONTENT`；`SidebandCommit.recordEvent(spec)` 严格白名单校验 9 类持久化事件（拒绝未知/瞬态名报 `400 invalid-input`，逃逸句柄报 `409 sideband-sealed`），`ConversationRecord.stagedEvents` 取代 `stagedBackfills` 并在全退出路径维护全局不变量 `lifecycle === 'idle' => stagedEvents.length === 0` 且纳入 `pointReady()`；`records/closure.ts` 将 `role: 'event'` 纳入合法闭合边界；`runtime/scheduler/scheduleProjection.ts` 与 `schedulingTurn.ts` 退出动态 `role: 'system'`/`role: 'user'`，统一以持久化（`BoundaryCommit` 落盘，含多模态 `parts`）与瞬态（在途 `<tasks>`）原生 `role: 'event'` `tool_scheduling_results` 交付；`CompletionGate` Step ③ 统一以单条原生 `role: 'event'` 落盘 `strict_mode_nudge`、`task_board_settle_reminder` 与 `completion_settle_feedback`；精简 L2 `llm/projection.ts` 与三内置协议（删除合成工具配对状态机，仅未与 `tool_result` 合并的独立 `role: 'event'` 投影 `user` 刷新 Anthropic `lastPureUserIdx`，合并在 `tool_result` 后的 `route_handoff` 绝不刷新 `lastPureUserIdx`）；`ContextUnit`、`VALID_MESSAGE_ROLES`、`MessageSummary`（去 `synthetic` 增 `event?`、`role: 'event'` 携带 ISO `createdAt`）、`recall.ts`、`artifactSource` 与全量超集 `RESERVED_TOOL_NAMES` 同步对齐；
2. **Pillar 2 — 持久化 `delegation:<callRef>`、第 8 协作工具 `conversation_delegate`、`CompletionGate` Step ② 与统一 `DependencyWaitGraph`**：新增 `src/records/delegation.ts`（含 `metaIndex.ts` `kind: 'delegation'` 索引、`artifactRefs`/`producerCallRefs` 持久化与有界 `outcome`）及 `src/runtime/collaboration/{delegate,delegationLifecycle}.ts`；`conversation_spawn` 改为可选非空白 `prompt` 与单批次原子提交（同时落盘 `active` 子对话、`msg:0`、`turn(running)`、`delegation:<callRef>` 并按锁序 `commitMutex -> waitGraph` 登记镜像边）；新增第 8 内置协作工具 `conversation_delegate`（随 `canComm` 挂载，Segment 2 紧接 `conversation_ask` 后、`conversation_send` 前，同步更新 `prompts/runtime/delegation.md` 与 `selection.ts`，严格校验 `400 self-target-forbidden`/`404 conversation-not-found`/`409 target-closed`/`409 target-paused`/`409 deadlock-detected`，实现 `1 delegation = 1 dedicated Turn` 专责轮与 `hasTransferredArtifacts`/`resolveSessionArtifactProducer` 跨 `inbox:* ∪ delegation:*` 产物交接）；`conversation_send` 收口为复数 `artifactRefs` 并按 `autoWake` 持久化 `wake`；`ObserveItem` 新增 `lastTurnId?`，`observe(wait=true)` 响应未见已结案委派唤醒且仅在 `PairReceipts` 精确匹配 `lastTurnId === d.targetTurnId && (lastTurnStatus !== 'running' || lifecycle === 'paused')` 时置 `observedByDelegator = true`；`CompletionGate` Step ② 实行唯一 4 级判定序，接入 `enterSuspendPhase()`、`turnDurationMs`（`408`）、QNX 迟到隔离、POSIX `SIGTTIN` 严格非空传递 HITL 时钟冻结（`InteractionChannel -> waitGraph.notify` 双向唤醒）、POSIX `WUNTRACED` 暂停结案与选择性委派队列回收（保留普通宿主 `followUp`）、OTP `DOWN` 关闭结案、`interrupt(reclaimQueuedInputs)` 与 `recover()` 全部 4 类委派恢复分支（含 `PauseReason: 'implementation-drift'`）；`DependencyWaitGraph` 移除隐式父子边与 `wouldCycleOnReparent`，统一维护 `explicit ∪ activeDelegation`；
3. **Pillar 3 — `usage-statistics@0.4.0`、`confirmedSessionTokensLowerBound` 与三语言错误码/状态码统一**：`observation/usage.ts` 容忍顶层 `usage: null`/`finalFields: null`（子字段 `null` 仍报 `503 corrupt-session`）、全部分组排序采用真 Unicode 标量码点升序（`codePointAt`，使 `U+E000 < U+10000` 与 Python/Rust UTF-8 字节序严格一致）并新增独立 `confirmedSessionTokensLowerBound`（仅累加 `finalFields` 确认的 `input`+`output`，超安全整数报 `503 usage-overflow`；`boundary.ts` 仅在设置 `maxSessionTokens` 时经 `getConfirmedSessionTokensLowerBound` 执行扫描）；`session.ts#resume` 实现 5 态统一矩阵（`409 conversation-closed`、空闲排空含 `wake: 'always'` 收件箱、`409 not-paused`、`429 session-token-quota-reached { limit, actual }`、恢复暂停），`directive.ts` 对 `paused(quota_paused)` 的唤醒性指令实施 `Joint Preflight` `429` 零副作用门控；统一 `499 cancelled`、`400 conflicting-behaviors`、`400 invalid-output`、`409 sideband-sealed`、`404 artifact-not-found`、`404 profile-not-found`、`409 rewind-busy`、`404 rewind-point-not-found`、`400 invalid-request-id`（`rewind.operationId`），以及恢复期 `interrupted-by-crash`/`interrupted-unknown`（`effectUncertain: true`）与活态取消/关闭 `result-unknown`（`effectUncertain: true`）；
4. **Pillar 4 — 实时默认模型观测 `modelDefaults()`、开放式 `bindingFallback` 与运行时深度加固**：新增 L3 `src/surface/bindingFallback.ts` 导出 `ModelDefaultsSnapshot`/`ProfileModelDefaults`（字段 `fallbackEffort`，无旧别名，定义为内置回落策略针对该 Profile 默认模型推导出的档位；出生省略 `effort` 仅采纳兼容 `defaultEffort`，不自动发送单档位 `effort`）/`ModelCapabilitySummary`/`BindingFallbackPolicy`/`BindingFallbackContext`/`BindingFallbackDecision`/`ResolveBindingFallback`/`BindingFallbackReason`/`BindingFallbackPhase`、三级 `resolveFallbackEffort(profile, targetEntry)`、按 `HostSurfaceSnapshot` 键控 `WeakMap` 深度冻结 O(1) 缓存的 `projectModelDefaults` 与单一纯解析器 `resolveBindingWithFallback`；`AgentServer` 暴露零副作用 O(1) 缓存零密钥 `modelDefaults()` 并支持 `AgentServerOptions.bindingFallback`（默认 `'fallback'`，非法配置报 `400 invalid-server-config`），`session.ts` 区分真冷开漂移（`coldOpenDrifted`）与在线兼容会话（在线 `updateSurface` 恒用 `'surface_update'`、运行期 `implementationStatus()`/`ensureCompatible()` 与 `prevSurface` 校验恒用 `'execution'`，仅真冷开与未重绑冷漂移会话用 `'open'`；只读诊断字段统一命名为 `invalidFallbackBindings`），`surfaceUpdate.ts` 扩展 `isSurfaceShrunk` 检测 `reasoningEfforts` 收窄并将 `pendingSpawn` 扩展为 `{ profileKey, model, effort? }`（收缩到在途 `pendingSpawn` 始终报 `409 model-in-use`/`409 effort-in-use`），非法回调或抛错在写/热更新/回退/重绑/执行阶段 fail-closed 报 `400 invalid-fallback-binding` 而在只读 `view`/`open` 置 `compatible: false` 并记入 `invalidFallbackBindings`，所有写边界仅对 `lifecycle !== 'closed'` 对话物化回落绑定并附带 `conversation_binding.fallbackReason?`（已关闭对话永不改写），所有读/辅助消费点内存等效解析并钳位 `maxOutputTokens`；`records/conversation.ts`、`records/{branchMetaView,metaIndex,timeline}.ts`、`storage/journalIndex.ts`、`collaboration/{delegate,inbox,delegationLifecycle}.ts`、`session/{conversation,session}.ts`、`execution/{boundary,settle,turnDriver,recovery}.ts` 落地紧凑取消墓碑（剥离正文/载荷）、`<= 512 KiB` 三条原子不变量可恢复分批关闭与超宽子树持久意图记录 `subtree-close:<targetId>`（`status: 'closing' | 'completed'`；Batch 1 原子落盘 `closing` + `targetId(closed)` + 前台回退，仅终批落盘 `completed` + `safePoint`；`closing` 期间 `pointReady()`/`hasOpenWork()` 报告未静止、全 13 处接纳入口与 `conversation_observe.acceptsSend` 均拒收整棵未封后代、`recover()` 按 `<= 512 KiB` 分批收敛关闭剩余后代并完成意图，绝不波及自闭 `ephemeral` 父对话的 `persistent` 子对话）、`conversation_delegate.targetId` 严禁 `.trim()`、`reparent` 全子树关闭屏障与 `ephemeral` 根守卫（`cid !== rootConversationId`）；`tools/schema.ts`、`context/compactionPlan.ts`、`prompts/compaction/selective-plan.md` 与 `execution/compaction.ts` 升级 OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`（`additionalProperties: false`、`anyOf`、联合 `type: string[]`、`keep`/`compact` 均接受 `preservedRefs: null | []`）并实现压缩前缀预算拟合（`[u_1..u_k]` 或零模型调用 `compaction-input-too-large`）；`records/{branchMetaView,metaIndex}.ts`、`storage/secondaryIndex.ts` 与 `context/request.ts` 实现严格 O(1) 追加/O(1) 查询且按 `(requestCommitSeq, attemptNumber)` 单调推进的 `finalFields.includes('input')` 校准槽位；`boundary.ts` 在 `Profile.context.compaction === undefined` 时禁用全部自动压缩；`llm/wire.ts` 将 `OVERFLOW_EXCLUSION_TOKENS` 提至最前并为大小类短语增设 `token`/`context`/`prompt` 守卫；`runtime/sideband.ts` 将 `explicitFlags`/`snapshotOverride` 从公开 `SidebandSpec` 移至内部第 3 参数 `InternalSidebandOptions`，并调整 Stage 3 提交序先原子落盘 `request.result + attempt(succeeded)` 再在锁外执行 `onComplete`（抛错时将 `sideband:<runId>` 结算为 `'failed'` 防止毒化 `pointReady()`）；收紧公开导出卫生（`Session.journal` 改为 `private readonly` 并仅在内部模块提供 `getSessionJournalForInternal`、`src/index.ts` 移除内部类型 `CreateConversationOptions`）；`execution/{sampling,boundary}.ts` 统一重设定时器避免提前唤醒竞态；`execution/builtins.ts` 为 `recall_context` 辅助合成补齐发前 `availableInputBudget` 守卫。

#### Scenario: Schema v7 原生事件、委派子 Turn 黄金交错场景、modelDefaults/bindingFallback 与运行时深度加固端到端成立
- **WHEN** 运行 `v0.19.0` 对抗套件覆盖旧版 v6 卷拒收、12 类事件白名单与 `stagedEvents` 静止不变量、Anthropic `lastPureUserIdx` 合并/独立事件双分支、黄金场景 A–D、确认下界 `quota_paused`、`resume()` 5 态矩阵、`modelDefaults()` O(1) 缓存与三级 `fallbackEffort` / `bindingFallback`（`'fallback'`/`'strict'`/回调/在线 `'surface_update'`·`'execution'` vs 真冷开 `'open'` 相位保真/`409 effort-in-use`/`400 invalid-fallback-binding`/`invalidFallbackBindings`/已关闭不可变）、`> 512 KiB` 分批关闭与 `subtree-close:<targetId>` Phase 1 中途崩溃屏障/全入口拒收/`recover()` 收敛（且不关闭自闭 `ephemeral` 的 `persistent` 子对话）、`conversation_delegate` 原始 `targetId`、真 Unicode 标量码点用量排序、`conversation_observe.acceptsSend` 关闭屏障、`reparent` 全子树屏障、OpenAI `strict: true` 压缩 Schema 与前缀预算拟合、O(1) 确认校准、省略 `compaction` 禁自动压缩、收紧 `isContextOverflow`、`recall_context` 预算守卫、`sideband` `onComplete` 抛错终态守卫与公开导出卫生检查
- **THEN** 全部测试（含 `npm run check`、`npm test`、`npm run test:package` 与 `openspec validate --all --strict`）零报错通过，持久日志零 `synthetic: true` 写入，暖冷重开与无锁检视结果 100% 等价

### Requirement: Pre-1.0 公开 API 冻结、跨语言边界收口与 6 层无环架构重构的模块落点
TypeScript 实现 SHALL 在 `src/util/async.ts`、`src/definitions/{profile,tool}.ts`、`src/records/{branchMetaView,conversation,delegation,metaIndex}.ts`、`src/storage/{journalIndex,secondaryIndex}.ts`、`src/llm/{estimate,protocol,openaiResponses,anthropicMessages}.ts`、`src/surface/{concurrency,implementation,snapshot}.ts`、`src/runtime/collaboration/{inbox,terminate,delegationLifecycle}.ts`、`src/runtime/prompts/runtime/delegation.md`、`src/runtime/tools/projection.ts`、`src/runtime/context/{registry,request,selection,synthesis,units}.ts`、`src/runtime/execution/{boundary,builtins,compaction,dispatch,driverControl,driverDrain,recovery,recoveryHitl,settle,turnDriver,types}.ts`、`src/session/{commitCoordinator,configure,conversationHandle,directive,directiveValidation,events,registry,session,sidebandPort,spawnDelegate,subtreeStop}.ts`、`src/server/{agentServer,sessionLifecycle}.ts` 与 `src/index.ts` 中兑现 `0.20.0` 跨语言共同合同（链接根 [2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor](../../../../openspec/changes/archive/2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor/design.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 7` 与 v0.19.0 卷 100% 兼容、升级可丢弃索引至 `INDEX_VERSION = 7` / `VALIDATION_FAMILY = 'journal-dense-v7'` 并满足严格 6 层无环 DAG 且 0 SCC）：
1. **Pillar 1 — Pre-1.0 公开 API 冻结（零旧别名）**：`session.conversations.terminate(id)` 与 `ConversationHandle.terminate()` 取代 `close`，内置工具 `conversation_terminate`（`src/runtime/collaboration/terminate.ts`）取代 `conversation_close`（位于 `COLLABORATION_TOOL_NAMES` 紧接 `conversation_cancel`，`isReservedToolName('conversation_close')` 凭 `conversation_*` 前缀保持 `true`）；移除 `Session.closeConversation` 与 `DirectiveOptions.closeConversation`（传入经 `directiveValidation.ts#onlyKeys` 报 `400 invalid-input`，旧 v7 已结算 `pending-directive` 读路径宽容忽略）；`ConversationHandle` 不再提供 `close()` 且以 `submit(content, options?)` 取代 `followUp()` 形成统一 5 动词（`submit`/`steer`/`interrupt`/`directive`/`cancel`）；`Session.postToInbox` / `ConversationHandle.postToInbox` 及 `PostToInbox*` 取代 `postEvent` / `PostEvent*`（保留 v7 幂等键 `post-event:<cid>:<rid>`）；`Profile.delegation.maxOpenChildren` 与 `409 max-open-children`（`surface/snapshot.ts` 复用 `validateProfileDelegation`，`surface/implementation.ts` 保持内部 v7 描述符键 `"maxActiveChildren"` 编码 `maxOpenChildren` 零漂移）；`SessionMetaRecord.maxSessionTokens` 创建省略时继承 Profile 默认值、显式 `null` 清除默认并由 4 处配额点统一经 `resolveEffectiveMaxSessionTokens` 解析；`session.resume(id?)` / `conv.resume()` 省略默认前台并返回 `ResumeResult`（`status: 'resumed' | 'draining'`），`session/commitCoordinator.ts` 提供单提交锁全批原子 `session.resumeAll()`（入口先检打开与兼容、全目标预检配额与 `bindingFallback` 零半唤醒）；
2. **Pillar 2 — 跨语言边界收口**：`session/configure.ts` 与 `session/directiveValidation.ts#formatConfigureConversationResult` 使 `conversations.configure(id, patch)` 与 `conv.configure(patch)` 返回结构化 `ConfigureConversationResult`（`{ conversation, applied: 'immediate' | 'queued', model, effort?, maxOutputTokens? }`）；`session/directive.ts`、`session/configure.ts` 与 `runtime/execution/driverDrain.ts` 在 `lifecycle === 'idle'` 下严格按持久化 FIFO 顺序执行 `Joint Preflight`、`configure` 折叠与 `drain`（仅 `active` 轮次保持 `interrupt > steer > followUp`）；`session/sidebandPort.ts` 将 `inFlightSidebands` 升级为 `Map<runId, cid>` 并于 `finally` 通知唤醒，配合 `TurnDriver` / `CompactionCoordinator` / `subtreeStop` 回调彻底消除 `session.whenIdle()` 与 `conv.whenIdle()` 中的 `setTimeout` 轮询，且 `conv.whenIdle()` 按 `cid` 精确等待自身在途 `sideband`/`probe`/驱动/压缩/排空/关闭屏障而不阻塞无关兄弟；`server/agentServer.ts` 的 `profiles()` 强制调用 `assertOpen()` 并经 `server/sessionLifecycle.ts#cloneAndFreezeProfile` 返回深拷贝冻结副本；包根 `src/index.ts` 移除旧 `PostEvent*` 与重复 `MessagePage` 别名；
3. **Pillar 3 — 结构重构、协议感知估算与 O(turn delegations) 索引 v7**：`records/branchMetaView.ts`、`records/metaIndex.ts`、`records/delegation.ts` 与 `storage/{journalIndex,secondaryIndex}.ts` 升级索引至 `INDEX_VERSION = 7`（`VALIDATION_FAMILY = 'journal-dense-v7'`），在 `LifecycleMeta` 增加 `delegatorTurnId?`/`deliveredToDelegator?`/`observedByDelegator?` 并在 `SecondaryMetaIndex`/`LazyBranchView`/`OverlayRecords` 维护 `(delegatorCid, delegatorTurnId)` 桶（`delegationsForTurn`），使 `CompletionGate` Step ② 零历史 `pread`；新建 L2 `src/llm/estimate.ts` 严格执行层内 DAG `projection -> {protocol, openaiResponses, anthropicMessages} -> estimate`（零回指 `protocol.ts`），统一先剥离活图 `parts` 再调用目标协议出站编码器估算 Token；将 `raceWithAbort` 移至 L0 `src/util/async.ts` 消除 `compaction.ts <-> types.ts` 环，将 `SpawnResolveContext`/`SpawnResolution`/`ResolveSpawn` 移至 L1 `src/definitions/profile.ts`，将 `CommitMutex`/`ToolRetirementTracker`/重入守卫抽至 `src/surface/concurrency.ts`，并将 `conversation.ts`/`turnDriver.ts`/`session.ts`/`directive.ts`/`agentServer.ts`/`recovery.ts` 拆分为单一职责高内聚模块，确保全仓 `src/**/*.ts` 严格满足 0 上行依赖、0 含 type-only 边的 SCC。

#### Scenario: v0.20.0 三大支柱、黄金测试、包消费负向检查与严格 6 层无环 DAG 端到端成立
- **WHEN** 运行 `v0.20.0` 全量验收套件覆盖 G1（`terminate` vs `close`/`conversation_terminate`/`postToInbox`/`maxOpenChildren`/`conv.submit` 与零旧别名）、G2（前台默认 `resume(id?)`、`ResumeResult` 与单锁全批原子 `resumeAll()`）、G3（宿主 `configure()` 结构化回执）、Pillar 2（`idle` 严格 FIFO、零轮询 per-`cid` `whenIdle()`、`server.profiles()` 深冻结隔离）、Pillar 3.1（三协议感知 `estimateInputTokens`）、Pillar 3.2（索引 v7 O(turn delegations) 零历史 `pread`）与 Pillar 3.3（全量 `src/**/*.ts` 静态分层与 Tarjan SCC 检测），并执行 `npm run check`、`npm test`、`npm run test:package`（含 `@ts-expect-error` 负向断言）与 `openspec validate --all --strict --no-interactive`
- **THEN** 全部测试与四项强制门禁零报错、零跳过通过，全仓维持 `0` 上行层依赖与 `0` SCC，且 v0.19.0 v7 卷打开与续跑 100% 兼容

### Requirement: L5.0 WatchHub 解耦、位掩码过滤、因果屏障 delta 合并与两级有界观察配置的模块落点
TypeScript 实现 SHALL 在 `src/observation/watch.ts`、`src/session/{session,events,commitCoordinator,overrides,conversationHandle}.ts`、`src/server/{agentServer,sessionLifecycle}.ts` 与 `src/index.ts` 中兑现 `session-service@1.2.0` 跨语言共同合同（链接根 [session-service](../../../../openspec/specs/session-service/spec.md#requirement-观察缓冲有界且结束后可续订) 与 [2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration](../../../../openspec/changes/2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration/design.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 7` / `implementationHash` v7 不变与严格 6 层无环 DAG）：
1. **L5.0 `WatchHub` 抽离与位掩码快路径**：`src/observation/watch.ts` 保持严格 L5.0（零导入 `session/` 或 `server/`），封装内部类 `WatchHub`（不从包根 `src/index.ts` 导出）以取代 `session/` 中分散的 `Set<SessionWatchObserver>`；`WatchHub` 在每次订阅、溢出、取消、`return()`、`AbortSignal` 与 `hub.close()` 时维护 19 槽位 `Int32Array` 引用计数与 `activeTypeMask` 位掩码并暴露 `hasSubscribers()`/`hasSubscribersFor(type)`；`emit()` 先按 `conversationId` 与 `typeMask` 过滤再惰性单次执行 `JSON.stringify` 与 `Buffer.byteLength(..., 'utf8')` 并在多匹配观察者间复用；`events.ts` 在 `!watchHub.hasSubscribersFor('activity')` 时零调用 `ctx.activity()`，在 `!watchHub.hasSubscribersFor('delta')` 时跳过 `delta` 对象构造与扇出，同时 `AttemptObservation.observeDelta` 继续运行 `blocks`/`sequence`/`lastDelta` 追踪以维持 `retryOnMidStream` 与 `attempt_retry.hadDelta` 100% 不变；
2. **规范 19 判别值、统一 `snapshot` 过滤与无损按对话流因果屏障 `delta` 合并**：包根导出冻结 19 元组 `WATCH_EVENT_TYPES`、`WatchEventType`、`WatchServerOptions`、`WatchOptions`、`ConversationWatchOptions` 与容量边界常量（`DEFAULT_WATCH_QUEUE_ITEMS = 128`、`MIN_WATCH_QUEUE_ITEMS = 1`、`MAX_CONFIGURED_WATCH_QUEUE_ITEMS = 16_384`、`DEFAULT_WATCH_QUEUE_BYTES = 1_048_576`、`MIN_WATCH_QUEUE_BYTES = 1_024`、`MAX_CONFIGURED_WATCH_QUEUE_BYTES = 67_108_864`）；排除或省略 `snapshot` 时跳过首帧投影与入队但仍校验显式 `conversationId` 存在性（`404 conversation-not-found`），允许 `snapshot` 时首帧无条件入队且未读帧与被过滤提交均不推进 `lastDeliveredSeq`；启用 `coalesceDeltas: true` 时在 `queueLength >= maxQueueItems` 前判定六元组 `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` 与无 `commitSeq` 合法性，以 `chunks: string[]` 均摊 O(1) 累积文本并按 `(Buffer.byteLength(JSON.stringify(newText), 'utf8') - 2) + (String(newSeq).length - String(prevSeq).length)` 在修改前校验 `queuedBytes + addedBytes <= maxQueueBytes`；任何同对话非合并事件清该对话屏障、会话级无 `conversationId` 事件清全部屏障、出队移除屏障防篡改已交付事件，且后续 `WatchHub.close()` / `Session.close()` 严禁覆写已锁存的 `503 slow-observer`；
3. **两级有界配置校验与 `ConversationHandle.watch`**：`AgentServerOptions.watch` 在 `createAgentServer` 触盘、加锁、连接 MCP 或绑定 `SkillLoader` 前由 `resolveWatchServerOptions` 同步校验（违者 `400 invalid-server-config`），不参与 `implementationHash` v7 亦不随 `updateSurface` 热更，并经 `sessionLifecycle.ts` 透传至 `createSession`/`openSession`/`forkSession`；`Session.watch(options?)` 与 `ConversationHandle.watch(options?)`（绑定 `handle.id` 并拒斥显式 `conversationId` 键为未知字段）在 `requireOpen()`（`503 session-closed`）之后、投影快照之前由 `resolveWatchOptions` 严格校验（违者 `400 invalid-input`）。

#### Scenario: WatchHub 位掩码解耦、多子代理交错 delta 合并、精确字节上限与两级配置校验端到端成立
- **WHEN** 运行 `v1-2-0-watch-decoupling-and-config.test.ts` 覆盖 14 项场景（含 L5.0 DAG 与零内部导出检查、`excludeTypes: ['delta']` 多子代理风暴 + `attempt_retry.hadDelta: true`、统一 `snapshot` 过滤与零 `ctx.activity()` 投影、4 子代理交错 `coalesceDeltas: true` 无损保序与屏障验证、含转义/中文/Emoji/多位 `sequence` 的精确字节边界溢出、超大未读 `snapshot` 与 `lastCommitSeq` 不变性、服务端默认 + 单订阅覆写、非法配置零副作用拒斥、`ConversationHandle.watch`、`AbortSignal`、`Session.close()` 保 `slow-observer`、`implementationHash` v7 不变性与单次惰性 JSON 编码）
- **THEN** 全部 14 项场景与 `npm run check`、`npm test`、`npm run test:package` 及 `openspec validate --all --strict --no-interactive` 全部通过

### Requirement: 统一模型错误处理三层机制（SSE `provider_protocol_error`、`UpstreamRawError` 透传与 `modelErrorPolicy`）的模块落点
TypeScript 实现 SHALL 在 `src/errors/modelError.ts`、`src/llm/{transportDiagnostics,wire,protocol,openaiResponses,anthropicMessages}.ts`、`src/runtime/{modelRetry,modelErrorPolicy,sideband}.ts`、`src/runtime/execution/{types,sampling,builtins}.ts`、`src/session/{session,sidebandPort}.ts`、`src/server/{agentServer,sessionLifecycle}.ts` 与 `src/index.ts` 中兑现跨语言统一模型错误处理合同（链接根 [v1-4-0-unified-model-error-handling](../../../../openspec/changes/archive/2026-12-15-v1-4-0-unified-model-error-handling/design.md)，零新增运行时依赖、维持 `SESSION_SCHEMA_VERSION = 7` / `implementationHash` v7 / 4 个 `RETRYABLE_MODEL_CODES` / 15 码 `modelRetryable` / 7 个 `TRANSPORT_SOURCES` / 16 个 `INVALID_STREAM_REASONS` / `publicDiagnostics` 白名单不变，并满足严格 6 层无环 DAG 且 0 SCC）：
1. **Layer 1a — SSE `provider_protocol_error` 精准归类**：`src/llm/wire.ts#streamError` 严格在最终未知 `model-error` 兜底之前（`tokenClass` 含 `api_error`、内嵌状态码与 `isContextOverflowMessage` 均已判定之后）检查结构化字段 `[error.code, error.error_type, typeCandidate]`（扁平外框跳过外壳 `type === 'error'`）是否精确等于 `'provider_protocol_error'`，命中即返回可重试 `transportError('sse-error-token', ...)`；绝不从 `message`/`detail` 散文匹配，绝不覆盖显式错误类或内嵌状态码，亦不影响非 SSE、畸形 SSE 帧与 EOF；
2. **Layer 1b — `ModelError.raw: UpstreamRawError` 零障碍有界内存态透传**：L0 `src/errors/modelError.ts` 导出 `UpstreamRawError` 并为 `ModelError` 增加可选第 5 构造参数 `readonly raw?: UpstreamRawError`（不落盘、不进入 `WatchStream`/`turns()`）；`src/llm/transportDiagnostics.ts` 提供 `MAX_RAW_HEADER_BYTES = 256`、`MAX_RAW_BODY_BYTES = 65_536`、`MAX_RAW_CAUSE_BYTES = 4096`、`truncateRawUtf8Bytes`、`scrubUrlCredentials`（`://[^/?#@\s]+@` → `://***@`）与 `formatRawCause`；`src/llm/wire.ts` 与三协议解码器（`protocol.ts`/`openaiResponses.ts`/`anthropicMessages.ts`）在全部内置线层错误路径附着有界 `raw`：HTTP 非 2xx 与 2xx 非 SSE 保留响应头（`requestId` 按 `x-request-id > request-id > openai-request-id > anthropic-request-id > cf-ray` 取值）、`<= 64 KiB` 原始未脱敏 UTF-8 `body`/`truncated` 与完整未剥离 `json`；HTTP 407 严格维持零读体、`details: undefined` 与 `raw: { httpStatus: 407 }`；SSE 错误帧（含裸字符串）及 `malformed-json`/`non-object-frame` 附着响应头与原始 SSE 帧 `body`/`truncated`/`json`；`send-exception` 与 `stream-read-exception` 附着经凭据脱敏的 `<= 4096 B` `cause`；
3. **Layer 2 — 全五类用途统一 `AgentServerOptions.modelErrorPolicy` 裁决器**：新建 L4 `src/runtime/modelErrorPolicy.ts`（位于 `modelRetry.ts -> modelErrorPolicy.ts -> sideband.ts -> execution/` 无环序）导出 `DEFAULT_MODEL_ERROR_POLICY` 及类型 `DefaultModelErrorDecision`/`ModelErrorDecision`/`ModelErrorSnapshot`/`ModelErrorContext`/`ResolveModelErrorPolicy`/`ModelErrorPolicy`，并从包根 `src/index.ts` 对外导出（严禁导出内部函数 `validateModelErrorPolicy`/`evaluateModelErrorPolicy`/`computeDefaultModelErrorDecision`）；`src/server/agentServer.ts` 在触盘、加锁、连接 MCP 或绑定 `SkillLoader` 前同步调用 `validateModelErrorPolicy`（非法/非函数/`null`/`AsyncFunction` 报 `400 invalid-server-config { field: 'modelErrorPolicy' }`，不进入 `implementationHash` v7 或 `updateSurface`）并经 `sessionLifecycle.ts`/`session.ts`/`sidebandPort.ts` 透传至全部 3 处采样重试调用点（`execution/sampling.ts` 主轮、`sideband.ts` 旁路/探针/压缩、`execution/builtins.ts` `recall_context` 合成）；`src/runtime/modelRetry.ts` 将 `AttemptRetryWatchEvent.code` 与 `buildAttemptRetryEvent` 参数 `code` 放宽为 `string` 以如实发射被策略重试的任意 `ModelError.code`；所有调用点均在 `commitMutex` 锁外且抢占判定之后求值，向回调提供完整未剥离 `error.details`、`error.raw` 与 `error.message` 的深度冻结快照，复用 `defaultDecision.delayMs` 不重掷抖动，校验非负安全整数 `delayMs` 并钳位至 `retryPolicy.maxDelayMs`，强制执行不可绕过的 `maxAttempts`/`retryOnMidStream`/`maxTurnModelCalls`/`turnDurationMs`/四条件 `compact_and_retry` 硬上限，并在回调抛错/返回 thenable/返回非法决策时 fail-closed 报 `400 invalid-model-error-policy { reason }`（同时原样持久化 `attempt:<ref>:<k>` 的原始 `ModelError` 与部分用量，`sideband` 维持单批原子失败、`recall`/`compaction` 优雅降级、`turns()` 对非模型 `ServiceError` 省略 `retryable`）。

#### Scenario: SSE provider_protocol_error、ModelError.raw 透传与五用途 modelErrorPolicy 端到端成立
- **WHEN** 运行 `stream-error-frame.test.ts` 与 `v1-4-0-unified-model-error-handling.test.ts` 覆盖 Layer 1a 结构化 `provider_protocol_error` 归类与排除边界、Layer 1b 全路径 `UpstreamRawError`（含 vendor `metadata`、FastAPI `detail` 数组、HTML 502、畸形 SSE、代理 `cause` 脱敏与 HTTP 407 零读体）及 Layer 2 启动零副作用校验、指纹不变性、全五类用途深度冻结未剥离上下文、四类决策与延迟钳位、全硬上限、三类 fail-closed 隔离、封闭枚举不变性，并执行 `npm run check`、`npm test` 与 `npm run test:package`
- **THEN** 全部测试与三项门禁零报错通过，6 层无环 DAG 与 0-SCC 静态守卫继续保持 100% 通过

### Requirement: Schema v8 统一压缩视图、投影期 `<unit_spine>` 与纯本地确定性三模态 `recall_context`（v2.0.0）
TypeScript 实现 SHALL 在 `src/records/conversation.ts`、`src/storage/journalIndex.ts`、`src/surface/{implementation,snapshot}.ts`、`src/definitions/profile.ts`、`src/runtime/context/{units,compactionPlan,recall,registry,messages}.ts`、`src/runtime/execution/builtins.ts`、`src/runtime/modelErrorPolicy.ts` 与 `src/index.ts` 中兑现 `v2.0.0` 根合同（链接根 [optimize-recall-context-and-pagination](../../../../openspec/changes/optimize-recall-context-and-pagination/design.md)，保持严格 6 层无环 DAG 与零新增运行时依赖）：
1. **Schema v8 与 `implementationHash` v8**：`SESSION_SCHEMA_VERSION = 8`（拒绝 `< 8` 报 `409 session-schema-unsupported`）、衍生侧车索引递进至 `INDEX_VERSION = 8`（`journal-dense-v8`）、`implementationHash` 描述符升级至 `version: 8` 并将 `delegation` 内部键规范为 `"maxOpenChildren"`；`CompactionViewEntry` 统一使用 `kind: 'keep' | 'compact'`、`summaryId?`、`startUnitId`、`endUnitId`、有序叶数组 `unitRanges` 与可选 `summaryRanges`；
2. **移除内部 LLM 召回合成与统一 `RecallOptions`**：删除 `src/runtime/context/synthesis.ts`、`ModelErrorPurpose`/`RequestPurpose` 中的 `'recall'` 与 `call.recallRequestRef`；`Profile.context.recall` 仅接受 `{ maxPageBytes?, spineMaxBytes? }` 并在包根导出 `DEFAULT_RECALL_MAX_PAGE_BYTES`、`MIN_RECALL_MAX_PAGE_BYTES`、`MAX_RECALL_MAX_PAGE_BYTES`、`DEFAULT_RECALL_SPINE_MAX_BYTES`、`MAX_RECALL_SPINE_MAX_BYTES`；
3. **投影期 `<compacted_context>` + `<unit_spine>`、Layer 4a `<recall_context>` 与纯整数三模态召回引擎**：全量 XML 转义、净节省 30% 封顶、纯码点表分词（CJK `2-gram + unigram` + 标识符拆词）、`bigint` 纯 64 位整数 4 域 BM25F、`watermarkMsgIndex` 抗后台压缩游标、批次感知终态页预算（零二次 `p1.` 封装）、统一原始 UTF-8 坐标系（`Search`/`Range`/`MessageSlice`）与 4 级单步保底阀。

#### Scenario: TypeScript v2.0.0 黄金向量与对抗回归通过全量校验
- **WHEN** 运行 `test/v2-0-0-recall-spine-and-pagination.test.ts`、全套 `npm test`、`npm run check` 与 `npm run test:package`
- **THEN** 全部测试、6 层无环 DAG 检查与源码外消费包校验均零错误通过
