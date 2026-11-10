# TypeScript 原生架构

本页描述当前源码。功能与 HTTP 行为由[根共享规格](../../openspec/)约束；TypeScript 的实现要求见[原生运行时规格](../openspec/specs/native-runtime/spec.md)。根设计文档包含尚未实现的目标能力，不能直接作为本包的 API 清单。SDK 命名、内部模块与 JSONL 编码由本实现维护，不要求其他语言使用相同结构或互开数据卷；共同功能或可观察语义改变才进入根 change。

## 包与实际模块

[package.json](../package.json) 定义一个 Node.js 24+ 的 ESM 包，根 `exports` 指向 `dist/src/index.js` 与类型声明，`./mcp` 单独指向 MCP 模块与声明。[tsconfig.json](../tsconfig.json) 使用 `NodeNext`、`strict` 和声明生成；源码相对导入使用 `.js` 后缀，构建同时编译 `src/` 和 `test/`。没有按产品拆包，也没有插件发现、安装或依赖注入容器。

| 模块 | 当前职责 |
|---|---|
| [index.ts](../src/index.ts)、[types.ts](../src/types.ts) | 公共导出、JSON 数据、判别联合、channel 与宿主回调类型 |
| [channel.ts](../src/channel.ts) | 四类 channel 的普通函数定义、配置校验与冻结 |
| [core.ts](../src/core.ts) | 内部 `AgentRuntime`、公开句柄接口 `AgentServer`、由工厂产生的 `Session`/`Submission`、内部 `StoredSession`；接纳、权限、派发、工作流、交互、压缩采用、静止删除与恢复 |
| [session-records.ts](../src/session-records.ts) | 持久记录类型、只读投影、锁定配置预算、完整及增量完整性校验；不持有活动执行状态 |
| [record-validation.ts](../src/record-validation.ts) | 写集派生的分类记录与校验反向依赖；只绑定不可变视图，不保存活动执行事实 |
| [journal.ts](../src/journal.ts) | session 串行批次、重放、尾部修复、故障与关闭状态 |
| [history.ts](../src/history.ts)、[compaction.ts](../src/compaction.ts) | 不可变历史引用、冻结 payload 投影、闭合范围选择及摘要验证 |
| [loop.ts](../src/loop.ts) | 调度记录、每轮记录前缀与固定时间点计算；实际唤醒与生命周期仍由 core 驱动 |
| [usage.ts](../src/usage.ts) | 逐字段计量投影、共享只读事实索引、固定快照和范围解析 |
| [protocol.ts](../src/llm/protocol.ts) | Chat Completions 单次 HTTP 流、wire 编码、工具 delta、usage 与预算估值 |
| [tools.ts](../src/tools.ts)、[mcp.ts](../src/mcp.ts)、[artifacts.ts](../src/artifacts.ts) | 原生工具定义、参数 schema、官方 MCP 连接绑定、证据附件与分页 |
| [http-server.ts](../examples/http-server.ts)、[main.ts](../examples/main.ts) | Node HTTP/SSE 参考实现（examples 装配，不出包）；最小演示装配和退出处理 |
| [util.ts](../src/util.ts) | JSON 边界、错误类型、产物 hash 和有界异步调用 |

这里保留现有平铺模块。根设计早期建议的 `server/`、`channels/`、`feedback/`、`core/` 目录没有作为本实现的已完成重构；目前也没有 feedback 模块。业务 channel 由应用装配，不放进通用运行时。

## 根入口的服务句柄

根入口通过 `createAgentServer` 返回冻结对象，只公开 `createSession`、`openSession`、`listSessions`、`deleteSession`、`recover`、`close`。`AgentServer` 是对应的 TypeScript 接口；`AgentRuntime` 仅由源码模块导出，供仓库白盒测试使用，不在 package exports 或根入口提供。运行时的 Map、Permits、协议、options 和关闭状态不属于消费者 API。

session metadata 随首次 `init` 写入 Journal；同 ID create 重试不覆盖，view/list 只返回 JSON 副本。runtime 的结构性 gate 只协调目录扫描、加载引用捕获及 rename/注销，不等待单 Journal 或 per-key 生命周期队列。recover/list 在 gate 内捕获原 Promise 的初始化状态，门外等待，之后只使用原对象；被删除对象永久失效，同 ID 新对象只接受之后显式发起的恢复。删除仍在对象级 Journal barrier 确认静止后，先 seal/关闭旧 Journal，再将目录 rename 到 `sessions/` 之外；递归清理在结构门外。close 等待已登记的生命周期队列及删除，再等待 session 的恢复与执行全部收尾、关闭 Journal 和卷锁。临时清理目录不被 `ids/open/recover` 枚举。

创建时 runtime 保存 `ServerOptions` 的浅拷贝并冻结该副本；`implementationHashes` 按 channel 名称记录实现身份，避免无关 channel 变化使 session 不兼容。channel 与 provider 数据继续在现有定义/验证路径内复制冻结；回调闭包本身仍由调用方持有。

## 结构类型与回调

公开配置是普通对象；`defineGenerationChannel` 等函数返回带 `kind` 的配置。`Channel`、`WorkflowCall`、`ModelEvent`、`InputResult` 通过判别联合表达分支；输入、输出和检查点泛型受 `Json` 约束。`readonly` 描述调用边界，持久快照另外经过 JSON 复制和递归冻结；TypeScript 类型在运行时不替代 JSON 或 schema 校验。

`parseInput`、generation 的 `renderInput`、`readOutput`、workflow 的 `initial`/`progress` 是同步部署回调。`advance` 可以同步返回或返回 Promise，通过 `ctx.request/investigate/save/finish` 操作持久检查点。工具 `execute` 和宿主 `authorize`、`resolveCredential` 接受同步值或 Promise；运行时负责等待与期限。回调函数留在当前部署，session 只保存 JSON 配置、结果、检查点和实现摘要，不序列化闭包。

`authorize` 收到由宿主确认的 principal 和本次 action、sources、model 或具体工具参数；`resolveCredential` 在派发时解析 BYOK。HTTP 的 `authenticate` 是独立宿主回调。演示入口只映射一个主体，生产 IAM 由应用实现。工具与模型协议通过显式函数参数装配，不通过继承构造第二套执行器。

## Promise、队列和取消

一个服务的 `sessions` 使用 `Map<string, Promise<StoredSession>>` 合并加载，per-key 队列串行化同一身份的加载、初始化与删除。结构门返回包装的 pending 后释放，不因 Promise 自动展开而等待加载；delete 可在 key 队列内申请结构门协调 rename，结构门内不反向等待 key。每个 Journal 用 Promise 链排队 `commit`、`barrier` 和 `close`；业务状态在这个串行提交边界核对。`StoredSession` 用 job、恢复 Promise 和 epoch 保持一次有效执行，异步等待后继续复核资格。目录扫描与 rename 仍是结构性串行操作，慢元数据 I/O 的影响不在本轮消除。

模型与工具分别使用 core 的 `Permits`，默认各 4 个在途、64 个等待。等待者保存 Promise 的 resolve/reject 和 AbortSignal，取消时从等待队列移除，释放时 FIFO 移交许可。许可是进程内资源；attempt、工具执行标记、原期限和额度保存在 JSONL。interactive 的 queued 输入是持久业务队列，和许可等待队列分开；一个调查里的工具批次按顺序执行。

`AbortController`/`AbortSignal` 传播本地停止，`bounded` 通过 Promise race 和计时器限制等待。取消信号不能撤销远端副作用，也不能强制终止不响应 signal 的任意用户 Promise；core 依靠已保存停止决定与 invocation/epoch 检查拒绝迟到提交。宿主回调必须配合 signal 并避免遗留异步工作。`session.cancel()` 提交业务停止；`session.close()`/`core.close()` 中止本地调用并保留检查点；`wait/watch` 的 signal 只结束观察。

loop 的 `setTimeout` 只是唤醒方式，调度事实保存在同一个 Journal。恢复按持久 `anchorAt`、`nextAt` 和活动轮计算，不从旧进程定时器继续。服务关闭通过共享 closing Promise 等待所有 session 的清理，`Promise.allSettled` 保证单项错误不跳过其他清理。

## Node 文件与内存视图

父子委派遵循[共同合同](../../openspec/specs/conversation-delegation/spec.md)。workflow 调查与 interactive 主 turn 共用 `AsyncLocalStorage` 执行作用域，将授权来源、停止、工具与模型请求绑定到各自 conversation。子项的 Promise/AbortController 只负责进程内执行；归属、代数、出生工具上限、冻结请求和终态仍在同一 Journal 保存。创建工具先持久接纳 child，再立即返回；父级成功提交等待所属 child 收尾。

`conversation_observe(wait=true)` 显式 ID 可选同一 input/有效归属树的 conversation；省略 ID 仍选择直属 child。它通过现有提交通知挂起原 ToolCall，先登记监听再复查事实；等待不启动目标、不持有模型或工具许可，恢复重建监听。阻塞前在 Journal 串行提交边界从未终结父子收尾关系及已接纳的 observe ToolCall 派生等待图，拒绝闭环；不另存等待边。创建回执带可直接传给 observe 的原 ID 等待参数。ask 从目标最近闭合上下文冻结独立无工具请求，保留原工具来源和 `purpose=ask`，计入发送方原 submission。send 以 callRef 原子保存接纳与收件事实，在批次闭合边界消费；消息标明发送方，不修改在途 payload。取消只终结直属 child 的子树并拒绝迟到提交。interactive 的子项正文与 delta 不进入 main 公开流。

`Journal.open()` 用 `node:fs/promises.readFile` 重放完整 JSONL 行，构建供完整校验枚举的 `Map` 与共享记录 root；只读打开不创建可写 FileHandle，也不截除末尾半行。显式恢复或取消进入 `repairTail()`，以 `a+` 打开文件，必要时截除不完整尾部。完整行的 JSON、序号、UTF-8 或状态不变量损坏直接失败。

`createAgentServer()` 在接触 Journal 前通过 `volume-lock.ts` 对 realpath 后的数据卷取得 `node:sqlite` `BEGIN EXCLUSIVE` 锁；同进程和其他进程的第二个 owner 都得到 `volume-already-open`。锁文件 `.solaris-agent-owner.sqlite` 仅承载 SQLite 文件锁，close 在关闭所有 session/Journal 及删除清理后释放锁，不删除锁文件。

`commit(make)` 在队列内按写集派生 RecordTree 候选、验证变更，编码一行 `{version, seq, changes}`，通过 FileHandle.write 循环处理部分写入。完整写完后才替换内存视图与提交序号；单批上限 1 MiB。写入异常使 Journal faulted，不能继续用旧内存确认事实。Journal 写入没有 `fsync` 断电保证；卷锁提供单 owner 约束，不提供分布式调度或跨语言互开能力。

`session-records.ts` 集中持久记录类型及其只读解释。core 将 `validateSessionRecords` 传入 Journal，重放与尾部恢复执行完整校验，热候选按写集及反向依赖检查同一完整性规则，包括 loop 每轮、冻结请求、历史消息及工具配对约束；完整 validator 同时保留为独立物化差分的 oracle。候选、timeline 索引与验证依赖只在完整写入后发布，边界与计数见 [D-J01 验证记录](journal-candidate-validation.md)。预算计算同时服务装配、运行与压缩重放校验，只读取锁定配置。记录模块不导入 core；提交构造、权限检查、epoch/invocation、观察和定时器仍属于 core，没有第二份执行状态。

模型响应先将有序 canonical blocks 及工具调用（包括没有 blocks 的工具调用响应）作为一个对象通过 `artifacts.ts` 保存一次。Request 的逻辑 `result` 仍保留完整 text/blocks/toolCalls；物理 Journal result 省略其 blocks/toolCalls，`response-codec.ts` 负责冷还原。历史 assistant 消息、interactive turn/input 终态以及旧 turn 快照带明确 `responseRef`，物理消息不重复存储 blocks/toolCalls。每个 ToolCall 保存所属 `responseRef` 与 provider call ID，物理记录省去重复的原始参数；校验只从该原始响应按 provider ID、name、参数和 conversation/turn 身份配对，不按值猜测。大于 8 KiB 的解析参数通过同一 artifact 存储机制持久化，最大为冻结配置的 `maxArtifactBytes`；超过上限收尾为 `tool-arguments-too-large`/`not-executed`，准备参数 artifact 的 IO 错误收尾为 `storage-failed`/`not-executed`。冷重放逐行从此前已提交的 request/tool-call artifact hydrate 后才执行原完整 validator；ref 绑定原 requestRef、conversation 和 turn，冲突的 ref+inline 正文按损坏拒绝。loop 复用既有 `loopRecords` round 映射。模型 payload 与公开投影去掉内部引用，内存 Records 和同步历史校验仍使用完整逻辑结果；没有引用的 generation/workflow `readOutput` 业务结果不作字符串猜测或替换。孤立 artifact 不发布成功，丢失或摘要不符按存储损坏处理。

消息正文位于不可变 `message:<historyId>:<index>` 记录，冻结请求保存 `history.id/count` 及停止说明位置；后续输入不能进入旧请求。`compaction.ts` 计算闭合前缀、摘要输入和验证规则，core 保存辅助请求与原子替代请求；摘要仅改变新 payload 的投影，原消息和旧请求仍保留。完整证据过大时由 `artifacts.ts` 保存不可变文件及 SHA-256 引用，不把活动连接或 SDK 对象写入日志。

## 模型、MCP 与 HTTP

原 input 的 turn/submission 定位及 binding 解析集中在 `session-records.ts`，core 的委派与事实读取复用同一入口。`history.ts` 负责纯模型消息构造，以持久公开消息身份确定原私有前缀结束位置；interactive 新输入按自己的绑定替换前缀，公开消息分页只返回有持久 position/turnId 的记录。保留回答的来源按各原输入绑定检查，rebind 不改写旧请求或历史。

`ProviderProtocol.stream` 是返回 `AsyncIterable<ModelEvent>` 的结构类型。当前默认 `chatCompletions` 使用 Node 内置 fetch、ReadableStream reader 和 TextDecoder 手工处理 SSE；**当前没有引入 OpenAI SDK**。2026-10-26 对 `openai@7.43.0` 的[受控评估](model-sdk-evaluation.md)决定保留现状：typed stream 丢失 DONE 与尾部完整性证据，raw Response 路线仍需现有 parser。协议层每次只发送一次，core 管理持久 attempt 与重试。预算以 wire JSON 的 UTF-8 字节数除以 3 估值，不是 tokenizer 的精确计算。测试通过注入 protocol 控制模型事件和失败时序。

`defineTool` 使用 Ajv 对原参数及同步 `parseArguments` 的转换结果各校验一次，返回普通 `ToolDefinition`。MCP 定义适配成同一工具接口，通过 `bind` 在实际调用前创建官方客户端、列出工具并核对所选 input schema，返回绑定的 execute/close。连接和 tools/list_changed 失效不会把旧调用转发到新连接，tools/call 不隐式重发；凭证只在本次绑定中持有。

MCP 通过 `solaris-agent/mcp` 子路径提供，根入口及其声明不引用 mcp.ts。`@modelcontextprotocol/client` 是 optional peer，同时是仓库的开发依赖；只用 core/HTTP/协议的生产消费者不安装它。应用显式安装 peer 并导入子路径后，mcp.ts 静态加载官方客户端，实际连接仍按工具调用建立。这里使用标准 ESM 与 npm 依赖边界，没有动态导入或运行时安装器；业务产品 SDK 也没有被默认打包。

HTTP 使用 `node:http`，返回原生 Server；SSE 用异步迭代消费 `Session.watch()`。事件与 15 秒注释心跳共用 Promise 写出链，交付前重新认证和检查读取权，响应背压等待 `drain`。core 的观察缓冲有界，慢观察者结束后以快照与固定提交边界的历史分页补齐；网络连接不拥有业务生命周期。

## 架构评估

- [官方模型 SDK 评估](../openspec/changes/archive/2026-10-26-evaluate-official-model-sdk/proposal.md)已归档，结论为保留当前实现；33 组对照、完整回归和独立交叉审查通过。评估完成不代表已迁移；后续协议演进仍由当前实现维护。
- [core 职责拆分](../openspec/changes/archive/2026-10-26-separate-core-runtime-concerns/proposal.md)已实现并归档，持久记录解释与唯一校验独立于运行调度，保留单一 Journal 提交边界和 StoredSession 活动状态；本地回归、tarball 消费者、独立源码审查与共同 HTTP/SSE、SIGKILL 验证通过，共同验收见[根实现矩阵](../../docs/implementation-matrix.md)。

开发命令、SDK 示例、测试文件和保留的历史证据见[开发与验证](development.md)。本页根据源码及局部 Atlas 查询核对；本次可选 MCP 包边界的执行证据另记于开发指南，不改变原历史验收归属。

## 调查候选与已提交工具事实

`ConversationConfig.end` 是 object 根节点的 JSON Schema。它只用于 workflow/loop 的 `investigate`；无工具 `request` 角色可以省略。channel 定义时用 Ajv 编译已提供的 schema，创建调查前检查必备定义及当前 `end` 工具权限。`end` 为 SDK 保留名，普通 native、MCP 映射和手工 ToolDefinition 注册均不能占用。`LockedModel` 随 session 保存 schema；`contextMessages` 在调查 system 中追加完成义务，`prepareRequest` 将对应本机工具放进实际请求。它按调查完成协议自动加入工具列表，不受用户工具空选择影响。压缩沿原不可变 system 消息及工具定义构造请求。

`WorkflowRequest` 的 completed 分支保留 `text`；`WorkflowInvestigation` 的 completed 分支为 `{status, ref, callRef, candidate}`。candidate 是 `ToolFactValue`：`{value: Json}` 或 `{ref: {callRef, field, bytes, sha256}}`。小值直接交付，超过 `min(8192, maxModelOutputBytes)` 的值交付引用；分页空间不足时也可把 inline 投影为引用。引用对应现有 call 的 validated `prepared` 或 evidence，不保存另一份候选或执行账本。大的 evidence 和超过 8 KiB 的已解析参数沿 `artifacts.ts` 保存，并受 `maxArtifactBytes` 限制；参数超过限制时不执行该调用。

`investigate` 在整个批次派发前检查 `end` 独占性。混合或多个 `end` 为全批提交未执行回执；有效 `end` 走同一参数校验、预算、权限、证据及回执路径。core 先清理 batch，再从成功 `end` 提交带 `callRef` 的调查终态；下一循环优先识别既有成功 `end`，因此 batch/终态之间中断也不会再采样。父流程仍通过既有 `save`/`finish` 及 `readOutput` 进行业务采纳。正常、无工具的正文 stop 保留原 `request.result`，在同一 active commit 中追加非空 assistant 正文与固定 system 反馈，并清除 `turn.request`；空正文只保存在原结果。循环继续使用既有证据和预算创建下一冻结请求，连续遗漏最终由原 model-call-limit、deadline 或 context-budget 收尾。stop 夹带工具调用仍为 invalid-output。旧 missing-end-call 终态不恢复执行。原 request.owner 与 turn 的较早期限进入授权前后检查，期限与拒绝/未知同时出现时按期限收尾；纠正提交再核对原 turn/request 身份、当前执行资格及调查自身期限；授权未知、撤权、取消和关闭等待不能产生迟到反馈。反馈属于 SDK 控制指令，不创建外部输入、授权或工具回执；它与正文计入历史预算并沿既有闭合前缀压缩，不改变固定 system 完成义务与 end schema。

`Session.toolFacts({requestId, investigationRef, untilCommit?, cursor?, limit?, maxBytes?})` 和 `Session.readToolValue({requestId, investigationRef, callRef, field, offset, maxBytes, untilCommit?})` 是公开只读入口；WorkflowContext 上同名方法隐含当前 requestId。Session 入口使已终结调查在重启后无需 resume 即可读取。requestId 绑定所属 submission，investigationRef 来自 `investigate` 的 ref，不是读取凭证。interactive child scope 沿原父链校验到 input turn，同时保留 child 自身 turn；查询在异步授权前固定记录视图和提交边界，授权前后检查旧句柄仍可用。WorkflowContext 在异步读取前后检查自身 invocation；Session 方法只检查当前 read、来源和具体工具参数，不要求重新执行工具的权限。

ToolCall 的原收尾记录新增结构化 `factStatus`/`reason` 和成功配对所在 `commitSeq`。公开 `ToolFact` 必含真实 `conversationId`，workflow 事实另含 `investigationRef`，并提供 `submissionId`、`callRef`、`name`、验证通过才有的 `arguments`、`outcome`、`code?`、`evidence?`、`isError?`、`commitSeq`。`outcome` 为 succeeded/failed/not-executed/cancelled/unknown；明确的 `isError` 证据与没有持久证据的外部结果未知分别记录；结果格式或大小超限也保留具体 code，但不据临时返回值声明已知结果。cancelled 表示取消收尾，不声明外部动作尚未发生。证据保留和成功配对分别表达；格式化失败或取消不会因为已有 evidence 变成 succeeded。完整性校验禁止改写已闭合 call，并验证调查终态只关联同一调查的成功 `end`。

事实读取在授权等待前绑定既有不可变 Map 视图及提交序号，仅投影该边界已经闭合的 call，按 `(commitSeq, callRef)` 排序。没有新增历史快照、持久索引或查询账本。每页默认 50 条、最大 100 条；完整页 JSON 默认为 64 KiB，可配置 256..65536 字节，含 cursor 与边界元数据。ToolValue 读取返回 `{text, nextOffset, done, bytes, sha256}`，UTF-8 分片为 1..65536 字节，无法容纳一个完整字符时返回 `fact-page-too-small`，不会给出无进展分页。cursor 固定 session、submission、调查和提交边界；每次分页和值读取都复查当前来源及具体工具资源读取权。HTTP 未增加事实正文端点。


Timeline 的历史可变记录版本由 `record-tree.ts` 的共享 AVL root 定位，Journal 的每个 head 只保留 root；消息索引位于 `history.ts`，由同批事实增量派生平衡分块序列和稀疏输入、停止说明、具体 evidence 引用。`session-records.timelinePoint/timelineIdle` 同时约束重放和运行时安全边界。D-J01 已将热提交候选改为共享 RecordTree，并按依赖验证受影响约束；旧校验计划在完整发布后释放，冷重建仍保留完整校验。具体成本见 [Journal 设计与验证](journal-candidate-validation.md)。

模型目录、逐字段最终计量及 Session.usage 的实际模块和提交边界见[模型与用量](model-identity-and-usage.md)。

## 工具授权装配（0.1.0 更新）

全局 `ServerOptions.registeredTools` 注册用户 native/MCP 工具，`channel.tools` 定义名称上限；创建 conversation 时，省略 `tools` 继承上限，显式列表与上限求交，`[]` 不启用用户工具。`end` 和委派系统工具按场景注入。workflow 的 `execute.configurations` 是具名普通配置数据，`request` 使用无工具模型请求，`investigate` 才应用 conversation 默认继承。原 `roles`/`modelTools` API 删除，持久选择改为 `configurationKey`；工具 context 增加该选择、generation 和 parentConversationId。

child 的工具从目标与 channel/输入/当前授权获得，不与父级自己的执行工具求交。material、ask/send、摘要继续保存原来源并重新检查 read 权限；读某工具的证据无需获准执行该工具。出生上限、当前执行授权、归属、原期限、取消和冻结请求的约束保持。此次为首次发布前的破坏性调整，需更新装配并新建采用新内部格式的会话；旧内部日志不自动迁移。
