# Solaris Agent for TypeScript

Solaris Agent 的 TypeScript 实现。本包是 SDK 内部组件:使用方在自己的服务里装配 channel、模型、工具和授权/凭证回调,通过原生函数 API 管理 session 并读取结果或观察异步事件;对外交付(HTTP 路由、SSE 编码、鉴权暴露、端口监听)由使用方自行包装,不属于本包职责。

共同功能、公开接口与可观察执行语义由根 [OpenSpec](../openspec/README.md) 定义,模块划分参照 [arch_example](../arch_example/README.md) 的目标结构;内部实现按 TypeScript/Node 惯例设计,不照译其他语言。包版本 `0.1.0`,是首个正式发布基线;本轮只完成源码基线与分发产物验证,registry 上传由[发布流程](../docs/release.md)单独执行。

## 目录总表

| 模块 | 职责 |
|---|---|
| [src/core](src/core/README.md) | 执行组合层:策略、turn、模型请求、工具、上下文与只读视图的协作 |
| [src/core/context](src/core/context/README.md) | 按固定记录版本投影模型输入、材料来源、预算与冻结 payload |
| [src/core/conversation](src/core/conversation/README.md) | 单个 conversation 的历史、turn 推进与受监督委派关系 |
| [src/core/conversation/delegation](src/core/conversation/delegation/README.md) | 受监督父子对话:创建、观察/等待、ask/send、取消、等待图与恢复 |
| [src/core/execution](src/core/execution/README.md) | 唯一主驱动入口与 generation/workflow/interactive/loop 四类策略 |
| [src/core/model](src/core/model/README.md) | 一次逻辑模型请求的尝试、采样、重试与用量确认 |
| [src/core/prompts](src/core/prompts/README.md) | 提示词文本资产(数据不是代码) |
| [src/core/surface](src/core/surface/README.md) | 从已提交事实派生的调用方只读视图 |
| [src/core/tool](src/core/tool/README.md) | ToolCall 的准备、派发、证据、模型投影与回执配对 |
| [src/definitions](src/definitions/README.md) | 公开装配声明:channel、配置选项、Tool/Conversation、provider/model |
| [src/errors](src/errors/README.md) | 内部服务错误与公开错误投影的合同 |
| [src/llm](src/llm/README.md) | 单次模型 wire 编码、发送、流解码与凭证回调 |
| [src/records](src/records/README.md) | 已提交记录的语义规则:绑定、校验、timeline 与各 channel 记录形状 |
| [src/server](src/server/README.md) | 进程内运行时:跨 session registry、许可与数据卷生命周期 |
| [src/session](src/session/README.md) | 单 session 的接纳、提交、停止、恢复、读取与观察 |
| [src/storage](src/storage/README.md) | Journal、物理编码、不可变附件与卷锁 |
| [src/util](src/util/README.md) | 无业务共享叶子函数 |

## 验证入口

```sh
npm ci
npm test
```

`npm test` 先执行 `npm run build`(`tsc -p tsconfig.json` 输出到 `dist/`,随后把 `src/core/prompts` 复制到 `dist/src/core/prompts`,使提示词资产随构建产物可用),再用 `node --test dist/test/*.test.js` 运行测试;
- `npm run check` 只做 `tsc --noEmit` 类型检查。
- 包以 ESM 提供,`package.json` 的 `engines` 要求 Node.js >= 24;
- `npm test` 使用当前 PATH 上的 `node`,本机 PATH 若是更旧版本需显式指定 Node 24+。

## 当前状态

### **close-contract-gaps B 会话管理面(镜像 python 已验收实现)**:

- `AgentServer.createSession({channel, sessionId, principal, metadata?})` 原子首存 JSON object metadata(幂等重试返回首存;显式非 object 持久化前 `invalid-metadata`/400,零文件零 session;不可序列化值沿既有 `invalid-json`),`openSession` 只开已有 session(`read` 门先于存在性;
- 缺失/空文件/撕裂初始批/已移除 → `session-not-found`/404 零新建;冷加载恢复幂等、不调度),
- `listSessions` 为授权只读有界全集(channel 级 read 门 + 逐项复核 + 权限撤销停止交付受限条目 + 跨主体不泄露;按 sessionId 排序;冷 session 只投影不注册),
- `deleteSession` 以目标绑定 principal 检查 delete 三态(目标不存在 404 前不回调)、
- 忙碌 `session-busy`/409 不隐式取消(同源 openWork 判据 + loop 调度仍持未来触发),
- 静止后 `deleted` 墓碑先提交 → 移出 registry → 清 journal 与 artifacts;
- 清理中断由墓碑兜底:重复 delete 补完清理后 404、同 ID create 得全新对象、冷加载跳过已删除,`recover()` 不复活已移除对象。
- `Session.view()` 各 kind 附已保存 metadata(未保存无此键),授权动作词汇表新增 `delete`(close-contract-gaps C 起再增 `configure`)。
- 验收 [session-management.test.ts](test/session-management.test.ts) 12 项逐 Scenario 镜像 python/tests/test_session_management.py(真实入口 + 失败路径零持久断言);
- 实现见 [server](src/server/README.md) 与 [session](src/session/README.md)。

### **F12 授权完整化**：

- 宿主授权动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}`。
- `submit` 门覆盖全部新输入入口——普通 `submit`/`steer`、`continueWorkflow` 新 ID、忙时 `interruptAndSend` 的新输入——门位统一在幂等查找与格式校验之后、任何宿主 staging 回调与业务检查之前：`false` → forbidden/403、其余 → authorization-unavailable/503，零追加、零宿主回调；
- 多错误输入的错误优先级固化为「格式→授权→业务」；
- replay 保持既有 `read`；
- interruptAndSend 的空闲退化走完整接纳时入口门与接纳门各记一次 `submit`（固化序列）。
- `whenIdle()` 入口一次 `read` 三态门，等待保持零写入。
- `recover()` 三段式：优先序 1–3 的已保存决定收尾（result-unknown 闭合、停止决定收尾、到期处置）在任何裁决下执行，入口 `execute` 门只裁决续行——拒绝/不明在收尾后抛 forbidden/authorization-unavailable，零续行，可续行工作保持中断态。
- 模型派发前窗口对同一冻结 History 复核一次材料当前读取权（复用压缩采用前的 recheck 机制）：拒绝沿既有撤权路径（撤权 → failed，不明 → blocked）、provider 零调用，压缩轮恰一次窗口语义，stop/期限/关闭保持原先序。
- 验收见 [auth-surface.test.ts](test/auth-surface.test.ts)（镜像 python/tests/test_auth_surface.py 与 test_dispatch_material_window.py），实现与门位详见 [session](src/session/README.md)、[core/execution](src/core/execution/README.md)。

### **F11 原完整响应读取**：

- `Session.response(requestRef):ResponseView` 按公开 activity 给出的 opaque ref 返回 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`，只取固定物理快照中的原 request.result，保留有序 reasoning/text 与独立 blocks 副本，不依赖 attempt 或预算估值。
- 读取先基础 metadata read，再用 `Access.model` 对原完整模型 key（sources 为空、无 tool）做当前 read，并按原 historySource／冻结 payload 恢复 answer、summary、replacement、ask 的实际材料 producer；
- 交付前重新基础 read、同 model 和原材料闭包，每次问询前后核当前主体与生命周期。
- 冷开无需原模型／工具目录仍在，不调用执行准备、业务、凭证、时钟、模型或 recover，不写 Journal。
- 包根仅增加 `ResponseView` type export，内部恢复与授权仍归 [session](src/session/README.md)。

S7 并行调查：
- 宿主在一次 `advance` 用 `Promise.all` 等待不同稳定 key 的 `ctx.investigate`，各项独立 conversation、turn、冻结请求与额度。
- 原 Session 串行合并最新检查点，同 key 在途调用拒绝；
- 阶段门在最终回调后复查本次调查已全部返回。
- 调查 end 的调用事实、回执与候选原子保存，真实拒写不部分采用。
- 退出先关闭固定原 requestId／signal 的 invocation，再有限回收本次工作和同资格后代；
- 迟到结果不能进入下一 phase。
- safe 原批的停止配对保留原参数引用，不新增结果证据；
- child 成功提交后才登记并启动。
- 取消结算原 input 全部 pending attempts，root/loop/continuation 恢复不刷新原 key 的持久用量。
- 当前跨语言阶段证据见[台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)，实现见[workflow](src/core/execution/workflow/README.md)。

### **S5 steer（已验收）**：

- `session.submit(requestId, content, { mode: 'steer', branchId? })` 与缺省 followUp 共用接纳、幂等、分支和容量检查；
- 包根另导出 `SubmitMode` / `SubmitOptions` 类型。
- 主 turn 运行或 blocked 时先保存未绑定 next-step，空闲沿 next-turn 启动。
- 原工具批配齐及最终候选提交前按接纳序一次 claim，有效 steer 推迟旧候选并继续原 turn；
- 成员共享结果、原调用额度和只收紧的期限。
- 未 claim 项在失败/取消批中退回 next-turn，普通 followUp 继续按 queue 选择处置；
- 冷开只读，显式 recover 不重复消息或执行。
- 实现与当前验收范围见[session](src/session/README.md)及[阶段台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

### **S6 普通工具批**：

- interactive、workflow、loop 可用宿主 `limits: { maxConcurrentTools: 2 }` 显式启用有界分组，缺省1保持原串行与既有 safe/unsafe 提交方式。
- 上限随原 session 固定，child 沿 channel 读取；
- 普通组只重叠外部等待，系统调用保持串行边界，prepared 与派发事实先持久，回执按模型原序保存。
- 已接纳 observe 恢复后先补原等待回执，再按序闭合后方未派发项，配齐原批才进入下一模型。
- 实现与停止/恢复边界见 [tool 模块](src/core/tool/README.md)，阶段验收见[根矩阵](../docs/implementation-matrix.md)。

### **F1 generation 最小闭环 + F2 持久化恢复 + F3 错误与停止 + F4 interactive + F5 工具 + F6 workflow + F7 委派 + F8 loop 已实现**

- (F8 2026-11-03;四种 channel kind 至此齐备):generation 路径为 `defineGenerationChannel` → `createAgentServer` → `createSession` → `session.submit` → 围栏上下文组装 → 单次模型调用 → JSONL 持久化 → `Submission.wait()` 终态,`session.view()` 返回最小摘要;
- interactive 路径把 `defineInteractiveChannel` 声明的主 conversation 装配进同一 `createAgentServer`,followUp 每项启动一个 turn、忙时 FIFO 排队，steer 的同 turn 纳入见 S5，`messages()` 分页历史;
- 工具路径经 `defineTool` + server 级 `registeredTools` + channel `tools` 上限为 interactive 主对话提供工具层;
- workflow 路径把 `defineWorkflowChannel` 声明的命名配置、`initial`/`advance`/`readOutput` 装配进同一 server,宿主 `advance` 每阶段一次、程序创建的隔离调查与直接请求按稳定 key 找回、检查点即恢复锚;
- 委派路径让 interactive 主 conversation 与声明 `delegation` 的 workflow 调查各自创建同 session 的 child conversation 并行推进,并用四个保留协调工具观察、等待、问答与停止;
- loop 路径让 `defineLoopChannel` 声明的固定间隔配置驱动 workflow 轮次——一个固定外部输入、每个时间点一轮、轮间不继承、终态与调度推进同批。
- 协议可注入(fake 优先,缺省 `chatCompletions`);
- 包根的值导出恰为 `createAgentServer`、`defineMcpTools`、`McpToolSource`、`defineGenerationChannel`、`defineInteractiveChannel`、`defineLoopChannel`、`defineWorkflowChannel`、`defineTool`、`ServiceError`、`ModelError`;
- 宿主句柄以 `export type` 导出:`AgentServerHandle`、`SessionHandle`、`SubmissionHandle` 与 `WorkflowContext`(它自 public-surface 收紧起不再是运行时值,公开类型只含 `request`/`investigate`/`save`/`finish`/`toolFacts`/`readToolValue`)。
- `createAgentServer`/`createSession`/`openSession`/`submit` 的声明返回类型就是这些接口,`Session`/`Submission`/`AgentServer`/`WorkflowInvocation` 是实现类,journal、输入与句柄登记表、提交路径、`Submission.finish`/`reopen`、context 的 `close`/`drain`/`changed` 都不在宿主类型上;
- `Submission.cancel` 已删除,取消只有 `session.cancel`(它先写持久停止决定)。

### **F2 持久化与恢复**:

- Journal 打开即冷重放(version/seq 连续 + 形状校验重建 records),损坏分级——无换行尾字节按完整批次判据尾修(可解析为下一批次的视为已提交,补写换行保留;残缺尾行截断,fsync),完整区域坏行 corrupt-session 503 不改文件;
- append 经持久句柄 write+fsync 落盘后更新 `records` 并递增 seq(`records` 由此保持为当前状态,活动会话上的回查与冷重放一致),写或 fsync 失败即 faulted(后续 append 一律 storage-failed 503,不重试不续写),close 后追加 session-closed;
- 装配即取得卷 `.solaris-agent.lock` 独占锁(P0-1 起为 SQLite `BEGIN EXCLUSIVE` 事务形态:OS 随进程回收,SIGKILL 后无需人工清理即可再取;同进程重复取得由 owners 集合拒绝,他进程持有 → volume-already-open 409 + storage-owner 详情),`createSession` 惰性冷加载(空日志新建,否则 restore;
- 被拒日志的句柄先释放再抛原始原因),`recover()` 显式收尾未终态 input(result-unknown 或按已保存停止决定收尾为 cancelled,幂等),`close()` 关全部 session 再释放卷锁。
- 写路径另有可删除重建的**派生发布**(T6 片 3–5,`openspec/changes/journal-publication`):成功 append/完整尾修记录每批物理偏移与逻辑值摘要,未发布满 1MiB 或 128 批时发布 `<stem>.index/` 下的不可变生成文件与 manifest(canonical→index→manifest 顺序,rename 前崩溃旧 manifest 有效),rewind 提交同代强制发布;
- loop/generation 的 `open` 在 manifest 完整分类通过时按需物化已发布前缀、未发布尾部仍全量重放(片 4),interactive/workflow 及一切失配整体回退 dense——公开读与索引有无逐字节相同;
- 详见 [storage](src/storage/README.md)。

### **F3 错误与停止**:

- `session.cancel(turnId?, {scope?, queue?, branchId?})` 在同一批次持久停止决定(`stop` 记录 `{status:'cancelled', requestId, requestedAt}`,`queue` 仅在被要求保留时写入,见 S2-a-TS)与 cancelled 终态,
- 再经 `AbortSignal` 协作取消并按各输入期限+固定宽限有界等待在途 attempt——停止优先:cancel 先提交时迟到结果/异常只能做有限收尾(`settled()` 守卫使 attempt 与终态写入成为空操作,弃流的 attempt 落 `stop-unknown`),
- 结果先提交时 cancel 返回 completed 且不回退;
- blocked 输入仍可通用取消。
- channel `limits.timeoutMs` 在 submit 起算并在 input 记录持久 `deadlineAt`,派发前与等待时任一到期即 failed/`deadline`(等待期到期另记 failed attempt 原因),与 cancel 按首个持久决定生效。
- 授权三态细化:`authorize` 返回 `false` → forbidden 403,非布尔(含 `null`/`undefined`)→ authorization-unavailable 503 且 execute 落 blocked 检查点(`wait()` 返回 `{status:'blocked',code}`,与 failed 区分)。
- `Submission.wait()` 五态投影:completed/failed/cancelled/blocked/discarded(F4 增加 discarded)。
- `AgentServer.close()` 与 `Session.close()` 为 async:先取消并有界等待在途任务结算再关 Journal(关闭 ≠ 业务取消,不写停止决定或终态;未获投影的 waiter 以 failed/`stop-unknown` 内存释放;单 session 清理失败不阻断其余 session 与卷锁释放)。
- `Session.interruptAndSend(requestId, content, {turnId?, scope?, queue?, branchId?})` 在同一次提交里接纳新输入并写下停止决定,当前授权和分支绑定见 S3 interruptAndSend。

### **F4 interactive**:

- `defineInteractiveChannel({name, version, model, instructions, sampling?, limits?, tools?})` 声明持续主 conversation 的固定配置(`tools` 为用户工具名上限,默认空=无工具;`readOutput` 校验 end 候选,`limits.maxQueuedInputs` 是可选正安全整数,省略不限)。
- session 创建时同批提交 `conversation` 记录与物理 `message:0` 私有前缀(guard 围栏 + instructions);
- 每项 followUp 启动一个 turn，start 批次同批写入 `turn:<turnId>`(running)、输入 `included`(带 `turnId` 绑定)与 user 消息,成功收尾同批写入 assistant 消息与 turn 终态并**在同一批次**启动队首有效输入。
- turn 键取 turn 自身出生即固定的 `turnId`,记录体另存开启它的输入 `requestId`:一个 turn 可含多个 submission,输入 id 不能作 turn 身份。
- 公开 `messages()` 每条含 `index` 与所属 `turnId`(session-service 消息页合同)。
- 忙时 followUp 持久为 `queued` 并按接纳顺序 FIFO 启动；
- 失败/取消按 queue 选择处置 followUp（丢弃时保留原原因），未 claim steer 同批退回 next-turn,过期队首按原期限 discarded 且不创建 turn(派发点检查,无后台定时器)。
- `cancel(turnId?, {scope?, queue?, branchId?})` 以捕获的当前 branch 为范围:同批写停止决定、cancelled turn 终态,并按 `queue` 同批丢弃或保留排队输入,再协作取消在途 attempt、收尾后按原序推进保留的队首,blocked turn 也可取消;
- `cancel(turnId)` 只换目标解析——turnId 须被本对话的一条输入记录绑定(主 conversation 归属),命中后走同一停止批,已终结且原 input branch 匹配捕获目标时只读返回原终态(含冻结分支),未知或不归属主 conversation 的 id 与未知目标同为 nothing-to-cancel 409;
- `whenIdle()` 以 `safePoints`/`rewind` 的同一份 `openWork` 判停稳,归零即返回,否则 join 已 attach 未结算的驱动任务后重数,并在"仍非零但已无活动任务"时返回(不写记录、不派发、不恢复);
- `recover()` 把恢复中的 running turn 以 result-unknown 收尾,队列按已保存停止决定的 `queue` 处置并推进队首(不重跑被打断的工作)。
- `messages({branchId?, head?, cursor?, limit?, untilCommit?})` 返回固定分支快照的 `{messages,nextCursor,branchId,head,untilCommit}`(真实物理 index、前缀不返回,默认 50 / 范围 1–200,裸 limit/until 非法 `invalid-input`,游标绑定冲突 `invalid-cursor`),非 interactive session 调用为 `unsupported-capability`;
- `view()` 的 kind 为 `interactive`;
- 它附 current branch 的独立 `{branchId,head}` 或 `null`,并按该 branch 自己的输入与主 turn 派生 `status`/`active`(running/blocked 优先,其次 queued,最后最新主 turn;空 fork 为 open/inactive)。
- 新模型输入是固定当前分支的目标 conversation 历史投影——前缀只有物理一份,`buildInteractiveMessages` 不重建也不重复它,已经冻结的请求不跟随 current。

### **F5 工具**

- (interactive 主对话;generation 仍无工具):`defineTool({name, description, parameters, parse?, execute, toModel?, sources?, replay?})` 声明宿主工具(保留名 `end`/`read_artifact` 拒绝注册,`replay` 默认 `unsafe`),
- `createAgentServer({..., registeredTools})` 建 server 级注册表(重名 `invalid-tool-name`),
- channel `tools:[name...]` 为该 conversation 的用户工具上限(装配时未知名 `invalid-channel`,与注册表取交集)。
- 声明了非空 `tools` 的 interactive channel 的每次模型请求冻结用户工具 + 系统 `end`/`read_artifact` 的 schema;
- turn 循环:模型 toolCalls → 批次校验(`end` 与其他调用同批 → 整批 not-executed/`invalid-batch`;`end` 单独成批 → 参数校验后作为 turn output 收束 turn)→ 缺省逐 call 串行执行(S6 显式有界分组见上文):授权(普通工具 `action:'execute'` 带 `{name,arguments,sources}`,read_artifact 为 `action:'read'` 且 sources 取原证据工具声明;
- false → call not-executed/`forbidden` 不派发,
- unknown → 整 turn blocked 可取消)→ 最小 JSON Schema 子集校验 + `parse`(rawArguments 原文与 prepared 一并持久,失败 failed/`invalid-arguments`)→ execute → 证据(≤8KiB 内联 `{value}`,超限写 `artifacts/<sha256>.json` 记 `{artifactRef,bytes}`)→ 投影(`toModel` 副本或缺省 JSON 文本,
- UTF-8 8KiB 上限,截断标记与 `[artifact:<ref>]` 引用行保留在界内)→ call 终态与 tool 回执同批提交,
- 下一请求按历史顺序携带。
- `limits.maxToolCalls` 每 turn 上限(派发前检查,超出 failed/`tool-limit`)。
- `messages()` 以有界 content 呈现 tool 回执(含 name/callRef/isError),不泄露证据原值。
- MCP 是第二条注册路径:`defineMcpTools` 惰性声明 stdio 源(可选 peer `@modelcontextprotocol/sdk@1.32.2`,未安装时本地工具路径不触碰 SDK),宿主先 `await source.connect()`,再把已连接源交给 `createAgentServer({mcpSources})`(装配仍同步;未连接源 `invalid-channel` 且不建 session);
- 连接/握手/列举失败同为 `invalid-channel`,公开 details 只有声明的 `namePrefix` 与阶段标识 `connect-failed`/`handshake-failed`/`list-failed`,原始异常走标准 `cause`。
- 转换后的定义走同一条授权、证据与回执路径。
- `server.refreshMcpTools(source)` 显式重连并替换该源注册面;
- 正在驱动的 turn 保持轮首捕获的 schema,下一轮才用新面。
- 断连但不刷新时注册面不变,调用成败由执行结果表达。
- 工具批提交粒度按 `replay` 分档(D1 见下);
- 含协调调用的批次因等待可能挂起而先提交声明与全体 `running` 派发标记,此形态硬崩溃后重放为"已声明、派发未确认",恢复按 `result-unknown` 收尾而不判 corrupt;
- 中断(取消/重启)不留下只声明未配对的状态,恢复沿用 result-unknown 收尾。

`npm test` 135 项通过(F1 8 + F2 5 + F3 13 + F4 8 + F5 10 + F6 21 + F7 17 + F8 23 + P0 回归 8 + P1 回归 20 + 骨架 1)。

### **F7 委派**

- (`test/delegation.test.ts` 11 项 + `test/workflow.test.ts` workflow 委派场景 6 项,基准 `python/tests/test_delegation.py`):interactive channel 与 workflow channel 都可声明 `delegation:{maxGeneration, maxChildren, targets}`(同一 `parseDelegation` 校验;
- `targets` 每项是普通 conversation 配置且必须带 `end` schema;非法形状 `invalid-delegation`)。
- 声明后主 conversation、workflow 调查(第 0 代)与子项获得四个保留协调工具(`conversation_create`/`observe`/`cancel`/`message`,宿主注册同名工具 `reserved-tool-name`;达到 `maxGeneration` 的代数不再暴露 create,伪造调用仍按声明拒绝 `delegation-generation-limit`)。
- `conversation_create {key,target,material?}` 以父 turn + 稳定 key 定位子项(重试找回同一 child,换 target/material → `delegation-key-conflict`;容量满 → `delegation-capacity`),子项记录、system 前缀、材料消息与创建回执(含 `wait:{conversationIds,wait:true}`)同批提交,回执落盘后才启动子项驱动。
- 子项用户工具上限在该创建提交写入记录 `birthTools`(channel 上限 ∩ 目标配置解析面 ∩ 原输入冻结选择 ∩ 创建时授权);
- 之后放宽不扩张已在 child,冷重开按记录恢复(`test/delegation-birth-tools.test.ts`)。
- 子项是独立 conversation(独立 id/turn/消息命名空间/锁定工具集),只在有效 end 候选时 completed。
- `conversation_observe {conversationIds?,wait?}` 返回有界活动摘要(无历史正文);
- `wait:true` 在原 ToolCall 上挂起——call 记录先持久为 `running`,不新建等待任务、不发模型请求,reason 为 `snapshot`/`message`/`completed`。
- 等待图只由"父级必须等子项收尾"的隐式边与各 conversation 已接纳的等待边派生,接纳前做环检测,闭环一方收到 `wait-deadlock`(details `{constraint:'wait-cycle',conversationId,targetConversationId}`)并可继续。
- `ask` 从目标闭合快照做一次无工具采样(请求不带 `tools`),`send` 把 inbox 事实与 accepted 回执同批提交、由目标在下一个闭合边界按序消费。
- 父级成功收尾前先消费已接纳消息并 join 所有所属 child——对 workflow 调查,join 闸门挂在该调查的 end 候选交付之前;
- 每次 claim 与完成门来源回调之后都重查载体自身终态、创建它的输入、closing 与期限——回调里保存的停止/期限先赢,新接纳的可投递消息改走 deferred,明确拒绝/不可确认分别落 failed/blocked;
- 调查的 deferred end 回执在 claim 之后按当前消息数重排,不覆盖已消费消息;
- child 的迟到结果以自身终态为闸门:不派发、不询问宿主 execute、不发布候选,带 toolCalls 时先把声明写入 child 历史再按该终态把每个调用闭合为 not-executed 并各配一条回执,迟到纯文本不进入已关闭历史;
- `conversation_cancel` 只作用于本 turn 的直接子项并收尾整棵子树(未回执 call 配对为失败回执、pending inbox 标 discarded),兄弟与父级继续。
- workflow 输入终态批次同时级联收束仍 active 调查的委派子树并配对其未回执协调调用。
- interactive 恢复经显式 `recover()`:挂在已接纳等待上的子项续行原等待,其余子树以 `failed/result-unknown` 收尾,子项身份与额度不因重启改变;
- child 完成门的来源复查不可确认时不终结该 child,检查点落在创建它的输入上(child 保持 working、消息保持 pending),获准恢复后同一 child conversation/turn 继续并在下一边界消费恰一次,中断摘要已采用的 child replacement 也由原 child 对话续行(先按同一重启规则处置未完成孙级);
- workflow 恢复把被打断的调查连同其子树整体收尾后重建重跑(见 F6 偏离)。

### **F6 workflow**

- (`test/workflow.test.ts` 27 项):`defineWorkflowChannel({name, version, execute:{configurations}, initial, advance, readOutput?, delegation?})` 声明程序控制的单次流程;
- `execute.configurations[name]={model, instructions, sampling?, tools?, end?}` 是冻结的命名配置(`model`/`sampling` 同 channel 规则,`tools` 为该配置的三态用户工具声明——省略继承全部注册用户工具、`[]` 无用户工具、显式名单与该面求交并在装配时解析,`end` 为调查完成候选的 object 根 schema,未知键 `invalid-channel`),`delegation` 与 interactive 同形同校验并让调查成为委派父级(见 F7)。
- server 逐配置解析 `provider/model` 与工具,workflow 的 `limits` 接受 `timeoutMs`(本输入接纳起算并持久 `deadlineAt`;省略则无期限)、`maxModelCalls`/`maxToolCalls` 与 S6 宿主 `maxConcurrentTools`。
- 接纳时同批提交「accepted 输入 + `workflow` 首检查点(revision 0)」——`initial(content)` 的解析值即 `state`;
- 宿主异常,或 `canPersist`/`toJSON` 判定不能原样持久化的值,在落盘前 → `invalid-input`/400 且不写 input 与检查点;
- 普通正文限初建 branch 的一次 initial,root 第二输入为 `input-limit`/409,rewind fork 普通正文为 `invalid-input` 且不再次 initial(见 S3 普通输入分支接纳)。
- 随后逐阶段驱动 `advance(progress, ctx)`,`progress` 是已提交检查点的副本(`state`/`saved`/`investigations`/`requests`/`revision`),`ctx` 是公开句柄 `WorkflowContext`(经包根导出,只在其自身 invocation 内有效,过期调用 `invalid-workflow-call`):`request(key, configuration, material?)` 一次无工具采样(请求不带 `tools`)并按稳定 key 缓存文本;
- `investigate(key, configuration, material?)` 创建或复用隔离 conversation 调查(`conversation:investigation:<key>` + `message:<conversationId>:<index>`,配置缺 `end` → `missing-end-schema`),
- 其工具循环复用 F5/S6 批次(end 独占/缺省串行或显式有界分组/授权/证据/原序配对),
- system 前缀由 SDK 自动组装 guard 围栏 + 指令 + end 完成义务,
- 纯文本停止则追加运行时完成协议反馈继续,
- 只有有效 end 调用才交付候选;
- `save(value)` 提交下一 revision 的阶段结果;
- `finish(output)` 先跑 `readOutput(output, state)`(宿主异常 `invalid-output`)再提交 completed;
- `toolFacts(callRef)`/`readToolValue(callRef)` 按 callRef 读取本流程已提交的工具事实与完整证据值(read 授权,未知引用 `invalid-workflow-call`)。
- 检查点 `workflow` 记录 `{state, saved, investigations, requests, revision}` 同 id 覆盖并递增 revision,重放校验偏差为 corrupt-session。
- 失败映射:`advance` 抛错 → ServiceError 取其 code、其余 `internal-error`、`authorization-unavailable` → blocked;
- 一阶段零提交 → `workflow-no-progress`(不会无限循环);
- 失败终态与把仍 active 的调查收尾为 failed 同批提交。
- 恢复以检查点为锚:`recover()` 把被打断的调查同批收尾为 `failed/result-unknown`(不让输入谎报失败),再从最后 revision 续行,宿主按同一稳定 key 找回既有调查/请求而不重跑;
- 已保存停止决定优先。
- cancel/close 在 `AbortSignal` 上有界结束 `advance` 等待且不覆盖已提交终态。

### **P0 同构修复(对齐 Python,`test/p0-regressions.test.ts` 八条回归)**:

- ① journal 写/fsync 失败即 faulted,后续 append 一律拒绝 storage-failed 503;
- ② 无换行尾字节先按完整批次判据解析,可解析即补写换行保留已提交终态(此前一律截断会丢已提交批次);
- ③ server 增 closed 标志——close 后 `createSession` 拒绝 server-closed 503,`close()` 清理改为 try/finally 兜底,首个失败(含非 ServiceError)在清理完成后抛出、卷锁始终释放;
- ④ registry 键改为 `(channel, sessionId)`,内存命中与冷加载均核对归属——session 初始化记录新增持久 `owner` 字段(principal 原样写入,按 namespace/id 比对),他人 principal 重开 forbidden 403,持久 channel 与请求不符 corrupt-session 503,无 owner 的记录可重开;
- ⑤ P0-1 卷锁改用 node:sqlite `BEGIN EXCLUSIVE`(typescript_old 已验证形态):所有权为打开的事务,进程终止(含 SIGKILL,子进程实测)即被 OS 回收,同进程重复取得由 owners 集合拒绝——取代 O_EXCL 锁文件形态,不再有崩溃遗留陈旧锁须人工删除的问题。

### **P1 修复批(基准 `python/src/solaris_agent/` P0+P1 批语义,`test/p1-fixes.test.ts` 二十条回归)**:

- P1-1 `stop` 记录持久 `requestId`,恢复收尾采纳已保存停止决定(被指向的未收尾输入收尾为 cancelled 而非谎报 result-unknown,指向他输入的不受影响);
- P1-2 重放 input 记录形状校验(身份一致、状态词表、终态字段),坏形状(含 id 不一致)一律 corrupt-session 503 不出裸 TypeError;
- P1-3 attempt 派发前先登记 `pending`、终态同 id 替换且 `startedAt` 贯穿,取消/关闭弃流的 attempt 收尾为 `stop-unknown`(TS 落在弃流点——`runAttempt` 的有界等待一经弃流,结果永不可观测);
- P1-4 逃逸异常(错误契约外)先落盘 internal-error 终态、落盘失败再以同 code 内存兜底,generation 与 interactive 两处驱动壳一致,消除未处理 rejection(P0-2);
- P1-5 interactive 接纳改为先 append 后登记 Submission(落盘失败不注册死句柄),`Session.close()` 以 try/finally 保证 Journal 关闭;
- P1-6 冻结输出上限取 sampling 与模型上限较小者(既有行为,补回归);
- P1-7 `maxToolCalls` 仅 interactive 声明合法(F5 已消费该限额),generation `limits` 声明该键即 invalid-limits;
- P1-8 被拒 session 的 Journal 句柄先释放再抛原始原因(`_close_quietly` 等价,不泄漏 fd)。
- P1-3 附带修复 Journal.append 成功提交后回填 `records`(对齐 python,活动会话上的记录回查自此成立)。

### **F11 原生读取与观察（已验收）**：

- 提供固定原提交边界的 `usage()`、`activity()`、工具事实页与完整工具值分片、`findInput()`／`listInputs()`、原请求数值预算 `context()` 和完整 `response()`；
- workflow/loop的progress随initial／显式save原批保存。
- `watch({conversationId?})` 交付 session/conversation 已提交活动与工具 metadata 事件；
- `watch({requestId})` 交付原 input 固定 snapshot／progress、主 turn 消息事件与 result；
- 真实预览已接线——模型增量流按 attempt 折入本地 observation，session/input 观察交付 delta 与 partials（保留窗口与逐项原材料授权）。
- 读取与观察复核当前权利，不启动、恢复或重做业务，HTTP/SSE归宿主。
- 三语言全量、源码外分发消费与交叉独立复核已通过并独立提交；
- 范围和验收证据见[Session](src/session/README.md)与[实施矩阵](../docs/implementation-matrix.md)。

### **close-contract-gaps C 实现指纹与显式 rebind(镜像 python 已验收实现)**:

- 装配期为每个 channel 计算全局实现标识 `availableHash`(canonical JSON 描述符 → sha256;输入集=该 channel 声明冻结面中影响执行与恢复的部分——instructions、解析后的目录模型身份、声明工具名(conversation 的 `tools` 保留省略 `null`/显式 `[]`/名单三态,省略继承与显式空哈希不同;交互 channel 的 `tools` 仍由 channel 自身归一)、
- 影响恢复的 limits 子集 `maxModelCalls`/`maxToolCalls`、sampling、workflow/loop 各 configuration、delegation、loop `intervalMs`;
- provider 传输字段、凭证、回调、其他 channel 与接纳期/snapshot 化 limits 不入哈希),同声明跨重启逐字节稳定。
- `createSession` 初始批原子首存 `binding` 记录(boundHash=创建时 availableHash;[records/binding](src/records/README.md) 形状+回放校验),`view()`/list 项对有绑定 session 恒附 `implementation:{boundHash, availableHash, compatible}`。
- 检测到漂移(换部署冷开)时 session 保持可查询、允许通用取消,`recover()` settle 段照常收尾后实现门在 execute 门之前以 `implementation-incompatible`/409 拒绝续行(不自动用新实现恢复)。
- `rebindSession({channel, sessionId, expectedHead, implementationHash})` 为显式接受入口:以 session 绑定 principal 过新 `configure` 三态门;
- 非 interactive `unsupported-capability`/400(workflow checkpoint 不隐式迁移);
- 分支头(整对 `{branchId, head}`)或部署标识不匹配各 409(`stale-branch`/`implementation-mismatch`);
- 静止判据复用 delete 的 openWork,忙碌 `session-busy`/409 不隐式取消;
- 错误优先级「kind→格式→授权→业务」,全部检查与提交共用一个无 await 同步段。
- 成功追加新绑定快照(初始记录保留)、镜像 bound hash 并返回更新视图;
- 同参重复幂等零追加;
- rebind 不建 timeline 节点、不推进分支头、不改任何既有 input/历史/冻结 request——只有其后新接纳的输入用新实现。
- 冷 session 可直接 rebind(不进 registry)。
- 验收 [session-rebind.test.ts](test/session-rebind.test.ts) 10 项逐 Scenario 镜像 python/tests/test_session_rebind.py;
- 实现见 [server](src/server/README.md) 与 [session](src/session/README.md)。

### **会话配置读取与原子替换 D1/D2(镜像 python 已验收实现)**:

- 四个 `define_*_channel` 都可选声明 `configuration`(形状与选择器见根 [session-configuration](../openspec/specs/session-configuration/spec.md));
- 未知字段、未声明选择器、未知 limit 名、放不下宿主默认值的范围在声明期拒绝 `invalid-configuration`/400。
- channel 只保留公开快照 `{options, values}`——指令预设仅 `{label}`、knowledge 仅 ID、各开放字段的 value 是该 channel 的宿主默认,私有正文与宿主目录都不留——并在 `createSession` 的初始批写进 session 记录;
- 未声明则不写该字段,旧日志因此读成空配置面。
- 公开 `tools` 选项跟随装配后的有效用户工具面:声明期省略 `tools` 的位置把该选择器留到装配投影(channel 另存声明副本 `configurationDeclaration`,声明期既不投影也不报错),`createAgentServer` 在绑定解析后重建该面——选项=声明名单 ∩ 有效面、默认=该面(省略位置得到继承面、显式 `[]` 得到空面),PUT 面外名字仍 `invalid-configuration`;
- MCP 刷新后新 session 用新面、旧 session 保留创建快照,宿主声明与 `availableHash` 不变(见 [配置工具交集](test/configuration-tool-intersection.test.ts))。
- `Session.configuration()` 返回 `{sessionId, commitSeq, branchId?, options, values}`,只做一次 session 元数据 `read` 三态检查,不追加、不派发、不恢复;
- `values` 是当前 head 的稀疏显式层补上创建快照的默认值,fork 的新分支没有自己的层时从 head 祖先节点继承。
- `Session.configure(values, {branchId?})` 以一次原子提交完整替换该层,顺序固定:形状 → `configure` 三态 → 分支(`unsupported-capability`/`invalid-branch-id`/`stale-branch`)→ 所选模型与 `skill:<id>` 的当前授权 → 锁内 head 复查;
- `{}` 回默认、同值零追加,交互/工作流与 PUT 的新时间线节点同批提交,generation/loop 只有该记录;
- 不要求空闲,不改 binding、输入、队列或执行。
- rebind 在不动分支头的前提下把非空显式层清成 `{}`。
- 验收 [session-configuration.test.ts](test/session-configuration.test.ts) 24 项(基准 python/tests/test_session_configuration.py);
- 实现见 [definitions](src/definitions/README.md)、[session](src/session/README.md) 与 [server](src/server/README.md)。

### **接纳边界固定选择 D3(镜像 python 已验收实现)**:

- 新输入在即将 append 的同一同步段写入 `selection`,形状与公开 `values` 相同(宿主默认盖上当时的显式层,含指令预设 id、model、maxOutputTokens、tools、limits、delegation、knowledge 与 `delegate:<target>` 的默认)。
- 解析结果为空对象(未声明 configuration,或创建快照与显式层都空)时不写这个字段,记录沿用旧日志形状;
- 消费侧把缺失的 `selection` 当作 channel 绑定,与空对象等价。
- `submit`、忙时 `interruptAndSend`、loop 后续轮、workflow continuation 都在宿主 staging 回调返回之后才取这一份,所以回调里的 `configure` 决定本批而不是上一批;
- 重放不改已有记录,`selection.limits.timeoutMs` 覆盖本批按 channel 上限算出的 `deadlineAt`。
- 冻结请求只抄该副本:目录模型、输出额度、普通工具(系统工具与 `end` 保留)、`main`/`generate` 的预设前缀,以及非空 knowledge 的 `skill:<id>`(`request.sources`);
- 压缩 summary 与 replacement 沿原请求。
- 没有 `selection` 的旧输入仍按原绑定派发。
- rewind 新分支继承截点 head 的默认层,旧输入保留各自副本;
- `{}` 与 rebind 只影响其后接纳的输入。
- 验收 [admission-configuration.test.ts](test/admission-configuration.test.ts) 8 项(基准 python/tests/test_admission_configuration.py);
- 实现见 [core/model](src/core/model/README.md) 与 [session](src/session/README.md)。

### **skills 私有快照 D4(镜像 python 已验收实现)**:

- 声明期 `captureKnowledge` 只留宿主目录和 `ids` 是否省略,不扫描。
- 新 session 在初始批之前扫描一次:不跟随符号链接;
- 根上普通 `SKILL.md`、同名非文件、非 UTF-8、目录缺失或不是目录都是 `invalid-configuration`/400。
- 省略 `ids` 时公开目录换成发现到的 id;
- 指定 `ids` 缺一不可且不扩入未声明 id。
- 正文写入 journal 旁 `<sessionId>.skills`,不进 session 记录、公开 configuration、活动或 SSE。
- `open`/`recover`/`rebind` 只读该快照;
- 删除 session 时一并删除。
- 接纳追加前、实际发送前、`response` 与 preview 按当前 `read` 检查已选 `skill:<id>`;未选中的不查。
- PUT 仍只查本次显式层。
- 发送时从快照把正文附到协议消息副本末尾,冻结 messages 与上下文估算不含正文。
- 显式 `recover()` 在 execute 放行后续行 blocked 检查点,并在写入前按已保存的 `skill:<id>` 再查一次 `read`。
- 验收 [skills.test.ts](test/skills.test.ts) 5 项(基准 python/tests/test_skills.py);
- 实现见 [session/skills.ts](src/session/skills.ts) 与 [core/model/skillText.ts](src/core/model/skillText.ts)。

未实现(F9 起)：
- 普通answer自动重试与许可池、可配置headroom/keepRecent（H 固定 0，保留尾部为 B/4）、`capabilities.steer` 声明（行为已有，`sessionView` 仍只声明 rewind）、跨进程registry、全卷扫描式恢复。
- endpoint `context-overflow` 后的一次自动压缩已与本地预算共用同一机会（[dispatch.ts](src/core/execution/dispatch.ts)、[compaction.ts](src/core/execution/compaction.ts)）。
- 中断摘要恢复续做已接上 `recover()`：已提交未完成的 summary 请求沿用原 request／compaction 记录与原期限，按下一次 attempt（至多两次）重发，已保存候选只复核后采用，替换请求带 `replaces` 因而不计新的逻辑模型调用；
- 触发门与恢复共读同一 `unfinished` 判定，同一准备位置不会开第二次摘要（[session/summaryResume.ts](src/session/summaryResume.ts)）。
- stdio MCP 工具注册与显式重连刷新已落地(见 F5 段);
- 不做 MCP server、自动重连、resources 或 prompts。
- 当前仍按 createSession/openSession 逐 ID 惰性冷加载；
- 授权动作词汇表(`create/submit/read/execute/cancel/rewind/delete/configure`)及tool/sources事实见F12段、会话管理面B段与close-contract-gaps C段。

### **S4 阻塞压缩**：

- interactive 主轮、workflow 调查与 loop 调查在派发 answer 前用同一 History 准备版本派生闭合 step；
- running turn 的早先工具轮不再等待整个 turn 结束。
- `core/execution/compaction.ts` 按严格 `P < W-O` 门限触发无工具摘要，使用原模型、owner 与期限，模型错误最多两个真实 attempt，结构无效不修复；
- start 三事实与采用两事实各同批持久。
- 滚动摘要正文为旧块加新增原文，引用仍来自完整物理选区；
- 公开历史、旧请求与原工具 callRef 保持。
- History 先授权原文，再投影一个采用块，采用前复查原准备版本的当前来源读取权。
- ask 冻结私有提交上界，冷开与滚动后仍还原旧来源。
- H=0、保留原文预算为B/4；
- 实现见[execution](src/core/execution/README.md)、[context](src/core/context/README.md)、[History](src/session/README.md)，阶段验收见[根矩阵](../docs/implementation-matrix.md)。

### **S3 cancel 分支控制**

- ([session/branchControl.ts](src/session/branchControl.ts),`test/branch-cancel.test.ts` 3 项):既有 `CancelOptions` 增加 `branchId?:string`。
- interactive/workflow 在当前 cancel 授权前捕获显式非空目标或 current,授权后与原最终 stop append 前复查,过时目标 `stale-branch`/409,同步回调切 B 不会改停 B。
- interactive 精确 turn 仍由主 input 绑定且 input 原 branch 须匹配目标,不匹配、child/调查和未知 turn 为 `nothing-to-cancel`/409;
- 已终结且匹配时只读原 receipt,冻结 A 和真实冷重开均可重试,不要求 A 仍 current、不追加、不影响 B。
- workflow 只选择目标 branch 自己的 input,空 B 为 nothing-to-cancel,终态只返本 branch 原 result。
- 停止、级联、queue 与有界收尾次序复用原实现;
- generation/loop 显式 branch 为 unsupported-capability,省略时保持 waitingStop/轮选择。
- 三项受控真实 API 测试含授权同步 rewind+submit B 竞态、冷回执、child 排除、workflow 自身分支取消及非分支 kind 默认行为。

### **S3 interruptAndSend 分支控制**

- (`test/branch-interrupt.test.ts` 3 项):`interruptAndSend(requestId, content, {turnId?, scope?, queue?, branchId?})` 对新 ID 在当前 cancel 授权前捕获显式 branch/current,授权后重查全 session requestId;
- 命中再以当前 read 授权返回原 Submission,不校验本次 options/content/turn/kind,不再停止当前 B。
- 新输入保持 validateInput→cancelChoices 次序并要求捕获目标仍 current;
- 默认只中断本 branch 开放主 turn,精确 turn 排除 child/错误 branch/未知目标。
- 已终结 exact turn 与 idle 都是带原 branch 的纯新接纳,不得沿用 cancel 冻结回执例外。
- 开放路径的 queued 输入持久原 branchId,与 stop/原 queue 后果同一次 append,候选组批后再次查同 ID,`commitStop` 在原 append 前复查 captured branch,成功后才登记新句柄与原收尾推进。
- 宿主/时钟同步重入不能凭没有 await 忽略。
- discard/preserve、停止优先级和 FIFO 保持;
- workflow fork 普通正文仍 invalid-input,generation/loop 默认行为保持且显式 branch unsupported。
- 三项真实 API/JSONL 测试覆盖上述主路径、冷重开旧 ID 当前 cancel/read 三态、授权同步 rewind+submit B 零额外写入,以及授权/时钟同步同 ID 重入;
- 每次等待上界 5s。

### **S3 普通输入分支接纳**

- ([session/branchAdmission.ts](src/session/branchAdmission.ts),`test/branch-admission.test.ts` 4 项):`Session.submit(requestId, content, {branchId?} = {})` 对全部 kind 优先找回全 session 的旧 requestId,在当前 `read` 成立时返回原 Submission,忽略本次 branch/content/kind 校验且不追加或派发。
- 新 interactive/workflow 输入省略目标时在同步接纳段捕获 current,显式目标须为非空字符串且等于 current;
- 坏值 `invalid-branch-id`,合法但非当前(含未知)为 `stale-branch`/409。
- 原提交前复查捕获值,initial/时间回调重入切换分支不会把输入改投新 current。
- 接纳持久 branchId,queued、同批晋升、终态与冷重开保留它,物理消息仍从全卷末尾追加。
- workflow 普通正文只允许初建 branch 一次 initial:root 第二输入 `input-limit`/409,rewind fork 普通正文 `invalid-input` 且不调用 initial。
- generation/loop 显式 branch 为 `unsupported-capability`,默认输入上限与调度保持;
- 新接纳不增加授权问询,执行授权仍由原驱动负责。
- 测试通过真实入口覆盖 A4→rewind A3→B、旧 ID 当前授权、排队/冷采用、同步重入和两种非分支 kind。
- 普通 interactive submit 与 delegation send/consume 现共用 [core/conversation/inbox.ts](src/core/conversation/inbox.ts) 的纯同步 staging/claim,最终提交和执行登记仍由原调用方负责;
- view 分支控制由独立项维护。

### **S3 workflow 显式续行**

- ([session/continuation.ts](src/session/continuation.ts),`test/workflow-continuation.test.ts` 6 项):`Session.continueWorkflow(requestId,{branchId})` 在已选中且尚无本 branch 输入的 rewind branch 上,从固定 baseHead 的 workflow checkpoint 建立新 Submission。
- 旧 ID 全 session 幂等优先且重查当前 read;
- 新接纳复用共享 next-turn deliver 与原 session append/adopt/register/driver,不 initial、不重新解析正文、不申请新的 workflow-start。
- state/saved/已采用 requests 与 investigations/revision 原样继承,原 conversationKey/turn/call/request 身份不改;
- 新 input 保存新 acceptedAt、branchId、`continuation:{requestId:source,head:base}`。
- 源 input 按原 Journal 物理首插序筛选 snapshot 键,checkpoint 新 UUID scope 只用于新调查/失败 key 重试。
- 接纳材料读取及已完成 investigate 每次缓存交付均以原 conversation 的固定 History 闭包重新授权;
- facts/完整 value 由 session 端口先核对本树或继承前缀归属,再解原 preparedRef 并授权原资源,兄弟 A4 先拒且零问询。
- 授权/时间回调返回后最终重查 ID/current/head/名额;
- 真实 Journal 拒写不发布 input/checkpoint/handle/head。
- 空 B 冷 recover 零派发,B 接纳后只恢复 B;
- scope/接纳时间保持,同 B/同 scoped key 的 answer attempts（含 pending/stop-unknown）与原 turn calls 跨调查重建继续累计两项已声明额度,不扣祖先或其他 key/ask/child/summary。
- 续行在自己的接纳时刻起算新 `deadlineAt`(channel 声明了 `timeoutMs` 时),不继承源输入期限;没有新增 transitions 配置。
- 此处 6 项为受控真实 SDK/Journal 验证,跨语言里程碑与独立三模型 review 由根 S3 任务记录。

### **S3 固定分支消息历史**

- ([session/history.ts](src/session/history.ts),`test/branch-history.test.ts` 6 项):公开 `Session.messages` 与实际新模型请求共同消费固定分支/head/until 的版本快照。
- History 从全日志 timeline 祖先取精确 seq 集合,交给无分支概念的 `Journal.snapshot`;
- 消息保留真实物理 index,因此 B 的视图可以稀疏,物理追加仍从全卷末尾开始。
- JSON/base64url 游标绑定 channel/session、读取种类、conversationId、branch/head/until 与下一物理位置,跨页/追加/切换/冷重开不滑动。
- 每次交付重查 session.read 与实际可见调用的原 prepared 资源(含失败调用与 artifact 参数),协调证据沿同快照展开实际 child 来源;
- 委派历史树过滤兄弟 child,继承 child 保持原身份/截点版本。
- 成功 artifact 回执还要求本路径原产出来源,不向模型或公开页交付兄弟材料。
- 全日志密集消息校验与原冻结 payload 保留。
- S4 的固定采用投影与原来源还原已接入模型准备，公开消息页仍返回原文；
- 实际执行与阶段验收见下方S4条目。
- `read_artifact` 执行前的分支归属核对现已在工具执行 owner 接入：先以固定路径实际声明调用认领原 producer，再分别复核读取操作和原 prepared 资源，兄弟引用在证据读取前拒绝；
- 见 [工具模块](src/core/tool/README.md)。
- 分支输入、continuation、控制与 safe-points 的当前实现见各 S3 段落。

### **S3 当前分支会话摘要**

- ([session/branchView.ts](src/session/branchView.ts),`test/branch-view.test.ts` 2 项):interactive/workflow 的 `Session.view()` 返回独立的 current `{branchId,head}` 副本(无 current 时 `branch:null`)及 `active`;
- 只按 current branch 自己接纳的 inputs 与绑定主 turns 派生 status/active。
- 读取使用 `visible(...).seqs` 精确选取祖先路径的 Journal 记录,保留记录物理首插顺序;
- 空 fork 为 `open`/inactive,祖先 A 的终态不成为 B 的结果。
- interactive status 优先 running/blocked turn、queued input、最新主 turn;
- workflow 的 accepted/blocked 都是 active,状态取首个 unfinished input 或最新 nondiscarded input。
- 该 view 只读,不恢复、驱动或追加记录,也不根据 `Submission.settling()` 推断 active;
- generation/loop 摘要形状不变,loop 自身的 `active` 保留。

### **F9-1 timeline 记录层**

- (`test/timeline-records.test.ts` 26 项,基准 `python/tests/test_timeline_records.py`):[src/records/timeline.ts](src/records/timeline.ts) 落 node/branch/point/current 四种记录形状与构造器(构造即守不变量:`parent.seq < seq`、`depth = parent.depth + 1`、
- 根 depth 1、`createdSeq` 正整数、frozen 分支拒绝 `withHead`)、
- `checkedTimeline(records)` 冷重放校验(形状字段集合、journal key 与记录 id 一致、跨记录关系——`head`/`baseHead`/`point.nodeId` 指向存在的 node、`baseHead` 在本分支路径上、`current` 指向未冻结分支且等于其 `head`,偏差 `corrupt-session` 503)与派生索引 `chain`(根在前祖先链)和 `visible`(返回 nodes 链 + **seq 集合** + 粗界 `baseSeq`/
- `untilSeq`)。
- **归属判据是祖先链各 node 的 seq 集合,不是连续窗口**:A1..A4 从 A3 分叉出 B 再产生 B4 时窗口 `[1,6]` 会把 A4 包进来,集合 `{1,2,3,6}` 不会(seq 5 为不产生 node 的 rewind 控制批),26 项里含该反例的显式断言。
- 无分支记录的 session 走线性默认(不过滤任何提交,不虚构 `main`)。
- 该批历史验收只覆盖记录层;
- 当前 safePoints/rewind 已由 F9-2 接线,消息固定读取由 S3 History 接线,continuation 见上述 S3 显式续行。

### **F9-2 分支查询与切换**

- (`test/timeline-commands.test.ts` 6 项,基准 `python/src/solaris_agent/session/branches.py` 与 `python/tests/test_timeline_commands.py`):[src/session/timeline.ts](src/session/timeline.ts) 交付同一 `session` 提交边界上的两个入口：`safePoints` 从固定 History snapshot 读取当时已提交的点；
- `rewind` 用 `openWork` 核对当前是否仍有未闭合工作。
- `Session.safePoints({branch?,cursor?,limit?})` 是**只读查询**——一次捕获分支/head/物理上界与记录版本，按路径根在前顺序分页（`{items,branch,untilCommit,cursor:string|null}`，默认 50、范围 1–200）；
- 不透明字符串游标固定 session/channel/种类/分支/head/until 与下一位置，续页、追加、切换与冷开不改变原快照。
- 后来的 busy/blocked/closing 不隐藏已提交的点；
- 耗尽位置返回空页与 null。
- 项**只有记录形状** `{pointId,nodeId,kind}`(HTTP 的 branchId/commitSeq/requestId 属适配批派生,不落持久字段);
- 日志零字节变化、不派发模型、`read` 授权一次。
- `Session.rewind({operationId,pointId,expectedHead})` 是**命令**——`expectedHead` 按 `{branchId,head}` **整对**比较(空新分支与截点共享 head,只比 head 会重复切换;不匹配 `stale-branch`/409),
- 忙时 `rewind-busy`/409 且不隐式取消,
- 随后在**一次持久提交**内写四件事:冻结原分支、
- 建新分支(起点=point 的 node、`createdSeq`=创建提交即回执的 `commitSeq`——可晚于所继承 head 的提交,rewind 自身不产生 node)、
- 更新 `current`、
- 写回执 `rewind:<operationId>`;
- 检查与 append 之间无 await,这一个同步块就是串行提交边界。
- `operationId` 是持久幂等键三态:首次 `created:true`、同参重放 `created:false` 且报**原提交**(不回退 head、不再切换)、不同参 `rewind-id-conflict`/409;
- 两个不同操作争同一 `expectedHead` 至多一个成功。
- rewind **只准备起点**:不接纳输入、不建 turn/message/request/attempt、不派发、不复活旧 input(用例逐条断言落盘前缀与协议调用数)。
- 按 kind 拒绝 generation/loop(`unsupported-capability`/400,判在授权之前,不发起任何授权问询);
- 独立的 `rewind` action 先按原位置授权,再从完整 checked timeline 的真实 branch 祖先链定位 point(优先 current 可达路径),固定目标 node/head 与捕获时物理上界。
- interactive 复用主 conversation 的 History 当前 read/原 prepared 工具资源闭包;
- workflow 只读该截点 checkpoint 原 investigation.conversationKey,空调查仍检查 session.read,不混入后续 A4 或兄弟来源。
- 同参旧 receipt 也须当前操作权和目标读取权成立,只返回原结果而不切 current;
- 同步 read 回调后重新 checked timeline/operationId,同 ID 内层抢先按同参 receipt/异参 conflict 收束,新操作在原一次控制 append 前重查完整 expectedHead/live openWork。
- `test/rewind-authority.test.ts` 三项真实 SDK 回归覆盖 70KB preparedRef 原参数/sources、new/replay 当前授权三态及零写入/零派发、workflow 原 save/冻结目标/空 start,以及 view/rewind/submit/close 同步回调竞争。
- 未知分支/pair 不匹配 `invalid-branch-id`、坏 head `invalid-head`、未知 point `rewind-point-not-found`/404、坏操作 id `invalid-request-id`、时间线或回执损坏 `corrupt-session`/503(不降级成空页)。
- **忙时七源**:未终结输入、排队输入、在途工具调用、在途模型 attempt、未收尾 child、未消费 inbox、活动 loop 轮次,再加"关闭已开始"(`Session.closing`,close 不是收尾);
- interactive 的 input 只存投递态,故 `included` 是否收尾看它启动的 turn(`blocked` 是检查点而非收尾,pending attempt 只在仍有活输入拥有它时计在途,否则已取消 session 会永久不可分叉)。
- [core/surface/views.ts](src/core/surface/views.ts) 的 `sessionView` 增 `capabilities:{rewind}`,按 kind 声明(interactive/workflow true、generation/loop false,与是否已有分支记录无关),`Action` 随之增加 `'rewind'`。
- **该阶段未覆盖**:读路径按 `visible.seqs` 过滤(F9-3a,现已由 S3 History 接线);
- continuation 经投递层带 branchId(F9-3b)、HTTP 派生字段、合并与跨 session 分支仍未做。
- **既有断言变更新增 1 处**:`test/interactive.test.ts` 的 `deepEqual(session.view())` 全字段比较补 `capabilities:{rewind:true}`——view 形状随 design-f9 六节有意扩展,其余 318 项断言零修改。
- 私有 outDir(`/tmp/ts-dist-f9ts3`)全量 **324 项通过**(318 基线 + 本项 6 项)。

### **F11-1 surface 投影纯函数**

- (`test/surface-projections.test.ts` 26 项,基准 `python/tests/test_surface_projections.py`):[src/core/surface](src/core/surface/README.md) 新增三份纯投影,全部同步、无 I/O、
- 不 import session/server、不授权、不写,
- 只读一份调用方固定的记录快照——`sessionActivity(records, commitSeq, runtime?)` 给出 `{sessionId, commitSeq, inputs, requests, partials}`(input 阶段含 interactive turn 派生、request 的 pending/running/unknown/completed/failed、
- 只交付仍绑定 pending attempt 的预览),
- `toolFacts(records, commitSeq, {scope, runtime, cursor, limit})` 给出 `{untilCommit, items, nextCursor?}` 有界页(公开状态词表、按写入形态发布 prepared、evidence 只给 `{callRef,field,bytes,sha256}` 引用、默认 50/上限 100、scope 按 requestId/conversationId/investigationRef 收窄),
- `usageView(records, commitSeq)` 给出 `{scope, snapshot, totals, byModel}`(逐 attempt 字段确认、observed 含临时值、缺失保留未知、cache 覆盖率、冲突 attempt 整次读 corrupt-session、溢出 usage-overflow 503)。
- 会话范围、工具事实分页与活动/用量投影的分页形状与 Python surface 同名;
- 两处记录层缺口由本层如实暴露而不猜测:冻结请求记录没有执行归属与 purpose(故 `usageView` 只聚合传入快照、`byPurpose` 不发布;该缺口已由 **E3-TS** 闭合,见下文),attempt 记录当时未持久化 `finalFields`(故该批记录下 `finalAttempts` 为 0、`total` 为 null;由下一段 A13 闭合)。
- `npm test` 220 项通过(194 既有 + 26 新增);
- `session/`、`core/context/`、`core/tool/`、`records/`、`storage/`、`definitions/`、`server/` 与既有 `views.ts` 未改动。

### **E3-TS 冻结请求携带执行归属**

- (`test/request-attribution.test.ts` 5 项,合同:根 [usage-statistics](../openspec/specs/usage-statistics/spec.md)「冻结请求携带执行归属」,基准 `python/src/solaris_agent/core/model/request.py` + `core/execution/generation.py` 的 `request_attribution`):F11-1 登记的第一个记录层缺口闭合——[src/core/model/request.ts](src/core/model/request.ts) 的 `FrozenRequest` 现在随请求冻结三个归属字段,
- 由同文件的 `requestAttribution(kind, purpose, submissionId, conversation?)` 计算。
- **两轴正交**:`origin` 是发起本次采样的执行类(`interactive-turn`/`investigation`/`generation`/`loop-round`,会话记录带 parent 的委派 child 为 `child-<kind>`),`purpose` 是采样角色(`answer`/`summary`/`ask`),`owner` 是所属业务输入 `{submissionId, turnId?, conversationKey?}`。
- 两轴不可合并:同一对话内的主回答与 `ask` 的 origin 相同而 purpose 不同。
- **各写入点实参**(排查:`rg -n buildRequest` 命中 6 处,加 1 处已完成采样历史):interactive 主轮(`core/execution/interactive/turn.ts`,`origin=interactive-turn`、`owner` 带 turn 与主对话 key `conversation`)、
- workflow 调查轮(`core/execution/workflow/round.ts`,带调查对话与 turn)、
- workflow 直接请求(`core/execution/workflow/request.ts`,只记输入——直接采样不在任何对话内)、
- generation(`session/generation.ts`,只记输入)、
- 委派 child 轮(`core/conversation/delegation/child.ts`,`child-<kind>`,owner 仍是被创建它的那个输入)、
- 委派 ask(`core/conversation/delegation/message.ts`,`purpose=ask`,归**发送方**对话与原输入,不归目标)。
- **E3 当时无摘要采样**。
- 现已由上文 S4 以 `purpose=summary` 采样，见 [execution/compaction.ts](src/core/execution/compaction.ts)。
- **读侧**([src/core/surface/usage.ts](src/core/surface/usage.ts)):`usageView` 的返回从 `{scope, snapshot, totals, byModel}` 扩为 `{scope, snapshot, totals, byModel, byOrigin, byPurpose}`,三个维度把**同一批** attempt 各自完整分区、按 key UTF-8 字节序升序、互不相加,各自求和等于 `totals`;
- model/origin/purpose 都取请求冻结的原值,request 缺这些字段即整次读 corrupt-session(无法归因的 attempt 落不进任何分区,不能悄悄少计)。
- 按 `owner` 解析输入/调查范围与 `activity.requests` 的 purpose/conversationId 未在 E3 本项做；
- 现由 [usageScope.ts](src/core/surface/usageScope.ts) 与 activity 读取冻结归属。
- 0.x 阶段按仓库版本规则声明破坏性更新(spec 无旧 journal 兼容要求),旧记录由测试夹具补齐字段,不加读取兼容层。
- **唯一改动的既有断言**是 `test/surface-projections.test.ts` 的字段对齐用例——它原本钉住"`byPurpose` 缺失",现改为钉住三个分组都在。
- `npx tsc --noEmit` 干净;
- `npm test` **335 项通过**(330 基线零其它断言修改 + 本项 5 项);
- 变异验证 5/5 杀死:去掉 `child-<kind>` 分支、`byPurpose` 恒空、ask 改记 `answer`、interactive owner 丢 `turnId`、调查 owner 丢 `conversationKey`,各使 1 条用例转红(另记一处等价变异:直接请求把 `port.channel.kind` 换成字面量 `'workflow'`,loop 轮下不等价故保留 `port.channel.kind`)。

### **A13 attempt 持久 finalFields**

- (`test/attempt-final-fields.test.ts` 11 项):F11-1 登记的第二个记录层缺口已闭合——[src/core/model/attempt.ts](src/core/model/attempt.ts) 的成功 attempt 记录现在同时持久 `usage`(本 attempt 的累计观测)与 `finalFields`(仅**协议事件**确认最终的字段)。
- `runAttempt` 消费流时把每个 usage 事件折叠为累计快照(按字段覆盖、省略字段保留观测,确认集合并集且同名只计一次,缺省 `finalFields` 的事件不清除既有确认),折叠结果随 result 事件返回;
- `succeededAttempt` 把二者与正文/终态写进同一记录、由调用方在同一批提交(空确认集合不写该键)。
- 确认不从 result 正文、`stop` 词表、字段齐全或 HTTP 成功推断(spec usage-statistics「逐字段最终确认」),七条成功路径(generation、interactive 主轮的两处收尾、workflow 调查轮、workflow 直接请求、委派 child、ask)都经同一 `succeededAttempt` 因此一并生效。
- 投影层未改:`usageView` 原本就按合同读 `finalFields`,现在 `finalAttempts`、`total`、`incompleteAttempts` 与 cache 覆盖率按已存事实生效;
- 越界确认(非数组、元素不在五字段集合、确认没有观测值的字段)在读取边界为 corrupt-session 503,故未新建第二个校验器。
- A13 交付时"失败/取消 attempt 保留已观测计量"仍未实现,由 A15 闭合。

### **A15 失败/取消/截断 attempt 保留已观测计量**

- (`test/attempt-failed-usage.test.ts` 18 项,基准 spec `usage-statistics`「原 attempt 是唯一统计事实」与「输出断流但输入已确认」):跑 90% 被取消的调用不再丢失计量。
- [src/core/model/attempt.ts](src/core/model/attempt.ts) 把折叠用的累加器从流内部提到派发层——`consume` 接收该累加器并就地折叠,`runAttempt` 在每条失败出口(期限、取消、provider 错误、stream 无 result)把当时的观测键在**结束本次派发的 terminal** 上(`WeakMap`,键帧刻拷贝,被弃流无法再扩充已提交记录);
- `failedAttempt(code, startedAt?, cause?)` 从该 terminal 取回观测。
- 失败终态本身不产生确认、也不清除协议事件已做的确认,故失败记录写 `usage`,`finalFields` 只在事件此前确认过字段时写,两者皆空则不写键——`stoppedUnknownAttempt` 同样透传入参记录的计量,取消收尾不抹掉已花费。
- **读取边界零改动也无需适配**:`usageView` 的 `checkedAttempt`/`finalOf`/`checkComponents` 本就不看 `status`,failed 记录带 `usage`/`finalFields` 正常读回(confirmed 分量仍受同批已确认总量约束),失败 attempt 按合同计入 `attempts`、其未确认字段计入 `incompleteAttempts`、已确认字段计入 `finalAttempts`,观测值进 `observed`。
- **调用点接线**(父级授权,8 处纯参数传递、不动控制流):interactive 主轮 2 处、workflow 调查轮 2 处、workflow 直接请求 1 处、委派 child 2 处、ask 1 处,每处把 catch 到的 error 作为 `cause` 传入。
- **已核实的剩余缺口**(均不经失败构造、由调用方以其它终态收尾,故暂不带计量,单列待各自任务):`session/` 的 `recordStopUnknown` 派生收尾(interactive 取消走此路)、workflow 直接请求与 generation 的取消/完成合同失败路径(两条以 `pending` 收尾,因它们从未落失败终态)。
- 私有 outDir 全量通过(基线零断言修改 + 本项 18 项);
- 变异验证 5/5 杀死:失败构造丢弃观测、忽略 cause、不键定观测、`stoppedUnknownAttempt` 不透传、result terminal 不键定,各使 1–14 条用例转红。

### **A8-TS2 baseUrl 取值集全文落地**

- (`test/provider-baseurl-contract.test.ts` 10 项,合同:根 [model-catalog](../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」,基准 A8-Python 的实现与实测):A8a 只落了 C0/空格守卫,
- 把 `baseUrl` 语法交给 WHATWG 解析器判断——而解析器**修复**而不是**拒绝**了合同列出的四类取值,
- 用编译后的校验器实测确认:`https://h/v1?`/
- `https://h/v1#` 被接受(空 query/fragment 解析后消失,声明的路径前缀随之丢失,请求打到 `/chat/completions`)、
- `http://@h/` 被接受(空 user 使 `url.username`/`url.password` 都是 `""`,解析面读作"没有 userinfo")、
- `http:/example` 被接受(缺 authority,WHATWG 把首个路径段提升为 host `example`)。
- [src/definitions/provider.ts](src/definitions/provider.ts) 的 `httpUrl` 因此改为**原始串判定优先**:C0/空格 → 反斜杠与 DEL、
- U+0080–U+009F、
- NBSP(解析器会读作路径分隔符或百分号编码进路径)→ 非法百分号转义(`%(?![0-9a-fA-F]{2})`)→ 任何位置出现 `?`/
- `#`(含空形态)→ scheme 后必须有非空 `//authority`(`RAW_AUTHORITY`,覆盖 `http:/example`、`http:h/v1`、`http:///example`)→ authority 内任何 `@` 即 userinfo(含空形态)→ 最后才解析,
- 只取 `protocol` 判 scheme 与端口/主机字面量能否解析(端口越界、非数字端口与 `https://:8443/v1` 仍在这里拒)。
- 同一轮删掉原 `!url.hostname` 守卫:对 http(s),WHATWG 对空 hostname 直接抛异常,该分支穷举不可达(15.5 万条 host 候选零命中,变异亦不可杀死,留着是一条永远不会执行的假防护)。
- 合法值原样保留(不重序列化、不小写化、不 punycode、不百分号编码),接受面不回退——8963 条语料对比修复前后:新增拒绝恰 142 条、**放宽 0 条**,原有 4838 条接受值判定不变。
- **协议层逃逸核对**(只读,未改 `llm/protocol.ts`):新增逃逸审计以 `llm/protocol.ts:145` 的原式 `new URL('chat/completions', baseUrl.replace(/\/?$/, '/'))` 跑 16458 条语料(含拉丁-1/扩展码位插入、各类后缀),9113 条被接受、组合零抛出,且接受值的 scheme/host/port/路径前缀与声明逐条一致——零新逃逸面。
- **已核实但不在本项范围**(归 A8 批,`llm/protocol.ts` 未改):① TS 与 Python 在点段与重复斜杠的**组合**上仍分叉(`https://h/v1/../../evil` 两侧都组合到 `/evil`,但 `https://h/%2e%2e/v1` TS 组合成 `/v1`、Python 保留 `/%2e%2e/v1`;`https://h/a//b` TS 保留 `/a//b`、Python 折成 `/a/b`),两者都仍指向声明的 authority,是否收进「合法值原样保留」需裁决;
- ② host 位置上的 `<`、`>`、`^`、`|` 与 U+00A8/U+00AF/U+00B4 等装饰符,WHATWG 主机解析拒绝而 `urlsplit` 接受(语料中 56 条,修复前后同数,非本项引入),三语言收敛归 A8 批。
- 私有 outDir 全量 **325 项通过**(315 基线零断言修改 + 本项 10 项),6 处原始串守卫 + scheme 判定 + 解析失败出口逐一变异,8/8 杀死。

### **A15-TS2 attempt 终态归属**

- (`test/attempt-terminal-order.test.ts` 4 项):登记时把"interactive 的 `accept` 先记 `succeededAttempt` 再跑完成合同"当作跨语言分歧,实测不成立——**不变量是:attempt 终态只表达这次调用的协议/结构有效性(由 `core/model` 的构造表达,"何时调哪个"是执行层的顺序责任),业务接受判断(完成合同、收到的工具调用能否派发)属 turn 层,不改写 attempt 终态**。
- 两语言实测同形(真实 session,记录取自 journal):`stop=length` → turn failed/`truncated-output` + attempt `succeeded`;
- `stop=tools` 无 toolCalls → turn failed/`unexpected-tool-call` + attempt `succeeded`;
- 无 result 事件或 result 形状违例 → attempt `failed`/`invalid-stream`(两侧都在 `run_attempt`/`runAttempt` 内拒);
- 唯一真实分叉是反方向——"模型给 toolCalls 但 channel 无工具面"TS 记 `failed`、Python 记 `succeeded`。
- 按共同规则收敛 TS 这一处([core/execution/interactive/turn.ts](src/core/execution/interactive/turn.ts) 的 `runTools` 无工具面分支改记 `succeededAttempt(result, startedAt)`,携 A15 观测),turn 仍按既有语义 failed/`unexpected-tool-call`;
- `accept`、`test/attempt-failed-usage.test.ts:461` 的截断用例(业务拒绝= succeeded attempt)与 Python 均保持原样,不改断言。
- 私有 outDir 全量 315 项通过(311 基线零断言修改 + 本项 4 项),变异验证 3/3 杀死:无工具面分支改回 `failedAttempt`、`accept` 改记 `failedAttempt`、`ModelError` 出口改记 `succeededAttempt`,各使 1–2 条用例转红。

### **A13-TS1 attempt 键合同**

- (`test/attempt-key-contract.test.ts` 10 项):journal 的 `records` 按 id 后写覆盖,重试若继续用 `attempt:<requestRef>` 会静默覆盖第一条 attempt(静默少计),故键合同为 `attempt:<requestRef>:<number>`;
- number 当前由 `pendingAttempt`/`succeededAttempt`/`failedAttempt` 硬编码 1;
- generation 的 blocked 续行经 dispatch 的 `attemptNumber` 写入下一序号,不改这三个构造器的缺省值。
- [src/records/attempt.ts](src/records/attempt.ts) 提供唯一构造点 `attemptKey`、切分 `parseAttemptKey`(最后一个 `:`,旧无后缀键的序数取记录)与 usage/activity 共用的混键裁决 `uniqueAttemptForms`(新键优先、旧 pending 被取代不计、两条终态分歧 corrupt-session)。
- interactive 主 conversation 的 `recordAttempt` 已改用 `attemptKey`,pending 与终态共享同一后缀键;
- [usage.ts](src/core/surface/usage.ts)/[activity.ts](src/core/surface/activity.ts) 按 `(requestRef, number)` 聚合,同一 request 的多条 attempt 各自可见,activity 的 request 状态取最高序数、pending 预览仍按 `(ref, number)` 绑定;
- 停止/恢复的 `attempt:` 前缀过滤不受后缀影响。
- **范围**:generation/workflow/delegation 的写方(`session.ts` 的 `recordAttempt`/`recordWorkflowAttempt`/`recordDelegationAttempt`)与 workflow `commitSample` 仍写旧键,等 F9-2 释放 session.ts 后由 **A13-TS2** 同批替换(必须先于重试循环);
- 当前同一 journal 可能混键,number 恒 1 时没有现存覆盖风险。
- 未改 `core/model/attempt.ts`、`records/` 既有函数体、`llm/`、`core/context/`、`core/tool/`、`session/session.ts`。
- 私有 outDir 全量 251 项通过(含本项 10 项)。

### **A13-TS2 attempt 写键全量统一**

- (`test/attempt-key-contract.test.ts` 新增 3 项,`test/delegation.test.ts` 补子对话键断言):A13-TS1 留下的四处旧键写点同批切换为 [records/attempt.ts](src/records/attempt.ts) 的 `attemptKey(requestRef, attempt.number)`——[session/session.ts](src/session/session.ts) 的 `recordAttempt`(generation)、
- `recordWorkflowAttempt`、
- `recordDelegationAttempt`,
- 与 [session/workflow.ts](src/session/workflow.ts) 的 `commitSample`(直连请求的 succeeded attempt 仍与它的 checkpoint 同一批次,不拆成两次提交)。
- 调用方签名不变,键由写点用 `(ref, attempt.number)` 构造;
- `recordAttempt` 的入参类型由 `unknown` 收窄为 `AttemptRecord`(唯一调用方 generation 本已传该类型),旧无后缀键自此只作读取兼容。
- 未改 `records/attempt.ts`、读侧与重试循环(number 仍恒 1)。
- 断言:generation 与 workflow 直连请求的 pending/终态落同一 `attempt:<ref>:1` 且与记录 `number` 一致,workflow 采样与其 checkpoint 同批,委派子对话的 attempt 无旧键形态,重开 session 后 attempt 可读且同 ID 重放不新增键。
- 私有 outDir 全量 327 项通过(324 基线零断言修改 + 本项 3 项)。

### **F8 loop**

- (`test/loop.test.ts` 23 项,基准 `python/tests/test_loop.py` 14 场景 + 9 项补充):`defineLoopChannel({name, version, intervalMs, execute, initial, advance, readOutput?, delegation?, limits?})` 声明固定间隔 loop——`execute` 与 workflow 同形同校验(共享 `readExecute`),
- `initial(content)` 由服务**每轮**调用一次,
- 经与 workflow 相同的 `parseInitial` 把固定输入解析为该轮 state(不可持久化的值在首轮 `submit` 前拒绝且零写入;
- 后续轮仍只把调度标为 blocked),`advance`/`readOutput`/`delegation` 同 workflow,`limits` 接受 `timeoutMs`(本轮接纳起算的期限)、`maxModelCalls`/`maxToolCalls`(单轮各调查的预算)及 S6 宿主 `maxConcurrentTools`,其他键一律 `invalid-limits`;
- `intervalMs` 必须是正安全整数(`invalid-channel`)。
- **创建** session 只保存锁定配置(无调度记录、无检查点)。
- **首轮**由首次外部 `submit` 同批提交「本轮 input(`source:"external"`、`scheduledAt`、`round:1`)+ `workflow` 首检查点(携带 `round` 与可信 `schedule`)+ 调度记录 `{anchorAt, intervalMs, nextAt, active, rounds, first}`」并立即执行;
- 保留前缀 `loop-` 的外部请求被拒(`invalid-request-id`),第二个外部 ID 为 `input-limit`,同 ID 幂等返回原 Submission。
- **后续轮**由服务在每个时间点生成为独立 workflow 输入(`requestId="loop-"+时点毫秒`):重跑 `initial`、检查点从空开始、调查 conversation 记录带轮序 scope(`conversation:investigation:r<n>:<key>`)——同名 stable key 不命中前一轮结果,旧历史不进入模型请求;
- `nextAfter` 严格晚于给定瞬时、`later` 只让 `nextAt` 前移,迟到唤醒只取最近已到点(`passedPoint`)、空闲恢复跳过全部已到点。
- 进程内定时器**派生自已提交的调度记录**(运行/停止/阻塞都不装,等待才按 `nextAt` 装一张),重启后 `recover()` 先续行被打断的原轮,否则依调度与当前时间重算重装;
- 重复 `recover()` 幂等。
- 轮终态与调度推进**同批提交**:完成/失败/取消 → `settled(now())`(清 `active`,下一时点严格晚于收尾瞬时——10:00 起、1h、11:20 收尾 → 12:00),blocked → 保留检查点并记原因、不装定时器。
- 单轮失败、到期、`model-limit`/`tool-limit` 只结束本轮,调度回落 waiting 等下一时点,不就地重试;
- 轮内 `initial` 失败或 execute 授权不明发生在接纳前,直接把调度标为 `blocked`(`invalid-input`/`authorization-unavailable`)而不在回调里重试。
- `cancel()` 同批写停止决定、本轮 cancelled 终态、调查/未回执调用收束与调度修订:`scope=session` 写 `stopped` 并撤销定时器,`current-turn` 写该轮 `settled` 并保留定时器;
- 等待中的 loop 只写停止(`current-turn` 在等待中按 nothing-to-cancel 拒绝)。
- `view()` 增加 `loop` 段 `{status(running|waiting|stopped|blocked), active, rounds, anchorAt, intervalMs, nextAt, stoppedAt?, blocked?}`(不含轮内正文),轮次结果仍经 `Submission.wait()`;
- `npm test` 的 23 项覆盖上述全部场景(含恰好落在时点收尾、阻塞后取消、委派 child、单轮额度与期限)。
- 与 Python 的两处偏离见 [core/execution/loop/README.md](src/core/execution/loop/README.md#已知偏离相对-python-f8):停止时本批未提交的 call 记录不落 `failed/cancelled`(单批原子提交语义),恢复不续等被打断轮内的调查等待。

### **F10-1 压缩纯规则层**

- (`test/compaction-rules.test.ts` 32 项,基准 `python/tests/test_compaction_rules.py`):[src/core/context/compaction.ts](src/core/context/compaction.ts) 只交付规则的一半——**什么区间可闭合、摘要请求长什么样、采用前校验什么**;
- 触发、采用与读路径替换已由上文 S4 接线；
- 本段其余文字只记录 F10-1 当时交付的纯规则。
- records 是持久事实、context 是模型投影、surface 是用户投影,因此本层只返回描述性 span 与既有消息身份,不写记录、不删原消息、不改提交前驱(spec timeline-branches)。
- `inputBudget(W, O, H)` = `B = W-O-H`(W/O 正整数、H 非负、B>0,否则 `invalid-limits`),`fits(P, B)` 要求严格 `P < B`。
- `closedRange(conversationId, {messages, closedRequests, keepRecent, fixedEnd?, previous?})` 从私有前缀之后扫(缺省 `fixedEnd` 1),
- 只覆盖 `closedRequests` 列出 request 的已终结 turn(排队/运行/阻塞 turn 打断扫描),
- 切点只落在无未配对调用的 assistant/tool 消息上,
- 保留尾部按 `buildInteractiveMessages` 投影 + 既有 `estimateInputTokens` 估值必须 ≥ `keepRecent`,
- 取最长合法选区,
- 滚动压缩以 `previous` 原起点只延后终点,
- 无合法切点返回 `null`;
- 非法声明 `invalid-limits`/`invalid-change`,回执无声明 `corrupt-session` 503。
- `summaryReferences`(会话 id/`message:<conversation>:<index>`/requestId/callRef/provider call id,排序稳定)与 `summaryInput`(资产 `core/prompts/compaction/summary.md` + 只含被替换范围的 `{references, messages}` 请求体)冻结摘要请求;
- `checkSummary` 返回结构化拒绝(`not-stopped`/`tool-calls`/`structure`/`empty-section`/`unknown-reference`)而不是抛错,按 §8.5 不进入模型修复循环。
- `newCompaction`/`adopted`/`checkedCompactions` 定义 `{source, summary, historyId, fromMessage, toMessage, from, to, previous?, historyRef?, replacement?}` 记录、一次性采用与重放校验(滚动记录须同 historyId、同起点、终点严格更晚,偏差 `corrupt-session`)。
- **当时未做**触发、模型调用、采用提交与读路径替换；
- 现由 [execution/compaction.ts](src/core/execution/compaction.ts) 同批提交，替换块见 [context/compaction.ts](src/core/context/compaction.ts) 的 `replacementBlock`。
- 中断摘要的续做由 [session/summaryResume.ts](src/session/summaryResume.ts) 承担，见上文 S4。
- 本项当时未改 `session/`、`core/surface/`、`core/tool/`、`records/` 既有函数体、`llm/` 未改动。
- 私有 outDir 全量 **311 项通过**(279 既有断言零修改 + 本项 32 项),另以 7 处变异(去掉终结 turn 判定、去掉配对切点约束、`fits` 改 `<=`、跳过 heading 顺序、允许未知记录键、跳过终点严格更晚、去掉一次性采用)逐一验证新增用例确实会失败。

### **A10-TS1 workflow 事实读取的归属范围=同 submission 委派树**

- (`test/ts-fact-delegation-tree.test.ts` 3 项,合同:根 [tool-conversations](../openspec/specs/tool-conversations/spec.md)「工具事实读取的归属范围」):原 `ownTurn` 只认本输入提交的调查 turn(`record.investigations[*].conversationKey` 的 `turnId`),
- 而委派 child 的 call 记录点名的是 **child 自己的 turnId/requestId**(`createChild` 用 `caller.requestId` 建 child 记录,驱动循环让 `chainOf`/`childChain` 持 child 的 turnId),
- 因此父 workflow 句柄读 child 用配置工具产出的事实被判 `invalid-workflow-call`——Python(`_owned_call` 比 call 与 turn 记录的 requestId)与 Rust(`Session::turn` 链)本就判可读,TS 是缺口方。
- 现在 `context.ts` 的 `ownTurn` 分两路:`ownInvestigationTurn`(原有判据不变)+ `childTurn`&`delegatedFromHere`(按已提交记录找 `turnId` 命中且 `key` 以 `conversation:child:` 开头的 child 记录,再沿 `parent.conversationKey` 上溯:每一跳都要求 `requestId` 等于本输入,键不是 child 前缀时必须命中本输入检查点里的某条 `conversationKey`,成环/链断即拒)。
- **顺序与错误码不变**:归属核对仍先于授权问询(跨 submission 的 child 与互指成环的记录都零 read 问询),`read` 授权仍带 `tool:{name, arguments:prepared}` + 声明 sources(按 session 全部可派发工具面解析,child 的 target 配置工具因此带出 `artifact:report`),`false`→`forbidden` 403、不明→`authorization-unavailable` 503、不可寻址→`invalid-workflow-call` 409。
- 同一树内的第 1、2 代 child 都通过(判据按链根说话而不是按代数)。
- `test/ts-fact-ownership.test.ts`(TS-2/TS-5 的既有三条)与全量既有断言零修改。
- 私有 outDir 全量 **328 项通过**(325 基线零断言修改 + 本项 3 项);
- 变异验证 5/5 杀死:`ownTurn` 退回只认调查 turn、任何 child turn 即算归属、去掉逐跳 `requestId` 核对、任何链根都算本树、成环时按成立返回,各使 1–2 条用例转红。
- **未做**:`records/`、`session/`、`core/surface/`、`core/tool/` 未改动;
- F11-2 surface facts 复用同一判据、A10-2(Rust `read_artifact` sources)与 A10-3(Python `sources_for` targets)属 sources 面,不在本项。

### **TS-DC 模型派发链收敛(纯重构,零行为变化)**:

- 原先 interactive 主轮、workflow 调查轮、委派 child 轮、generation 输入四处各自的「派发前登记 `pending` attempt → `runAttempt` → 成功/失败/取消终态」收敛为 [src/core/execution/dispatch.ts](src/core/execution/dispatch.ts) 的 `dispatchAttempt`(可选 `check` 授权 → 凭证 → 派发前期限复查 → `pending` 登记 → 一次 `runAttempt` → succeeded attempt 与结果;
- 失败按 `AttemptAborted`/期限/`ModelError`/`ServiceError`/未分类分类后落盘)。
- 真实差异保留为显式声明而非抹平:各调用方自冻结请求(消息、归属、工具 schema),并经 `FailurePolicy` 声明终态回调(`fail`/`cancel`)、失败是否仍算 attempt 事实(`recordsUnsent`)、失败记录是否携带 cause(观测,`keepsCause`)、期限是否压过错误(`deadlineFirst`)、未分类错误是落 `internal-error` 还是上抛(`settlesUnknown`)。
- [workflow/request.ts](src/core/execution/workflow/request.ts) 的直接采样不并入:它不上写输入终态而是重抛 `ServiceError`,且成功 attempt 由调用方与稳定 key 缓存同批提交(`commitSample`)。
- `npx tsc --noEmit` 通过;
- `npm test` **335 项通过,与重构前基线 335/335/0 完全一致**。

### **D1 工具派发标记按 `replay` 分档**

- (`test/ts-plain-batch-crash.test.ts` 4 项,合同:[05-conversations](../docs/design/runtime/05-conversations.md) §5.5 三态 + 根裁决 [design-async-boundaries](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-async-boundaries.md) §5.2 裁决 3;
- `replay` 字段首次接线):普通工具批的提交粒度按声明分档。
- `replay:'unsafe'`(缺省)的调用在各自 dispatch(授权通过、停止复检之后)前逐调用把一条 `running` 派发标记(`call:<callRef>`,带已 parse 的 `prepared` 快照)同批携带声明与本批此前调用已产生的记录/回执经 `flush` 落盘——硬崩溃重开即"已派发、结果未确认":`running` 记录保持历史可配合(不判 corrupt),恢复把未配对标记收束为 failed/`result-unknown` 并补配对收尾回执,不谎报 not-executed;
- `replay:'safe'` 在进入 `execute` 之前不落事实；
- 一旦进入，与 unsafe 同形落 `running`（prepared 与 sources），尚未轮到的兄弟为 `dispatchStarted:false`，硬崩溃后恢复收束为 failed/`result-unknown`，不自动重跑。
- 与 E2-TS 的 `declareRunning`(声明提交里为可能挂起的批次全体落标记,prepared 为 null)是并列形态:本任务的 `markDispatch` 在串行调用进入 `execute` 时标记 safe 与 unsafe,已带 parsed snapshot 的行不重写。
- 恢复接线只挂在重开族——interactive `recover()` 与 workflow/loop `recoverWorkflow`(含 saved-stop 收尾经 `finishInput(recover=true)`)——无委派的普通会话由其此前 no-op 的恢复路径补上同规则的收束;
- 委派会话的既有收束族(`stageOpenClosures`)不变,其扫描共享为 [receipts.ts](src/core/conversation/delegation/receipts.ts) 的 `closeUnreceipted`。
- 活动停止(取消/失败收尾)不收束 plain 调用:在途批在停止之后仍自行先落已派发调用的 failed/`result-unknown` 事实,中断批按 §5.5 的提交序裁决收尾,workflow/loop 的取消批形状与其记录断言保持原样。
- 既有断言同步 7 个测试文件——全部是"普通批不落 running / 行级枚举"旧不变量的固化点——逐一改为按 record id 读最新值,终态语义零改动;
- `ts-mixed-batch-crash` 第 3 项按裁决改为钉住"safe 普通批"的原子性(fixture 的 `crash` 工具显式声明 `replay:'safe'`)。
- `npx tsc --noEmit` 干净;
- `npm test` **339 项通过**(335 基线 + 本项 4 项)。

### **S1 turn 级取消参数 + 停稳等待**

- (`test/s1.test.ts` 6 项,基准 `python/tests/test_s1.py`,合同:根 [interactive-channel](../openspec/specs/interactive-channel/spec.md)「停止与未纳入输入」与 [session-service](../openspec/specs/session-service/spec.md)「停稳判定与等待入口」):两条入口增强,都不是新停止语义。
- **①`cancel(turnId?)`**:[src/session/session.ts](src/session/session.ts) 只做目标分流——interactive 交给 `InteractiveSession.cancel(turnId)`,其他 kind 没有 turn,传 turnId 先过同一次 cancel 授权检查再 `nothing-to-cancel` 409。
- [src/session/interactive.ts](src/session/interactive.ts) 拆出三个小函数:`openTurn`(活动槽,原 session 范围行为逐字不变,无活动 turn 仍 409)、`turnTarget`(按**输入记录绑定的 turnId** 解析,即读侧用的主 conversation 归属判据)、`stop`(原停止批原样搬入:turn 终态 + 排队丢弃 + 委派收尾一次 commit,再协作取消并按期限+宽限有界 join)。
- 已终结目标走 `closedView` 只读返回 `turnView` 原终态(重试不写日志、不波及之后的 turn);
- 未知 turnId 与非主对话 turn 同为 `nothing-to-cancel` 409 且零写入。
- TS 无"多个开放 turn"分支:单槽 `active` 决定同时至多一个开放 turn,点名开放 turn 即活动 turn。
- **②`whenIdle()`**:[src/session/idle.ts](src/session/idle.ts)(新文件,形态对齐 Python `session/idle.py`)以 [session/timeline.ts](src/session/timeline.ts) 的 `openWork` + [records/timeline.ts](src/records/timeline.ts) 的 `hasOpenWork` 判停稳,归零立即返回;
- 否则取 `Submission.settling()`(新增最小公开面:驱动任务已 attach 且未结算)的句柄,按各输入 `stopWaitMs` 有界 `join` 后**重数**;
- 第二出口是"重数仍非零但没有活动驱动任务"(blocked 检查点、已开始的关闭、本地收尾已保存的孤儿 pending attempt)即返回——等待 blocked 复活是 `recover()` 的职责。
- `Session.whenIdle()` 是薄转发并把 `requestId → stopWaitMs(deadlineOf(requestId))` 作为 `bound` 传入,idle 模块不回读 session 私有面。
- **未改**停止批内部逻辑、错误码、Python/Rust;
- whenIdle 无持久事实。
- 断言:①点名 turn 的取消与 session 范围取消写同一批(turn 终态+r2 丢弃同批、停止批点名 r1、模型只派发 1 次);
- ②已终结 turn 重试返回原 completed 且行数不变、后续 turn 仍 completed;
- ③未知 uuid 与 delegation 现成 child turn id 均 409、零新增行、主 turn 仍 running,之后 session 取消仍成立;
- ④空闲与已收尾会话都立即返回且日志零新增;
- ⑤在途 turn 未结算前不返回,`cancel()` 收尾后返回且迟到结果没改写停止决定;
- ⑥blocked 检查点仍有 openWork 但无任务,`whenIdle` 在 1s 界内返回。
- 私有 outDir 全量 **351 项通过**(345 基线零断言修改 + 本项 6 项)。

### **S2-a-TS 取消的两个正交参数 + 保留队列**

- (`test/s2.test.ts` 6 项,基准 `python/tests/test_s2.py`,合同:根 [session-service](../openspec/specs/session-service/spec.md)「取消的组合语义分解为三个独立参数」与 [interactive-channel](../openspec/specs/interactive-channel/spec.md)「停止与未纳入输入」):停止批被**参数化**而不是被替换。
- [src/session/session.ts](src/session/session.ts) 新增纯函数 `cancelChoices(kind, options)` 与 `CancelScope`/`QueueChoice`/`CancelOptions`:`scope` 只对 loop 有差别(`session` 含未来触发、`current-turn` 只结束本轮),故缺省按 kind——loop 为 `session`(保持它唯一的 session 范围取消语义),其余为 `current-turn`;
- `queue` 一律缺省 `discard`;
- 两个参数都是公开枚举,未知取值走既有 `invalid-input` 400,不新增错误码。
- `Session.cancel(turnId?, options)` 解析一次后分流:interactive 只取 `queue`,`cancelSingle(scope)` 决定 loop 调度修订是 `stopChanges()` 还是本轮 `terminalChanges(stopped)`(`settled` 修订:清 active、下一时点前移、定时器保留),等待中的 loop + `current-turn` 与 interactive 无开放 turn 同为 `nothing-to-cancel` 409。
- **S2-c 并入**:TS 的 interactive 停止批**补写 `stop` 记录**(`{status:'cancelled', requestId, requestedAt}`,`queue` 仅 `preserve` 时写入),它此前只写 cancelled turn 终态——不补就无法持久化 `queue`。
- `StopRecord` 因此加可选 `queue`,`adoptedStop` 让它随记录原样重放;
- `Session.stopPreservesQueue(requestId)` 成为该选择的唯一读取入口——决定必须**点名该输入**才生效(缺字段或指向他输入即 `discard`,旧记录零迁移)。
- [src/session/interactive.ts](src/session/interactive.ts):`stop(turn, queue)` 的停止批=停止决定 + cancelled turn 终态 + (`discard` 时)队列丢弃 + 委派收尾一次 commit,批次落盘后 `adoptStop`,再协作取消并按期限+宽限有界 join;
- **最后才 `resumeQueue()` 推进队首**,顺序载重——`recordStopUnknown` 只判最后一条 attempt 记录,先推进会让晋升 head 的 attempt 把被停那条挤掉、旧 attempt 永留 pending(`discard` 时队列已空,推进为无操作)。
- 恢复侧两处:`recover()` 的 `result-unknown` 收尾按已保存决定的 `queue` 决定是否丢弃(无决定引起的失败仍按缺省丢弃),收尾后无分支地推进;
- 没有恢复中的 turn 时也只做推进——崩溃在停止批之后、推进之前即由此收尾,**没有任何一条路径把保留的输入留在无人推进的状态**。
- `discardQueued` 只由这三条路径调用,结论:①`stop`(按 `queue` 参数)②`recover`(按已保存决定)③`settle`(纯业务失败,恒按缺省)。
- **未做**:`interrupt_and_send`(S2-b-TS,`discardQueued` 的 `keep`/`pending` 形参随它引入,本项无同批接纳可排除,故不加无用形参)、Rust、`queue` 对 loop/workflow/generation 无排队输入故不写进它们的停止决定、其它校验。
- 断言:①`preserve` 写进停止决定且 `input:r2` 不进停止批,迟到结果不改写 cancelled、被停 attempt 为 `pending→stop-unknown`、全程零 `discarded`;
- ②不提交任何输入,停止返回后队首自行跑完(两次模型调用),被写为 stop-unknown 的是被停那条(`['pending','stop-unknown']`),晋升 head 只登记 `['pending','succeeded']`;
- ③四种崩溃前缀(决定提交时 turn 仍 running / 停止批已带 cancelled turn / 决定指向他输入 / 队列已过期)分别验证按持久选择**保留并推进**、按持久选择**收尾后推进**、指向他输入时**仍按缺省丢弃**、以及推进处的过期队首**丢弃并释放 waiter**;
- ④`current-turn` 取消本轮后调度仍 `waiting`、定时器仍在、到点照常接纳下一轮,再次 `current-turn` → 409;
- ⑤`session` 取消后 `stopped`+`stoppedAt`、定时器全撤、跨点零新轮;
- ⑥显式 `discard` 与缺省同形(停止记录不带 `queue` 字段)且不推进队列。
- 私有 outDir 全量 **357 项通过**(351 基线零断言修改 + 本项 6 项);
- 变异 9/9 杀死:preserve 仍无条件丢弃(测试 1、2 红)、去掉停止后的推进(测试 1、2 红)、`recover` 不读 `queue`(测试 3 红)、`stopPreservesQueue` 丢掉"点名本输入"守卫(测试 3 红)、`resumeQueue` 对只含丢弃的批次不发布 waiter(测试 3 红)、loop 缺省 `scope` 颠倒(既有 loop 3 项红)、放弃 `scope` 恒写 `stopChanges`(测试 4 红)、`discard` 也写 `queue` 字段(测试 6 红;
- 其"类型层"版本编译即失败,`StopRecord.queue` 的 `'preserve'` 字面量就是编码约束),另记一处顺序变异:把推进移到有界 join 之前,被停 attempt 的 `stop-unknown` 不再写下(测试 1、2 红),证实顺序约束可观察。

### **S2-b-TS 事务化打断并发送**

- (`test/s2.test.ts` 新增 4 项,基准 `python/tests/test_s2.py` 的 `InterruptAndSendTests`,合同:根 [session-service](../openspec/specs/session-service/spec.md)「事务化打断并发送」):`Session.interruptAndSend(requestId, content, {turnId?, scope?, queue?, branchId?})` 把「新输入的 queued 接纳」与「停止决定」组装进**同一批再 `journal.append` 一次**,
- 原子性直接来自 Journal 每批整行落盘/整行失败,
- 故"已停但新指令未进入"在日志里不可表达,
- 本入口没有回滚逻辑。
- 为此把停止批拆成 [src/session/interactive.ts](src/session/interactive.ts) 的三段——`stageStop`(只组装:停止决定 + cancelled turn 终态 + `queue=discard` 时按 `keep`/`pending` 丢弃 + 委派收尾)、
- `commitStop`(一次 append + 采纳决定 + 释放 turn 槽 + 唤醒委派 + 发布)、
- `settleStop`(协作取消 → 有界 join → `recordStopUnknown` → **最后** `resumeQueue`)——`cancel` 复用同三段且行为零变化(既有 357 项为证)。
- 丢弃级联新增 `keep`/`pending` 形参:本批新接纳的输入此刻还不在投影里,`keep` 是"不得丢弃"的那条、`pending` 让它成为候选——单去 `pending` 是等价变异(如实记录),去 `keep` 会让同批出现 `input:x` 的两次写入并被 Journal 的重复 id 守卫以 `invalid-change` 拒绝。
- `requestId` 兼作全 session 幂等键:当前 cancel 授权后重查,命中再查当前 read 并返回原 `Submission`,不产生批次也不再停第二个 turn。
- S3 已补充分支绑定:新 ID 在 cancel 授权前捕获 branch,无 `turnId` 只取该 branch 开放主 turn,点名 turn 须由该 branch 主输入绑定,未知/错误 branch/child 仍 `nothing-to-cancel`;
- 无开放目标或精确 turn 已终结时显式传原 branch 给 `submit` 纯新接纳,不写无目标 stop且不套用 cancel 冻结回执例外。
- 候选组批后重查同 ID/read并由 commitStop 末尾复查 current,同步回调重入不靠没有 await 排除。
- **未做**:`maxQueuedInputs`/`queue-full` 在 TS 尚不存在(`defineInteractiveChannel` 只接受 `timeoutMs`/`maxToolCalls`,`InteractiveSession.submit` 也没有队列容量),故"preserve 时按留下的队列判容量"没有对应实现;
- 补它需要新增公开 limit 与错误码(超出本项范围,登记见 tasks 的 L 系列),测试 2 因此改用"非法 `queue` 取值"与"`cancel` 被拒绝"两种拒绝覆盖零写入。
- 断言:①停止批恰一个且同批含 `input:x`(queued)、`input:r2`(discarded)、旧 turn cancelled、`stop.requestId=r1`,`input:x` 全程零 discarded,最终 completed;
- ②`invalid-input`(空正文/未知枚举)与 `forbidden`(宿主拒绝 cancel)都零新增批次、旧 turn 仍 running、无 stop 记录;
- ③重放同 id 返回原句柄、零批次、stop 仍一条、后来那个 turn 仍 running,授权撤回后同一键被拒且零写入;
- ④无在途 turn 时不写 stop,接纳批即首开批(同批开 turn + input included + user 消息)并正常完成。
- 私有 outDir 全量 **361 项通过**(357 基线零断言修改 + 本项 4 项);
- 变异 9 项:8 红 + 1 等价(上述 `pending`),其中"拆成两次提交"只被测试 1 的单批断言杀死,"去掉推进"使新增 1/3 与既有 S2-a 2 项共 4 项红,"推进移到 join 之前"由既有 S2-a 2 项杀死。

**已核实的跨语言形态差异**(未改):TS 子项没有独立 `turn:` 记录,故"child turn 不属于取消目标"在 TS 由"没有输入记录绑定它"直接成立,而非像 Python 那样还要排除 `_turns` 表里的 child turn。

F4 的已知偏离:
- 回答失败后的下一轮仍不投影停止说明；
- 取消且工具回执已配齐的上一 turn，会在冻结 payload（不落库）插入「停止说明」（[context/messages.ts](src/core/context/messages.ts) 的 `adjacentStopNote`）；
- 主 conversation 的前缀与公开历史只有一份物理位置,公开 cursor 现在固定分支/head/物理上界,页内 index 仍为原物理下标(见 S3 固定分支消息历史)。

F6 的已知偏离(相对共同合同全量语义):
- 工具批次提交粒度按 `replay` 分档(D1,F5 同段)——被打断的调查里 unsafe 派发的 running 记录由此前的"不留部分 call 记录(批落盘前无事实)"改为"由恢复收束为 failed/`result-unknown` 后重建调查"(Python 保留 `running→failed` 两段);
- 恢复不续等调查上已接纳的委派等待,调查连同其委派子树整体收尾后重建重跑(Python 保留原调查位置续等);
- workflow channel 可声明 `timeoutMs`,从该输入接纳起算并在派发与阶段提交前复查;未声明时没有期限,运行到 `finish` 或宿主停止为止;
- 宿主 `progress` 返回值已在 initial/save 同批保存（[session/workflow.ts](src/session/workflow.ts)、[session/loop.ts](src/session/loop.ts)）并进入 InputView.details，没有单独的总阶段数字段；
- 观察面（activity、工具事实页、usage、`Session.watch` 的 progress）已接线,显式分支续行与安全点调查继承已由 S3 实现;
- `ctx` 无并发调用约束的显式声明。
- 详见 [core/execution/workflow/README.md](src/core/execution/workflow/README.md)。

F5 的已知偏离(相对共同合同全量语义,按 [design-f5](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f5-tools.md) 最小形状落地):工具批次提交粒度按 `replay` 分档(D1 见上)——`safe` 批单批原子、`unsafe` 调用派发前逐调用落 running 并由恢复收束 failed/`result-unknown`,「证据已保存、回执未提交」的重启续处理仍以 result-unknown 收尾(不重放、不补投影);
- 工具执行期间不检查期限,期限在下一次模型派发前生效;
- 授权回调的 `tool.arguments` 是模型原始字符串(授权先于 parse)。

F7 的已知偏离(相对共同合同全量语义):
- 系统工具在模型可见列表里排在用户工具之后(`…, end, read_artifact, conversation_*`),Python 把委派工具排在 `read_artifact`/`end` 之前(集合相同、顺序不同);
- 主 conversation 的 `conversationId` 固定为 `"main"`(Python 用生成的 UUID);
- 子项不额外提交 `turn:<childTurn>` 记录,其 turn id 与终态都写在同一条子项记录上;
- workflow 恢复不续等调查上已接纳的委派等待——被打断的调查连同其子树整体收尾后重建重跑,Python 保留原调查位置续等;
- 委派等待没有独立的并发许可面(`maxModelCalls`/`maxConcurrentTools` 随重试与预算落地),"单许可不互锁"由结构而非配额保证;
- `ask` 的用量仍按发送方 attempt 落盘；
- 按 owner 的聚合已由 `usageView`/`usageScope` 读取。
- 详见 [core/conversation/delegation/README.md](src/core/conversation/delegation/README.md)。


提示词资产([src/core/prompts](src/core/prompts/README.md),`foundation/` 两份围栏与 `compaction/summary.md` 摘要指令)不是 TS 模块:`build` 在 `tsc` 之后把它们复制到 `dist/src/core/prompts`,运行时经 `fs.readFileSync` 读取。
- `package.json` 的 `files` 只列入 `dist/src`(含这份副本);
- tarball 另外带上 npm 固定包含的 `package.json` 与 `README.md`。
- `src`、`test`、`examples`、`openspec` 以及 `dist/test`、`dist/examples` 不进入包。
- 本地 `npm test` 与 `node dist/examples/http-server.js` 仍用工作区构建产物。

重建前的旧实现(含旧 docs 与 OpenSpec)整体存档于仓库根 `archive/typescript_old/`,只作只读参考,不属于本包,也不随包分发;`src/llm/protocol.ts` 是唯一按原样搬入的旧实现(仅改 import 路径,wire 解析未重构)。
