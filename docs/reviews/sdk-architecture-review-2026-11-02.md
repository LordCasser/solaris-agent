# SDK 职责边界与复杂度审查

2026-11-02。基线为 `cd49e18199f5ac950addbd37648f0f79485a1f94` 加当前工作区。范围是 Solaris 的 Python、TypeScript、Rust SDK，以及 SuperAgent 中实际消费 SDK 的 bridge/workflow。三位 Sol 子代理分别审查三种语言，主代理复核共同合同、下游依赖和关键反例。本轮只增加本记录，没有修改 SDK 实现。

**当前实现需要收缩职责和统一事实来源。** 问题集中在同一个输入、绑定、工具定义和执行结果被不同模块反复解释；模块通过整个可变运行时互相调用；存储、执行与公开读取没有形成清楚的依赖边界。已有实现并非每一部分都错，但这些边界已经出现可复现的行为偏差。

本轮没有覆盖或改写工作区原有的 [SDK 简化审查](/Users/lordcasser/workspace/projects/solaris-agent/docs/reviews/sdk-simplicity-2026-11-02.md)。该报告中的 rebind、委派来源、资源清理等问题在当前源码仍存在；下面区分本轮新增动态证据、独立源码复核和设计判断，不把旧测试结果当成本轮验收。

## SDK 真正需要承担的工作

四类 channel 的差别成立：generation 处理一次生成与业务校验；interactive 连续接纳用户输入；workflow 由宿主程序推进检查点；loop 在持久节拍上反复启动 workflow。它们应共享模型调用、工具调用、持久接纳和读取机制，不必统一成一个带大量模式开关的 channel。

一次工作的主线应能直接追踪：

1. 宿主通过具体 `define_*_channel` 声明模型、指令、工具上限、业务回调和有限配置选项。
2. server 管理进程资源、工具实现与 session 的装配和关闭。
3. session 接纳输入，固定原绑定、配置选择、身份和期限，完成持久提交后返回回执。
4. runtime 从这份输入快照推进 conversation、模型和工具。I/O 在事务外，接纳结果在唯一提交边界内复查资格。
5. 公开读取从指定记录快照投影结果，检查当前读取权；HTTP 负责认证与连接，不重新解释执行规则。

当前路径的主要断点是：第 4 步可能使用与第 3 步不一致的前缀或工具闭包；第 5 步反复解析归属，并迫使下游读取内部日志补字段。

session、submission、conversation、turn、model request、tool call 各自对应不同的不变量，不能仅因概念多而合并。也没有证据要求新增通用 Task、Agent、Run、Plugin、Manager 或多后端存储实体。

## 需要优先关闭的行为偏差

### R1 协议适配器改写原事实，核心校验失效

[TS protocol.ts:178](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/protocol.ts:178)、[Python protocol.py:274](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/protocol.py:274)、[Rust protocol.rs:404](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/protocol.rs:404) 都在看到工具片段后，将 provider 明确的普通 `stop` 改写成 `tools`。core 原有的“普通停止却夹带工具调用”校验因此看不到原始矛盾。

[共同合同:192](/Users/lordcasser/workspace/projects/solaris-agent/openspec/specs/workflow-channel/spec.md:192)明确要求拒绝这种结果，并且不派发工具。本轮 TS 本地 SSE 探针确认 adapter 输出 `tools`；Python 进一步通过真实 HTTP 协议与公开 workflow API 验证：模型返回 `finish_reason=stop` 加 `lookup`，无害测试工具仍执行了一次，然后输入因模型调用额度收尾失败。[TS 测试:191](/Users/lordcasser/workspace/projects/solaris-agent/typescript/test/protocol.test.ts:191)反而将改写固化为正确结果。

这是 P1 执行语义问题，不是授权绕过。最小修正是在 adapter 保留原停止决定，交给现有 core 拒绝，或直接在 adapter 拒绝矛盾。删除这次推断比增加更多校验层简单。验收必须走实际 wire 入口，并断言工具执行次数为零。

错误 body 也有同类的边界混淆：[TS:108](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/protocol.ts:108)、[Python:164](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/protocol.py:164)、[Rust:299](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/protocol.rs:299)仅取一次读取结果解析错误 JSON。Python 的 `read(n)` 同样可能在 body 未结束时返回已有字节。TS/Python 本轮本地 HTTP 反例中，同一个 400 JSON 完整到达时识别为 `context-overflow`，分两段到达时变为 `invalid-request`。这改变了原有压缩路径，列 P2。按已有 8192 字节上限累计至 body 完成或超界后再解析即可，无需增加重试。

### R2 声明快照与执行闭包不是同一个定义

TS 新增动态反例位于 [mcp.ts:70](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/mcp.ts:70)及 [bind:85](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/mcp.ts:85)：公开工具保存复制并冻结的 `mcp` 定义，但 bind 继续读取调用方原始 `config.mcp.credentialRef`、`config.resolveCredential`，后面还读取原始 `config.mcp.tool`。定义完成后把 ref 从 `old` 改为 `new`，探针得到 `advertised=old, resolved=[new]`。这只确认连接前的凭证解析分叉，不声称远端工具调用成功，列 P2。

Python [tools.py:33](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/tools.py:33) 与 Rust [config.rs:655](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/config.rs:655) 是相反方向：validator 绑定构造时 schema，公开可变 `spec` 可以变成另一份 schema。旧报告已有动态反例，本轮独立核对源码。`frozen dataclass` 或冻结外层对象都不能保证闭包与嵌套数据一致。

应当由构造入口拥有一个有效定义，执行函数捕获它的固定值，validator 只是该定义的派生物。TS bind 捕获构造时的 mcp 和 resolver；Rust spec 使用私有字段及只读访问；Python 明确有效定义的快照边界。更改定义就重新构造，不建立脏标记、版本同步器或每次调用重编译机制。

### R3 输入归属与有效配置被多次独立推断

这是最应优先统一的内部规则。TS 已有 [initForConversation/initForCall:412](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:412) 和 [requestInput:132](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/session-records.ts:132)，但 [sourcesReadable:1358](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1358)又单独寻找 `input:`。workflow 的局部输入使用 `input`，导致 read 来源检查回退默认配置，而实际 child payload 可以包含该输入选中的 skill。旧报告的 P1 反例仍由当前源码支持，本轮未重跑该授权探针。

三语言 rebind 也混用了原始历史坐标与新输入配置：[TS modelHistory:1623](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1623)、[Python 请求前缀:2435](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:2435)、[Rust model_history:7842](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:7842)。只有可选 configuration 存在才替换前缀、从当前绑定的 knowledge 数量反推原物理截取范围、直接从初始 init 构造后续 payload，都是这一边界不清的不同表现。旧报告已动态确认旧材料进入新请求，并在 TS 公开 messages 复现参考正文意外公开；本轮为独立源码复核。

最小收敛单位是一组纯函数：在指定 records/head 中找到 request/call/conversation 的原 input，再沿该 input 解析 binding、配置和来源。新 payload 的前缀来自新输入有效配置，原物理历史的截取坐标来自持久原历史；旧请求和旧消息保持不变。执行、委派材料读取、response/context、tool facts 都复用归属规则，但当前授权仍须在实际边界重新检查。不要缓存许可，也不要增加来源白名单掩盖错误。

### R4 慢 session 经全局锁阻塞其他 session

Python [core.py:290](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:290)在 server 级 `_storage_gate` 内等待单个 Journal 的线程冷加载；[首次创建:375](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:375)也在该锁内等待 repair/commit。每 key 已有 lifecycle lock，session 已有 storage lock，但耗时 I/O 仍扩大成全局串行范围。

本轮受控探针阻塞 A 的 Journal 构造，再通过公开 API 创建不同 ID 的 B。B 的等待链为 `create_session → _load → Lock.__aenter__ → acquire`；释放 A 后 B 才完成。证据确认的是锁范围，不是凭空假设的线上超时，列 P1 可用性问题。SuperAgent 旧实跑记录中的大日志预热阻塞新会话与此机制一致。

全局锁应只保护目录身份、装载登记、删除和关闭的协调；慢加载和首次写盘由原 key 的生命周期所有者负责。发布时重新核对同一登记、原对象身份和关闭状态。不能只把 await 移到锁外，还要验证同 ID 创建/删除/重建、recover 原对象快照及 close 竞争。现有锁和 task 已足够，不需新增调度器。

### R5 取消后谁负责清理没有贯穿整个 invocation

Python [MCP bind:95](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/mcp.py:95)逐步进入资源，却只捕获 `Exception`；初始化取消可越过 `AsyncExitStack.aclose()`。Rust [execute_tool:6987](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:6987)把 bind、execute、close 放在整个 timeout future 内，超时或 abort 丢弃 future 时，显式 close 没有机会执行。旧报告两项已有受控反例，本轮核对源码；不据此断言远端客户端 Drop 一定泄漏。

TS [工具执行:1705](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1705)及 [MCP dispose:115](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/mcp.ts:115)也存在外层 bounded/race 先返回、清理仍可能在进行的边界，需要独立验证，当前只列待验证的资源所有权债。

Python [resume:1759](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1759)则让首个等待者在 finally 清空共享恢复 task 的登记，task 本身经 shield 继续执行，却失去用于资格判断的身份。资源和共享任务都应由完成它们的所有者清理，等待者只负责等待。应复用现有 invocation/task，分别修复，不能加一套通用生命周期框架。

## 复杂度为什么持续增长

### A1 分文件没有限制模块能接触的状态

Python `_Stored` 同时持有执行资格、记录、任务、timer、恢复、观察器、工具和附件方法；[activity](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/activity.py:175)、[facts](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/facts.py:75)、[delegation](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/delegation.py:42)仍接收整个 stored。Rust [delegation.rs:1](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/delegation.rs:1)通过 `use super::*` 为 Stored 添加方法，仍可接触整个 Runtime。TS 的 StoredSession 同时执行、授权、拼写集和投影 activity。

因此，移动一个方法并不改变其依赖。先将纯投影改为接收固定 records、必要配置和运行任务摘要；将纯写集计算改为返回 changes；执行函数仅取得本次调用所需的能力。提交、epoch/停止资格和原子发布继续属于一个 session 所有者。待参数收窄后再移文件，文件名自然会跟随职责。

### A2 Journal 与业务记录解释相互渗透

Python [Journal:121](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/journal.py:121)通过 validator 的模块名、函数名决定是否装配 response codec。实际 runtime [装配点:306](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:306)已经显式传 codec，这段猜测可以被明确装配替代。函数改名不应改变持久格式解释。

TS [Journal imports/apply:1](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/journal.ts:1)知道 timeline safe point、workflow rewind、usage、history 与 response codec；core 又增加另一层业务提交包装。session 的候选状态、业务索引和公开位置应在一个清楚的准备/发布边界派生，Journal 保有原子追加、编码、回放、写入故障与发布机制。仍使用同一 JSONL 提交，不增加 storage backend 接口或业务事件总线。

### A3 校验遍历可以有两套，原子规则不应复制

Python [全量:731](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:731)与 [记录校验:997](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:997)、TS [全量/增量:199](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/session-records.ts:199)重复描述绑定、请求、调用与历史规则。热写集优化有实际需求，但不要求维护两份主体不变量。应提取相同的纯记录/关系判定，全量遍历与受影响遍历分别调用，并保留独立物化 oracle。

Rust 新发现提供了具体压力点：[Attempt::validate_previous:181](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/attempt.rs:181)没有固定旧 Result outcome，也没有固定旧 Error 的 code/retryable/retryAt；[记录验证:1453](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:1453)仅检查 attempt 自身与 key，没有检查所属 request 存在，[usage:231](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/usage.rs:231)才要求这一关系。这是源码确认的内部校验缺口。本轮没有编译该反例，也没有证明普通公开 API 会生成这些非法迁移，因此列 P2 记录完整性债，不能写成已证实的用户数据损坏。

先统一终态和归属的原子规则，再验证合法 usage 补报、热提交和逐批冷重放。不能为了共享规则取消逐批验证，也不能在本轮顺手重做所有记录类型。

### A4 读取授权与构造 DTO 耦合，产生重复扫描

Python [Session.activity:3474](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:3474)先构造 snapshot 和全部 tool events，普通 activity 读取却丢弃 tool events。[tool_events:235](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/activity.py:235)仍扫描调用、计算原参数 SHA-256 并创建 DTO。watch 需要它，普通 snapshot 不需要，直接分开调用即可。

Python [access:1305](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1305)对每个 call 再调用 [inputs:1264](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1264)扫描全部记录；activity/facts 又重复推断同一 submission 归属。Rust [messages:5056](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:5056)已有分页索引，仍遍历全部消息，并为同一输入重复克隆和授权。TS [HTTP:95](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:95)对 SSE 事件调用完整 `session.activity()` 后丢弃结果，只为了重新检查读取权。

在一次固定快照中复用已有索引，或构造一次 `submissionId → input` 局部映射，按独立授权依赖去重；把必要的 read 检查与无用 DTO 构造分开。保持每次当前授权，不能缓存跨请求许可，也不建立第二份持久投影账本。这里是控制流确定的冗余，没有生产吞吐基准，不宣称某个优化倍率。

### A5 冷重放成本仍会随前缀反复增加

[Python decode:68](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/journal.py:68)每批调用完整 `_validate`，热路径的 CandidateValidation 没有改变冷路径。本轮使用现有测量脚本同类的合成最小 fixture，每批新增一条消息和一条历史前缀 request：

| 增长批数 | 最终记录数 | 完整校验调用数 | 每次校验的记录总数累计 | 本机一次耗时 |
|---:|---:|---:|---:|---:|
| 32 | 66 | 34 | 1,188 | 0.0135s |
| 64 | 130 | 66 | 4,420 | 0.0711s |
| 128 | 258 | 130 | 17,028 | 0.4591s |
| 256 | 514 | 258 | 66,820 | 3.2389s |

累计记录规模已呈平方增长；每个 request 内部还会读取历史，因此不把总耗时简单宣称为严格 O(n²)。这是合成 CPU 探针，不能换算为真实会话 SLA。它与 R4 的全局锁叠加，才形成独立会话间的影响。

优化属于独立存储工作：复用可靠的不可变前缀与记录规则，评估逐批可验证的增量重建，最终状态完整校验仍保留。必须证明不能被后续批次“修好”的非法中间提交仍被拒绝；不能简单删除逐批校验或只验证最终状态。

### A6 公共读取缺少原身份，复杂度被推给下游

SuperAgent [bridge.py:568](/Users/lordcasser/workspace/projects/SuperAgent-master/fastscan/agent/assembly/bridge.py:568)从 `session._stored.records`、内部 order/entries 读取 requestId、responseRef 与排序；[详情读取:700](/Users/lordcasser/workspace/projects/SuperAgent-master/fastscan/agent/assembly/bridge.py:700)再次读当前 records 给已授权 facts 补元数据。SDK [activity:175](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/activity.py:175)和 tool facts 已有部分身份，但不能完整支持该消费者的关联需求。应用拿公开快照后再读取当前记录，还可能混入另一提交边界的事实。

workflow [pentest.py:618](/Users/lordcasser/workspace/projects/SuperAgent-master/fastscan/agent/workflows/pentest.py:618)也从 `ctx._stored` 取 sessionId/conversation 身份。先区分可由现有公开数据替换的用法，再在已有 context、activity、tool facts 上补确有消费者需要的身份字段与明确顺序坐标。不要直接公开 Journal、内部 order 数据结构或任意记录查询器。

`WorkflowContext.investigate()` 只表达 working/completed，而下游在失败处读私有 terminal code，这属于接口表达的审查项。本轮核对发现根调查异常通常直接停止父 input，未证明父 input 仍 live 时会再次返回失败调查为 working，不能据此宣称 SDK 已确认发生工作流死循环。

### A7 配置和依赖边界还可以直接收缩

TS [conversationConfig:70](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/channel.ts:70)伪造 generation channel 来验证普通 conversation 配置；共同字段应由普通校验函数承载，各 channel 直接使用。外部仍在具体 channel 定义中填配置，不新增共用 request_config 产品概念。

Rust [safe_integer:145](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/config.rs:145)接受整数形式的浮点 JSON，执行 [n:47](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:47)却只读 `as_u64()` 并默认零。旧报告已证明 `maxAttempts=2.0` 接纳后变成零次调用。应该在入口确定实际数值表示，执行读取确定类型；不加 `safe_n` 包装和全仓递归净化。

Rust [snapshot:655](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:655)冻结全部 registered tools，[compatible:732](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:732)逐项比较，未使用工具变化也影响无工具 generation。三语言还比较完整 provider 目录。依赖边界应限于 channel 实际可达的工具与模型及连接配置，不能把全局目录当作每个 session 的执行依赖。真实已用依赖变化仍需阻塞，不扩展为自动兼容框架。

skills 快照的同步目录扫描和文件读取应移到既有 async/blocking 边界，返回后复核创建/rebind 资格；TS/Python/Rust 当前都有这条同步 I/O 路径。Rust 协议每次创建 reqwest Client 也应在单独改动中评估连接池所有权。都不需要预建缓存、文件监听器或连接管理框架。

### A8 相同传输生命周期被复制，已经漂移

TS [activity SSE:93](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:93)与 [input SSE:145](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:145)分别实现认证刷新、read、心跳、写出和关闭。前者心跳的 `writing.then` 不回写串行链，后者通过共同 write 串行；旧报告已有并发认证探针，本轮独立源码核对。

共享一个内部 SSE writer 管理传输生命周期即可，两个 watch 的数据范围和授权范围继续各自明确。Python 也有相似的两个循环，可在测试保护下共用生命周期；不能为了 DRY 把不同资源的来源授权并成一个宽泛检查，也不需要通用事件总线。

## 模块覆盖

下表覆盖直接源码模块；Rust `internal_tests/` 子目录和各语言测试按相关失败路径抽查，未声称逐行证明所有组合。直接源码共 Python 19、TS 22、Rust 18 个模块；Rust core 含内联测试，不能用行数比较语言质量。

| 职责 | Python | TypeScript | Rust | 主要判断 |
|---|---|---|---|---|
| 公开入口、声明与选择 | `__init__`, `config`, `tools` | `index`, `types`, `channel`, `configuration`, `tools` | `lib`, `config`, `session_configuration` | 保留四类入口；单一有效定义；收拢纯配置规则，文件扫描独立为 I/O |
| 执行与委派 | `core`, `delegation` | `core`, `loop` | `core`, `delegation` | 多种变化原因集中；先收窄能力和状态访问，再拆执行模块 |
| 持久化、版本与校验 | `journal`, `timeline`, `candidate_validation`, `response_storage`, `artifacts`, `storage_lock` | `journal`, `record-tree`, `record-validation`, `session-records`, `response-codec`, `artifacts`, `volume-lock` | `journal`, `timeline`, `native_codec`, `attempt`, `artifacts`, `volume` | 保留单提交者、不可变快照、正文消重与卷锁；统一原子规则和显式 codec 装配 |
| 上下文与读取投影 | `history`, `activity`, `facts`, `usage` | `history`, `compaction`, `usage`；activity/facts 仍在 core | `history`, `usage`；activity/facts 仍在 core | 历史坐标与有效前缀分开；固定快照；归属解析复用，避免重复扫描 |
| 外部协议与服务 | `protocol`, `http`, `mcp`, `errors` | `protocol`, `http`, `mcp`, `main`, `util` | `protocol`, `http`, `mcp`, `error` | 保留原 wire 事实；连接有确定所有者；SSE 传输共用；MCP 继续可选安装 |

## 如何按原则整改

| 原则 | 当前具体问题 | 整改约束 |
|---|---|---|
| KISS | 一个问题必须追过 core、Journal、codec、validator、投影才能解释 | 让原输入、有效配置、写集和读取各有明确入口；先删除重解释和无用计算 |
| DRY | 重复的是归属、规则和生命周期，已产生不同答案 | 统一规则，保留不同遍历、时间范围和权限检查，不追求相似代码全都合并 |
| YAGNI | 为拆模块再造 Manager/Plugin/Task 会扩大当前问题 | 现有记录、函数、任务、锁足够；可选 MCP 边界已经成立 |
| SRP | core 有进程、session、执行、存储、读取等多种变化原因 | 按所有权和变化原因分离；Session 保留为公共句柄 |
| OCP | 新规则需要同时修改多处解释器 | 先集中规则；有限 channel/tool kind 分支可保留，不为“开放扩展”加注册框架 |
| LSP | 当前没有证据说明继承替换是主要矛盾 | 校验协议和工具返回的实际行为合同，不凭原则名称强造继承体系 |
| ISP | activity/facts/delegation 接触整个可变 Stored/Runtime | 参数只传当前快照和必要调用能力，不先建一套宽泛 Host 接口 |
| DIP | Journal 通过函数名和业务模块解释存储 | 从已有装配点明确提供业务准备、校验和编码，Journal 管原子追加及发布 |

不应删除的复杂度包括：持久停止与 epoch 分别约束重启和迟到回调；原 turn 额度与输入共享额度约束不同范围；原历史与冻结请求保留不同时间坐标；不可重放工具结果未知时不能假装失败后重试；当前授权、委派等待环、正文消重、不可变索引和 OS 卷锁都有现行合同依据。

推荐按以下边界逐批处理，每批可独立 review：

1. **先修原事实偏差。** R1 的停止与错误 body 各成一批；R3 的绑定/输入来源错误按对应共同合同覆盖三语言；R2 的定义闭包分叉独立修复。每批先加入实际入口反例。
2. **再修生命周期所有权。** Python resume、Python MCP、Rust 工具释放分别闭合；TS 工具清理先做反例验证。保留原期限与 unknown 语义。
3. **收窄 I/O 和读取工作。** R4 的 gate 与 A5 的冷重放分开；删除 activity 的无用计算、复用快照归属解析、去掉仅为授权而重建 DTO。无需等待全仓重构。
4. **收拢规则后移动代码。** 提取记录归属、共享原子校验、纯上下文与公开投影，再分别整理模型/工具执行和编排。一个 session 提交所有者保持不变；移动文件与行为修复分开提交。
5. **按真实消费补公共字段。** 在既有 context/activity/facts 上解决身份关联和快照一致性，然后让 SuperAgent 移除对应私有依赖。不要让 SDK 公开应用规划树或内部日志查询语言。

generation 原始候选的交付还存在[共同合同冲突](/Users/lordcasser/workspace/projects/solaris-agent/docs/reviews/configuration-boundaries-2026-10-31.md)：一处禁止业务校验前交付正文，另一处要求 session delta/response。应先确定产品边界再改三语言，不能用“简化”擅自选择其中一条；本轮没有修改该行为。

## 本轮验证

- Python：全套 `488 passed in 28.45s`；子代理另跑 activity/workflow/async storage/candidate validation 定向 55 项通过。
- TypeScript：全套 `387/387`，包含构建。协议与 MCP 配置探针使用当前构建结果。
- Rust：本轮完成源码和相关测试断言审查，没有运行 cargo test、编译新探针或 MCP feature；未产生 Rust target。
- 真实本地 HTTP 验证了 Python 完整 workflow 工具派发反例，以及 TS/Python 错误 body 分段；没有调用真实供应商模型、远端 MCP 或真实凭证，也没有重新执行三语言分发包消费。
- Atlas 用于局部导航，其持久索引出现旧行号，最终引用以当前源文件校准。没有运行全仓索引。

本机复核入口：

- [Python 协议与 workflow 探针](/tmp/solaris-architecture-protocol-20261102.py)，在 python 目录运行 `PYTHONPATH=src .venv/bin/python /tmp/solaris-architecture-protocol-20261102.py`。
- [Python 跨 session gate 探针](/tmp/solaris-architecture-load-gate-20261102.py)及 [冷重放计数](/tmp/solaris-architecture-cold-replay-20261102.py)，使用同一运行方式。
- [TS 协议探针](/tmp/solaris-ts-protocol-repro-20261102.mjs)与 [MCP 快照探针](/tmp/solaris-ts-mcp-config-repro-20261102.mjs)，使用 `node <脚本路径>`。
- [Python 测试日志](/tmp/solaris-architecture-py-tests-20261102.log)与 [TS 测试日志](/tmp/solaris-architecture-ts-tests-20261102.log)。

临时脚本与日志属于本机审查证据，不是 SDK 公开 API 或正式交付测试。后续修复应把所需反例纳入对应测试与 change，不把本审查记录改写成整改已经完成。
