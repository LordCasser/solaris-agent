# SDK 实现与接口简化审查

审查日期：2026-11-02。基线 `cd49e18199f5ac950addbd37648f0f79485a1f94` 加当前工作区。三位 Sol 子代理分别检查 TypeScript、Python、Rust，主代理复核共同合同、跨语言问题和架构建议。已有 presentation、docs/README.md、activity.py 等未提交改动均保留。本次只新增审查记录，没有修改 SDK 实现。

当前复杂度主要来自**同一事实在不同路径被重新解释、生命周期所有权分散，以及运行状态、存储规则、公开投影共处一个核心模块**。这些问题已经产生授权遗漏、rebind 前缀错位、资源清理遗漏和协议行为分叉。只把 core 移进文件夹，无法解决这些问题。

优先收拢输入归属与绑定解析、工具定义和资源所有权，再按这些边界拆模块。保留持久接纳、停止优先级、当前授权、冻结请求、工具配对、不可变历史和显式恢复。下面的行为缺陷、架构债和合同冲突分别处理，不合成一次全仓重写。

## 审查依据与验证

共同依据为根 OpenSpec、根架构和既有审查记录；各语言以自己的 native-runtime spec、architecture、配置、历史、存储与开发文档解释实现。读过全部三语言源码模块的结构与入口，对发现涉及的调用和失败路径深入核对。不是逐行形式证明，也不宣称已覆盖所有组合。

| 实现 | 当前 core 行数 | 本轮运行证据 |
|---|---:|---|
| TypeScript | 2329 | `cd typescript && npm test`：387/387；另有公开 SDK 与本地 HTTP 探针 |
| Python | 3946 | `cd python && .venv/bin/python -m pytest -q tests`：488 passed；另有取消、rebind、存储探针 |
| Rust | 9298 | 仓库外公开 API 探针复现 7 项；未运行全套 cargo test 或 MCP feature |

行数仅帮助定位职责集中，不能跨语言比较质量。TypeScript 大量逻辑压在长行，Rust 还含内联测试，不能用行数直接判定谁更简单。现有测试全通过与新增反例成立同时存在，说明需要补组合边界，而不是单纯增加测试数量。

本轮使用 Atlas 做局部结构导航；现有索引出现旧符号和旧行号，最终证据均按当前源文件校准。没有运行全仓 index。没有真实 provider、远端 MCP、IAM、断电联调，也没有重新执行三语言共同 runner 或实际分发产物验收。Rust 探针为源码 path 依赖，不能登记为 crate 分发消费通过；本次专属临时 target 已清理，仓库 rust/target 未产生。

## 已确认的行为问题

### F01 P1 三语言 rebind 混用输入绑定与原始历史前缀

相关代码：

- [TS modelHistory](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1623)、[TS messages](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:2204)。
- [Python 请求前缀](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:2435)、[Python 历史投影](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/history.py:160)。
- [Rust model_history](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:7842)。

复现方式：旧 interactive 定义包含 OLD 指令和一条私有 knowledge，完成一轮后关闭；用 NEW 指令、空 knowledge 和新 implementation hash 重开，显式 rebind，再提交新输入。三语言实际模型 payload 都仍可包含旧指令或旧知识。

TypeScript/Python 只有声明可选 `configuration` 才替换模型前缀；普通 interactive 的 rebind 没有进入该路径。有 configuration 时，替换长度又取新 knowledge 数量，无法表示原物理前缀长度。Rust 的执行配置按新绑定选择模型和工具，但 model_history 直接从原 `init.config` 生成前缀。

Python 进一步验证：authorize 明确拒绝携 `private-old` 的 execute；实际新请求仍带 OLD PRIVATE MATERIAL，而 execute 检查从未包含 `private-old`。这是发送内容与授权来源集合失配。Rust 已动态确认旧正文进入 payload，但没有额外复现 IAM 绕过。

TypeScript 还存在公开读取问题：`messages()` 按当前 knowledge 数量决定起点，1→0 后原固定参考正文出现在公开 messages，且没有正常 turnId/position。此探针授权全部允许，证据是内部材料意外公开，不额外宣称绕过授权回调。知识增加还可能漏掉真实用户历史；这些增量变体尚需分别验收。Python/Rust 公开消息使用 position 过滤，本轮未复现同样的公开泄漏。

根因是“原历史坐标”和“本输入有效配置”没有明确分工。[rebind 合同](/Users/lordcasser/workspace/projects/solaris-agent/openspec/specs/session-service/spec.md:264)要求新输入采用新绑定、旧历史和请求不变。整改应复用原输入绑定解析，为每个新请求生成有效前缀；物理截取范围从原持久历史取得，不能从当前配置反推。公开消息按持久公开身份投影。不要重写旧消息、补来源白名单或新增 rebind 模式。

验收覆盖：有无 configuration、knowledge 0↔1 和多条、旧来源撤权、实际 provider payload、旧冻结请求、ask、压缩、旧 head/cursor、rewind、冷重开。测试必须检查实际发出的内容，不能只断言 compatible 和 completed。

### F02 P1 TypeScript workflow 委派漏查输入选中的 skill

[sourcesReadable](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1358)只从 `input:` 分组寻找 ownerInput；workflow/loop 的局部记录使用单 key `input`。未找到输入后，它按宿主默认配置计算 read sources，实际 child prompt 却使用该输入冻结的选择。

公开 API 差分复现：选择 `skill:restricted`，只拒绝 `action=read`、模型 `p/child` 且 sources 含该 skill 的检查。workflow 的 child read checks 为 `[[]]`，实际 child payload 含 RESTRICTED_SKILL_BODY，流程完成；相同 interactive 装配正确携 skill 检查，child 没有派发。loop 使用同一解析形态，源码受影响，本轮未独立跑 loop。

这是重复归属解析造成的真实错误。[session-records 的 requestInput](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/session-records.ts:132)和 core 的其他归属方法已经认识两种输入布局。应让 conversation/request/call 都经同一组纯函数找到原输入，再解析绑定、配置与来源；create/send/ask/消费复用该结果。保留当前授权和提交资格复查，不缓存旧许可。

验收必须分别覆盖 workflow/loop/interactive 的材料 read 拒绝；不能用 execute 拒绝替代接收方 read 拒绝。

### F03 P2 Python 与 Rust 的工具 schema 和 validator 可以分叉

[Python define_tool](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/tools.py:33)编译 schema A，公开 `Tool.spec` 又保存一份可变 dict；[server 装配](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:151)复制 spec，却保留原 parser closure。[Rust Tool](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/config.rs:655)同样公开可变 spec，内部缓存 validator。

两语言均动态确认：A 要求字段 a，构造后将公开 spec.parameters 改为 B、要求 b。对模型声明 B，实际 parser 仍接受 A、拒绝 B。Python frozen dataclass 只冻结顶层赋值，不能保证嵌套 spec 与 closure 一致；Rust 的可变字段是正常公开 API。

工具定义应由一个所有者保存有效 schema，validator 只作它的派生缓存。Rust 用私有字段和只读 accessor；Python 明确有效定义的快照边界，避免复制被改写的 spec 时继续配旧 parser。更换 schema 就重新构造定义。不要新增脏标记、双版本同步或每次 dispatch 重编译。

原参数与业务 parse 后参数各校验一次有不同目的，应保留。验收区分装配前一致性与装配后外部修改隔离。

### F04 P2 Python MCP 初始化取消和 Rust 工具超时遗漏显式清理

[Python MCP bind](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/mcp.py:95)依次取得 HTTP、stream、ClientSession，异常路径只捕获 `Exception`。initialize/list_tools 等待被取消时，CancelledError 不进入 stack.aclose；core 尚未取得 binding，不能接管清理。fake 资源探针显示三个已进入资源的退出计数均为零。未测真实 socket 存活时长。

[Rust execute_tool](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:6987)把 binding.close 放在整个 timeout 包围的 future 内。execute 睡 1 秒、工具期限 40ms 的公开 API 探针显示 `close_calls=0, drops=1`。已证明 BoundTool 的显式 close 没有履行；不能据此断言 RMCP 自身 Drop 一定泄漏。worker/child abort 也需一起考虑，不能只把 close 移到 timeout 后便宣称修完。

整改目标是让 invocation 的资源所有者覆盖取得、执行、取消和释放全过程。Python 用作用域管理 AsyncExitStack，成功后才移交；取消仍按取消传播。Rust 的绑定所有者须活过执行超时，并与原停止/关闭路径一起完成收尾。保留外部结果未知语义，不叠加超时墙或通用资源管理框架。

验收：每个初始化 await 点、执行错误、超时、授权拒绝、业务取消、child 局部取消和 server close；已取得资源各清理一次，未取得资源不清理，不接纳迟到结果。

### F05 P2 Python 首个 resume 等待者拥有了共享恢复登记

[resume](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1759)用 shield 共享恢复 task，但首个等待者的 finally 无条件清空 `self.resuming`；[恢复 worker](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1790)又依赖这个登记判定自身资格。

两个调用者并发 resume，在授权处挂起，取消第一个再放开授权。结果：共享 worker 未取消，登记已变 None，第二个等待者正常返回，但 `ready=False`。问题是所有权过早释放，shield 本身工作正常。

登记应随共享 task 完成清理，等待者只负责等待。复用现有任务身份，不新增锁、恢复重试层或第二个状态机。验收取消首个/后续等待者、并发恢复和 close 竞争。

### F06 P2 Python 内建 read_artifact 正常装配不可达

[define_tool](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/tools.py:25)禁止用户注册 read_artifact；channel 校验允许显式选择它。[snapshot](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:245)却先要求全部 channel tools 已在用户注册表，之后才在 262 行注入内建 spec。

公开 API `tools=['read_artifact']` 定义成功，create_agent_server 报 unknown-tool；专用执行器已经存在。应让现有定义解析入口明确处理内建工具和用户工具，消除这个不可达分支。不要要求宿主伪造同名 Tool，不增加第二套注册表。

验收显式启用、未启用、同名用户定义拒绝，以及真实大证据和当前来源授权。

### F07 P2 TypeScript 两套 SSE 写出逻辑已经漂移

[activity SSE](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:93)将事件写回 writing 链，102 行心跳只调用 `writing.then(...)`，没有更新链。[input SSE](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:145)则让心跳和事件共用 write。

本地真实 HTTP 加 stub Session 的探针暂停心跳认证后发送 activity：`maxConcurrentAuthenticate=2`，心跳仍挂起时事件已写出。探针把 15 秒 interval 缩为 10ms，只证明串行性缺陷；事件仍有独立授权检查，未证明正文授权绕过。

把身份刷新、读授权、headers、write/drain、heartbeat 和断连清理收敛到一个内部 SSE pump；两种观察的数据投影仍可不同。不要为共享传输新增通用事件总线。验收两种流的串行性、撤权、backpressure、断连与失败后不再写出。

### F08 P2 Rust 数值入口与执行解释不一致

[safe_integer](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/config.rs:145)接受整数形式浮点值，配置继续保存原 Value；[core n](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:47)只接受 as_u64，其他情况默认为零。

`maxAttempts=2.0` 经 define/server/session 接受，提交后直接 `attempt-limit`，实际模型调用零次。入口接受与执行解释矛盾，缺失/错误表示被伪装成业务预算耗尽。

在配置所有权入口确定受支持的实际数值表示，执行使用该结果；或入口明确拒绝不支持的表示。具体字段采用原生数值类型，避免散落的默认零读取。不新增 safe_n 包装或递归 JSON 净化。验收 2/2.0、负值、布尔、超界与目录/采样/限制的相同边界。

### F09 P2 Rust 协议层把网络 chunk 当成错误 JSON 边界

[错误响应读取](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/protocol.rs:299)只取 bytes_stream 的首个 chunk。HTTP 400 的完整 `context_length_exceeded` JSON 分两块到达，动态结果变成 invalid-request；相同错误因网络分块不同而无法进入原有 context-overflow/压缩路径。

按既有 8192 字节界限累计完整错误 body 后解析，协议层仍只发一次请求。验收不同切分点、超界和断流，不增加业务重试。

### F10 P2 Rust adapter 改写停止事实，绕过核心矛盾检查

[adapter](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/protocol.rs:404)看到 tool delta 就把非 length 结果改为 tools，即使 provider 明确 finish_reason=stop。[核心](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:8037)本来会拒绝 stop 携 toolCalls，但收到的矛盾已被 adapter 消除。

真实本地 SSE wire 探针确认 stop+lookup 被输出为 `stop='tools'`。本轮动态确认到 adapter 输出，没有运行完整外部工具派发反例。应保留原停止事实交核心检查，或 adapter 直接拒绝矛盾；不能用出现过工具来修正 provider 的完成决定。验收实际 wire 路径工具执行零次，不能只注入自定义 Protocol。

### F11 P2 Rust 把无关全局工具冻结为每个 session 的依赖

[snapshot](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:655)复制所有 registered_tools，[binding_compatible](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:732)逐个比较。无工具 generation 创建时全局注册 unused；重开仅移除 unused，channel/hash/provider 不变，实际 `compatible=false`。generation 又不能 rebind，无关装配因此影响执行依赖。

快照只保存该 channel 实际可达的工具上限、选择项及委派依赖。不要把全局注册表复制为 session 的能力与恢复边界。真实工具变化仍必须阻塞，旧事实仍按原定义读取。

三语言还都比较整份 provider 目录对象，可能把未使用模型目录变化纳入依赖：见 [TS view](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:586)、[Python binding_compatible](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1250)、Rust 同方法。这个变体本轮只有源码链证据，没有单独运行；后续按实际可达模型与 provider 连接配置确定边界，不能顺手扩大为兼容框架。

### F12 P2 skills 快照混合纯配置计算与同步文件 I/O

[Python snapshot](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:186)、[Rust freeze_skills](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/session_configuration.rs:77)、[TS skills](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/configuration.ts:21)都同步递归扫描和读取正文，且从正常 async create/rebind 直接进入。

Python 注入一次 100ms SKILL.md 读取时，预约 10ms 的事件循环回调约 101ms 后才执行。Rust/TS 为源码确认，没有分别做慢盘实验。已有 Journal/附件 I/O 隔离不能覆盖这条新入口。

把文件快照与纯配置校验分开：Python/Rust 复用现有线程边界；Node 使用已有异步文件 API。返回后仍按原 epoch、binding/head 和关闭资格采用。不要增加 skills 缓存、监听服务或专用线程池。验收慢扫描期间另一 session 能推进，以及关闭/rebind 竞争不采用失效结果。

## 需要先澄清的共同合同

### C01 generation 的原始内容交付边界互相冲突

[generation-channel](/Users/lordcasser/workspace/projects/solaris-agent/openspec/specs/generation-channel/spec.md:58)禁止公开未经业务校验的正文增量；[session-service](/Users/lordcasser/workspace/projects/solaris-agent/openspec/specs/session-service/spec.md:360)又要求 generation 的 session delta/partials。response 读取直接投影模型结果，也没有业务 readOutput 成功这一条件。

主代理动态复核 Python：模型先产生 `unvalidated candidate`，activity.partials 已可见；readOutput 拒绝后 input 为 invalid-output，response.text 仍能读到原候选。实现遵循了后加入的原始响应读取合同，同时与 generation 的既有交付承诺冲突。

这是[既有 10 月 31 日审查](/Users/lordcasser/workspace/projects/solaris-agent/docs/reviews/configuration-boundaries-2026-10-31.md)未关闭的问题，不包装成新发现。先确定 generation 是否允许原始候选离开服务，再同步 SSE、activity、response 与三语言验收；不能只关掉一条路由，留下另一条交付通道。

### C02 恢复入口明确拒权与运行中撤权的边界需统一说明

TS 恢复对 false/unknown 都保存 blocked/authorization-unavailable；恢复权后 resume 又可完成。执行中确认撤权则保存终止决定。根合同同时存在“恢复当前授权不足保持 blocked”和“确认撤权有限失败”的条款。本轮不把恢复结果判作确定 bug；先明确恢复时 execute/read 的 false 与 unknown 各自语义，再安排共同验收。不要擅自把恢复 blocked 都改为失败。

## 架构债及简化方向

### A01 core 同时拥有过多变化原因

core 同时维护进程服务、session 生命周期、接纳、配置绑定、授权、记录校验、模型/工具 I/O、workflow、loop、委派、公开视图与观察。外围模块虽然存在，很多仍把整个 Stored/Runtime 当输入。

具体表现：Python [_commit](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:1436)同时构造 timeline、公开 message position、工具 commitSeq、清理 partial 和发布通知；Rust [delegation](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/delegation.rs:1)通过父模块访问执行状态；TS 的 [activityProjection](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:600)与执行器共处 StoredSession。F01/F02/F05 都发生在这些职责交叉处。

保留一个 session 提交所有者，把纯记录解析、写集构造、上下文投影和公开 DTO 移到各自模块。执行模块只取得本次所需的不可变快照、提交函数和取消资格；不把整个可变 server/Stored 暴露给每个 helper。先收窄参数和返回值，再移动代码。禁止只是建立一批仍能任意互调的 Manager 类。

### A02 Journal 不应通过业务函数身份决定持久格式

[Python Journal](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/journal.py:121)检测 validator 的 `__module__` 和 `__name__`，隐式 import/注入 response codec。对同一完成日志，传 `_validate` 正常冷开 seq=6；只包一层行为等价的 equivalent 函数，就变 corrupt-session。函数名字实际参与了格式解释。

唯一运行时装配点已经显式传 codec，可先删除这段猜测，内部直接 Journal 测试明确装配。TS [Journal imports](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/journal.ts:3)和 apply 也直接解释 timeline、history、usage。应明确 Journal 的存储原子性与 session 的语义候选构造边界，仍在同一提交线上原子发布，不新增通用可插拔存储框架。

### A03 增量校验应复用规则，完整扫描保留独立遍历

Python [full validator](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:731)和 [record validator](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py:997)重复解释 binding、conversation、call、request。增量优化需要选择受影响记录，不要求复制主体不变量。当前还有 codec 负责部分同类归属检查。

提取相同原子规则，全量与受影响遍历分别调用；保留全局关系校验和独立物化差分测试。没有证明当前合法提交能绕过 full 校验，不将这项写成数据损坏漏洞。已有增量优化有[实际测量](/Users/lordcasser/workspace/projects/solaris-agent/typescript/docs/journal-candidate-validation.md)，不能回退成每次全量扫描，也不必新建规则引擎。

### A04 读授权与 DTO 构造混在一起，产生可避免的重复工作

TS [HTTP activity SSE](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:95)为每个 delta 调 `session.activity()` 后丢弃返回值，只为重新授权。这个方法先扫描全部 request/attempt/input/call 并排序，再检查 read。观察者自身还重复投影。授权复查必要，重建被丢弃的 DTO 没有必要；本轮没有性能基准，不声称已经发生超时。

Rust [messages](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs:5056)先稀疏分页，又遍历全部消息，按每条消息重复克隆并授权同一个 input，limit=1 也一样。应按独立 input/来源依赖去重，复用现有稀疏输入索引。保留当前授权，不缓存跨调用许可，不增加持久权限账本。

### A05 停止事实编码重复，控制范围应与记录构造分开

TS [finishStop](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:831)和 [stopChild](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts:1327)都构造未闭合 call 的 outcome/message/factStatus、工具配对、turn 收尾和 request stop。

两条控制流需要不同的子树选择和取消传播，但同一个 conversation 的收尾记录规则可以是一段纯写集函数。当前未证明两份已经漂移，列为维护债。保留原停止顺序、唯一 commit 和 AbortController 所有者，不新增 StopManager。

### A06 逻辑记录与物理正文消重的边界仍可收窄

[response-codec](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/response-codec.ts:67)逐种解释 request、message、call、conversation、input、turn 的重复正文，再在冷开重建完整逻辑值；core/validator 又核对同一响应身份。这次修复解决过真实批次超限，应保留正文单次物理保存。

长期可以让内部引用已有的 responseRef/callRef 成为更明确的事实来源，集中在投影边界取得正文，减少每种记录都恢复一份完整模型结构的需要。这是后续独立设计债，不应混入前面的授权/生命周期修复；不得通过放大单批上限、重打包全部产物或自动迁移来掩盖它。

## 目录与接口整改方案

目录按实际所有权划分。下面是 TypeScript 的目标草图，表示职责归属，不要求一次建立所有文件，更不要求 Python/Rust 同名复制：

```text
src/
  index.ts                 公开导出
  server.ts                进程资源、目录生命周期、session 装配
  channel/                 四类定义、声明校验、有限配置选项
  session/                 Session/Submission 句柄、输入归属、binding、记录规则、公开投影
  runtime/                 对话推进、模型调用、工具调用、workflow/loop、委派
  context/                 历史投影、冻结 payload、压缩
  storage/                 Journal、正文编码、附件、不可变索引、卷锁
  model/                   provider 目录与协议、Chat Completions wire
  tools/                   工具定义与参数校验、可选 MCP
  http/                    路由适配、共享 SSE 写出
```

先移动已有内聚模块，再从 core 按完整职责提取函数；只为实际发生变化的代码创建子文件。types 随模块归属放置，根 index 只 re-export 支持的公共类型。不要把当前 types.ts 全搬到一个更大的公共 types 桶，也不要求每个小函数一文件。

Python 使用包内模块和明确的私有命名；Rust 使用私有子模块与原生所有权。保留包根作为消费者入口，内部目录不自动变成公共扩展点。TS 的 MCP subpath、Python extra、Rust feature 继续按需安装。

| 接口边界 | 保留或整改后的职责 | 应消除的依赖 |
|---|---|---|
| createAgentServer / 对应工厂 | 装配宿主回调和进程资源，返回有限服务句柄 | 暴露可变注册表、活动状态、Journal |
| Session / Submission | 对外方法与授权交付边界，转交内部能力 | 在句柄中重复实现执行器、格式校验、消息坐标 |
| 输入归属与 binding 解析 | 从 records 找原 Input，取得该输入的有效配置和来源 | request/call/child 各自扫描并猜输入布局 |
| session commit | 唯一串行提交、资格检查、候选原子发布 | 新增第二队列、第二状态账本或业务工具自行写日志 |
| 上下文投影 | 原历史坐标 + 输入绑定 → 冻结模型 payload | 当前配置反推旧历史布局、先授权一份内容再发送另一份 |
| Protocol | 一次 wire 调用，准确保留 delta/result/error | 业务重试、修正 stop 事实、替核心决定成功 |
| Tool 定义与 invocation | 一个有效 schema；一个调用资源所有者；结构化事实 | 可变 spec 配旧 validator、调用者丢失未移交资源 |
| 只读 projection / HTTP | 固定快照投影、当前授权、传输 | 通过构造全部 DTO 获得授权、两套 SSE lifecycle |

优先复用现有 `initForInput`、`binding_for_input`、`input_binding_config`、历史及 commit 能力，用普通函数与原生模块表达边界。确需跨模块接口时只传所需能力；不引入插件容器、通用任务引擎、actor 层或每个领域一个抽象工厂。

## Pi Durable 参考边界

按用户指定的 [durable/src](https://github.com/earendil-works/pi/tree/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src) 阅读，固定到提交 `c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8`。参考其职责和接口，不把上游当前实现视为正确性证明。

Pi 分出 session、storage、harness，存储另有 JSONL/SQLite 等实现。其 [Storage 合同](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/types.ts#L1316)明确区分持久原子性与 owning Session 提供的语义；[JSONL 实现](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/storage/jsonl/storage.ts)不通过 validator 的函数名字决定上层语义。Solaris 可借鉴这些分工，继续保留自己的损坏重放校验和单 JSONL 提交合同。

具体采用下面五个接口思路：

| Pi 中的实际接口 | Solaris 的采用方式 |
|---|---|
| [ConversationImpl 与私有 ConversationHost](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/harness/harness.ts#L94)把操作转给 submissions/tasks/views | Session 保持薄句柄，执行、输入与投影由内部模块承担；使用组合，提交仍归一个所有者 |
| [boundConversation](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/harness/harness.ts#L534)绑定 invocation 的 check/signal | 复用现有 ToolContext/WorkflowContext，拆出模块只拿本次必要能力；绑定不代替实际执行与提交时的当前授权 |
| [ContextView](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/harness/types.ts#L791)区分原 entries、贡献与最终 messages | 在内部 history 模块明确原坐标与新 payload 投影，用于 F01；不把宿主前缀或完整上下文公开给客户端 |
| [Observation](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/types.ts#L1129)与 [observeConversation](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/harness/types.ts#L930)提供原子初值和后续观察 | 保留已有 journal.barrier 无竞态挂接，抽出纯投影，共享 HTTP 串行 writer；无需新增观察协议 |
| [显式包子路径](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/package.json) | 保留 MCP 可选入口；内部拆目录不自动增加公共子路径或导出 |

同时明确三条语义差异：[Harness extends Session](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/harness/types.ts#L879)公开通用 commit/doc/task 操作，Solaris 继续只公开受支持的业务句柄；同一接口还规定 wait 等操作会开启调度，Solaris 保留观察只读与显式恢复；[deferred persistence](https://github.com/earendil-works/pi/blob/c9f4c7b9fcd0f3e6b5bbc35c7c9b6cda35580eb8/packages/durable/src/types.ts#L1174)允许特定 document 更新先在内存采用，Solaris 的 accepted/result 仍须先完成持久提交。不能借目录整改改变这些合同。

目录中还包含通用 task、document、codemode、工具与多平台环境等能力；Solaris 当前合同没有这些需求。不能因为参考仓库提供它们，就新增 Task/Document 实体、多后端存储、Chord Context、环境插件、shell 工具或迁移体系。上游也仍有体积很大的 scheduler/session/transaction 文件，文件夹本身并不保证 KISS。

## 分批整改与验收

1. **先关闭事实来源与生命周期缺陷。** F01/F02 为第一批；F03–F07 各成独立小闭环，新增针对性反例。共同语义涉及三语言时在根 change 跟踪；语言内部缺陷也检查其他语言对应边界，不能只修一份。
2. **明确配置与协议入口。** F08–F12 分开处理；provider 数字、停止原因和错误 body 均在真实入口测试，避免只测自定义 protocol。C01/C02 先统一合同，不能用现有实现倒推产品决定。
3. **在反例保护下拆模块。** 先记录/归属解析与纯投影，再模型/工具 invocation，再编排和 HTTP。每批只改变一个所有权边界；搬文件与语义修复分开提交，便于 review。
4. **独立偿还重复规则和表示债。** A03/A05 可局部提取；A06 需单独设计与失败/恢复验证，不阻塞前面缺陷修复，也不混入它们。

每批验收以行为不变量为主：持久接纳后才回执、原 ID 去重、当前授权与实际内容一致、第一停止决定优先、原请求冻结、工具配对、显式恢复。全量原生测试通过后，涉及共同接口/包布局的批次再跑共同合同和源码外实际分发包消费。没有正式发布前仍保持 `0.1.0`，不为内部重组预建兼容层或递增版本。

## 应保留的复杂度与原则判断

epoch/invocation 与持久停止决定分别解决迟到回调和重启；AbortSignal 不会撤回远端副作用。原 turn 上限与输入共享额度分别约束 attempt/逻辑调用。原始历史、冻结请求和可变默认配置也各有职责。这些不能因字段看似重复而删除。

不可变索引、增量校验和正文物理消重有现行合同及测量依据；不能为了短代码回退为每提交全扫描，或把正文复制回多条记录。MCP 已有可选依赖边界。TS 保留自实现 parser 有[官方 SDK 受控评估](/Users/lordcasser/workspace/projects/solaris-agent/typescript/docs/model-sdk-evaluation.md)，本轮没有推翻其依据。

KISS 在这里首先体现为一次解析原输入、一个提交所有者、一个 invocation 资源所有者；DRY 优先消除归属和规则的重复解释；YAGNI 要求不为整改新增当前没有消费者的框架。SOLID 中最直接的问题是职责和依赖方向：存储不应知道业务函数名字，小模块不应取得整个可变运行时。不要为了凑齐五个原则新增五类接口，也不要把所有有限 kind 分支都机械改成多态。

## 本轮探针入口

以下临时文件保留在当前机器，供复核，不属于 SDK 交付或正式测试套件：

- [TS 综合与 rebind](/tmp/solaris-typescript-audit.mjs)、[委派材料授权](/tmp/solaris-typescript-material-audit.mjs)、[SSE 串行性](/tmp/solaris-typescript-sse-audit.mjs)。运行 `node <脚本路径>`，使用当前 TypeScript build。
- [Python 生命周期与 rebind](/tmp/solaris-python-review-repro-2026-11-02.py)、[存储与慢 I/O](/tmp/solaris-python-storage-probe-2026-11-02.py)。在 python 目录运行 `PYTHONPATH=src:tests .venv/bin/python <脚本路径>`。
- [Rust 公开 API 探针](/tmp/solaris-rust-review-probe-20261102/src/main.rs)、[探针清单](/tmp/solaris-rust-review-probe-20261102/Cargo.toml)。运行 `cargo run --manifest-path /tmp/solaris-rust-review-probe-20261102/Cargo.toml --target-dir /tmp/solaris-rust-review-probe-20261102/target`；复跑结束清理该专属 target。

详细语言侧记录：[TypeScript](/tmp/solaris-typescript-review-2026-11-02.md)、[Python](/tmp/solaris-python-review-2026-11-02.md)、[Rust](/tmp/solaris-rust-review-2026-11-02.md)，另有 [Pi 接口参考笔记](/tmp/solaris-pi-interface-reference-2026-11-02.md)。这些是本轮证据；修复状态在后续 change 和实现矩阵登记，不能把本报告改写成已完成整改。
