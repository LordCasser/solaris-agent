# 2. 服务接口

本章为分期实施的目标接口；各阶段只开放已实现能力，范围见 [PRD](../../prd/delivery-plan.md)。feedback 上报结构和 API 整体待用户确认，候选保存在第 9 章，不列为当前服务路由合同。

## 2.1 SDK

四类 channel 都接纳 submission，执行方式由类型决定。服务不要求先取得 conversation 才能提交单次业务输入。loop 的单轮执行及定时接纳见[第 3.5 节](03-channels.md#35-固定间隔-loop)。

调用顺序为：打开或创建 session → 明确恢复可执行工作 → 以 requestId 提交输入 → 查询或观察结果。等待者退出只结束等待，不替代业务取消。

| 操作 | 共同语义 |
|---|---|
| 创建 session | 保存归属与锁定配置；同 ID 不覆盖，仅 interactive 创建主 conversation |
| 打开与查询 | 仅读取已有记录，不创建、不启动恢复，也不暂停已有工作 |
| 宿主恢复 | 显式扫描或恢复指定 session，先检查停止、期限、依赖及当前授权 |
| 提交输入 | 以 requestId 去重，持久接纳后才执行；loop 只接受首次外部启动输入 |
| 查询输入、等待与观察 | 返回固定提交边界的视图及后续变化；退出等待不取消业务 |
| 查询主对话与历史 | 仅有对应 conversation 时返回，经当前授权读取，不隐式调用模型 |
| 明确中断 | 将已接纳的未使用输入交给指定活动 turn，收尾其当前调用后继续 |
| 取消 | 保存停止决定并有限收尾；loop 同时停止未来触发 |
| 本地关闭 | 关闭调用和观察、使旧调用资格失效，保留可恢复检查点 |

原生接口与调用示例见 [TypeScript](../../../typescript/docs/development.md)、[Rust](../../../rust/docs/development.md)、[Python](../../../python/docs/development.md)。下文的 submit/resume/close 等名称表示操作，不规定三种 SDK 必须使用同名方法。

外部输入一律走 session.submit，首版不同时提供一个语义相同的主对话 submit。内部 child 由绑定当前调用资格的 createChild 操作同批创建、接纳唯一输入并建立初始 turn，业务工具拿不到任意 session.commit。workflow 使用第 3 章的受控请求、调查和检查点操作；它们委托 core 的同一提交路径，不暴露通用事务、任务注册或依赖图。

显式 resume 操作是可信宿主的恢复入口：服务启动时调用，运行中修复授权或依赖后也由宿主显式调用。入口自身先处理终态、停止和到期，再核对原实现、配置和当前授权；通过后才启用调度，检查期间的新停止仍优先。未通过继续 blocked，重复调用不创建第二次处理。首版不新增 HTTP 恢复资源、权限订阅或自动轮询；HTTP 查询、重试输入和重新登录不代替这个入口。

恢复检查在等待存储或授权期间被 close，会失去本次启用资格。session.close 丢弃已有观察的未交付缓冲；未提交的输入不能随旧调用继续接纳，已提交输入保留原记录，但旧调用不能重新挂上计时器或启动执行。之后可由同一宿主显式 resume，新调用不等待或采用已失效的恢复检查；原期限仍有效，恢复时已到期则按到期收尾。

core.close 使该服务的旧句柄失效，包括查询、原 ID 重试和观察。并发或重复 close 等待同一次关闭结果；一个 session 清理失败也要继续关闭其余 session 和 Journal，全部清理结束后才释放卷占用，并向调用方报告错误。后续由新的服务实例打开记录，旧句柄不能再次取得写入权。

requestId 由输入方指定，外部在 session 内去重；child 的内部输入由创建入口生成，在 child conversation 内去重。loop 后续业务输入由服务生成 requestId，在 session 内去重，和 child 输入分开。submissionId 是保存输入的内部 ID；turnId 是实际对话处理的 ID，不能互换。模型请求、工具调用分别用 requestRef/callRef 定位，不把这些 ID 映射为公共 CRUD 资源。

wait 返回 `{status: completed, output, turnId?}` 或 `{status: failed | cancelled | discarded, code, turnId?}`。included 输入共享所属 turn 的结果；未纳入便 discarded 的输入没有回答。blocked 不是终态，观察方可以 signal 退出等待，服务仍保存原输入。内部 child 的结果由创建方在全部收尾后取得，再做业务校验；子回答不能直接作为父工具或流程的成功结果。

## 2.2 HTTP 资源和状态

`:session` 为 sessionId，路径层级同时限定 channel 与输入归属。身份来自认证入口，不能由正文覆盖。

| 方法与路径 | 请求与行为 | 成功响应 | 实施阶段 |
|---|---|---|---|
| PUT /channels/:channel/sessions/:session | 可选 metadata object，以调用方指定 UUID 创建；已有不覆盖 | 首次 201，重复 200 | P0 |
| GET /channels/:channel/sessions | 当前主体的 session，limit/cursor 分页 | 200 | P0 |
| GET /channels/:channel/sessions/:session | 状态、已保存 metadata 与已实现能力 | 200 | P0 起 |
| DELETE /channels/:channel/sessions/:session | 当前 delete 授权，仅删除静止 session | 204，无正文 | SDK 运维 |
| POST /channels/:channel/sessions/:session/inputs | requestId、content；交互增加 mode、targetTurnId | 首次 202，重复 200 | P0；followUp P2，steer P3 |
| GET /channels/:channel/sessions/:session/inputs | 按接纳顺序查询业务输入；loop 增量还包含后续定时输入 | 200 | P0；loop 为 P2 |
| GET /channels/:channel/sessions/:session/inputs/:requestId | 输入投递及关联处理结果 | 200 | P0 |
| GET /channels/:channel/sessions/:session/inputs/:requestId/events | 输入快照和 SSE 变化 | 200，text/event-stream | P0 状态；P2 正文流 |
| GET /channels/:channel/sessions/:session/messages | interactive 公开消息和活动历史 | 200 | P2 |
| POST /channels/:channel/sessions/:session/interruptions | requestId、turnId，明确打断并继续该 turn | 首次 202，重复 200 | P3 |
| POST /channels/:channel/sessions/:session/cancellations | {} 停止当前整个 session；loop 还停止未来触发；{turnId} 仅停止指定 interactive turn | 收尾完成 200 | P0；指定 turn 和 loop 为 P2 |
| POST /channels/:channel/sessions/:session/compactions | operationId，空闲 interactive 的手动压缩 | 首次 202，重复 200 | P3 |
| GET /channels/:channel/sessions/:session/compactions/:operationId | 既有压缩的状态 | 200 | P3 |
| GET /report?from=...&to=...&channel=... | 已授权范围的用量和输入处理耗时 | 200 | P2 独立增量 |

GET 只读，不触发 resume、模型或业务函数。查询条件在 URL 参数，写入正文使用 JSON；认证信息不放 URL。业务 JSON/SSE 设置 Cache-Control: no-store。首次创建或接纳返回对应 GET 的 Location；interruptions/cancellations 只是对已有输入/处理的控制要求，状态从原 input/session 查询，不增加控制操作列表或通用 operations 账本。取消不使用 DELETE，不删除历史；保留删除见第 4.6 节。

session PUT 正文可为 {} 或 {metadata: JSON object}，状态、配置和归属由服务决定。metadata 随初始化同批持久化；同 ID 重试只返回首次保存的值，不覆盖。省略 metadata 时视图不增加该字段，metadata 中的业务 ID 没有唯一性语义。获准 list/view 返回保存值，不触发恢复。首次创建锁定配置、内容和实现依赖；重试先找原初始化，不重新选版本。无初始化记录的目录不算 session，不由 GET/openSession 补全。只接受限定格式 UUID，不能拼接任意路径。

SDK 的 mode/targetTurnId 与 HTTP 同义；deadlineAt 只由服务计算，不接受外部任意延长。新输入返回接纳边界的 accepted 视图；即使回复前工作已推进，也不混入另一提交边界的字段。重复 requestId 返回原输入当前视图，不重新 parseInput、不使用重试正文、不重新排队。GET 已失败的业务仍返回 200，由 status/error 表达业务结果。

共同视图为 `{sessionId, requestId, commitSeq, contentVersion, status, cancelRequested, progress, output?, error?}`；interactive 另有 `delivery, turnId?, includedRequestIds?`。commitSeq 是本次读取或接纳所依据的 session 提交边界，沿用 JSONL 序号，不增加视图版本。pending 输入的 turnId 已确定，但只有 included 才取得该 turn 的结果。output 只在 completed 存在，读取已保存值，不用当前 readOutput 重新解析。多个 included 输入返回相同 turnId/output；客户端按 turnId 合并回答，不能按输入条数复制答案。generation/workflow 以 requestId 标识唯一结果。

| status | 从已有记录投影的含义 |
|---|---|
| accepted | 输入已接纳，尚未开始处理或尚未纳入 turn |
| working | 正在生成、调查、等待工具/child 或有限收尾 |
| completed | 业务结果已校验并保存 |
| failed / cancelled | 对应处理已完成失败/取消收尾 |
| discarded | 对话输入未纳入便终止，没有执行结果 |
| blocked | 继续处理所需实现、配置或授权暂不可确认；期限和通用收尾继续 |

capabilities 明确返回 queue、steer、interrupt、textStream、manualCompact，按 kind 和锁定配置计算；generation/workflow/loop 均为 false，interactive 的 textStream 为 true。session 视图含 commitSeq、kind、锁定 capabilities、active、cancelRequested、activeTurnId?、latestInput?、context?、compaction?、auxiliary?。loop 另返回第 3.5 节的调度投影，输入视图增加可信 source 与 scheduledAt。latestInput 不代替输入列表，activeTurnId 不从最近一条消息猜测。输入投递、业务进度与正文读取权限分别处理。

错误返回 `{error:{code,message,details?}}`，可选 details 为有限 JSON object，用于定位来源工具、目标或限制等；不附参数/结果正文、凭证、原始供应商响应或私有路径。401 未认证，403 无权，404 未知，400 报文或配置能力不符，413 过大，415 非 JSON，409 类型输入名额已用、目标 turn 失效或状态冲突，429 容量不足，503 blocked/关闭中或当前授权无法确认；405 提供 Allow。列表为空返回空 items。

先认证、检查基础报文和归属，再查稳定 ID。重复输入/压缩/反馈只按当前读取权取得原记录，不受新输入容量、blocked 或默认配置变化影响；新记录才检查执行等操作权限。取消要求始终检查取消权；中断重复须具备控制权并可读取目标输入。交付前再查读取权和来源；提交后撤权或断连不回滚事实。客户端不能凭超时或错误断定未接纳，应以原 ID 查询。输出无权时拒绝整项，不能裁剪后冒充完整回答。

## 2.3 输入接纳、排队和明确中断

外部 requestId 限 1–128 个 ASCII 字母、数字、-、_、.，不得恰为 . 或 ..。loop 首次外部输入另保留 `loop-` 前缀给服务生成的 ID，详见第 3.5 节。同 ID 第一次接纳生效，不另存正文摘要账本；不同意图使用新 ID。初次接纳保存认证来源、原输入、parseInput/renderInput 结果、服务计算的绝对期限及配置标识，恢复不重新转换。正文不能携带或伪造来源。

每个 session 的输入、压缩和外部控制使用同一宿主串行入口；实际 commit 仍须重查重复 ID、当前执行资格、期限、容量、取消/关闭与压缩互斥，因为调度器可以同时完成工作。身份/准备 I/O 不在文件写锁内等待。提交成功后才启用执行，wait/GET 不绕过恢复检查。

仅 interactive 支持以下模式。缺省 mode=followUp；它在空闲时启动 turn，在忙时排队，channel 未开启排队则 409。followUp 不接受 targetTurnId，混用返回 400。steer 必须启用能力且携带确切 targetTurnId；目标必须是本 session 的活动主 turn、未停止且未过期。提交后绑定该 turn，等当前请求/工具批次闭合纳入，不能静默退化为 followUp 或改投下一 turn。generation/workflow/loop 不接收 mode/targetTurnId；generation/workflow 唯一输入失败后仍需新 session，loop 后续定时接纳另按第 3.5 节。

打断是另一个控制动作，前端可这样绑定按键：

```text
POST .../inputs        {"requestId":"q2","content":"补充调查关联账号"}
POST .../interruptions {"requestId":"q2","turnId":"t1"}
```

第一次 Enter 接纳 q2 并排队；用户明确再次 Enter，前端提交第二个请求。快捷键属于界面行为，服务只识别显式 API。中断必须引用已存在、尚未 included/discarded 的外部输入，以及当前确切 turn；queued 可移入目标 turn，pending 只能用于其已绑定 turn。第一条响应未确认时先按原 requestId 找回接纳结果，不凭空创建控制输入。

中断事实以 `(submissionId, turnId)` 去重，保存在原输入和 turn 的记录中。首次持久接纳返回 202，重复返回 200 及原控制效果/当前输入视图；回执形状为 `{requestId, turnId, accepted: true, input}`，input 是当前输入视图。accepted 只证明控制已持久接纳，不表示旧调用已经退出或补充已经纳入；收尾进度仍从原输入/turn 观察。cancelRequested 表示终止业务的取消，不因 interrupt 置为 true。重复只读原效果，不再次中断后来的请求，也不因原 turn 已结束或 blocked 而制造新效果。

首次中断须启用能力、通过当前控制与执行权限及恢复检查；blocked 返回 503，明确无权返回 403。实际提交同时核对输入自身期限、目标主 turn 的期限和停止事实，不能只等待定时器更新状态。目标已结束、输入已使用或过期、已绑定别的 turn、正在取消均返回 409，不重新绑定；过期输入仍按原规则 discarded。未知输入返回 404。queued 输入已成为下一 turn 的启动输入时，旧中断必须冲突，不得影响新 turn。执行及恢复以第 5.1.3 节为准，控制入口不能绕过恢复检查。

队列、到期及失败后的处理以第 5.1.1 节为准。blocked 仅暂停执行；队列依原期限逐项过期，无权的新输入不接纳。恢复授权后，未有停止决定且依赖检查通过才继续；已停止的旧 turn/输入不复活。新 ID 在旧工作收尾后按锁定 channel 配置重新检查；generation/workflow 的单次名额不恢复。客户端查询、重复提交或重新登录都不自动解除 blocked。

## 2.4 SSE、刷新和历史

观察入口交付异步事件序列，只观察已有业务输入（含 loop 定时输入）；不存在即报错，不等待未来接纳、不启动执行。queued 只报告输入状态，pending 可以展示目标 turn 及 child 的活动，但不交付回答正文或 delta；included 才观察所属 turn 的对话及共享回答。discarded 只返回该输入的终止原因，不再跟随原目标 turn。generation/workflow 和 loop 单轮直接观察自己的处理检查点，不创建主 conversation。signal、迭代器退出或网页断连仅移除观察者。

SSE 建立前检查身份、目标和读取权，失败返回 JSON 401/403/404/503，不先发 200。建立后逐项检查正文权限；失权、凭证过期或权限不明时丢弃缓冲并关流，不修改业务状态或发泄露正文的快照。200 只说明观察建立。

HTTP SSE 的 data 与 SDK watch 使用同一事件对象：共同字段为 type、input，输入状态及提交边界在 input 中；interactive 按事件附带 partial、delta 或 message。下文 snapshot.commitSeq 指 snapshot 的 input.commitSeq。

观察注册在 session 提交队列内固定 snapshot.commitSeq，并开始接收更大序号的批次。同一 commit 的多条 message/progress/result 共享序号、按原顺序交付，不能去重掉同批后续项；该输入的 terminal result 排在本批相关 message/progress 之后，交付完才结束观察。snapshot、持久变化和临时 delta 共用一条有界队列；注册时在不可被其他提交交错的本地临界区按投递状态固定该观察可呈现的 partial 并划定后续分片起点，已在快照中的前缀不重复入队。异步鉴权和发送逐项进行，不允许倒序交付。

| channel | progress 和事件 |
|---|---|
| generation | 接纳、生成、校验活动与最终业务结果；不公开未校验增量 |
| workflow | 流程活动、已保存计划与阶段结论，替换式 progress；固定流程可给出程序确定的阶段总数，不伪造动态计划 |
| interactive | 输入投递、turn、工具/child、压缩和重试；message 为持久消息，delta 为临时文本 |
| loop | 指定一轮的 workflow 进度和结果；session 查询另外显示调度，单输入观察不跨轮 |

workflow 的 progress 是检查点的纯投影，业务提交时同批保存，缺失旧实现仍能读取已有公开状态。外部输入观察不交付内部规划、调查或报告请求的正文 delta；已采用结论通过获准 progress 展示，最终结果通过 terminal result 交付。停止收尾状态覆盖缓存；投影出错按流程实现错误处理，不忽略错误继续。计划动态修订见第 3.2 节。公开内容经服务过滤，不直接透传工具参数、凭证、内部提示词或推理内容。

interactive delta 带 turnId、requestRef、attempt、messageId 与连接内顺序号。snapshot 总是明确给出 partial：有效请求的上述标识及当前文本，或 null；不能以缺省字段表示清空。只有所观察输入已 included、所属主 turn 的业务请求或候选仍有效，且该 messageId 尚未成为持久消息时才提供 partial。最终回答候选仍是临时显示，只有第 5.1.2 节的回答提交才产生最终 message/output。

请求中断、重试、更换、候选因补充失效或 turn 停止时，立即将 partial 清空的 snapshot 入队，不等下一请求开始。正文保存为持久 message 时，先交付该 message，再交付 partial:null 快照；带工具调用的 assistant 消息同样清空临时文本，但不宣告 turn 完成。旧分片只能先于对应清除事件交付，已失效或已保存正文的迟到分片拒收。输入已 discarded 或关联 turn 已终结的重连快照不携带其他活动 turn 的 partial；丢弃某条 pending 输入也不清除其他输入正在观察的共享回答。

snapshot 与 input 的 terminal result 均带 requestId，输入状态按 requestId 更新；只有 included 输入的共享回答按 turnId 合并，generation/workflow 的结果仍按 requestId 合并。message 按 messageId 合并，progress 采用最新提交的投影，delta 按上文顺序处理，不能用 turnId 丢弃同轮后续事件。terminal result 可为 completed/failed/cancelled/discarded；交付后只结束该输入观察，不等待后续 turn 或独立辅助压缩。discarded 即使带有 turnId，也没有该 turn 的 output，不覆盖 turn 结果或结束其他输入的观察。重复订阅已终结输入返回 snapshot/result，不产生第二次执行。

客户端按同一输入、turn 或活动对象的 commitSeq 更新持久状态，迟到的 POST 回执或 GET 不能把较新状态退回 accepted/pending。commitSeq 表示读到哪个提交边界，不证明客户端已收齐该边界之前的消息；补读的未见 message 仍按 messageId 纳入，同一提交内的多条事件也都要处理，不能用一个 session 序号过滤全部内容。

临时文本只使用当前选定连接的 snapshot/delta，不用 commitSeq 给分片排序。snapshot 的持久字段因较旧而不再更新时，其中的 partial/null 仍按该连接顺序处理；没有新提交，partial 也可能增长或在重启后消失。同一 turn 的多个输入可以分别订阅状态，但对话文本只由其中一个 included 输入的连接驱动；切换连接先停用旧回调，再采用新 snapshot，不能混合两条连接的分片序号。queued/pending/discarded 观察的 partial:null 只表示该输入没有可交付正文，不能清空另一个输入所驱动的对话。

首版无 SSE id，不使用 Last-Event-ID，收到该头仍从最新 snapshot 开始。慢客户端缓冲溢出即断开，不静默丢分片继续拼接，不阻塞持久提交。新 snapshot 替换当前临时文本，不删除已提交消息，也不丢弃同连接尚待处理的持久批次。无终态断流时先 GET 原输入再重连；401 先认证，403/404 停止自动重连，503 有界退避，不能因 404 自动创建输入。

messages 从持久日志投影，含公开用户消息、助手消息及获准活动，不另存聊天库。压缩不删除历史。准备材料、内部 child 全文和 wire user role 的内部消息不冒充用户输入；缺少来源权限的整项排除。首次分页 untilCommit 缺省当前完整提交，cursor 固定边界和位置，后续不可更换；指定边界须是该 session 已有的完整提交，否则 400，每页重新授权。每页按固定边界投影，不能混入之后的记录或状态。messages 与 SSE message 使用相同的 messageId 和原日志位置 position（提交序号、批内顺序）；客户端按 ID 合并并按 position 排列，不按网络到达顺序排列，也不把查询边界当成消息产生位置。position 直接取原记录，不增加消息计数器；同一 turn 多输入不展示多份回答。

上下文窗口只对 interactive 主 conversation 返回 estimatedInputTokens、inputBudget、最近实际 usage 及估算时间；未知不写零，缓存命中不从窗口扣除。workflow 各调查上下文独立，不将用量相加当作一个窗口。GET session 的 auxiliary 展示第 10 章的独立压缩活动。

手动压缩仅在启用 manualCompact、无活动 turn/queued/pending 输入、无收尾和其他压缩时接纳，否则 409。operationId 独立去重，同批保存原压缩记录与固定历史边界，不作为 submission；恢复读这份记录，不设任务包装。期间新输入 409，结果保存或 changed:false 后 completed；失败保留原上下文，停止沿既有取消规则。GET 指定操作和 session.compaction 读同一记录，无专用 SSE 或操作列表；blocked 原因附带展示，不虚构完成。输入互斥从未结束的压缩记录推导。

## 2.5 取消与关闭

interrupt 继续原 turn；cancellations 结束处理，不能混为一个模式。指定 turnId 只用于 interactive 主 turn，已经终结则返回原结果而不取消下一 turn；未知 ID 404。目标仍活动时按第 5.5 节停止其请求、工具、child 及相关辅助工作，并撤销当时仍 queued 的后续输入；pending 未使用项 discarded。整个 session 取消正文为 {}，覆盖提交时全部未完成业务、队列和辅助工作。loop 还同批保存调度停止事实，禁止未来触发，空闲时也适用；有限收尾后返回 `{sessionId, status: "stopped", cancelRequested: true}`，不附带业务正文，不能以最近一轮的成功结果代替停止确认。

取消每次检查当前操作权限，同批固定停止范围与原因。终态先提交则保留；停止先提交则禁止成功。正在收尾时拒绝新输入及通信；主 conversation 不保留阻止未来新 turn 的永久标记。结构完整但旧业务实现/BYOK 不可用仍可取消，不调用原业务函数才能收尾。

只有持久收尾及本地调用有限退出后返回 200 与该边界状态，不把“已发信号”当完成，也不承诺远端副作用已撤销。响应中断不停止收尾。指定 turnId 可安全重复，作用范围不扩大到新 turn；{} 每次针对当时全部工作，SDK/代理不得自动重试，响应丢失先查询，只有调用者明确仍要停止全部当前工作才再次提交。非 loop 且无未完成工作时不创建空停止记录；loop 的永久停止事实由第 3.5 节定义，resume 不清除它。

进程关闭先停接纳，再取消本地 I/O、观察和存储；shutdown 保留检查点，不记为用户取消。session.close 与持久 abort 分别处理。写入不明或损坏依第 4.3 节停止，不能据内存状态返回成功。

## 2.6 重新进入

刷新页面恢复的是视图；进程重启才恢复执行。已接纳工作由服务器持有，网页卸载不承担取消/提交职责。客户端发送前保存 channel/sessionId/requestId 和待确认正文，按登录主体隔离；账号切换清除旧视图，不能换身份重提旧内容。这些 ID 不是访问凭证，敏感正文不放 URL。

重新进入先认证并查询原 session 和 inputs，取得 activeTurnId、排队和 pending 输入，再按仍需观察的 requestId 订阅。interactive 的正文连接选择当前 turn 的一个 included 输入；只有 queued/pending 输入时先观察其状态，进入 included 后重新订阅，取得正文快照。所选输入已终结或 activeTurnId 改变时，重新查询并选择，不能让旧输入的观察代替下一 turn。其他输入通过各自状态观察或 GET 更新。

每次建立、重连或切换正文连接，先取 snapshot.commitSeq，再以同一 untilCommit 分页补读 messages，同时接收该连接边界之后的事件，按第 2.4 节合并。单条输入的观察只覆盖自己的处理，排队期间不会交付前一 turn 的完整消息，故切换时也必须补历史；不能只在首次打开页面时读取。历史分页尚未完成便断流时，仍按新快照重新补读，不能以已经收到较大 commitSeq 的状态为由跳过旧消息。已无须订阅时，按 messages 自身固定的查询边界读取。

中断响应丢失按原 requestId/turnId 重复控制，不改目标；普通输入丢回执按原 ID 和原正文重试。404 可能与原提交竞争，不能换 ID 再执行。session/compaction 同理按各自原 ID 找回。取消 {} 不采用自动重试。

列表 limit 缺省 50、上限 200；无效 cursor/limit 为 400。session 列表按初始化顺序，仅列当前主体获准会话；inputs 按接纳顺序返回原业务输入及视图，不含内部材料，loop 包含定时接纳的业务输入。每页授权，cursor 不授予权限。loop 的 session 列表和 GET 先检查主体及 channel 读取权；附带 latestInput 或读取 inputs 时另查相应轮的来源，某轮无权则不交付该输入视图，明确查询该 ID 返回 403。调度元数据不携带材料或业务 output。页面不将最新成功结果当作当前输入完成。session 已删除或卷丢失应明确不可恢复，不用空会话冒充。

HTTP 服务每 15 秒尝试发送注释心跳。业务事件和心跳沿同一连接串行重新认证，再检查当前读取与材料权限，不能沿用异步认证等待前的检查；空闲期间发现凭证失效、身份变化或读取权不足也关流，不修改业务状态或 JSONL。前次心跳未结束时跳过本次，连接结束清理定时器和观察；等待认证或写出有时限，断连使迟到认证结果失效。

部署关闭代理缓冲，代理空闲时限须给心跳间隔及认证耗时留出余量。心跳不持久化、不调用模型，也不保证永不断连；重连和认证续期仍按上述规则处理。

## 结构化错误详情

服务错误保留 code/message，可附带 JSON object details。details 从原错误事实投影，SDK、HTTP、SSE result.error、输入查询和冷读使用相同含义；没有额外详情时省略字段。SDK 只构造有限定位字段，说明来源读取、目标、代数、容量或 conversation 工具约束，不返回工具参数、结果、credential 或私有路径。有详情的工具错误回执为 `{error:{code,message,details}}`，工具事实可含同一 details。第一停止原因及其详情保存后不可覆盖。

会话生命周期的调用规则是：首次使用 create（同 ID 幂等），读取和续聊前 open（不存在返回 session-not-found，不补建），宿主显式 recover/resume 继续旧工作。实现身份按 channel 提供 implementationHashes；旧会话视图的 implementation 包含 boundHash、availableHash、compatible，当前 channel 缺失时 availableHash 为 null。查询兼容性只检查冻结依赖，不重新读取 skills、凭据或执行装配。

`POST /channels/:channel/sessions/:sessionId/rebind` 接受 `{expectedHead:{branchId,head},implementationHash}`，使用当前 configure 权限。首版只支持空闲 interactive；generation、workflow 和 loop 返回 unsupported-capability。目标 hash 与当前部署不符返回 implementation-conflict/409，分支头过期返回 stale-branch/409，已有在途、排队或待收尾工作返回 session-busy/409。成功只追加未来输入的绑定并重置其默认选择，不改初始记录、旧请求、消息或工具事实，也不调度旧工作。rewind 继承截点绑定，旧实现不可用时仍须再次显式 rebind。

`GET /channels/:channel/sessions/:sessionId/activity` 返回原 Journal 的 `{sessionId,commitSeq,conversations,requests}` 活动快照，`GET .../events` 观察 session；可用 conversationId 查询参数收窄范围。首个 snapshot 与后续 activity 使用相同投影，工具变更以 tool 事件提供 callRef、状态、原始参数 SHA-256 和已保存时间，不内嵌参数/结果。初始工具状态逐项交付，实时队列只缓冲后续增量；重连不触发执行。没有 conversation 的直接模型请求明确使用 null，不生成占位会话。

工具完整值仍由 tool_facts/read_tool_value 受控读取：interactive 用 requestId+conversationId，workflow 用 requestId+investigationRef；事实都含真实 conversationId，只有 workflow 还带 investigationRef。读取固定原 input/turn、绑定与 callRef，当前权限逐次检查。稳定进度路径是 `find_input(request_id).progress`（各语言惯用拼写），HTTP 是 `GET .../inputs/:requestId` 的 progress；完成后仍返回最终已提交值。没有业务投影时 details 可省略或为 null，phase 仍反映状态。

Chat Completions 的实际 reasoning_content 现以 `{type:"reasoning",text}` 与普通 text blocks 分别流出，按真实顺序保存；没有该字段不产生 reasoning。interactive 主 input 流保留原 partial/message 语义，session/conversation 流覆盖所有真实请求，以原 requestRef、attempt 和可空 conversationId/turnId 区分并发内容。SSE delta 只交付本片段；重连 snapshot/activity 的 partials 替换当前临时预览，完整响应接纳、retry、取消或关闭后清空，不维护 token 日志。

`GET .../responses/:requestRef` 读取已接纳模型响应的 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`；未接纳返回 response-not-found/404。读取按原 input、分支和绑定授权，rebind/rewind 后仍能读取获准的旧响应，不调用 provider 或工具。业务 output 仍只含原正文/解析结果；正文流能力字段 textStream 描述既有 interactive input 流，不能用来判断全 kind 的模型预览或 provider reasoning 是否存在。宿主停机应先关闭 core/观察，再等待 HTTP handler 排空，避免无限 SSE 阻止优雅退出。

`GET .../context?requestRef=...` 返回冻结请求的 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`。请求冻结后即可读取，不要求结果完成；未知数值为 null。余量为 `max(0,窗口-输入估值-输出预留-headroom)`，任一项未知则余量未知。估值使用该请求保存的估算输入，包含实际消息及工具 schema，不是 provider 实际 usage 或 session 累计 token。读取按原 input、模型、绑定和来源授权，rebind/rewind 后仍使用原预算；不调用 tokenizer/provider、不压缩、不写 Journal。query 只接受单个非空 requestRef，非法范围返回 invalid-context-scope/400，请求不存在为 request-not-found/404。


`DELETE .../sessions/:session` 检查当前 delete 权限，仅删除静止会话；有未终结输入、排队项、在途调用、活动子项/loop 调度或待提交 I/O 时返回 session-busy/409，工作不变。成功先原子移出可见集合，再清理该对象的文件；清理失败报告存储错误，但 open/list/recover 不会复活它。已停止且收尾完成的 loop 可删除，等待下一轮的 loop 仍忙。删除无需旧实现或 provider 在线，亦不读取历史正文。原句柄永久失效；同 ID 的后续显式 create 创建新对象。未知对象为 session-not-found/404，成功为无正文 204。
