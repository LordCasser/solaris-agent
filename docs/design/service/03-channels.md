# 3. Channel 定义

3.1 说明当前三语言 SDK 的装配边界；3.2 的动态调查组合和后续增强是明确标注的目标设计。当前公共行为以[根规格](../../../openspec/README.md)和各语言公开入口为准，业务字段、阶段名称和 SQL 方言由应用定义。

## 3.1 四类 channel 与 SDK 入口

| 类型 | 当前执行结构 | 输入与结果 |
|---|---|---|
| generation | 直接模型请求及输出校验，不创建 conversation/turn，不运行工具 | 一个 session 接纳一个外部业务输入；只公开校验后的结果 |
| workflow | 程序通过已保存 checkpoint 推进，按需直接请求或创建调查 conversation | 初始输入一次；rewind 后用新的 requestId 显式 continuation，进度与结果来自已提交事实 |
| interactive | 持续主 conversation，每项 followUp 独立开启 turn，忙时有界排队 | 当前分支历史、正文/reasoning 流、工具活动与每轮结果 |
| loop | 同一 session 保存固定间隔调度，每轮执行独立 workflow | 首次外部输入启动，后续由运行时接纳；轮次不重叠、不补跑、不自动继承前轮历史 |

四类都使用持久接纳、当前授权、原期限和显式恢复。generation 不因全局注册工具而获得工具循环；workflow 不创建占位主 conversation，程序规划与报告可使用无工具直接请求。

### 普通配置与工具选择

公开装配以 TypeScript 拼写说明，Python/Rust 使用各自惯用名称：

| 位置 | 当前含义 |
|---|---|
| server.registeredTools | 注册用户 native/MCP 工具的定义与执行函数；注册不等于授权 |
| channel.tools | channel 的用户工具上限；省略为无用户工具 |
| conversation.tools | 省略继承 channel 上限，显式空集合禁用用户工具，显式列表取交集 |
| workflow/loop execute.configurations | 程序按 configurationKey 选择的具名普通模型配置 |
| interactive.conversation | 主 conversation 的普通配置 |
| delegation.targets | 模型可创建的具名子 conversation 配置，与 execute.configurations 的选择范围分开 |

同一有效用户工具集合用于模型 schema 和实际执行，没有独立 role 实例或 modelTools 权限层。子项与 channel 上限求交，不与父 conversation 自己选用的工具求交；材料读取另外核对原来源及当前 read 权限。内置 end 和 conversation_* 按调查、归属与代数注入；read_artifact 须在 channel.tools 中显式启用，不由用户注册覆盖。

普通 ConversationConfig 当前包含 model、instructions、sampling、context、可选 tools 和调查 end schema。固定知识通过 channel.knowledge 提供；允许宿主公开选择时使用 channel.configuration，技能目录材料通过 configuration.knowledge 选择并冻结。当前没有 channel.skills、preloadSkills、load_skill、communication 或 permissionClassification 配置；这些目标不能作为可复制的装配 API。

### 当前流程接口

workflow/loop 的 execute 提供 initial(input)、advance(checkpoint, context) 和可选 progress(checkpoint)。initial、parseInput 及已经提交的解析结果不会在恢复时重复执行；advance 从已保存 checkpoint 重新进入，不恢复进程调用栈。

| context 操作 | 作用 |
|---|---|
| request(key, configurationKey, material) | 创建或读取一次无工具模型请求 |
| investigate(key, configurationKey, material, deadlineAt?) | 创建或读取有独立历史的单 turn 调查 |
| toolFacts / readToolValue | 按真实 conversation/调查引用只读访问已提交工具事实与大值分片 |
| save(checkpoint) | 当前请求/调查已收尾且结果已处理后保存下一位置 |
| finish(candidate) | 保存候选，经 readOutput 校验后提交业务结果 |

稳定 key 固定调用类型、配置、材料及期限；同 key 冲突明确拒绝，重试读取原记录。调查必须定义 end schema，由 SDK 注入 end 工具；有效 end 保存候选和配对回执后完成调查。普通正文 stop 漏掉 end 时在原调查和原预算内纠正，不额外采样结束语。模型工具错误、外部结果未知、解析或输出校验失败都不能包装成已完成证据。

同一 advance 通过宿主原生异步组合等待不同稳定 key 调查的 S7 合同与实施状态见[并行调查设计](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s7-investigations.md)。各调查保留独立 conversation、turn 和额度，Session 从最新 checkpoint 按 key 串行合并；save/finish 只在本次调查全部返回后提交，最后宿主回调后仍须复查资格，不新增 launch 或调查并发配置。

工具批次缺省串行；S6 的宿主声明 `limits.maxConcurrentTools` 允许同一 conversation 的连续普通工具有界分组并行，原序回执全配对后才推进下一组，系统调用保持串行边界，不接受输入侧 parallel:true。上限随原 session 固定，child 沿所属 channel 读取，generation 不支持；三语言实施与验收状态见[工具批并行设计](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s6-tools.md)。不同 conversation 的模型/工具可以并发，原工具额度、当前授权及原期限继续生效。工具副作用与 Journal 无法原子提交；replay 声明不推导并行安全性，也不承诺远端恰好一次。

### 委派、等待与交互

delegation 固定 targets、maxGeneration、maxChildren，按场景注入 conversation_create、conversation_observe、conversation_cancel、conversation_message。create 立即返回身份与原 ID 的等待参数；observe(wait:true) 等待同输入、同归属树内目标的状态变化，多个 ID 为 wait-any；自等和显式/隐式等待环拒绝为 wait-deadlock。cancel 只允许当前 turn 的直接 child；ask 使用目标闭合快照做一次无工具问答，send 持久接纳内部补充消息。关闭保留检查点，宿主显式恢复原调用，不新建等待 task 或 synthetic turn。

interactive 的 followUp 队列通过可选正安全整数 maxQueuedInputs 约束容量，省略不限。SDK 已提供事务化 interruptAndSend，按 queue 参数判断同批留下的排队输入，满容量 preserve 拒绝且不停止原 turn，discard 可同批释放旧队列并接纳新输入。S5 已交付 steer：原 submit 接纳，主 step 纳入同一 turn，共享结果与原额度，未纳入项在终态批回到 next-turn；手动压缩仍未交付。HTTP capabilities 由应用适配层按实际 SDK 能力装配，不能声明 input 开关启用尚未实现的能力。不同外部输入不自动合并为一个 turn；内部 send 在安全边界消费，不能冒充用户输入或授权。

### 冻结与接入

session 创建时保存配置、工具定义、provider/model 与 implementationHash；新输入固定其绑定及允许的默认选择。查询不自动 resume。implementation 不可用时阻止业务执行，已保存结果仍按当前 read 权限读取；interactive 仅在安全边界通过显式 rebind 接受新实现，旧请求、来源和用量保留原绑定，workflow checkpoint 不自动迁移。

进度通过 find_input(requestId).progress 读取完成前后已保存的投影；latestInput 只表示最近一项，不作为稳定索引。activity/watch 提供原 conversation、请求、工具及内容 delta，不把内部 Journal 当公共 API。完整 HTTP 入口见[第 2 章](02-api.md)，原生配置及可执行示例见[TypeScript](../../../typescript/README.md)、[Python](../../../python/README.md)、[Rust](../../../rust/README.md)。

## 3.2 告警研判：动态计划 workflow

动态计划机制为 P2 独立增量，P1 先实现固定程序流程。下述告警输入输出、判定类别及具体调查配置属于 [D-02 待确认项](../../prd/deferred-decisions.md)，可用 fixture 验证技术接线，不直接对外发布业务 schema。

### 输入、输出和拼装

输入为告警标识及必要字段。模型先制定调查计划，再在每个阶段内进行“观察、查询、判断”的 ReAct 调查，最后汇总报告。程序约束计划范围、阶段推进、预算和输出；处理中不接纳外部补充输入。需要人机持续协作时使用 interactive channel，而不是给 workflow 临时加入输入队列。

报告需要表达行为、判断、建议、证据引用和缺口；具体字段及枚举由业务确认。这里不提前冻结领域类型。

行为、威胁判断和建议分别记录，不因为“不需处置”就把扫描改称正常访问。behavior 使用 channel 定义的稳定类别名，readOutput 校验类别，不以 summary 的自由措辞作一致性判断。recommendedAction 只表达业务建议，不执行处置，也不授予封禁权限。证据不足时不得给出无依据的确定判断；未知、未查询和已确认不存在须在依据中区分。版本信息由服务响应提供，模型不填写 contentVersion。

应用装配规划、调查、报告三个职责，明确允许的材料与只读取证工具，并设置阶段数和修订次数上限。SDK 不内置安全产品的客户端或领域报告类型。

planner 和 reporter 不配置工具；investigator 可以使用获授权的只读取证和委派工具。三者只是本流程的配置键：planner/reporter 用于直接请求，只有 investigator 实例化为 conversation。它们不是 channel 类型或独立角色服务。部署同时配置每次输入截止时间、阶段执行时限、模型轮次、工具调用及子对话数量上限，不能只靠阶段数约束循环。planner 只根据已固定材料规划；发现缺失证据时将查询放入调查阶段。

报告最终文本为单个 JSON 对象，拒绝围栏、前后解释或多个 JSON 值，不自动修补。行为、威胁判断和建议分别记录；证据不足返回 insufficient-evidence，建议不执行实际处置。

### 计划与阶段

计划保存 version 和有序 stages。阶段包含服务分配的稳定 id、title、objective、completionCriteria。初始候选由模型填写后三项，服务在提交计划时分配 ID；模型不生成内部执行 ID。objective 与 completionCriteria 是调查说明，不是可执行条件语言。程序检查字段、数量、引用及明确可验证的业务范围；实际工具权限仍由调用边界保证，不能声称文字检查证明调查充分或语义安全。初始计划必须有 1 至 maxStages 个阶段，不含可执行代码、endpoint 或权限配置；不合格则失败，不进入规划修复循环。

阶段依次执行，公开状态为 pending、working、completed、failed 或 cancelled。成功阶段结果包含结论、evidenceIds 和 missingEvidence；证据不足可以是正常完成的结论。工具故障由调查对话按既有规则判断是否可继续；调查 turn 失败或最终结果不合格则流程失败；调查 turn 取消时按其真实取消原因结束流程，不统一改写为 failed。失败或取消时尚未执行的阶段标记 cancelled，未完成阶段不得计入完成数。

每个阶段使用独立调查子对话，接收原告警、当前阶段目标、必要的已完成结论及授权证据引用，不复制所有历史。阶段内可以多轮调用工具或并行委派；阶段之间首版不并行。子对话 turn 的 completed 只表示回答已生成，流程仍要校验阶段结果及其证据引用。阶段结论与 completed 状态在同一 commit 保存，之后才通知前端。evidenceIds 引用本输入已提交的工具结果 entry 或随输入固定的材料项，引用粒度不足时附已存附件中的定位；委派结果需带回这些来源引用，不能只有一段无法核验的总结。入口通过 session 读取对应记录并校验归属、存在性和当前授权，ID 存在不代表结论语义正确；最终报告只引用已核验的材料，不增加独立证据数据库。readOutput 负责报告字段校验；入口在 finish 中对解析后的 evidenceIds 再执行上述记录检查，两项均通过才提交业务成功，不要求同步校验函数自行访问存储。

阶段调查的最终结果使用固定结构：

阶段结果包括结论、证据引用和缺口；需要改计划时，另外给出原因及剩余阶段的目标与完成条件。仅原样保留的未开始阶段沿用原 ID。此结果供程序采用，不直接作为最终业务输出。

只有发现需要调整后续调查的证据时，investigator 才随阶段结论提出 planChange；未提供即沿用原计划。它获得当前计划与剩余修订额度，但不能自己提交计划。入口先校验阶段结果和候选后缀，再在一个 commit 中保存阶段完成、新计划（如有）、修订次数及下一检查点。该提交必须晚于当前阶段及所属子工作的收尾。首版不在每个阶段后额外调用 planner，不增加额外复核调用或决策子对话。

planChange 只包含未开始的剩余后缀。原样保留项沿用原 ID；修改目标、完成条件或名称的项视为新阶段，不携带旧 ID；新 ID 由服务分配。引用已完成、已删除或未知的 ID、重复 ID 均拒绝。已完成前缀不从模型候选重建，不能改写；需复查时新增阶段并在 reason 中说明，原结论保留。空后缀表示没有剩余调查；被删项仍在旧计划版本中。

maxStages 限制“已完成阶段数 + 当前及未开始阶段数”，因此实际执行次数也不超过该上限；不按已删除的候选阶段扣减执行名额。maxPlanRevisions 限制成功修订次数，实际不变的候选不算修订、不增加版本。maxStages 为正整数，maxPlanRevisions 为非负整数，初始化校验并锁定。初始规划一次、每个阶段一次调查、最后一次汇总构成有限流程，阶段内部还有独立调用限制。达到修订上限后不能改变剩余计划，违规候选作为阶段输出错误终结流程，不静默执行。计划变化不延长期限或重置已消耗额度。

提交时核对阶段开始时保存的 planVersion、stageId、原检查点及 invocation 资格，服务递增版本。校验失败时原计划与已完成前缀不变，当前阶段失败，候选回答保留供诊断；不部分应用“合法的几项”。崩溃后重新校验已经提交的同一 StageResult，不另请求修订建议。

前端展示“已完成 2 / 4 阶段”和当前计划版本；修订后分母可以变化。阶段数不是耗时比例，不生成百分比。规划和汇总作为流程活动显示，不计入调查阶段分母；计划修订在阶段完成提交中体现，不显示虚假的独立执行阶段。

### 顶层上下文与程序控制

workflow 的整体上下文是原 submission、当前计划、已完成阶段结论、证据、缺口和最终结果，保存在 session 的流程检查点中。没有主 conversation、通用 task 或流程 turn，不再复制一套聊天版计划。只有调查需要持续上下文；planner/reporter 各一次无工具模型请求，由程序提供必要材料。

程序为下一阶段选择原告警、共同背景、已采用结论与证据，最后是本阶段目标和完成条件。材料创建时固定，不在每次模型调用前改写。调查按第 15 章追加历史和经验，计划修订只影响后续阶段；ask/send/摘要不能改写流程位置或计划。生命周期仅通过 create/observe/cancel 管理，结果问询和材料补充复用 ask/send；生命周期等待不采样、不轮询，也不自动创建完成通知 turn。局部结果先校验且工作收尾才采用。

### 检查点与恢复

| 检查点 | 实际工作与持久事实 |
|---|---|
| plan | request("plan", planner, material)，保存冻结请求/结果；校验初始计划，同批保存计划与下一位置 |
| investigate | investigate("stage." + stageId, investigator, material, deadlineAt)，同批创建 child、输入和初始 turn；等待其结果与收尾，校验结论/修订后同批更新计划及位置 |
| report | request("report", reporter, material)，只使用已提交且可读的计划、结论和证据，保存报告候选 |
| finish | 读取已保存报告，readOutput 与证据校验通过后提交业务结果，不再请求模型 |

阶段 child 的稳定键为 (原 submissionId, stageId)，保存开始时的 planVersion、固定材料及绝对期限。恢复先查原键；已有阶段不重新创建，模型和工具按原 turn 继续。单次请求同样按原 key 找已保存 payload/结果，不从程序第一行重新规划。检查点只引用当前调查或请求，不保存另一份完整 child 索引。

阶段结果和后缀修订校验通过后，在一个 commit 保存阶段完成、计划版本与下一位置；重启复核已保存 StageResult，不另生成修订建议。工具和模型返回但未保存可能再次请求，遵守各自恢复条件，不承诺外部恰好一次。已保存来源使用原内容或不可变附件，不重新查取变化后的证据替代。

内部调查完成不等于外部完成。调查失败/取消按对应原因结束流程，取消尚未完成后代，收尾后才提交终态；迟到结果不能推进计划。失败阶段和未执行后缀由已保存计划及停止记录投影，完成数只统计真正提交完成的阶段。恢复核对流程代码与锁定配置，读取旧结果不加载新版本业务逻辑。

### 最小调用

```text
PUT  /channels/alert-analysis/sessions/<uuid>  {}
POST /channels/alert-analysis/sessions/<uuid>/inputs
     {"requestId":"alert-42","content":{"alertId":"42"}}
GET  /channels/alert-analysis/sessions/<uuid>/inputs/alert-42/events
```

SSE 首先返回当前计划及阶段快照，之后发送计划变化、阶段变化和最终结果。初始计划尚未提交时 plan 缺省、活动为 plan，前端显示“制定计划”，不预填阶段总数。第 2 次不同 requestId 的 POST 返回冲突，同一 ID 的重试返回原凭据。

## 3.3 自然语言生成 SQL

无工具的一次生成边界用于 P0；本节的 SQL 业务形状、方言和知识来源为 [D-03 待确认项](../../prd/deferred-decisions.md)。

### 拼装

应用选择无工具生成，预装已批准的 schema 与 SQL 约定，提供输入转换和输出校验。模型返回 SQL 不意味着服务器执行了 SQL。

`sqlGeneration` 的固定指令规定 SQL 方言、数据使用边界和 `{sql}` 输出格式，不配置额外思考或验证轮次。固定数据集说明排在问题前；调用方提供或按本次输入选择的局部 schema 属于本次材料，随输入或准备结果保存，不写入公共指令，也不为排序改写已接纳输入。模型没有数据库连接、shell 或查询工具。知识过大时由服务选择相关结构，不为缓存发送全部数据库知识或开放任意文件读取。缓存键共享须满足第 8.2 节的全部条件，不复用业务结果。

### 正常路径

HTTP 保存 submission 及 renderInput 结果，单次生成直接准备受控模型请求。readOutput 校验候选后，同批保存原回答、业务 output 与处理终态；失败保留候选供诊断，不返回成功。GET/SSE 读取已保存 output，不创建会话上下文或 turn 来包裹一次请求。

示例输出为 `{ "sql": "..." }`，不作为已确认的业务合同。对应示例的 `parseSqlOutput` 验证字段、非空和长度；实际方言及校验规则确认后由 readOutput 实施。endpoint 原生结构化输出仍为待定。

这里“生成符合要求的 SQL”不等于已经证明语句可执行。首版不访问数据库，也不宣称仅靠字符串检查可以证明 SQL 安全或语义正确。如果调用方要求强制限制为某类语法，应另行选择对应方言的解析器并记录依赖理由，不能用正则模拟完整 SQL 解析。

无工具时正常路径只有一次成功的模型生成，不配置修复、反思或委派对话。网络失败可能触发有界重试；这与业务推理轮次不同。格式不符返回错误，不把半成品作为成功结果。

### 最小调用

```text
PUT  /channels/nl2sql/sessions/<uuid>  {}
POST /channels/nl2sql/sessions/<uuid>/inputs
     {"requestId":"q-1","content":"统计过去七天每天的告警数量"}
GET  /channels/nl2sql/sessions/<uuid>/inputs/q-1
```

## 3.4 交互式威胁狩猎

P2 先实现 followUp、队列和正文流，插入/打断等按独立增量开启。本节的具体工具、报告及页面操作属于 [D-05 待确认项](../../prd/deferred-decisions.md)。

### 拼装

应用为主对话选择只读调查能力，分别声明排队、steer、interrupt 的开放范围。委派和手动压缩是独立待交付能力，不能因为设计中出现就作为当前可用配置。

`huntingConversation` 的指令规定调查范围、证据引用格式和证据不足时的表达方式；选择只读查询及委派工具，不加载响应处置工具。委派目标的对话配置在启动时注册。委派工具只接受上述名称和任务材料，不接受模型提交任意系统提示、MCP 地址或权限配置。

### 正常路径

例如先接纳 q-1 调查主机 A，再把 q-2 排入下一轮。已开启 steer 时，q-3 可以绑定当前 turn，在安全边界纳入；只有用户另行发出明确中断请求，才停止当前调用并继续处理 q-3。具体调用写法见各语言开发指南。

q-1 启动 turn；q-2 等下一 turn；q-3 若在目标仍活动时接纳，先绑定当前 turn。没有 interrupt 则等安全边界插入；显式 interrupt 有效时收尾当前调用后插入。q-1 与纳入后的 q-3 查询同一结果，q-2 不提前取得该答案。目标已结束或 q-3 已使用时首次中断冲突，不把新指令改投下一轮。这里每次操作独立，不要求前端总是依次调用两种补充方式；默认输入、第二次 Enter 的例子见第 2.3 节。

主对话可以将终端证据和身份信息分别委派给两个子对话。两者拥有独立上下文，创建立即返回身份；父级或同树对话用 observe 读取活动摘要，或等待至少一个指定目标终结/收到内部消息，接纳时拒绝与显式等待和父子收尾形成环的依赖。cancel 只控制原 turn 的直接 child。observe 不返回调查正文；结果问询复用 ask，从活动目标或已终结目标的闭合快照取得有限回答。wait=true 挂起原 ToolCall，不发起新模型请求、不轮询模型、不占模型或外部工具许可；完成后只恢复该 ToolCall，不自动追加通知输入或启动模型轮次。HTTP 后续输入只进入主对话，按显式模式投递；子对话初始材料在创建时固定。配置 delegation 时，ask/send 按第 12 章工作，不改变外部 requestId 或原期限。

### 最小调用

```text
PUT  /channels/threat-hunting/sessions/<uuid>  {}
POST /channels/threat-hunting/sessions/<uuid>/inputs
     {"requestId":"q-1","content":"调查主机 A 的异常登录"}
GET  /channels/threat-hunting/sessions/<uuid>/inputs/q-1/events
POST /channels/threat-hunting/sessions/<uuid>/inputs
     {"requestId":"q-2","content":"同时关注关联账号","mode":"followUp"}
```

输入与 SSE 使用不同请求。关闭 SSE 后重新连接，不创建新 session，也不重新提交调查任务。

需要结构化调查报告时，channel 的 readOutput 按行为、判断、建议、证据和缺失材料检查结果；不把这一业务结构加入 core 的通用消息类型，也不套用到 NL2SQL。人工反馈单独关联某个 requestId；修正当前调查走新输入及明确的插入/中断控制，反馈记录不注入活动的主/子对话。

## 3.5 固定间隔 loop

本节为 [L-01 至 L-05](../../prd/loop.md) 的设计合同，已实现的技术范围见[开发记录](../../development.md)。loop 适合周期性复核等长期服务。每轮是有限 workflow，下一轮由时间触发，不等待用户提问，也不让模型决定是否永久继续。领域输入、数据源、专用依赖和归档由应用装配，不属于 core。

### 配置和启动

loop 定义沿用 workflow 配置，只增加必填 `intervalMs`（正安全整数，单位毫秒）。每轮有独立有限 deadline；调用和阶段限额沿用 workflow 的请求、调查与检查点范围，不累积为整个 loop 的额度。初始检查点、角色、进度及输出校验沿用 workflow；流程推进上下文提供只读 `scheduledAt`，表示本轮所属的固定时间点，恢复不重新计算它。无需另包一份 workflow channel 或设置重复的调度类型。

应用提供有限 workflow、固定间隔、输入输出校验与本轮的模型/工具额度。例如每小时复核一次，每轮最长十分钟；这些数字是应用配置示例，不是 core 的默认业务规则。

示例只展示应用如何装配通用 loop，不冻结领域 schema。应用流程负责取得证据并调用归档工具；需要确认归档完成时，应保存并校验工具回执。所有外部 I/O 仍通过现有工具入口，不能放进定时回调、initial、progress 或 readOutput。数据源、查询窗口、去重与输出形状由应用决定，见 D-07。

创建 session 仅锁定配置。首次 `session.submit({requestId, content})` 经当前授权后，同批保存原输入及解析结果、调度起点、第一轮流程检查点，随后立即执行。该外部输入本身就是第一轮 submission，不额外创建“启动任务”。相同 ID 重试只返回原输入；第二个外部输入返回 409，不接受 followUp、steer、interrupt 或中途改配置。

后续每轮由服务生成独立 submissionId/requestId，沿用首次保存的业务输入，记录可信来源 `schedule` 及 scheduledAt；不重新 parseInput，不伪造用户再次提交。首次输入来源为 `external`，也保存 scheduledAt。来源由服务确认，HTTP 正文不能指定。外部首次 requestId 保留 `loop-` 前缀给服务生成的 ID，例如 `loop-<scheduledAt>`；该前缀在 loop 首次外部接纳时拒绝，其他类型的 ID 规则不变。对已有自动输入 ID 的 POST 仍只按当前读取权限返回原记录。

### 固定节拍与单轮执行

首次接纳时间为 `anchorAt`，也是第一轮 scheduledAt；后续时间点为 `anchorAt + n × intervalMs`，n 为正整数。时间使用 UTC 毫秒，不解释 cron、自然日或时区。定时器只是唤醒提示，实际接纳仍检查持久 nextAt、当前时间、权限、停止和是否有未收尾轮。

授权等待期间可能再次跨过时间点，实际提交按当时的时间选择最近已到点；时钟回拨到 nextAt 之前则继续等待，不提前执行。nextAt 的推进必须是可精确表示的毫秒时间，超出安全整数范围时拒绝启动或阻塞后续调度，不能靠溢出的定时器连续触发。

| 情况 | 处理 |
|---|---|
| 空闲且到达 nextAt | 接纳该时间点的一轮，再启动流程 |
| 正常进程的唤醒迟到，已经跨过多个时间点 | 只取不晚于当前时间的最近时间点，更早的点跳过；不积压补跑 |
| 上一轮仍在执行、blocked 或收尾 | 不创建新输入，不重叠；本轮收尾后取严格晚于收尾时间的下一个固定时间点 |
| 已启动的调度在进程恢复时没有活动轮 | 跳过恢复时已到的所有时间点，等待严格晚于恢复时间的下一个点；不立即补跑；尚未首次提交的 session 保持 idle |
| 时钟向前调整 | 按上述迟到/恢复规则跳过旧时间点，不重复已接纳的点 |
| 时钟向后调整 | 保留持久 nextAt，不重选较早时间点；尚未到期继续等待 |

例如 10:00 启动、间隔一小时，本轮 11:20 才收尾，下一轮为 12:00；11:00 不形成一条排队输入。若空闲服务在 12:10 恢复，则等待 13:00。nextAt 始终只前进；已保存的更晚位置不能因时钟回拨或重复 resume 被退回。

同一 session 至多一个尚未全部收尾的流程。每轮都有独立期限、预算、流程检查点和必要的 conversation，单轮调查仍按第 3.1 节的 request/investigate/save/finish 推进。流程 key 的范围是 `(submissionId, key)`，同名阶段不能读到前一轮结果。轮次不是 turn，也不增加 run、task 或单独的轮次实例。

新轮从固定指令、知识和该轮材料开始。旧对话、摘要、证据及结果不自动加入；需要历史时，通过获准工具显式读取并保存来源。每轮采用时仍检查当前权限，缓存命中也不能替代授权。压缩仅处理本轮某个调查的历史，不负责滚动保存跨轮记忆。

### 持久化与竞争

调度与各轮事实共用 session 的 main.jsonl 和 commitSeq。调度仅需首次输入引用、anchorAt、nextAt、活动 submission 引用及停止/阻塞事实；intervalMs、指令和工具来自锁定配置。不维护另一份轮次列表，历史由 submissions 投影。

首次启动或后续触发都在同一提交中保存本轮身份、scheduledAt、输入来源、有限 deadlineAt、初始流程检查点、活动引用及下一时间点。先保存再执行；同一时间点只能接纳一次。截止时间从实际 acceptedAt 计算，scheduledAt 只标识时间点，不替代期限；重试和恢复不延长期限。恢复已有初始检查点不重新执行 initial；未提交的纯初始化可以重新计算。

首次外部接纳的 parseInput/initial 失败则拒绝输入，不启用调度。后续触发的 initial 失败则保存调度阻塞原因，不留下半初始化轮、不立即重试；宿主修复并 resume 后按空闲恢复规则跳过已到时间点。业务初始化失败不能成为无界定时重试。

流程完成及所属工作全部收尾后，同批保存本轮终态、terminalAt、清除活动引用并将 nextAt 推进到允许的未来时间点。检查点、请求、工具和 child 都保留本轮归属；旧回调只能提交原位置，不能在新轮采用迟到结果。写入不明时停止派发，重新读取完整提交决定继续或收尾。

普通模型错误、输出校验失败或本轮到期，在有限收尾后等待下一固定时间点，不立即重试整个流程。下一轮是新输入，不是失败轮的重试。外部副作用仍可能在本地结束后继续，串行只保证本服务不同时监督两轮；归档工具必须处理自己的去重，不能用定时器或新 requestId 证明外部恰好一次。

### 权限、停止和恢复

调度使用 session 的可信 owner 与锁定范围，不保存一张永久授权票据。每次接纳新轮、派发请求/工具及结果交付都检查当前权限；本轮只使用自己的材料来源，不因同属一个 session 获得历史证据的访问权。后续主动读取旧归档时另查该材料权限。对外读取某轮结果按该轮来源完整检查，禁止裁剪后冒充完整结果。

授权不明、确认撤权或实现不可用均阻止未来触发，调度显示 blocked，不自动轮询权限。活动轮遵循第 5.5 节：运行中确认撤权则失败收尾；恢复时条件不足则 blocked，原期限继续。宿主显式 resume 重新检查；已失败或取消的轮不会复活，可继续的原轮沿检查点恢复，没有活动轮则等下一未来时间点。某轮因 deadline 先结束，也不能绕过已经发现的调度授权阻塞。

`session.cancel()`（loop 缺省 `scope=session`）/ `POST .../cancellations {}` 持久停止整个 loop，包括未来触发；即使当前空闲或尚未首次提交，也须保存停止事实。取消与接纳使用同一提交边界：接纳先提交则本轮进入收尾，取消先提交则不创建新轮。若本轮成功已提交，保留原成功，仍停止未来触发。全部本地工作有限退出后才确认停止，不删除历史。会话级取消后不接纳新的启动输入，resume 也不重新启用；需要再次开始则创建新 session。SDK 显式 `scope=current-turn` 只结束当前未收尾轮，不停止未来调度；没有当前轮时返回无取消目标。会话级取消回执固定为 `{sessionId,status:"stopped",cancelRequested:true}`，轮结果仍从原 Submission 读取。

当前原生 SDK 已实现两种 scope 的调度分工；会话级回执及未首次提交的持久停止仍待补齐，见 [收敛台账](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。上文描述共同合同的目标行为。

session.close、服务关闭或进程中断只停止本地定时器和调用，保留调度；旧句柄及迟到唤醒失效。启动恢复先处理已保存停止和本轮到期，再检查实现、配置与权限。重复恢复不会重置 nextAt 或产生第二个定时器；运行中的正常恢复调用不跳过原定时点。等待、blocked 均不占用模型/工具并发许可。

整个 loop session 使用同一份配置和实现标识。新轮不解析 latest，不自动采用新提示词、间隔或模型；相关实现已改变时恢复受阻。切换版本须先停止旧 session，再创建新的；本增量不实现热更新或多版本执行。

### 查询和进度

loop 的 queue、steer、interrupt、textStream、manualCompact 均为 false。session 视图增加 `loop: {status, intervalMs, nextAt?, reason?}`；status 从现有调度及活动引用投影为 idle、waiting、working、blocked、stopping 或 stopped，不再持久保存一套视图状态，reason 只返回安全原因码。取消收尾优先显示 stopping，收尾后 stopped；没有取消时，恢复或授权受阻显示 blocked，其余按活动轮/定时等待投影。idle 表示尚未首次提交；nextAt 仅在 waiting 返回实际下一触发时间，blocked 时不把一个旧时间显示为承诺。active 表示本轮仍未收尾，不表示长期调度是否启用；session.cancelRequested 来自调度的持久取消事实，各 input 的取消状态仍来自各自处理。

inputs 列表包含首次外部输入与后续定时输入，按接纳顺序分页；loop 输入视图增加 source、scheduledAt 和 deadlineAt。latestInput 是最近一轮，完成后的 output 不代表整个 loop 已停止。读取列表逐项按相应轮检查权限，未经授权的正文不进入结果；调度状态和输入视图的交付规则见第 2 章。

```text
PUT  /channels/periodic-review/sessions/<uuid>  {}
POST /channels/periodic-review/sessions/<uuid>/inputs
     {"requestId":"start-1","content":"复核指定范围"}
GET  /channels/periodic-review/sessions/<uuid>
GET  /channels/periodic-review/sessions/<uuid>/inputs
GET  /channels/periodic-review/sessions/<uuid>/inputs/<requestId>/events
POST /channels/periodic-review/sessions/<uuid>/cancellations  {}
```

wait/SSE 只跟随指定输入，输出采用 workflow 的已保存阶段进度及最终结果，不交付内部模型正文。它们在该轮结束后返回或关流，不等待永久循环结束。调用方轮询 session/inputs 发现新轮，再选择原输入观察；不增加 loop 专用 SSE 或调度资源。刷新、读取和重连均不触发下一轮。

SSE 在异步重新认证之后，按所观察输入重新检查该轮的来源权限，包括心跳。不能用当前轮或仅有调度元数据的读取权代替历史轮的检查。
