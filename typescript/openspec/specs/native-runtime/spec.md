# native-runtime Specification

## Purpose

规定 Solaris TypeScript SDK 的原生实现约束:存储引擎与提交顺序、事件循环与生命周期边界、模型协议适配、错误映射、依赖与打包边界、记录解释层与模块落点。共同功能、公开 API 字段、幂等、授权、停止、冻结请求和恢复语义由根 OpenSpec 规定;本规格只说明 TypeScript/Node.js 如何兑现它们,链接[根共享规格](../../../../openspec/specs/),不复制行为条款,也不另行定义公开行为。

本规格按语言分层引用:[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)(原生边界与版本)、[session-service](../../../../openspec/specs/session-service/spec.md)(接纳、恢复、卷独占)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `typescript/src/`(ESM,包入口 `src/index.ts`,构建产物在 `dist/src/`)。本规格的每条约束都以该树中现有模块为落点并可在其中核对。重写后从零生长的包只实现了进程内 SDK:HTTP/SSE 交付、认证与部署归使用方,`typescript/` 不含 http/skill/adapters 目录。MCP 工具源已交付并在 `src/core/tool/mcp.ts` 内以动态 `import()` 加载可选 peer 依赖(见「MCP 工具源的模块落点」)。根合同已规定而当前未实现的能力(input/message/preview 的 watch 接线、压缩触发与采用提交)没有 TypeScript 实现约束落点,因此不在本规格登记。skills 私有快照的扫描与发送副本落在 `session/skills.ts` 与 `core/model/skillText.ts`,公开行为仍以根合同为准。channel rebind 与实现身份 hash 已随 close-contract-gaps C 落地(见「实现指纹与显式 rebind 的模块落点」),它们的缺口由根合同与[实现矩阵](../../../../docs/implementation-matrix.md)记录,不因本文件存在而被视为已交付。

开发中的提交者能力由 `session/` 接纳，`core/execution/interactive/turn.ts` 绑定冻结请求，`core/tool/batch.ts` 在工具出站前提供执行资格检查。MCP 策略由 `definitions/mcpTool.ts` 按来源装配。 [根变更](../../../../openspec/changes/2026-11-19-tool-submitter/design.md)

## Requirements

### Requirement: 已提交活动观察由Session持有

`session/watch.ts` SHALL 为 `Session.watch({conversationId?})` 提供有界活动观察；Session 唯一拥有注册表和成功提交通知，Journal 不反向依赖 Session。`session.ts::commitChanges` SHALL 覆盖原业务／attempt／generation／rewind 成功写入旁路，保持原批粒度、timeline 装饰及 append→apply→句柄登记顺序。通知只携原 seq、原序 changed IDs 和通过 `activity.ts::captureActivityRuntime` 固定的普通运行摘要，消费按原 seq 恢复完整物理 owner 与固定 branch 后交给 surface。

scope 在注册前规范化为普通 scalar 或待交付形状错误，随后重核生命周期；登记及初始 seq／owner／branch／runtime 捕获在无宿主回调同步段完成。双 metadata read、原 owner 和当前主体、单 next、32 含初始与组内项的通知预算，以及 return／close／溢出优先级链接根 [原生观察设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-watch.md)。当前实际交付的失败只抛一次，随后 done；close／overflow 的排队原因留待 pending 或下次 next 消费一次。活动 `partials` 显式为空，request scope、工具事件、消息与真实预览分别验收，不从已存在类型推断交付。

#### Scenario: 观察只消费已提交批次
- **WHEN** 一个业务批次成功提交并唤醒活动观察者
- **THEN** 通知只携原 seq、原序 changed IDs 与固定运行摘要；Journal 不反向依赖 Session，关闭或缓冲溢出只结束观察一次

### Requirement: 直接request生产者传递实际frozen响应引用

TypeScript SHALL 由 `core/execution/workflow/request.sampleDirect` 在原 succeededAttempt 的宿主时钟返回后，从最新 checkpoint 绑定 canonical inputRef，并把这一次实际 `frozen.requestRef` 交纯 `records/checkpoint.withRequest`。原 Session commitSample 的最终资格与单批采用 SHALL 同时保存 request.result、succeeded attempt及完整逻辑cache；私有类型 RequestEntry 的可选 responseRef 只表达原引用，未传引用的旧纯调用保持原形状。停止、业务拒绝、正文故障、继承与去重语义链接根[F11 缓存合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#直接-request-缓存的引用与检查点归属)，协议字段和相等正文不得决定引用，不新增成功批或progress求值。

#### Scenario: 直接采样采用实际冻结引用
- **WHEN** workflow 直接采样拿到宿主时钟后的 succeeded attempt
- **THEN** checkpoint 写入的 inputRef 与 requestRef 来自本次实际冻结请求，相等正文或 provider 同名字段不参与决定

### Requirement: 显式主turn终态引用由storage可逆编码

TypeScript SHALL 在私有 `storage/newresponse.ts` 中核显式 turn.responseRef 的原purpose=answer、主conversation key/CID、turn/input身份及完整canonical result，物理只省output，冷开先canonical后还原output。身份、正文与完整损坏尾语义链接根[F11 主终态合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#主对话纯文本终态的显式引用)。整candidate校验在任何正文I/O前完成；不要求配对assistant存在、不从相等文字猜引用，无引用及深层业务JSON保持原表示。实际主普通回答 SHALL 由 `core/execution/interactive.accept` 消费已采用DispatchResult的真实ref及独立完整blocks，过原readyToFinish与Session settle的claim/live/seq重建最终门后，同批追加assistant、纯completed turn及原queued promotion。内部TurnOutcome.response不进入公开turnView；structured end、generation与host finish不推断plain引用。父代六codec目标673项通过，物理夹具保无引用及深层opaque，第一层显式坏turn引用仍原子拒写。

#### Scenario: 冷开还原主终态正文
- **WHEN** interactive 普通回答以显式 turn.responseRef 提交，随后冷开读取
- **THEN** storage 在正文 I/O 前校验原归属，冷开先还原 canonical 再还原 output；第一层坏引用整批拒写

### Requirement: 显式直接缓存引用由storage核固定继承成员

TypeScript SHALL 在私有 `storage/newresponse.ts` 中解释 workflow.requests 第一层显式 responseRef，复用 canonical result 并核 direct 原归属、checkpoint 当前input与loop轮身份。跨input SHALL 单向调用纯records/timeline.checkedTimeline/visible，把精确head的祖先seq集合及untilSeq交由Journal传入的必需只读snapshot回调；只接受同stable key完整逻辑JSON条目，不借latest singleton或连续区间推断。具体身份、legacy与错误语义链接根[F11 缓存合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#直接-request-缓存的引用与检查点归属)。整批纯校验先于正文I/O，物理只省text，冷开先canonical再还原cache并保持changes原序；不引入Session依赖或新账本，不在codec补生产引用。

#### Scenario: 跨 input 缓存只认固定祖先
- **WHEN** workflow.requests 引用另一 input 的缓存，精确 head 的祖先集合外或 stable key 不符
- **THEN** 该引用被拒绝或回退 dense，不按 latest singleton 或连续区间猜缓存；合法引用冷开保持原 changes 顺序

### Requirement: 调查纠正消息在原反馈批保存已采用响应

TypeScript SHALL 在 `core/execution/workflow/round.ts` 的无工具分支直接消费实际 `DispatchResult`；只有显式采用 ref 时，把完整有序 blocks 的独立副本及该 ref 交原 `investigation.appendChange`。该 helper SHALL 仅复制 body 白名单，身份仍由原 index／时间／input／turn 参数确定。assistant 与运行时反馈保持原两消息批和资格，反馈 user 不携模型 blocks/ref；缺采用 ref 时保留原 assistant 形状。共享正文与身份语义链接根[F11 消息引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#assistant-消息引用的下一增量)，不改工具循环、额度或业务完成条件；主 turn 的实际终态接线见上文。child 的无工具纠正分支 SHALL 在 `delegation/child.rememberPlainText` 消费本次 DispatchResult，沿同一规则保存独立 blocks/ref，反馈 user 保原形状；全部原宿主回调和 invocation qualify 返回后，紧邻 commit 复核 working 且未 closing。同步 cancel/close 先行就不写整批，不撤销已采用的 request.result 与原 attempt；该本地门不得吞掉原 invocation 的资格错误。

#### Scenario: 纠正批次保留已采用块
- **WHEN** workflow 调查或 child 的无工具纠正拿到显式采用 ref
- **THEN** assistant 与运行时反馈仍同两消息批，assistant 保存独立 blocks/ref，反馈 user 不携模型内容；无 ref 保持原形状

### Requirement: 直接缓存checkpoint记录当前input归属

TypeScript SHALL 在纯 `records/checkpoint.bindInput` 校验并复制可选内部 `inputRef`，由 `core/execution/workflow/request.sampleDirect` 在 succeededAttempt 的宿主时钟返回后，从最新 checkpoint 和 Context 已捕获的 canonical requestId 绑定，再交原 `withRequest`／`commitSample` 一次提交。`session/continuation` SHALL 在原 staging 中核对固定 head 实际 source.requestId，只对已有字段重绑定；缺字段旧 checkpoint 保持缺省。显式坏值、精确继承与拒写语义链接根[F11 缓存设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#直接-request-缓存的引用与检查点归属)。本 metadata 不改变 revision、progress 求值时点、初始 loop 空 maps 或原接纳资格；cache ref 编码及真实 ref 生产分项交付。

#### Scenario: 只重绑已有 inputRef
- **WHEN** 直接缓存成功或 continuation 在固定 head 上恢复 checkpoint
- **THEN** 只有 checkpoint 已有 inputRef 时才按 canonical requestId 重绑；缺字段旧值保持缺省，显式坏值拒绝整批

### Requirement: 工具声明在原批消费实际已采用响应

TypeScript SHALL 从原 `dispatchAttempt` 的 `DispatchResult` 沿 main、workflow/loop 调查和 child 的既有工具分支，将实际结果传给 `core/tool/batch.runToolBatch`；`core/tool/records.assistantToolCallsMessage` 只在该结果显式携内部 responseRef 时复制原 text、完整有序 blocks 和引用。工具配对、safe/unsafe/parallel/coordination/end/cleanup 的声明与提交时序沿原模块所有权保持，不依赖 execution runtime、不搜索相等正文或最新请求。缺引用的旧/迟到配对保留空 content，不附 blocks/ref。原采用、身份与损坏语义链接根[F11 生产交接](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#assistant-消息引用的下一增量)；plain、纠正与终态生产者分别接线。

#### Scenario: 工具回执配对使用实际引用
- **WHEN** dispatchAttempt 返回显式 responseRef 并进入主、调查或 child 工具批
- **THEN** assistant 工具声明复制原 text、有序 blocks 与 ref；缺引用保留空 content，工具配对与回执顺序不变

### Requirement: 冻结payload的原assistant引用由storage两层还原

TypeScript SHALL 在 `storage/newresponse.ts` 中复用原 message 校验，并将冻结 `request.messages` 第一层显式引用与 candidate 中原消息的全部 metadata 及 canonical 正文核对；新旧请求的来源 key/CID 须一致，旧 turn 不改绑新 owner。Journal 仍持完整逻辑批次，codec 先还原 canonical requests，再原消息／attempt，再嵌套消息并保原 change 顺序；物理只省 content/blocks，完整损坏尾不修补。范围与错误语义链接根[F11 冻结引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)，业务采用、原材料权限与 source 坐标全校验仍归 Session。legacy 无引用与深层业务 JSON 不递归处理；独立 codec fixture 与真实 producer 派发分别验收。

#### Scenario: 冻结请求按原消息身份还原
- **WHEN** request.messages 第一层携带显式 assistant 引用，candidate 原消息 metadata 与 canonical 正文一致
- **THEN** codec 按 canonical request、原消息/attempt、嵌套消息顺序还原并保持 changes 顺序；身份不符为损坏

### Requirement: 冻结逻辑assistant保原身份而端点仅投影wire字段

TypeScript SHALL 在 `core/context/messages.ts` 的显式 `responseRef` assistant 分支深拷贝完整原 JSON，保留原消息身份、完整 blocks 与工具配对 metadata；无引用分支保持原字段投影并复制显式 blocks。内部 `HistoryMessage.blocks?:unknown` SHALL 能表达供既有规则校验的损坏值与其他角色不透明值，本模块不新增引用归属或 blocks 校验。`llm/protocol.ts` SHALL 继续在唯一 wire 投影中过滤内部字段并生成实际 reasoning_content，唯一 estimator 消费同一 wire。该纯交接与嵌套引用物理去重、消息 producer 分别验收，完整合同见根[F11 冻结引用](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)。

#### Scenario: 逻辑消息保真而 wire 过滤内部字段
- **WHEN** context 读取带 responseRef 的 assistant 消息并生成下一次模型请求
- **THEN** 逻辑副本保留原身份、blocks 与工具 metadata，wire 投影只发送协议字段并保留 reasoning_content

### Requirement: 摘要材料由context纯投影且reader复用

TypeScript SHALL 在 `core/context/compaction.ts` 的原选区与滚动 slice 完成后调用纯 `summaryMaterial`，由 `session/requestMaterial.ts` 的 summary body 核对复用；两者不共享授权决定。材料表示与损坏语义链接根[F11 单份正文合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#摘要请求中的单份正文)，原来源权限继续从完整原消息范围展开。读取端不得为核对 body 调用 `summaryInput` 或加载指令资产；估值仍消费实际新 wire，原预算门不变。受控历史 fixture 的验收不代替实际消息引用生产者的集成验收。

#### Scenario: 摘要读取不重跑选择规则
- **WHEN** 已选区摘要请求进入 reader 核对
- **THEN** reader 复用 summaryMaterial 的同一纯投影，不调用 summaryInput、不加载指令资产，来源授权仍单独判定

### Requirement: 并行调查由原 Context 登记且 Session 串行提交

TypeScript SHALL 在原 `WorkflowContext.investigate` 第一个 Promise 等待和宿主回调之前登记本 invocation 的稳定 key，以 finally 释放；不同 key 由宿主 Promise 组合，不新增调度器。`WorkflowPort` SHALL 保持 core 对 session 的结构边界：创建成功提交后才注册/采用carrier，拒写零幽灵状态；候选以真实提交时的最新 record 合并自身 key。阶段门与 invocation 结束资格遵循根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md#requirement-同一-advance-显式组合不同调查)和 [S7设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s7-investigations.md)，最终同步段后不得再次调用宿主回调。

`workflow/invocation.ts` SHALL 固定原 requestId、signal 与资格，显式转发实际端口；Context 的关闭快照 SHALL 在 abort 与有限 drain 之前固定，不能等待集合清空后再决定是否进入下一阶段。workflow 创建的 child／孙级 SHALL 沿原创建链继承不可替换的资格，恢复重建不带旧 token。safe 工具批的撤销清理 SHALL 只接受原批固定声明、实际进入 execute 的集合及通用停止配对，Session 不接受新业务成功或候选；创建 child SHALL 在 opening 与回执提交成功后纯加载、登记并启动。

#### Scenario: Promise 组合逆序完成
- **WHEN** 不同 key 的调查模型等待重叠，后声明项先交付候选
- **THEN** Session 逐批采用，两条候选都留在最新checkpoint，宿主调用顺序不被运行时重排

### Requirement: 主 steer 由 InteractiveSession 原提交者采用

TypeScript SHALL 按根 [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md#requirement-steer-在主-step-边界纳入) 与 [S5 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s5-steer.md)，在原 `Session.submit` 选项中接收 `mode?: 'followUp' | 'steer'`，由 `session/interactive.ts` 的原 inputs、turns、queue 与 commit 保存和采用。`core/execution/interactive/turn.ts` SHALL 通过已有 context 完成门消费主 steer；共享 child、workflow 工具链不得自行消费外部输入。普通答案和 end 的最终 settle SHALL 在宿主时钟及组批回调后重查 live turn 与 pending；claim 造成的 deferred 返回原循环，物理消息编号从已配齐的 end 回执之后继续。

失败、取消与恢复 SHALL 在原终态批中处置尚未纳入的输入，FIFO 只启动 next-turn。queued 输入修订不得改变接纳顺序或重复登记同一队列位置；所有已绑定 Submission 从同一 turn 读取结果，停止仍由 canonical owner 的原 promise 收尾。Promise 的局部完成不得先于 Journal 成功发布成员或结果。

#### Scenario: claim 批次被持久层拒绝
- **WHEN** 原 commit 因 Journal 行上限拒绝包含多条 steer 的 claim
- **THEN** inputs、history、queue 和 Submission 不采用部分变更，没有第二 driver，冷开只恢复原未纳入事实

### Requirement: 声明与宿主回调分离

> 来源:旧 native-runtime「原生 ESM 与结构类型装配」;改写(工厂名与模块按新树,删除 HTTP/tarball 场景与插件容器叙述)。

SDK SHALL 以 `definitions/` 的纯声明值(`defineGenerationChannel`、`defineInteractiveChannel`、`defineWorkflowChannel`、`defineLoopChannel`、`defineTool`)加宿主回调装配运行时,把可持久化配置与部署代码分开。声明工厂 SHALL 新建并返回自己的对象:标量字段被复制,JSON 结构字段(`parameters`、`tools`、`sources` 与声明的 `end` schema)沿用声明引用并只以 `readonly` 类型约束,SHALL NOT 对宿主声明做运行时深拷贝或冻结;`definitions/provider.validateProvider` 是唯一返回独立副本的工厂(经 `util/json.clone`)。`server/agentServer.createAgentServer` 装配出的内部选项对象 SHALL 是新构造的字面量:替换原 `AgentServerOptions` 的顶层字段(`channels`/`providers`/`registeredTools`/回调)不改变已装配服务,因为 provider、bindings、注册表与缺省协议都在装配期逐项解析成新的 Map/对象;channel 声明对象本身按引用由 `Binding` 与 `Session` 持有,宿主就地改写已声明对象的字段仍会反映到运行中的 session(SDK 不复制 channel 声明,也不承诺装配后隔离)。回调由部署进程持有。进入 Journal 的 SHALL 只有声明值、记录与派生事实这类 JSON 数据;SDK 不把回调、闭包或活动句柄写成 change 值,`storage/journal.append` 的 `JSON.stringify` 对函数键直接丢弃、对 Promise 只得到空对象,因此不存在可执行表示。冷重放 SHALL 由 `session/session.Session.restore` 与宿主当前装配重建执行,不按记录猜测替代实现。

#### Scenario: 声明工厂之后修改宿主数组
- **WHEN** 宿主在 `defineInteractiveChannel` 返回后修改自己传入的 `tools` 数组
- **THEN** 已装配上限随该引用变化,这是本语言的公开声明面边界;需要稳定上限时宿主 SHALL 传入自有副本,SDK 不宣称装配后隔离

#### Scenario: 回调不进入持久数据
- **WHEN** 审阅任一批次写入的 JSONL 行或 `artifacts/` 下的内容寻址文件
- **THEN** 其中只有声明值、记录与证据数据,没有函数、模块路径或闭包的可执行表示

### Requirement: 包根导出面与服务句柄

> 来源:旧 native-runtime「稳定的 SDK 服务句柄」;改写(公开操作随会话管理面扩为会话入口并在 close-contract-gaps C 增 `rebindSession`,`openSession` 由私有恢复 helper 改名,卷锁/registry/bindings/closed 仍为私有)。

`src/index.ts` 的运行时 SHALL 只导出下列公开值:`createAgentServer`、`defineGenerationChannel`、`defineInteractiveChannel`、`defineLoopChannel`、`defineWorkflowChannel`、`defineMcpTools`、`McpToolSource`、`defineTool`、`ServiceError`、`ModelError`;`WorkflowContext` 自本次收紧起只以 `export type` 导出——它是宿主 `advance` 回调面对的接口,公开类型只含业务推进方法,实现类 `WorkflowInvocation` 的 `signal`/`drain`/`close`/`changed`/`continueInvestigation` 与类值本身都不进包入口;`McpToolSource` 以类型位置导出、不产生运行时副作用;MCP 提交者断言另以 `export type` 导出 `McpSubmitterAttestation` 与 `McpSubmitterClaims`，`recheckMcpDispatch` 不得进入包入口;S5 另以 `export type` 导出 `SubmitMode` 与 `SubmitOptions`，F11 同样仅以类型导出 `UsageQuery`、`UsageView`、`ActivityQuery`、`ActivityView`、`ToolFactsQuery`、`ToolFactPage`、`ToolFact`、`ToolFactStatus`、`FactField`、`FactValueRef`、`FactPrepared`、`ToolValueQuery`、`ToolValuePage`、`InputView`、`InputQuery`、`InputPage`、`ContextBudgetView`、`ResponseView`、`WatchQuery`、`WatchEvent`，其运行时值不进入包入口。`package.json` 的 `exports` SHALL 只映射 `.` 到 `dist/src/index.js` 与其类型声明,不设子路径。`server/agentServer.AgentServer` 的公开操作 SHALL 限于会话入口 `createSession`、`openSession`、`listSessions`、`deleteSession`(close-contract-gaps B)、`rebindSession`(close-contract-gaps C;行为语义由根 [session-service](../../../../openspec/specs/session-service/spec.md) 的管理面与实现绑定 Requirement 规定,本层不另定义)与 `recover`、`close`;卷锁、live session 映射、bindings 与 closed 标志 SHALL 是私有成员,`dataDir`/`authorize`/`resolveCredential`/`protocol`/`registry` 只以 `readonly` 暴露装配事实,类成员上的 `readonly` 仅是类型面约束。`Session`、`Submission` 与 `WorkflowContext` 由公开操作返回或经再导出产生,宿主看到的静态类型 SHALL 是公开接口而不是实现类:`createAgentServer` 声明返回 `AgentServerHandle`(其 `createSession`/`openSession` 返回 `SessionHandle`,`submit`/`continueWorkflow`/`interruptAndSend` 返回 `SubmissionHandle`),`advance` 的 `context` 参数是 `WorkflowContext` 接口;`Session`/`Submission`/`AgentServer`/`WorkflowInvocation` 实现这些接口,类名 SHALL NOT 出现在 `src/index.ts` 的导出名单里,`SessionHandle`/`SubmissionHandle`/`AgentServerHandle`/`WorkflowContext` SHALL 以 `export type` 导出(宿主需要命名它们标注自己的签名);`AgentServer` 的私有初始化/恢复 helper(`buildSession`/`sessionOptions`)SHALL NOT 作为公开入口存在,`Session` 的内部投影 `viewProjection()` 只供 `listSessions` 在自身逐项授权后复用,宿主读取面仍为 `view()`。`session/session.Session` 面向宿主的读取投影 SHALL 包括 `view()`、`messages()`、`usage(options?:UsageQuery):UsageView` 与 `activity(options?:ActivityQuery):ActivityView`、`toolFacts(query:ToolFactsQuery):ToolFactPage` 与 `readToolValue(query:ToolValueQuery):ToolValuePage`、`context(requestRef):ContextBudgetView` 与 `response(requestRef):ResponseView`；metadata-only read 的生命周期与基础授权由 `session/usage.ts` 共享 helper 管理。完整 response 由 Session 在固定物理快照上协调 surface 纯投影与原模型／材料的当前 read，遵循根 [已提交模型响应的受控读取](../../../../openspec/specs/session-service/spec.md#requirement-已提交模型响应的受控读取)及 [F11 原响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)，数值 metadata 的许可不代替正文授权。`journal`、`inputs`、`submissions`、`interactive`/`workflow`/`loop` 以及 `appendBusiness`/`commitChanges`/`commitWorkflow`/`failInput`/`viewProjection` 等成员只存在于实现类，SHALL NOT 出现在 `SessionHandle` 上；`Submission` 的 `finish`/`reopen` 同样只在实现类，命名取消表达 SHALL 只有 `SessionHandle.cancel`（实现类上的本地 `abort` 只在中止在途尝试时使用）；`safePoints()`/`rewind()` 由 timeline session 层提供，`watch()` 在本语言仍不存在，不预留别名。

#### Scenario: 消费者只用包根入口装配
- **WHEN** 使用方只 import `solaris-agent` 根入口
- **THEN** 可完成声明、装配、接纳、等待终态与历史分页读取,不需要内部模块路径,也不导入任何 SDK 私有调度类型

#### Scenario: 关闭后的服务拒绝
- **WHEN** `AgentServer.close()` 已完成,宿主再次 `createSession`
- **THEN** `server/agentServer.createSession` 以 `server-closed`/503 拒绝,不打开任何 Journal

### Requirement: 宿主回调的同步与 Promise 边界

> 来源:新增(旧 TS 规格无对应条款,承担与 Python「宿主 callable 的同步与协程边界」相同的语言层职责)。

同步/异步边界 SHALL 由调用点决定,SDK 不做统一包装层:`definitions/` 的 `initial`、`readOutput`、`parse`、`toModel` 与宿主的 `authorize`、`resolveCredential` SHALL 是同步函数,返回值按授权三态或凭证值直接使用,调用点(`session/workflow.parseInitial`、`core/tool/arguments.prepare`、`core/tool/projection.baseText`、`session/session.authorityDecision`、`session/credential.resolveSecret`)不 await。宿主工具的 `execute` MAY 返回 Promise,`core/tool/batch.executeCall` SHALL 以 `Promise.resolve(...)` 归一后等待;workflow 的 `advance` MAY 返回 Promise,`core/execution/workflow/run.invoke` SHALL 归一并在 `AbortSignal` 上有界等待,取消不等待宿主自己悬挂的 await。`advance` 收到的 `WorkflowProgress` SHALL 是 `structuredClone` 的已提交检查点副本,宿主改写参数不改变 live 记录。`WorkflowContext` SHALL 只在其所属 `advance` 调用内有效(`core/execution/workflow/context.close`),过期调用一律 `invalid-workflow-call`。SDK 不为宿主回调提供 worker 线程卸载。

#### Scenario: advance 返回后继续使用句柄
- **WHEN** 宿主持有本次阶段的 `ctx` 并在 `advance` 返回后调用 `ctx.request` 或 `ctx.save`
- **THEN** 该调用以 `invalid-workflow-call` 拒绝,不提交检查点、不派发模型或工具

#### Scenario: 宿主 execute 返回 Promise 且被停止
- **WHEN** 工具 `execute` 尚未 settle 时该输入的 `AbortSignal` 中止
- **THEN** `core/tool/batch.runOne` 的等待以停止收束,该 call 落 `failed/result-unknown` 且不提交成功,已发生的外部动作不声称被撤销

### Requirement: 工具注册与各层工具上限

> 来源:旧 native-runtime「Tool registration 与 conversation configuration」;改写(按新树命名工厂、注册表与 conversation 配置;删除按次选择的交集叙述与 MCP 句)。

`createAgentServer({registeredTools})` SHALL 是唯一的用户工具注册入口,`core/tool/registry.buildRegistry` 以 `invalid-tool-name` 拒绝重名;`definitions/tool.defineTool` SHALL 以 `reserved-tool-name` 拒绝 `end`、`read_artifact`、`recall`、`search_tools`、`search_skills`、`load_skill` 与四个 `conversation_*` 保留名（已采用压缩的 answer 另按根 `recall-compacted-history` 合同冻结系统 `recall` 及可选 `purpose="recall"`/`recallFor`/`recallRequestRef` 内部记录；启用延迟发现的 answer 另按根 `discover-deferred-tools` 合同冻结系统 `search_tools` 与 `discoverableTools`/`admittedTools`；启用按需技能发现的 answer 另按根 `discover-and-load-skills` 合同冻结系统 `search_skills`/`load_skill` 与 `skillDisclosure`/`catalogSkills`）。interactive channel 声明的 `tools` SHALL 是该主 conversation 的用户工具上限,它的省略与显式 `[]` 由该声明自身归一(均为空上限,不走 conversation 三态)。workflow/loop 的每个 `execute.configurations[name].tools` 与 delegation 每个 target 的 `tools` SHALL 是三态声明,由 `server/agentServer.conversationBinding`/`delegationBinding` → `core/tool/registry.resolveConversationTools` 在装配期解析:省略(或 `null`)继承可继承面——workflow/loop 无 channel 级上限,继承注册面全部用户工具;interactive target 继承该 channel 已解析工具——显式 `[]` 得空用户工具,显式名单按声明序与该面求交。未注册名 SHALL 使装配以 `invalid-channel` 失败,不创建任何 session 记录;`server/agentServer.refreshedBinding` 的刷新重解析 SHALL 只丢弃已不在注册面的名字而不拒绝刷新(同一 `resolveConversationTools` 的 `rejectUnknown: false`),省略位置 SHALL 重新继承当时的可继承面。generation channel 与 `ctx.request` 的直接采样 SHALL 结构上不获得工具(工厂拒绝 `tools` 键,`core/execution/workflow/request.sampleDirect` 不传 tools)。`core/tool/registry.effectiveTools` SHALL 以用户工具与 `read_artifact` 组成启用工具的对话的有效集；仅显式声明结束合同的调查或 child 通过 `lockedEndTool` 加入 `end`，interactive 主对话收到该名称按未启用工具配对拒绝；`modelTools` 派生模型可见 schema 并由 `core/model/request.buildRequest` 随请求克隆冻结;声明 delegation 时 `core/execution/workflow/investigation` 与 `core/conversation/delegation/child` 再追加四个协调系统工具。调查轮与 child 的用户工具面 SHALL 取 `WorkflowBinding.tools` 这一已解析面,不重读声明名。

#### Scenario: 装配期出现未注册名
- **WHEN** channel、workflow/loop 配置或 delegation target 声明了 server 未注册的工具名
- **THEN** `createAgentServer` 以 `invalid-channel` 失败,不建立数据卷内任何 session 文件

#### Scenario: 继承、空名单与上限的交集
- **WHEN** workflow 配置省略 `tools` 而注册面有 A/B,同一 channel 另一配置声明 `tools: []`,interactive target 声明 `["B","C"]` 而 channel 上限为 `["A","B"]`
- **THEN** 省略者拿到 A/B,`[]` 者只有系统工具,interactive target 只拿到 B(C 已注册但在上限之外,不报错)

#### Scenario: 刷新后解析面移动
- **WHEN** 显式名单里的工具从其 MCP 源消失,或省略位置的可继承面新增工具,调用方显式刷新该源
- **THEN** 刷新成功,消失的名字退出面且其调用落既有 `tool-not-allowed`,新增名字进入省略位置的面,`availableHash` 不移动

#### Scenario: 冻结面之外的调用
- **WHEN** 模型在无工具请求中返回 toolCalls,或在冻结工具面内给出未启用名
- **THEN** 无工具面按 `unexpected-tool-call` 失败终态收尾(`session/generation.validatedOutput`、`core/execution/interactive/turn.validatedOutput`、`core/execution/workflow/request.stopText`),冻结面内的未知名按单调用 `tool-not-allowed` 回执落地(`core/tool/batch.runOne`),均不派发

### Requirement: 延迟工具按冻结请求准入并按原名派发

交互主轮、workflow/loop 调查和 child 的普通 answer SHALL 在 `presentDeferred` 的固定工具之上，用 `applyDeferredAdmission` 试放本 turn 已配对搜索提交的候选。成功搜索（含空命中）在 `completeSearch` 与回执同批写入 `discovery`；失败不替换。放得下的项带完整 schema 与 `admittedTools` 指纹，状态说明以 `Deferred tools:` 系统消息进入与真实发送相同的投影。`P < B` 沿 `estimateProjectedTokens`。装不下的 schema 不截断。`providerRequest` 不发送 `discoverableTools` 或 `admittedTools`。

`deferredDispatchFace` SHALL 只派发该 requestRef 冻结表中的直接工具，以及指纹仍与当前注册定义一致的已准入延迟工具。猜名、漂移和未准入名字不执行。W-05 replacement 继承源 answer 的普通工具、准入指纹和状态说明，不重搜。显式恢复在 `result-unknown` 收口时，若运行中的 `search_tools` 已有目录证据，则用该证据配对回执且不重搜；无证据的 unsafe 调用仍按 `result-unknown` 关闭。

#### Scenario: 下一 answer 只新增放得下的原 schema
- **WHEN** 同 turn 的搜索先命中放不下的 A 再命中放得下的 B
- **THEN** 下一冻结请求含 B 的完整 schema 和部分装入说明，不含 A 的截断 schema；该请求派发 B 的原名调用，同批猜名不派发

### Requirement: 目录身份在装配期解析,请求冻结 model 与 wire

> 来源:旧 native-runtime「原生 provider 目录与冻结身份」；模型目录与 wire 在装配／冻结边界确定，F11 正文读取另外以原目录 key 表达 read 资源，不重新解析当前部署目录。

`createAgentServer` SHALL 以 providers 列表建立唯一目录,重复 id 以 `invalid-provider-id` 拒绝;每条角色 `provider/model` 字符串 SHALL 经 `definitions/provider.splitModel` 解析,未知 provider → `unknown-provider`、未知 model → `invalid-model`。Provider、目录项与工具名单的绑定 SHALL 在装配期解析并由 `Session` 持有。输入选择和冻结请求在该范围按完整 key 解析 Provider 与条目的同一绑定，按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 核对私有指纹、认证引用及流上限。`core/model/request.buildRequest` SHALL 冻结一个请求记录:目录 key(`model`)、锁定 wire(`wireModel` = `wireModelId ?? id`)、取采样声明与目录上限较小值的 `maxOutputTokens`、`clone` 后的消息与工具 schema、`frozenAt`;`core/model/attempt.runAttempt` SHALL 只以该冻结 payload 发送。授权回调 SHALL 由 `session/session.Access` 表达 action、channel、sessionId、principal。模型派发的 `execute` 携带选中的完整模型 key，工具动作可携 tool 与 sources。F11 正文读取 SHALL 以可选 `model:string` 传原 request 保存的完整模型目录 key，该次 `action:'read'` 问询携 `sources:[]` 且不带 tool；不得解析当前 provider/model 目录、改用 wireModel 或新增授权动作。其他 metadata read SHALL 不携 model。

TypeScript SHALL 按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md#requirement-请求出生时固定模型身份) 在会话已有的配置范围内用 `core/model/selection` 解析完整 key 对应的 Provider 与目录项。`buildRequest` 持久化私有 `modelBindingHash`，摘要和替换请求沿用冻结绑定。实际派发在解析凭证前校验完整 key、冻结 wire 与绑定指纹，并以 `Access.model` 向原 `execute` 授权门传递该完整 key。缺少指纹的老请求沿用原执行位置的 Provider 及其 wire 校验。通用会话和工具授权仍走各自的既有入口。指纹不进入公开出向请求。

#### Scenario: 相同 wire 的不同目录 key
- **WHEN** 两个目录项声明相同 `wireModelId`,channel 分别绑定这两个 key
- **THEN** 每个请求的 `model` 保留各自 key、payload 的 wire 使用该目录项,互不替代

#### Scenario: 采样上限与目录上限
- **WHEN** channel 或命名配置声明的 `sampling.maxOutputTokens` 高于目录项上限
- **THEN** 冻结请求取两者较小值,采样声明不能抬高模型上限

### Requirement: 普通工具组由原 Promise 驱动收束

TypeScript SHALL 按根 [工具批合同](../../../../openspec/specs/tool-conversations/spec.md)与 [S6 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s6-tools.md),通过原 `ToolChain` 从 interactive、workflow/loop 调查和 child 读取冻结上限及停止/原期限,缺省路径保留原 safe 批原子与 unsafe 逐调用持久方式。并行组 SHALL 只重叠宿主执行的等待,结果在内存汇合后由原驱动生成证据、回执和消息索引。组等待 SHALL 复用 AbortSignal/race,区分原业务停止与 deadline 定时器,不新增后台 writer 或第二任务所有者。委派恢复 SHALL 只续等实际已接纳的 observe,显式未派发占位不能被识别为挂起等待。

#### Scenario: 工具在期限后返回
- **WHEN** 并行组的原期限先到而宿主 Promise 稍后完成
- **THEN** 迟到结果不能提交或启动下一组,原期限与已保存业务停止仍由原所有者判定

### Requirement: 单事件循环拥有执行状态,提交就地串行

> 来源:旧 native-runtime「Promise 调度与合作取消」;改写(新树没有存储锁、许可池与串行 Promise 队列,也没有 epoch/invocation 概念;串行性由同步提交片段与已提交状态复查承担)。

运行时 SHALL 在单个 Node.js 进程的事件循环内用 Promise、`AbortController`/`AbortSignal` 与 `setTimeout` 驱动全部 session。提交路径 SHALL 不加锁、不在批次中间让出控制权:`storage/journal.append` 与调用方的内存 adopt(`session/session.admitChanges`/`commitBatch`、`session/interactive.commit`、`session/loop.adoptSchedule`)SHALL 位于同一同步片段,使并发任务只能看到整批或零批。模型、工具、授权与凭证等待 SHALL 发生在批次之外。派发前 SHALL 复查已提交事实:`core/tool/batch.dispatch` 在授权之后、执行之前重读 `signal.aborted`,迟到批次由 `callsAlreadyClosed` 与 `flush` 跳过;`session/interactive.recordAttempt`、`session/session.recordWorkflowAttempt`/`recordDelegationAttempt` SHALL 在 turn 或 input 已收尾时返回 false,使弃流的回调不能提交状态。期限 SHALL 由 `core/model/attempt.runAttempt` 的内部 controller 与 `armDeadline` 施加,取消结果 SHALL 记为 `stop-unknown` 而非成功。当前实现没有许可池与第二层并发配额,本规格不为其规定语义。

#### Scenario: 授权挂起期间落盘停止决定
- **WHEN** 一次工具派发停在宿主授权回调上,另一批次提交停止决定并闭合该 turn 的未配对调用
- **THEN** 授权返回后该调用按 `cancelled`/`not-executed` 落地(零外部动作),已闭合的 call 不被改回 running

#### Scenario: 并发任务同时提交
- **WHEN** 同一 session 的两个异步任务各自提交批次
- **THEN** 每个批次整体出现在 `Journal.records` 与内存投影中,任何读者都不会看到半批事实

### Requirement: 普通输入的同步分支接纳

> 来源:根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的身份、分支接纳与工作流 initial 约束;落点依据 [S3 接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)。显式 continuation 见下一条,取消分支捕获见控制条款。

`Session.submit(requestId, content, {branchId?} = {})` SHALL 先查询全 session 的 `submissions`,命中时重新执行一次 `session.check('read')` 并返回原句柄,不进入本次 options/content/kind 校验。内部 `InteractiveSession.submit` 的直接旧 ID 调用 SHALL 保留同一 read 检查;顶层命中直接返回,不得再转发造成重复授权。

`session/branchAdmission.ts` SHALL 是普通分支接纳规则的纯 owner:只读取 checked timeline 与已提交 input,校验 options 对象、捕获 current、检查 workflow 初建 root/名额,并在原同步提交前复查目标。它 SHALL NOT 维护新状态、锁、记录或 Journal 写入。workflow 的 `initial` 与 interactive 的接纳/组批仍在原调用点,两者在回调返回后 SHALL 拒绝失效的捕获目标,不重新捕获另一个 current。原非 interactive stage/admit/register/drive 次序与 interactive append 后登记句柄次序 SHALL 保留。

普通 interactive/workflow input SHALL 在原输入记录中持久 `branchId`;queued 与 included 共用该字段,晋升、终态及冷重放采用原记录,不得按届时 current 改写。物理 `history` SHALL 继续为全日志 append allocator,不以筛选分支后的数组长度分配新消息。terminal 与下一 queued 的原同批提交 SHALL 保持。generation/loop 的默认输入名额与调度 SHALL 不变,branch options 只在普通 submit 边界处理;新接纳不另加 read/execute 授权,原执行驱动承担原授权。

#### Scenario: 同步回调在组批期间切走分支
- **WHEN** 新输入已捕获当前 branch,随后 `initial` 或已存在的同步时钟回调经实际入口完成 rewind
- **THEN** 原最终提交前复查拒绝该输入,不写其 input、不登记句柄、不把正文写入新分支

### Requirement: interactive 的候选队列容量接纳

> 来源:根 [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)「连续对话与有界队列」;本条只规定 TypeScript 的解析与提交落点。

`definitions/configOptions.readLimits` SHALL 沿现有 allowed-key 机制读取并复制 `maxQueuedInputs` 标量,复用正安全整数校验;`defineInteractiveChannel` SHALL 接受该键,generation/loop 的原 allowed-key 集合 SHALL 继续拒绝它。声明后改写宿主传入的原 limits 对象 SHALL 不影响返回声明的 limits;不增加配置解析层或运行时深冻结。

`session/interactive.InteractiveSession` SHALL 是容量判据的唯一 owner。普通 `submit` 与 `interruptAndSend` SHALL 在现有同步 staging 回调全部结束后、原 append 前,通过同一个局部 helper 从已提交 queue 和本批实际 input 修订派生候选 queued 集合:queued 加入,非 queued 移除。该集合 SHALL 只存在于本次同步提交段,不得成为缓存、预留、计数器、锁或持久记录。普通提交同批晋升的队首不再占容量;preserve 保留的旧队列和本次新输入共同计入;discard SHALL 通过本批实际旧队列 discarded 修订释放容量,不能以假定清空替代候选事实。超限 SHALL 抛 `ServiceError('queue-full',429)`,不追加业务或 timeline 事实、不登记 Submission、不停止原 turn。

普通 submit 的 staging 后 SHALL 复查同 requestId;若同步宿主时钟回调已接纳同 ID,按当前 read 权返回原句柄,不检查容量、不覆盖内层句柄或重复驱动。组合打断保留原同 ID/read 复核和 `commitStop` 的 captured branch 检查;其空闲/已闭合目标仍委派普通 submit。容量检查与原 append 之间 SHALL 无宿主回调或异步让出。冷重放 SHALL 继续从原 input 投递态重建 queue,容量不另行恢复或持久化;FIFO、acceptedAt 与 deadlineAt 的原接纳/晋升规则保持。

#### Scenario: staging 回调占用最后一个 queued 名额
- **WHEN** active turn 存在,普通提交或 preserve 打断在原 `now()` 回调内同步接纳另一新 ID,占用最后一个 queued 名额
- **THEN** 外层在最终候选容量检查时返回 queue-full/429,在内层已提交字节之后零追加,无外层句柄或 stop;同 ID 重入按当前 read 返回内层原句柄

### Requirement: 显式 workflow continuation 的固定检查点接纳

> 来源:根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的分支续行及事实身份合同;实施边界见 [S3 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)。

`Session.continueWorkflow(requestId:string,{branchId}:{branchId:string}):Promise<Submission>` SHALL 薄转 `session/continuation.ts`。全 session 旧 requestId SHALL 优先于本次 kind/branch 校验,当前 `read` 成立时返回原句柄。新 ID SHALL 只在已选中、head 等于 baseHead 且本 branch 尚无 input 的真实 rewind workflow branch 上接纳;root 返回 `invalid-input`,重复输入返回 `input-limit`/409,合法但非 current 的目标返回 `stale-branch`/409。其他 kind 返回 `unsupported-capability`,branch 坏值返回 `invalid-branch-id`。

续行 SHALL 通过 `core/conversation/inbox.deliver('next-turn',locate,authorize,stage)` 同步生成原批次,材料授权 SHALL 复用 `readHistory(session,capturedSnapshot,entry.conversationKey)` 的当前来源闭包,空调查检查 session.read,不得新增接纳 execute 门。最终提交仍归 `Session.admitChanges`;所有宿主回调结束后 SHALL 重查 requestId/current/head/本 branch 名额,同 ID 已接纳时按当前 read 返回原句柄,分支切换或名额被占时不发布本次任何 input/checkpoint/handle。append 成功后才镜像输入、登记 Submission 并唤醒原 workflow driver。`admitChanges` 的 pointKind SHALL 是真实可选实参,普通初始 workflow 显式传 `workflow-start`,continuation 不申请该点。

续行 SHALL 以 `{branchId,head:baseHead}` 捕获固定 History records,按原 `Journal.records` 物理首插顺序筛选 snapshot 键并选择最后 input,不得按随机 ID 字典序或 snapshot 迭代序选源。输入 SHALL 继承原 content 并保存新 acceptedAt/branchId 与 `continuation:{requestId:source,head:baseHead}`;同批 checkpoint SHALL 克隆原 state/saved/requests/investigations/revision,只新增现有 UUID helper 生成的 scope。不得重新解析正文、调用 initial 或重写继承 investigation 的 conversationKey/turn/call/request 身份。`records/checkpoint.scopeOf` SHALL 优先 scope 再 loop round,新调查使用新 scope,failed 条目在新 scope 重试而不覆盖祖先。

`WorkflowPort.call` SHALL 由 session 定位本 submission 调查/委派树或 continuation.head 固定快照中的原 call 与原 turn 归属;core SHALL NOT 导入 session History。兄弟 A4/未知 call SHALL 在任何授权前以 `invalid-workflow-call` 拒绝。facts 与完整 value 授权 SHALL 先解原 preparedRef,再以原工具 name/实际 prepared/sources 做当前 read 检查;完整 value 只在通过后读取证据正文。已完成 investigate 的缓存命中 SHALL 通过 port.readInvestigation 重新检查原 conversationKey 的固定 History 闭包,接纳时的 read 不替代随后缓存交付,不得因此重采样。

冷重放 SHALL 保留 continuation 元数据、acceptedAt 与 scope,只选择 current workflow branch 自己接纳的 input 恢复;空 B 不启动祖先 accepted workflow,旧各分支 Submission 结果保持。continuation 调查恢复后重建 turn SHALL 不刷新接受的 `maxModelCalls`/`maxToolCalls`:model 按同 requestId/同 scoped conversationKey 的 answer／summary／ask attempts 跨 turn 汇总（含 pending/stop-unknown；发送方自己的 ask 计入它自己的对话）,tool 按这些原 turn 的 call 记录汇总;祖先、other key 与其他 conversation（含被问目标的回答）SHALL 不扣该预算。调查、child 与 loop 轮的每次 answer/ask/summary SHALL 在冻结请求与该次 attempt 之前按所在 conversation 的 channel `maxModelCalls` 复查,用满即 `model-limit`;child 以自己的终态收尾而输入继续,调查使输入失败。普通 root/loop 计数 SHALL 保持原行为,调查预算不含 maxTransitions;输入期限由 channel 声明的 `timeoutMs` 承载（见根 workflow-channel「workflow 期限声明」）,不是调查预算项。

#### Scenario: 保存后完成再显式续行
- **WHEN** A 保存 A3 后完成 A4,宿主 rewind A3 并显式 continue B
- **THEN** B 从 A3 的 state/saved/maps/revision advance,initial 总计一次,原 A 结果保持,新接纳只推进 node 而不新增 workflow-start

#### Scenario: 接纳检查后撤销候选来源
- **WHEN** B 接纳已通过读取检查,返回已采用 investigation 缓存之前原 prepared 资源权限变为拒绝或不明
- **THEN** 缓存交付重新读取原固定 History 闭包并以 forbidden/authorization-unavailable 收束,零重采样,不得交付原 candidate

#### Scenario: 冷恢复与真实 Journal 拒写
- **WHEN** 空 B 冷开或 B 已接受后带 pending attempt 冷恢复,或者 continuation 批次触及 Journal 大小上限
- **THEN** 空 B 零派发;已接受 B 保留原时间/scope/跨 turn 两项预算并只恢复 B;被拒批次不发布 input/checkpoint/handle 或推进 head

### Requirement: 取消目标的捕获与原提交复查

> 来源:根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的控制与冻结精确 turn 回执合同;实现依据 [S3 控制接线](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)。组合打断见下一条。

既有 `CancelOptions` SHALL 增加 `branchId?:string`。`Session.cancel(turnId?, options={})` SHALL 在原 `check('cancel')` 前通过纯 `session/branchControl.ts` 捕获显式非空 branchId 或 current;current 解释 SHALL 复用 `branchAdmission.currentBranch`,不得调用普通 workflow root/输入名额接纳限制。坏 branchId 为 `invalid-branch-id`;generation/loop 显式目标为 `unsupported-capability`,省略时 SHALL 保留原 cancelChoices→授权→loop.waitingStop/unfinished 或 generation input 选择次序。

interactive 精确目标 SHALL 仍由主 input 的 turnId 绑定定位,并要求该原 input.branchId 等于捕获目标;不匹配、child/调查及未知 turn SHALL 为 `nothing-to-cancel`/409。匹配且已终结时 SHALL 在当前 cancel 授权后只读返回原 turnView,不比较 current、不追加或影响 B,冷重开同义。interactive session 范围取消 SHALL 在授权后先核对 current 再定位开放 turn;全部开放目标 SHALL 在 `stageStop` 的 timestamp/级联/queue 候选全部组装后,由 `commitStop` 紧邻原 append 复查捕获目标;同步宿主回调即使没有 await 也可重入,不能用一次早期检查替代。`commitStop` 的 expectedBranch SHALL 可省略,取消与组合打断的原调用均 SHALL 传入捕获目标。

workflow 的 `cancelSingle` SHALL 在授权后只选择捕获 branch 自己的 inputs,空 B 为 `nothing-to-cancel`;终态只返回本 branch 原 input result。非终态 SHALL 在原 closures/schedule 候选完成后、`appendBusiness` 前复查 current。过时分支 SHALL 为 `stale-branch`/409,不得按新 current 重选目标。两种路径 SHALL 复用原停止批、级联与 queue,保持 stop wait/publish/resumeQueue 的既有顺序;不新增状态、锁、epoch 或第二停止实现。

#### Scenario: 授权回调同步选中新分支
- **WHEN** 默认取消捕获闲 A,宿主 cancel 授权同步 rewind 至 B 并立即通过 submit 接纳 B
- **THEN** 外层取消以 stale-branch 拒绝,不提交 stop、不中止 B,显式 A 同义

#### Scenario: 冻结精确回执与空 workflow 分支
- **WHEN** completed A 的原 turn 在真实冷重开后以显式 A 重试,或 workflow 新 B 尚无自身 input
- **THEN** 前者按当前 cancel 权返回原回执且零追加,错误 branch 为 nothing-to-cancel;后者取消为 nothing-to-cancel,不得用祖先 A 的终态代替

### Requirement: 组合打断的分支绑定与可读幂等

> 来源:根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的当前控制、全 session 输入幂等与分支接纳合同;落点依据 [S3 控制接线](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)。

`Session.interruptAndSend(requestId, content, {turnId?,scope?,queue?,branchId?}={})` SHALL 先查询全 session requestId,仅新 ID 在宿主 `check('cancel')` 前复用 `captureControlBranch` 捕获显式 branch/current。授权后 SHALL 重查 requestId,命中执行当前 `check('read')` 并返回原 Submission,不进入本次 branch/content/turn/choices/kind 校验、不再 stop,冷开同义。新 ID SHALL 按原 validateInput→cancelChoices 次序处理并要求捕获目标仍 current,同步授权回调切 B 时 SHALL 以 stale-branch 拒绝,不得把输入或 stop 改投 B。

`InteractiveSession.interruptAndSend` SHALL 接收 Session 保证非空的 captured branch,默认只定位该 branch 的开放主 turn,精确 turn SHALL 复用 `turnTarget(turnId, branch)` 拒绝 wrong-branch/child/未知目标。idle 或精确 turn 已终结 SHALL 通过显式传原 branch 的 submit 纯新接纳;此操作 SHALL NOT 套用 cancel 已终结冻结 turn 的只读回执例外。新输入 SHALL 用 captured branch 构造 queued 记录,原 stageStop 的 keep/pending 继续排除本输入并保持 discard/preserve 语义;全部候选组装后 SHALL 重查同 requestId,同步回调已接纳时按当前 read 返回原句柄,否则由 `commitStop(changes, stop, capturedBranch)` 紧邻原 append 复查 current,一次提交新输入与原 stop 批。只有 append 成功后 SHALL 登记新 Submission,原 settleStop/停止优先级/队列推进 SHALL 保留;不得因代码没有 await 声称同步宿主/时钟回调不能重入。

noninteractive SHALL 以原 captured branch 转交 submit;workflow fork 正文仍 invalid-input,不得冒充 continuation。generation/loop 显式 branch SHALL 为 unsupported-capability,省略 branch 时原输入名额与调度不变。此接线 SHALL NOT 新增锁、状态、epoch 或第二停止框架。

#### Scenario: 旧 ID 跨分支重试与同步重入
- **WHEN** A 的旧 requestId 在当前 B 上携带坏 options/content/turn 重试,或当前授权/组批回调同步接纳相同新 ID
- **THEN** 当前 cancel/read 成立时返回原句柄,拒绝/不明不交付,外层不另追加 input/stop或中止 B

#### Scenario: 分支绑定的单批中断
- **WHEN** 当前 A 开放 turn 上接纳新输入并选择 discard 或 preserve
- **THEN** 新输入原 branchId 与唯一停止决定同行提交,discard 排除本输入,preserve 按原 FIFO 晋升,原 A cancelled且新输入可 completed

### Requirement: Journal 是批次落盘与内存发布边界

> 来源:旧 native-runtime「Node 文件提交与历史引用」;改写(删除候选 root、写集热校验与共享不可变树;新增损坏分级与尾修判据)。

存储引擎 SHALL 是每 session 一个追加式 JSONL 文件 `dataDir/<channel>/<sessionId>.jsonl`(`storage/journal.ts`),每批一行 `{version:1, seq, changes:[{id,value}]}`;不引入数据库承载业务记录、作为第二权威的独立索引或跨 session 日志。Journal MAY 另行发布由 canonical JSONL 重建、可整体删除的派生读索引;索引缺失、版本不识、前沿或摘要失配时 SHALL 整体回退到日志重放,不得部分采用或把索引当作提交权威。`Journal.append` SHALL 在写入前校验:批次非空、变更 id 匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]*$` 且非 `.`/`..`(不另设总长上限)、批内 id 唯一(违者 `invalid-change`),JSON 不可编码、含非有限数字或孤立 surrogate → `invalid-json`,单行超过 `MAX_RECORD_BYTES`(1 MiB)→ `record-too-large`/413。公开 requestId 的 1..128 字符限制 SHALL 仍由 `session/input.ts` 校验;Journal SHALL 保留调用方的 id 字面值,不解释 `input`/`rewind` 等前缀,内部组键不得消耗公开 requestId 的长度额度(共同合同见根 [session-service](../../../../openspec/specs/session-service/spec.md)「持久接纳与原 ID 去重」)。写入成功后 SHALL 才更新 `records` 与 `seq`;`writeSync`/`fsyncSync` 任一失败 SHALL 置 faulted,并以 `storage-failed`/503 拒绝本次及全部后续 append,不以旧内存快照继续确认成功。冷重放 SHALL 逐行校验 `version`、`seq` 自 1 连续与批次形状,UTF-8 解码失败或完整区域内任何坏行(含中间坏行)SHALL 以 `corrupt-session`/503 拒绝且不修改文件;末行缺换行符时 SHALL 先按完整批次判据尝试保留并补写换行,解析失败才 `ftruncate` 截断尾修。`session/session.ts` SHALL 只在 append 返回后 adopt。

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

> 来源:旧 native-runtime「Node 数据卷 OS 独占锁」;改写(锁改为构造期取得、持有到 close;删除"锁文件不存储业务记录"之外的登记叙述与目录创建语义变化)。

`createAgentServer` SHALL 在访问任何 Journal 之前,对 `realpathSync` 后的数据目录取得非阻塞独占所有权(`storage/lock.ts` 的 `VolumeLock`):在该目录内 `.solaris-agent.lock` 上以 `node:sqlite` 的 `DatabaseSync`(构造 `timeout: 0`)打开数据库并执行 `BEGIN EXCLUSIVE`。所有权即这个打开的事务,SHALL 持有至 `AgentServer.close()` 完成或进程退出;进程终止(含 SIGKILL)时由 OS 关闭描述符回收,不遗留需要人工清理的陈旧状态。SQLite 文件锁按进程生效,同进程重复取得 SHALL 由模块级 real-path `owners` 集合拒绝。busy/locked(errcode 5 或 6)SHALL 映射为 `volume-already-open`/409,`details` 为单键对象 `constraint: 'storage-owner'`;目录创建、realpath、打开或事务的其他失败 SHALL 映射为不含底层 message 与路径的 `storage-failed`/503,不得伪装为卷冲突。`close()` SHALL ROLLBACK 后关闭数据库连接并移出 owners,锁文件 SHALL NOT 被 unlink(文件存在不代表持有)。实现不声明跨主机或分布式文件系统语义。

#### Scenario: 同卷进程冲突与路径别名
- **WHEN** 一个进程已创建服务,另一进程以同一路径或其符号链接别名再次创建
- **THEN** 后者在打开任何 Journal 前得到 `volume-already-open`/409,既有日志字节不变

#### Scenario: 构造失败与异常退出
- **WHEN** 事务取得后构造阶段抛错,或持锁进程被 SIGKILL
- **THEN** 锁由 close 或操作系统释放,数据库文件保留,后续 owner 可取得所有权并沿冷重放恢复原记录

### Requirement: 提交不可取消,关闭按序收尾

> 来源:旧 native-runtime「Recover 固定 session 对象快照」的结构 gate 与 close 顺序部分;改写(新树无单颗 storage gate、无 per-key 生命周期队列、无 epoch/invocation 检查)。

`Journal.append` 与提交后的 adopt SHALL 是同步调用,期间不产生可取消的挂起点,故已开始的批次 SHALL 完成或进入 faulted,不因调用方取消只写一半。`Session.close()`(`session/session.ts`)SHALL 依次撤销 loop 定时器、`beginClose()` 唤醒整棵委派树的等待者、取消全部在途 `Submission`,再按各输入自身期限加固定宽限(`stopWaitMs`:`millisecondsUntil(deadlineAt)` 加 `STOP_WAIT`,无期限时只用宽限)逐个 `join`;未获得任何投影的等待方 SHALL 以 `failed/stop-unknown` 释放,随后在 `finally` 中再撤一次定时器并关闭 Journal(close 不写停止决定、不写终态,保留可恢复检查点)。`AgentServer.close()` SHALL 逐 session 独立收尾,单个 session 失败不阻止其余 session 与卷锁释放,最后置 closed、释放 `VolumeLock`,再抛出首个失败(含非 `ServiceError`)。closed 后 `createSession` SHALL 返回 `server-closed`/503。

#### Scenario: provider 或宿主忽略取消
- **WHEN** 在途等待不响应 `AbortSignal`,在期限加宽限后仍未结算
- **THEN** close 不再等待,该输入以 `failed/stop-unknown` 释放等待方,Journal 与卷锁照常收尾

#### Scenario: 单个 session 清理失败
- **WHEN** 第二个 session 的 close 抛出非 `ServiceError`
- **THEN** 其余 session 继续收尾,server 置 closed 且卷锁释放,首个失败在清理完成后抛出

### Requirement: session 绑定 channel 与 owner,重开不自动恢复

> 来源:旧 native-runtime「Recover 固定 session 对象快照」与「按 channel 实现身份与显式 session 重绑定」的打开语义;改写(新树的 metadata/list/delete 已随 close-contract-gaps B 落地,rebind 与实现身份 hash 已随 close-contract-gaps C 落地,无全卷扫描 gate)。

`createSession({channel, sessionId, principal})` SHALL 按 `(channel, sessionId)` 复合键幂等,并把 session 映射到 `dataDir/<channel>/<sessionId>.jsonl`。同键命中内存 registry 时 SHALL 先按 `{namespace, id}` 核对归属,不符为 `forbidden`/403;新建 Journal 后,`server/agentServer.verifyLogged` SHALL 要求持久 `session` 记录的 `channel` 与请求一致(不一致 → `corrupt-session`/503)并按同一形状核对持久 `owner`(不符 → `forbidden`/403,不泄露是否存在;无 owner 的记录不声明归属,保持可重开)。被拒日志的 Journal 句柄 SHALL 经 `closeQuietly` 释放后再抛原始原因,不进入 registry、不泄漏描述符。`sessionId` SHALL 是小写 UUID(`util/ids.isUuid`),否则 `invalid-session-id`。`createSession` SHALL NOT 自动恢复或派发工作;只有宿主显式调用 `AgentServer.recover()` 才逐 session 收尾未终态 input(interactive 的同轮打断按[已提交的检查点](../../../../openspec/specs/session-service/spec.md)显式恢复，普通结果未知的主轮以 `result-unknown` 收尾并丢弃队列、workflow 把被打断的调查收尾后从最后 revision 续行、loop 先续行被打断轮再按调度重算、generation 以 `result-unknown` 收尾,而被已保存停止决定指向的输入在 `finishInput` 的 `stoppedTerminal` 守卫下收尾为 `cancelled`)。

#### Scenario: 错放日志或 channel 不一致
- **WHEN** 请求的 channel 名与日志中 `session` 记录不一致
- **THEN** 以 `corrupt-session`/503 拒绝,该日志不进入 registry,句柄在抛出前释放

#### Scenario: 他人 owner 与冷重开
- **WHEN** 请求 principal 的 namespace/id 与持久 owner 不同,或 owner 一致但上一进程已崩溃
- **THEN** 前者返回 `forbidden`/403 且不透露存在性;后者重放成功后不自动派发,等宿主显式 `recover()`

### Requirement: 实现指纹与显式 rebind 的模块落点

> 来源:根 [session-service](../../../../openspec/specs/session-service/spec.md)「Session 实现依赖和显式重绑定」;本条只约束 TypeScript 的模块落点、哈希输入集与提交边界,行为语义以根合同为准,本层不另定义。

`server/implementation.ts` SHALL 在装配期(`createAgentServer` 逐 channel 解析绑定后)计算该 channel 的全局实现标识 `availableHash`:canonical JSON 描述符(排序对象键、无空白)经 `crypto.createHash('sha256')` 得出,同声明跨重启逐字节稳定。输入集 SHALL 限于该 channel 声明冻结面中影响执行与恢复的部分——kind、instructions、解析后的目录模型身份(`{provider: provider.id, entry: 完整 model 条目}`)、排序后的声明工具名单(interactive 为 channel 声明;configuration 与 delegation target 为其 `tools` 声明,省略的声明只贡献空集,不取装配/刷新后的解析面)、影响恢复的 limits 子集 `maxModelCalls`/`maxToolCalls`、sampling、workflow/loop 每个命名 configuration(instructions/model key/sampling/排序工具名/end)与 delegation(各 target 同 configuration 形状加 `maxGeneration`/`maxChildren`)及 loop `intervalMs`;自定义网关的传输声明 SHALL 按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 进入对应绑定的哈希。凭证值、回调、其他 channel 与接纳时固定的 limits SHALL NOT 进入哈希。`records/binding.ts` SHALL 拥有 journal 键 `binding`、快照形状 `{boundHash, availableHash, boundAt}`、构造点 `bindingRecord` 与回放校验 `checkedBinding`(偏差 `corrupt-session`/503);`server/agentServer` SHALL 在 `createSession` 的初始批原子首存首份快照,`session/session.Session.restore` SHALL 读最新 revision,无记录的旧日志 SHALL 保持无绑定(视图无 `implementation` 段、无恢复门),不虚构绑定。

`session/session.ts` SHALL 持有 `availableHash` 与 `boundHash`,`viewProjection()` 对有绑定 session 恒附 `implementation:{boundHash, availableHash, compatible}`([core/surface/views](../../../src/core/surface/README.md) 的 `ImplementationView`)。`recover()` SHALL 在 settle 段(优先序 1–3 的已保存决定收尾)照常执行后、`execute` 门之前裁决漂移:bound≠available 即 `implementation-incompatible`/409 且零续行;查询与通用取消 SHALL NOT 因漂移拒绝。`Session.rebind` 与 `server/agentServer.rebindSession` SHALL 按根合同的「kind→格式→`configure` 三态→分支头→部署标识→静止」顺序在同一个无 await 同步段完成全部检查与提交,错误码为 `unsupported-capability`/400、400 形状码、`stale-branch`/409、`implementation-mismatch`/409、`session-busy`/409;提交 SHALL 直接 `journal.append` 追加新绑定快照,SHALL NOT 经 timeline 装饰(不建节点、不推进分支头、不通知观察者),已绑定当前部署的同参重复幂等零追加;冷日志加载 SHALL 不进入 registry。验收见 [test/session-rebind.test.ts](../../../test/session-rebind.test.ts) 10 项(镜像 python/tests/test_session_rebind.py)。

#### Scenario: 依赖实现变化后显式 rebind
- **WHEN** session 依赖的 channel 声明变化使绑定漂移,session 静止,调用方以绑定 principal 通过 `configure` 并回传正确 `{branchId, head}` 与当前 `availableHash`
- **THEN** 服务在同一段内追加绑定快照并返回兼容视图;既有 input、历史、冻结 request 与分支头不变,其后新接纳的输入用新实现

#### Scenario: 漂移下恢复被拒而查询照常
- **WHEN** 换部署冷开一个含未完成工作的 session,宿主调用查询、通用取消与 `recover()`
- **THEN** 查询返回原状态、取消照常提交停止决定,`recover()` 先收尾已到期中断再以 `implementation-incompatible`/409 拒绝续行且零 `execute` 问询

### Requirement: 工具批并发上限的声明与 session 快照

> 来源:根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)「显式有界并行」与 [S6 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s6-tools.md);本条仅约束配置声明与恢复快照,不定义工具调度。

`definitions/configOptions.readLimits` SHALL 通过各 channel kind 的 allowed-key 机制读取、复制 `maxConcurrentTools`;interactive、workflow、loop SHALL 接受 1..2^53−1 的正安全整数,缺省保持未声明并由消费者按1解释,generation SHALL 拒绝该键。`false`、浮点数、`null`、0及超出安全整数范围 SHALL 为 `invalid-limits`。`Session.create` SHALL 为 interactive/workflow/loop 复制 session 自有的 channel limits,并在内部 `session` 记录保存有效上限(缺省保存为1);`Session.restore` SHALL 用该快照恢复原 channel 上限,不得以同名同版本的新部署配置替代;旧记录无字段时按1恢复。此字段 SHALL 保持内部持久化细节,不扩展公开 API、session view 或执行 port。

#### Scenario: 声明按 channel kind 验证
- **WHEN** 宿主以 interactive/workflow/loop 声明有效上限,或以 generation 声明该键
- **THEN** 前三者各自冻结值,generation 与非法值以 `invalid-limits` 拒绝

#### Scenario: 冷重开保持原上限
- **WHEN** session 以 N 创建并保存,随后同名同版本 channel 改为 M 后冷重开
- **THEN** 恢复 channel 仍为原 N(缺省声明则为1),不改变公开 view,且不由本项启动工具执行

### Requirement: 委派以显式载体与持久 ToolCall 推进

> 来源:旧 native-runtime「原生受监督 conversation 调度」;改写(新树不使用 AsyncLocalStorage 或活动对象账本;子项 turn 记录不另立)。

委派 SHALL 由 `core/conversation/delegation/` 以显式载体推进:interactive 主 conversation 用 `Caller` + `MainAdapter`、调查用 `Investigation` carrier、child 用 `Child` 载体,各自携带 journal 路径、conversation 记录键、turn 与授权事实,经 `DelegationPort`(由 `session/session.delegationPort` 满足)写入同一提交边界;不依赖 `AsyncLocalStorage`、全局 current 指针或第二套持久任务账本。每个 child SHALL 由独立 Promise 驱动(`child.ts.startDrive`),其子项记录、system 前缀、开口 material 与创建回执 SHALL 在同一批次原子提交(`createChild`),回执落盘后才启动驱动;child 完成 SHALL 只能来自按 target 声明 `end` schema 校验通过的 standalone end。`ask`(`message.ts`)SHALL 以目标最近闭合边界的快照发一次无工具请求,用目标目录项采样、attempt 记在发送方输入下,并在派发前以 `core/model/skillText.estimateProjectedTokens` 核对含技能正文的出向输入与冻结余量，达到预算时按 `context-budget` 拒绝;`send` SHALL 以原 callRef 作为稳定消息身份,把 `inbox:<callRef>` 记录与 accepted 回执同批提交。材料交付 SHALL 先经当前 read 授权复核,跨树或自身目标违规 SHALL 以 `conversation-forbidden`/403 拒绝,不透露目标存在性。每次真实发送 SHALL 在该次最后宿主回调之后、登记 pending attempt 之前,由发送点经 `core/model/skillText.authorizeRequestRead` 按当前 `read` 复核该请求完整的 `sources`(空集合不发起回调):拒绝沿用 `forbidden`/failed、不可确认沿用 `authorization-unavailable`/blocked,provider 零调用且不留 pending attempt;`skillOutbound` 只负责把选定 skill 正文附到协议消息副本。`ask` 另在登记前对冻结目标 History 做一次 `recheck()`,generation 另在登记后用 `reauthorize` 复核同一来源集并把被拒 attempt 按原 id/number 记为 failed,workflow/loop 直接请求的期限、停止或拒绝先按原身份写该 attempt 终态再传播。工具面 SHALL 按 target 配置解析(达到 `maxGeneration` 时不再暴露 `conversation_create`),不继承父 conversation 的当前集合。

#### Scenario: 目标采样或收尾期间收到 send
- **WHEN** sender 在目标模型采样或终态提交期间发送内部消息
- **THEN** 收件记录与 accepted 回执同批保存,不被旧 conversation 快照覆盖,目标下一轮按接纳顺序消费

#### Scenario: 目标已终结时 send
- **WHEN** `send` 的目标不再处于 working 或其 turn 已释放
- **THEN** 以 `target-finished` 失败回执落地,不写收件事实、不唤醒等待者

### Requirement: 同树等待从原 ToolCall 派生无环依赖

> 来源:旧 native-runtime「原生受监督 conversation 调度」的等待句;改写(TS 在接纳批次内先持久 running 再检测环,等待没有独立任务或账本)。

`core/conversation/delegation/waitGraph.ts` SHALL 只从已提交事实派生依赖边:未终结 child 的隐式父⇒子 join 边,以及已接纳未解除的 `conversation_observe(wait=true)` 显式边(`admitCall` 把原 call 持久为 `running`,不新建 wait id、不新建任务、不发模型请求)。`runObserve`(`observe.ts`)SHALL 先按序判定即时条件(有未消费消息 → `message`;任一目标已终结 → `completed`),否则接纳为 running 再做环检测;候选目标沿依赖图可达 caller(含自身)时 SHALL 抛出 `wait-deadlock`/409,`details` 的 `constraint` 为 `wait-cycle` 并带上 caller 与目标两个 conversationId,不停止目标、不写等待记录或任务。唤醒 SHALL 是纯通知后复查已提交事实(`notify`/`watch`);`readyToFinish` SHALL 在父对话成功提交前先消费已接纳消息,再等待本 turn 全部 child 终态。恢复 SHALL 只对挂起在已接纳 observe 等待上的对话从原 running ToolCall 续等(`resumeAfterRestart`/`resumeWait`),其余中断子树以 `failed/result-unknown` 级联收束;workflow 侧的偏离见[语言 README](../../../README.md)。

#### Scenario: 并发互等与隐式 join
- **WHEN** 同树兄弟并发互等、形成多级等待环、caller 等待自身或祖先
- **THEN** 串行接纳至多一侧,成环候选作为该 call 的失败回执返回 `wait-deadlock` 与 cycle 详情;已有 message/终态按即时回执返回,不留陈旧等待边

#### Scenario: 恢复时原调用仍 running
- **WHEN** 服务重启后由宿主显式 `recover()`,原 call 仍挂在已接纳 observe 等待上
- **THEN** 从原 ToolCall 重建同一等待,只重读事实,不重跑已完成模型轮、不重复采样、不创建新等待任务

### Requirement: 调查候选与 end 完成义务走同一证据路径

> 来源:旧 native-runtime「调查结束候选使用原生判别联合与同一证据路径」;改写(新树没有 `WorkflowRequest`/`WorkflowInvestigation` 判别联合,也没有空 text 兼容分支)。

调查的完成定义 SHALL 是 `definitions/workflowChannel` 命名的配置里 object 根 `end` schema;`core/execution/workflow/investigation.openInvestigation` SHALL 在模型调用之前以 `missing-end-schema` 拒绝缺该 schema 的配置,并以 `records/checkpoint.investigationKey`(loop 轮带 `r<n>` scope)定位隔离 conversation 记录。候选 SHALL 只能来自通过该锁定 schema 校验的 standalone end:`core/tool/batch.endBatch` 走与其它工具相同的 `prepare` → 授权 → 证据路径,把候选值按 `core/tool/evidence.storeEvidence` 内联或写成内容寻址 artifact,并把该 `evidence` 留在 end 的 call 终态记录上,回执只是它的有界投影。父流程 SHALL 经 `records/checkpoint.WorkflowRecord.investigations` 条目(`active`/`completed`+`candidate`/`failed`+`code`)取回候选,不建立第二份候选账本;`ctx.investigate` 对已 completed 的 key SHALL 经 `WorkflowPort.readInvestigation` 复核原 conversationKey 的固定 History 当前 read 闭包后返回 `clone` 原候选,对 active 的 key SHALL 复用 live carrier 而不重建 conversation。候选的语义校验 SHALL 只到锁定的 end schema(`core/tool/schema.schemaError` 的受支持子集):workflow 调查不注入额外校验,`core/tool/batch.endCandidate` 因此把通过 schema 的 prepared 值直接作为候选。interactive 主轮以最终助手正文完成，见[共同主轮完成合同](../../../../openspec/specs/interactive-channel/spec.md#requirement-主轮以最终助手回复完成)。冷重放 SHALL 校验检查点形状、调查 conversation 记录键与配置/turn 一致性(`checkedRecord`、`investigation.parseConversation`),偏离即 `corrupt-session`。

#### Scenario: 恢复到已提交 end 但检查点未推进
- **WHEN** end 证据、回执与调查终态已提交,父 `advance` 尚未保存下一检查点,进程重启
- **THEN** 重放按 conversation 记录键重建主动调查并复用已提交 end 事实继续收尾,不重新采样、不生成第二个候选

#### Scenario: 调查收到无工具的正常停止
- **WHEN** 该调查的原请求保存 `stop='stop'` 且没有 toolCalls
- **THEN** `core/execution/workflow/round.rememberPlainText` 同批写入非空 assistant 正文与固定反馈,原 result 保留,循环继续;恢复不重复反馈、不重做成功工具

### Requirement: 遗漏 end 的纠正沿同一批次继续

> 来源:旧 native-runtime「缺少 end 的纠正沿原子历史提交继续」;改写(新树把纠正留在调查自己的 `port.append` 批次里,没有 `StoredSession.investigate` 与 turn.request 清除)。

`core/execution/workflow/round.ts` SHALL 在调查遇到无 toolCalls 的正常停止时,用同一次提交追加该调查 conversation 的非空 assistant 正文与 `core/tool/end.END_FEEDBACK` 反馈(以 `role:'user'` 的物理消息承载,但 SHALL NOT 创建 input、submission 或工具回执,也不改变输入归属),并保留原 `result` 记录;空正文只存在于 request 的 attempt 结果中,不伪造 assistant。固定完成义务(`END_OBLIGATION`)与锁定 end schema SHALL 随原调查冻结,SDK 自动组装 system 前缀(guard 围栏 + 配置指令 + 完成义务),宿主不手写控制提示。纠正 SHALL 消耗该调查的 `limits.maxModelCalls` 与 `limits.maxToolCalls`。普通 root/loop 分别按已提交 assistant 消息与该 turn 已提交 call 计;continuation 按同输入/同 scoped conversationKey 的 answer attempts 与这些原 turn 的 calls 跨重建 turn 累计（含 pending/stop-unknown）,详见显式 continuation 约束。两者重启后不归零;超出即本轮以 `model-limit`/`tool-limit` 收束,不新增独立纠正额度。

#### Scenario: 纠正期间授权不明或到期
- **WHEN** 正文与反馈已保存,下一次派发前 `check('execute')` 返回不明或本轮期限已过
- **THEN** 已生效决定先行:到期以 `deadline` 收尾,授权不明落 `blocked` 检查点,迟到纠正不覆盖二者

#### Scenario: 三个纠正提交边界重开
- **WHEN** 分别在原 result 保存后、纠正批次保存后、下一冻结请求保存后重开
- **THEN** 只完成原位置的剩余工作,正文与反馈不重复,既有成功工具不重执行,原请求的 attempt 与期限保持不变

### Requirement: 已提交工具事实按归属绑定读取

> 来源:旧 native-runtime「只读事实绑定不可变记录视图」与根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 归属合同;S3 在 session-owned WorkflowPort 增加显式继承前缀定位,通用观察面仍独立接线。

`WorkflowContext.toolFacts(callRef)` 与 `readToolValue(callRef)`(`core/execution/workflow/context.ts`)SHALL 投影原 `{callRef,name,status,prepared,error?}` 与证据原值,不修改记录或触发恢复。`WorkflowPort.call` SHALL 由 `session/workflow.ts` 先定位本 submission 的调查/委派树,原 call.requestId 与 turn 归属均需成立;child 沿原 parent.conversationKey 上溯,每一跳核对原输入,链断/成环或没有调查根即不可寻址。显式 continuation 另外只允许 continuation.head 固定快照中的原 call 与原 turn 归属,不因全卷存在相同 callRef 或工具名而认领兄弟。不可寻址 SHALL 为 `invalid-workflow-call` 且零授权问询。地址成立后,context SHALL 先通过原 evidenceValue/artifact 机制解 preparedRef 参数快照,再以原 name 与实际 prepared 调用 `checkTool('read')`;sources 仍经原 sourcesOf 解析。facts 返回 prepared 副本,readToolValue 只有当前资源授权成立后才读取证据正文。

#### Scenario: 跨 submission 的 callRef
- **WHEN** 传入的 callRef 属于本树与显式继承固定前缀之外的输入或调查
- **THEN** 立即 `invalid-workflow-call`,既不读取 prepared 也不发起授权问询

#### Scenario: 重启后读取原事实与证据
- **WHEN** 宿主持有本输入的 callRef,在重启后读取事实或完整值
- **THEN** 两个方法按当前 read 授权返回有界结果,模型与工具调用次数不变,证据值来自原 artifact

### Requirement: 工具参数与证据的唯一持久副本

> 来源:旧 native-runtime「Typed model-content blocks and durable responses」的参数持久部分;改写(阈值按新树常量校准,删除 responseRef 与 attempt 级 `maxArtifactBytes` 叙述)。

rawArguments 序列化后超过 `ARGUMENTS_INLINE_BYTES`(64 KiB)时,`core/tool/arguments.ts` SHALL 把 assistant `toolCalls` 消息与 call 记录里的 `arguments` 统一替换为 `{argumentsRef, bytes}` 标记(`referenceArguments`,在 `batch.begin`/`declared` 与 `batch.callBase` 两处共用同一引用),全文唯一副本写入 `<sessionId>/artifacts/<sha256>.json`;prepared 快照超限同样引用化为 `{preparedRef, bytes}`(`referencePrepared`)。派发前 SHALL 预检原文与 prepared 序列化均不超过 `ARGUMENTS_MAX_BYTES`(1 MiB),超出即以 `tool-arguments-too-large` 收束该调用(`not-executed`、零外部动作、不询问宿主授权):原文越界在 `runOne` 于定义查找之前拒绝,`parse` 放大出的 prepared 越界在授权之前拒绝且 `prepared` 持久为 `null`,两种拒绝都不写越界那份文件,而已成为事实的原文仍按引用持久(`callBase` 的 `referenceArguments`)。证据 SHALL 由 `core/tool/evidence.storeEvidence` 在 `INLINE_EVIDENCE_BYTES`(8 KiB)以内内联 `{value}`,超限写同一 artifact 目录并记 `{artifactRef, bytes}`;artifact 写入 SHALL 幂等、以 sha256 复核读取,写失败为 `storage-failed`/503 而不伪装成参数非法。`readArtifact` 分片 SHALL 在 UTF-8 字符边界前进,无法前进的分片报 `invalid-arguments` 而非返回空页。`read_artifact` SHALL 核对本对话已提交或本批先行调用拥有的引用；`p1.` 亦可凭当前分支、同一输入树内本对话已消费的显式交接定位最初生产者，不可寻址即 `artifact-not-found`/503 且零授权问询。

#### Scenario: 超大参数只存一份
- **WHEN** 模型给出序列化后远超 64 KiB 的 rawArguments,且 `parse` 放大出另一个大值
- **THEN** 记录里只出现同一 `argumentsRef` 与 `preparedRef` 标记,两个全文各在 artifact 目录一份,`read_artifact` 可分页读回,批次仍不超过 1 MiB

#### Scenario: 超过派发前界的参数
- **WHEN** 原文或 parse 后的 prepared 序列化超过 1 MiB
- **THEN** 该调用 `not-executed`/`tool-arguments-too-large`,不写参数文件、不调用宿主 execute

### Requirement: 协议解码分离正文与推理

> 来源:根[完整响应合同](../../../../openspec/specs/session-service/spec.md)与[F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)；协议内容、Session 原结果采用和逐项消息引用接线分别由原模块承担。

`llm/protocol.ts` SHALL 把 `delta.content` 与 `delta.reasoning_content` 解码为有序 `ContentBlock`(`text`/`reasoning`):同帧正文先于推理,相邻同类 block 就地合并,`ModelResult.text` 只含正文;summary、signature、encrypted 等其他 provider 字段 SHALL NOT 被猜成文本。`core/model/attempt.succeededAttempt` SHALL 保存已校验的完整有序 blocks，由 Session 将其与原 request.result 同批采用；`wireInput` SHALL 将输入 assistant blocks 的实际 reasoning 回送为 `reasoning_content`，不混入正文或业务 output。conversation 消息生产者与 `core/context/messages.buildInteractiveMessages` 的完整引用接线分别按 [F11 tasks](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)验收；已接线的路径须保留原 blocks 和身份，旧无引用历史不补造推理。正文、推理与工具参数文本的 UTF-8 字节 SHALL 受语义上限约束,传输层读取字节 SHALL 另受传输上限约束,二者独立计量;公式与错误码见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。未声明 `streamByteLimit` 时传输上限用该公式;声明值须为正整数且不超过 64 MiB,只替换传输上限。单个 SSE 帧及其未完成残留超过 1 MiB 时以不可重试的 `ModelError('model-stream-too-large')` 结束,语义超限为不可重试的 `ModelError('model-output-too-large')`。

#### Scenario: 混合正文与推理流
- **WHEN** provider 在分片或同一帧内交错发送 `content` 与 `reasoning_content`
- **THEN** result 的 blocks 按到达顺序保留两类内容，`text` 只含正文；原成功 attempt 与 request.result 保存同一完整逻辑内容，消息引用及下一轮历史的实际接线按 F11 独立任务验证

#### Scenario: 未提供 reasoning
- **WHEN** 正常响应只有 `content` 或不含任何推理字段
- **THEN** blocks 只含 text 或整体省略,不合成空白或推测的推理

### Requirement: 模型协议是可注入的异步适配边界

> 来源:旧 native-runtime「异步协议与工具边界」与「模型客户端替换的单次发送保真」;改写(HTTP/SSE 交付已出包,只保留模型协议适配;删除 MCP 连接与"评估 fixture"叙述,保留单次发送保真约束)。

模型接入 SHALL 经可注入的 `llm/types.ProviderProtocol` 完成(缺省由 `createAgentServer` 注入 `llm/protocol.chatCompletions`):一次逻辑调用 SHALL 只 `stream(request, signal)` 一次,以 `AsyncIterable<ModelEvent>` 产出 delta/usage/result 事件;`core/model/attempt.runAttempt` SHALL 只取最后一个 result 事件,并把 result 缺失、`text` 非字符串、`stop` 不在 `stop|tools|length` 词表内归入 `ModelError('invalid-stream')`。协议替换 SHALL 保持"一次 protocol 调用只有一次出向请求":SDK SHALL NOT 引入协议内隐藏重试或第二层恢复,持久 attempt、冻结请求与原期限仍是唯一执行依据。发送所需的 fetch、`TextDecoder`、`Buffer`、`crypto.createHash` 与 `node:sqlite` SHALL 全部来自 Node 运行时或 `node:` 内置模块,包运行依赖 SHALL 为空。

#### Scenario: 注入自定义协议
- **WHEN** 宿主注入一个不经过网络的 fake protocol 装配服务
- **THEN** generation、interactive、workflow、loop 与委派路径照常执行与恢复,SDK 不加载默认 Chat Completions 的实现细节

#### Scenario: 自定义协议返回非法结果
- **WHEN** 注入 protocol 的 result 事件缺 `text`、`stop` 越出词表,或流在 result 前结束
- **THEN** attempt 以 `ModelError('invalid-stream')` 失败,输入按该 code 收束,不提交 succeeded attempt

### Requirement: 默认 Chat Completions 的发送、凭证与失败分类

> 来源:旧 native-runtime「模型客户端替换的单次发送保真」;改写(改为记录当前 fetch 实现的连接与分类约束,删除候选 SDK 评估场景)。

`llm/protocol.ts` SHALL 每次 `stream` 只发一个 `fetch` POST(地址由 provider 的 `endpoint.url` 直接指定，或由 `baseUrl` 解析 `chat/completions`，再按根合同编码 `endpoint.query`),`redirect` 取 `manual` 使 3xx 落入分类表而不是被跟随或伪装成传输失败,不维持跨请求连接池、不设自有超时。声明期有效性 SHALL 由 `definitions/provider.httpUrl` 承担根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)「baseUrl 声明期基本有效性」,其字符级取值集是本语言实现决定:先以**原始串**判定 C0/空格、反斜杠与 DEL、U+0080–U+009F、NBSP、非法百分号转义(`%(?![0-9a-fA-F]{2})`)、任何位置的 `?`/`#`、scheme 后缺非空 `//authority`(`RAW_AUTHORITY`)与 authority 内任何 `@`(含空 userinfo),最后才 `new URL` 判 scheme 与端口/主机字面量;合法地址 SHALL 原样保留供协议组合,不重序列化、不小写化、不百分号编码——被 WHATWG 修复过的空 query/fragment/userinfo 在解析结果里已无法与"从未声明"区分,因此这些判定不能改在解析后进行。协议层按根合同合并 `endpoint.headers`；认证 SHALL 只用本次 `ModelRequest.secret` 生成 `auth` 选择的单头，SHALL NOT 缓存或复用前一请求的认证头或 cookie。失败 SHALL 先有界读取错误体的 `error.code`(首块、不超过 8 KiB,正文本身不持久化也不外泄)再按状态归类:`context_length_exceeded`/`context_overflow` → `context-overflow`(不可重试),401/403 → `model-auth`(不可重试),429 → `rate-limit`(可重试),≥500 与发送期异常 → `transport`(可重试),其余非 2xx → `invalid-request`(不可重试),2xx 但 content-type 不是 `text/event-stream` → `invalid-stream`。取消与期限 SHALL 原样传播为 `AttemptAborted`,不归入 `transport`;流的 `finally` SHALL `cancel` 并释放 reader。重试裁决 SHALL 只由 `core/model` 做,当前实现单 attempt 即终态。`transport` 的每条归并(发送期 fetch 异常、真实 HTTP ≥500、SSE 与非 SSE 正文命中 transport 词表、这两处错误对象内嵌的 5xx、读流期间非 `ModelError`)SHALL 向 stderr 写恰好一行 JSON。`source` SHALL 是 `send-exception`、`http-response-5xx`、`sse-error-token`、`sse-embedded-status`、`non-sse-error-token`、`non-sse-embedded-status`、`stream-read-exception` 之一;只有 `http-response-5xx` 表示传输层的真实 HTTP 5xx,内嵌数值状态不得记成 HTTP 状态。行内还可以有自本次 `stream()` 起的 `elapsedMs`、协议层已有的 `bytes`(可得才带)和 500–599 的 `status`(仅真实 HTTP 5xx 与两类 embedded 来源)。SHALL NOT 含响应体、帧、`error.message`、异常栈、URL、header、凭证、token 原文或 `Error.name`。5xx 若先被归为 `context-overflow` 则不写。未命中词表的流内帧不是 `transport`,其分类仍只是既有 `details.upstream`。写入失败被吞掉。事件 SHALL NOT 进入 `ModelError`、attempt 或 Journal,也不得改变 `retryable`。该写入不是包根导出;Python / Rust 镜像另排。

#### Scenario: 多请求使用不同凭证
- **WHEN** 同一协议实例先后或并发处理不同 BYOK 请求
- **THEN** 每次只发送自身凭证的 header,不继承前一请求的认证头

#### Scenario: provider 返回重定向
- **WHEN** `baseUrl` 指向会 302 的服务
- **THEN** 该 3xx 按 `invalid-request` 分类为配置错误(不可重试),不跟随跳转也不报成传输故障

#### Scenario: 传输失败的进程内归因
- **WHEN** 一次 Chat Completions 调用因发送失败、真实 HTTP 5xx、SSE 或非 SSE 的 transport 词表、错误对象内嵌的 5xx、或读流异常归为 `transport`
- **THEN** stderr 得到恰好一行有界 JSON,`source` 区分上述来源且内嵌状态不记成真实 HTTP 状态,`ModelError` 仍是可重试的 `transport`,attempt 与 Journal 不新增字段;模块内 seam 替换后 stderr 不再写该行;写入失败不改变终态
- **AND** 非 `transport`、主动取消与 deadline 不写该行

### Requirement: attempt 是唯一计量事实,混键在读取边界裁决

> 来源:旧 native-runtime「Promise usage 快照与派生事实索引」与「持久记录解释与活动执行分离」的用量部分;改写(删除逐 head 派生索引、`Session.usage` 与 rewind 保护;键合同与混键裁决按新树)。

一次模型调用的计量 SHALL 只由 `attempt:<requestRef>:<number>` 记录表达(`records/attempt.attemptKey` 是后缀键的构造点,`parseAttemptKey` 从最后一个 `:` 分离,旧无后缀键 `attempt:<requestRef>` 仍可读、序数只取记录 `number`)。当前写面是混合的:`session/interactive.recordAttempt` 已用 `attemptKey`(pending 与终态共享同一后缀键),而 `session/session.recordAttempt`/`recordWorkflowAttempt`/`recordDelegationAttempt` 与 `session/workflow.commitSample` 仍写旧无后缀键,待 A13-TS2 随 session 写面切换;`number` 的三个构造器仍固定为 1;generation 的 blocked 续行另外传入下一序号,同一请求的两次 attempt 使用不同后缀键,不覆盖。`core/model/attempt.ts` SHALL 把每个 usage 事件折叠为本 attempt 的累计快照(按字段覆盖、省略字段保留既有观测)与确认并集(同名只计一次,不带 `finalFields` 的事件不清除既有确认),`succeededAttempt` 与正文/终态同批写入 `usage` 与 `finalFields`,空集合不写键;确认 SHALL 只来自协议事件,不从 result 正文、`stop` 词表或传输成功推断。流式层对 usage 事件只做形状归一与累计折叠,不做跨事件拒绝(2026-11-03 用户裁定回滚 A14;读取侧整次拒绝保留为已落盘损坏记录的兜底)。同一 `(requestRef, number)` 的新旧键混存 SHALL 由 `records/attempt.uniqueAttemptForms` 统一裁决(新键优先、被取代的 pending 不计、两条终态分歧 → `corrupt-session`),`core/surface/usage.usageView` 与 `core/surface/activity.sessionActivity` 共用该入口,同一身份只计一次。`core/context/`、`records/` 与 `session/` SHALL 只做转写与键构造,不新增第二份校验器或累计账本。

#### Scenario: 同一请求的多次 attempt
- **WHEN** 同一 requestRef 先后落两条 attempt 记录(重试或不同序数)
- **THEN** `usageView` 把它们各自聚成一行,`total` 只在 input/output 都最终已知时求和,分项永不并入;缺失字段读作未知而不是零

#### Scenario: 新旧键同时出现
- **WHEN** 同一 `(requestRef, number)` 同时存在旧无后缀键与新后缀键,且两者终态值不同
- **THEN** 该次读取按 `uniqueAttemptForms` 判为 `corrupt-session`/503,不静默择一

### Requirement: usage 固定物理快照与当前交付权限

TypeScript SHALL 按共同 [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [F11 首增量](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md)，由 `Session.usage(options?:UsageQuery):UsageView` 薄转 `session/usage.ts`。同步入口 SHALL 先检查 `Session.closing || Journal.closed`，以捕获的 `journal.seq` 调用 `journal.snapshot({untilSeq})` 一次取得该上界内的完整物理 records（独立副本，不别名 live `records`，不在读取时重解析已发布批次）；SHALL NOT 使用分支 History、live records 的可变别名或授权后的 latest 来选择范围。`Journal.closed` SHALL 只反映追加句柄关闭状态，不改变其它读写入口。

读取与交付前 SHALL 在同一固定 session.owner 的 namespace/id 与当前 principal 之间核对归属，并以 `sources:[]`、不带 model/tool 的基础 read 询问宿主。同步回调返回后 SHALL 再查当前主体及生命周期，不交付失权或已关闭的结果。无 owner、非对象或缺字符串 namespace/id SHALL 为 corrupt-session/503；现有 server 的无归属重开策略不在本项修改。usage 与 activity 共用 `session/usage.ts` 的 `requireMetadataOpen`/`checkMetadataRead`；旧 `Session.check` 不变。

`core/surface/usageScope.ts` SHALL 只以固定记录中的身份 metadata 解析 requestId、主 turn 的已纳入成员、原 canonical owner 监督后代及程序调查根，供 `usage.ts` 选择同一个权威 attempt 集合。实际计量请求的 owner/input/turn/conversation 与 summaryFor 引用缺失或矛盾 SHALL 整次拒绝，未计量的无关请求不额外展开。调查根只认实际无 parent 的 scoped key；该 key 恢复后可对应新 conversationId/turn，旧 child 的冻结 parent 按原 conversationId 读取物理开口消息的 index/requestId/turnId，根请求的旧 turn 也以物理开口身份确认。逻辑树按冻结 conversationKey 追溯，不用 latest root id/turn 改绑旧消耗，不读取消息 content、工具证据、artifact、凭证或执行配置，不增加账本或查询框架。`UsageQuery`/`UsageView` SHALL 仅经包根 type export；运行时仍只有原九个公开值。

#### Scenario: read 回调同步提交或改变主体
- **WHEN** 基础 read 回调同步接纳输入、更新用量、rewind、关闭或原地修改 principal
- **THEN** 数字、scope 与 commitSeq 始终属于回调前的物理快照；当前主体不符或关闭则零交付，原业务与 Journal 不被查询改写

#### Scenario: 调查恢复后旧树仍计量
- **WHEN** 同 scoped key 的调查恢复为新 conversationId/turn，旧 child 的 parent 保持原身份
- **THEN** session、原 input 与实际调查根统计旧根、旧 child 及新 attempt 各一次；错误原开口身份仍拒绝为 corrupt-session

### Requirement: surface 只交付同步纯投影

> 来源:根 [session-service](../../../../openspec/specs/session-service/spec.md#requirement-session-活动投影与范围观察) 与 [F11 第二增量](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md#第二增量activity-固定快照)。Session 活动观察已接线；HTTP/SSE 交付归使用方；正文 delta 仍由相应后续增量处理。

`core/surface/` 的四份投影 SHALL 是同步纯函数:只接收投影所需字段与一份调用方固定的记录快照,不 import `session/` 或 `server/`、不做 I/O、不 await、不授权、不写 Journal。`views.ts` 的 `submissionView`/`sessionView`/`turnView`/`messageView`/`messagePage` 交付终态与分页形状;`activity.ts` 的 `sessionActivity` 给出 `{sessionId,commitSeq,conversations,requests}` 与可选 `partials`，以固定 records 和普通 readonly 身份列表解释主 conversation、程序调查根、child、真实 attempt/call 计数、已保存时间与 loop 轮；request 项包含原 origin/purpose、真实 conversationId（直接采样为 null），程序根额外交付 investigationRef。pending request 仅在该原 dispatch 当前活跃且 owner 未收尾时为 running，否则 unknown；失败和成功不因普通 owner 终态改成取消。`facts.ts` 的 `toolFacts` 给出默认 50/上限 100 的有界页,`evidence` 永不内联、只给 `{callRef, field, bytes, sha256}` 引用;`usage.ts` 见上一条款。运行时摘要形状错误 SHALL 报 `invalid-input`,记录越界 SHALL 报 `corrupt-session`。`core/model/request.buildRequest` SHALL 在冻结请求中保存 `origin`、`purpose` 与 `owner`,归属由 `requestAttribution` 根据实际输入、turn 与 conversation 生成;直接采样只记录 submissionId,不虚构 turn 或 conversation。`usageView` SHALL 按同一批 attempt 的冻结 model/origin/purpose 发布 `byModel`/`byOrigin`/`byPurpose`,不从相邻记录猜测。`Session.activity()` 由下述固定快照入口交付；`Session.toolFacts()` 由 session/facts 与 factRead 接线，`Session.watch()`、SSE 与 delta 流 SHALL NOT 被视为已交付；公开工具值分片由 `session/toolValue.ts` 接线。工具事实的归属核对与材料授权 SHALL 留在调用方(见「已提交工具事实按归属绑定读取」),用量的数字范围由上述 usageScope 纯解释。`Session.view()` 对 interactive/workflow SHALL 在一次 `check('read')` 后读取 `checkedTimeline(records).current`,以 `visible(...).seqs` 经 `Journal.snapshot` 固定当前路径,再调用同步纯函数 `session/branchView.branchSessionView`;它 SHALL NOT 恢复、驱动、追加 Journal 或读取 `Submission.settling()`。有 current 时 `branch` SHALL 是独立的 `{branchId,head}` 副本,没有 current 时返回 `branch:null`、`status:'open'`、`active:false`。状态只由 current branch 自己接纳的 input 与其绑定的主 turn 派生,不把祖先分支输入/turn 当成本分支新结果。interactive status 优先 running/blocked turn,其次 queued input,最后最新主 turn;`active` 当且仅当有 running/blocked 主 turn 或 queued input。workflow 的 accepted 与 blocked input 均为 unfinished 且 active,否则 status 取最新 nondiscarded input 或 `open`。generation/loop 的顶层字段形状不变,loop 原有 `loop.active` 保留。

#### Scenario: 冷重建后的同一快照
- **WHEN** 用同一份 `journal.records` 与 `commitSeq` 两次调用 `sessionActivity`
- **THEN** 两次投影相等,不新增文件或记录,也不改变任何输入终态

#### Scenario: 预览指向已结算的 attempt
- **WHEN** 某请求的 attempt 已 succeeded/failed 或该输入已关闭
- **THEN** `partials` 丢弃该项,只保留仍绑定 pending attempt 的预览,不把迟到内容当作持久回答

### Requirement: activity 同步固定所选路径与实际运行态

`Session.activity(options?:ActivityQuery):ActivityView` SHALL 薄转 `session/activity.ts`。`ActivityQuery` 只接受 own keys conversationId/branchId/head 的普通对象或 null-prototype 对象，undefined 省略，字段先复制再进入宿主授权。分支与 head 的解析 SHALL 复用原 `captureHistory`；generation/loop 显式有效分支参数为 unsupported-capability/400。records、commitSeq 与本地运行态 SHALL 在同一无 await/宿主回调的同步段捕获，查询不展开历史材料授权、不调用 delegation.conversations、不恢复工作。

`AttemptObservation.isActive` 与 `AttemptObservations.activeRefs(records)` SHALL 只读已有句柄与固定 records 中权威最高编号 pending attempt 的相同身份，SHALL NOT 为读取调用 handle/attemptObservation 创建 observation。主 turn 与程序根 SHALL 同时匹配固定快照、当前开放身份及 canonical `Submission.settling()`；程序根经原 checkpoint key 到现有 `workflow.carrier(key)` 核对 conversationId/turnId。child SHALL 使用原 startDrive/finally 维护的实际 driver 标志与同一持久身份，不能从保留的 Promise 存在猜测活跃；冷重建标志为 false。activeToolCalls SHALL 复制原工具执行者登记的集合，不从持久 call.status 推断派发。首版 partials 传空列表，不预建 observer 或正文 delta 状态。

activity 与 usage SHALL 共用 metadata read helper，以固定 session.owner、空 sources、无 model/tool 作投影前和交付前两次当前授权，回调前后均检查生命周期和 principal。查询返回普通值，不追加 Journal、不读正文、artifact、目录、凭证、protocol 或 recover；授权回调提交、取消或 rewind 不能替换已捕获的 records/seq/runtime。

#### Scenario: 回调重入与冷开
- **WHEN** metadata read 回调同步提交/rewind/取消，或持久 session 在没有旧进程 driver 的情况下重开
- **THEN** 回调内的新状态不混入原快照；冷开不派发，原 pending 为 unknown、未终结 conversation 为 blocked；交付前撤权/未知/关闭/主体改变零交付

### Requirement: Session 工具事实页由原路径与原 producer 当前读取限定

TypeScript SHALL 按共同 [工具事实合同](../../../../openspec/specs/tool-conversations/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 与 [F11 工具事实设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-tool-facts.md)，由 Session 薄转 `session/facts.ts` 的同步 `readToolFacts`。公共 query/DTO SHALL 仅以 type export 进入包根，内部 scope、CallRecord、producer reader 与 token 实现不进入运行时导出面；公开值分片见下述共享原路径与 producer 读取条款。

入口 SHALL 在首次可重入授权回调前复制 query、物理 seq/records、实际 activeToolCalls 和原 input.branchId 的祖先精确 seq 路径；旧输入 SHALL 沿原 branch，不采用 current 或授权期间的新 head。基础 metadata read SHALL 使用 `usage.ts` 现有 helper 并先于定位错误，generation 在基础 read 后拒绝能力。continuation SHALL 仅从显式 head 的 exact completed checkpoint entry、原 root 无 parent／opening index1 身份与同原 turn 的 succeeded end/evidence/成功配对回执证明原闭合，再沿原 canonical input/branch 递归固定 node.seq；本语言调查不增加独立 turn 记录，新 branch.createdSeq 不阻挡祖先前缀。pure facts 与 factScope SHALL 保持范围／配对／值引用规则的 owner，Session 不改写原 call、turn、conversation 或 submission。

`session/facts.ts` SHALL 编解码规范 JSON/base64url cursor，绑定 channel/session、发起 request/scope、原 branch/head、untilCommit 与下一位置；每页重新构造该原集合及当前授权，token 不是授权凭证。位置越出固定集合 SHALL 为 invalid-cursor，显式非法上界 SHALL 为 invalid-commit，显式上界与 token 矛盾 SHALL 为 invalid-cursor。数量默认50/上限100，完整公开页 UTF-8 JSON 字节默认65536/范围256–65536；预算计入实际编码 token，先 forceRefs 再逐步减少尾项，无法容纳一项 SHALL 为 fact-page-too-small。

`session/factRead.ts` SHALL 只授权最终页实际 producer 与其原材料闭包。它 SHALL 读取持久 toolSources，不能依赖当前可执行工具、parse/execute/toModel、凭证、模型、业务函数或恢复；未声明工具只允许无 prepared/evidence 的 metadata 项。preparedRef SHALL 先作无 tool body 的 source-only read，再物化并验证 digest/bytes/规范 JSON，随后以真实原 prepared 作 producer read；正文未获准前不读取证据附件。每个回调前后 SHALL 检查固定 committed owner、当前 principal 与句柄生命周期，交付前再次 metadata read 与完整实际 producer 闭包 read，不保存 grants，不写 Journal 或 activity 正文。

read_artifact SHALL 先以原页冻结来源做 self read，成功页优先按持久 `producerCallRef`（`p1.` 页缺少或矛盾为 `corrupt-session`，不回退）并在旧裸引用缺省时按原 conversation 声明／回执物理顺序选择更早 ownedRefs producer，递归去重拒循环；失败无证据且无更早 producer 可仅 self read，已有 evidence 却无 producer 为 corrupt-session。截断成功调用另在 `call:` 记录同批持久可选 `continuation:{p1,kind,bytes,digest}`。observe SHALL 仅以原 evidence.items 的真实 conversation 与 modelCalls/toolCalls 前缀展开实际回执。ask SHALL 从原串行 dispatch window 唯一定位同 sender owner 的冻结请求，按其 historyUntilCommit 和原祖先链经 sourceMessages 还原闭合材料及压缩来源；不导入后来的 ask／目标材料。History 仅将原 `observedMessages` 纯 helper 以模块级 export 供新 reader 复用，既有 History 授权 consumer 不变。

#### Scenario: 原注册表改变与最终撤权
- **WHEN** 冷打开时旧工具已移除或同名 sources 改变，或最终 producer read 被拒绝／未知／关闭／主体改变
- **THEN** 读取描述保持原持久 sources 和真实 prepared；失去当前权限时零交付，原业务和 Journal 不变

#### Scenario: 系统闭包与固定窗口
- **WHEN** 原 artifact／observe／ask 之后追加无关来源，或 workflow 恢复替换 root、continuation 进入新分支
- **THEN** 原页只包含原固定身份与已消费材料；后来来源不加入问询，旧来源撤权仍拒绝，原 head 之外和兄弟不可寻址

### Requirement: Session 原请求预算只读数字快照

`Session.context(requestRef:string):ContextBudgetView` SHALL 薄转 `session/context.ts`，包根仅 type export DTO。requestRef SHALL 为非空 opaque string，不套 UUID/Journal ID 格式；形状错误为 invalid-context-scope/400，未知请求在基础 read 成立后为 request-not-found/404。入口 SHALL requireMetadataOpen 后固定全物理 Journal.snapshot(untilSeq)/seq 与原 committed owner，经 usage 的 requireMetadataOpen/checkMetadataRead 在定位与投影前、交付前各做一次 metadata read；空 sources、不带 model/tool。回调前后复查当前 principal 与固定 owner、Session/Journal 生命周期，拒绝／Unknown／close／改主体不交付；同步 append/rewind 不滑动 records 或 commitSeq。旧 branch、loop 原轮、历史请求不以 current/latestInput 过滤。

`core/surface/context.ts` SHALL 只解释原 request.contextBudget、maxOutputTokens、model 与必要身份 metadata，复用 usageScope.usageOwner 原 input/main turn/child/调查/summary 归属闭包，不复制算法或调用 usage 聚合全部 attempts。选中 request 无 attempt 仍可读；可选 request.requestRef 出现时须与 key 引用一致，model 为非空字符串。归属／记录损坏 SHALL 为 corrupt-session/503，并在 Session 首次基础 read 后暴露。纯投影不读取 messages 正文、prepared、response/result、工具 schemas 或 artifact，不重估、不读新目录、不用 usage 覆盖估值。

DTO SHALL 精确为 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`。contextBudget 缺省/null 为无依据，存在时须为普通 JSON object；recognized 数值缺省/null 为未知。已知 W/O 须为正安全整数，E/H 须为非负安全整数；非法已知值为 corrupt-session，不能降为 null。basis O 与原 maxOutputTokens 同知须相等，basis O 未知时仅可沿合法原 maxOutputTokens；其余未知值为 null。四数全知时 remaining=max(0,W-E-O-H)，否则 null。旧依据不因部署模型／工具移除而消失，不回填新模型窗口或默认 headroom；只读零模型／工具／凭证／业务／时钟／recover 调用和零 Journal 写入。response/preview 正文资格 SHALL 另项按原材料闭包核验，不能复用本 metadata 许可。

#### Scenario: 固定预算与当前读取资格
- **WHEN** 原请求经 activity 给出 ref，后来追加、切分支、恢复换根或冷开更换目录，且当前 metadata read 成立
- **THEN** 返回该原 request 的数值与捕获物理 commitSeq；最终撤权、Unknown、关闭或主体变化均拒绝交付，原业务记录和预算不变

### Requirement: Session 单项 InputView 固定原生版本与当前材料资格

TypeScript SHALL 由 `Session.findInput(requestId:string):InputView|null` 薄转 `session/inputs.ts`，包根仅 type export InputView，不导出纯算法。外部身份 SHALL 复用 validateInput 的原 requestId 格式，非法为 invalid-request-id/400；已关闭为 session-closed/503。未知 ID SHALL 通过当前基础 metadata read 后返回 null，不校验不存在输入的 contentVersion；已知项 SHALL 取原 session 出生版本中的非空 contentVersion，缺失／畸形为 corrupt-session/503，不回填当前部署 version。

首个可重入回调前 SHALL 固定物理 seq/records、原 input birth branch、实际 canonical Submission.settling 驱动摘要、checkpoint 和 producer 集合。纯 `inputView` SHALL 消费普通 options.contentVersion/runtime.drivingInputs/workflow/historyHead，负责 included/canonical main turn 与共享 steer 的身份／状态投影，不读取 Journal。驱动尚未登记的同步 execute 重入窗口及 cold handles SHALL 不猜测真实驱动；generation 后续 pending attempt 为 working/generating，同步 readOutput 内完整协议响应为 working/validating，协议成功不代替业务成功。queued 仍为 accepted/queued，cancelRequested 仅原 input/canonical turn 的停止事实成立。

interactive 终态 historyHead SHALL 对应原 main turn 首次 terminal version 的真实 timeline node；queued/discarded 无 turn 则取自身 birth/drop node，开放项取此次原 birth branch 捕获 head。公开 commitSeq SHALL 始终为物理上界，historyHead 可直接供原 branch 的 messages 使用；后续 turn、current B 或授权重入不移动边界。workflow/loop SHALL 从 input birth 至首 terminal（loop 另截于下一 birth 前）结合原 branch ancestor seq 集合选择最后 workflow version，不取 latest singleton。continuation 保留自己的 input/branch 身份，消费本输入区间已提交的 checkpoint；reader 不回退祖先 progress、不从 saved/candidate 猜业务 details。读取层的 checkpoint fixture 验收保留；initial/save writer 的真实求值与原批保存见下文，不将 fixture／clone／spread 本身作为 writer 已完成的证据。

output、progress.details、error.details SHALL 按键存在触发材料资格，包括 null/false。interactive SHALL 解释原 historyHead 前缀的主 conversation producer 及原 relay 闭包；workflow/loop SHALL 仅选择该 input 原调查根／后代，显式 continuation completed 根沿原 head 与原 canonical call 读取。复用 `facts.path/captureFactScope`、`selectFactCalls` 与 `FactRead.historyProducers/authorize`，不得调用公开 toolFacts 重捕获或修改旧 History consumer。持久 sources、source-only 物化前授权、实际 prepared 与系统 relay 闭包当前读取与事实页一致；直接 request 无工具 lineage 的宿主材料仍沿基础 read。交付前 SHALL 再做固定 owner／当前 principal／生命周期 metadata read 与同 producer 闭包 read，不缓存 grants；拒绝／Unknown／close／身份变化不交付缓冲正文。find SHALL 零模型／工具／凭证／parse／execute／toModel／initial／progress／readOutput／recover／时钟调用和零 Journal 写入。

#### Scenario: 原输入与分支保持固定
- **WHEN** 输入已终结后出现后续 turn、新 loop 轮、workflow continuation 或 read 回调内 submit/rewind
- **THEN** 返回本次捕获物理上界、原输入身份、原终态 historyHead 和本区间 checkpoint；当前权限仍逐次复核，结果不混入后来材料

### Requirement: initial 与显式 save checkpoint 业务投影原批接线

共同行为来源：[F11 输入设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)「业务进度的写入边界」。TypeScript SHALL 在 `session/workflow.stageAdmission` 和 `session/loop.roundCheckpoint` 建立完整首检查点后，存在声明时同步调用 `session/progress.evaluateProgress`，结果写入私有 `WorkflowRecord.progress?:unknown`，与原 input/checkpoint（loop 另含 schedule）同批追加；未声明 SHALL 不增加属性，null/false/0 SHALL 按键存在保留。原 append 拒写 SHALL 零输入／检查点／句柄采用，同 ID 可在结果缩小后重新接纳。

`records/checkpoint.callbackView` SHALL 只剔除私有 progress 后复制普通 JSON，progress 与 `core/execution/workflow/run` 的 advance SHALL 共用它，保留其余原字段，包括 continuation.scope 和 loop round/schedule；宿主参数和返回投影 SHALL 与持久数据隔离。投影 SHALL 逐值物化有限数字、字符串、布尔、null、普通对象／null-prototype 对象与稠密普通数组；undefined、function、symbol、bigint、非有限数、cycle、自定义容器、Promise/thenable 以及普通异常 SHALL 为 invalid-progress/400，ServiceError SHALL 原样传播。SHALL NOT 使用 JSON stringify 的静默丢字段／非有限数转 null 将非法结果伪装为有效；原生 Promise 可仅消费 rejection，SHALL NOT await 或调用任意 thenable.then。

首轮所有 staging 回调返回后 SHALL 保持原同 ID/read 优先及 branch/唯一名额最终复查。loop 定时接纳 SHALL 固定原等待 schedule，在 execute、initial、时间与 progress 全部回调后、admitChanges 前确认对象仍 current、无 stopped/blocked/active 且 Session 未 closing，否则 invalid-workflow-call；fire 的错误阻塞 SHALL 仅修改它捕获的同一原等待 schedule，SHALL NOT 覆盖重入已提交的停止、新 active 轮或其它 schedule 修订。

显式 `ctx.save` SHALL 继续沿 Context.admissible→宿主值 JSON 物化→WorkflowSession.save→Session.commitWorkflow 原链调用。未声明 progress 时 SHALL 保持一次原 qualify 后从 latest checkpoint 纯 revise 并 append 的原顺序。有声明时 commitWorkflow SHALL：先通过原 qualify，再捕获 WorkflowSession.record() 的最新 basis identity，revise 成含本次新增 saved 的 prospective checkpoint，复用 evaluateProgress 求值及复制结果，再次执行同一原 qualify，最后确认当前 record 仍为 basis，否则 invalid-workflow-call；不得重跑回调追赶新状态。最后 identity 检查 SHALL 位于所有宿主回调（包括投影返回 getter 与最终期限时钟）之后，与 append 之间无更多 callback/await。仅 request/attempt 等无 checkpoint 的批 SHALL 不因 journal.seq 增长而失效。

两次 qualify SHALL 保留原 invocation/input/active investigation/停止/当前 branch/期限/closing 资格及期限时钟返回后的活状态复查，不新增 execute 授权问询；成功 append 后才由原 WorkflowSession adopt 和 Context.changed 采用，progress/checkpoint/原 workflow-checkpoint point 保持同批。非法结果/异常、资格失效、basis 变化及真实 Journal 拒写 SHALL 零外层采用，inner 已提交 checkpoint/details 不覆盖，合法小值重试从最新 saved 的同一下一位置继续。

request cache、调查 candidate、attempt、finish、continue、冷开、恢复准备与读取 SHALL 不重算投影；finish 沿用 latest 已提交 details，continuation 保留截点 details，新的合法 save 才求值；loop 每轮重新求值，旧轮读取使用原版本。

#### Scenario: save prospective 投影与最终资格
- **WHEN** ctx.save 投影读取本次 saved 与原缓存/候选，或回调／返回 getter／最终期限时钟同步 save/finish/cancel/close/开启调查/越过期限
- **THEN** 原资格和 basis 均成立才一次提交新 checkpoint/details；inner 成功或原资格失效时外层不写、不 adopt、不设置 changed；没有 checkpoint 的在途 request/attempt 批仍允许本次 save

#### Scenario: initial 原批与重入保护
- **WHEN** progress 返回 falsey JSON、宿主修改副本、返回非法结果、触发真实 1MiB 拒写，或同步重入 submit/rewind/cancel/定时触发
- **THEN** 只交付原批已提交 details，拒绝零外层采用；同 ID 检查当前 read，过时 branch 或 schedule 不覆盖回调内 winner；旧轮 find/list、cold recover 和 continuation 保留原投影且不再次求值

### Requirement: Session InputView 列表固定全物理接纳序并逐页授权

`Session.listInputs(query?:InputQuery):InputPage` SHALL 薄转 `session/inputList.ts`。query SHALL 仅含可选 cursor/limit，undefined 等同省略；limit 默认50、正安全整数1–200，非法形状／字段／range 为 invalid-input/400，不接 untilCommit 或 branch。返回 `{untilCommit,items:InputView[],nextCursor:string|null}`，空集合显式空 items/null cursor；各 branch 和 loop 轮均按固定 Journal.snapshot 内 input key 的物理首次插入顺序列出，同批 change 保持原序，修订不重排，不按 ID／acceptedAt／latestInput 排序。

cursor SHALL 为规范 JSON/base64url，字段精确为 kind=inputs、channel、sessionId、untilCommit、nextPosition。跨身份、未来物理上界、非正安全整数、nextPosition 不指向固定集合的下一项、额外／重复字段与非规范 JSON/编码拼写 SHALL 为 invalid-cursor/400；token 不代表授权，不保存 runtime。后追加、current 分支切换、冷开 SHALL 保持固定集合与其原 head/checkpoint，DTO.commitSeq 恒等于 token/首页捕获 untilCommit。本地 drivingInputs SHALL 每页从当前实际已登记任务重新捕获，cold 不声称执行中，即使固定 committed 版本仍开放。

首个宿主回调前 SHALL 固定当前物理 snapshot/owner、token 上界内 snapshot、一次 runtime 和本页全部 view／producer 集合；共用一次 FactRead，不调用公开 findInput 逐项重捕获。`inputs.ts` 的 drivingRuntime/prepareInput/qualifyInputDelivery SHALL 是已验 find 的等价抽取，原 capture/firstTerminal/inputProducers 解释及 find 的基础 read→材料→基础 read→同材料→最终 owner/lifecycle 顺序不变。列表基础 read SHALL 先于 token/定位错误，材料检查仅本页 output／progress.details／error.details（按键存在，包括 null/false）的原输入来源与 relay 闭包；未入页来源撤权不扩大当前资格，任一失败整页拒绝。交付前再次 metadata 与同闭包当前读取权，回调前后检查固定 owner、当前 principal 和生命周期，不缓存 grants，不导入授权期间新输入或 head；零 Journal 写入、模型／工具／凭证／业务回调与恢复。公共包根 SHALL 仅 type export InputQuery/InputPage，不公开内部 reader/helper。

#### Scenario: 续页集合固定而资格保持当前
- **WHEN** 首页之后新增输入、rewind 或冷开，且后页的一项来源已撤销
- **THEN** 后页仍定位原 untilCommit 的接纳集合与原版本，按当前 runtime 投影；撤销来源仅在触及该页材料时拒绝，不交付部分列表

### Requirement: Session 工具原值按严格 UTF-8 字节位置分片

TypeScript SHALL 由 `Session.readToolValue(query:ToolValueQuery):ToolValuePage` 薄转 `session/toolValue.ts`，query/DTO 仅 type export 到包根。该同步入口 SHALL 复用 `facts.captureFactScope` 的原输入分支、显式 untilCommit 与 completed continuation 解释，首次授权前固定 query、物理 records/seq 和原 call；不得调用公开 toolFacts 重捕获。基础 metadata read 先于 scope/call 定位错误；未知／跨范围 call 为 investigation-forbidden/403，generation 基础 read 后 unsupported-capability/400。

arguments SHALL 只取原 prepared，null／缺省为 tool-value-not-found/404，不回退 rawArguments；evidence 顶层 null／缺省同为404，`{value:null}` 保留原 JSON null。已有失败／unknown 调用值可读但不证明成功。正文 SHALL 在 FactRead 对原 producer 和原 relay 闭包授权后读取，交付前再次 metadata 与同闭包当前授权；source-only read／actual prepared／owner／principal／生命周期检查与事实页相同，旧 WorkflowContext 定点值接口不迁移。

`FactRead.valueBytes` SHALL 对 inline 值采用 writer serialize，对引用采用原 artifact 字节，不 parse 后重编码。`core/tool/evidence.artifactBytes` SHALL 仅增加模块级 export 供复用既有 digest 验证，不进入包根也不改变 readArtifact 实现；新 reader 额外检查声明 bytes、严格 UTF-8 和完整 JSON，缺失／损坏引用为 corrupt-session/503。原字节可保留 JSON 空白与转义；解析值仅用于授权及闭包解释。缓存仅限本次读取的值／字节／依赖，不缓存 grants。

`offset` SHALL 为非负安全整数，默认0；`maxBytes` 默认65536、范围1–65536，仅约束 text 原 UTF-8 字节，不约束响应 envelope。起点在 continuation byte 或超出原长度为 invalid-fact-range/400，末端退到完整字符边界，不能容纳一字符为 fact-page-too-small/400；恰在 EOF 可返回空 text/done:true。返回 `{text,nextOffset,done,bytes,sha256}` 中 bytes/sha256 SHALL 为完整原 JSON 地址，与事实 ref 一致且所有分片相同，连续拼接逐字节还原；不将 JSON 字符串再次转义。查询 SHALL 零 Journal 写入、零业务／凭证／模型／工具／恢复调用，不从孤立 artifact 或 receipt 补值。

#### Scenario: 固定原值及当前授权
- **WHEN** 原值超过内联阈值、当前工具已移除、原分支不再 current，或来源在最终复核前撤销
- **THEN** 获准分片仍来自原 scope/call／固定边界和原 JSON 地址；撤权／未知／关闭／主体变化不交付缓冲正文，原业务记录不变

### Requirement: timeline 记录形状与可重建派生索引

> 来源:旧 native-runtime「Node timeline 版本与提交边界」;改写(F9-1/F9-2 与 S3 已实现记录校验、业务提交接线、安全点查询、rewind 与固定消息 History 与显式 continuation)。

`records/timeline.ts` SHALL 定义 `node`/`branch`/`point`/`current` 四类记录的 journal 键、形状与修订 helper(`newNode`、`newBranch`、`withHead`、`freeze`、`newPoint`、`newCurrent`、`pointKind`),全部为纯函数:不持状态、不做 I/O、不 async。`newNode` SHALL 要求 `parent.seq < seq` 并按 parent depth 推 depth(根为 1),越界 `invalid-change`;`withHead` SHALL 拒绝为 frozen 分支移动 head;`newPoint` SHALL 只接受词表内的 kind。`checkedTimeline` SHALL 在重放校验字段集合(未知字段即损坏)、journal key 与记录 id 一致与全部跨记录关系:node 的 parent 存在、seq 递增、depth 连续;branch 的 head/baseHead 存在、`createdSeq` 不早于 baseHead 的提交(与 head 的 seq 无大小关系:分叉提交可晚于所继承 head 的提交)、baseHead 在 head 的祖先链上;point 的 node 存在;有 node/branch/point 却缺 `current` 亦为损坏;`current` SHALL 指向未冻结分支且等于其 head。任何偏离 SHALL 以 `corrupt-session`/503 拒绝,成功时派生 `chain`(根在前的祖先链,断开或有环即损坏)与 `visible`。`visible` 的归属判据 SHALL 是祖先链各 node 的 **seq 集合**而不是连续窗口;`baseSeq`/`untilSeq` 只是粗界,单独使用会把兄弟分支的提交误算进本分支。索引 SHALL 无持久形态,由已提交记录重建,持读入批次的副本;无 timeline 记录的线性 session SHALL 得到空索引并取线性默认(无 branchId、无上界、不过滤任何提交),不虚构 main 分支。safePoints 与 rewind 已由 `session/timeline.ts` 接线；消息与新模型上下文的固定读取由 `session/history.ts` 接线,显式 continuation 已由 `session/continuation.ts` 接线,safe-points 固定游标已由 `session/history.ts` 的同一固定边界与 `session/timeline.ts` 查询接线。

`session/timelineCommit.ts` SHALL 只装饰提交候选，由 `Session.appendBusiness` 在原同步提交边界一次追加：interactive/workflow 的原业务 change、唯一 node、branch.head 与 current 同批保存，确认后才由原调用方 adopt/register/publish。初始化批建立 root；interactive 前缀同批申请 interactive-start，workflow initial checkpoint admission 申请 workflow-start，显式 `WorkflowContext.save` 申请 workflow-checkpoint，主 turn terminal/stop 申请 interactive-turn。point 的资格按完整候选事实判断；queued、open turn、running call、pending attempt、working child、pending inbox 或未配对调用均阻止该 point，workflow 的 accepted 父输入在 save 时允许继续存续。terminal 与下一 queued 输入启动同批时不拆事务，仍有新 running turn 则只推进 node。workflow finish、请求缓存与调查完成等辅助批不因包含 workflow 键而发 point。generation/loop 不调用该装饰器；rewind 保留原冻结、新 branch、current、receipt 的控制批，不新增业务 node。

`session/timeline.rewind` SHALL 保留原 kind/operationId/expectedHead 形状校验与 `check('rewind')` 位置。operationId SHALL 仍由本模块 `requireOperation` 的本地 `OPERATION_ID` 按根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)「分叉的持久原子性与幂等」的身份格式完整匹配,后续字符量词上限为 127,不因 `rewind:` 内部回执键前缀缩短;非法值直接抛 `invalid-request-id`(缺省 400),不进入授权或 Journal。命令从完整 checked timeline 定位 point,选择祖先链包含其 node 的已提交 branch(优先 current 可达路径),通过 `captureHistory({branchId,head:point.nodeId,untilCommit:journal.seq})` 固定目标。interactive SHALL 复用原主 conversation key 的 `readHistory`;workflow SHALL 从该快照经 `checkedRecord` 取得 checkpoint,逐个以原 investigation.conversationKey 调用同一 History 闭包,零调查时检查 session.read。当前 read 与原 prepared 工具资源授权 SHALL 同样用于同参旧 receipt,不得混入截点后或兄弟来源。同步宿主回调返回后 SHALL 重新 checked timeline/查询 operationId,同参内层已提交时返回原 receipt,异参 conflict;新操作 SHALL 再核对完整 expectedHead 与 live openWork 才调用原一次控制 append,不从捕获前 index 写入、不再次切换 receipt 的原分支、不接纳或派发执行。

#### Scenario: 冷重放关系不成立
- **WHEN** 记录中 node 的 parent 缺失、`parent.seq` 不小于自身 seq、depth 不连续,或 point 指向不存在的 node
- **THEN** `checkedTimeline` 以 `corrupt-session` 拒绝,不发布任何派生索引

#### Scenario: 分叉后的归属
- **WHEN** A1..A4(seq 1..4)从 A3 分叉出 B 并产生 B4(seq 6)
- **THEN** `visible` 返回 B 的 node 链，派生的 seq 集合为 `{1,2,3,6}`；rewind 控制批 seq 5 不产生 node，A4 的 seq 4 也不在 B 的链上。连续窗口判据会把 A4 包进来，本实现不使用窗口判据

### Requirement: session History 固定版本与稀疏消息

`session/history.ts` SHALL 满足根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的固定读取与来源授权合同:`captureHistory` 在同步片段内以全日志 `checkedTimeline` 解析 branch/head/until,通过祖先精确 seq 集合调用 `Journal.snapshot({seqs,untilSeq})`,只返回独立版本数据而不授权。`readHistory` SHALL 使用持久 conversation key,从同一快照提取真实 message 键并按原 index 排序;物理完整性仍对照全日志密集消息与配对校验,不把分支稀疏间隙视为损坏。Session/InteractiveSession 的公开消息入口 SHALL 转发到此模块,以 Node `JSON`/`Buffer` base64url 编解码固定游标,不引注册表、缓存、签名或依赖;纯 `surface.messagePage` 保持独立的数字分页签名。

每页与新冻结模型上下文 SHALL 经 History 检查当前 session.read,再从可见消息 callRef 定位同快照原 prepared 调用 `checkTool('read')`;失败/unknown 的 prepared 仍须检查,preparedRef 经既有 artifact 读取。协调证据 SHALL 只展开其实际引用的同快照 conversation;成功 artifact 回执 SHALL 从目标 conversation 的可见调用 `ownedRefs` 解析原来源,找不到为 `artifact-not-found`。委派的 `historyConversations` 端口 SHALL 只收窄历史消费的树与版本,物理 carrier 和调度继续独立。已冻结 payload 不从 current 重建,私有 summary/checkpoint/attempt prompt 不被当作 message。已采用摘要的模型投影 SHALL 由同一准备快照的 `projectMessages` 提供,公开页保持原文;执行采用与固定ask来源见S4独立约束。artifact 执行前归属复核 SHALL 由 `core/tool/batch` 在读取证据字节前以同路径实际调用认领原 producer,再复核读取操作与原 prepared 资源的 read 权限;History 交付检查不能代替这条执行边界。

#### Scenario: 稀疏分支页保持原物理身份
- **WHEN** A4 已提交后从 A3 建 B 并追加 B 输入,调用方在切换或冷开后继续原 messages cursor
- **THEN** `captureHistory` 仍按该 cursor 原 branch/head/until 重建版本,返回路径内原物理 index,不把 A4 或后续 B 混入该页、不因视图间隙报损坏

#### Scenario: 原来源撤权与兄弟来源隔离
- **WHEN** History 固定在 B 的共享前缀,原可见 prepared 工具资源或被排除的兄弟 A4 来源当前已撤权
- **THEN** 原前缀撤权按当前 read 拒绝交付或阻塞执行,兄弟来源不加入问询;对兄弟 artifact 的猜测由工具 owner 在证据读取前拒绝

### Requirement: records 从固定快照派生 answer step 闭合前缀

> 来源:根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)「摘要只处理闭合的历史前缀」;本项边界见 [S4 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。本条只登记记录解释,压缩选区与执行由各自消费者接线。

`records/closure.closedStepEnds(records:ReadonlyMap<string,unknown>,conversationKey:string,messages:readonly ClosureMessage[]):readonly number[]` SHALL 是同步纯函数,不依赖 core、Session 或运行态,不做 I/O、授权或日志写入,不增加 StepRecord、持久索引或闭合计数。调用方 SHALL 提供同一固定路径版本的 records Map 和已校验、按原物理 index 排序的原始消息;records 的迭代序 SHALL 保留物理首插序,不得改用 key 字典序、时间戳或模型投影序列。消息参数只需 index、role、turnId、toolCalls 的 callRef/id 与回执 callRef。

归属 SHALL 在扫描 records 首插序时逐 turn 记住 owner.conversationKey 匹配的最近 answer 请求,遇目标 assistant 的真实物理 message key 才关联:主对话 key 为 `conversation`,消息为 `message:<index>`;调查与 child 从原 conversation 记录的 conversationId 取 `message:<conversationId>:<index>`。summary/ask、其它 conversation 或 turn 不覆盖该关联;无 assistant 的 answer 与请求替换本身不产生 step。replaces SHALL 归原请求族,该族任一有效 attempt 为 pending 则开放,attempt 新旧键身份 SHALL 复用 `records/attempt.uniqueAttemptForms` 的裁决;后 step 或其它请求族 pending 不重开早 step。

assistant 无 answer 归属 SHALL 不视为闭合。工具回执 SHALL 严格匹配原声明的同 turnId 和 callRef;本语言回执只持久这两个身份字段,provider id 留在原 toolCalls.id 并由既有 wire 投影按 callRef 映射,本解释层不得补造 callId 或回退身份。未知 ref、重复回执或错 turn SHALL 为 corrupt-session/503,缺回执则保持开放。返回值 SHALL 只含闭合前缀的物理排他结束位置:无工具为 assistant.index+1,工具批为最后匹配回执.index+1,不跨仍开放的决策或工具批,也不把稀疏 index 重编号。

#### Scenario: running turn 的较早 step 已闭合
- **WHEN** 同 turn 的较早 answer 与全部工具回执在固定快照内,后 answer 或其它 conversation 仍有 pending attempt
- **THEN** 返回较早 step 的物理结束位置,后 step 只有自身请求族和回执满足闭合时才加入;输入 records/messages 不变

#### Scenario: 兄弟事实与冷重放
- **WHEN** Journal.snapshot 排除兄弟 pending 或同 provider id 的兄弟回执,并从真实 Journal 冷重放同一 seq 集合与上界
- **THEN** 两次得到相同闭合结束位置,兄弟 pending 不重开前缀,兄弟回执不闭合目标未配对调用

### Requirement: 压缩纯规则与采用一次

> 来源:[S4 接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。本层拥有选区、候选校验、记录规则与固定版本的采用投影;采样和提交归 execution,快照及当前来源授权归 session History。

`core/context/compaction.ts` SHALL 是纯规则层:每个函数只接收已提交快照(原始物理消息序列、records 提供的物理闭合结束位置与重放记录),返回普通数据,使同一次选区在重启后可重复计算。`inputBudget(contextTokens, maxOutputTokens, headroomTokens)` SHALL 校验三者构成正的输入余量(不成立 `invalid-limits`),`fits` 以严格小于判可派发。`closedRange` SHALL 从 `closedEnds: ReadonlySet<number>` 给出的物理排他结束位置选择合法前缀,不得重新解释 turn 状态或工具配对,并支持从既有 `previous` 记录滚动(同一 `from` 起点、扫描从既有 `to` 之后继续;`checkedPrevious` 要求新记录终点严格晚于前驱,否则 `corrupt-session`)。`summaryReferences` SHALL 从选区内的消息身份(conversation id、`message:<conversationId>:<index>`、requestId、callRef、provider call id)派生可引用集合,SHALL NOT 从全 conversation 调用顺序切片。`newCompaction` 写入闭合区间(`historyId`/`fromMessage`/`toMessage`/`from`/`to`)、摘要 request 与原来源,`adopted` SHALL 只允许为尚无 `replacement` 的记录补入一次字符串 replacement,二次采用 SHALL 以 `invalid-change` 拒绝;`checkedCompactions` SHALL 在重放校验字段集合、journal key 与 source 自洽、区间与消息 id 一致、滚动关系与可选 id 非空且不等于 source,偏离即 `corrupt-session`,并返回按摘要 `source` 索引的重放值。压缩 SHALL NOT 修改前驱消息或删除原消息;`replacementMessages`/`projectMessages`/`sourceMessages` SHALL 按原始物理范围与准备版本 records 生成单个采用块或还原原来源,保存的 prefix/tail 以 `buildInteractiveMessages` 的 wire 字段核对。`summaryInput` 的可选 projected 入参 SHALL 仅将已采用块和新增覆盖原文送入滚动摘要,引用仍取完整原始选区。触发、摘要采样与采用提交归 execution,当前来源授权归 History;中断摘要恢复续做、endpoint 超限重试与 headroom/keepRecent 配置不因此视为已交付。

#### Scenario: 二次采用或改写已采用记录
- **WHEN** 一个已带 `replacement` 的记录被再次 `adopted`,或重放记录的滚动起点不同、终点不前移
- **THEN** 前者以 `invalid-change` 拒绝,后者以 `corrupt-session` 拒绝,原替换关系与已提交记录不变

#### Scenario: 摘要候选被拒
- **WHEN** 候选 `stop` 不是正常收尾、夹带 toolCalls、缺任一固定小节、出现空小节或引用了选区外身份
- **THEN** `checkSummary` 返回带 `reason` 的拒绝判定,调用方据此决定持久 code,不采用该候选也不替换原上下文

### Requirement: 提示词资产随包分发,组装只投影已提交历史

> 来源:旧 native-runtime「原生会话配置与冻结前缀」的前缀部分;改写(skills 目录、configuration 选择器与 HTTP 面已删除,私有前缀与围栏资产的实际形态保留)。

文本资产 SHALL 是数据而不是模块:`core/prompts/foundation/baseline.md`、`core/prompts/foundation/guard.md` 与 `core/prompts/compaction/summary.md` 由 `package.json` 的 `build` 脚本在 `tsc` 之后整目录复制到 `dist/src/core/prompts`,读取方 SHALL 用 `import.meta.dirname` 定位(`core/context/messages.loadFence`/`loadGuard`、`core/context/compaction.summaryInstructions`)并以 `readFileSync(...).trim()` 取值,不假设安装路径或工作目录。generation 的冻结消息 SHALL 是 `[system: 围栏 + 声明指令, user: 正文]`(`buildGenerationMessages`);interactive 主 conversation 的 guard 围栏与声明指令 SHALL 在 session 初始化批次内物理存在且只有一份(`core/conversation/conversation.conversationInit`,索引 `PREFIX_INDEX`),因此 `buildInteractiveMessages` SHALL 只对 History 选定的消息序列做直线投影,不重建也不重复 system 消息;公开 `messages()` 分页 SHALL 不返回该前缀。工具消息 SHALL 在此映射为 wire 形状:assistant 工具批次只带 provider 身份 `id`(callRef 留在持久层),tool 回执的 `callId` 由先前 assistant 消息建立的 callRef→id 映射解析,解析不到时回落 callRef。工具 schema SHALL NOT 在 context 组装,由 `core/tool/registry.modelTools` 产出并经 `core/model/request.buildRequest` 冻结。

#### Scenario: 前缀只有一份物理位置
- **WHEN** 检查 interactive session 的初始化批次与其后任一次模型请求 payload
- **THEN** guard 与指令只作为 `message:0` 存在一次,payload 的第一条 system 消息即该物理前缀的投影,不重复拼接

#### Scenario: 资产缺失
- **WHEN** 构建产物遗漏任一 `core/prompts` 下的资产
- **THEN** 首次组装 generation/调查/摘要请求时读取即抛错并暴露缺失路径,不以空围栏或空指令继续

### Requirement: 错误映射与细节边界

> 来源:旧 native-runtime「结构化服务错误传播」;改写(新树没有集中的 code→status 注册表,status 由构造点显式给出;删除 HTTP 错误体、SSE 终态与 `findInput` 投影)。

`errors/serviceError.ServiceError(code, status = 400, details?)` SHALL 是公开失败形状:`message` 恒等于 code,`status` 是 HTTP 中立的提示值,由抛出点显式给出——`internal-error` 500、`forbidden`/`conversation-forbidden` 403、`unknown-channel` 404、`record-too-large` 413、冲突类(`volume-already-open`、`input-limit`、`nothing-to-cancel`、`delegation-key-conflict`、`delegation-capacity`、`wait-deadlock`)409、存储与授权不确定类(`storage-failed`、`corrupt-session`、`session-closed`、`server-closed`、`invalid-credential`、`artifact-not-found`、`authorization-unavailable`、`usage-overflow`)503,装配与声明类沿用缺省 400;当前实现没有 code→status 的集中注册表,新增 code 的抛出点 SHALL 自行给出该提示值。`details` 是可选的非空 JSON 对象。既有构造保持原样:`volume-already-open` 的单键 `constraint: 'storage-owner'`,以及 `wait-deadlock` 的 `constraint`/两个 conversationId。SDK 能当场决定的工具失败另写约束词,且只使用这些字段:参数校验 `arguments` 加从 `$` 起的 `field` 与 schema 形状 `expected`;`read_artifact` 来源读取被拒的 `material-read` 加 `sourceTool`/`sourceCallRef`/`conversationId`;ask/send 交付读取被拒的 `conversation-forbidden` 使用同一 `material-read`,但只有 `conversationId`;工具名不在冻结工具面的 `conversation-tools` 加 `tool`/`callRef`/`conversationId`;未声明目标 `target`;代数 `generation` 与容量 `capacity` 加 `limit`/`actual`/`conversationId`。空对象不写。授权不明、普通 execute 拒绝、超限参数、通用宿主异常和取消收束不发明 details。授权三态 SHALL 固定映射:`true` 放行、`false` → `forbidden`/403、其他值 → `authorization-unavailable`/503(`session/session.authorityDecision`/`requireAuthority`);`execute` 的授权不明 SHALL 只把该 call 收束为 `not-executed` 并把 turn/输入落 `blocked`,不判失败。模型协议失败 SHALL 使用 `errors/modelError.ModelError` 的 `code`/`retryable`/`retryAfterMs` 分类,不与服务错误码混用;由模型失败落输入终态时 SHALL 以同一 code 持久化。工具失败的 call `error` SHALL 为 `{code, message, details?}`:`failCall` 取 `ServiceError.code`,参数失败在未执行路径保持 `invalid-arguments` 与原诊断句,其余宿主异常统一 `tool-error` 并携带该异常 message 的有界文本。有非空 details 时回执文本是 `boundedText(JSON.stringify({error:{code,message,details}}))`;没有 details 时仍是 `errorContent` 的 `code: message`。`message` 不折入 details,details 也不改写 message。公开工具事实复制同一对象;记录里的 details 不是对象时事实读取为 `corrupt-session`,空对象则省略。回执与投影 SHALL NOT 内联工具参数、证据、材料正文或凭证(值只经 `argumentsRef`/`preparedRef`/`evidence` 引用可读),provider 错误正文 SHALL NOT 被持久化或交付、只用于分类。`forbidden` 与 `conversation-forbidden` SHALL NOT 透露目标或 session 是否存在,也不透露受限材料正文。属于整份输入或存储自身的失败(`core/tool/batch.PASSTHROUGH`:`deadline`、`authorization-unavailable`、`corrupt-session`、`storage-failed`、`session-closed`、`invalid-change`、`invalid-json`、`record-too-large`、`cancelled`)SHALL 越过逐调用回执边界,不折叠成一条工具失败。

#### Scenario: 未带 status 的构造
- **WHEN** 抛出只给 code 的 `new ServiceError('invalid-arguments')`
- **THEN** `status` 取缺省 400,`details` 缺席(而不是空对象),不写任何记录

#### Scenario: 工具授权拒绝
- **WHEN** 用户工具派发的授权返回 `false`,或委派系统工具抛出带 `details` 的 `ServiceError`
- **THEN** 前者回执 `forbidden` 且零外部调用、不带 details;后者回执文本与 call 记录保留同一 `details`,两者都不含工具参数或结果原值

#### Scenario: 工具错误详情随原调用保存
- **WHEN** 参数、来源读取、冻结工具面或委派目标/代数/容量失败被 SDK 当场决定
- **THEN** 原 call 的 `error.details`、有 details 时的 JSON 回执和工具事实携带同一非空对象;无 details 的失败保持 `code: message`;空对象不出现,非对象 details 使事实读取为 `corrupt-session`

#### Scenario: 普通调用返回相同正文时仍可区分成功与失败

- **WHEN** 一次工具调用成功返回文本，另一项抛出无 `details` 的错误且两条回执的正文相同
- **THEN** 新冻结请求从原始回执的 `isError` 取得失败事实，在模型系统提示中列出该项的声明批号和回执位置（均从 1 开始）。两条工具消息均保留原有正文、顺序与 provider ID。重发旧冻结请求沿用其原有格式。

### Requirement: 持久时间戳为 ISO-8601 UTC,按解析比较

> 来源:新增(A2;三语言同文,仅精度与时区后缀由本语言自定义)。

SDK SHALL 以 ISO-8601 UTC 文本保存全部持久时间戳(记录 `createdAt`/`startedAt`/`finishedAt`/`deadlineAt`/`scheduledAt`/`nextAt` 等),时区为 UTC。小数位精度与时区后缀的具体拼写 SHALL 由本语言实现决定,不属于共同契约。跨语言或跨进程比较时间戳 SHALL 先按 ISO-8601 解析为瞬时再比较,不得依赖字符串字典序、固定宽度或后缀拼写。

本语言实现:TypeScript 使用 `new Date().toISOString()`,毫秒位恒为三位小数、不足位补零,后缀固定为 `Z`;缺省生成点是 `util/time.ts` 的 `now`(经可注入 `Clock`,`useClock` 安装的测试时钟 SHALL 返回同形 ISO-8601 UTC 文本)与 `isoAt(ms)`;期限与时点判定经 `epochMs`(`Date.parse`,不可解析即 `invalid-json`)/`millisecondsUntil`/`expired`,绝对期限由 `deadlineAfter` 给出,唤醒经 `callLater`;`records/loop.ts` 的固定时点算术(`point`/`passedPoint`/`nextAfter`/`later`)以 `epochMs`/`isoAt` 换算,不比较原始字符串。

#### Scenario: 同一时点的不同拼写
- **WHEN** 比较 `2026-11-03T12:00:00+00:00`、`2026-11-03T12:00:00.000000+00:00` 与 `2026-11-03T12:00:00Z` 三种持久时间戳
- **THEN** 三者解析为同一瞬时并判等;实现不得以字典序比较,因为字典序会把同一瞬时判出先后

#### Scenario: 跨重启的期限判定
- **WHEN** 持久期限由本进程写入、由重启后的进程读取,或同一 session 内混用带小数与不带小数的时刻
- **THEN** `millisecondsUntil`/`expired` 按解析瞬时判定,过期输入按 `deadline` 收尾,不因写法差异误判

### Requirement: 阻塞摘要沿执行端口原子采用并固定 ask 来源

来源:[共同闭合 step 合同](../../../../openspec/specs/tool-conversations/spec.md)与[S4 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。`core/execution/compaction.ts` SHALL 经结构型 `CompactionPort`/`ContextHistory` 消费同一固定版本,不得导入 session 类型。预算内 SHALL 同步返回原请求,仅摘要路径异步等待,避免改变 loop 首次派发的既有时序。interactive 主轮、workflow 调查与 loop 调查 SHALL 在 answer pending 前按闭合 step 压缩,其它执行类不新增压缩。

摘要 SHALL 沿原模型/owner/期限,不带工具,失败最多两个编号为1/2的真实 attempt,无效结构不修复。start 的源标记/范围/summary 请求与阻塞采用的 compaction/replacement SHALL 各同批持久。空闲手动采用 SHALL 同批保存 `adoptedOp` 与操作回执，无 replacement，沿创建链投影且不移动 head。候选返回后 SHALL 先尊重停止/close与原期限,再复查固定原文的当前 read 和 execute 权;回调返回后最终提交仍核原输入及 current branch。真实 Journal 拒写 SHALL 不发布有效采用。ask SHALL 通过 `readContext(key, throughIndex)` 消费闭合前缀的采用投影并写私有 `historyUntilCommit`,读取其来源 SHALL 按原祖先 seq 与该上界重建 records,经 `sourceMessages` 还原原消息并在该版本递归授权。

#### Scenario: 来源或执行权在摘要等待期变化
- **WHEN** 合法摘要返回时原来源 read 或 execute 权已拒绝或无法确认,或原输入已停止/关闭
- **THEN** 不采用也不派发后续 answer,已结算摘要 attempt 仍按原记录语义保存;停止/关闭优先且不新增恢复工作

#### Scenario: 后续滚动采用不扩大旧 ask 来源
- **WHEN** ask 已冻结后目标新增来源并采用更大范围摘要,随后实时或冷开读取旧 ask
- **THEN** 来源仅按原准备版本解释,原来源撤权仍拒绝,仅后来来源撤权不影响旧 ask,公开历史与旧冻结请求保持原文

### Requirement: 打包与依赖边界

> 来源:新增(重写后零运行时依赖、单入口 exports、文本资产随构建复制)。

`typescript/package.json` SHALL 声明 `"type": "module"`、`engines.node >= 24`(`node:sqlite` 与 `DatabaseSync` 的可用下限)、`exports` 只含 `.` 入口,并 SHALL NOT 声明 `dependencies` 或 `optionalDependencies`;第三方运行时包只允许两类例外:`@modelcontextprotocol/sdk` 作为可选 `peerDependencies`(配 `peerDependenciesMeta.optional`,并在 `devDependencies` 固定测试版本),以及仅用于测试的 `devDependencies`(`typescript`、`@types/node`)。`tsconfig.json` SHALL 以 `module`/`moduleResolution` = `NodeNext`、`target` = `ES2024`、`strict`、`declaration` 编译 `src` 与 `test` 到 `dist`,import 说明符 SHALL 带 `.js` 扩展名以匹配 NodeNext ESM 解析。`npm run build` SHALL 在 `tsc` 之后把 `src/core/prompts` 整目录复制到 `dist/src/core/prompts`,`npm test` SHALL 先构建再以 `node --test dist/test/*.test.js` 运行。包 SHALL 是纯 TypeScript 实现,不含编译扩展、数据库引擎或跨语言子进程包装。

#### Scenario: 干净环境安装与导入
- **WHEN** 使用方在干净目录安装本包产物并 import 根入口
- **THEN** 十个公开名字可用,Node 24+ 上无需额外安装第三方运行时依赖(MCP 工具源只在其显式 `connect()` 时才需要可选 peer 依赖);缺失 prompts 资产时按上一条款暴露读取失败

#### Scenario: 更旧 Node 上的行为
- **WHEN** 运行时低于 `engines` 下界
- **THEN** 导入包入口即因 `node:sqlite` 不是已知内置模块而失败(`ERR_UNKNOWN_BUILTIN_MODULE`,实测 Node 22),该组合不在支持范围内,SDK 不提供降级锁实现

### Requirement: MCP 工具源的模块落点

`src/definitions/mcpTool.ts` SHALL 承载 `defineMcpTools`(同步惰性声明)、`McpToolSource.connect()`(显式异步连接,幂等)与 0.1.0 参数 schema 子集校验和 face 转换;`src/core/tool/mcp.ts` SHALL 独占对可选 peer 依赖 `@modelcontextprotocol/sdk` 的动态 `import()` 与连接生命周期(握手、分页 `listTools`、关闭),包入口与其它模块 SHALL NOT 静态导入该 SDK;`src/server/agentServer.ts` SHALL 在同步装配中以已连接源的工具名构建注册面,并提供 `refreshMcpTools` 的整体替换语义,失败沿用旧面;interactive turn SHALL 在轮首捕获工具面,使已冻结请求不随刷新改参。未安装可选依赖时本地工具路径与装配 SHALL 不受影响;缺失依赖的显式错误 SHALL 携带安装提示。

#### Scenario: 未安装可选依赖
- **WHEN** 使用方未安装 `@modelcontextprotocol/sdk`,只登记本地工具并装配服务
- **THEN** 装配与本地工具调用照常;调用 `connect()` 或声明 MCP 源时以 `unsupported-capability` 加安装提示失败,不产生部分注册面
