# F11：原请求响应与正文表示

本设计承接 [F11 surface](design-f11-surface.md) 和 [session-service](../../../specs/session-service/spec.md) 的基础读取、完整响应和合法大正文合同。三语言 request/attempt codec、模型有序 blocks 与 Session 原批采用已完成父代定向验收；Python／TS 采用链独立复核通过，Rust 的 finishedAt／close 缺口已窄修并经父代27项与独立12项验收；generation 采用后的终态关闭门另由父代40项与独立28项验收。Python／TS 完整响应投影与公开受控 reader 已完成父代及独立验收。Python 显式 assistant／冻结历史引用链已通过父代及独立审查，普通回答、主 turn 引用 codec 与摘要单份材料已通过父代197项／348子例及独立89项／89子例集成。TS assistant 消息 codec 已通过父代 build＋275项和独立 build＋268项／一个探针；TS／Rust 摘要材料分别完成父代139项与98项验收，独立复核仍按各链安排。Rust 完整响应纯投影、各实际请求来源写侧与公开 reader 已通过父代定向验收，reader 相关响应／facts／value 共46项，预算旧冷损坏夹具另项同步。TS 摘要／历史身份／冻结引用链已完成父代最终 build＋398 项与独立 build＋91 项验收，Rust 原消息 codec 另通过父代52项；实际生产引用与其余材料接线继续按独立行为推进，交付状态以[当前 tasks](tasks.md)为准。

## 响应归属与采用

完整响应属于冻结 request。逻辑 Request.result 为 `{text,blocks,stop}`；blocks 是原有序 text/reasoning 内容，text 等于所有 text block 的顺序拼接。缺省 blocks 的自定义协议结果按原 text 构造一个 text block，空 text 对应空 blocks；显式 blocks 必须符合共同内容合同，不能从多个 attempt 的片段拼接。工具声明及原参数仍沿现有 call 事实链保存，本字段不复制工具参数。

Session 将完整协议结果与 succeeded attempt 在同一个原提交批采用：原 `record_attempt` 与 direct `commit_sample` 两个入口先守原 input/attempt 与 invocation 资格，构造原 request 的 result 修订及带 responseRef 的成功 attempt，再沿原一次 append。直接缓存仍在这一批，不迁移其稳定 key 所有者；其显式引用与精确 checkpoint 归属按下文独立增量接线。只取原 attempt 的 text/blocks/stop，不复制 usage 或工具参数，不根据其他 request 或相等正文补 result。

正文文件失败而 Journal 尚可用时，以原成功候选已捕获的 number/startedAt/finishedAt 和观测计量构造 failed/storage-failed，在原 pending attempt 上保存；不写 result、不保存 direct 缓存、不重采样，再让原执行失败路径关闭输入或 child。失败记账不再次调用宿主时钟，以免在已作最终资格检查后引入重入点。Journal 自身已 faulted 或失败记账也拒绝时仍传播原存储错误，不能发布成功或清掉待结算观测。该失败处理是原结果采用的一部分，不另建重试器或响应状态。“一次”限定采用 helper 主动构造的失败记账；原 dispatch 的错误传播 wrapper 可继续调用原失败入口。正文失败且小批已落盘时，原 terminal 拒绝后续覆盖；Journal 已 faulted 时，后续入口仍须零物理写入、零 seq 推进、零发布与零观测封存，不为省略一次故障入口拒绝新增 ref/number 暂存标记。

业务 readOutput、length 或工具完成条件的后续拒绝不撤销已经采用的协议结果；停止、关闭、原 invocation 或原 attempt 已失效时则不能补采用迟到响应。F11 原观测收束在取消驱动及时退出或等待超界后均结算该 canonical input 遗留的 pending attempt：按 stop-unknown 保存原 number/startedAt 与已观测计量，随后才提升队列，不凭任务及时退出认定模型协议成功。这个停止时序来自已接线的观测所有者，响应采用沿用它；pending-only 的历史测试预期需要同步。直接 request 的稳定缓存仍与原 succeeded attempt 同批，不能另开响应批。usage/finalFields 仍由 attempt 所有，不在 Request.result 建第二份计量事实。

逻辑 attempt 可携 `responseRef` 指向自己的 request；原消息、纯文本终态、直接 request 缓存以及后续冻结 history 中的 assistant 消息也可携此引用。引用必须由调用方沿实际采样结果传递，不能按文本相等猜来源。生成式 readOutput 改变过的业务输出、end 的结构化候选、saved 和业务 state 不能因为恰好等于模型文本就被引用替换。

## Journal 编码边界

Journal 继续接收和返回完整逻辑值，Session 与 records/surface 不认识物理正文描述符。storage 中的响应 codec 只负责已有 responseRef 的编码与重放；不持有 Session，不授权，不调用模型，也不作业务成功裁决。

物理编码只在原 Request.result 保存一份 canonical blocks，text 从 blocks 派生。小正文可内联 blocks；超过现有 8192 字节附件内联界限时，blocks 序列化为 UTF-8 JSON 内容寻址附件，物理 request 保存 `resultBody:{artifactRef,bytes}`，result 保留 stop 等非正文信息。摘要和长度校验针对实际存储字节；附件文件与工具附件同处 `<sessionId>.artifacts/`，响应附件不是工具调用拥有的可读引用。存储代码复用标准库与既有附件布局，不从 storage 反向导入 core/tool。

encode 不修改调用方 changes、已提交 records 或镜像。完整批次成功后，Journal records、单记录版本与 snapshot 都保存完整逻辑值；冷重放先从原提交上下文还原逻辑值，再发布该批。查询 snapshot/versions 不为正文再次读附件。TS 的私有 batch 字符串索引因此保留逻辑编码，磁盘行保留物理编码；不另建正文缓存或事件账本。基础打开对已提交正文的完整性检查属于持久状态恢复；之后的 metadata context/usage 查询仍不解引用正文或工具附件。

带引用的物理值省略可以精确复原的字段：succeeded attempt 的 text/blocks、assistant message 的 content/blocks、纯文本 input/turn 的 output、workflow.requests 中直接请求缓存的 text，以及冻结 request.messages 中明确携 responseRef 的 assistant content/blocks。保留 stop、工具配对字段和其他元数据。只处理这些明确字段，不递归压缩任意业务 JSON；没有 responseRef 的旧逻辑值按原 Journal 规则保存。

codec 在写入和重放两侧核对引用及原 owner：attempt 的引用必须等于其键所属 request；message 的物理 conversationId、turnId 必须对应原 request 的 conversationKey/turn/input；input/turn 终态只引用自己的原 input/turn；workflow 直接缓存须属于该 checkpoint 的原 input 或显式 continuation 已继承的条目；后续冻结消息沿该消息的原身份核对，不能要求旧消息属于新请求的新 turn。完整上下文包括此前已提交 records 与本批 request/conversation/turn 记录，依赖不能靠 changes 的偶然排列。文字相同但原归属不同必须拒绝，引用缺失、正文与引用不符、长度/摘要/UTF-8/JSON/blocks 损坏均报 corrupt-session。

正文附件先持久，原 Journal 批才是发布边界。附件写失败返回 storage-failed，Journal 尚未追加时不置为不明写入；执行所有者随后沿原 attempt/输入失败路径收尾，不能网络重试。附件成功但批次超限、拒写或中断时允许留下孤立附件，它不构成成功、不被恢复扫描收养。Journal 的整行 1MiB、顺序 seq、故障后禁止追加、完整尾行采用及半尾行修复保持。不得提高上限或删减合法正文解决重复表示。

## 公开读取与原材料

公开入口为 Python `Session.response(request_ref)`、TS `Session.response(requestRef)`、Rust `Session::response(&str)`。返回固定快照内 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`。先基础 metadata read 和固定 committed owner/生命周期，再定位原 request；没有已采用完整 result 返回 response-not-found/404，不用 delta 或另一 request 代替。含正文的交付还须原模型与实际材料来源当前 read，交付前重查；模型授权通过现有 Access 的可选 `model` 字符串传原 request.model 完整目录 key，同时 sources 为空且无 tool，不解析当前 provider/model 目录。随后 MaterialRead 逐原 producer 问询 sources/tool，不能沿当前可执行工具注册表猜历史权限。TypeScript 只为该现有 read 资源表达扩展 Access 可选字段；Python/Rust 沿现有 JSON access，不增加新的授权动作或并行策略。

conversation answer 在冻结时保存私有 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`，取自它实际读取的 HistorySnapshot；branchId/head 在无分支的 loop 中为 null，untilCommit 是该次捕获物理上界，conversationId 是同一快照中原生命周期身份。不能从请求追加时的 current/head 或最新镜像补这些字段。原 source 的标记修订保留此值，replacement 沿用同一完整来源；summary 从原 answer 复制同一边界，并附 `range:{from,to}`，值为此次实际摘要选区的原半开物理消息索引。这个字段不进入 model wire，也不改变预算估值；它只冻结以后读取该模型正文所需的来源依据。

History 所有者先向执行者交付这份坐标，执行者再随请求首批保存。Python 的 ContextHistory 已携原 Snapshot；TypeScript 的 ContextHistory 增加只含上述五字段的 `historySource`，Rust 的 ContextHistory 增加内部 JSON 值 `history_source`。二者均从实际捕获的 Snapshot 与 target key/CID 复制，在原历史授权回调之前取得，不从 callback 后的 Session 镜像或 current 拼装；原 records/messages/compaction/recheck 或 authorize 语义不变。这个内部交接不进入 wire、不写 Journal，不在这一小步里实施请求生产者。ask 的 through-index 只限制实际原 messages，坐标仍指向它所采用的同一次 Snapshot 上界。

之后正文或活动预览读取以该边界和原冻结 payload 确定 producer 闭包，复用已接受的 MaterialRead。ask 也在原 request 首批保存同形 `historySource`，但来源为目标 conversation 的实际 HistorySnapshot，request.owner 继续属于发送方，不改费用和业务归属。它继续保留现有 `historyUntilCommit`，两者的上界必须相同，现有 ask 回执材料消费者仍沿旧上界解释；新正文读取以明确保存的目标 key/CID 与固定 branch/head 还原来源。该字段只表示实际读取的历史，不新增第二个授权结论。ask 冻结消息末尾两条问答指令不参与历史 producer 选择，原压缩来源仍由 `source_messages` 还原。

这个补充有直接消费者：ask 的预览产生时，协调工具自己的 call/evidence 还未提交，不能等未来回执或扫描相等正文反推目标。初版 answer 来源冻结不修改 ask；后续单独由 conversation_message 所有者补齐这一写侧，再接正文读取。generation/直接 request 只含宿主提供材料时不臆造工具 lineage。这个写侧边界必须先于 response/preview reader 接线，不能用后来 request 的出生 seq 或最新 conversation 历史替代实际采用窗口。

### 固定材料选择与交付顺序

response 的非法空值或非字符串引用沿既有 response-not-found/404 形状处理，先于生命周期且零授权问询；合法非空引用先固定全物理 records、commitSeq 与已提交 owner，再作基础 read，随后才按 ref 产生存在或完整性结论。纯 surface 投影复用已接受的 request/input/turn/conversation/summary 归属核对，仅从选中 request.result 复制 `{text,stop,blocks}`，不读取 attempt 或从预览补内容；缺 request、result absent/null 均为 response-not-found/404，已知 result 损坏为 corrupt-session/503。实际预算值不属于 response 校验，预算损坏不能借正文读取修复，也不必连带阻断已知完整响应。

Session 用同一固定物理快照解析 historySource 的分支/head，再以保存的 untilCommit 恢复该 head 祖先 seq 集合中的原版本；loop 的两个 null 表示线性原上界，不能落入调用时 current。源上界不得晚于该 request 的第一次提交，head 必须在保存分支链上，原 conversationKey/CID 必须与恢复版本一致。物理完整性沿已捕获消息命名空间检查，恢复后 latest 根换 CID 不得重绑旧来源。字段缺失而其执行类需要 conversation 来源时，以 authorization-unavailable/503 拒绝推测；字段形状、分支、身份或冻结 payload 与来源矛盾为 corrupt-session/503。generation 和无 conversation 的直接 request 不构造 producer。

各 purpose 的材料由原 payload 决定：

- 普通 answer 用 `source_messages(sourceRecords, originalMessages, request.messages, originalCID)` 还原原投影实际包含的消息，再沿这些消息的原 callRef 展开 producer。
- replacement 沿明确 `replaces` 回到同 owner、同 model、同 historySource 的原 answer，使用该 answer 的准备窗口还原完整原材料闭包。新 replacement 的摘要块在旧来源上界之后才提交，不能直接用旧快照的 `project_messages` 比对新块。沿已有 compaction 事实核对 source/summary/replacement 关联，不把 replacement 误当新材料授权边界，也不聚合当前 conversation 的后来消息。
- summary 只选择 historySource.range 的原半开物理索引；range 必须与原 `compaction:<summaryFor>` 的 source/summary/historyId/from/to 相符。滚动摘要块继续展开到该范围的原消息，不能用当前摘要采用状态扩大窗口。
- ask 使用原 historySource 的目标历史，去掉冻结 payload 末尾 ASK_INSTRUCTION 和 question 两条后，沿 `source_messages` 恢复实际闭合前缀。核对 historyUntilCommit 相等及保存时目标与发送方同树，owner 始终保持发送方；不等待自身工具的未来 call/evidence。

选定 producer 后复用 MaterialRead 的原 toolSources、prepared/evidence、ask/observe/read_artifact 闭包和附件授权先于物化规则；不调用现有 History.prepare/context，因为它们服务执行准备并会读取当前镜像或当前工具装配。交付依次核对原完整 model key 的当前 read 与固定 producer 材料，再复核基础 read、原 model 和材料；每次宿主问询前后均核生命周期及固定 owner，最后再核一次生命周期/主体。缓存只保留本次交付的纯数据和原附件字节，不缓存授权结论。当前 read 拒绝为403，未知为503，冷开、读取和重入均不触发执行、时钟、业务投影、Journal 追加或恢复。

### assistant 消息引用的下一增量

存储层下一项只处理带显式 responseRef 的物理 assistant 消息。逻辑消息必须同时携原 content、完整 blocks、原 turnId 和工具配对字段，content/blocks 与所指 request.result 逐值相同；物理值仅省略 content/blocks，工具声明与参数仍沿原工具事实表示。普通 user/tool/system 消息不能带该引用。没有 responseRef 的旧消息沿原样编码，不自动合成 blocks 或猜正文来源。

消息须引用 purpose=answer 且实际属于同一 conversation 生命周期的请求。Python/Rust 从消息键的 CID 与物理 index 核对；TypeScript 的主消息键没有 CID，按其主 conversation 编码约定解释，scoped 键保留 CID。共同身份依据是原 request.historySource 的 conversationKey/CID 与 request.owner.conversationKey 相等、消息 turnId 与原 owner.turnId 相等；消息携 requestId 时还须等于原 owner.submissionId。source 中保存的是请求准备时的生命周期，不能改用后来同 key conversation 的当前 CID。generation/direct/ask/summary 结果不能伪装为 conversation 的 answer 消息，即使文字恰好相同。完整 candidate 包括先前 records 和本批全部 changes，先还原 canonical requests 再还原消息，changes 排列不决定引用是否可用。

这一 codec 行为先用真实 Journal 追加、反序同批、固定版本及冷重放验收。生产者随后沿实际 run_round/dispatch 的结果传递 responseRef 和 blocks：工具声明保留原正文，普通回答和调查/child 的纠正前文本保留同一正文；runtime 生成的反馈不带引用。后续冻结 payload 的 assistant 引用及纯文本 terminal/cache 编码分别接线。本段不表示这些生产路径已经交付。

生产者的前置交接归共享模型 round 所有：在原 `record_attempt` 返回已采用之后，将本地最终派发的 requestRef 作为内部 `responseRef` 随结果交给 handle；压缩时必须是 replacement 的 ref。保留结果的 text、blocks、stop、toolCalls，不修改协议对象，不把此字段加入模型事件或 wire。原未绑定 invocation 的迟到结果配对路径若仍需调用 handle，结果不带 responseRef，不能借已存在的 terminal 或相等正文替它认领 canonical。这个交接本身不写消息、终态或缓存；这些生产者在自己的提交边界另行消费引用，原停止、关闭、期限和 invocation 资格保持。

工具声明生产者消费上述内部结果，构造的 assistant 消息带原 text、完整 blocks 与 responseRef，工具调用配对字段沿原 callRef/id/arguments 保存。声明批仍在派发之前一次落盘，parallel 的 undispatched 占位和所有工具额度／失败配对语义保持。没有引用的旧消息或原迟到配对路径不凭字符串反查来源。普通主回答与调查／child 纠正前文本由各自消息生产者接入，同样不把运行时 FEEDBACK 用户消息认领为模型响应。

## 冻结 payload 中的 assistant 引用

冻结 request.messages 的正文去重只处理明确携 responseRef 的 assistant 项，仍保留完整逻辑 content、blocks、工具调用和原消息身份。原消息属于较早的 turn；新请求只能声明自己实际读取的 historySource，不能把原消息 turnId 改成新 owner.turnId。Python 的现有 context 组装已复制原消息的 index/turnId；TS/Rust 的组装当前会裁掉部分私有字段，须由其 context 所有者另行保留引用所需身份，再接对应 codec，不借文字相等补齐。

为保留这些原身份，TS／Rust 的 context 消息组装在显式带 responseRef 的 assistant 项上复制完整原逻辑消息，保留 index、turnId、可选 requestId、createdAt、工具配对与其余 metadata；不把旧 turn 重新归到新请求。没有引用的 assistant 仍沿原字段投影，但显式 blocks 必须随正文保留；其余角色沿现有配对投影。返回值独立，不修改原消息、History 或已冻结请求。完整来源与 canonical 一致性继续由 Session／codec 验证，context 不做新的归属查询。

这些字段属于冻结逻辑 payload。Chat Completions adapter 继续按现有白名单形成实际 wire，只将普通 content、原工具 id／参数和 blocks 中实际 reasoning 交给端点；index、turnId、responseRef、createdAt 及内部 callRef 不进入端点 wire。唯一 estimator 仍消费同一实际 wire 投影，身份字段本身不产生额外模型预算。context 这一项先以纯映射和真实请求冻结验证，再由独立 storage 任务处理嵌套引用，不能将字段保留当作嵌套去重或消息生产者完成。

存储校验两层身份：所指原 request 须满足前述 answer 消息引用合同；新请求的 historySource.conversationKey/CID 须等于该原消息的真实 conversation key/CID。以原 CID 与消息 index 定位 candidate 中的原 assistant 消息，核对原 turnId、可选 requestId、responseRef、工具配对字段及其余消息 metadata；嵌套项的 content/blocks 与原 canonical result 精确一致。新请求可跨 turn 复用同一 conversation 历史，ask 使用目标来源；generation/direct、summary 的非历史消息不能因此凭空获得引用。没有 responseRef 的旧 assistant 项保持原表示，不递归处理任意业务内容、摘要输入字符串或其他字段。

物理 request.messages 中的带引用项只省略 content/blocks，保留 ref、原身份与其他字段；正文仍只在原 request.result 中内联或外置。冷重放先还原 canonical requests 与原 assistant 消息，再还原嵌套消息，完整批次 candidate 与变化排列无关。逻辑 snapshot/versions、实际下一次 wire 及估值取得完整原 blocks，不新增读取时附件 IO 或持久索引。写入前完整校验仍先于附件写入；非法身份、正文不符或带引用的物理项残留 content/blocks 为 corrupt-session，不修补完整损坏尾批。

这一项先以真实 Journal 的同批反序、跨批、旧版本、冷重放和损坏拒绝验收；随后实际公开执行链验证大工具声明或较早回答进入下一冻结 request 后仍低于物理行上限，下一 wire 保原正文和 reasoning。原端点 wire／预算上限保持，不把正文去重当作扩大模型上下文。

## 主对话纯文本终态的显式引用

主 conversation 的普通文本回答由原 round 交付已采用的 responseRef 和 blocks；经过原 child／steer／停止完成门后，Session 在原 turn 终态批同时保存 assistant 消息和同一引用。逻辑 assistant 仍有完整 content／blocks；逻辑 completed turn 的 output 仍为原 text，增加私有 responseRef。这两个生产位置只在最终 turn 仍为 completed 时消费本次引用；完成门推迟、关闭或原停止决定先行时，继续原收尾路径，不为取消或失败的 turn 追加该引用。工具 end 的结构化候选、generation 的 readOutput 结果与宿主 finish 输出不因此获得引用，即使值恰好相等。引用缺省的旧路径保持原表示。

turn引用的codec仅处理显式responseRef：键与turnId一致，status为completed，原purpose=answer request的owner.turnId、owner.submissionId分别等于该turn的turnId、requestId，owner.conversationKey与historySource.conversationKey均为本语言主conversation键。Rust主CID由初始化生成，是不透明的非空字符串；核对原historySource保存的CID形状，不要求字面值`main`，也不读取最新镜像重绑生命周期。所指 result 的 stop 必须为 stop，逻辑 output 必须是与其 text 相等的字符串；assistant 消息继续独立遵守上文的原 CID／index／turn 身份校验。物理 turn 仅省略 output，不裁时间或其他字段；冷重放从 canonical result 恢复完整 output。所有引用和正文核对先于正文附件 I/O，完整尾行坏引用仍拒绝打开；不因该引用改变 turn 完成、队列提升或读取授权。

这一项的实际接线及验收单独派发；本段只明确 terminal codec 与主回答生产者的交接。直接 request 缓存按下文的 checkpoint／显式 continuation 成员合同另项接线，不能只凭 text 相同或最新 singleton 认领来源。

## 直接 request 缓存的引用与检查点归属

直接 request 的公开返回仍为原 text。原 `commit_sample`／`commitSample` 采用批在写 request.result 和 succeeded attempt 的同时，将 `workflow.requests[key]` 保存为完整逻辑 `{status:'completed',text,responseRef}`；ref 来自这一次直接采样的实际 frozen request，不由协议、已有终态或相等正文推断。length、非正常 stop 或工具条件拒绝时仍只保留已采用协议结果，不建立稳定缓存；原停止、关闭、invocation 失效及正文存储失败同样不能留下该缓存。缓存命中、save、候选、finish、continuation 与冷开不重新计算 progress。

checkpoint 只在包含新显式缓存引用时需要私有 `inputRef`，它表示**当前拥有此 checkpoint 的 input**，不表示条目最初由哪个祖先采样。第一次新缓存提交从执行 Context 已捕获的 canonical requestId 保存它；已有值须与当前 input 一致，不从最新 singleton、最新 loop 轮或文本反查。初始空 checkpoint 与没有引用的旧缓存无需回填。continuation 原接纳者仍从明确 head 克隆完整 checkpoint；若其中带 inputRef，先核它等于该 head 实际选中的 source input，再将它改为新 continuation 的 requestId。只改这个归属字段及原有 scope，不改继承条目的 ref、text 或其他 metadata。后续缓存修订、save 与其他 spread 保留 inputRef；每一新 loop 轮仍从空 maps 开始。它是内部逻辑记录 metadata，不是公共 InputView 或业务 progress details，也不另建缓存账本；既有普通 checkpoint 副本保留此字段，不为新增 metadata 扩展 progress 求值时点。

带 responseRef 的缓存项仅能引用 purpose=answer、原 owner 只有业务 input 归属而无 turnId/conversationKey 的直接请求；workflow 使用现有 origin=investigation，loop 使用 origin=loop-round，不新增采样 origin。引用的 request 键与可选 requestRef 一致，result 为合法完整有序正文且 stop=stop，逻辑 cached.text 必须精确等于 result.text。checkpoint.inputRef 与 `input:<inputRef>.requestId` 一致；loop 还须核该 input 的 round 与 checkpoint.round 一致。没有 responseRef 的旧条目保持原表示，不根据相同 text 补 ref。state、saved、调查 candidate、宿主 finish 输出以及其他业务 JSON 均不参与该编码。

当原 request.owner.submissionId 等于 checkpoint.inputRef 时，缓存属于本 input。否则只能沿**这个 input 保存的显式 continuation**核验继承：continuation 的 head 必须等于其新分支的 baseHead，使用同一已提交 candidate 的纯 timeline 解释器求该 head 的祖先 seq 集合，并从 Journal 已有不可变逻辑批次还原该 head 的 checkpoint。该 source checkpoint 的 inputRef 必须等于 continuation.requestId，且其同一 stable key 条目必须与待写／待读条目完整逐值相同。由此支持嵌套 continuation，同时拒绝其他 key、兄弟分支、所选 head 之后或只在 latest singleton 出现的缓存；不能只检查祖先 input 可达或 result.text 相等。该源版本本身已在它的原批通过同一规则，无需构建递归来源索引。

精确 head 是本引用的必要存储上下文。Journal 向私有 codec 提供只读 `snapshot(seqs=...)` 能力，复用现有完整逻辑版本索引；encode 与冷 decode 都只读取此前已提交批次，不加载附件或回调宿主，不新增版本账本。codec 仅在跨 input 的显式缓存引用上使用它，并复用 records 的纯 timeline 解释，不复制祖先算法、不调用 Session History。records 不依赖 storage；storage 对该纯记录解释的单向依赖只用于可逆引用校验，业务接纳和授权仍归 Session。完整 candidate 的缓存／正文核对在任何附件写入之前完成；冷开先 hydrate 原 canonical request，再核缓存并恢复 text，保留原变化顺序。

物理 workflow.requests 的显式引用项只省 text；其余 checkpoint 与条目字段保留。坏引用、缺 inputRef、错 input／round、继承条目或 head 不符、显式物理引用残留 text 均为 corrupt-session/503，完整损坏尾批不修补。snapshot／versions 继续交付完整独立逻辑 text，读取零正文附件 I/O。合法大响应只在原 request 保存 canonical 正文，缓存、后续 checkpoint 与 continuation 不再重复保存它；原 1MiB 行限制、原批原子性及拒写时零采用保持。

实施分成两个有先后关系的行为：先由 checkpoint／continuation 所有者兑现归属 metadata 的解释和续行重绑定，再由存储所有者兑现显式缓存引用的可逆编码，最后由直接采样所有者在原成功批消费真实 ref。验收分别覆盖原 input、loop 轮、精确旧 head／嵌套 continuation、冷开、损坏拒绝及合法大正文，不以合成 Journal 单项代替公开 WorkflowContext.request 整链。

## 摘要请求中的单份正文

普通回答和工具声明消息同时具有逻辑 content 与完整 blocks。摘要把历史消息序列化进单条 user.content 时，由 context 的同一纯材料投影保留这两者中的完整 blocks，并省略可由 text blocks 顺序拼接恢复的 content；消息的 index、turnId、requestId、responseRef、toolCalls 及其他 metadata 保持。只处理显式带 blocks 的 assistant 项：blocks 须符合有序 text/reasoning 合同，content 须为相同 text 拼接；已知矛盾按 corrupt-session 拒绝。未带 blocks 的旧 assistant，以及 user/tool/system、滚动摘要生成的 user 块，保留完整原表示。投影返回独立值，不修改历史或冻结请求。

该表示承接本次 canonical ordered blocks 合同，取代历史归档 change 中“保留 content、仅附 reasoning blocks”的摘要材料投影约定；归档仍保留当时的设计，不改写其验收记录。本次材料保留完整 blocks，便于 writer 和原 response reader 用同一纯规则核对原顺序，不再维护 reasoning 子集与 content 两份正文表达。

首轮与滚动摘要使用相同投影，先沿原物理范围选择材料，再生成摘要 body。正文中 reasoning 的内容、空块、相邻同类块和原顺序全部保留，原引用集合和范围不变；输入估值仍根据实际新 payload 计算，不调整窗口或预留。Session 读取 summary 正文时用 context 的这一纯投影核对冻结 body，并继续对原完整消息选区展开 producer，不能改以较短摘要代替原来源授权。该变化只改变新摘要请求的内部材料表示，不压缩历史、普通模型请求或公开 ResponseView，也不新增公共 schema。

Python 主 plain 接线首先暴露了重复正文导致原6000窗口下九项压缩回归失败。修复分别由三语言 context 所有者实施，同步 reader 的必要调用适配；旧预算和失败用例保留，验证真实摘要能派发、实际 wire 与冻结估值一致、summary／replacement 原材料当前读取及冷重放正确。各项仍单独验收，不能用 codec 或 plain 单项通过代替这条集成链。

## 增量与验收

第一项 storage codec 只接 request.result 的 canonical 编码与 succeeded attempt 的 responseRef，先证明真实 Journal 的追加、冷重放和固定版本读取一致。消息、终态、缓存及冻结 history 的引用随后逐个接到同一 codec；在相应生产者给出真实身份之前，不实施这些引用形状或根据相等正文自动补引用。各引用的额外归属元数据由对应生产接线项确定，再开放写侧。

先完成 storage codec 的真实 Journal 追加/重放/版本读取，再接 Session 原结果采用和生产引用，最后实现受控 response reader。codec 单项可用真实 Journal API 验收，不把合成业务记录当作 Session 执行链通过。生产接线分别由其所有者承担，codec 不暗中从 succeeded 推导业务采用或自动搜索相同正文。

codec 定向覆盖交错 reasoning/text、Unicode/转义大正文、同批引用顺序、跨 turn 错引用、旧快照/冷开、摘要/长度/缺文件损坏、正文写失败、真实行超限与半尾行。里程碑从公开 generation/interactive/workflow/loop、child/ask/summary 实跑：原响应/历史/终态/后续 wire 一致，失败和停止优先，冷开零重采样；再组织独立 review、全量与源码外分发消费。共享外部 schema 和包仍为首次正式发布前 0.1.0；语言内部正文编码不登记为新共同 schema。
