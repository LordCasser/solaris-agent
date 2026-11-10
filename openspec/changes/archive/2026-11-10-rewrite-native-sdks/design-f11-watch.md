# F11：原生观察、提交通知与临时预览

这是实施设计。当前三个原生包已有 activity、InputView 和 response 读取；Python已接session/conversation的已提交活动观察，父代组合127项／186子例及独立47项／59子例、2个探针／12子例均通过。其后工具metadata按原通知惰性交付也已接受：父代六目标99项／164子例、独立46项／116子例及工具组中途溢出探针通过；空组或末项交付即释放整条通知额度，每项独立双metadata read。Python原request状态观察随后已接受：父代混合43项／71子例、独立15项及公开同／异参材料probe修后对照通过；同artifact跨callRef重复解码的预算finding以本地复用同一解析对象关闭，output/progress/result每项仍重新授权。input消息、真实预览及Rust观察仍按下文增量推进。TS随后接通session/conversation已提交activity观察，父代58项及独立25项通过；注册query getter重入和普通异常双抛两项finding已分别修复，并由原public探针修后对照关闭，工具事件另项接线。共同行为以 [session-service](../../../specs/session-service/spec.md#requirement-查询与观察不改变执行)、[interactive-channel](../../../specs/interactive-channel/spec.md#requirement-临时正文不冒充持久结果) 为准；原请求正文的材料边界复用 [response 设计](design-f11-response.md#公开读取与原材料)。HTTP/SSE、认证心跳和网络写入仍由宿主负责。

## 入口和范围

原生使用一个 watch 入口，避免为 input、session 和 conversation 建立三套注册表：

- Python：`Session.watch(*, request_id=None, conversation_id=None)` 返回可异步迭代、可 `aclose()` 的观察对象。
- TypeScript：`Session.watch(options?: {requestId?: string; conversationId?: string})` 返回异步迭代对象；`return()` 能注销并唤醒尚未完成的 `next()`。
- Rust：`Session::watch(WatchQuery<'_>) -> Result<WatchStream>`，query 具有两个同义的可选字段，从包入口导出；stream 使用已有 futures/tokio，Item 为 `Result<Value>`，drop 注销。不复用以模型协议命名的 ModelStream 类型。

两个 scope 字段互斥，冲突为 invalid-activity-scope/400；requestId 沿 find 的原格式校验，conversationId 为非空真实 ID。无 scope 为 session 活动，conversationId 只缩小同一活动流；requestId 为原 input。未知 input 在基础 read 放行后报 input-not-found/404，未知 conversation 同 activity 报 conversation-not-found/404。TypeScript 只接受声明的 own 字段，undefined 按省略，Python/Rust 按本语言缺省值表示。

interactive/workflow 的 session 观察在注册时绑定所选 current branchId，之后只沿这条 branch 的已提交后继，不随 rewind 改绑到新 branch。conversation scope 进一步绑定真实 conversationId，不以同 key 的新生命周期替换。input scope 绑定原 input.branchId、requestId 及其实际 turn；queued 之后被纳入的同一 input 可以获得 turn，共享 steer 保持各自输入身份。generation/loop 不造分支；loop session 流跨轮，input 流只观察指定轮。没有公开 branch/head watch 参数；旧路径与历史仍走现有固定查询。

## Session 拥有通知，不拥有第二份事实

Session 持有本地观察注册表和有界通知队列。Journal 继续只负责原物理批次及不可变逻辑版本，不接宿主回调、不持观察者、不保存 token 事件。surface 仅接收固定 records、seq、scope 和普通运行摘要，不能反向访问 Session、Journal、时钟或授权。

TypeScript 先在注册边界之前，把调用方 options 规范化成普通 scalar 或待交付的形状错误；读取 getter／Proxy 字段可能重入业务，这些副作用属于注册前。随后重新检查生命周期，再进入下述登记与捕获段。合法 getter 不因观察实现而被新增 schema 拒绝；getter 已关闭 Session 时 watch 本次直接报 session-closed，不注册已失效观察。

注册与初始捕获在一个无宿主回调的短边界完成：先登记，再固定 seq、committed owner、所选路径与已有本地摘要；Rust 在原 state 锁内完成，Python/TS 在无 await 的同步段完成。初始事件的当前授权在锁外、实际交付前执行。授权回调重入的提交进入后续队列，不得越过初始 snapshot；初始失败须注销并丢弃队列。

现有写点仍决定何时提交、apply 和登记 Submission/carrier。成功 append 后，Session 只入队内部通知，不在写入栈调用消费者、授权或业务函数。通知携原 commitSeq、该批原序 changed IDs 和当时必要的普通本地运行摘要；消费者用 Journal 已有逻辑 snapshot/versions 恢复该 seq 的事实，不把整份 records 复制到每个排队项，不新增 batch 或版本账本。运行摘要必须根据已经发布的 canonical attempt 状态选择 handle：只为仍为权威 pending 的项读取 dispatch 活性，不能先按旧 records 锁定全部 observations；成功终态批中已由 writer 持有的 handle 不再满足 pending。若未来通知确需读取该 handle 的 preview，则由已持 guard 的 writer 提供普通副本，或在 guards 释放后、原 state 锁释放前固定，禁止重复取得同一不可重入锁。镜像完成后才允许异步消费者获得执行机会；Rust 通知消费重新取得原 state 锁，再在锁外授权。投影以提交版本为准，不能在消费时采样 latest runtime 代替通知中的旧摘要。

所有实际 Session 写入都应经过这个成功通知边界，包括 generation 请求/attempt、业务批、原控制 rewind 批；server 初建在对象对外可见前，无需发布旧通知。现有旁路仅做同职责接线，不改变 timeline 装饰、原批粒度和 append→apply→句柄发布顺序。真实拒写、超限、正文持久化失败和 faulted Journal 不发布成功通知。观察投影失败只使受影响观察报 observation-failed/503 或原明确的读取错误，不反向使已提交业务失败。

每个观察最多保留32个通知，预算包括初始项、排队项和已出队但尚未交付完的当前通知；只有一组事件全部交付或放弃后才释放该通知额度。观察持有的临时正文副本总 UTF-8 字节最多1MiB，计入初始 partial、待交付 delta、当前项和材料准备产生的临时正文副本。超过任一预算即丢弃该观察全部未交付项，以 slow-observer/503 结束，不丢一部分 delta 后继续假装连续，也不阻塞提交。没有观察时不保留通知历史。

一条通知用惰性游标派生事件，不预先复制完整工具／消息事件数组；每个观察至多准备一条通知所需的固定物理／路径事实和一个当前交付的材料缓存，交付后释放或复用，不能为后续通知提前物化整份快照。32／1MiB约束的是通知和临时正文保留量，不是整个观察对象的固定内存上限；当前事实快照与单个持久事件仍随 scope 和合法业务内容大小变化。每条通知的一组事件全部使用同一原 seq，下一通知不得插入这组事件。持久事实通过重连快照和原历史分页重新取得，不实现 Last-Event-ID 永久补发。

## 事件与顺序

session/conversation 初始为 `{type:"snapshot", ...ActivityView}`，后续为 `{type:"activity", ...ActivityView}`；ActivityView 沿原字段，预览接通后显式携 `partials:[]` 清除旧值。初始快照之后可交付当前工具 metadata；后续只交付发生变化的工具项。工具事件为 `{type:"tool",sessionId,commitSeq,conversationId,turnId,callRef,name,status,startedAt,finishedAt,argsDigest}`，缺时间或无法取得原参数摘要时为 null，不在读取时补时钟或读附件。status 复用既有事实的配对与实际活跃判据；不得把有 evidence 的孤立调用宣布 completed。argsDigest 只使用原已保存摘要或对已保存原始参数字符串的 UTF-8 做 SHA-256，不解析参数、不调用工具。rawArguments 已引用化、只剩 argumentsRef/bytes 标记而未单独保存原 UTF-8 摘要时，argsDigest 为 null；附件地址基于序列化 JSON 字符串，不能当作原参数摘要，也不能对标记文本计算后冒充原摘要。只识别已有引用编码形状，不读取附件或展开业务参数。工具 metadata 由 surface 惰性逐项投影；状态解释复用 facts 的声明／回执配对与实际 call 活性规则，成功只需核 evidence 的持久形状，不为 metadata 序列化、拷贝或解引用 evidence/prepared 正文。初始项按原 call 首插顺序遍历，后续用通知原序 changed IDs 选择 call，均保原真实 CID 与 turn/input 归属；loop 只选 activity 同一原轮可见 conversation。缺时间保持 null，读取端不推算工具开始或结束时刻。

input 初始为 `{type:"snapshot",input:InputView}`；interactive 另带 `partial`，无预览显式为 null。非 interactive 后续为 `{type:"progress",input:InputView}`，只含已提交 InputView，不能交付调查、child 或直接采样正文。interactive 后续按原 turn 交付 `{type:"message",input,message}` 和 `{type:"snapshot",input,partial}`。message 沿公开历史投影，含已接受 assistant 的完整有序 blocks，不能借事件泄露 system 前缀、child 正文、工具证据或内部 metadata。

input 状态通知复用同一个注册表和成功提交边界。通知的普通 runtime 另存当时的 `driving_inputs`，交付使用 `inputs.prepare` 与原输入 capture/versions 解释该 seq，不调用公开 find 重捕获最新状态。非 interactive 的 progress 只在公开 InputView 除 commitSeq 之外发生变化时交付；内部 request cache 或调查候选修订不能仅靠新 seq 制造阶段进度。每次比较和准备只针对当前通知，初始 snapshot 与同批 result 共用一份固定准备材料，但各项仍重新授权。interactive 的状态 snapshot 与消息事件分项接线，消息接通后保持下述同组顺序。

每批先按原消息物理序交付 message，再交付清除对应 partial 的 snapshot，最后才交付 `{type:"result",input}`。初始注册只交状态快照及适用的 result，不重放注册前的全部消息；随后仅选择该通知 changed IDs 中、原 input 已绑定主 turn 的公开 user／assistant／tool 消息。queued 输入获得 turn 后可收到本次 claim 的消息，不补发该 turn 更早的历史；共享 steer 的输入仍各用自己的 InputView。每个 message 沿同一个固定原路径，授权不晚于该消息物理 index 的真实材料前缀，并合并该项 InputView 自身 output／details 所需的原 producers；不借后续通知、后面的新来源或 child namespace。消息 DTO 复用本语言公开历史的投影，有序 blocks 保持完整，不把存储容器或工具证据原值作为新字段加入事件。一个批有消息时，即使 InputView 状态没变，也在消息后交同 seq snapshot，明确清除 partial。completed/failed/cancelled/discarded 后关闭该 input 观察；blocked 仍为可恢复检查点，不作为结果关流。观察已完成 input 时仍先 snapshot，再 result。多个消息或状态事件可有相同 commitSeq，不能按 seq 去掉同批后项。共享 turn 的每个已纳入 input 得到自己的 InputView 与相同 turn 结果，不创建另一个执行者。queued 输入的观察不补发此前其他 turn 的全部历史，调用方用 InputView.historyHead 补页。

## 逐项授权和退出

每次实际交付都从该项固定的完整物理快照取 committed owner，并在宿主回调前后核当前 principal 和 lifecycle。session activity/tool metadata 复用双基础 read，空 sources、无 model/tool。input 状态与结果复用 find/list 的原 prepare/qualify_delivery，output、progress.details、error.details 继续沿原输入边界授权；不能调用公开 find 重捕获 latest。message 使用同一原路径、该批已提交前缀的真实 producer 闭包，完整 blocks 与历史读取保持一致。

含 partial/delta 时，针对每个 exact requestRef 复用 response 的 model read 与原 request_material/MaterialRead，准备窗口是请求首批冻结的 historySource；不要求 request.result 已存在，也不等待 ask 的未来回执。先基础 read，再原 model 和原 producers，再全部复核，最后查 owner/lifecycle；不扫描最新消息或缓存授权结论。queued 未纳入的 input 不获得正在运行的主 turn preview。无 conversation direct 只使用原模型和宿主材料的基础读取，不臆造工具来源。

每个观察只有一个交付推进者。Python／TS 在已有未完成的 anext/next 时，对额外调用以 invalid-watch-call/409 拒绝，该错误不注销原观察；不为调用方建立另一层无界等待队列。Rust 的 Stream::poll_next 由唯一可变借用串行推进，不提供并发消费口。首授权回调重入同一观察也遵守此规则，不能越过初始 snapshot。return/aclose/close/drop 独立于交付等待：幂等标记结束、注销、丢弃缓冲并唤醒原 pending next；回调返回后再核这个结束状态，不得发布已失效的当前项。Python pending __anext__ 被取消时同样注销。

拒绝、Unknown、主体变化或 Session close 都丢弃未交付缓冲并结束观察，已提交业务结果不变。close 从开始就使已有观察失效，不能先泄露排队的终态；无需等待模型/工具有限收尾后再关闭观察。TS for-await 的正常 break 会调用 return；Python async-for 的 break 本身不保证调用 aclose，调用方须用 try/finally 显式 `await watch.aclose()`，不依赖 GC。上述注销只释放自己的观察和等待，不调用业务 cancel/recover、不追加 Journal、不留计时器。原生不主动轮询 IAM；空闲网络连接的心跳复核由宿主串行调用当前读取入口，不把计时认证放进核心 SDK。

## 真实预览的下一增量

复用现有 Session 按 `(requestRef,attempt number)` 持有的本地 observation；模型层只得到原薄端口，不能读取 Journal。delta 从实际 protocol 消费点进入该 handle，记录 kind、blockIndex、text 与从1开始的 attempt 内 sequence；缺 blockIndex 时只合并连续同 kind 块，切换 kind 开新块，不跨 attempt 合并。非法已知字段按原 invalid-stream 失败语义处理，不展示 opaque 字段。

session delta 为 `{type:"delta",sessionId,commitSeq,conversationId,turnId,delta:{requestRef,attempt,kind,blockIndex,text,sequence}}`；无 conversation/turn 的身份显式为 null。input delta 为 `{type:"delta",input,delta}`，只向实际已纳入该主 turn 的 interactive 输入交付；delta 沿同一块身份与序号，不能混入 child、summary 或 ask。partials 为 `{requestRef,attempt,conversationId,turnId,blocks}`，只包含本进程实际仍持有且原 owner 有效的预览。

实际等待开始/退出、工具实际登记/释放及 preview 更新唤醒同一观察所有者，不新增另一条总线。Rust observation 锁不得反向取得 state 锁：更新仅在 observation 内完成，释放后作非阻塞通知；固定读取保持 state→observation，原终态 writer 持有的 guard 不重复加锁。

同一个 observation 内须区分 dispatch 活性、usage 封存与 preview 保留资格。协议消费退出只停止追加 delta；conversation answer 的真实 preview 在 inactive、canonical result 已采用且计量封存后仍可保留，直到同 ref 的 assistant 消息成功提交，或原候选因 steer／内部材料失效、retry、失败、停止、close 被丢弃。原 Session 注册表可为这段本地保留期继续持有同一 handle，不能另建执行者或永久记录；冻结 usage 不因保留 preview 而允许迟到事件修改计量。纯 partial 投影不再以 pending/running 或 dispatch active 作为保留草稿的必要条件，而核对该 handle 的保留资格、原 request／attempt 身份和未失效的 owner。消息批提交后先交付原 message，再交付清除草稿的状态。direct、generation、summary、ask 等没有对应 assistant 消息的路径在原 attempt 采用或收尾后清除；没有先前真实 delta 时不从 result 拼造 preview。消费退出未采用、已采用未写消息两个窗口都须支持重连读到仍合法的草稿。冷开 partials 为空，迟到流不能重新激活已冻结或失效的 handle。

## 增量和验收

先交付 session/conversation 的已提交 activity 观察与同一有界注册/退出；随后由纯投影补工具 metadata，接 input 状态/消息观察，最后接原 observation 的真实 delta 与材料授权。每项按一个模块负责的行为分派，沿用已验函数，不把整个观察系统按语言捆成一个任务。

父代逐项核实际 diff 和真实调用方。组合链验收覆盖：注册授权重入期间多批提交、同批多消息和 terminal、拒写零通知、慢观察溢出不阻塞执行、consumer退出与空闲close、old A/current B、queued→included/steer、loop跨轮/旧轮、冷开零执行、逐项撤权/Unknown/主体改变；预览另验证并行child交错、直接请求null身份、reasoning顺序、retry/失败/取消清除、工具消息先于草稿清除和 pending ask 原材料授权。独立 review、三语言集成、全量和实际分发包源码外消费仍是 F11 阶段门，局部通过不登记阶段完成。
