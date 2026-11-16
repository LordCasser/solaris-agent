# storage:持久存储

storage 拥有物理数据卷和编码边界:
- 把 session 提交的批次追加到 Journal,确认完整写入后才让 session 发布新快照;
- 打开时沿日志冷重放重建记录,并按损坏分级做尾修或拒绝;
- 卷级单写者所有权由 VolumeLock 承载。
- request.result 的 canonical 正文、明确 succeeded attempt.responseRef、原 assistant message.responseRef、显式主 completed turn.responseRef、冻结 request.messages 第一层 assistant 引用及 workflow.requests 第一层显式缓存引用由私有响应 codec 编码;
- 公开 response 读取与业务引用生产由 Session 负责。

## 架构位置与职责边界

提交内容由 [session](../session/README.md) 校验,[records](../records/README.md) 解释已写入字节的含义;
- storage 只负责落盘、读取与打开时重放,不执行模型、工具、授权或 session 生命周期策略。
- 冷读与恢复修尾是不同操作:只读查询固定在完整提交边界,不截尾不补写;
- 写入结果不明时由 session 停止派发,重开后再据文件判定提交事实。
- server 在装配时取得 VolumeLock 并持有至 [close](../server/README.md),storage 自身不调度工作。

扩展阅读:[arch_example/storage/README.md](../../../arch_example/storage/README.md);共同合同:[session-service](../../../openspec/specs/session-service/spec.md)。

## 当前能力

JSONL Journal 已实现:
- 每提交批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`;
- 变更 id 形状(`^[A-Za-z0-9][A-Za-z0-9_.:-]*$`,禁止 `.`/`..`,无独立总长上限)与批内 id 去重校验、序列化失败拒绝(invalid-json,含非有限数字与孤立 surrogate,装箱 `Number`/`String` 及 `toJSON` 结果在拆箱前同样拒绝;合法代理对可落盘)、1MiB 单行上限(record-too-large 413)、目录自动创建。
- 写路径为持久追加句柄:每批 write(补齐到整行)+ `fs.fsyncSync` 落盘后 `records` 才更新、seq 才递增——`records`(id→最新 value)由打开时的冷重放重建,并由每次成功提交保持为当前状态(与 python Journal 一致,消费方如"停止未确认 attempt"的回查在活动会话上也成立);
- 写或 fsync 失败为 storage-failed 503 且 journal 置为 faulted——此后每次 append 一律拒绝 storage-failed 503,不重试也不续写;
- `close()` 后追加返回 session-closed 503，`closed` 只读 getter 反映追加句柄是否已关闭，供 session 的 usage 生命周期边界检查。
- 打开即冷重放:逐行 JSON parse + version/seq 连续校验(从 1 递增)+ 变更形状校验,重建 `records`(id→最新 value)与 `seq`;
- 损坏分级——完整区域内任何坏行(含中间坏行、UTF-8 解码失败)拒绝为 corrupt-session 503 且不改文件;
- 无换行结尾的尾字节先按完整批次判据修复:能解析为下一序号且形状完整的批次视为已提交,补写换行(持久化终止符)并纳入重放,其余残缺尾字节按截断重写尾修(ftruncate + fsync)。
- F1 的 session-exists 拒绝重开行为已被冷重放恢复取代(0.x 有意移除)。
- VolumeLock 已实现(P0-1 起为 OS 回收形态):`.solaris-agent.lock` 是卷内的 SQLite 数据库文件,所有权即其上打开的 `BEGIN EXCLUSIVE` 事务(node:sqlite,engines>=24 内置)——进程终止(含 SIGKILL)时 OS 关闭文件描述符并释放事务,崩溃 owner 不遗留陈旧锁;
- SQLite 文件锁按进程生效,同进程重复取得由 real-path owners 集合拒绝;
- 他进程持有时 busy/locked → volume-already-open 409(details `{"constraint":"storage-owner"}`),close 时 ROLLBACK+close 释放所有权(数据库文件可保留,存在性不代表持有)。
- 不提供跨机锁承诺。
- 未实现:并发写序列化(attempt 重试归 core/model)。
- 没有独立的通用 artifact API；
- 工具证据由 [core/tool/evidence.ts](../core/tool/evidence.ts) 写文件，响应正文附件由本目录 [newresponse.ts](newresponse.ts) 编码。
- timeline 可达路径在 [records/timeline.ts](../records/timeline.ts) 的 `chain`/`visible`，session 读取已接线；
- 本模块 continuation 缓存校验调用 `checkedTimeline`/`visible`。
- 压缩记录经普通 Journal 批次提交，写入在 [execution/compaction.ts](../core/execution/compaction.ts)。
- `Journal.snapshot({seqs, untilSeq})` 按文件顺序重放已提交物理批次的选定集合与上界,同一 id 取所选范围内最后一个值;
- `seqs` 省略表示全部,空集合表示空快照,两项同时提供时取交集。
- 已发布批次不可变,因此读路径不再保留逻辑批次的 JSON 字符串,也不在每次读取时重解析:fsync 成功(或冷重放/完整尾修发布)后把该批逻辑值解析一次,放进按 seq 排列的批次数组与 `id → [(commitSeq, value)]` 索引,两者共享同一份已解析值。
- 磁盘仍是物理编码,不改 JSONL version,也不改当前 `records`/`seq`。
- `snapshot` 只遍历上界内选中的已解析批次并克隆结果;
- `versions` 只走该 id 的版本列表,成本随该 id 的版本数而不是批次数。
- `sharedSnapshot({untilSeq})` 是同一实例上的内部前缀读,不接受 `seqs`,也不从包入口导出:上界不小于已保留基座时浅拷贝该基座并只套用其后的批次,批次访问随增量而不是 `1..untilSeq`;
- 返回的 Map 属于调用方,其中的值与 `remember` 存进 `batches` 的对象同一引用、不经 `isolate`。
- `remember` 之后 journal 不再写这些值,且它们不是 `records` 里的那份对象。
- 基座不跨实例,当前 `seq` 小于基座上界时丢弃,因此冷开和尾修/截断都不会沿用过期前缀;
- 短于基座的上界单独全量重放,不把基座退回更短的前缀。
- `snapshot` 的逐值深克隆不变。
- `firstCommitSeq(id, {untilSeq})` 只返回该 id 在上界内的首次 commitSeq:一次索引查找、只读首个版本槽,不克隆 value,不扫描批次或其他 id,也不认识 input、round 或 workflow。
- 未知 id、出生晚于上界、以及 NaN 这类无序上界返回 undefined,与 `versions` 在同一上界下「没有首个版本」一致。
- 它不是 value 读取合同,包入口不导出;
- 要值仍走 `versions`。
- 实例上的 `traceReads`/`takeTracedReads`/`stopTrace` 只给测试观察读了哪些 id、版本槽、批次和克隆;
- 未开启时这些读取不分配、不计数,同样不是读取合同、不从包入口导出。
- 返回的 Map、数组以及其中的对象和数组都是本次调用的新副本,不与 append 参数、当前 `records`、索引或其它读取共享可变实例。
- 只有 fsync 成功后才发布 live 索引;
- 冷重放及完整尾修纳入索引,残尾截断不纳入。
- 省略上界时捕获当前 seq,零上界或未知 id 返回空数组,超出当前 seq 的上界只读取已有版本。
- 读取不做 I/O、不从包 root 公开,供 Session 选择固定终态或旧轮版本。
- 校验仍只发生在打开与 append,读取只消费已经发布的值。

公开 requestId 的 1..128 字符限制由 [session/input.ts](../session/input.ts) 承担;Journal 除下述响应编码外不解释 `input`/`rewind` 等前缀,按原 id 字面值编码,内部命名空间不缩短公开长度额度,键与值共同受现有 1MiB 物理 UTF-8 整行上限约束。

私有响应编码覆盖 `request:<ref>.result`、显式携 `responseRef` 的 succeeded attempt、原物理 assistant message、显式主 completed turn、冻结 `request.messages` 第一层显式引用项与 `workflow.requests` 第一层显式缓存引用项,合同见 [F11 响应设计](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)。
- 逻辑 result 精确为 `{text,blocks,stop}`:blocks 中每块精确为 `{type:'text'|'reasoning',text:string}`,text 等于 text 块顺序拼接;
- 保留空块、相邻同类块、原顺序与原字符串。
- 无 result/null 的旧 request、无引用的旧 attempt 和消息沿原规则保存,不合成 blocks、不推导成功或按相等正文补引用。
- attempt 核对原 request 键、可选 requestRef、attempt 键/正安全整数 number、succeeded、responseRef 及三个响应字段完全一致。

显式消息引用只接收 assistant,其 content 必须是原 result.text 字符串,blocks 须完整有序逐值一致。
- 消息 index 为非负安全整数且与物理键精确吻合;
- 所指 request 须为 purpose=answer、键与可选 requestRef 一致、owner 的 submissionId/turnId/conversationKey 非空。
- owner.conversationKey 与保存的 historySource.conversationKey 相同,消息 turnId 与原 owner.turnId 相同,可选 requestId 与原 owner.submissionId 相同。
- 主 key=`conversation` 只接受保存 CID=`main` 与 `message:<index>`;
- 其它非空 key 使用保存的非 main CID 与 `message:<CID>:<index>`。
- 来源 key/CID 取自原 historySource,不查最新 conversation 镜像来补旧生命周期;
- 来源坐标的完整读侧校验与权限闭包仍由 Session 承担。
- encode 在任何正文 I/O 前,用此前 records 与本批全部 changes 构造 candidate,校验本批所有 request/attempt/message/turn 引用、嵌套显式引用、缓存与逻辑正文;
- 同批 request 前后顺序无关。

冻结 `request.messages` 只处理第一层携 `responseRef` 的项,须为 assistant。
- 它复用上述原 answer 与消息身份校验,新 request 保存的 historySource.conversationKey/CID 须与原 request 保存的 conversationKey/CID 相同;
- 新 owner 可属于另一 turn,ask 可属于另一发送方,不将旧消息重新归属。
- candidate 中必须存在按主消息键或原 CID/index 定位的原 assistant 消息;
- 排除 content/blocks 后的全部 metadata 与嵌套项逐值相同,包括可选身份字段、createdAt、toolCalls/callRef 及业务 metadata。
- 原消息与嵌套项的正文都须与所指 canonical result 精确一致。
- 物理嵌套项仅省 content/blocks,正文仍归原 result 一份保存;
- 不递归任意业务 JSON、summary 的 user.content 字符串或其它字段。
- 无显式引用的旧 payload 项原样保存。
- 完整五字段来源坐标与权限仍由 Session 核对,storage 不查询最新 conversation 或按相等文本反查来源。

`turn:<turnId>` 只处理自有的显式 `responseRef`,要求非空 turnId 与键精确相等、status=completed、requestId/ref 非空字符串。
- 所指原 request 的键与可选 requestRef 一致,purpose=answer,owner.turnId/submissionId 分别等于 turnId/requestId,owner 与 historySource 的 conversationKey 都为主键 `conversation`,保存 CID 必须为 `main`。
- result 必须为上述精确完整正文且 stop=stop,逻辑 output 必须为与 result.text 相等的字符串。
- 不能将 child/调查/ask/summary/direct/generation 的相同文字认领为主回答;
- 不要求同批或既有 assistant 消息存在,消息的独立身份校验仍沿原规则。
- 物理 turn 只省 output,时间与其它 metadata 原样保留;
- 冷开先还原 canonical 再补 output,残留 output(包括 null)及坏引用为 corrupt-session。
- 无引用旧 turn、结构化 end 候选、generation、宿主 finish 输出与深层业务 JSON 保持原表示,不按已存在的 attempt 或相等文本推导引用。
- 实际主回答生产者另项接线。

`workflow` 的 `requests` 只处理第一层对象中自有的 `responseRef`。
- 显式条目须 completed、ref 非空、逻辑 text 精确等于原 canonical result.text 且 result.stop=stop;
- 所指 request 的键/可选 requestRef 一致、purpose=answer。
- session.kind=workflow 只接 origin=investigation,kind=loop 只接 origin=loop-round;
- 原 owner.submissionId 非空,且不得带 turnId/conversationKey(包括 null),未知 owner metadata 保留。
- checkpoint.inputRef 非空且对应 `input:<id>.requestId`;
- loop 还核该 input 与 checkpoint 的相同正安全整数 round,不借 latest loop record。
- 无显式引用的 legacy 条目不补字段;
- state、saved、调查 candidate 与其它业务 JSON 保持不透明。

own-input 条目不读历史。
- 跨 input 条目仅采用当前 input 的显式 continuation.requestId/head 与 branchId;
- storage 单向调用纯 [records/timeline](../records/timeline.ts) 的 checkedTimeline/visible,核 branch.baseHead 等于 continuation.head,将返回的精确祖先 seq 集合及 untilSeq 交给 Journal 提供的必需只读 snapshot 回调。
- 回调只读取此前已提交完整逻辑批索引,不含当前 changes、不读取附件或调用宿主。
- 该 source checkpoint.inputRef 必须等于 continuation.requestId,source input 同 requestId 存在,同 stable key 的完整 JSON 条目逐值相同;
- 不以连续区间、祖先 owner、相等 text、其它 key、兄弟分支或 latest singleton 替代。
- 嵌套 continuation 可继承 source 已验证的更早 ref,不递归建立第二份来源账本。
- 物理缓存只省 text,其余条目与 checkpoint metadata 保留;
- 冷开最后从 canonical 恢复 text 后再核完整 source 成员,物理显式条目残留 text(含 null)为 corrupt-session。

磁盘 request.result 省 text,只保留 stop 与一份 canonical blocks。
- 紧凑 UTF-8 JSON `{blocks}` 不超过 8192 字节时内联;
- 更大时写 `<stem>.artifacts/<sha256>.json`,request 同层保存精确 `{artifactRef,bytes}` 的私有 resultBody,物理 result 只留 stop。
- 带引用的物理 attempt 省 text/blocks,物理 assistant message 仅省 content/blocks,物理显式主 completed turn 仅省 output;
- 计量、stop、toolCalls/callRef 和其余元数据原样保留,不复制工具参数。
- 逻辑 append 不接受 resultBody。
- 附件是恢复原响应所必需的正文,不是工具拥有的可读引用,不因文件存在而可供 read_artifact 读取。
- 正文先 fsync 文件与父目录/附件目录项,再写入并 fsync Journal;
- 已有摘要文件也检查实际长度与摘要。
- 正文 I/O 失败为 storage-failed,日志尚未 write 时不 fault、不采用 seq/records/索引,仍可追加小失败批;
- 日志自身 write/fsync 失败保持 faulted 规则。
- 超限或拒写留下的孤立正文不清理、不扫描收养。

冷开先校验原批次形状与 seq,再分四阶段还原本批 canonical requests、原 message/attempt/turn 引用、冻结 request.messages 引用与 workflow.requests 缓存引用;
- 每阶段更新完整 candidate 后再处理下一层,整批校验后按原 changes 顺序发布。
- 带引用的原物理消息或嵌套项残留 content 或 blocks 为 corrupt-session。
- mandatory 正文缺失、摘要/长度/UTF-8/JSON/blocks/引用损坏均为 corrupt-session;
- 完整但无换行的尾批发生此类损坏时保留尾字节并关闭已打开句柄,只有外层批次残缺走原截断规则。
- live `records` 保留原 change.value 镜像身份;
- 读索引另存一份解析后的逻辑值(不保留批次 JSON 字符串),因此 snapshot/versions 在 live 和冷开后均零正文 I/O,每次从索引克隆独立逻辑值。
- 各消息/终态/直接缓存生产者的业务采用不由本模块补齐;
- 本 codec 的受控 Journal 验收不等于实际 context/生产链已完成。

## 派生发布（T6 片 3–4）

journal 另有一份可删除重建的派生发布,权威始终只有 JSONL 日志本身:
- `<stem>.index/g/<gen>.idx` 是内容寻址(文件名=字节 sha256)的不可变生成文件,每已发布批一行 `{seq,offset,length,lineDigest,ids}`,`ids` 是 change id → 逻辑 value canonical JSON 的 sha256(由写者内存的已校验逻辑值计算,进程死亡即失);
- `<stem>.index/manifest.json` 是唯一被替换的小文件,绑四样:session 身份(channel=父目录名+sessionId=文件 stem+初始化提交 seq1 行摘要)、物理前沿(frontierSeq/offset/lineDigest/sizeAtPublish/mtimeNs/ctimeNs)、索引身份(生成文件 sha256 与字节数)、校验身份(校验族 `journal-dense-v1` + 每 id 最新 valueDigest 按 id 排序折叠的 stateDigest)。
- 发布顺序固定 canonical → index → manifest:append/尾修在 writeAll+fsync 成功并 remember 之后把该批偏移/长度/行摘要/值摘要记入写者内存;
- 未发布字节 ≥1MiB 或未发布批数 ≥128 先到为准时发布一次(生成文件 `wx`+fsync 文件+fsync `g/` 目录 → `manifest.json.tmp`+fsync → 同目录原子 rename → fsync 目录 → 退役未引用生成),`close` 时尾部非空再尝试一次,失败保持旧 manifest 留待下次推进,不升级错误类型;
- faulted 之后不发布,发布失败不改变 append 的成功语义。
- `requestForcedPublication()` 是 rewind 同代发布的片 5 钩子(置位后下一个提交无视阈值;`timeline.fork` 在 rewind 批次提交前调用,发布失败不回滚该提交;幂等 replay 不置位)。
- 片 4 起,loop/generation 的 `open` 在 manifest 通过完整分类（生成文件、cut、state 折叠、stat 信号）时不再重放已发布前缀:前沿内的值按行、按首次读取物化(行摘要核对后走现有 codec,并与发布时的 valueDigest 对账),未发布尾部仍逐批走 dense 的 decodeResponses 与尾修;
- interactive/workflow 以及任何失配整体回退 dense,公开读与 dense 逐值一致。
- rewind 批次仍进入同一代前沿,但 manifest 前沿只是物化边界,current 与分支归属仍只来自日志记录。
- 写侧记账仍是 load 末尾一次观察。
- 校验逻辑(源状态判定表):size>frontier 且前沿行摘要相符→接受为未发布尾部候选,size==frontier 且 mtime/ctime 同→接受空尾,同长而 mtime 或 ctime 异→拒绝,size<frontier、边界不在完整行或前沿行摘要不符→废弃,生成文件缺失/摘要不符/格式坏/state 折叠不符/版本或校验族不识→废弃——废弃一律整体回退 dense,绝不部分权威;
- stat 只作快速失配信号,命中必验前沿行 digest,不写 inode(停服复制全卷后内容一致而 inode 必变)。
- 索引先行行只受已验证 frontier 约束:生成文件中超出 frontier.seq 的行参与内容摘要但不进入 state 折叠,任何消费方不得把 cut 之外的行当权威。
- 生成文件遗留的崩溃孤儿不参与恢复,下次成功发布时退役;
- 删除 session 由 `clearSessionFiles` 一并清理 `.index/`,同 id 重建不继承旧派生物。
- 同长度同 mtime 的前缀中间改写是已知的单写者残留,读取该行时的摘要不符会回退 dense。

## 文件

- `journal.ts`:
  - `Change` 类型与 `Journal`(冷重放、损坏分级、尾修——完整尾批保留/残缺截断、faulted 拒绝、fsync 批次追加、按物理提交集合及 untilSeq 还原独立 snapshot、`sharedSnapshot({untilSeq})` 在同一实例上按递增上界复用前缀基座并共享已发布值(返回的 Map 仍是调用方自己的,不进包入口)、按 id/上界枚举独立 versions、
  - `firstCommitSeq` 只返回上界内首次提交序号且不克隆 value、只读 closed 生命周期状态、关闭),
  - 私有已解析逻辑批次与 `id → versions` 索引(不保留批次 JSON 字符串)、
  - 测试用读计数/id trace(未开启时不分配)与 `MAX_RECORD_BYTES` 物理行上限常量;
  - 写路径另承担派生发布:成功 append/完整尾修记录待发布行(偏移/长度/行摘要/值摘要),按 1MiB/128 批阈值或片 5 钩子推进生成文件与 manifest(见上节),close 时尾部非空补发布一次,faulted 不发布且发布失败不影响 append 成功语义。
- `journalIndex.ts`:派生发布的格式与读写校验(不进包入口):不可变生成文件行编解码、manifest 绑四样(session/前沿/索引/校验身份)、`valueDigestOf`/`foldStateDigest`/`stateDigestOfRecords` 摘要定义、源状态判定表 `classifySource`(完整校验供测试与片 4 hydrate,轻量校验供写侧记账)、发布写序列 `writeGenerationFile`/`publishManifestFile`/`cleanupGenerations` 与 `observeSource` 观察。
- `newresponse.ts`:
  - request.result、显式 succeeded attempt.responseRef、原 assistant message.responseRef、显式主 completed turn.responseRef、冻结 request.messages 第一层引用与 workflow.requests 显式缓存的私有逻辑校验、物理编码、正文附件持久化和四阶段整批还原;
  - 原消息按保存的 key/CID/turn/input 核对,嵌套项再核来源与原消息全部 metadata,缓存核原 input 或精确 continuation head 的同 key 完整成员;
  - 复用纯 timeline 与 Journal 只读逻辑 snapshot,不授权、不采样、不补业务采用。
- `lock.ts`:`VolumeLock`(数据卷单写者生命周期锁,SQLite `BEGIN EXCLUSIVE` 事务形态,OS 随进程回收;同进程 owners 集合防重复取得)。

上一级:[TypeScript README](../../README.md)
