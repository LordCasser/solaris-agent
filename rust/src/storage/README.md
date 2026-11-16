# storage：持久存储

- `storage/` 是物理数据卷与编码边界：
  - 单 session 追加日志（Journal）与数据卷所有权锁（`VolumeLock`）。
  - session 提交已校验的变更批次，storage 追加并确认写入。
  - JSONL 仍是唯一权威。
  - `<stem>.index/` 是可整份丢弃的派生索引：loop/generation 在 manifest 全部分类通过时装上 hydrate，只按需解码已验证前缀；interactive/workflow 以及任何分类失败都整份 dense 重放。

## 架构位置与职责边界

- 职责参照 [arch_example/storage](../../../arch_example/storage/README.md)。
- storage 不执行模型、工具、授权或 session 生命周期策略；记录语义归 [records](../records/README.md)；恢复裁决（哪些输入要收尾、以什么状态收尾）归 [session](../session/README.md)。
- server 在装配时取得卷所有权（[VolumeLock](lock.rs)），storage 不调度工作。

父模块声明在 crate 根相邻的 [../storage.rs](../storage.rs)，本目录不含 `mod.rs`。

## 当前功能

F2 冷重放与卷锁，加 P0 批的三项持久不变量：

- 每批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`；序号由 Journal 自增，`write_all` + `sync_all` 成功后才递增并更新 `records`/`order`（与冷重放得到同一投影）。
- 已提交批次另维护同一份不可变逻辑版本（内存中的 seq → 批内 `(id, value)` 完整逻辑克隆，不落第二份文件、不做数据库或兼容迁移），以及按 id 指向这些批次的版本槽（序号 + 批下标 + 批内下标，不另存一份 JSON）：`snapshot(seqs, until_seq)` 仍按批次顺序对选中 seq 且不晚于上界的 changes 做 upsert，返回每个 id 在该范围内最后一次写入的独立 JSON 值。
  - `seqs = None` 表示全部、空集合表示空快照，`until_seq = None` 表示当前 `seq`；`null` 与其它值同样参与覆盖，不表示删除。
  - 索引只在 append 写入并落盘成功、或冷重放（含完整尾修）确认批次后发布；write/fsync 失败与 `record-too-large` 拒绝不向当前索引发布版本（fsync 失败仍可能已在文件中留下完整行，由下次冷重放按日志事实裁决）。
- 变更 id 只校验非空、ASCII 字母数字起始，后续允许 ASCII 字母数字与 `-`/`_`/`.`/`:`，并保持批内 id 唯一；内部键不设字符数上限，也不解释 input、rewind 等业务前缀，公开身份长度由 session 入口校验，记录命名空间不缩短公开 `requestId` 范围。
  - 非 JSON 值拒绝（`invalid-json`），序列化整行超 1MiB 拒绝（`record-too-large` 413，键与值均计入，工具证据与原始参数超限内容走 artifact 文件只留引用），读写失败转 `storage-failed` 503。
- crate 内 `Journal::versions(identifier, until_seq)` 只走该 id 的版本槽，按 seq 升序返回上界内的 `(seq, value)` 独立克隆（成本随该 id 的版本数，不随批次数；`None` 捕获当前 seq，缺失 id 或上界早于首版为空）。
  - `Journal::first_commit_seq` 只返回上界内首次提交序号，不克隆 value、不扫批次、不认识 input/round/workflow，不从包入口导出。
  - 两者关闭后仍可读取。
  - dense 路径读版本不再做 I/O；hydrate 前缀第一次要逻辑值时会按行摘要读回对应日志行，并只解码被点名的正文。
  - session 可按上界把派生序号列表放在 Journal 的不解释缓存里：活日志只留最近使用的两个上界（正在读的一页，加上一次游标），命中交回同一份 `Arc<Vec<u64>>`，不复制整条向量；被换出的上界由 session 从已发布提交重算，冷开是新 Journal、缓存为空；64 位上每个已发布 change 约 24 字节槽，另加每个不同 id 一条重复的键字符串，value 仍只在批次里存一份。
- `Journal::path()` 暴露日志文件路径：session 的工具证据与 storage 的 mandatory response body 共用 `<sessionId>.artifacts/` 布局；response body 不因此成为工具拥有的可读引用，storage 不扫描收养孤立附件或管理其生命周期。
- F11 codec 编码 `request:<ref>` 的非 null `result:{text,blocks,stop}`、显式携 `responseRef` 的 succeeded attempt、原物理 assistant message 与冻结 request.messages 第一层显式引用项。
  - 逻辑 result/blocks 精确校验；text 等于原序 text blocks 拼接，保留 Unicode、空块与相邻同类块。
  - `requestRef`（若有）须等于键原 ref；attempt 的 `responseRef`/requestRef、正安全整数 number 与键、text/blocks/stop 须与本批 candidate 的原 request 一致。
  - 旧的无 result/null result、无 `responseRef` 记录仍按原值保存；不从 succeeded 或相等正文推导引用，不执行业务采用或授权。
- 显式消息只处理 `message:<CID>:<index>`：
  - index 为非负安全整数且与键尾 canonical decimal 精确一致，role 为 assistant，`responseRef` 与 `turnId` 为非空字符串。
  - 原 request 必须为 purpose=answer，owner 的 `submissionId`/turnId/conversationKey 与 `historySource` 的 `conversationKey`/CID 均须非空；source key 等于 owner key、原 CID 等于消息键 CID、owner turn 等于消息 turn，可选消息 `requestId` 等于原 `submissionId`。
  - 使用原 `historySource` 身份，不读取后来同 key conversation 镜像；generation/direct 的无会话 owner、ask 和 summary 不可作为 answer 消息。
  - 逻辑 content 字符串与完整有序 blocks 逐值等于 canonical result，物理消息仅省略 content/blocks，保留 index、role、引用、时间、工具配对和未知元数据。
  - 全批 request/attempt/message 及第一层 payload 引用的纯校验先于任何正文附件 I/O；candidate 含此前 records 与本批所有 changes，反序同批可解析。
- 显式 turn 终态只处理 `turn:<turnId>` 且 value 存在 `responseRef` 的顶层记录（null、空串或错误类型均拒绝，均为 `corrupt-session`）：`turnId`、`requestId`、`responseRef` 均须非空字符串，键必须恰为 `turn:<turnId>`，`status` 为 completed。
  - 所指 request 键与可选 `requestRef` 一致，
  - purpose=answer，`owner.turnId`/`owner.submissionId` 分别等于该 turn 的 `turnId`/requestId，
  - `owner.conversationKey` 与 `historySource.conversationKey` 均为 `conversation:main`，
  - `historySource.conversationId` 为非空字符串（Rust 主 CID 由 `new_ref()` 生成，不是固定字面值），
  - 不读取最新 conversation 镜像比对该 CID。
  - canonical result 须合法且 stop=stop，逻辑 output 必须是等于 result.text 的字符串（Unicode 与空串允许），不需要同批 assistant 消息或独立 input 记录。
  - 物理 turn 只省略 output，其余 metadata 逐值保留（不触碰 `blocks` 等业务字段）；冷重放从 canonical result 还原 output 后核对原 owner/status/stop，物理显式引用残留 output（包括 null）为 `corrupt-session`。
  - 前置校验进入原整 candidate 纯 pass，坏 turn 与 large canonical 同批任意顺序都在任何正文 I/O 前拒绝。
- 冻结 payload 只识别 `request:` 记录的第一层 messages 数组项，`responseRef` 字段存在即显式引用（null、空串或错误类型均拒绝），且只能为 assistant。
  - 先复用原 `message_result` 校验所指 answer，再按新 request.historySource 的原 CID 与消息 index 在完整 candidate 定位实际原消息；新旧 source key/CID 必须一致。
  - 除 content/blocks 外的所有字段逐值相同，包括原 index/turnId、可选 `requestId`、`createdAt`、工具配对与未知 JSON；原消息和逻辑嵌套项的正文分别精确等于 canonical result。
  - 新请求可跨 turn，ask 可保留发送方 owner 并使用目标 source；不按新 owner 重绑旧消息，不读取 latest conversation，不按新请求 purpose 增加来源策略。
  - source 的完整边界合法性和授权继续由 Session 负责。
  - 物理嵌套项只省略 content/blocks，同一 request 同时修订 result 与 messages 时分别编码。
- 磁盘 request result 只保存 canonical blocks/stop，省略可派生 text；紧凑 UTF-8 JSON `{blocks}` ≤8192 字节内联，超限先以 `<sha256>.json` 写正文，request 同层保存私有 `resultBody:{artifactRef,bytes}`，result 只留 stop。
  - 正文文件 `sync_all`、rename 与目录项同步完成后才追加 Journal；已有 hash 文件也校验实际摘要/长度并同步。
  - 正文失败为 `storage-failed`，尚未追加不 fault、不发布 seq/records/batches，仍可小批失败收尾；正文已落而整行超限或 Journal 拒写可留 orphan。
  - 物理整行（含换行）仍限 1MiB。
- 冷重放先校验 outer batch/seq，再还原全部 canonical request（含 mandatory body 的摘要、长度、UTF-8/JSON/块形状），随后解析原 message/attempt 并更新完整 candidate，再核对冻结 payload 的身份及 metadata、从原消息独立克隆完整逻辑值，最后还原并校验显式直接缓存；四阶段完成后仍按原 changes 顺序整批发布。
  - `records`、`batches`、`snapshot`、`versions` 始终保留完整逻辑克隆，查询及仅追加后续原消息或 payload 引用不重新读正文文件。
  - 逻辑 append 拒绝私有 `resultBody`；带显式引用的物理原消息或 payload 项残留 content 或 blocks（包括 null）以及坏引用/正文均报 `corrupt-session`。
- 显式直接缓存只识别 `id == workflow` 的 `requests` 第一层 object entry 中存在的 `responseRef`；entry 必须 completed 且 text 与所指 purpose=answer、stop=stop 的 canonical result 精确一致。
  - `session.kind` 为 workflow 时原 origin=investigation，loop 时为 `loop-round`；原 owner.submissionId 非空且不得出现 `turnId`/conversationKey（包括 null）。
  - checkpoint.inputRef 非空且同 candidate 的 `input:<ref>.requestId` 一致；loop 的该 input.round 与 checkpoint.round 须为相等正安全整数，不借最新 loop 镜像修复。
- 原 owner.submissionId 等于 checkpoint.inputRef 时不读取版本快照；跨 input 只能使用这个 input 的显式 continuation `{requestId,head}` 及 `branchId`，分支 `baseHead` 须精确等于 head。
  - codec 单向调用 records 的纯 `checked_timeline`/`visible`，将祖先 seq 集合与该 head 上界传给 Journal 原 snapshot，只读此前已提交批次。
  - 源 input.requestId、源 checkpoint.inputRef 均须等于 continuation.requestId，且源 checkpoint 同 stable key 的完整逻辑 entry（含未知 metadata、null、数组顺序）与当前 entry 逐值相同；不按相等 text、owner 可达性或 latest workflow 推断继承。
  - A→B→C 可保留原 A ref，源版本已在其原批验证，不建递归来源账本。
  - 业务采样真实性、当前资格和接纳授权仍归 Session。
- 缓存编码的纯校验与原 request/attempt/message/payload 校验一起先于任何正文 I/O；物理显式缓存仅省 text，其余 metadata 保留。
  - 冷重放依次还原 canonical request、原 message/attempt、嵌套 payload、cache；cache 先恢复 canonical text，再验证完整继承条目，全部完成才按原 changes 顺序发布。
  - 物理显式缓存残留 text（包括 null）、归属或精确成员不符均为 `corrupt-session`/503，完整坏尾批不补换行、不截尾。
  - 缓存重复修订与 continuation 不重复 canonical 正文，snapshot/versions 仍交付完整独立逻辑 text，缓存引用追加和查询零正文附件 I/O。
- **faulted 不变量**：一次 `write_all`/`sync_all` 失败即把日志置为 faulted，之后每次 `append` 都以 `storage-failed` 503 拒绝，不重试、不继续追加；坏写不递增 `seq`、不提交记录，因此不会出现"部分写入被后续批次接上"的日志。
- 目录自动创建；`close()` 先尝试把未发布尾部收进派生索引，再关闭追加句柄，之后追加返回 `session-closed` 503（`File` 的 drop 关闭句柄，std 无法回报 close 错误）；发布失败不改变 close 的结果。crate 内只读 `closed()` 直接报告追加句柄是否已释放，供 Session 查询生命周期检查，不改变日志。
- 打开即冷重放：
  - 逐行 JSON 解析 + `version`/`seq` 形状与从 1 连续校验 + 变更形状校验，重建 `records`（变更 id → 最新 value）、`order`（首插键序：重放序即文件序，覆盖不改位）与 `seq`；没有有效初始化记录的日志由 session 判为 `corrupt-session`。
  - loop/generation 且 sidecar 全部分类通过时，已发布前缀先按物理行装入，不在分类阶段重放 codec。
  - 第一次取整份 `records`/`snapshot`/`versions` 时再解码前缀，并与已发布 value digest 对账；对不上整份回退 dense。
  - 缺正文或行摘要不符仍是 `corrupt-session`。
  - 未发布尾部走原来的 dense codec。
  - interactive/workflow 恒 dense。
  - 冷开恢复不克隆这整份投影：`record_keys` 只给键序，`materialize` 按 id 解码；已闭合历史正文留在附件里，直到某次公开整份读取。
- 派生发布：
  - canonical 行 `sync_all` 成功后才记账。
  - 未发布字节 ≥1MiB 或未发布批数 ≥128（先到为准）时，先写内容寻址的 `g/<sha256>.idx`（`create_new`，已存在则复用）并 fsync 文件和 `g/`，再写 `manifest.json.tmp`、fsync、同目录 rename、fsync 索引目录。
  - manifest 绑定 session 身份、物理前沿、索引身份和 `journal-dense-v1` state digest；不写 inode，mtime/ctime 只在文件长度等于前沿时作为失配信号。
  - `close` 发布剩余尾部，失败留下旧 manifest，不成为 close 的新错误。
  - faulted 不发布。
  - rewind 提交前 `request_forced_publication`，这一次追加无视阈值；幂等重放不置位。
  - 发布失败不回滚已经落下的 canonical 批次。
  - session 删除同时去掉 `<stem>.index/`。
- 尾行分级修复：
  - 没有换行结尾的尾字节先按**下一批的完整判据**解析（JSON 解析 + `version`/`seq`/`changes` 形状校验）。
  - 成立时须先整批 hydrate 并验证 mandatory response body，再补 `\n`、落盘与发布；坏 body/ref 拒绝打开且不先补换行或截尾。
  - outer batch 未通过原完整判据才按原规则截断撕裂尾。
  - 完整区域内任何坏行（中间坏行、`seq` 不连续、形状不符、UTF-8 解码失败、正文损坏）拒绝为 `corrupt-session` 503 且不修改文件。
- `VolumeLock::acquire` 以 `std::fs::File::try_lock` 独占 `<dataDir>/.solaris-agent.lock`：被其他进程持有时拒绝 `volume-already-open` 409（details `{"constraint":"storage-owner"}`），`close` 释放所有权。
  - 锁属于打开的文件描述，显式 `close`、服务被 drop 或进程异常退出都释放；锁文件保留，不按 PID 或超时猜测失效。
  - F1 的 `session-exists` 拒绝重开行为已被冷重放恢复取代。

- 仅测试构建提供定向故障入口：
  - `Journal::fail_append` 替换单实例 Sink，分别触发 write 与 sync 失败；`Journal::fail_response_body` 复用 response 既有线程局部故障点，并以不可跨线程的 RAII guard 在返回或 panic 时恢复原值。
  - Session 模块内测试由真实 `AgentServer`/Protocol 进入原结果提交，验证 `storage-failed` 收尾及 faulted 下保留 pending/观测/seq；生产路径和公开 API 不增加故障开关。

- 主文本终态的生产者已传入 `responseRef`：
  - interactive 纯文本完成把 `(result, reference)` 交给 `Session::complete_turn`（[`execution/interactive.rs`](../core/execution/interactive.rs)），
  - 完成批在 turn 与 assistant 消息写入 `responseRef` 和 blocks（[`session/interactive/coord.rs`](../session/interactive/coord.rs)）；
  - 调查 assistant 消息同样写入（[`workflow/investigation.rs`](../core/execution/workflow/investigation.rs)）。
  - 实际 direct 缓存引用已由 Session 在原成功批接通，完整逻辑缓存、物理去重与精确续行经父代六 target 52 项和独立 27 项组合验收。
  - 无引用消息（包括任意旧形状）、无 `responseRef` 的旧 turn、其他键、业务 saved/state、自定义深层 messages/requests 以及 user.content 字符串均保持 opaque，不递归检查。
  - 原消息、冻结 payload、显式 turn 与直接缓存 codec 仍以受控真实 Journal fixture 验收；fixture 不代替执行链。
  - 执行链在原完成门传入显式引用与完整 blocks，codec 不推导。
  - 原 request.result 与 attempt.responseRef 的采用由 [Session](../session/README.md) 原提交边界负责。
  - 并发写序列化、attempt 重试归 core/model。
  - 分支历史由 session History 传入 seq 集合及物理上界读取；compaction 是普通业务记录，其解释、采用及投影分别归 records/context/execution，不进入 Journal 的语义职责。

## 文件

文件 | 当前功能

- [`journal.rs`](journal.rs)
  - `Journal`：冷重放与 `records`/`order`/`seq` 重建、
  - 损坏分级、尾行完整判据修复（补 `\n` 保留或截断）、
  - `append`（校验、faulted 守卫、序号、单行序列化、`write_all`+`sync_all`、`upsert` 首插位保置覆盖）、
  - 已提交批次的内存版本与按 id 的版本槽、`snapshot`（按 seq 集合 + until 上界还原每 id 最后物理版本，返回独立克隆）、
  - `versions` / `first_commit_seq`（只走目标 id 的槽；后者只返回序号）、
  - `record_keys` / `materialize`（键序不解码，按 id 把 hydrate 前缀收成逻辑值）、
  - session 填写的有界上界序号列表（最近两个上界，命中共享 `Arc`）、
  - 派生发布与 loop/generation hydrate、
  - `close`、只读 `closed`、`path`/`order` 访问器，
  - 以及变更 id 形状规则（`order` 承载首插键序，为「最新追加记录」读取方提供接纳时间序，与 BTreeMap 字典序无关）；
  - `Sink` trait 是追加写入边界，仅用于注入写入失败验证 faulted。
- [`journal_index.rs`](journal_index.rs)
  - 日志旁 `<stem>.index/`：
  - 不可变生成文件、manifest 四项绑定、分类拒绝表、state digest、原子发布与删除。
  - 不是第二权威，分类失败整份丢弃。
- [`response.rs`](response.rs)
  - 私有 request/attempt/message/turn/payload/cache 正文 codec：
  - 逻辑批与 candidate 纯校验、canonical blocks 内联/内容寻址持久化、摘要/长度与正文形状验证、原消息/payload/turn 身份与完整 metadata 校验、直接缓存原 input 或精确 continuation 同 key 完整成员校验与四阶段还原；
  - 仅跨 input 借 Journal 原只读 snapshot 和 records 纯 timeline，不授权、不反向依赖 core/tool/session、不承载生产引用接线。
  - 原内联测试验证 canonical 大小边界、冷开、版本隔离与故障路径。
- [`response_terminal_tests.rs`](response_terminal_tests.rs)
  - 由 `response.rs` 挂接的内部测试模块：
  - 真实 Journal 验证显式主 completed turn 同批两序（无 assistant 消息与独立 input）、
  - inline/空/混合块、跨批修订与固定旧版本/独立克隆、
  - 300KB Unicode 单正文附件、零查询与 turn 引用追加正文 I/O、
  - 全部原身份/status/stop/output 坏值整批前置拒绝、
  - records/order/versions/bytes 零推进、
  - 完整坏 LF 与 no-LF 尾字节保留、合法大尾修复与撕裂 outer 截断、
  - 旧 opaque 记录、正文失败后小 failed 收尾及原 1MiB 行上限。
- [`response_message_tests.rs`](response_message_tests.rs)
  - 由 `response.rs` 挂接的内部测试模块：
  - 通过真实 Journal API 验证显式 assistant 消息同批两序、跨批修订、旧 CID/版本与独立逻辑快照、300KB Unicode 单正文附件、零查询正文 I/O、纯校验先于附件写入、opaque 边界及完整/撕裂尾行。
- [`response_payload_tests.rs`](response_payload_tests.rs)
  - 由 `response.rs` 挂接的内部测试模块：
  - 真实 Journal 同批两序及 result/history 同时修订、跨 turn/ask 来源、实际原消息与完整 metadata 双层损坏拒绝、固定旧版本/克隆、300KB Unicode 双 payload 共用单正文附件、零查询/引用追加正文 I/O、原 estimator 一致、opaque 边界及坏完整尾/合法尾修复。
- [`response_cache_tests.rs`](response_cache_tests.rs)
  - 由 `response.rs` 挂接的内部测试模块：
  - 真实 Journal 同批两序/跨批/修订、workflow/loop 原 input、无 snapshot 的 `own-input`、精确非连续祖先集合/A4 排除/嵌套 continuation、完整 metadata 与 opaque 边界、300KB 以上 Unicode 单正文附件/版本/零 I/O、坏 LF/no-LF 完整尾、合法尾修复、正文/Journal 故障与原物理行上限。
- [`lock.rs`](lock.rs)
  - `VolumeLock`：数据卷单 owner 生命周期锁（锁文件 + `File::try_lock`；所有权即生存期，`close` 显式释放，drop 亦释放）。

## 共同合同

- [根 openspec](../../../openspec/) · [session-service](../../../openspec/specs/session-service/spec.md)（卷级单进程独占、顺序重放与尾修条款）

[上一级](../README.md)
