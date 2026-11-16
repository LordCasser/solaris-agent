# storage:持久存储

## 用途:

物理数据卷与编码边界:单 session 追加日志(Journal,冷重放/损坏分级/尾修)、卷级单写者锁(VolumeLock)、顺序重放恢复。

## 架构位置与职责边界:

- session 提交已校验的变更批次,storage 追加(write+flush+fsync)并确认完整写入后 session 才发布新快照;打开时沿日志冷重放重建 records。
  - 不执行模型、工具、授权或 session 生命周期策略;server 持有卷级单进程锁([VolumeLock](lock.py)),storage 不调度工作。
  - 工具证据 artifact 文件由 [core/tool/evidence](../core/tool/README.md) 写读(session 级 `<sessionId>.artifacts/` 目录,内容寻址命名),storage 不拥有其语义。
  - 职责详情见 [arch_example/storage](../../../../arch_example/storage/README.md)。

## 当前功能:

- 已实现 JSONL Journal——每提交批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`;
  - 变更 id 形状与批内去重校验(非空字符串、ASCII 字母数字起始,后续仅 `[A-Za-z0-9_.:-]`,无独立长度上限;公开 requestId 的 128 字符上限归入口校验,内部命名空间不缩短该范围)、
  - 非 JSON 值拒绝(invalid-json)、
  - 1MiB 单行上限、
  - 目录自动创建、
  - 单写者句柄复用与 `close()`(关闭后追加返回 session-closed 503)，
  - 只读 `Journal.closed` 暴露原句柄是否已关闭，
  - 供 Session 读取入口核对生命周期。
  - 打开默认冷重放:逐行 `json.loads` + version/seq 连续校验(从 1 递增)+ 变更形状校验,重建 `records`(id→最新 value)与 `seq`;同时把该批逻辑值解析一次放进按 id 的版本索引(提交序号 + 已解析值,不保留第二份 JSON 文本)。
  - loop / generation 在派生 manifest 通过完整校验时不重放已发布前缀,按记录从摘要核对过的日志字节按需物化;interactive / workflow 以及任何被废弃的 sidecar 仍整段 dense 重放。
  - JSONL 仍是唯一权威。
  - `Journal.versions(identifier, *, until_seq=None)` 供内部受信调用按 seq 升序枚举单个 record 在固定物理上界内的每次已提交写入,缺失 id 返回空列表;省略上界时捕获当前 `seq`,只走该 id 的版本槽并复制值,不再 `json.loads`,无 I/O、回调或状态修改。
  - `Journal.first_commit_seq(identifier, *, until_seq=None)` 只返回该 id 在上界内的首次提交序号,不复制 value、不扫描其他 id,不认识 `input:`/round/workflow,也不从包入口导出。
  - `Journal.snapshot(*, seqs=None, until_seq=None)` 按已提交 seq 集合与物理上界取每个 id 在该范围内最后一次 upsert,`null` 仍作为当前值保留;当前末端上界直接取每个 id 的最新缓存值,不回头扫描更早版本,过滤或更早上界仍在该 id 的版本里查找。
  - 返回的 dict 与其中的可变值都是本次调用的副本,不受原 changes、`records`、内部索引或其他 snapshot 返回值后续修改影响。
  - 重复读取不再重解析已发布的值;校验仍只在打开和 append,读路径消费已发布数据。
  - 索引只由完整冷重放/成功落盘的 append 构造,追加后新读取能看见新批次,完整尾批修复计入、撕裂尾截断不计入,拒写与 faulted 不发布;
  - 损坏分级——末行无换行符时先按完整批次判据(`json.loads` 成功 + version/seq/changes 形状合法 = 内容完整)尝试保留:解析成功则补写换行并 fsync 落盘保留该记录,解析失败才按截断重写尾修(fsync);
  - 完整区域内任何坏行(含中间坏行、UTF-8 解码失败)拒绝为 corrupt-session 503 且不改文件。
  - 每批 append 经 write+flush+os.fsync 落盘;write/flush/fsync 任一 OSError 即置 faulted 并抛 storage-failed 503——faulted 后任何 append 直接 storage-failed 拒绝(不重试、不继续),`seq` 仅在成功落盘后递增,坏写不占用 seq。
  - 已实现 VolumeLock:`.solaris-agent.lock` + fcntl flock(独占、非阻塞,POSIX),被他进程持有时拒绝 volume-already-open 409(details `{"constraint":"storage-owner"}`),close 释放锁。
  - F1 的 session-exists 拒绝重开行为已被冷重放恢复取代。
  - 本层仍不序列化并发 append（单写者；attempt 重试在 core/model）。
  - timeline 的 branch/node/turn 查询与接纳在 records/session。
  - F10 压缩记录是 execution 写入的普通 journal 变更，本层无单独压缩格式。
  - 运行中写入故障后的内存快照失效跟踪仍未实现（faulted 仅拒绝后续写入）。

## 响应正文与显式消息引用：

- 真实 Journal 编码原 `request:<ref>.result={text,blocks,stop}`、显式携带 `responseRef` 的 succeeded attempt 及 assistant 消息。
  - `response.py` 校验 text 为所有 text block 顺序拼接，保留 text/reasoning 原顺序、空块及 Unicode；新引用 attempt 必须同时携带完全一致的 text、blocks、stop，引用只能指向其键所属原 request，编号必须与键一致。
  - 物理 request 省去可派生的 text；
  - `{"blocks":blocks}` 的紧凑 UTF-8 JSON ≤8192 字节时内联，超过时先持久化并 fsync `<stem>.artifacts/<sha256>.json`，再以 request 同层私有 `resultBody:{artifactRef,bytes}` 保存 mandatory body，result 仅留 stop。
  - 物理引用 attempt 省 text/blocks，保留 stop 与其他元数据。
  - 已有 hash 文件须核对摘要、长度并 fsync；正文写入和目录项持久化先于 Journal fsync，正文失败返回 storage-failed 且 Journal 仍可小批失败收尾，孤立附件不被恢复收养。
  - 正文附件不属于工具 ownedRef。

- 显式 `message:<CID>:<index>` 引用只接受 assistant；逻辑 content/blocks 必须存在且与原 result 完全相同，不合成旧 blocks。
  - 消息键按最后一个冒号解析非负安全整数 index，核对 value.index；
  - 原 answer request 的 owner.turnId/submissionId/conversationKey 必须为非空字符串，
  - 消息 turnId 与 owner 相同，
  - 可选 requestId 与 submissionId 相同，
  - historySource 的 conversationKey 与 owner 相同、conversationId 与键 CID 相同。
  - 这里只核保存身份，不重建 timeline/owner 图，也不要求恢复后 latest conversation 的 CID 仍相同。
  - 物理消息仅省 content/blocks，保留工具声明、callRef、createdAt 和其他原 metadata；无引用消息保持 opaque 原值。

- 冻结 `request.messages` 数组第一层的显式引用同样只接受 assistant。
  - 以新 request 保存的 historySource CID 与嵌套 index 定位完整 candidate 中的原消息，复用上述原 answer/owner/source 身份校验；
  - 新来源的 key/CID 必须与原被指 request 的来源相同，嵌套项的 ref、原 turnId、可选 requestId、工具配对及其他 metadata 须逐值匹配原消息。
  - 此处 metadata 使用递归 JSON 值相等：对象键集合相同、数组按原序比较，boolean 与 number 区分，JSON number 的 `1` 与 `1.0` 相同；只用于该显式原消息 metadata 及下述继承缓存条目对照，不扫描其他业务 JSON。
  - content/blocks 须精确匹配 canonical result。
  - 新 owner 可以属于下一 turn，ask 的 owner 可属于发送方而来源为目标；不查询 latest conversation 镜像来补旧 CID。
  - 物理嵌套项仅省 content/blocks；无引用旧项、任意业务 JSON 与摘要字符串保持原表示，不递归扫描。

- 显式 `turn:<turnId>` 引用只接受主 conversation 的 completed 纯文本终态。
  - 键必须与非空 turnId 一致；
  - 原 request 须为 purpose=answer，
  - owner 的非空 turnId/submissionId 分别与终态 turnId/requestId 相同，
  - owner.conversationKey 与 historySource.conversationKey 均为 `conversation:main`，
  - 保存的 source CID 必须合法而不向 latest conversation 查询替换。
  - 原 result.stop 必须为 stop，逻辑 output 必须为与 result.text 相等的字符串；物理值仅省 output，保留时间及所有其他 metadata，冷重放恢复完整 output。
  - 没有显式引用的旧 turn 保持 opaque；不因文本相等认领业务 output、end、readOutput、child 或 workflow。

- 显式 `workflow.requests[key].responseRef` 只在 `workflow` 键的第一层 requests 条目解释；无引用旧条目及 state、saved、candidate、其他业务 JSON 保持 opaque，不补字段。
  - 逻辑条目须为 completed 且 text 与 canonical result.text 精确相同，原 result.stop 为 stop；
  - 原 request 的键／可选 requestRef 一致，purpose=answer，workflow 的 origin=investigation、loop 的 origin=loop-round，owner.submissionId 非空且不得出现 turnId/conversationKey（包括 null）。
  - checkpoint.inputRef 必须指向同 requestId 的 input；loop 的 input.round 与 checkpoint.round 须为相同的正安全整数，不向最新调度记录借值。

- 缓存原 owner 等于 inputRef 时不查询历史；否则当前 input 必须有明确 continuation.requestId/head 与 branchId，branch.baseHead 必须等于所选 head。
  - codec 单向复用 `records.timeline.checked_timeline/visible`，以该精确路径的节点 seq 集合及 head.seq 调用 Journal 传入的只读 `snapshot`；只读此前已发布的不可变逻辑版本，不按连续区间取值，不用 mutable records 当历史，不新增账本。
  - 所选 source checkpoint 的 inputRef 与原 input.requestId 须等于 continuation.requestId，同一 stable key 的完整条目按上述 JSON 类型规则相等；支持嵌套 continuation，不递归追查已经由原批验证的 source owner。
  - 物理显式缓存只省 text，保留 ref、status 与全部 metadata；冷重放最后从 canonical result 恢复 text，再核完整条目。
  - 完整物理引用残留 text（包括 null）或继承不符均报 corrupt-session/503。

- 同批引用与 request 的先后顺序无关；编码先校完整 candidate（此前 records 与本批全部 changes），再写附件。
  - 重放先在临时候选中还原 canonical request，再还原 attempt 与原 message 并将完整消息加入 candidate，随后还原变化 request 的嵌套引用及显式 turn.output，最后恢复与核对 workflow 缓存；一个 request 同时有 result 与 messages 时两者均处理。
  - Journal 在原三处 encode/decode 调用中显式传入 bound snapshot，candidate 不加入历史索引，只有本批验证与落盘成功后才发布。
  - 最后按原 changes 顺序发布，不改变首次插入顺序。
  - encode 不修改 changes/已提交 records，live records 仍沿现有镜像身份协议；历史版本与 snapshot 保留独立完整逻辑 JSON，读取和仅缓存修订无正文 I/O。
  - 完整 JSON 尾批先校正文及引用身份，物理原消息或嵌套引用仍携 content/blocks、物理显式 turn 仍携 output 也视为损坏；缺失、摘要/长度、UTF-8/JSON/blocks 或错引用损坏均为 corrupt-session 且不截尾；撕裂 JSON 尾仍按原规则修复。
  - 单行 1MiB 约束按物理 UTF-8 字节计算，无 result 的旧记录与无引用 attempt 不变。
  - 本增量不编码 input 终态，不接直接采样缓存、主回答或消息生产者，也不承担 Session 的采用或受控 response reader；
  - 缓存 codec 的合成 Journal 验收不代表公开 WorkflowContext.request 链完成，设计范围见[原响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)。

## 文件

- `__init__.py`:包入口,再导出 Journal/VolumeLock。
- `journal.py`:追加式 JSONL 日志——冷重放与按提交 seq 构建的已解析版本索引(读路径不重解析)、
  - 固定 seq 集合/物理上界快照、
  - 单 record 固定上界的已提交版本枚举、
  - `first_commit_seq` 只返回上界内首次提交序号且不复制 value、
  - 测试用读计数(未开启时不分配)、
  - 损坏分级与尾修(内容完整尾行补换行保留,撕裂尾行截断)、
  - fsync 批次追加、
  - 写故障 faulted 拒绝后续 append、
  - `closed` 只读生命周期属性与关闭。
  - loop / generation 的已校验前缀走 hydrate:`records` 在恢复窗口按物理值迭代,公开读按行摘要与 value digest 物化,不一致则整份回退 dense。
  - `request_forced_publication()` 只武装下一次提交(rewind 在四记录批次之前调用,幂等 replay 不调用)。
  - `close()` 在仍持有句柄时发布未发布尾;日志含 `deleted` 时同时删掉 `<stem>.index/`,避免同 id 重建继承旧派生。
- `journal_index.py`:可重建的 `<stem>.index/`(内容寻址 `g/<sha256>.idx` + 唯一替换的 `manifest.json`)。
  - 发布顺序是代文件写+fsync、目录 fsync、`manifest.json.tmp` fsync、同目录原子改名、目录 fsync,再清理无引用代文件。
  - 阈值是未发布字节 ≥1MiB 或未发布批 ≥128。
  - manifest 绑定会话身份、物理前沿、索引身份和 `journal-dense-v1` 状态折叠;不写 inode。
  - 分类失败整份废弃。
  - 不从包入口导出。
- `response.py`：内部 request.result canonical 正文、显式 succeeded attempt、原 assistant 消息、冻结 request.messages、主 completed turn 与直接 workflow.requests 缓存引用 codec；
  - 正文内容寻址、先持久化和完整性核对、原消息/source 身份校验、缓存当前 input 与精确 continuation 同 key 成员核对、批内顺序无关恢复；
  - 只单向使用 records 的纯 timeline 解释及 Journal 提供的只读逻辑 snapshot，不解释执行、授权或 Session。
- `lock.py`:数据卷单写者生命周期锁(锁文件 + fcntl flock,单进程最简,POSIX)。

## 共同合同:

[根 openspec](../../../../openspec/) · [session-service](../../../../openspec/specs/session-service/spec.md)(数据卷单进程独占、恢复扫描条款)
