# storage：持久存储

`storage/` 是物理数据卷与编码边界：单 session 追加日志（Journal）与数据卷所有权锁（VolumeLock）。session 提交已校验的变更批次，storage 追加并确认写入；打开时沿日志冷重放重建记录。

## 架构位置与职责边界

职责参照 [arch_example/storage](../../../arch_example/storage/README.md)。storage 不执行模型、工具、授权或 session 生命周期策略；记录语义归 [records](../records/README.md)；恢复裁决（哪些输入要收尾、以什么状态收尾）归 [session](../session/README.md)。server 在装配时取得卷所有权（[VolumeLock](lock.rs)），storage 不调度工作。

父模块声明在 crate 根相邻的 [../storage.rs](../storage.rs)，本目录不含 `mod.rs`。

## 当前功能

F2 冷重放与卷锁，加 P0 批的三项持久不变量：

- 每批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`；序号由 Journal 自增，`write_all` + `sync_all` 成功后才递增并更新 `records`/`order`（与冷重放得到同一投影）。
- 已提交批次另维护同一份不可变物理版本索引（内存中的 seq → 批内 `(id, value)` 克隆，不落第二份文件、不做数据库或兼容迁移）：`snapshot(seqs, until_seq)` 按批次顺序对选中 seq 且不晚于上界的 changes 做 upsert，返回每个 id 在该范围内最后一次写入的独立 JSON 值。`seqs = None` 表示全部、空集合表示空快照，`until_seq = None` 表示当前 `seq`；`null` 与其它值同样参与覆盖，不表示删除。索引只在 append 写入并落盘成功、或冷重放（含完整尾修）确认批次后发布；write/fsync 失败与 `record-too-large` 拒绝不向当前索引发布版本（fsync 失败仍可能已在文件中留下完整行，由下次冷重放按日志事实裁决）。
- 变更 id 只校验非空、ASCII 字母数字起始，后续允许 ASCII 字母数字与 `-`/`_`/`.`/`:`，并保持批内 id 唯一；内部键不设字符数上限，也不解释 input、rewind 等业务前缀，公开身份长度由 session 入口校验，记录命名空间不缩短公开 requestId 范围。非 JSON 值拒绝（`invalid-json`），序列化整行超 1MiB 拒绝（`record-too-large` 413，键与值均计入，工具证据与原始参数超限内容走 artifact 文件只留引用），读写失败转 `storage-failed` 503。
- `Journal::path()` 暴露日志文件路径：session 由它派生自己的 `<sessionId>.artifacts/` 工具证据目录（F5）；storage 本身不管理 artifact 生命周期。
- **faulted 不变量**：一次 `write_all`/`sync_all` 失败即把日志置为 faulted，之后每次 `append` 都以 `storage-failed` 503 拒绝，不重试、不继续追加；坏写不递增 `seq`、不提交记录，因此不会出现"部分写入被后续批次接上"的日志。
- 目录自动创建；`close()` 关闭追加句柄，之后追加返回 `session-closed` 503（`File` 的 drop 关闭句柄，std 无法回报 close 错误）。
- 打开即冷重放：逐行 JSON 解析 + `version`/`seq` 形状与从 1 连续校验 + 变更形状校验，重建 `records`（变更 id → 最新 value）、`order`（首插键序：重放序即文件序，覆盖不改位）与 `seq`；没有有效初始化记录的日志由 session 判为 `corrupt-session`。
- 尾行分级修复：没有换行结尾的尾字节先按**下一批的完整判据**解析（JSON 解析 + `version`/`seq`/`changes` 形状校验）。成立说明写入已完成、只缺终止符，于是补 `\n` 并落盘、按原批次重放保留（已提交终态不会被丢弃或重跑）；否则是撕裂写入，按最后一个完整行截断重写。完整区域内任何坏行（中间坏行、`seq` 不连续、形状不符、UTF-8 解码失败）拒绝为 `corrupt-session` 503 且不修改文件。
- `VolumeLock::acquire` 以 `std::fs::File::try_lock` 独占 `<dataDir>/.solaris-agent.lock`：被其他进程持有时拒绝 `volume-already-open` 409（details `{"constraint":"storage-owner"}`），`close` 释放所有权。锁属于打开的文件描述，显式 `close`、服务被 drop 或进程异常退出都释放；锁文件保留，不按 PID 或超时猜测失效。F1 的 `session-exists` 拒绝重开行为已被冷重放恢复取代。

未实现：并发写序列化（attempt 重试归 core/model）。分支历史由 session History 传入 seq 集合及物理上界读取；compaction 是普通业务记录，其解释、采用及投影分别归 records/context/execution，不进入 Journal 的语义职责。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`journal.rs`](journal.rs) | `Journal`：冷重放与 `records`/`order`/`seq` 重建、损坏分级、尾行完整判据修复（补 `\n` 保留或截断）、`append`（校验、faulted 守卫、序号、单行序列化、`write_all`+`sync_all`、`upsert` 首插位保置覆盖）、已提交批次的内存版本索引与 `snapshot`（按 seq 集合 + until 上界还原每 id 最后物理版本，返回独立克隆）、`close`、`path`/`order` 访问器，以及变更 id 形状规则（`order` 承载首插键序，为「最新追加记录」读取方提供接纳时间序，与 BTreeMap 字典序无关）；`Sink` trait 是追加写入边界，仅用于注入写入失败验证 faulted。 |
| [`lock.rs`](lock.rs) | `VolumeLock`：数据卷单 owner 生命周期锁（锁文件 + `File::try_lock`；所有权即生存期，`close` 显式释放，drop 亦释放）。 |

## 共同合同

- [根 openspec](../../../openspec/) · [session-service](../../../openspec/specs/session-service/spec.md)（卷级单进程独占、顺序重放与尾修条款）

[上一级](../README.md)
