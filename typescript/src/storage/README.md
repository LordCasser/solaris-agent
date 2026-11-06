# storage:持久存储

storage 拥有物理数据卷和编码边界:把 session 提交的已校验批次追加到 Journal,确认完整写入后才让 session 发布新快照;打开时沿日志冷重放重建记录,并按损坏分级做尾修或拒绝;卷级单写者所有权由 VolumeLock 承载。大型响应与工具证据的不可变附件及内容寻址索引归后续特性。

## 架构位置与职责边界

提交内容由 [session](../session/README.md) 校验,[records](../records/README.md) 解释已写入字节的含义;storage 只负责落盘、读取与打开时重放,不执行模型、工具、授权或 session 生命周期策略。冷读与恢复修尾是不同操作:只读查询固定在完整提交边界,不截尾不补写;写入结果不明时由 session 停止派发,重开后再据文件判定提交事实。server 在装配时取得 VolumeLock 并持有至 [close](../server/README.md),storage 自身不调度工作。

扩展阅读:[arch_example/storage/README.md](../../../arch_example/storage/README.md);共同合同:[session-service](../../../openspec/specs/session-service/spec.md)。

## 当前能力

JSONL Journal 已实现:每提交批 append 一行 `{"version":1,"seq":n,"changes":[{"id","value"},...]}`;变更 id 形状(`^[A-Za-z0-9][A-Za-z0-9_.:-]*$`,禁止 `.`/`..`,无独立总长上限)与批内 id 去重校验、序列化失败拒绝(invalid-json,含非有限数字)、1MiB 单行上限(record-too-large 413)、目录自动创建。写路径为持久追加句柄:每批 write(补齐到整行)+ `fs.fsyncSync` 落盘后 `records` 才更新、seq 才递增——`records`(id→最新 value)由打开时的冷重放重建,并由每次成功提交保持为当前状态(与 python Journal 一致,消费方如"停止未确认 attempt"的回查在活动会话上也成立);写或 fsync 失败为 storage-failed 503 且 journal 置为 faulted——此后每次 append 一律拒绝 storage-failed 503,不重试也不续写;`close()` 后追加返回 session-closed 503。打开即冷重放:逐行 JSON parse + version/seq 连续校验(从 1 递增)+ 变更形状校验,重建 `records`(id→最新 value)与 `seq`;损坏分级——完整区域内任何坏行(含中间坏行、UTF-8 解码失败)拒绝为 corrupt-session 503 且不改文件;无换行结尾的尾字节先按完整批次判据修复:能解析为下一序号且形状完整的批次视为已提交,补写换行(持久化终止符)并纳入重放,其余残缺尾字节按截断重写尾修(ftruncate + fsync)。F1 的 session-exists 拒绝重开行为已被冷重放恢复取代(0.x 有意移除)。VolumeLock 已实现(P0-1 起为 OS 回收形态):`.solaris-agent.lock` 是卷内的 SQLite 数据库文件,所有权即其上打开的 `BEGIN EXCLUSIVE` 事务(node:sqlite,engines>=24 内置)——进程终止(含 SIGKILL)时 OS 关闭文件描述符并释放事务,崩溃 owner 不遗留陈旧锁;SQLite 文件锁按进程生效,同进程重复取得由 real-path owners 集合拒绝;他进程持有时 busy/locked → volume-already-open 409(details `{"constraint":"storage-owner"}`),close 时 ROLLBACK+close 释放所有权(数据库文件可保留,存在性不代表持有)。不提供跨机锁承诺。未实现:并发写序列化(attempt 重试归 core/model)、artifact 存储、timeline 分支可达路径派生与 session 读取接线、压缩记录的提交接线(形状与重放校验已在 [core/context/compaction.ts](../core/context/compaction.ts),写入归 F10-2)。`Journal.snapshot({seqs, untilSeq})` 按文件顺序重放已提交物理批次的选定集合与上界,同一 id 取所选范围内最后一个值;`seqs` 省略表示全部,空集合表示空快照,两项同时提供时取交集。它维护私有的序列化批次行索引,不改 JSONL 格式或当前 `records`/`seq`;每次快照从索引解析独立 JSON 值,快照值不与 append 参数、当前 `records` 或其它快照共享可变 JSON。只有 fsync 成功后才发布 live 索引;冷重放及完整尾修纳入索引,残尾截断不纳入。

公开 requestId 的 1..128 字符限制由 [session/input.ts](../session/input.ts) 承担;Journal 不解释 `input`/`rewind` 等前缀,按原 id 字面值编码,内部命名空间不缩短公开长度额度,键与值共同受现有 1MiB 整行上限约束。

## 文件

- `journal.ts`:`Change` 类型与 `Journal`(冷重放、损坏分级、尾修——完整尾批保留/残缺截断、faulted 拒绝、fsync 批次追加、按物理提交集合及 untilSeq 还原独立 snapshot、关闭),私有序列化批次索引与 `MAX_RECORD_BYTES` 上限常量。
- `lock.ts`:`VolumeLock`(数据卷单写者生命周期锁,SQLite `BEGIN EXCLUSIVE` 事务形态,OS 随进程回收;同进程 owners 集合防重复取得)。

上一级:[TypeScript README](../../README.md)
