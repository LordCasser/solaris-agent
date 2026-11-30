# T6 实施指南：journal 持久化派生索引 + 前沿尾部重放

分析日期：2026-11-14，证据读到 2026-11-15 真实 ori5 样本对照（23,100,312B / 1,525 批 / 53 项，宿主负载 18–30 下冷开+首整页由修复前 151,587.7ms 降至 133.7ms、热读 1.574–2.092ms、追加再读 51.7ms，含 4 个正文 artifact 共约 64KB）。本文是实施指南，不是 change，不改代码、不改合同。代号 T6（journal 持久化派生索引与前沿尾部重放）沿用 2026-11-13 wedge 修复任务划分与 [差距清单](grow-resume-final-gaps-2026-11-14.md)。

裁决先说：**现在不写索引代码，等下面的冷开协议给出绝对预算越界。** 热路径事故已经闭合。代码证明冷开仍随 journal 总长增长，但现有绝对数字没有越过重启预算。指南后半是触发之后必须一次做对的形状，避免 Grow 第一版漏掉 rewind、第二版再补的弯路。

## 1. 原则如何约束本指南

每条决策只服务这些原则，并写明它不许破的那一条。

| 原则 | 出处 | 对本指南的约束 |
| --- | --- | --- |
| 最小闭环 | 根 `AGENTS.md` | 不因「代码是 O(S)」就加第二套持久状态、新依赖或假设性兼容层。未越过预算不立项。 |
| 权威只有日志 | `docs/design/runtime/04-storage.md` §4.1–4.5；`16-timeline-branches.md` §16.1 | 索引是派生物。可删、可重建。失配回退今天的全量重放，禁止部分权威。 |
| 索引读取等价于固定历史 | `openspec/specs/timeline-branches/spec.md`「索引读取等价于固定历史版本」（MAY） | 允许派生索引，但不许用它改变 rewind、游标、损坏判定的成功语义。 |
| 公开行为才进根合同 | 根 `AGENTS.md` | 索引文件格式是语言内部。把「历史正文何时报损坏」从打开挪到消费，是可观察语义，要先改根设计再三语言验收。 |
| 版本冻结在 0.1.0 | 根 `README.md`、根 `AGENTS.md` | 首次正式发布前不递增包版本、schema 版本、JSONL `version`。索引格式版本是语言内部字段，不进根 schema 表。 |
| 对抗性验证 | 根 `AGENTS.md` | 发布两侧崩溃、torn tail、ACK 丢失、同长度改写、句柄重开、rewind 停在 manifest 之前，都要变成测试，不能只测变快。 |
| 文档三层 | 根 `AGENTS.md`、`docs/README.md` | 触发后：根设计只改「何时校验正文」这句可观察语义；文件名与索引编码写语言 change 和模块 README。本文不是其中任何一层的现状说明。 |
| 不照搬 Grow | `docs/README.md`「证据如何读」；`16` §16.7 | 只借机制：cut、manifest、尾部重放、转换边界发布。不借 redb、presentation/domain 双流、inode、后台抢租约、UI 线程。 |

设计师原则（本仓库已采纳的表述，见 [resume 研究](../research/grow/resume-working-state.md) 开篇）：持久化的只能是派生物，权威只能是日志。现场是「已发布索引 + 未发布尾部」，恢复有界；历史留在 journal 里，按需读。读路径成本要和 journal 总长脱开，但不为 Solaris 再加一份持久现场状态文件。

## 2. 现状（源码事实）

行号以本次阅读的工作区为准。交接文档里的旧行号有漂移，下面只用当前文件。

### 2.1 冷开仍是整文件重放

TypeScript `Journal` 构造即 `load()`：整文件 `readFileSync`，最后一个换行之前整段解码成一个字符串，按行 `JSON.parse`，再 `hydrate` → `publish`（`typescript/src/storage/journal.ts:95-134`、`:176-203`）。Python 同样 `read_bytes` + 整段 `decode`（`python/src/solaris_agent/storage/journal.py:84-115`）。Rust 同样 `fs::read` + `from_utf8` + 按行解码（`rust/src/storage/journal.rs:380-411`）。

已落地的内存索引不改变这件事：

- `batches` 与 `versionsById` 在 `remember` 时写入，冷开是新实例，基座为空（`journal.ts:84-89`、`:188-203`）。`sharedSnapshot` 的注释写明尾修后的新 journal 不继承基座（`journal.ts:241-251`）。
- `snapshot` 仍从 seq 1 走到上界；`versions` / `firstCommitSeq` 只缩短**热**查找（`journal.ts:225-324`）。
- 打开会话是 `new Journal(path)` 然后 `Session.restore`（`typescript/src/server/agentServer.ts:502-526`）。`listSessions` 对每个冷文件再构造一次 Journal，投影完就关闭（`agentServer.ts:569-580`、`:814-829`）。

因此：**冷开成本与 journal 总长耦合是源码事实，不是待测量的猜想。** 测量要回答的是这段耦合的绝对值有没有越过预算，以及时间花在解析、正文还是恢复校验。

### 2.2 冷开必需集包含全部历史大响应正文

`INLINE_BODY_BYTES = 8192`（`typescript/src/storage/newresponse.ts:11`）。`decodeResponses` 在水合时对每个带 `resultBody` 的 `request:` 同步 `readBody`：读 artifact、对长度和 sha256、再 `JSON.parse`（`newresponse.ts:270-284`、`:347-359`）。Python `response.decode`（`python/src/solaris_agent/storage/response.py:444-458`）和 Rust `response::decode`（`rust/src/storage/response.rs:123-157`）同形。

这与设计不一致。§4.3 写的是：不依赖正文的统计不加载附件，也不能据此宣称附件完整（`docs/design/runtime/04-storage.md` §4.3）。实现把历史响应正文做成了打开前提。交接文档把 20.8MB journal 上 554MB / 568ms 的冷读记为单路证据；2026-11-15 的 ori5 真实 journal（23,100,312 字节）只有 4 个 artifact、共 64KB。两份证据不能合成「生产冷开已经是正文 I/O」。

`Session.restore` 还会扫全部 `input:` 做接纳（`typescript/src/session/session.ts:614-672`）。输入条数通常远小于批次数，但这是打开时的必需集，不是页读取。

### 2.3 热路径已经不该再被当成 T6 的证据

交接 2026-11-15：同一份真实 journal，修复前「冷开 + 首次整页」151,587.7ms，当前 133.7ms；热读约 1.6–2.1ms。修复前的分钟级是 `listInputs` 的 O(N²·S)（事故报告 §5），不是「打开文件本身要两分半」。用 151s 证明 T6 已经该做，是把热路径回归算进冷开。

`listInputs` 的游标合同仍是固定页：`untilCommit` + `nextPosition`，字段表在 `typescript/src/session/inputList.ts:14-15`。`admittedRequestIds` 按出生序切片，重复上界不再扫全表（`typescript/src/session/inputs.ts:374-384`）。T6 不得改这个合同。

### 2.4 分支读仍是每次按 seq 集合过滤

`captureHistory` 每次 `checkedTimeline(session.journal.records)`，再 `snapshot({ seqs, untilSeq })`（`typescript/src/session/history.ts:106-126`）。`visible` 的可见性是节点 seq **集合**，不是窗口（`typescript/src/records/timeline.ts:365-398`）。`sharedSnapshot` 明确不接受 `seqs`（`journal.ts:241-244`），所以 interactive/workflow 的历史读用不上前缀共享。

交接里的 N2 实测（合成，B=1351）：`messages` 中位 11.20ms 里约 93% 是这次深克隆，`checkedTimeline` 0.33ms，`readHistory` 约 1.06ms。三处「每次重建」不是那次读的主体。`safePoints` 的 point×chain 二次项已在后续提交收掉，与 T6 无关。

rewind 本身是一次提交：冻结旧 `branch:`、新建 `branch:`、写 `current`、写回执（`typescript/src/session/timeline.ts:465-491`）。没有单独的 node 记录；新分支的 head 仍是截点 node。当前标记在同一条 journal 里，设计明确不另写 sidecar（`docs/design/runtime/16-timeline-branches.md` §16.3）。

### 2.5 合同已经允许什么、还没做什么

§16.1 写明：重开仍要读完整 JSONL 并重建索引；本增量不增加磁盘索引；整份记录索引和完整校验不会因为消息索引变快而消失；启动优化另列债务（`16-timeline-branches.md` §16.1 末段）。timeline-branches 的 MAY 条款要求：索引只发布完整提交，能从日志重建，缺前驱仍是损坏，候选索引不得在写入失败时可见（`openspec/specs/timeline-branches/spec.md` 对应 Requirement）。

§4.5 的恢复顺序是：卷锁、逐 session 重放、输入/turn/工具配对/父子/停止批次、配置与授权、然后才 resume。索引丢失不能丢工作，索引过期不能造成重复执行（`04-storage.md` §4.5）。§4.6 的备份是停服复制全卷。卷锁在任何 Journal 打开之前获取；第二进程 409；不按 PID 接管。

JSONL 行内 `version` 当前必须为 1（`journal.ts:56-57`）。这是语言内部记录格式，不是根 schema 版本（根 `README.md` 的版本表）。

## 3. Grow 里要借的机制，以及明确不借的

来源是 Grow 归档 change，不是 Solaris 合同。

借：

- 写顺序是 canonical 字节，然后索引，然后 manifest。未发布尾部有上界。阈值是新 journal 数据满 1 MiB 再推进 manifest（`resume-from-working-state/design.md`「Commit and recovery boundaries」与「First disk-backed slice」）。
- manifest 绑的是 session、已验证物理前沿、索引文件身份。失配不得给出空或部分权威（同文 Adversarial findings 与 Approach 第 2 步）。
- 同长度但 mtime 不符，不能当成纯追加，回到全量校验（同文 Increment status，关于 modification stamp 的那一段）。
- 索引行只存引用和 digest，不拥有正文副本（研究文档 §4 对 design 的提炼，与 Grow design「No index row owns a copy of response text」一致）。
- 历史采样体移出冷开折叠：发布时验形状，字节在消费或全量审计时验；执行仍要用的 blob 保持同步验（`design.md`「Executable checkpoint implementation」采样审计段）。Solaris 的对应物是 `resultBody`，不是 Grow 的 sampling audit 文件树。
- rewind / 投影的验证结果必须进同一次 generation。漏掉时，旧索引会退回 dense 分支重读：`session.load_light` 中位 2,713ms → 45ms，旧页 RPC 1,259ms → 至多 1.38ms（`index-transformed-session-branches/verification.md` 第一组数字；proposal 的 Why 说明 2.6.13 的工作态发布绕过了 rewind）。
- 转换提交和 manifest 替换之间进程停止：下一次打开做一次 canonical 修复，修完后的重开必须有界（`index-transformed-session-branches/design.md` Commit boundary）。
- 无索引直开要单独测量。Grow 对约 524MB 旧 journal 的直开探针约 5s 量级，且写明与已发布路径分开（`verification.md` 524,298,752 字节那段）。研究文档记录的更早直开约 26s，口径不同，引用时不要混成一个数字。
- 崩溃测试是进程退出，不是断电。Grow verification 写明不模拟掉电。Solaris §4.3 同样不把进程恢复测试当成断电保证。T6 不提高这条保证。

不借：

- inode。Grow manifest 绑源 inode，是因为本地文件可能被换成另一个 inode。Solaris 备份是停服复制全卷（§4.6），复制后 inode 必变，内容可以仍然一致。用 inode 会把一次正确的恢复判成失配，迫使每次还原都全量重放。单写者的等价物是卷锁 + 句柄表（§4.6，`agentServer.ts` 的 `sessions` Map），不是 inode。
- redb / 把索引放进现有 SQLite。卷锁已经用 SQLite（研究文档 §5）。索引再占一个库，是新的恢复边界。最小闭环用不可变生成文件 + 小 manifest。
- presentation/domain 双流、Sideband、ACP、scrollback、Ctrl+D。Solaris 没有这些对象。
- 第二份 working-state checkpoint 文件。Grow 用它服务交互进程退出。Solaris 冷开收益若成立，应由派生索引覆盖。§4.5 禁止索引过期造成重复执行；多一份可执行现场会直接碰到这条。
- 后台迁移工人在取 writer lease **之前**写索引。见 §8 对 G6 的分歧。Solaris 没有第二个写者，§4.6 禁止第二进程修卷。

## 4. 触发评估协议

协议本身现在就可以跑，不需要改产品代码。它是立项门，不是 T6 的实现任务。

### 4.1 夹具

两套形状分开报，禁止取平均。

**形状 R（生产记录形状）。** 以交接 2026-11-15 的 ori5 `macro-hourly` journal 为锚：23,100,312 字节，打开时连同 `.artifacts/`。channel、principal、配置、模型按该 journal 装配。binding 哈希漂移只进视图、不阻读，这是交接已写明的事实。此文件不进仓库。B 取这份真实前缀；2B 不得把文件字节复制一遍（seq 会断，打开应报 `corrupt-session`）。2B 用同一写入器在公共前缀之后继续追加已闭合批次，直到字节数约翻倍，然后接一段**两边相同**的未收尾尾部（建议 2 个完整批次，内容跨尺寸只保留 seq 差异）。N（已接纳 input）在 B 与 2B 保持同一数量级，避免把 input 数和字节数缠在一起。

**形状 H（正文形状）。** 同一生成器，但多数模型结果大于 8KB，从而走 `resultBody`。用它测量 N1，不用它代替形状 R。交接里 554MB/568ms 是这种形状的单路证据，不是 ori5 样本。

公共前缀、同一写入器、分别查各自末端：这是交接里 B/2B 五项里的第 1 项。两边查同一个旧上界会漏掉「打开成本随新前缀增长」。

### 4.2 端点定义到 API 返回

进程内已有 `AgentServer`，授权回调固定立即允许。每个端点单独计时，从调用进入到调用返回：

| 端点 | 调用 | 不许含 |
| --- | --- | --- |
| E1 | `openSession` 返回 | 随后的 `listInputs` / `recover` |
| E2 | 该句柄上 `listInputs({ limit: 50 })` 返回 | E1 |
| E3 | 若该 channel 有消息页：`messages({ limit: 50 })` 返回 | E1 |
| E4 | `listSessions` 返回（目录里只有这个冷 session） | 其它 session |

2026-11-15 的 133.7ms 是 E1+E2 合在一起的数。它能证明热路径修复有效，**不能**当作 E1。

分段（探针内计时，不必进产品指标）：

| 段 | 区间 |
| --- | --- |
| S1 | `readFileSync` / `read_bytes` / `fs::read` 返回 |
| S2 | 行解码与 `JSON.parse` / `json.loads` / `serde` |
| S3 | `decodeResponses` / `response.decode`，并单计 artifact 字节 |
| S4 | `Session.restore`（含 `adoptInputs`、workflow/loop 恢复） |
| S5 | E2 或 E3 的投影 |

同时记：journal 字节、artifact 字节、解码批次数、驻留记录数。

### 4.3 fresh-process 对照

Grow 的 fresh-executable 对照发现，macOS 首次启动 549MB 二进制要 6.7–7.3s，与历史无关（[全量成本审计](grow-full-cost-classes-solaris-audit-2026-11-14.md) §1）。Node 启动更短，但仍要减掉。

- 每个样本新进程。控制臂是同一二进制打开 0 批或 1 批 session。`D = median(E1_目标) − median(E1_空)`，进程内冷开和 fresh-process 各报一套。
- 重启用户可见的是 fresh-process；服务已起来之后的 `openSession` 是进程内。立项只看进程内的 D。fresh-process 用于确认没有把启动算进 journal。
- B 与 2B 交替各 5 次，报中位和最小/最大，不报平均。写明当时 load。
- 不能 `purge` 页缓存时，标明「暖缓存」，不把数字说成磁盘 I/O 下界。推断：既有 133.7ms 是暖缓存、进程内、E1+E2。

### 4.4 触发 / 不触发

设 `D(B)`、`D(2B)` 为进程内 E1 减去空 session 的中位。比值只用来识别「时间是不是长度项」，绝对值才是门。

**触发，写 T6 代码**（任一即可）：

1. `D(2B) > 1.5 × D(B)` 且 `D(2B) > 500ms`。500ms 是本指南建议的重启段预算，仓库里没有现成预算（推断：一次冷开，不是 2 秒轮询）。宿主若写下更紧的预算，以宿主预算为准。
2. E1 的 artifact 字节 `> 100MB`，且 S3 超过 D 的一半。这是 N1 单独触发。它改变损坏何时可见，必须先走 §6.2 的根设计修订，不能先改索引。
3. 合法 journal 在整文件 `TextDecoder` / 一个字符串处失败，并被归成 `corrupt-session`。交接 T1 评审给出的 V8 上限是 536,870,888 个 UTF-16 单元；代码事实只是整段解码（`journal.ts:123-132`）。这条**先做流式重放**（§6.1），流式重放不是 T6。只有流式全量重放仍然越过第 1 条，才继续 T6。

**不触发：**

- `D(2B) ≤ 500ms`，且正文门、字符串门都没中。即使比值接近 2，也只说明线性项还小。最小闭环不许为此加 manifest。
- 比值接近 1 但绝对值很大：时间不在长度上。先看分段，禁止立项 T6。Grow 492MB 首开里有一段差落在 Shell handler 和索引打开，不是投影（审计 §1）。Solaris 若重演这种误判，会做出不能削减 S2/S3 的索引。

**现有证据下的裁决：不触发，现在不立项实现。**

- 形状 R 的最好数字是 E1+E2 = 133.7ms（23MB，单尺寸，暖缓存）。即便整段算进 E1，也低于 500ms。没有 2B。
- 形状 H 的 568ms 是单路、且不是这份生产 journal。不够单独立项。
- 事故 151s 不是冷开基线。
- 「源码是 O(S)」只满足「有耦合」，不满足「耦合已经贵」。这是对交接 P1 原文（热路径若已与 B/N 解耦就不要旁路持久状态）和 sol 后文（持久化要有冷恢复预算或内存淘汰仍击穿读预算）的收紧，不是推翻。

推断、不当成事实：按事故窗口约 22MB/天外推，数十天后会碰到字符串上限。那是运维风险，触发条是第 3 条的实测或 256MB 量级的真实文件，不是日历外推。外推本身依赖 limits=1000 的那一段增长率，修复后没有新的增长率证据。

协议在每次真实 journal 相对上次测量翻倍时重跑，并在 1.0 容量方案定稿前再跑一次。跑完仍不触发，就维持现状。

## 5. 触发之后的磁盘形状

本节全部是「门打开以后怎么做」。现在不创建这些文件。

### 5.1 索引是什么、不是什么

服务最小闭环和「不引入第二份现场状态」：索引不存记录值，不存可执行折叠，不存授权结果。它只存「哪一行、哪一个 id、值的摘要、发布时校验已经覆盖到哪」。

建议布局（语言内部，三语言字段语义对齐，编码可以不同）：

```text
{channel}/{sessionId}.jsonl                 # 权威，形状不变
{channel}/{sessionId}.jsonl 旁的既有 artifact 目录
{channel}/{sessionId}.index/manifest.json   # 唯一被替换的小文件
{channel}/{sessionId}.index/g/<gen>.idx     # 不可变生成，gen 是该文件字节的 sha256
```

`gen` 不复用 journal 的 `version: 1`。manifest 里的 `indexVersion: 1` 只标识这个旁路格式。不写入根 README 的 schema 表，不递增 `timeline-branches@0.1.0`。删除 session 时 `clearSessionFiles`（`agentServer.ts:328-343`）必须同时删掉 `.index/`。漏删会在同 id 新建时把旧生成当成新对象的索引；§4.6 要求同 id 新建是新对象，旧清理不能影响新对象。

生成文件按 seq 记每一已发布批次：

- `seq`、文件内 `offset`、`length`、该行原始字节的 sha256（含换行）。
- 该批每个 `id` 的 `valueDigest`。不写 value。
- 派生段，仍是引用：`id → [(seq, 行内序号)]`，以及发布当时的 `TimelineIndex` 压缩形式（node 的 parent/seq/depth、branch、point、current）。timeline 记录很小，但若每个业务批次都有 node，按行 seek 会变成 O(批次数) 次随机读。把已校验的 timeline 结构顺序写进生成文件，冷开一次顺序读完。这是 `checkedTimeline` 的派生快照，不是第二份历史。

不把 `batches` 的值再序列化进索引。那样索引体积≈journal，冷开仍是 O(S)，只是少一次业务校验。T1 评审已经指出 100 倍体积下内存索引会到数 GB；把同一份值再落盘，不解决驻留。

### 5.2 manifest 绑什么

绑四样，缺一不可：

1. **session 身份**：`channel` + `sessionId`，必须与路径一致，并与 journal 里 `session` 记录的 channel 一致。`verifyLogged` 已经拒绝放错目录的 journal（`agentServer.ts:352-362`）。manifest 不得比这条更松。
2. **物理前沿**：`frontierSeq`、`frontierOffset`（该 seq 行换行之后的字节偏移）、`frontierLineDigest`。
3. **索引身份**：生成文件的 sha256 与字节数。打开时先核对该文件，再相信里面的偏移。
4. **校验身份**：跑过的校验族名称，加上折叠结果摘要（每个 id 的最新 `valueDigest` 按 id 排序后的 sha256）。用于和 hydrate 结果对账，不是授权缓存。

另记发布时看到的 `sizeAtPublish` 与 `mtimeNs`。mtime 只是失配信号，不是身份。**不用 inode**（§3）。

快速接纳（不读前缀正文）：

| 观察 | 动作 |
| --- | --- |
| 文件大小 `> frontierOffset`，且前沿那一行的摘要相符 | 信任该生成，只重放偏移之后的尾部 |
| 大小等于前沿，mtime 与发布时相同，前沿行摘要相符 | 信任，尾部为空 |
| 大小等于前沿，mtime 不同 | 同长度不同 mtime。Grow 的规则：不能当追加。丢弃这次快速路径，走今天的全量重放 |
| 大小 `< frontierOffset`，或前沿行摘要不符 | manifest 超前或前缀已变。丢弃 manifest，全量重放。禁止用 manifest 里的 `current` 覆盖 journal |
| 索引文件摘要不符、缺文件、`indexVersion` 不认识 | 同上，全量重放 |

同长度、同 mtime、前缀中间被改、前沿行又没变：快速路径发现不了。这是与 Grow「单靠戳不能证明前缀没被改写」同一类残留。接受它的理由是单写者 + 停服备份，不是索引能防恶意改盘。补救是：任何一次按偏移读出行，都核对该行摘要，不符即 `corrupt-session`；删掉 manifest 即回到全量重放。测试要把这条写成已知残留，不能写成「已检测」。

发布时的 `stateDigest` 来自写者内存里已经校验过的状态，不为了发布再读一遍文件。活写者在 `append` 成功时记下该行的 offset/length/digest（今天 `writeAll` 不记偏移，`journal.ts:215-218`）。这是 T6 在写路径上的全部额外状态，随进程死亡，不构成第二份权威。

### 5.3 发布协议

服务「编码并 fsync 之后才更新内存索引」（§4.3），也服务 Grow 的「先 canonical，后索引，后 manifest」。

顺序固定：

1. journal 行 `writeAll` + `fsync` 成功（现有 `append`，`journal.ts:377-386`）。失败则 `faulted`，不写索引。
2. 内存 `remember` 之后，把该批的偏移和摘要留在写者状态里。此时还不替换 manifest。
3. 达到推进条件时，把新生成写到新的 `g/<gen>.idx`（不覆盖旧生成），`fsync` 文件，再 `fsync` 目录。
4. 写 `manifest.json.tmp`，`fsync`，同目录 `rename` 成 `manifest.json`，再 `fsync` 目录。
5. API 回执在这之后，或者仍在 journal fsync 之后立即返回。两种都正确，因为回执的权威是 journal（§4.5 表：写入成功但 HTTP 未返回，重试以日志为准）。索引没跟上只增加尾部，不改变接纳身份。

推进条件：

- 未发布字节数 `≥ 1 MiB`（与 Grow 第一片相同，且 Solaris 单批上限就是 1 MiB，`MAX_RECORD_BYTES`，`journal.ts:8`）。尾部上界因此是 1 MiB 再加最多一个已 fsync、尚未发布的批次，即不超过 2 MiB。验收要断言解码字节数，不只断言时间。
- **rewind 那一次提交无视阈值**，见 §5.5。
- `Journal.close` 时若尾部非空且进程仍持有卷锁，发布一次，避免正常关闭把 1 MiB 尾部留到下次启动。失败则保持旧 manifest，下次当尾部重放。不把 close 失败升级成 `faulted` 之外的新错误。

旧生成文件在新 manifest 替换成功后可以删。替换前崩溃留下的未被引用的 `g/*.idx` 与孤立 artifact 一样：不参与恢复，下次成功发布时清掉。不建删除账本（§4.6 对 session 删除的同一态度）。

### 5.4 崩溃与对抗用例如何落成测试

每个用例都用真实子进程在对应 fsync 之后、下一步之前退出。对照是删掉 manifest 的全量重放。比较的是记录折叠、`current`、`listInputs` 页字节、错误码，不是耗时。

| 用例 | 期望 |
| --- | --- |
| journal 已 fsync，索引未写 | 旧 manifest。尾部含该批。重放一次，不重复接纳 |
| 索引已 fsync，manifest 未 rename | 不读取半截 tmp。旧 manifest + 尾部。孤儿 idx 被忽略 |
| manifest 已 rename，HTTP 未返回（ACK 丢失） | 新前沿。重试同一 requestId 命中原记录，不追加第二份 |
| 前沿之后 torn tail（无换行） | 先按现规则截断或补换行（`repairTail`，`journal.ts:151-174`），**然后**才读 manifest。前沿超出修好的长度则丢弃 manifest |
| 两换行之间的坏行 | 仍是 `corrupt-session`，文件字节不变。索引不能把坏行算进前沿 |
| 同长度、mtime 变、字节相同 | 拒绝快速路径；全量结果与快速路径应有的折叠一致 |
| 同长度、mtime 变、前缀改 1 字节 | 全量重放报 `corrupt-session`。不得返回索引里的旧值 |
| 同长度、同 mtime、中间行被改 | 快速路径可以打开。随后读到该行时摘要不符，报 `corrupt-session`。测试名称写明「残留，不是检测成功」 |
| manifest 的 `frontierSeq` 大于文件里最后一个完整 seq | 丢弃 manifest。禁止让索引授权 journal 里不存在的 `current` |
| 一次 `load` 里尾修之后又打开索引 | 索引句柄只打开一次，尾部批次只 `publish` 一次。Grow 在 torn-tail 修复路径上把索引句柄打开了两次（`resume-from-working-state/verification.md` 约 121 行附近）。Solaris 的句柄表防的是两个 Journal 对象，防不住同一次 `load` 里的重复打开，所以要单测计数 |
| 冻结分支上的历史 artifact 损坏 | 若 §6.2 已落地：打开当前分支成功；读取该正文时 `corrupt-session`。打开不得因为兄弟分支的正文失败 |
| 被丢弃分支的批次 | B 的页读取字节数不随 A4 的正文增长。物理去重仍保留 A4 的事实（spec：共享前缀保留，A4 不进入 B） |

`faulted` 之后不发布新生成（现有 append 直接 `storage-failed`，`journal.ts:357-382`）。已发布的旧生成仍可读。

### 5.5 分支转换是同一次发布（G2）

Grow 2.6.13 的教训是工作态发布没覆盖 rewind，下一次打开退回整棵 Timeline。Solaris 若先做「线性 id 索引」、rewind 仍每次 `snapshot({seqs})`，会重走这条弯路。

rewind 的四条变更已经是一个原子批次（`timeline.ts:486-490`）。该批次 fsync 成功后，**无论未发布字节是否满 1 MiB**，都推进一次生成。manifest 的 `branchCut` 记下这次提交之后的 `{ branchId, head, commitSeq }` 和可见 seq 集合的摘要。可见 seq 集合的算法就是今天的 `visible` / `chain`（`timeline.ts:336-398`），发布时算一次，读时不得另写一套。

崩溃落在「rewind 行已在 journal、manifest 仍是旧 cut」：下一次打开把该行当作尾部，用现有 `checkedTimeline` 得到新 `current`。这就是 Grow 说的一次 canonical 修复。修复结束、在接受新的 submit 之前，把新 cut 发布出去，避免每次启动都修一遍。修复失败则 session 保持今天的 `corrupt-session` / `storage-failed`，不带着半个分支对外服务。

崩溃落在「manifest 已是新 cut、journal 没有这行」：§5.4 的超前规则丢掉 manifest。显示标记单独不能授予分支权威（Grow transformed design 的原话，也符合 Solaris「当前标记在日志里」）。

B 分支冷开之后，页读取用发布好的可见 seq 集合到偏移表里取行，不再为了知道「A4 不在 B 上」而克隆全文件快照。热进程在 T6 之前已经有内存索引；这项收益主要是**冷开后的第一次分支读**和**进程重启**。它不改变游标：`history` 游标仍固定 branch/head/untilCommit（`history.ts:58`、spec 的翻页场景）。

空分支（head 仍是 A3，创建提交的 seq 更大）必须出现在 cut 里。`checkedBase` 允许 `createdSeq > head.seq`（`timeline.ts:256-262`）。cut 若只存「最大 seq 的 node」会把这种空分支弄丢。

### 5.6 全量关系校验怎样在索引路径上保持等价

§4.5 的关系校验今天并不集中在 `Journal.load`。`load` 只保证行形状、seq 连续、响应引用能水合。输入/turn、工具配对、父子、停止批次分散在 `Session.restore`、`checkedTimeline`、消息配对等读路径上。T6 不许另写一个「简化校验器」。

三次时机：

| 时机 | 做什么 | 不做什么 |
| --- | --- | --- |
| 发布时，一次 | 写者内存里已经走过的那条 dense 路径：行校验、`decodeResponses` 的结构校验、`checkedTimeline` 的关系、`restore` 会做的输入/turn/工具/子项/停止批次。把结果摘要写入 manifest | 不缓存授权结论。授权每次仍走回调（T3 已钉死） |
| 每次 hydrate | 核对 manifest 绑定；装入 §5.7 的执行必需集；用**现有** `decodeResponses` + `restore` 只处理尾部批次；尾部处理完的折叠摘要必须能由「发布摘要 + 尾部」解释 | 不重读已发布前缀的历史正文；不把尾部校验失败当成「索引损坏然后返回半份状态」 |
| 消费时 | 按偏移读到的行核摘要；历史 `resultBody` 的字节和 sha256 在真正取出正文时做（`readBody` 的现逻辑）；选中路径上的工具配对、来源授权按原合同 | 不因为 cut 声明前缀有效，就跳过「这条消息的前驱不在选中路径上」这类范围检查 |

等价的定义：同一日志上，dense 打开与「hydrate + 尾部」的下列对象逐项相同——`records` 的 id 与最新值摘要、timeline 的 current/head/可见 seq、`listInputs` 页、`messages` 页、`safePoints`、rewind 回执、`corrupt-session` 是否抛出。授权回调次数允许不同只在「打开阶段不再读历史正文所以不再因此失败」这一项，而且这一项要等 §6.2 明确写成合同之后才允许。

差分测试：随机序列包含 append、rewind、同 operationId 重试、torn tail、进程重启、删 manifest。oracle 是每一步都删掉索引的 dense 进程。先比语义，再比时间。Grow design 把这条写成 Surface / 义务 / 下一身份与 dense replay 对齐；Solaris 没有 Surface 这个类型，用上面的公开读代替。

候选生成在 manifest rename 成功之前不得被 `openSession` 看见。这就是 spec 里「候选索引与持久提交失败」的场景，只是多了一个文件。

### 5.7 冷开必需集（N1 / G3）

执行必需、打开时同步读并且同步验字节：

- `session`、binding、`stop`、`loop`（若有）、`workflow` 的**最新**值、`current`。
- 全部 `node:` / `branch:` / `point:` 的派生结构（来自生成文件的 timeline 段，不逐行 seek）。
- 未终态的 `input:`、它们的 turn、`status === running` 的 call、未收尾的 child。恢复要靠这些决定 resume，§4.5 第 5 步。
- 上述对象若引用 `resultBody` / `preparedArtifact`，这些正文在打开时按今天的 `readBody` 验。缺了就不能 resume，必须在打开时失败。
- 尾部里出现的全部引用，不论大小。尾部未发布，没有「已经验过」的资格。

历史、打开时只验「引用形状已在发布时看过」，字节留到消费：

- 已终态请求的 `resultBody`。
- 已闭合工具的大证据。
- 被更新覆盖的旧 `workflow` 缓存正文。最新 workflow 值仍属必需集。推断：`decodeResponses` 今天会把 workflow 缓存文本水合回来（`newresponse.ts:391-407`）。若恢复只读最新 workflow 记录，旧版本的缓存正文不是打开前提。这条要在实现前用 restore 的实际读集证一下，不能只凭推断删。

消费时失败的码仍是 `corrupt-session` / 503，不新造「索引过期」码。索引失配不是损坏，是回退 dense；dense 再失败才是损坏。

打开之后驻留什么：必需集的值，加上偏移表。不是 T1 那种「所有逻辑值常驻」。随后的页读取按页填进现有 LRU。若实现图省事把全部 value 从 journal 再解析进 `records`，本片验收判失败——字节数会再次跟着 S 走。

`adoptInputs` 今天会收养每一个 `input:`，包括已终态（`session.ts:648-672`），为的是 requestId 在整个 session 内找回原结果。这是 O(输入数) 次按偏移取行，不是 O(批次)。验收用「输入数不变、闭合工具批次翻倍」证明打开不读那些工具行。

### 5.8 旧数据（G6）

ori5 一类存量 journal 没有 manifest。打开它们的降级就是今天的 `load()`，行为与现在逐字节相同，并单独记 E1。禁止「没有索引就拒绝打开」。

迁移只有两条，都在单写者之下：

1. **停服离线。** 服务未持锁时，工具对静止卷做一次 dense 重放，写出生成和 manifest，不追加 journal，不 settle 业务。服务启动后按 §5.2 复核前沿行摘要和 session 身份。这是 §4.6「停服复制」的同一停机窗口，不是新的后台工人。
2. **持锁的第一次打开。** 卷锁已经在 Journal 打开之前（§4.6）。这次打开走 dense，在 `openSession` 返回前发布第一份 manifest。没有「先建索引、后取 lease」的空隙，因为 lease 就是已经持有的卷锁。发布失败则当次打开仍然成功（dense 已经完成），下次再试。不得为了发布失败把一个本来能开的 session 打成 503。

Grow 的后台工人可以在交互写者活着时建索引，是因为他们有独立的 writer lease 协议。Solaris 第二进程拿不到锁（409）。把 G6 的「lease 前建索引」照搬过来，要么破坏 §4.6，要么只是停服工具的另一种说法。采用后者，见 §8。

未迁移直开的数字要写进该语言 change，和已发布路径的数字并列。Grow 把 26s 级直开留在记录里，就是为了不让迁移成本混进「冷开已经有界」的声明。

## 6. 与 T6 相邻、但不打包在一起的工作

### 6.1 字符串上限：流式重放，不是 T6

`replay` 把整个前缀放进一个字符串（`journal.ts:123-132`；Python `journal.py:103-113`；Rust `journal.rs:401-407`）。这是 TS 上的硬失败形态，也是三语言不必要的峰值。流式按行解码、不构造整文件字符串，即可去掉这个悬崖，并且仍是全量校验。它不新增文件，不改公开语义，语言内 change 即可。它不使冷开与 S 解耦，所以它不是 T6，也不满足 T6 的验收。

触发条 3 成立时先做这件。T6 的尾部重放直接复用这个按行读取器，避免两套 I/O。

### 6.2 历史正文推迟校验：先改根设计

今天打开失败、改完后打开成功而读取失败，调用方观察得到。MAY 条款允许索引，没有允许改变 `corrupt-session` 的时机。§4.3 的「不依赖正文的查询不加载附件」是方向，但不是对 `openSession` 的现行许可——现行实现一直在加载。

因此这是公开语义，尽管包版本和 schema 仍停在 0.1.0（首次发布前不递增，根 `AGENTS.md`）。触发条 2 或 T6 立项时：

- 根 change 只改 `04-storage.md` §4.3/§4.5 的可观察句子：已发布 cut 可以证明历史响应正文在发布时验过；打开不重读这些字节；消费时摘要不符仍是损坏；执行必需集仍在打开时同步验。不把索引文件名写进根设计。
- 三语言各有链接到该根 change 的任务，验收是「历史 artifact 缺失不失败 open、失败在读取；未终态请求的 artifact 缺失仍失败 open」。
- 在根句子落地之前，索引路径必须继续在打开时 `readBody`。否则索引收益会被正文 I/O 吃掉，但那是合同没改时的正确代价。

### 6.3 N2 任务族：独立于 T6，不合并

终点形态，按已经实测的成本而不是按最初的三处登记：

| 位置 | 现在 | 终点 | 与 T6 的关系 |
| --- | --- | --- | --- |
| `history.ts:110` `checkedTimeline(journal.records)` | 每次读重建，B=1351 时 0.33ms | 按 journal 世代缓存一份，append 增量失效 | 不值得为它做磁盘索引。T6 的 timeline 段可以喂这份缓存，但 N2 不阻塞 T6 |
| `history.ts:125` `snapshot({seqs})` | 分支读的主体成本（约 93%） | 内存里按「可见 seq 集合」做结构共享，使已验证前缀不被深克隆。`sharedSnapshot` 今天做不到，因为它拒绝 `seqs` | **这是 N2 真正要做的。** 纯内存，语言内。T6 之后冷开可以改吃 `branchCut`，那是后续小片，不是 N2 的开工条件 |
| `history.ts:201` `conversationMessages` | 在已选定的 Map 上扫消息键 | 消息键按 conversation 归到现有出生索引一类的结构 | 1ms 量级。可随上一行一起做，不要单独立项 |
| `history.ts:246` `conversationKey` | 线性 find | 同上，id 索引 | 同上 |
| `history.ts:179-186` 整段物化再 slice | 与 §16.1「不先展开再 slice」不符，但是 MAY，不构成违约 | 用序号定位页边界 | 这是 G8。它依赖偏移或消息序号索引。T6 的偏移表是合适的底座，但页语义改动会碰到游标，必须单独验收。不塞进 T6 的冷开切片 |

顺序：N2 的内存 seq 共享可以在 T6 触发之前做，也可以一直不做——11ms 没有事件循环风险。不要把 `history.ts` 的写权和 journal 发布协议绑成一个任务。交接里「冷页 + N2 合并」指的是 `listInputs` 新上界整页重建，那条已经由 `sharedSnapshot` 收掉（`inputs.ts:251-258`），不要再打开。

`safePoints` 多分支仍是 O(分支数 × 链长)。交接实测公开 rewind 造不出「800 个 head 叠在一条链上」的生产形状。不纳入 T6。

## 7. 三语言任务切分

按可独立验收的行为切。禁止「TypeScript 的 T6」「Python 的 T6」这种把协议、校验、迁移打成一个语言包。TS 先行只是因为事故样本和探针在 TS；每一片 TS 验收通过后，同一行为再做 Python 和 Rust。行为没齐三语言之前，不宣称跨语言完成（根 `AGENTS.md`）。

版本全部保持 0.1.0。语言 change 的写法对齐 `typescript/openspec/changes/journal-read-index/proposal.md`：Why / What Changes / Impact，Impact 里写明不动公开 API 和 JSONL 形状。

| 片 | 行为 | 写入范围 | 不变量 | 验收 |
| --- | --- | --- | --- | --- |
| 0 | 只跑 §4 协议，不改产品 | 探针可放在仓库外或 `test/` 的一次性脚本；不进运行时 | 不写索引文件 | 交出 D(B)、D(2B)、S1–S5、artifact 字节。本指南的门 |
| 1 | 流式重放 | 各语言 `storage/journal.*` 与其测试、模块 README | 损坏码、尾修、faulted、公开 snapshot 语义不变；仍读完全部已提交行 | 大于旧字符串上限的合法文件能打开；小文件与旧实现对拍。Tier 2 |
| 2 | 根句子：历史正文的校验时机 | 根 `openspec/changes/` 一条短 change + `04-storage.md` 对应句；三语言 `newresponse`/`response` 只在根 change 归档条件满足后改 | 未终态 / 尾部 / 执行必需正文仍同步失败；已终态历史正文打开不读、读取时失败；错误码不变 | 三语言各一条「缺失历史 artifact 不挡 open、挡读取」和一条「缺失未终态 artifact 挡 open」。Tier 2，因为改的是恢复语义 |
| 3 | 发布但不切换读路径 | journal 写路径记偏移；写生成和 manifest；`open` 仍走 dense | 有无索引，公开读逐字节相同；faulted 不发布 | §5.4 前四行。索引存在时故意走 dense，证明发布本身零行为差 |
| 4 | hydrate + 尾部，等价于 dense | `open` 在 manifest 有效时走新路径；失配回退片 3 的 dense | 不返回部分权威；尾部解码字节 ≤ 2 MiB；驻留不含已闭合历史正文 | 差分 oracle（§5.6）。Tier 2，恢复路径 |
| 5 | rewind 同代发布 | 片 4 加上 `timeline.ts` 的提交后发布；Python/Rust 的 rewind 提交点 | 空分支 head 仍是截点；回执幂等；manifest 超前不能改 current | §5.4 的 rewind 两行 + 「B 的读取字节不随 A4 正文增长」 |
| 6 | 停服迁移与未迁移直开 | 离线工具或首次打开末尾的发布；`clearSessionFiles` 覆盖 `.index/` | 迁移不追加业务批次；发布失败不把能开的 session 变成 503 | 23MB 样本迁移一次后第二次 E1 落入 §9；删 manifest 后 E1 回到迁移前量级并单独记录 |

片 2 可以在片 4 之前，若触发条 2 单独成立。片 4 在片 2 之前落地时，打开路径必须仍同步 `readBody`。片 1 与片 3 无依赖。N2 不在表内。

Python / Rust 的每一片只改该语言的 journal 与对应 session 调用点，不复制 TS 的类结构。Rust 验证后清理本项目 `target/`，保留锁文件。

## 8. 与 G1–G8 的分歧

| 项 | 差距清单的建议 | 本指南 |
| --- | --- | --- |
| G1 | 维持 B/2B 触发 | 同意「现在不写」。收紧：修复前 151s、以及「源码是 O(S)」都不算已触发。门是 §4.4 的绝对值 |
| G2 | 第一天包含分支发布 | 同意，而且写进片 5，不作为后续补丁。这是本指南与「先做线性索引」唯一明确的设计继承 |
| G3 | digest 过校验、正文消费时读 | 同意机制，但单独立项为根语义（片 2）。在根句子落地前不许由索引路径悄悄改变失败时机 |
| G4 / G8 | N2 与冷页合并，目标是 0 条历史驻留和按序号切页 | 不同意并进 T6。冷页增量已经落地。N2 实测主体是 `snapshot({seqs})` 的克隆，用内存结构共享解决。按序号切页单独做，且不得改游标字段 |
| G5 | 字节有界续读作参照 | 非目标。页字节无界是 N3，交接已标非阻断 |
| G6 | 取 writer lease 之前建索引 | **不同意照搬。** Solaris 的锁在打开 Journal 之前已经持有，第二进程不能写。等价物是停服离线工具，或持锁的第一次 dense 打开末尾发布 |
| G7 | 补转换边界的四个失效面 | 同意，并落成 §5.4 的表，不另起对抗框架 |
| G8 | 见 G4 | 见 G4 |

最大的分歧是 G6，其次是「G4/N2 与 T6 是一个任务族」。G2 没有分歧。

## 9. 验收数字（门打开以后）

在形状 R 与形状 H 上各报。机器、暖/冷缓存、中位、空 session 对照写在一起。

- 进程内 E1 的 D(2B)/D(B) ≤ 1.25（噪声带），且 D 不随闭合历史字节线性上升。尾部解码字节在两次尺寸上相同（夹具要求尾部相同）。
- 形状 R：23MB 真实样本第二次打开（manifest 已在）E1 中位低于 50ms。这是目标不是现状。现状 E1 尚未单独测出；133.7ms 含整页，不能当成已经达到或已经失败。
- 形状 H：E1 的 artifact 字节不随已终态历史正文增长；未终态那一份正文仍被读取。
- 驻留记录数不随已闭合工具批次数增长。Grow 在 515.73MB 上把冷 hydrate 收到 1 条 retained（257–259B）加 673B 尾部（差距清单 §1）。Solaris 的必需集包含全部未终态 input 和 timeline 结构，数字会大于 1 条。验收写「不随闭合历史增长」，不写「必须等于 1」。
- 崩溃用例全部通过语义对拍之后，才允许把时间写进 change。时间先于对拍，不算验收。
- 未迁移直开的 E1 与迁移后的 E1 并列出现。只报迁移后的数字，视为未完成。

## 10. 风险与开放问题

风险：

- 把 manifest 里的 `current` 当成权威，会在 manifest 超前时把会话切到不存在的分支。§5.4 用丢弃 manifest 堵住。实现时最容易错的是「索引解析失败就返回空 timeline」。spec 要求这是损坏或回退，不是空历史。
- `sharedSnapshot` 已经让读方与已发布对象别名（`journal.ts:241-251`）。hydrate 若把索引解码出的对象再交给这条路径，写穿会污染下一次发布摘要。沿用现有冻结测试的方向：发布进索引的字节来自 journal 原文摘要，不来自可能被别名的对象。
- 1 MiB 阈值下的 rewind 强制发布会在 rewind 风暴里反复 rename。rewind 不是热路径（忙时拒绝）。可接受。不要为此把 rewind 排除出发布。
- 三语言尾修规则必须先于 manifest 读取。若 Rust 先读 manifest 再修尾，会把「补换行」的那一批算成失配。
- 片 2 未落地就跳过 `readBody`，是合同违约，不是性能优化。

开放问题（实现前需要的证据，不是新的产品能力）：

- `workflow` 缓存正文里，哪些键会被 `restore` 实际读取。§5.7 的推断要被一次读集追踪确认。
- 500ms 预算是否被宿主改写。改写只影响门，不影响失配回退的语义。
- 形状 H 是否会在 macro 的 artifact 分页之外，由模型大响应自然长出来。若不会，片 2 可以等，不必跟片 4 绑死。

## 11. 非目标

- 不新增 working-state checkpoint 文件，不把 SQLite 从卷锁扩成索引库，不引入 redb。
- 不用 inode，不做跨语言互开同一卷，不提高断电持久性。
- 不改 `listInputs` / `messages` 游标字段和错误码，不把游标改成增量 feed。
- 不做 scheduled-resume loop、不做历史 GC、不做 `listSessions` 的 SQLite 投影（交接 P4，仍单独取证）。
- 不做传输层按字节续读（N3/G5）。
- 不把 Grow 的双流、UI 页、后台迁移工人写进 Solaris。
- 不在本指南的门打开之前修改 `typescript/src/storage/journal.ts` 或另外两种语言的 journal。

## 12. 建议的下一步

只跑片 0。用形状 R 分出 E1 与 E2，做出 B 与约 2B，并附空 session 对照。若 D(2B) 不超过 500ms 且形状 H 的正文门未中，把协议结果附到交接文档，T6 继续不立项。若门中了，从片 1 或片 2 里被门点名的那一片开始，不要从「把 `versionsById` 序列化到磁盘」开始。
