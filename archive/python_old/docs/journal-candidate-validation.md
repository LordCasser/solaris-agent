# Python Journal 候选与校验

[D-J01 原生 change](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) 只处理候选与校验成本。公开持久性、授权、停止及显式恢复继续引用[共同合同](../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md)。没有新增持久文件、产品开关或包依赖，版本仍为 `0.1.0`。

原 `Records.copy()` 是整 dict 浅拷贝，旧值已共享；主要额外成本是每次 `_validate` 对每个旧 request 再次 `read_payload`，投影并复制全部所需历史正文。优化复用现有持久 treap 和分块平衡序列：当前表保存 root，序列保存首次插入顺序，候选复制两个 root 引用，再写入新值；查找从 dict 的平均常数变为 treap 的期望对数，遍历取值也有该成本。该取舍不等于全局所有操作都更快。

`CandidateValidation` 不追踪动态读取、不为旧 request 保存逐消息边。它仅维护当前可变关系的反查：call→conversation、terminal conversation→end call、input→branch、rewind→branch/point、未固定 head 的 request→实际 compaction 查找键（包括缺失的 `compaction:None`）。消息归属用 history 引用集合及无 ref request 的最大前缀表示。`turn:` 映射写入及 input 正文/身份变动会重查全部未固定 head 的请求，覆盖 `_accepted` 的缺失键读取。边数最多与相关记录线性增长，正文边为零；candidate 在追加前抽取全部写集派生元数据，init/非 timeline history 回退时也提前构造完整派生状态；追加确认后只安装这些已计算结果。初次热提交从已验证表重建派生状态一次；init 改写及非 timeline history 替换回退完整校验并重建。正常 branch 扩展验证旧 head 在新 path 上为同一祖先，避免每次检查所有旧输入。

`_validate` 仍完整扫描，但逐 key 复用 `_validate_record`/`_validate_timeline_record` 的同一份 per-record 规则（含 `binding` 指针记录，冷开与热路径同尺）；仅 response 引用审计（热路径在 `response_storage.encode_changes` 写入时证明）与 message 归属、count 前缀等整刊遍历保留在 `_validate`。冷打开逐批构建自己的索引并执行完整校验，最后再完整验证；不会信任热校验的反查状态。`test_candidate_validation.py` 对真实分支、workflow 工具和压缩日志的每个持久批次分别写入优化 Journal 与独立 full Journal，再按 key 注入损坏写集比较错误，核对公开 payload、旧快照及从各自文件重建的记录版本。另覆盖合法 `terminal: null` 及其他 falsey terminal 的实际提交/冷开、`compaction:None/False/空字符串/0` 和 `turn:` 缺失键新增、旧 mutable 引用反查、旧 request 前缀被新 history 重占、partial/complete-write 丢回执以及坏中间行被尾部恢复的反例。

## 可复现测量

从 `python/` 执行 `.venv/bin/python scripts/measure-journal-validation.py`。本轮环境 Python 3.15.0、macOS 27.0.1 arm64。计数对应一个无关 control 记录写集，前缀为 N 条消息与 N 个依次冻结长度 1..N 的 generation request；它隔离旧 request 的重复投影，不代表所有业务批次。CPU 时间取 5 次中位数，full 为 3 次，cold 为 1 次；不包含文件追加。计数与时间分别测量，未把计数包装器的成本当成存储吞吐。

| 指标 | N=256 | N=1024 |
|---|---:|---:|
| 原 dict 候选条目复制 | 513 | 2049 |
| 新候选 root 复制的树节点分配 | 0 | 0 |
| 单个新记录的 map / sequence 节点分配 | 7 / 6 | 8 / 8 |
| 旧值 JSON clone / 新值 JSON clone | 0 / 1 | 0 / 1 |
| full 记录读取 | 32897 | 524801 |
| hot 记录读取 | 2 | 2 |
| compaction 读取依赖边 / 逐消息依赖边 | 256 / 0 | 1024 / 0 |
| full CPU ms | 23.2939 | 357.2895 |
| hot CPU ms | 0.0021 | 0.0018 |
| dict copy / persistent copy ms | 0.0011 / 0.0004 | 0.0059 / 0.0003 |
| 一个新值 JSON clone ms | 0.0049 | 0.0036 |
| 单完整行 cold decode + full 校验 ms | 73.0357 | 1120.2126 |

另对已有 256/1024 条消息的不可变 history 与 node version 新增一条消息：版本 treap 分配 15/21 节点，history/path 序列分配 6/8 节点，索引准备为 0.0098/0.0123 ms。此项只测索引，不冒充完整合法 Journal commit。实际分支/workflow fixture 还断言反向边总数不超过三倍记录数。

当前完整状态的 conversation 存在性读取、受影响 conversation 的工具配对仍可遍历完整消息，新的 request 仍需要验证自身冻结投影，JSON 编码仍取决于写集字节数。cold 保留逐批完整校验，会随历史增长显著变慢；没有 startup snapshot。本轮不声称整次提交 O(W)、消除 GIL CPU 成本、达到某种磁盘吞吐或提供逐提交 fsync/断电保证。具体回归、包消费与联调边界见[验证记录](validation.md)。

## D-J02：旧 node 重绑问题的独立修复

以下记录的是 D-J01 审查时的基线行为；后续已由 [D-J02](../openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 独立修复。`timeline.Indexes.prepare()` 对写集中每个 `node:` 都从 parent 和该批变化重新计算 `versions[nodeId]`，即使 node JSON 与原值相同；`publish()` 随后覆盖原版本。`core._validate()` 允许已有 node 的同值写入，而 `history.read_payload()` 在准备校验时只读取已发布的 `indexes.versions`，所以准备与发布后的版本可能不同。

精简复现：创建 interactive session 并完成两次 turn；保存摘要、采用 compaction 并创建绑定原 head 的 replacement request，确认原冻结 payload 可读取；再同批写入原值 `node:<该 head>` 和将该 compaction 的 `to` 改为超出消息数量的值（例如 10000）。原 full Journal 与本轮 hot Journal 都接受该批；发布后读取旧 payload 返回 `corrupt-session`，两份独立 cold Journal 同样拒绝。公开 runtime 只写新 UUID node，不会主动生成这种旧 node 写集。D-J02 在 `Indexes.prepare()` 遇到已发布版本 ID 时统一返回 `corrupt-session`，包括同值；full/hot/cold 共用该检查，追加前拒绝整批，文件、seq、records、旧 root 与 payload 不变，不进入追加不明的 faulted 状态。不同值 node 同样拒绝。正常新 node 沿原线程确认发布，部分行/完整行丢回执按原恢复规则处理。

`test_frozen_node_versions.py` 的 23 项回归覆盖同值/不同值、夹带控制与合法/越界摘要来源、完整坏中间行、正常新 head、候选不发布、独立 cold、公开 rewind 及显式 resume。修复前最小 8 项 full/hot 同值重复拒绝测试均红；修复后通过。Rust 同行另确认同值节点可重建授权资源 root，按其原生结构保留出生绑定；TypeScript 的 head 唯一性已有检查，新增独立验证。各语言内部重复编码规则可以不同，共同限制是旧 head 内容不被改写。

D-J02 之后的共享 turn/call 来源问题已由 [D-J04](../openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 独立修复；未固定 head 的采用摘要改写也已由 [D-J03](../openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 在 Python 原记录校验层修复。当前 Records 与固定 View 复用 root 内的 @turn/@call，明确 head 在候选/已发布版本中定位，缺失时拒绝；global turns 只证明唯一归属，共享 calls map 已删除。候选基础不变、仅首次补 replacement，采用后以现有 digest 固定整条 JSON。来源读为期望 O(log R)，input/call 写入多更新一个现有 treap 来源键，未增加每快照全量字典或逐消息依赖账本。
