## 1. Design

- [x] 1.1 记录 R-01 至 R-06、范围、Grow/Pi 依据及与现有 resume 的关系。
- [x] 1.2 定义不可变分支路径、当前标记、父子安全截点、显式续行与共同接口增量。
- [x] 1.3 编写 [TypeScript](../../../../typescript/docs/timeline-branches.md)、[Python](../../../../python/docs/timeline-branches.md)、[Rust](../../../../rust/docs/timeline-branches.md) 原生实现设计，保留当前 spec 的已交付含义。
- [x] 1.4 完成设计对抗审查、链接与 OpenSpec strict 校验，并记录仅为文档验证。
- [x] 1.5 核对三语言现有压缩，明确提交链、原始消息与上下文投影的区别，补充连续压缩、原始间隙、调用归属和截点采用条件。
- [x] 1.6 将完整路径约束与热态遍历分开，设计不可变版本直达、结构共享序列及稀疏引用，注明索引/授权/正文/Journal/冷启动各自成本。

## 2. TypeScript

- [x] 2.1 按原生设计实现历史路径与原子 rewind，补充本语言 native-runtime 增量；不新增第二套调度器。
- [x] 2.2 实现分支接纳、workflow 续行、固定请求/摘要/工具事实和 HTTP/观察投影。
- [x] 2.3 验证父子未收尾、授权等待、提交竞争、半行/回执丢失、旧回调及跨分支泄漏；在 [开发记录](../../../../typescript/docs/development.md) 保存证据。
- [x] 2.4 完成相关回归、类型检查和实际 tarball 源码外消费。
- [x] 2.5 适配原始范围/notes 投影与摘要调用引用，验证非消息节点、重复压缩、输入原文恰一次、半工具组、跨分支回执和采用故障；旧请求及公开历史不被改写。
- [x] 2.6 增量派生并原子发布历史序列索引，避免全历史数组复制与摘要原文全扫；用访问/分配计数验证区间定位、空分叉深度、共享末块及重建等价。

## 3. Python

- [x] 3.1 在 asyncio 状态所有权和线程文件边界内实现同一合同，补充本语言 native-runtime 增量。
- [x] 3.2 实现分支接纳、workflow 续行、冻结投影及 HTTP/观察，保持 Python 回调与数据惯例。
- [x] 3.3 验证锁前/锁后授权与取消、调用方 CancelledError、线程写入中关闭、进程重启及分支泄漏；在 [验收记录](../../../../python/docs/validation.md) 保存证据。
- [x] 3.4 完成相关回归及实际 sdist→wheel 的源码外消费。
- [x] 3.5 验证固定原始范围与列表投影、notes 四种边界、滚动摘要和工具来源；覆盖摘要内分叉、采用前后恢复及缺失原始引用拒绝。
- [x] 3.6 以不可变节点实现共享索引，验证无整条 list/deepcopy、tuple 内部无共享可变尾块、线程提交取消不发布候选，以及稀疏输入/授权查询与冷重建。

## 4. Rust

- [x] 4.1 复用 Records 共享快照、Tokio 状态所有权与阻塞提交，补充本语言 native-runtime 增量。
- [x] 4.2 实现分支接纳、workflow 续行、冻结投影及 HTTP/观察，不复制全部历史正文或另建 typed cache。
- [x] 4.3 验证 guard 跨阻塞写入、future 被丢弃、close/rewind 竞争、旧 Arc 快照及进程重启；在 [开发记录](../../../../rust/docs/development.md) 保存证据。
- [x] 4.4 完成默认/MCP 相关回归、实际 crate 源码外消费；最终验收后清理本项目 target，保留锁文件及全局缓存。
- [x] 4.5 验证共享快照中路径与渲染 Vec 的独立位置、重复摘要/输入块、notes 边缘、工具配对和跨分支引用；覆盖采用中断、旧请求及原始链损坏。
- [x] 4.6 实现 Arc 序列节点共享与按范围迭代，计数验证路径复制而非整历史 clone；区分索引与 Records 成本，覆盖同 root 不同采用状态、截点聚合隔离和重建。

## 5. Acceptance

- [x] 5.1 三语言运行同一分支序列与 HTTP/SSE 脚本，对比历史、终态、幂等、授权、工具事实和实际模型 payload。
- [x] 5.2 独立对抗性验证 A3/A4/B4、二次分叉、父子截点、取消竞争、摘要越界、迟到结果与崩溃恢复；受控测试与真实联调分别记录。
- [x] 5.3 所有实现和恢复验证完成后才合并当前 specs、更新 README schema 映射与实现矩阵并归档。
- [x] 5.4 三语言对比同一“压缩→继续→分叉→再次压缩→重开”序列的原始历史、模型 payload、来源引用和公开分页，禁止只比较消息条数。
- [x] 5.5 以原始路径展开作为受控测试 oracle，对比索引热读与冷重建；分别增加控制提交/空分叉/压缩正文及必需输入/授权项，验证前者不引发整链扫描，后者成本不被隐藏。

设计阶段只交付第 1 节。随后三位 GPT-6.1 Sol agent 完成原生实现及交叉审查，父代理完成共同脚本、实际包内容与文档复核后归档。以下历史设计记录保留当时的验证范围。

## Design Review — 2026-10-27

- 6.1 Sol 只读对抗审查核对了真实源码与共同合同。修正空分支共享 head 时须比较 branchId、旧取消授权等待后串到新分支、截点后生成摘要倒灌、祖先事实读取不转移 owner，以及新 revision/transition 计数不能沿用祖先耗额。
- 保留精确 turn 取消重试的原回执合同；不为说明安全点而新增“调查失败后父级继续 save”的能力。child end 和 finish candidate 均不能单独成为安全点。
- Luna 检查本地文档链接、MODIFIED Requirements 的原场景保留、未实现标记与验收勾选。根 OpenSpec strict 校验 8 项通过，三个语言目录各 1 项通过；仅为文档结构验证。
- 未运行语言测试、构建、分发包消费或真实联调；代码、版本映射、当前 specs 和历史归档均未因该草案变更。

### 压缩与分支补充审查

- 核对三语言当前 history/compaction：原消息保留，一个冻结请求采用一个替换范围，滚动摘要扩大原始闭合前缀；分支前驱仍未实现。补充完整提交链、conversation 原始消息和请求投影三者的边界，不新增持久上下文链。
- 6.1 Sol 只读对抗复核通过，覆盖非消息批次、摘要私有历史、S1→S2、保留输入原文、notes 的 from/内部/to/count、工具成组配对、摘要跨截点及采用提交恢复。TypeScript 全 conversation 回执位置切片必须随分支改造替换；Python/Rust 继续按原调用归属并限定路径查找，三语言均列入待验收任务。
- 定向 `openspec validate add-timeline-branch-rewind --strict --no-interactive` 通过；Luna 检查 11 份 Markdown、35 条本地相对文件链接通过；`git diff --check` 及本轮文档空白检查通过。以上为设计与文档检查，不是运行时或故障注入验收。

### 版本索引补充审查

- 6.1 Sol 只读对抗复核通过：精确目标版本共享、共享末块追加隔离、相同消息 root 不同采用状态、截点内聚合、具体资源重新授权、提交失败不发布及冷重建一致均有明确边界。复杂度仅为算法目标，没有运行测量结论。
- 定向 OpenSpec strict 校验通过；Luna 检查 11 份 Markdown 和 35 条本地相对文件链接通过，未发现实现任务误勾、未实现状态缺失或强制每次整链遍历的残留要求。仅修改设计/spec，三语言实现、性能计数与运行验收仍待完成。

## 单独记录的性能债务

- **D-J01：Journal 全量候选与校验成本。** 已独立拆至 [optimize-journal-candidate-validation](../2026-10-27-optimize-journal-candidate-validation/proposal.md)。当前记录 Map/dict/BTreeMap 的候选构造及完整不变量校验不会因历史序列索引自动消失；该债务另行测量、实现和验收。本 change 不重写这些机制，也不新增磁盘索引或启动快照。

## Implementation Review — 2026-10-27

- TypeScript：`npm test` **242/242**、`npm run check`、实际 tarball 源码外消费者 **1/1**。原生任务 2.1–2.6/5.5 的逐测试映射见 [development](../../../../typescript/docs/development.md)。
- Python：完整 pytest **209 项**；实际 sdist→wheel 的默认及 MCP extra 源码外消费通过。原生任务 3.1–3.6/5.5 的测试与计数见 [validation](../../../../python/docs/validation.md)。
- Rust：默认 **115 项**、MCP **120 项**（均含 3 项 doctest），examples/fmt 通过；实际 crate 源码外消费者默认 **3 项**／MCP **4 项**。原生任务 4.1–4.6/5.5 映射见 [development](../../../../rust/docs/development.md)。最终联测后 `cargo clean` 清理本项目 **4.5 GiB**，保留锁文件与分发包。
- 最终同轮运行 `scripts/check-http-contract.py` **13 组**、`scripts/check-workflow-contract.py` **15 组**、`scripts/check-timeline-contract.py` **4 组**，三语言结果一致。timeline 比较实际模型 payload、原输入/SSE、历史分页、父检查点/继承事实、并发 CAS/原回执、跨 session 点、取消收尾、连续压缩→分叉→再次压缩，以及 SIGKILL 重开与固定请求。
- 三位 Sol 的交叉审查和父代理复核修正 notes 右边界、旧输入授权及 HTTP 定位的 current 污染、目标 read 门、伪造 point/rewind 回执、隐式 resume，以及 Rust 等待 future 被丢弃后的发布顺序。独立 HTTP 复测确认旧 prefix 可读而失权 suffix/current 仍拒绝。具体证据见 [审查记录](../../../../docs/native-sdk-audit.md)。
- 原生索引验证包括原始路径展开 oracle、热读/冷重建、固定范围与稀疏正文访问、共享末块、空分叉、同 root 不同采用状态、候选失败不发布；计数只证明局部索引行为，不代表全量 Journal 或冷启动成本消失。
- 验证范围为受控模型/native/MCP、本地文件故障和真实子进程 SIGKILL；没有新增真实 provider、业务 MCP、IAM、Docker 或主机断电验收。版本保持初始 **0.1.0**，未发布或部署。
