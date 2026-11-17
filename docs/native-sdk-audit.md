# 原生 SDK 对抗性审查（2026-10-26）

基线为 `accc107`。当时按共享 OpenSpec 逐项核对三种实现，使用可控授权等待、模型流、进程关闭与日志提交边界复现偏差，再补测试修复。首次交付时的基础回归没有覆盖下列竞争路径，不能据此推导三种实现完全等价。

| 共享规格 | 发现与修复 | 回归证据 |
|---|---|---|
| session-service：当前授权 | generation 的创建、普通读取与执行检查遗漏默认 model；补齐锁定模型，保持 IAM 回调与 TypeScript 合同一致。 | Python `test_runtime_audit.py`；Rust `audit_runtime.rs` |
| session-service：恢复与原期限 | Python 关闭后仍复用旧 resume task；恢复内部处理到期又被自身 epoch 变化阻断。修复后，一次恢复即可收尾旧输入并继续有效的交互或 loop。 | 两种语言的 lifecycle/runtime audit |
| session-service：停止与有限收尾 | Rust 取消已完成旧 turn 会向当前 worker 发送停止信号并重发模型；取消目标选择、停止提交和原 worker 取出改为同一锁边界。Python 空 turn ID 不再被解释成整体取消。 | Rust `cancelling_a_completed_old_turn_does_not_drop_the_current_stream`；Python `test_runtime_audit.py` |
| generation-channel：预算与完整结果 | Rust 默认 headroom 改为 TypeScript/Python 的 `max(1024, ceil(contextTokens × 5%))`；保留冻结请求、原额度与正常结束校验。 | Rust `audit_workflow.rs`；既有 runtime/recovery 测试 |
| workflow-channel：稳定调用与阶段推进 | 原生实现在授权等待前读取 active slot，之后可能并发创建两个调用。各实现修正资格复核与提交之间的竞争；finish 后上下文失效，不能再创建孤立工作。 | 两种语言的 runtime/workflow audit；TypeScript `native-parity-audit.test.ts` |
| interactive-channel：队列与正文事件 | Rust 观察流用最新状态重建通知，可能跳过已提交消息；现于提交边界捕获视图、消息和 commitSeq，逐项重新授权交付。queued 纳入、停止回执也沿相同发布入口。原生输入的 accepted/queued/conversation/validating 阶段与 TypeScript 对齐。 | 两种语言的 events audit；既有 HTTP、快照与旧 turn 测试 |
| loop-channel：固定节拍与原子接纳 | ready loop 重复 resume 不再推进 nextAt；定时接纳、queued 纳入/到期、恢复启用与取消采用同一资格判定边界。到期收尾不清除授权阻塞；首次时间点溢出在接纳前拒绝。 | 两种语言的 runtime/lifecycle audit |
| tool-conversations：闭合前缀与来源 | 修复 note 插入导致摘要 source 起点偏移；原文与来源说明保留。receipt 必须匹配 conversation 和选区内 `(turnId, providerId)`，同 turn 后半段证据不会被登记为合法引用。 | Python `test_history_audit.py`；Rust `audit_history.rs`；TypeScript note 偏移回归 |
| tool-conversations：候选采用 | 补齐投影范围、notes 顺序与边界检查，收紧 Rust 五节结构解析；摘要不可重试错误或两次额度耗尽统一以 context-budget 收尾。 | 两种语言的 history/workflow audit；既有压缩在途、保存后恢复与取消测试 |
| 定义、工具与模型协议 | Python 暴露已有 `to_model` 能力并拒绝不支持的配置；generation 明确拒绝 tools 字段。对齐 usage 空对象、provider error 与无效 UTF-8 的协议处理。 | 两种语言的 definition audit；既有 schema/MCP/协议测试 |
| HTTP 与持久校验 | Python 按原始路径分段再严格解码，并校验可信认证主体；首事件前失权返回 JSON 错误，断连释放观察器。Python 持久不变量不再依赖会被 `-O` 移除的 assert。 | `test_http_audit.py`、`test_optimized_replay_audit.py`；Rust `audit_http.rs` |

其中 note 偏移和 finish 后仍可调用上下文是 TypeScript 也存在的共同问题，已同步修复并增加 TypeScript 回归，避免把旧实现的错误作为新语言合同。

验证结果：

- TypeScript：`npm test --prefix typescript`，182 项通过。
- Python：`python/.venv/bin/python -m pytest -q python/tests`，76 项通过。
- Rust：`cargo test --manifest-path rust/Cargo.toml --locked --all-features`，64 项通过；`cargo check --locked --examples` 通过。
- `openspec validate --all --strict --no-interactive`，7 项规格通过。

上述为本地受控故障与行为验证；没有扩大到真实 BYOK、IAM 或 Docker 运行验收。

语言机制及独立架构债务分别在 [Rust 架构](../rust/docs/architecture.md)、[Python 架构](../python/docs/architecture.md)、[TypeScript 架构](../typescript/docs/architecture.md) 维护。当时记录的 Rust 整表快照读取放大没有混入上述语义修复；后续已由独立 [share-record-snapshots](../rust/openspec/changes/archive/2026-10-26-share-record-snapshots/proposal.md) 处理。该 change 验证共享记录与旧快照隔离，不把功能测试推导为容量承诺；后续五项独立架构债务的处理及最新验收结果见[实现矩阵](implementation-matrix.md#五项架构债务处理2026-10-26)。

## 核心包边界复核（初始 0.1.0）

本轮检查服务、会话、workflow 上下文和扩展类型的公开入口，以及调用方修改装配数据后的行为。已处理的边界问题如下；它们属于 `0.1.0` 首个正式发布基线的接口收敛，不递增包或 schema 版本。

| 实现 | 发现与修复 | 验收入口 |
|---|---|---|
| TypeScript | 根入口曾导出持有运行态的服务类；工厂现只返回五个服务操作，句柄从根入口只导出类型。选项容器与原生工具定义在装配时独立保存，宿主修改原对象不会替换已采用的授权回调、工具执行函数或来源范围。 | [tarball 消费者](../typescript/test/package/package.test.ts)：公共类型负例、原对象突变、generation/workflow/native tool、关闭重开与原 ID 去重 |
| Python | 服务映射和 workflow 控制状态改用私有成员约定；channel/tool 的 JSON 定义在装配时复制，工具参数校验器与对外 spec 分离，避免修改 spec 同时改变校验行为。回调闭包及外部资源仍由宿主管理。 | [定义隔离](../python/tests/test_sdk_definition_isolation.py)、[工具定义回归](../python/tests/test_audit_definition.py)、[wheel 消费者](../python/scripts/check-package.py) |
| Rust | 日志、历史、attempt 等实现模块收为私有；扩展 trait 需要的 `BoundTool` 等类型由 crate 根完整导出。内部故障注入测试移入 crate 内，公开集成测试通过根入口访问。 | [公开 API](../rust/tests/public_api.rs)、[crate 消费者](../rust/scripts/check-package.py)、[私有模块编译负例](../rust/src/lib.rs) |

包消费检查使用实际 npm tarball、从 sdist 构建的 wheel 和解包后的 crate，在仓库源码以外装配应用。父审查还修正了 Python 消费者临时数据目录泄漏、仅凭模型调用次数判断工具成功，以及 Rust 消费者只编译而未执行的问题。工具流程须断言实际执行与结果，关闭后读取已完成结果不能再次调用模型。

整体、包/锁文件与 schema 的一致性由 [check-release.py](../scripts/check-release.py) 检查，错误的发布 tag 会失败。CI 工作流及产物命令已本地审查，未宣称远端 CI 已执行，也未向 registry 发布。最终计数、共同 HTTP 验证与清理记录见[本轮实现矩阵](implementation-matrix.md#核心-sdk-包边界与分发验收2026-10-26)。

## Workflow end 与工具事实复核（初始 0.1.0）

三位 GPT-6.1 Sol agent 分别完成语言实现，再由父审查和非作者 Sol agent 核对失败路径。复核使用受控授权等待、提交边界与公开包消费者，修复以下问题后才冻结实现并运行共同合同检查。

| 边界 | 发现与修复 | 验证 |
|---|---|---|
| 事实分页 | 完整页预算包含边界和游标；小页先把内联值改为引用。记录快照与默认提交位置同时取得，避免授权等待期间的新提交污染分页边界。 | 完整页字节上限、固定边界、多字节 UTF-8 分片及无法前进的预算 |
| 读取授权 | 每个调用按自己的来源和已验证参数授权；事实读取只要求当前读取权。TypeScript 在授权等待后重新确认服务仍打开。 | 两个不同来源的工具、执行权撤销后只读、来源撤权、跨输入引用与关闭期间读取 |
| end 授权与配对 | Python/Rust 的内部提前返回曾遗漏失败回执；现于明确拒绝时完成配对，再按权限失败收尾。未知权限保持 blocked，显式恢复原调用。 | 从出生至终态的授权检查，证据已保存后的拒绝与未知，不产生 unclosed-tool-batch 或伪成功 |
| 子调查期限 | 最后一次异步授权可能跨过较早的 child deadline。调查成功提交在存储提交边界再次检查子期限。 | 父期限仍有效而子期限已到，迟到 end 不提交成功 |
| 结果未知 | 已登记调用但无可信结果证据时，格式错误或过大结果不能表示为已知执行失败。 | 保留 invalid-tool-result/tool-evidence-too-large 原因，同时投影 unknown |
| 候选与恢复 | 成功终态必须关联同一调查、turn、submission 的成功 end；候选复用原证据。 | 证据、回执、批次、调查终态、父检查点边界恢复；父停止优先；Python 真实 SIGKILL 后只读及显式恢复不重新采样 |

具体回归见 [TypeScript](../typescript/test/tool-facts-end.test.ts)、[Python](../python/tests/test_tool_facts_end.py)、[Rust](../rust/tests/tool_facts_end.rs)。原 generation、interactive、直接 request 和 loop 回归继续通过；interactive 中伪造 end 不获得 workflow 完成权限。

冻结实现后，TypeScript **205**、Python **160**、Rust 默认 **95**／MCP **100** 项通过，三种实际包的源码外消费者均通过。[共同 workflow 脚本](../scripts/check-workflow-contract.py) 的 **10 组**场景核对提示/schema、候选身份、事实、模型/工具次数与重开只读；[HTTP 脚本](../scripts/check-http-contract.py) 的 **13 组**稳定结果三语言一致。这是本地受控验证，没有新增真实 provider、业务 MCP、IAM、容器或主机断电验收。

## 遗漏 end 纠正复核（2026-10-27）

本轮沿原调查循环增加正常文本停止后的协议反馈。三位 Sol agent 分语言实现后，TypeScript 作者审查 Rust，Python 作者审查 TypeScript，父代理核对 Python 及共同停止、历史和预算边界。

| 边界 | 发现与处理 | 证据 |
|---|---|---|
| 反馈来源与压缩 | 普通 user 历史被现有压缩解释为已接纳输入。反馈改用固定 system 消息，正文只来自 SDK 完成协议；不新增 submission 或授权记录。 | 三语言均实际触发纠正后的阻塞压缩，摘要来源包含反馈、原 end 定义和完成义务仍在；另测 context-budget 失败 |
| 子期限与授权组合 | 只在纠正提交锁内检查子期限不足：前面的授权等待跨过子期限并返回拒绝/未知时，会先形成撤权失败或 blocked。审查在 TypeScript 实际运行中复现，Python 四组合回归修前全部失败。 | 修复后沿原请求/调查传递有效期限，在已有授权检查前后取父子较早值；拒绝和未知均按 deadline 取消，无迟到反馈。Python 另覆盖下一请求三个派发前授权位置 |
| 已完成子调查 | 新子期限检查若先于已有 terminal 判断，会追溯取消早已成功的子调查，使父检查点无法继续。 | 三语言重开成功 child 后跨过其期限、父期限仍有效时，只读原候选并完成父流程，不重新采样 |
| 原子推进与恢复 | 原回答、反馈和消费请求位置同批提交，不能只保存提示而重复消费结果。 | 原结果、纠正批次、下一冻结请求三边界恢复；Python 在下一冻结请求已启动时真实 SIGKILL，重开 payload 相同、反馈仅一次、成功工具不重执行 |

新增定点回归见 [TypeScript](../typescript/test/missing-end.test.ts)、[Python](../python/tests/test_missing_end_correction.py)、[Rust](../rust/tests/tool_facts_end.rs)。原额度内持续遗漏按调用上限终止；空正文不伪造回答，正常 stop 夹工具按 invalid-output 拒绝。有效 end 后不再采样，旧终态不因新行为复活。最终计数、共同脚本和包消费证据见[实现矩阵](implementation-matrix.md)。

## Timeline 分支、rewind 与上下文索引复核（2026-10-27）

三位 GPT-6.1 Sol agent 分别实现 TypeScript、Python、Rust，并按 TypeScript→Python、Python→Rust、Rust→TypeScript 交叉检查。父代理独立检查 Journal 重放、固定历史与共同接口，通过三个真实 HTTP 服务驱动相同操作。D-J01 的候选记录复制与全量校验另立 change，本次没有把局部消息索引成本写成整个提交的性能保证。

| 边界 | 审查发现及验收要求 | 证据入口 |
|---|---|---|
| 原输入与原分支 | 旧输入的读取和 SSE 必须固定原输入边界；后续同分支输入的失权资源不能污染旧输入。原 requestId 重试不接纳到新分支。 | [TS timeline](../typescript/test/timeline.test.ts)、[Python timeline](../python/tests/test_timeline.py)、[Rust timeline](../rust/tests/timeline.rs) |
| HTTP 定位与目标授权 | 打开句柄校验主体及基础 read；旧输入、历史、事实的来源权由各查询固定范围检查，避免预先被 current 的后缀来源拒绝。rewind 分别检查目标 rewind/read 权及原参数资源权，不能挪用当前全路径或省去无工具目标的 read 门。 | 实际 HTTP 旧输入/历史/SSE、旧 requestId 重试、失权后缀拒绝及原生目标授权反例 |
| 冷重放与回执 | 真实提交中伪造活动 turn/未采用 child 安全点、缺失原消息或 rewind 字段必须拒绝；operationId 找回原回执，不能改变后来的 current。TS head/point 改用独立身份，避免跨 session 同序号误命中。 | 原生损坏日志、半行/完整行丢回执测试，以及共同脚本的 foreign point、并发 CAS 和 SIGKILL |
| 分叉接纳 | Rust interactive 分叉后曾误用 workflow 种子正文，现要求仅 continuation 继承原输入。所有新接纳与取消显式绑定 branchId。 | 共同脚本比较 A1/A2/B4 实际模型 payload，并拒绝旧 branch 接纳/取消 |
| 压缩与 notes | Rust 的摘要右边界及内部 notes 曾被重复重放。摘要材料纳入 from/内部说明，采用后只在原间隙保留 to/count；滚动摘要不堆叠旧替换块。 | 三语言 notes 四边界、滚动压缩、重复 provider ID 调用归属测试；共同脚本再压缩新分支并重开 |
| HTTP 字段 | interactive historyHead 统一为字符串；safe-point 出生分支与查询页分支分开；capabilities.rewind 对四种 kind 均为布尔。 | 共同 timeline/HTTP 脚本比较实际字段、状态码和旧 SSE |
| 共享索引 | 冻结版本共享不可变消息 root，追加只复制末端路径；摘要采用状态不能只按消息 root 合并。完整链 oracle、稀疏正文访问、空分叉与失败候选发布分别验证。 | 原生访问/分配计数及热读/冷重建测试，具体数量见语言验收文档 |
| 关闭与调用方取消 | Python rewind 不再隐式 resume，只读重开仍须宿主显式恢复。Rust 将 epoch/观察者/partial 的失效放入提交发布区，等待 future 被丢弃后仍与分支切换一起完成。 | Python 关闭/重开后 rewind 的授权与 ready 断言；Rust 阻塞 publication、丢弃等待者和 close 竞争 |

共同脚本及原生测试的最终结果记录在[实现矩阵](implementation-matrix.md)。证据分为受控模型/native/MCP、本地故障注入和真实子进程 SIGKILL；本轮没有新增真实 provider、业务 MCP、IAM、Docker 或主机断电验收。

## D-J01：候选与校验优化复核（2026-10-27）

以 `5e979ff` 的 timeline 实现为基线，三位 GPT-6.1 Sol agent 分语言测量、实现，再按 TypeScript→Python、Python→Rust、Rust→TypeScript 交叉审查。父代理独立检查受影响引用和持久重建，增加共同 Journal 对照。热路径必须与原完整校验比较；不能只拿同一份热缓存生成的两个结果互相比对。

| 边界 | 审查发现与处理 | 证据 |
|---|---|---|
| 缺失键也是依赖 | Python 无 compaction 的旧请求仍读取默认压缩键；后续新增该键时，初版热校验接受而 full 拒绝。修复为记录实际缺失键，并覆盖 falsey 压缩标识和原输入 turn 映射的后续出现。 | Python `test_candidate_validation.py` 的缺失键与 turn 映射差分 |
| 发布后派生状态 | 同行审查复现 Python 的合法 `terminal: null` 在持久写入后提取依赖时抛异常。派生关系必须接受 full 允许的空终态，并在追加前完成写集派生准备。 | Python 真实 Journal 提交、seq/records、派生状态及冷重开检查 |
| 集合成员变化 | TypeScript 派生分组的移出曾留下墓碑，使 count 与 entries 的含义不一致。当前用持久删除维护受影响分组；合法 attempt 移组来回验证。 | TypeScript 分组与 full 差分；Rust 作者独立核对 |
| 反向依赖空间 | TypeScript 只计有效边会漏掉失效标记：32/64 轮分别有 424/808 条有效边，但物理存储达 1081/3145 条。改为删除失效成员及空桶后，物理边数与有效边数一致。 | 32/64 轮真实日志计数及无墓碑断言 |
| 旧消息与来源 | Python 阻止新 history 重新占有旧请求前缀。Rust 的旧消息槽别名、摘要输入/turn 别名、旧 compaction 等变化必须进入 full 回退。 | 各语言合法与损坏批次逐批对照、独立文件重建 |
| 持久确认与恢复 | 半行失败不能发布候选；完整行失去回执由原所有者完成或由重开恢复。中间行改写后在末行恢复原值也必须拒绝。 | 原生故障/取消/close 测试；[共同 Journal 六场景](../scripts/check-journal-contract.py) |

共同 Journal 检查只证明安全点类型/来源伪造被拒绝；完整父子采用约束仍由原生 workflow 安全点测试覆盖。小写集计数、真实文件耗时和 cold 成本分别记录在语言文档；Rust 仍保留主表和相关索引首写 O(N)，三语言 cold 仍逐批完整验证（**2026-11-16 注**：本句为 D-J01 时点记录；其后 T6 派生发布落地，loop/generation 冷开可按需物化已发布前缀，见[实施矩阵](implementation-matrix.md)）。

另发现 Python 基线已有的同值旧 node 重写问题：full/hot 都接受，但发布会重绑定旧 head 的版本，旧 payload 和 cold 随后失败。公开 runtime 当前不重写旧 node，复现使用内部 Journal 批次。该问题单列 [D-J02：preserve-frozen-node-versions](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)，本轮仅登记，未混入 D-J01 或宣称修复。模型身份与 usage 两个 change 也保持设计状态。

## D-J02：旧节点的冻结身份复核（2026-10-27）

基线为 `a650328`。三位 GPT-6.1 Sol agent 分别修复 Python、核对 TypeScript 和核对 Rust；交叉审查又在 Rust 复现了同值旧节点重采样资源参数。D-J02 的范围是重复写入已提交节点时保持原 head 的冻结身份。Python 和 Rust 各自维护原生 change，共同合同继续使用既有 timeline 约束。

| 实现 | 实际反例与最终机制 | 对抗证据 |
|---|---|---|
| Python | full/hot 原先接受旧 node 的同值写入，发布后会重绑其版本。现在在共享准备入口拒绝已提交 node，热提交和逐批冷重放执行同一规则。 | 修前 8 项红测；同值/不同值、夹带控制或摘要事实、旧 payload/root、完整损坏中间行、半行/完整行丢回执、新 head、公开 rewind 与显式恢复 |
| Rust | 同值旧 node 会按当前调用重新取得资源参数；旧 Arc 快照与当前 head 因而不一致。现在旧 node 保留原路径和资源引用，不同值仍按原规则拒绝。 | 真实 full/hot Journal 双写入顺序、独立 cold、旧资源参数、后代继承、摘要与分叉、坏记录及 append 失败不发布 |
| TypeScript | head 属于提交身份；已有 head 在派生候选前被拒绝，无需修改运行时。 | 仅注入 UUID 碰撞，生产 Journal 执行四类批次；核对校验/索引未执行、磁盘和旧 payload 不变、新 head 可继续、rewind 与冷重放一致 |

各语言的内部重复写入策略可以不同；共同约束是已提交 head 的内容与来源不随后续事实变化。检查比较实际 payload、资源参数和持久重建结果，没有用相同消息数量替代内容等价。具体命令与计数见[实现矩阵](implementation-matrix.md)。

核对期间还发现两项不依赖旧节点重写的既有问题，按项目原则单独登记：Rust [D-J03：已采用摘要记录的冻结](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)和 Python [D-J04：固定 head 的来源查找](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)。它们在本轮保持设计状态；D-J02 的通过结论仅覆盖节点身份修复及列出的验证边界。

## D-J03 / D-J04：摘要与来源冻结复核（2026-10-27）

基线为 `3975c40`。两项债务分别处理，三位 GPT-6.1 Sol agent 并行实现与交叉审查。核对确认两种问题都影响 Python 和 Rust；两语言各维护 D-J03、D-J04 原生 change，TypeScript 已有约束通过生产 Journal 反例验证。共同合同继续沿用已有 timeline 的冻结请求及来源规则。

| 边界 | 反例与修复 | 验证方式 |
|---|---|---|
| 摘要身份 | Rust 与 Python 的无 head 请求原先都允许把旧 span 的 S1 换成合法 S2，旧快照仍输出 S1，当前和 cold 输出 S2。现在固定原记录，首次采用只允许原样补入 replacement，之后仅允许同值重写。 | 合法两阶段采用、同值重复、字段修改/删除、滚动摘要、分叉及完整坏中间行后还原 |
| 输入来源 | 同正文 alias 也能改写原文块中的 requestId/submissionId；只比较正文不足。两语言固定已绑定 turn 的输入身份，并拒绝同批或跨批的归属冲突。 | 比较实际来源块；保留 queued 首次绑定、新 turn 和合法状态/终态更新 |
| 按版本查找 | Python 的共享全局来源映射还能让旧 View/Records 访问后来才有的 key。输入和工具来源改从各自不可变 root 定位，显式 head 同时约束正文和摘要材料投影。 | 旧 View、旧 Records、当前 Records 加旧 head、候选 head、原 call/附件引用及缺失来源/head |
| Python 类型比较 | `0 == False` 会让原字典比较漏过摘要改写，且改变冻结正文。改用既有 JSON digest；转移工具来源索引时用二元组编码保留原 tuple key 的区分能力。 | 数字/布尔值及嵌套字段、含分隔符的调用身份反例 |
| 持久确认 | 准备好索引不代表已经提交；失败不能改变原 payload 或来源。 | full/hot 与独立 cold、半行/完整行丢回执、取消/close，以及真实服务日志启动拒绝 |

父代理另用无 head 的独立 Journal 复现 Python 两个问题，并在修复后核对同正文 alias 被一致拒绝。共同 [Journal 检查](../scripts/check-journal-contract.py) 新增两个持久反例，摘要目标和原输入都来自真实已保存事实，只伪造冻结归属；验证启动明确报错且不派发模型。原 HTTP、workflow、timeline 检查继续比较三语言公开结果。

此次结论针对摘要采用及来源索引的冻结边界。完整回归、包消费、共同检查与归档证据见[实现矩阵](implementation-matrix.md)，语言机制和命令留在各自目录。
## Provider/model 与 token/cache 复核（2026-10-27）

以 `e27bccc` 为实现基线，先迁移唯一模型身份并验证原回归，再实现计量。模型配置只有 providers 一个入口：角色与执行授权使用完整 key，Request.model 固定目录身份，payload.model 保存实际 wire 名。不同 provider 或目录别名即使发送同一 wire，仍保留独立权限和统计组；相同 key 的配置内容变化仍阻止旧请求静默续行。

三位 GPT-6.1 Sol agent 按语言实现并交叉审查。审查修正了缺 usage 却确认字段、未定义计量字段、布尔值及非整数、缺 requestRef 的新请求被静默忽略、provider 与完整 key 前缀不符、请求模型/归属可改、旧观测删除，以及授权等待中撤权或关闭后仍交付等路径。确认按字段集合处理，最终值只能相同重报；任何非法事件均不发布该事件的其他字段。确认总量不升级旧缓存观测，业务失败也不撤销已提交确认。

统计从同一次已提交快照读取原请求和 attempt，不另建持久累计账本。TypeScript 从写集派生共享物理事实索引，跟随原 State 一起发布，避免为每个历史 head 重扫全记录；Python/Rust 读取完整物理记录，不能使用当前分支或 loop 当前轮的局部视图。父子与摘要按唯一 attempt 集合计量；rewind 继承祖先不新增消耗，冻结旧分支也不减少消耗。

共同 [23 组数字/身份 fixture](../scripts/model-usage-contract-fixture.md) 比较完整公开统计、授权 key、wire 名、原输入范围、无当前目录冷打开、HTTP 错误及日志字节不变。另在真实服务的 HTTP/SIGKILL 与 timeline 过程中核对未知 attempt 保留、跨分支统计、workflow 继承及三次 provider overflow 后未知计量。独立数字断言包含 90%/9% 缓存算例、部分确认、未知/零、累计修正、整批拒绝、安全整数及 UTF-8 排序。

读取权限使用当前 owner 与基础 read（空 sources、无 model）；正文交付保留原完整授权。HTTP 复用公开 open 预检查，再进入 usage 固定快照；已固定快照后的授权等待不能把新提交混入旧 seq。原生反例覆盖失权、关闭、临时与最终字段、摘要/loop 实际归属、重试、追加失败、半行、完整行丢回执和冷重建；受控模型与本地故障结果不等同真实 provider、IAM、远端业务 MCP 或断电验证。

最终验收在 `codex/model-identity-usage` 隔离工作树完成。原目录被另一任务并行写入 delegation，隔离时保留该任务文件，不将其功能或未验收改动混入本次交付。具体最终命令与结果见[实现矩阵](implementation-matrix.md)和各语言开发记录。


## 会话配置与委派预算提交边界复核（2026-10-27）

基线为 `3f8df18`。本轮按[会话配置合同](../openspec/specs/session-configuration/spec.md)与[父子委派合同](../openspec/specs/conversation-delegation/spec.md)构造授权等待、共享额度与关闭恢复反例。修复沿原提交锁、请求事实和停止决定，不新增持久预算账本。

| 边界 | 反例与修复 | 回归依据 |
|---|---|---|
| 默认选择与接纳 | Rust 原来在等待后直接固定最新配置，未授权新模型/技能；Python 原来返回内部 `configuration-changed`。现在授权所捕获的选择，锁内重比，变化时放锁重读并重新授权；外部输入与定时 loop 均适用。 | 公共配置 fixture 的 `admissionRace`：A 授权等待时提交 B，拒绝 B 则无输入/无采样；随后同 ID 以 B 成功，冷打开稳定。 |
| 重复 ID 与读取权 | 同 ID 在授权等待期间已被另一请求接纳时，慢请求可能因新 execute 权限失败，或在晚发现重复时未经 read 检查交付原结果。现在只按原输入的当前 read 权限返回，不重新执行，也不绕过材料/模型权限。 | 原生 gate 驱动快慢提交，确认原回执、单次采样及撤权拒绝。 |
| ask 共享额度 | Rust ask 曾直接冻结超额请求，之后在 sample 才停止。现在冻结与整树额度判断在同一串行边界，超额只保存根停止决定，不能留下该 ask 请求。 | 原生 ask 额度耗尽、无超额请求、原工具配对和冷恢复无新增派发。 |
| 逻辑额度与工具重试 | TypeScript/Python 把选中的共享 maxToolCalls=1 同时当作原 turn 尝试上限，导致已接纳的 safe ToolCall 在关闭重开后无法重试。共享额度从固定选择读取，原 turn/重试仍使用初始化宿主上限。 | 同一逻辑调用、两次允许的 attempt；业务取消后原调用仍终止，不因恢复复活。 |
| 选中模型的权限 | 没有输入时，metadata read 和执行预检查可能要求未使用的原默认模型；Rust 对已有输入的隐式模型检查也需要固定到该输入。现在接纳按待固定选择，成果按原输入选择。Python view 另按 latest input 重验权限。 | 选中新模型后撤销旧模型 read/execute，仍能合法接纳和冷读新模型结果；新模型撤权仍拒绝。 |
| 配置形状的原子拒绝 | Python 合法输出预算与非法 limits 类型组合会在预算运算中抛 TypeError。现在先验证 limits 形状/范围，再检查静态组合，返回 invalid-configuration，不提交选择。 | 非法配置更新返回 400，默认值、采样及执行状态不变。 |

原生测试分别见 [TypeScript](../typescript/test/configuration-audit.test.ts)、[配置竞态](../typescript/test/configuration.test.ts)、[Python](../python/tests/test_runtime.py)、[模型读取授权](../python/tests/test_runtime_audit.py)、[Rust 配置](../rust/tests/session_configuration.rs)、[定时与停止](../rust/tests/audit_lifecycle.rs)、[模型读取](../rust/tests/audit_runtime.rs)及[委派](../rust/tests/delegation.rs)。最终完整回归、源码外分发消费与共同检查记录在[实现矩阵](implementation-matrix.md)。本轮使用受控协议和本地关闭/恢复，没有扩大真实 provider/IAM 联调范围。


## 当前审查闭环入口

初审R01–R06与追审F01–F02的实现均已修复，当前逐项状态、源码/测试入口和复核范围统一见[实施矩阵顶部](implementation-matrix.md)。本轮补齐Python恢复身份门闩及Rust事实读取/授权/身份的直接断言；历史记录中笼统的覆盖描述已在当前状态处更正。以下保留每轮当时的发现与验收结果。

## SDK 更新后的补充对抗审查

九项更新后的初审确认了 6 项问题：Rust recover/delete 竞争留下持续 cold-recover panic；合法大正文最终提交超限；TypeScript interactive child 的工具事实范围被误拒；TypeScript/Python 删除后的旧事实读取句柄失效不完整；response 在完全撤权后的 requestRef 存在性差异；TypeScript workflow 工具事实缺少 conversationId。初审仅补证据；优先级、源码快照、最小复现、排除项统一保留于 [SDK 更新审查](reviews/sdk-updates/README.md)。

后续修复分为生命周期与正文表示两组。前一组已完成三语言实现、实际包消费和62项共同对照，见 [repair-sdk-read-lifecycle](../openspec/changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md)。容量修复在独立 [deduplicate-model-response-storage](../openspec/changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md) 完成并归档，最终三语言原生、实际包消费和143项共同对照通过。正文物理编码消重后再冷还原校验，保留原上限；额外覆盖loop/旧turn、timeline嵌套快照、真实正文写入失败、坏路径/摘要和引用冲突。闭环状态与测试入口见审查目录，不改写初审证据和当时的验收结论。

修复后的[第二轮追审](reviews/sdk-repair-followup/README.md)又确认2项P1：TS/Python恢复扫描只保留ID，删除并重建后会恢复新对象；工具arguments仍在历史与call重复编码，合法wire响应会超批次上限，三语言临界点不同。审查阶段只记录证据；后续拆为[恢复身份](../openspec/changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)和[工具参数持久化](../openspec/changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)修复并归档。三语言原生、实际分发包消费及最终152项共同对照通过；增加同ID重建门闩、1.1MiB prepared快照、parse一次、参数文件失败/超限、tool batch未提交窗口与冷恢复回归。原始正文部分写入/取消/close四个探针复验通过；动态覆盖与未覆盖范围仍以追审记录为准，没有扩大为断电或真实provider证据。
